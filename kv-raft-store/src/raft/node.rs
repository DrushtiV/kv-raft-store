use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::Rng;
use tokio::sync::{mpsc, oneshot, watch, Mutex};

use crate::metrics::{Metrics, NodeState as MetricState};
use crate::network;
use crate::raft::rpc::{
    AppendEntriesArgs, AppendEntriesReply, NodeId, RequestVoteArgs, RequestVoteReply, RpcMessage,
};
use crate::storage::{Command, LogEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    Follower,
    Candidate,
    Leader,
}

impl From<NodeState> for MetricState {
    fn from(s: NodeState) -> Self {
        match s {
            NodeState::Follower => MetricState::Follower,
            NodeState::Candidate => MetricState::Candidate,
            NodeState::Leader => MetricState::Leader,
        }
    }
}

/// One item flowing through the node's inbound RPC channel: either a request
/// that expects a reply sent back over the originating TCP connection, or an
/// async response to an RPC this node dialed out earlier.
pub enum Envelope {
    Request(RpcMessage, oneshot::Sender<RpcMessage>),
    Response(RpcMessage),
}

pub enum ProposeError {
    NotLeader(Option<NodeId>),
    Timeout,
}

/// Core Raft state machine. Mutated only while `shared` (the surrounding
/// `Arc<Mutex<RaftNode>>`) is locked, either by the election loop task or by
/// a client-write task calling [`propose`].
pub struct RaftNode {
    pub id: NodeId,
    pub peers: HashMap<NodeId, SocketAddr>,
    pub state: NodeState,
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    /// 1-indexed log; `log[0]` is a zero-term sentinel so `prev_log_index`
    /// arithmetic never has to special-case an empty log.
    pub log: Vec<LogEntry>,
    pub commit_index: u64,
    pub leader_id: Option<NodeId>,
    pub votes_received: std::collections::HashSet<NodeId>,
    pub next_index: HashMap<NodeId, u64>,
    pub match_index: HashMap<NodeId, u64>,
    pub election_deadline: Instant,

    pub tx_commit: mpsc::UnboundedSender<LogEntry>,
    tx_rpc_self: mpsc::Sender<Envelope>,
    pub metrics: Arc<Metrics>,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: HashMap<NodeId, SocketAddr>,
        tx_commit: mpsc::UnboundedSender<LogEntry>,
        tx_rpc_self: mpsc::Sender<Envelope>,
        metrics: Arc<Metrics>,
        recovered_log: Vec<LogEntry>,
    ) -> Self {
        let mut log = vec![LogEntry {
            term: 0,
            index: 0,
            command: Command::NoOp,
        }];
        log.extend(recovered_log);
        let commit_index = log.last().map(|e| e.index).unwrap_or(0);
        metrics.last_log_index.store(commit_index, std::sync::atomic::Ordering::Relaxed);
        metrics.commit_index.store(commit_index, std::sync::atomic::Ordering::Relaxed);
        Self {
            id,
            peers,
            state: NodeState::Follower,
            current_term: 0,
            voted_for: None,
            log,
            commit_index,
            leader_id: None,
            votes_received: Default::default(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            election_deadline: Instant::now() + Self::random_timeout(),
            tx_commit,
            tx_rpc_self,
            metrics,
        }
    }

    fn random_timeout() -> Duration {
        Duration::from_millis(rand::thread_rng().gen_range(150..=300))
    }

    fn reset_election_deadline(&mut self) {
        self.election_deadline = Instant::now() + Self::random_timeout();
    }

    fn last_log_index(&self) -> u64 {
        self.log.last().map(|e| e.index).unwrap_or(0)
    }
    fn last_log_term(&self) -> u64 {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }

    fn sync_metrics(&self) {
        self.metrics.set_state(self.state.into());
        self.metrics
            .current_term
            .store(self.current_term, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .commit_index
            .store(self.commit_index, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .last_log_index
            .store(self.last_log_index(), std::sync::atomic::Ordering::Relaxed);
        self.metrics.set_leader(self.leader_id);
    }

    fn become_follower(&mut self, term: u64) {
        self.state = NodeState::Follower;
        self.current_term = term;
        self.voted_for = None;
        self.reset_election_deadline();
        self.sync_metrics();
    }

    /// Entry point driven by the owning task: `tokio::select!` between the
    /// heartbeat tick (Leader only), the randomized election timeout
    /// (Follower/Candidate), and inbound RPC envelopes.
    pub async fn run_election_loop(shared: Arc<Mutex<RaftNode>>, mut rx_rpc: mpsc::Receiver<Envelope>) {
        let mut heartbeat = tokio::time::interval(Duration::from_millis(50));
        loop {
            let deadline = { shared.lock().await.election_deadline };
            tokio::select! {
                _ = heartbeat.tick() => {
                    let mut node = shared.lock().await;
                    if node.state == NodeState::Leader {
                        node.send_heartbeats();
                    }
                }
                _ = tokio::time::sleep_until(deadline.into()) => {
                    let mut node = shared.lock().await;
                    if node.state != NodeState::Leader {
                        node.start_election();
                    }
                }
                maybe_env = rx_rpc.recv() => {
                    match maybe_env {
                        Some(Envelope::Request(msg, reply_tx)) => {
                            let mut node = shared.lock().await;
                            let reply = node.handle_request(msg);
                            let _ = reply_tx.send(reply);
                        }
                        Some(Envelope::Response(msg)) => {
                            let mut node = shared.lock().await;
                            node.handle_response(msg);
                        }
                        None => break,
                    }
                }
            }
        }
    }

    fn start_election(&mut self) {
        self.state = NodeState::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.leader_id = None;
        self.reset_election_deadline();
        self.sync_metrics();

        let args = RequestVoteArgs {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        for (&_peer_id, &addr) in self.peers.iter() {
            let tx = self.tx_rpc_self.clone();
            let args = args.clone();
            tokio::spawn(async move {
                if let Some(reply) = network::send_rpc(addr, RpcMessage::RequestVote(args)).await {
                    let _ = tx.send(Envelope::Response(reply)).await;
                }
            });
        }
    }

    fn send_heartbeats(&mut self) {
        let peers: Vec<(NodeId, SocketAddr)> =
            self.peers.iter().map(|(&k, &v)| (k, v)).collect();
        for (peer_id, addr) in peers {
            self.replicate_to(peer_id, addr);
        }
    }

    fn replicate_to(&mut self, peer_id: NodeId, addr: SocketAddr) {
        let next = *self.next_index.get(&peer_id).unwrap_or(&1);
        let prev_index = next.saturating_sub(1);
        let prev_term = self
            .log
            .iter()
            .find(|e| e.index == prev_index)
            .map(|e| e.term)
            .unwrap_or(0);
        let entries: Vec<LogEntry> = self
            .log
            .iter()
            .filter(|e| e.index >= next)
            .cloned()
            .collect();
        let args = AppendEntriesArgs {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index: prev_index,
            prev_log_term: prev_term,
            entries,
            leader_commit: self.commit_index,
        };
        let tx = self.tx_rpc_self.clone();
        tokio::spawn(async move {
            if let Some(reply) = network::send_rpc(addr, RpcMessage::AppendEntries(args)).await {
                let _ = tx.send(Envelope::Response(reply)).await;
            }
        });
    }

    fn handle_request(&mut self, msg: RpcMessage) -> RpcMessage {
        match msg {
            RpcMessage::RequestVote(args) => RpcMessage::RequestVoteResp(self.on_request_vote(args)),
            RpcMessage::AppendEntries(args) => {
                RpcMessage::AppendEntriesResp(self.on_append_entries(args))
            }
            other => other, // Resp variants shouldn't arrive as requests
        }
    }

    fn handle_response(&mut self, msg: RpcMessage) {
        match msg {
            RpcMessage::RequestVoteResp(reply) => self.on_request_vote_resp(reply),
            RpcMessage::AppendEntriesResp(reply) => self.on_append_entries_resp(reply),
            _ => {}
        }
    }

    fn on_request_vote(&mut self, args: RequestVoteArgs) -> RequestVoteReply {
        if args.term > self.current_term {
            self.become_follower(args.term);
        }
        let up_to_date = args.last_log_term > self.last_log_term()
            || (args.last_log_term == self.last_log_term()
                && args.last_log_index >= self.last_log_index());
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(args.candidate_id);

        let grant = args.term == self.current_term && can_vote && up_to_date;
        if grant {
            self.voted_for = Some(args.candidate_id);
            self.reset_election_deadline();
        }
        self.sync_metrics();
        RequestVoteReply {
            term: self.current_term,
            vote_granted: grant,
            voter: self.id,
        }
    }

    fn on_request_vote_resp(&mut self, reply: RequestVoteReply) {
        if reply.term > self.current_term {
            self.become_follower(reply.term);
            return;
        }
        if self.state != NodeState::Candidate || reply.term != self.current_term {
            return;
        }
        if reply.vote_granted {
            self.votes_received.insert(reply.voter);
        }
        let majority = (self.peers.len() + 1) / 2 + 1;
        if self.votes_received.len() >= majority {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.state = NodeState::Leader;
        self.leader_id = Some(self.id);
        let last = self.last_log_index();
        for &peer in self.peers.keys() {
            self.next_index.insert(peer, last + 1);
            self.match_index.insert(peer, 0);
        }
        self.match_index.insert(self.id, last);
        self.sync_metrics();
        // Commit a no-op entry immediately so this leader's commit index can
        // advance in the new term even with no client writes yet.
        self.append_entry(Command::NoOp);
        self.send_heartbeats();
    }

    /// Append a new entry to the leader's own log. Caller (leader-only) is
    /// responsible for triggering replication afterward.
    fn append_entry(&mut self, command: Command) -> u64 {
        let index = self.last_log_index() + 1;
        let entry = LogEntry {
            term: self.current_term,
            index,
            command,
        };
        self.log.push(entry);
        self.match_index.insert(self.id, index);
        self.sync_metrics();
        index
    }

    fn on_append_entries(&mut self, args: AppendEntriesArgs) -> AppendEntriesReply {
        if args.term < self.current_term {
            return AppendEntriesReply {
                term: self.current_term,
                success: false,
                responder: self.id,
                match_index: self.last_log_index(),
            };
        }
        if args.term > self.current_term || self.state != NodeState::Follower {
            self.become_follower(args.term);
        }
        self.leader_id = Some(args.leader_id);
        self.reset_election_deadline();

        // Consistency check on prev_log_index/prev_log_term.
        if args.prev_log_index > 0 {
            match self.log.iter().find(|e| e.index == args.prev_log_index) {
                None => {
                    self.sync_metrics();
                    return AppendEntriesReply {
                        term: self.current_term,
                        success: false,
                        responder: self.id,
                        match_index: self.last_log_index(),
                    };
                }
                Some(e) if e.term != args.prev_log_term => {
                    let bad_index = args.prev_log_index;
                    self.log.retain(|e| e.index < bad_index);
                    self.sync_metrics();
                    return AppendEntriesReply {
                        term: self.current_term,
                        success: false,
                        responder: self.id,
                        match_index: self.last_log_index(),
                    };
                }
                _ => {}
            }
        }

        // Truncate any conflicting suffix, then append the leader's entries.
        self.log.retain(|e| e.index <= args.prev_log_index);
        self.log.extend(args.entries);

        let last_new_index = self.last_log_index();
        if args.leader_commit > self.commit_index {
            let new_commit = args.leader_commit.min(last_new_index);
            self.advance_commit_to(new_commit);
        }
        self.sync_metrics();
        AppendEntriesReply {
            term: self.current_term,
            success: true,
            responder: self.id,
            match_index: last_new_index,
        }
    }

    fn on_append_entries_resp(&mut self, reply: AppendEntriesReply) {
        if reply.term > self.current_term {
            self.become_follower(reply.term);
            return;
        }
        if self.state != NodeState::Leader {
            return;
        }
        if reply.success {
            self.match_index.insert(reply.responder, reply.match_index);
            self.next_index.insert(reply.responder, reply.match_index + 1);

            // Recompute the majority-replicated index N and advance commit
            // if the entry at N was proposed in the current term (the
            // classic Raft §5.4.2 safety restriction).
            let mut indices: Vec<u64> = self.match_index.values().copied().collect();
            indices.sort_unstable();
            let n = indices[indices.len() / 2];
            if n > self.commit_index {
                if let Some(e) = self.log.iter().find(|e| e.index == n) {
                    if e.term == self.current_term {
                        self.advance_commit_to(n);
                    }
                }
            }
        } else {
            let next = self.next_index.get(&reply.responder).copied().unwrap_or(1);
            let retry_next = (reply.match_index + 1).min(next.saturating_sub(1).max(1));
            self.next_index.insert(reply.responder, retry_next.max(1));
            if let Some(&addr) = self.peers.get(&reply.responder) {
                self.replicate_to(reply.responder, addr);
            }
        }
        self.sync_metrics();
    }

    /// Advance `commit_index` and hand every newly-committed entry to the
    /// applier task over the (unbounded, non-blocking) commit channel.
    fn advance_commit_to(&mut self, new_commit: u64) {
        if new_commit <= self.commit_index {
            return;
        }
        for entry in self.log.iter().filter(|e| e.index > self.commit_index && e.index <= new_commit) {
            let _ = self.tx_commit.send(entry.clone());
        }
        self.commit_index = new_commit;
        self.sync_metrics();
    }
}

/// Shared handle used by the network layer to submit client writes.
pub type SharedNode = Arc<Mutex<RaftNode>>;

/// Append a client command to the leader's log and trigger immediate
/// replication. Returns the log index once the write is durably committed
/// (or a `ProposeError` if this node isn't the leader / commit times out).
pub async fn propose(
    shared: &SharedNode,
    applied_rx: &mut watch::Receiver<u64>,
    command: Command,
) -> Result<u64, ProposeError> {
    let index = {
        let mut node = shared.lock().await;
        if node.state != NodeState::Leader {
            return Err(ProposeError::NotLeader(node.leader_id));
        }
        let index = node.append_entry(command);
        node.send_heartbeats();
        index
    };

    let wait = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if *applied_rx.borrow() >= index {
                return;
            }
            if applied_rx.changed().await.is_err() {
                return;
            }
        }
    })
    .await;

    match wait {
        Ok(()) if *applied_rx.borrow() >= index => Ok(index),
        _ => Err(ProposeError::Timeout),
    }
}
