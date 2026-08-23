use serde::{Deserialize, Serialize};

use crate::storage::LogEntry;

pub type NodeId = u64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcMessage {
    RequestVote(RequestVoteArgs),
    RequestVoteResp(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesResp(AppendEntriesReply),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteArgs {
    pub term: u64,
    pub candidate_id: NodeId,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteReply {
    pub term: u64,
    pub vote_granted: bool,
    pub voter: NodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesArgs {
    pub term: u64,
    pub leader_id: NodeId,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesReply {
    pub term: u64,
    pub success: bool,
    pub responder: NodeId,
    /// Fast-backtrack hint: the follower's last log index, so the leader can
    /// skip straight to the right `prev_log_index` on the next retry instead
    /// of decrementing one entry at a time.
    pub match_index: u64,
}

