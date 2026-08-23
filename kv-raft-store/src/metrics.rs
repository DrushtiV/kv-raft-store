//! Lock-free metrics shared between the Raft consensus loop and the HTTP
//! observability endpoint. All fields are atomics so the HTTP handler never
//! contends with the hot consensus/storage path.

use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    Follower = 0,
    Candidate = 1,
    Leader = 2,
}

impl NodeState {
    pub fn as_str(self) -> &'static str {
        match self {
            NodeState::Follower => "Follower",
            NodeState::Candidate => "Candidate",
            NodeState::Leader => "Leader",
        }
    }
    fn from_u8(v: u8) -> NodeState {
        match v {
            1 => NodeState::Candidate,
            2 => NodeState::Leader,
            _ => NodeState::Follower,
        }
    }
}

pub struct Metrics {
    pub node_id: u64,
    pub state: AtomicU8,
    pub current_term: AtomicU64,
    pub commit_index: AtomicU64,
    pub last_log_index: AtomicU64,
    pub applied_index: AtomicU64,
    pub leader_id: AtomicI64, // -1 == unknown
    pub writes_total: AtomicU64,
    pub reads_total: AtomicU64,
    pub write_errors_total: AtomicU64,
    pub key_count: AtomicU64,
    // p99 tail latency tracking: a small ring buffer of recent write latencies (micros)
    pub write_latencies_us: Mutex<Vec<u64>>,
    pub started_at: Instant,
}

impl Metrics {
    pub fn new(node_id: u64) -> Self {
        Self {
            node_id,
            state: AtomicU8::new(NodeState::Follower as u8),
            current_term: AtomicU64::new(0),
            commit_index: AtomicU64::new(0),
            last_log_index: AtomicU64::new(0),
            applied_index: AtomicU64::new(0),
            leader_id: AtomicI64::new(-1),
            writes_total: AtomicU64::new(0),
            reads_total: AtomicU64::new(0),
            write_errors_total: AtomicU64::new(0),
            key_count: AtomicU64::new(0),
            write_latencies_us: Mutex::new(Vec::with_capacity(1024)),
            started_at: Instant::now(),
        }
    }

    pub fn set_state(&self, s: NodeState) {
        self.state.store(s as u8, Ordering::Relaxed);
    }
    pub fn get_state(&self) -> NodeState {
        NodeState::from_u8(self.state.load(Ordering::Relaxed))
    }
    pub fn set_leader(&self, leader: Option<u64>) {
        self.leader_id
            .store(leader.map(|v| v as i64).unwrap_or(-1), Ordering::Relaxed);
    }
    pub fn record_write_latency(&self, micros: u64) {
        let mut v = self.write_latencies_us.lock().unwrap();
        if v.len() >= 4096 {
            v.remove(0);
        }
        v.push(micros);
    }
    pub fn p99_write_latency_us(&self) -> u64 {
        let mut v = self.write_latencies_us.lock().unwrap().clone();
        if v.is_empty() {
            return 0;
        }
        v.sort_unstable();
        let idx = ((v.len() as f64) * 0.99).ceil() as usize;
        v[idx.min(v.len() - 1)]
    }
    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }
}
