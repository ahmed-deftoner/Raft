use std::collections::HashMap;
use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type Term = u64;
pub type LogIndex = u64;

pub const HEARTBEAT_INTERVAL_MS: u64 = 50;
pub const ELECTION_TIMEOUT_MIN_MS: u64 = 150;
pub const ELECTION_TIMEOUT_MAX_MS: u64 = 300;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeRole {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub command: Vec<u8>,
}

pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    /// Index 0 is always a sentinel entry (term=0, index=0) so prev_log_index=0
    /// is always valid without special-casing.
    pub log: Vec<LogEntry>,
}

impl Default for PersistentState {
    fn default() -> Self {
        Self {
            current_term: 0,
            voted_for: None,
            log: vec![LogEntry { term: 0, index: 0, command: vec![] }],
        }
    }
}

pub struct VolatileState {
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
}

impl Default for VolatileState {
    fn default() -> Self {
        Self { commit_index: 0, last_applied: 0 }
    }
}

pub struct LeaderVolatileState {
    pub next_index: HashMap<NodeId, LogIndex>,
    pub match_index: HashMap<NodeId, LogIndex>,
}

impl LeaderVolatileState {
    pub fn new(peers: &[NodeId], last_log_index: LogIndex) -> Self {
        Self {
            next_index: peers.iter().map(|&p| (p, last_log_index + 1)).collect(),
            match_index: peers.iter().map(|&p| (p, 0)).collect(),
        }
    }
}

pub fn last_log_index(log: &[LogEntry]) -> LogIndex {
    (log.len() - 1) as LogIndex
}

pub fn last_log_term(log: &[LogEntry]) -> Term {
    log.last().expect("log always has sentinel").term
}

#[derive(Debug, Clone)]
pub struct NodeSnapshot {
    pub id: NodeId,
    pub role: NodeRole,
    pub current_term: Term,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
}
