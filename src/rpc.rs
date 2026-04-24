use std::collections::HashMap;
use tokio::sync::{mpsc, oneshot};
use crate::types::{LogEntry, LogIndex, NodeId, Term};

#[derive(Debug, Clone)]
pub struct RequestVoteArgs {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: LogIndex,
    pub last_log_term: Term,
}

#[derive(Debug, Clone)]
pub struct RequestVoteReply {
    pub term: Term,
    pub vote_granted: bool,
}

#[derive(Debug, Clone)]
pub struct AppendEntriesArgs {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: LogIndex,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: LogIndex,
}

#[derive(Debug, Clone)]
pub struct AppendEntriesReply {
    pub term: Term,
    pub success: bool,
    pub conflict_term: Option<Term>,
    pub conflict_index: Option<LogIndex>,
}

pub enum RpcMessage {
    RequestVote {
        args: RequestVoteArgs,
        reply_tx: oneshot::Sender<RequestVoteReply>,
    },
    AppendEntries {
        args: AppendEntriesArgs,
        reply_tx: oneshot::Sender<AppendEntriesReply>,
    },
    ClientPropose {
        command: Vec<u8>,
        reply_tx: oneshot::Sender<Result<LogIndex, String>>,
    },
}

pub struct Network {
    pub peers: HashMap<NodeId, mpsc::Sender<RpcMessage>>,
}

impl Network {
    pub fn sender_for(&self, id: NodeId) -> mpsc::Sender<RpcMessage> {
        self.peers[&id].clone()
    }
}
