use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tracing::info;
use crate::node::RaftNode;
use crate::rpc::{RequestVoteArgs, RequestVoteReply, RpcMessage};
use crate::storage::persist;
use crate::types::*;

pub async fn start_election(node: &mut RaftNode) {
    node.persistent.current_term += 1;
    node.role = NodeRole::Candidate;
    node.persistent.voted_for = Some(node.id);
    node.leader_state = None;
    persist(&node.persistent);

    let term = node.persistent.current_term;
    info!("node {} starting election for term {}", node.id, term);

    let args = RequestVoteArgs {
        term,
        candidate_id: node.id,
        last_log_index: last_log_index(&node.persistent.log),
        last_log_term: last_log_term(&node.persistent.log),
    };

    let majority = (node.peers.len() + 1) / 2 + 1;
    let mut votes = 1usize; // self-vote

    let mut join_set: JoinSet<Option<RequestVoteReply>> = JoinSet::new();
    for &peer_id in &node.peers {
        let sender = node.network.sender_for(peer_id);
        let peer_args = args.clone();
        join_set.spawn(async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            if sender.send(RpcMessage::RequestVote { args: peer_args, reply_tx }).await.is_err() {
                return None;
            }
            reply_rx.await.ok()
        });
    }

    while let Some(result) = join_set.join_next().await {
        if node.role != NodeRole::Candidate {
            return;
        }
        if let Ok(Some(reply)) = result {
            if maybe_step_down(node, reply.term) {
                return;
            }
            if reply.vote_granted {
                votes += 1;
                if votes >= majority {
                    break;
                }
            }
        }
    }

    if node.role == NodeRole::Candidate && votes >= majority {
        become_leader(node);
    }
}

fn become_leader(node: &mut RaftNode) {
    let lli = last_log_index(&node.persistent.log);
    node.role = NodeRole::Leader;
    node.leader_state = Some(LeaderVolatileState::new(&node.peers, lli));
    info!(
        "node {} became leader for term {}",
        node.id, node.persistent.current_term
    );
}

/// Returns true if the vote was granted (caller should reset election timeout).
pub fn handle_request_vote(
    node: &mut RaftNode,
    args: RequestVoteArgs,
    reply_tx: oneshot::Sender<RequestVoteReply>,
) -> bool {
    if args.term < node.persistent.current_term {
        let _ = reply_tx.send(RequestVoteReply {
            term: node.persistent.current_term,
            vote_granted: false,
        });
        return false;
    }

    maybe_step_down(node, args.term);

    let can_vote = node.persistent.voted_for.is_none()
        || node.persistent.voted_for == Some(args.candidate_id);

    // §5.4.1: candidate log must be at least as up-to-date as ours
    let my_last_term = last_log_term(&node.persistent.log);
    let my_last_index = last_log_index(&node.persistent.log);
    let log_ok = args.last_log_term > my_last_term
        || (args.last_log_term == my_last_term && args.last_log_index >= my_last_index);

    if can_vote && log_ok {
        node.persistent.voted_for = Some(args.candidate_id);
        persist(&node.persistent);
        let _ = reply_tx.send(RequestVoteReply {
            term: node.persistent.current_term,
            vote_granted: true,
        });
        true
    } else {
        let _ = reply_tx.send(RequestVoteReply {
            term: node.persistent.current_term,
            vote_granted: false,
        });
        false
    }
}

/// Steps down to Follower when a higher term is observed. Returns true if stepped down.
pub fn maybe_step_down(node: &mut RaftNode, term: Term) -> bool {
    if term > node.persistent.current_term {
        node.persistent.current_term = term;
        node.persistent.voted_for = None;
        node.role = NodeRole::Follower;
        node.leader_state = None;
        persist(&node.persistent);
        true
    } else {
        false
    }
}
