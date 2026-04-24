use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tracing::info;
use crate::election::maybe_step_down;
use crate::node::RaftNode;
use crate::rpc::{AppendEntriesArgs, AppendEntriesReply, RpcMessage};
use crate::storage::persist;
use crate::types::*;

pub async fn send_heartbeats(node: &mut RaftNode) {
    if node.leader_state.is_none() {
        return;
    }

    // Build all args before spawning so we hold no borrows into node during await.
    let peer_args: Vec<(NodeId, AppendEntriesArgs)> = node
        .peers
        .iter()
        .map(|&peer_id| {
            let ls = node.leader_state.as_ref().unwrap();
            let ni = *ls.next_index.get(&peer_id).unwrap_or(&1);
            let prev_log_index = ni - 1;
            let prev_log_term = node.persistent.log[prev_log_index as usize].term;
            let entries = node.persistent.log[ni as usize..].to_vec();
            (peer_id, AppendEntriesArgs {
                term: node.persistent.current_term,
                leader_id: node.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: node.volatile.commit_index,
            })
        })
        .collect();

    // Fan out concurrently.
    let mut join_set: JoinSet<(NodeId, AppendEntriesArgs, Option<AppendEntriesReply>)> =
        JoinSet::new();
    for (peer_id, args) in peer_args {
        let sender = node.network.sender_for(peer_id);
        join_set.spawn(async move {
            let args_ret = args.clone();
            let (reply_tx, reply_rx) = oneshot::channel();
            if sender
                .send(RpcMessage::AppendEntries { args, reply_tx })
                .await
                .is_err()
            {
                return (peer_id, args_ret, None);
            }
            (peer_id, args_ret, reply_rx.await.ok())
        });
    }

    let mut results = Vec::new();
    while let Some(res) = join_set.join_next().await {
        if let Ok(triple) = res {
            results.push(triple);
        }
    }

    for (peer_id, args, reply_opt) in results {
        let reply = match reply_opt {
            Some(r) => r,
            None => continue,
        };
        if maybe_step_down(node, reply.term) || node.role != NodeRole::Leader {
            return;
        }
        let entries_len = args.entries.len() as LogIndex;
        if reply.success {
            let new_match = args.prev_log_index + entries_len;
            if let Some(ls) = &mut node.leader_state {
                ls.match_index.insert(peer_id, new_match);
                ls.next_index.insert(peer_id, new_match + 1);
            }
        } else {
            let new_ni = new_next_index(node, peer_id, reply.conflict_term, reply.conflict_index);
            if let Some(ls) = &mut node.leader_state {
                ls.next_index.insert(peer_id, new_ni);
            }
        }
    }

    advance_commit_index(node);
}

fn new_next_index(
    node: &RaftNode,
    peer_id: NodeId,
    conflict_term: Option<Term>,
    conflict_index: Option<LogIndex>,
) -> LogIndex {
    if let (Some(ct), Some(ci)) = (conflict_term, conflict_index) {
        // Fast backtracking: jump to the leader's last entry with conflict_term, or to ci.
        match node.persistent.log.iter().rposition(|e| e.term == ct) {
            Some(idx) => idx as LogIndex + 1,
            None => ci,
        }
    } else {
        node.leader_state
            .as_ref()
            .and_then(|ls| ls.next_index.get(&peer_id).copied())
            .unwrap_or(1)
            .saturating_sub(1)
            .max(1)
    }
}

fn advance_commit_index(node: &mut RaftNode) {
    let current_term = node.persistent.current_term;
    let log_len = node.persistent.log.len() as LogIndex;
    let majority = (node.peers.len() + 1) / 2 + 1;

    let mut new_commit = node.volatile.commit_index;

    // §5.4.2: only commit entries from the *current* term.
    for n in (node.volatile.commit_index + 1)..log_len {
        if node.persistent.log[n as usize].term != current_term {
            continue;
        }
        let replicated = 1
            + node
                .leader_state
                .as_ref()
                .map(|ls| ls.match_index.values().filter(|&&mi| mi >= n).count())
                .unwrap_or(0);
        if replicated >= majority {
            new_commit = n;
        }
    }

    if new_commit > node.volatile.commit_index {
        info!("node {} commit_index → {}", node.id, new_commit);
        node.volatile.commit_index = new_commit;
        apply_committed_entries(node);
    }
}

/// Handle an AppendEntries RPC from the leader.
/// Returns true if the election timeout should be reset.
pub fn handle_append_entries(
    node: &mut RaftNode,
    args: AppendEntriesArgs,
    reply_tx: oneshot::Sender<AppendEntriesReply>,
) -> bool {
    macro_rules! reject {
        ($ct:expr, $ci:expr) => {{
            let _ = reply_tx.send(AppendEntriesReply {
                term: node.persistent.current_term,
                success: false,
                conflict_term: $ct,
                conflict_index: $ci,
            });
        }};
    }

    if args.term < node.persistent.current_term {
        reject!(None, None);
        return false;
    }

    // Valid leader contact — step down if term advanced, revert Candidate → Follower.
    maybe_step_down(node, args.term);
    if node.role == NodeRole::Candidate {
        node.role = NodeRole::Follower;
        node.leader_state = None;
    }

    // Consistency check (Figure 2 rule 2).
    let my_last = last_log_index(&node.persistent.log);
    if args.prev_log_index > my_last {
        reject!(None, Some(my_last + 1));
        return true;
    }

    let prev_term = node.persistent.log[args.prev_log_index as usize].term;
    if prev_term != args.prev_log_term {
        let conflict_index = node
            .persistent
            .log
            .iter()
            .position(|e| e.term == prev_term)
            .unwrap_or(1) as LogIndex;
        reject!(Some(prev_term), Some(conflict_index));
        return true;
    }

    // Merge entries (Figure 2 rules 3 & 4).
    for (i, entry) in args.entries.iter().enumerate() {
        let slot = (args.prev_log_index + 1 + i as LogIndex) as usize;
        if slot < node.persistent.log.len() {
            if node.persistent.log[slot].term != entry.term {
                node.persistent.log.truncate(slot);
                node.persistent.log.push(entry.clone());
            }
        } else {
            node.persistent.log.push(entry.clone());
        }
    }
    persist(&node.persistent);

    // Advance commit index (Figure 2 rule 5).
    if args.leader_commit > node.volatile.commit_index {
        node.volatile.commit_index =
            args.leader_commit.min(last_log_index(&node.persistent.log));
        apply_committed_entries(node);
    }

    let _ = reply_tx.send(AppendEntriesReply {
        term: node.persistent.current_term,
        success: true,
        conflict_term: None,
        conflict_index: None,
    });
    true
}

pub fn apply_committed_entries(node: &mut RaftNode) {
    while node.volatile.last_applied < node.volatile.commit_index {
        node.volatile.last_applied += 1;
        let idx = node.volatile.last_applied as usize;
        let entry = node.persistent.log[idx].clone();
        node.state_machine.apply(entry.index, &entry.command);
    }
}
