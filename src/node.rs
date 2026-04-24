use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use rand::Rng;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, interval_at, Sleep};
use tracing::info;
use crate::election::{handle_request_vote, start_election};
use crate::replication::{handle_append_entries, send_heartbeats};
use crate::rpc::{Network, RpcMessage};
use crate::state_machine::StateMachine;
use crate::storage::persist;
use crate::types::*;

pub struct RaftNode {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub persistent: PersistentState,
    pub volatile: VolatileState,
    pub leader_state: Option<LeaderVolatileState>,
    pub role: NodeRole,
    pub rx: mpsc::Receiver<RpcMessage>,
    pub network: Arc<Network>,
    pub state_machine: StateMachine,
    pub snapshot_tx: watch::Sender<NodeSnapshot>,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        rx: mpsc::Receiver<RpcMessage>,
        network: Arc<Network>,
    ) -> (Self, watch::Receiver<NodeSnapshot>) {
        let initial = NodeSnapshot {
            id,
            role: NodeRole::Follower,
            current_term: 0,
            commit_index: 0,
            last_applied: 0,
        };
        let (snapshot_tx, snapshot_rx) = watch::channel(initial);
        let node = Self {
            id,
            peers,
            persistent: PersistentState::default(),
            volatile: VolatileState::default(),
            leader_state: None,
            role: NodeRole::Follower,
            rx,
            network,
            state_machine: StateMachine::new(id),
            snapshot_tx,
        };
        (node, snapshot_rx)
    }

    pub fn publish_snapshot(&self) {
        let _ = self.snapshot_tx.send(NodeSnapshot {
            id: self.id,
            role: self.role.clone(),
            current_term: self.persistent.current_term,
            commit_index: self.volatile.commit_index,
            last_applied: self.volatile.last_applied,
        });
    }

    pub async fn run(mut self) {
        info!("node {} started as Follower", self.id);

        let mut election_sleep: Pin<Box<Sleep>> = Box::pin(sleep(random_election_timeout()));
        let start = tokio::time::Instant::now() + Duration::from_millis(HEARTBEAT_INTERVAL_MS);
        let mut heartbeat_tick = interval_at(start, Duration::from_millis(HEARTBEAT_INTERVAL_MS));
        heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            self.publish_snapshot();
            tokio::select! {
                _ = &mut election_sleep => {
                    if self.role != NodeRole::Leader {
                        start_election(&mut self).await;
                    }
                    reset_election_timeout(&mut election_sleep);
                }
                _ = heartbeat_tick.tick() => {
                    if self.role == NodeRole::Leader {
                        send_heartbeats(&mut self).await;
                    }
                }
                msg = self.rx.recv() => {
                    match msg {
                        None => break,
                        Some(RpcMessage::RequestVote { args, reply_tx }) => {
                            if handle_request_vote(&mut self, args, reply_tx) {
                                reset_election_timeout(&mut election_sleep);
                            }
                        }
                        Some(RpcMessage::AppendEntries { args, reply_tx }) => {
                            if handle_append_entries(&mut self, args, reply_tx) {
                                reset_election_timeout(&mut election_sleep);
                            }
                        }
                        Some(RpcMessage::ClientPropose { command, reply_tx }) => {
                            handle_client_propose(&mut self, command, reply_tx);
                        }
                    }
                }
            }
        }
    }
}

pub fn random_election_timeout() -> Duration {
    let ms = rand::thread_rng()
        .gen_range(ELECTION_TIMEOUT_MIN_MS..=ELECTION_TIMEOUT_MAX_MS);
    Duration::from_millis(ms)
}

pub fn reset_election_timeout(sleep: &mut Pin<Box<Sleep>>) {
    sleep.as_mut().reset(tokio::time::Instant::now() + random_election_timeout());
}

fn handle_client_propose(
    node: &mut RaftNode,
    command: Vec<u8>,
    reply_tx: oneshot::Sender<Result<LogIndex, String>>,
) {
    if node.role != NodeRole::Leader {
        let _ = reply_tx.send(Err("not leader".to_string()));
        return;
    }
    let index = last_log_index(&node.persistent.log) + 1;
    let entry = LogEntry { term: node.persistent.current_term, index, command };
    node.persistent.log.push(entry);
    persist(&node.persistent);
    info!("node {} appended client command at index {}", node.id, index);
    let _ = reply_tx.send(Ok(index));
}
