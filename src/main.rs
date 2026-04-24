use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Duration;
use tracing::info;

use raft::node::RaftNode;
use raft::rpc::{Network, RpcMessage};
use raft::state_machine::KvCommand;
use raft::types::{NodeId, NodeRole};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("raft=debug")
        .init();

    let node_ids: Vec<NodeId> = (1..=5).collect();

    let mut senders = HashMap::new();
    let mut receivers = HashMap::new();
    for &id in &node_ids {
        let (tx, rx) = mpsc::channel::<RpcMessage>(256);
        senders.insert(id, tx);
        receivers.insert(id, rx);
    }

    let network = Arc::new(Network { peers: senders });
    let mut snap_rxs = Vec::new();
    let mut handles = Vec::new();

    for &id in &node_ids {
        let peers: Vec<NodeId> = node_ids.iter().copied().filter(|&x| x != id).collect();
        let rx = receivers.remove(&id).unwrap();
        let (node, snap_rx) = RaftNode::new(id, peers, rx, Arc::clone(&network));
        snap_rxs.push((id, snap_rx));
        handles.push(tokio::spawn(node.run()));
    }

    tokio::time::sleep(Duration::from_millis(1000)).await;

    let leader_id = snap_rxs
        .iter()
        .find(|(_, rx)| rx.borrow().role == NodeRole::Leader)
        .map(|(id, _)| *id);

    match leader_id {
        None => info!("No leader elected after 1s"),
        Some(lid) => {
            info!("Leader is node {}", lid);

            let cmd = KvCommand::Put { key: "hello".to_string(), value: "world".to_string() };
            let encoded = bincode::serialize(&cmd).unwrap();

            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            network
                .sender_for(lid)
                .send(RpcMessage::ClientPropose { command: encoded, reply_tx })
                .await
                .unwrap();

            match reply_rx.await {
                Ok(Ok(index)) => {
                    info!("Command appended at log index {}", index);
                    tokio::time::sleep(Duration::from_millis(300)).await;

                    info!("--- Final node states ---");
                    for (id, snap_rx) in &snap_rxs {
                        let s = snap_rx.borrow();
                        info!(
                            "node {} | role={:?} | term={} | commit={} | applied={}",
                            id, s.role, s.current_term, s.commit_index, s.last_applied
                        );
                    }
                }
                Ok(Err(e)) => info!("Proposal rejected: {e}"),
                Err(_) => info!("Channel closed"),
            }
        }
    }
}
