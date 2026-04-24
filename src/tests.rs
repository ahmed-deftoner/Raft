use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Duration;

use crate::node::RaftNode;
use crate::rpc::{Network, RpcMessage};
use crate::state_machine::KvCommand;
use crate::types::{NodeId, NodeRole, NodeSnapshot};

struct Cluster {
    network: Arc<Network>,
    snap_rxs: Vec<(NodeId, tokio::sync::watch::Receiver<NodeSnapshot>)>,
}

impl Cluster {
    fn new(n: u64) -> Self {
        let node_ids: Vec<NodeId> = (1..=n).collect();
        let mut senders = HashMap::new();
        let mut receivers = HashMap::new();
        for &id in &node_ids {
            let (tx, rx) = mpsc::channel::<RpcMessage>(256);
            senders.insert(id, tx);
            receivers.insert(id, rx);
        }
        let network = Arc::new(Network { peers: senders });
        let mut snap_rxs = Vec::new();
        for &id in &node_ids {
            let peers: Vec<NodeId> = node_ids.iter().copied().filter(|&x| x != id).collect();
            let rx = receivers.remove(&id).unwrap();
            let (node, snap_rx) = RaftNode::new(id, peers, rx, Arc::clone(&network));
            snap_rxs.push((id, snap_rx));
            tokio::spawn(node.run());
        }
        Self { network, snap_rxs }
    }

    fn leaders(&self) -> Vec<NodeId> {
        self.snap_rxs
            .iter()
            .filter(|(_, rx)| rx.borrow().role == NodeRole::Leader)
            .map(|(id, _)| *id)
            .collect()
    }

    async fn wait_for_leader(&self) -> NodeId {
        for _ in 0..50 {
            let leaders = self.leaders();
            if leaders.len() == 1 {
                return leaders[0];
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no leader elected within 2.5s");
    }

    async fn propose(&self, leader: NodeId, cmd: KvCommand) -> u64 {
        let encoded = bincode::serialize(&cmd).unwrap();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        self.network
            .sender_for(leader)
            .send(RpcMessage::ClientPropose { command: encoded, reply_tx })
            .await
            .unwrap();
        reply_rx.await.unwrap().unwrap()
    }

    async fn wait_for_applied(&self, index: u64) {
        for _ in 0..100 {
            let all_applied = self
                .snap_rxs
                .iter()
                .all(|(_, rx)| rx.borrow().last_applied >= index);
            if all_applied {
                return;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        panic!("not all nodes applied index {} within 3s", index);
    }
}

#[tokio::test]
async fn test_leader_elected() {
    let cluster = Cluster::new(5);
    let leader = cluster.wait_for_leader().await;
    assert!(leader >= 1 && leader <= 5);
}

#[tokio::test]
async fn test_single_leader_per_term() {
    let cluster = Cluster::new(5);
    tokio::time::sleep(Duration::from_millis(800)).await;
    let leaders = cluster.leaders();
    assert_eq!(leaders.len(), 1, "expected exactly one leader, got {:?}", leaders);
}

#[tokio::test]
async fn test_log_replication() {
    let cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader().await;
    let idx = cluster.propose(leader, KvCommand::Put { key: "x".into(), value: "42".into() }).await;
    cluster.wait_for_applied(idx).await;
    // All nodes must have applied up to idx
    for (_, rx) in &cluster.snap_rxs {
        assert!(rx.borrow().last_applied >= idx);
    }
}

#[tokio::test]
async fn test_multiple_commands_replicated() {
    let cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader().await;
    let mut last_idx = 0;
    for i in 0..5u32 {
        last_idx = cluster
            .propose(leader, KvCommand::Put { key: format!("k{i}"), value: format!("v{i}") })
            .await;
    }
    cluster.wait_for_applied(last_idx).await;
    for (_, rx) in &cluster.snap_rxs {
        assert!(rx.borrow().last_applied >= last_idx);
    }
}

#[tokio::test]
async fn test_non_leader_rejects_proposal() {
    let cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader().await;
    // Find a follower
    let follower = cluster
        .snap_rxs
        .iter()
        .find(|(id, rx)| *id != leader && rx.borrow().role == NodeRole::Follower)
        .map(|(id, _)| *id)
        .unwrap();

    let encoded = bincode::serialize(&KvCommand::Put { key: "x".into(), value: "1".into() }).unwrap();
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    cluster
        .network
        .sender_for(follower)
        .send(RpcMessage::ClientPropose { command: encoded, reply_tx })
        .await
        .unwrap();
    let result = reply_rx.await.unwrap();
    assert!(result.is_err(), "follower should reject proposals");
}
