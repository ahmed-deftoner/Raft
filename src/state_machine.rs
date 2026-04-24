use std::collections::HashMap;
use serde::{Deserialize, Serialize};
use crate::types::{LogIndex, NodeId};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum KvCommand {
    Put { key: String, value: String },
    Delete { key: String },
}

pub struct StateMachine {
    node_id: NodeId,
    pub store: HashMap<String, String>,
}

impl StateMachine {
    pub fn new(node_id: NodeId) -> Self {
        Self { node_id, store: HashMap::new() }
    }

    pub fn apply(&mut self, index: LogIndex, command: &[u8]) {
        if command.is_empty() {
            return;
        }
        let cmd: KvCommand = match bincode::deserialize(command) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    "node {} failed to deserialize command at index {}: {}",
                    self.node_id, index, e
                );
                return;
            }
        };
        match cmd {
            KvCommand::Put { key, value } => {
                tracing::info!("node {} applied Put({} = {}) at {}", self.node_id, key, value, index);
                self.store.insert(key, value);
            }
            KvCommand::Delete { key } => {
                tracing::info!("node {} applied Delete({}) at {}", self.node_id, key, index);
                self.store.remove(&key);
            }
        }
    }
}
