use crate::types::PersistentState;

/// No-op for in-memory simulation. Real implementation would fsync here.
pub fn persist(_state: &PersistentState) {}
