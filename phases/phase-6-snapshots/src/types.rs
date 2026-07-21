//! Core Raft data types (Phase 6 — serde derives for persistence, unchanged).
//!
//! The vocabulary of the whole system: terms, log entries, node identifiers,
//! and the roles a node can be in. A log entry's `command` is opaque bytes;
//! Phase 7 widens it to an enum. Phase 4 makes `LogEntry` serializable so it
//! can be written to (and read back from) stable storage.

/// A logical clock in Raft. Terms increase monotonically and are how Raft
/// detects stale leaders and orders events across the cluster.
pub type Term = u64;

/// Index into the replicated log. The log is 1-indexed in the Raft paper:
/// index 0 is a conceptual "empty" slot before any entries.
pub type LogIndex = u64;

/// Identifies a node in the cluster.
pub type NodeId = u64;

/// The three roles a Raft node can occupy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// A single entry in the replicated log. `term` is the term of the leader that
/// created it (the basis of the Log Matching Property); `command` is opaque
/// bytes for the state machine. `Serialize`/`Deserialize` let it round-trip
/// through storage (Phase 4).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogEntry {
    pub term: Term,
    pub command: Vec<u8>,
}
