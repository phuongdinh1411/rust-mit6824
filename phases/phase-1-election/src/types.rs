//! Core Raft data types (Phase 1).
//!
//! The vocabulary of the whole system: terms, log entries, node identifiers,
//! and the roles a node can be in. In Phase 1 a log entry's `command` is just
//! opaque bytes; later phases (7) widen it to an enum.

/// A logical clock in Raft. Terms increase monotonically and are how Raft
/// detects stale leaders and orders events across the cluster.
pub type Term = u64;

/// Index into the replicated log. The log is 1-indexed in the Raft paper:
/// index 0 is a conceptual "empty" slot before any entries.
pub type LogIndex = u64;

/// Identifies a node in the cluster. Small integer ids (0, 1, 2, ...) keep logs
/// readable.
pub type NodeId = u64;

/// The three roles a Raft node can occupy. A node is always exactly one of
/// these; transitions between them drive the whole protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Passive: responds to leaders and candidates, runs an election timer.
    Follower,
    /// Actively trying to become leader: has requested votes for a new term.
    Candidate,
    /// The one node currently accepting client requests and replicating them.
    Leader,
}

/// A single entry in the replicated log.
///
/// `term` is the term of the leader that created this entry — the basis of the
/// Log Matching Property (Phase 2). `command` is the opaque payload; in Phase 1
/// no entries are ever created by clients, so this is only exercised by the
/// replication machinery from Phase 2 on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub command: Vec<u8>,
}
