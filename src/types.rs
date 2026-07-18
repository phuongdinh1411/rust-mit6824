//! Core Raft data types.
//!
//! These are the vocabulary of the whole system: terms, log entries, node
//! identifiers, and the roles a node can be in. Everything else is built on top.

/// A logical clock in Raft. Terms increase monotonically. Every node sees a
/// consistent, ever-growing sequence of terms, and terms are how Raft detects
/// stale leaders and orders events across the cluster.
///
/// We use a plain type alias (not a newtype) for now to keep things simple.
/// `u64` is standard for Raft — it will not overflow in any realistic run.
pub type Term = u64;

/// Index into the replicated log. The log is 1-indexed in the Raft paper:
/// index 0 is a conceptual "empty" slot before any entries. We honor that by
/// treating index 0 as "nothing there" (term 0), which simplifies boundary
/// checks in AppendEntries later.
pub type LogIndex = u64;

/// Identifies a node in the cluster. Small integer ids (0, 1, 2, ...) are
/// plenty for learning and make logs readable. Real systems use richer ids.
pub type NodeId = u64;

/// The three roles a Raft node can occupy at any moment. This is the heart of
/// the algorithm — a node is always exactly one of these, and transitions
/// between them are what drive the whole protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Passive: responds to leaders and candidates, runs an election timer.
    Follower,
    /// Actively trying to become leader: has requested votes for a new term.
    Candidate,
    /// The one node currently accepting client requests and replicating them.
    Leader,
}

/// The payload of a log entry: either an opaque state-machine command or a
/// cluster configuration change (Phase 7). Keeping config changes *in the log*
/// is what makes them ordered and replicated like any other entry.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Command {
    /// Opaque bytes applied to the state machine.
    Data(Vec<u8>),
    /// A cluster membership configuration. During joint consensus both
    /// `old` and `new` are `Some`; a settled config has only `new`.
    Config(ClusterConfig),
}

/// A cluster membership configuration. Under joint consensus (§6) the cluster
/// briefly runs on BOTH the old and new member sets at once — every decision
/// then needs a majority in each. When `old` is `None`, it's a plain config.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct ClusterConfig {
    /// The new/target member set.
    pub new: Vec<NodeId>,
    /// The previous member set, present only during a joint (transitional)
    /// configuration `C_old,new`.
    pub old: Option<Vec<NodeId>>,
}

/// A single entry in the replicated log.
///
/// `term` is the term of the leader that created this entry — it's how Raft
/// decides whether two logs "agree" at a given index (the Log Matching
/// Property). `command` is the payload — a state-machine command or a config
/// change.
///
/// `Serialize`/`Deserialize` (from serde) let us persist the log to disk in
/// Phase 4.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogEntry {
    pub term: Term,
    pub command: Command,
}
