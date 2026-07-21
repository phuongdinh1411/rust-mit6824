//! The messages Raft nodes exchange (Phase 3 — unchanged from Phase 2).
//!
//! Phase 2 adds two fields to `AppendEntriesReply` (`match_index`,
//! `conflict_index`) so replies are self-describing — not in the paper's
//! Figure 2, but standard in real implementations.

use crate::types::{LogIndex, NodeId, Term};

/// Sent by a candidate to gather votes (§5.2, Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteArgs {
    pub term: Term,
    pub candidate_id: NodeId,
    /// Sent now; a voter only *reads* it for the up-to-date check in Phase 3.
    pub last_log_index: LogIndex,
    pub last_log_term: Term,
}

/// Reply to a RequestVote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteReply {
    pub term: Term,
    pub vote_granted: bool,
}

/// Sent by the leader to replicate entries and as a heartbeat. An empty
/// `entries` vector is a pure heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesArgs {
    pub term: Term,
    pub leader_id: NodeId,
    /// Index of the entry immediately preceding the new ones — the follower
    /// checks its log agrees here (Log Matching consistency check).
    pub prev_log_index: LogIndex,
    pub prev_log_term: Term,
    pub entries: Vec<crate::types::LogEntry>,
    pub leader_commit: LogIndex,
}

/// Reply to an AppendEntries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesReply {
    pub term: Term,
    pub success: bool,
    /// On success, the last index the follower now agrees with the leader on.
    /// The leader sets `match_index[follower]` from this directly, instead of
    /// recomputing it from the request (fragile under reorder/duplication).
    /// Not in Figure 2; standard in real implementations. Ignored on failure.
    pub match_index: LogIndex,
    /// On failure, a hint: the first index the leader should try next — the
    /// "fast backup" optimization (jump back quickly instead of -1 per round).
    pub conflict_index: LogIndex,
}
