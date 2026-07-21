//! The messages Raft nodes exchange (Phase 6 — adds InstallSnapshot).
//!
//! Phase 2 adds two fields to `AppendEntriesReply` (`match_index`,
//! `conflict_index`) so replies are self-describing — not in the paper's
//! Figure 2, but standard in real implementations. Phase 6 adds the
//! InstallSnapshot RPC (§7) for catching up followers that have fallen behind
//! the leader's compacted log.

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

/// Sent by the leader when a follower is so far behind that the entries it
/// needs have already been discarded by log compaction (§7). Instead of
/// back-filling entry by entry, the leader ships the whole snapshot.
///
/// (The paper chunks large snapshots across multiple RPCs with an `offset` and
/// `done` flag. We send the snapshot whole in one message to keep the learning
/// version simple — chunking is a mechanical extension.)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallSnapshotArgs {
    /// Leader's term.
    pub term: Term,
    /// So the follower can redirect clients.
    pub leader_id: NodeId,
    /// The snapshot replaces the log up to and including this index...
    pub last_included_index: LogIndex,
    /// ...which had this term. Preserved so the log-matching boundary check
    /// still works after installation.
    pub last_included_term: Term,
    /// The serialized state-machine state as of `last_included_index`.
    pub data: Vec<u8>,
}

/// Reply to an InstallSnapshot: just the responder's term (so a stale leader
/// steps down).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallSnapshotReply {
    pub term: Term,
}
