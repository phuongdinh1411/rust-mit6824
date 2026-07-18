//! The messages Raft nodes exchange.
//!
//! Raft defines two RPCs in the core protocol:
//!   - RequestVote:   candidates ask peers for votes during elections
//!   - AppendEntries: leaders replicate log entries AND send heartbeats
//!
//! We model each RPC as a request struct and a response struct. Later we'll
//! wrap them in a single `Message` enum so one channel can carry any of them.

use crate::types::{LogIndex, NodeId, Term};

/// Sent by a candidate to gather votes (Raft paper §5.2, Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteArgs {
    /// Candidate's term.
    pub term: Term,
    /// Candidate requesting the vote.
    pub candidate_id: NodeId,
    /// Index of candidate's last log entry — used for the up-to-date check
    /// (the election restriction) we implement in Phase 3.
    pub last_log_index: LogIndex,
    /// Term of candidate's last log entry.
    pub last_log_term: Term,
}

/// Reply to a RequestVote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteReply {
    /// The responder's current term, so the candidate can update itself if
    /// it discovers it is stale.
    pub term: Term,
    /// True if the candidate received the vote.
    pub vote_granted: bool,
}

/// Sent by the leader to replicate entries and as a heartbeat (Figure 2).
/// An empty `entries` vector is a pure heartbeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesArgs {
    /// Leader's term.
    pub term: Term,
    /// So followers can redirect clients to the leader.
    pub leader_id: NodeId,
    /// Index of the log entry immediately preceding the new ones. The
    /// follower checks that its log agrees here before accepting — this is the
    /// Log Matching consistency check.
    pub prev_log_index: LogIndex,
    /// Term of the `prev_log_index` entry.
    pub prev_log_term: Term,
    /// New entries to store (empty for heartbeat).
    pub entries: Vec<crate::types::LogEntry>,
    /// Leader's commit index, so followers learn what is safe to apply.
    pub leader_commit: LogIndex,
}

/// Reply to an AppendEntries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesReply {
    /// Responder's current term, for the leader to update itself if stale.
    pub term: Term,
    /// True if the follower's log contained a matching prev entry and it
    /// accepted the new entries.
    pub success: bool,
    /// On success, the index of the last log entry the follower now has that
    /// agrees with the leader. The leader uses this to set `matchIndex` for
    /// this follower directly, instead of trying to recompute it from the
    /// request it sent (which is fragile under reordering/duplication).
    ///
    /// This field isn't in the paper's Figure 2 — the paper's leader infers
    /// matchIndex from the entries it sent. Carrying it explicitly is a common
    /// real-world simplification (used by etcd, MIT 6.824, etc.) that makes the
    /// reply self-describing. On failure it's ignored.
    pub match_index: LogIndex,
    /// On failure, a hint: the first index the leader should try next. This is
    /// the "fast backup" optimization — instead of decrementing nextIndex by 1
    /// per round trip (slow when logs diverge a lot), the follower tells the
    /// leader roughly where its log ends so the leader can jump back quickly.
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
