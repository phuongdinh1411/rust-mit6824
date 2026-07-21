//! The messages Raft nodes exchange (Phase 1).
//!
//! Raft's core protocol has two RPCs, each a request + a reply:
//!   - RequestVote:   candidates ask peers for votes during elections
//!   - AppendEntries: leaders replicate log entries AND send heartbeats
//!
//! In Phase 1 the replies carry only `term` + a boolean. Phase 2 adds
//! `match_index`/`conflict_index` to `AppendEntriesReply`.

use crate::types::{LogIndex, NodeId, Term};

/// Sent by a candidate to gather votes (§5.2, Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteArgs {
    /// Candidate's term.
    pub term: Term,
    /// Candidate requesting the vote.
    pub candidate_id: NodeId,
    /// Index of candidate's last log entry — sent now; a voter only *reads* it
    /// for the up-to-date check in Phase 3.
    pub last_log_index: LogIndex,
    /// Term of candidate's last log entry.
    pub last_log_term: Term,
}

/// Reply to a RequestVote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteReply {
    /// The responder's current term, so a stale candidate can update itself.
    pub term: Term,
    /// True if the candidate received the vote.
    pub vote_granted: bool,
}

/// Sent by the leader to replicate entries and as a heartbeat (Figure 2). An
/// empty `entries` vector is a pure heartbeat — all Phase 1 uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesArgs {
    /// Leader's term.
    pub term: Term,
    /// So followers can redirect clients to the leader.
    pub leader_id: NodeId,
    /// Index of the entry immediately preceding the new ones (Log Matching,
    /// Phase 2).
    pub prev_log_index: LogIndex,
    /// Term of the `prev_log_index` entry.
    pub prev_log_term: Term,
    /// New entries to store (empty for heartbeat).
    pub entries: Vec<crate::types::LogEntry>,
    /// Leader's commit index, so followers learn what is safe to apply.
    pub leader_commit: LogIndex,
}

/// Reply to an AppendEntries. Phase 1 only needs term + success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesReply {
    /// Responder's current term, for the leader to update itself if stale.
    pub term: Term,
    /// True if the follower accepted.
    pub success: bool,
}
