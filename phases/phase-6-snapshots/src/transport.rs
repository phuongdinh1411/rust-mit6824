//! Events and transport (Phase 6 — adds InstallSnapshot variants).

use crate::rpc::{
    AppendEntriesArgs, AppendEntriesReply, InstallSnapshotArgs, InstallSnapshotReply,
    RequestVoteArgs, RequestVoteReply,
};
use crate::types::NodeId;

/// A message from one node to another. Phase 6 adds InstallSnapshot variants.
#[derive(Debug, Clone)]
pub enum Message {
    RequestVote(RequestVoteArgs),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesReply(AppendEntriesReply),
    InstallSnapshot(InstallSnapshotArgs),
    InstallSnapshotReply(InstallSnapshotReply),
}

/// The entire input surface of the Raft core.
#[derive(Debug, Clone)]
pub enum Event {
    Message { from: NodeId, msg: Message },
    ElectionTimeout,
    HeartbeatTick,
}

/// Sends outbound messages to peers. Fire-and-forget; Raft tolerates loss.
pub trait Transport: Send + Sync {
    fn send(&self, to: NodeId, msg: Message);
}
