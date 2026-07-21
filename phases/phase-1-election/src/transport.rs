//! Events and transport: how the Raft core talks to the outside world (Phase 1).
//!
//! A single thread owns the `RaftNode` and processes `Event`s one at a time.
//! Anything that wants to influence the node — a timer firing, an RPC arriving —
//! is delivered as an `Event`. Outbound RPCs go through the `Transport` trait.

use crate::rpc::{AppendEntriesArgs, AppendEntriesReply, RequestVoteArgs, RequestVoteReply};
use crate::types::NodeId;

/// A message from one node to another. Wrapping all RPC shapes in one enum lets
/// a single channel carry any of them. Phase 6 adds InstallSnapshot variants.
#[derive(Debug, Clone)]
pub enum Message {
    RequestVote(RequestVoteArgs),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesReply(AppendEntriesReply),
}

/// Everything the owning thread can hand to the node's `step` function — the
/// *entire* input surface of the Raft core.
#[derive(Debug, Clone)]
pub enum Event {
    /// A message arrived from `from`.
    Message { from: NodeId, msg: Message },
    /// The election timer expired: consider starting an election.
    ElectionTimeout,
    /// The heartbeat timer expired (leaders only): time to send heartbeats.
    HeartbeatTick,
}

/// Sends outbound messages to peers. Takes `&self` (not `&mut self`) because
/// sending shouldn't require exclusive access. `Send + Sync` so the node can
/// eventually live on its own thread.
pub trait Transport: Send + Sync {
    /// Send `msg` to node `to`. Fire-and-forget: delivery is best-effort, like a
    /// real network. Raft tolerates loss/reorder/duplication, so no errors.
    fn send(&self, to: NodeId, msg: Message);
}
