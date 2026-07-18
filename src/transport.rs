//! Events and transport: how the Raft core talks to the outside world.
//!
//! The design: a single thread owns the `RaftNode` and processes `Event`s one
//! at a time off a channel. Anything that wants to influence the node — an
//! election timer firing, an RPC arriving from a peer — is delivered as an
//! `Event`. This keeps the core logic single-threaded and lock-free.
//!
//! Outbound RPCs go through the `Transport` trait so we can plug in an
//! in-memory transport for tests now and a real TCP transport later.

use crate::rpc::{
    AppendEntriesArgs, AppendEntriesReply, InstallSnapshotArgs, InstallSnapshotReply,
    RequestVoteArgs, RequestVoteReply,
};
use crate::types::NodeId;

/// A message from one node to another. Wrapping all RPC shapes in one enum lets
/// a single channel carry any of them — the receiver `match`es to find out
/// which it got.
#[derive(Debug, Clone)]
pub enum Message {
    RequestVote(RequestVoteArgs),
    RequestVoteReply(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendEntriesReply(AppendEntriesReply),
    InstallSnapshot(InstallSnapshotArgs),
    InstallSnapshotReply(InstallSnapshotReply),
}

/// Everything the owning thread can hand to the node's `step` function.
///
/// This is the *entire* input surface of the Raft core. If it's not an
/// `Event`, it can't affect the node — which makes the state machine total and
/// testable.
#[derive(Debug, Clone)]
pub enum Event {
    /// A message arrived from `from`.
    Message { from: NodeId, msg: Message },
    /// The election timer expired: no leader contact in time, so consider
    /// starting an election.
    ElectionTimeout,
    /// The heartbeat timer expired (leaders only): time to send heartbeats.
    HeartbeatTick,
}

/// Sends outbound messages to peers. The core calls this; it does not know or
/// care whether messages travel over channels, TCP, or carrier pigeon.
///
/// It takes `&self` (not `&mut self`) because sending shouldn't require
/// exclusive access — real transports share a socket/table behind their own
/// synchronization. `Send + Sync` so the node (and thus the transport) can
/// live on its own thread.
pub trait Transport: Send + Sync {
    /// Send `msg` to node `to`. Fire-and-forget: delivery is best-effort,
    /// exactly like a real network. Raft is designed to tolerate loss,
    /// reordering, and duplication, so we don't return errors here.
    fn send(&self, to: NodeId, msg: Message);
}
