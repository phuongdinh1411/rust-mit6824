//! A linearizable, fault-tolerant key/value service built on top of the `raft`
//! crate (MIT 6.5840 Lab 4A, "KVRaft").
//!
//! The pieces:
//!   - [`op`]     — the client command that rides the Raft log (with a
//!                  client id + sequence number for at-most-once semantics).
//!   - [`store`]  — [`store::KvRaftStore`], a `raft::StateMachine` that applies
//!                  ops AND de-duplicates retries (the dedup lives here because
//!                  `apply` is the one point every replica agrees on).
//!   - [`server`] — [`server::KvServer`], one per node, wrapping a
//!                  `raft::RaftServer`.
//!   - [`client`] — [`client::Clerk`], the client that finds the leader, retries
//!                  on failure, and stamps each request with a fresh seq.

pub mod client;
pub mod op;
pub mod server;
pub mod store;

pub use client::Clerk;
pub use op::{ClientId, Op, OpKind, Seq};
pub use server::{KvError, KvServer};
pub use store::KvRaftStore;
