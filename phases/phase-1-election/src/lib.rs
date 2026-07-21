//! Phase 1 of a learning Raft implementation: leader election.
//!
//! This crate is a self-contained snapshot of the tutorial's code as it exists
//! at the end of Phase 1 (see `docs/phase-1-election.md`). Later phases live in
//! sibling `phases/phase-N-*` crates; the fully-integrated version is the
//! top-level `raft` crate.
//!
//! Reference: "In Search of an Understandable Consensus Algorithm" (Ongaro &
//! Ousterhout, 2014), Figure 2.

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod transport;
pub mod types;

pub use node::RaftNode;
pub use transport::{Event, Message, Transport};
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
