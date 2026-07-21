//! Phase 2 of a learning Raft implementation: log replication.
//!
//! Self-contained snapshot of the tutorial's code at the end of Phase 2 (see
//! `docs/phase-2-replication.md`). Builds on Phase 1 (election) by adding real
//! log replication, per-follower progress tracking, and commit advancement.

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod transport;
pub mod types;

pub use node::RaftNode;
pub use transport::{Event, Message, Transport};
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
