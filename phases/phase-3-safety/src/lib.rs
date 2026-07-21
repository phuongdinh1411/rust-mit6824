//! Phase 3 of a learning Raft implementation: safety (the election restriction).
//!
//! Self-contained snapshot of the tutorial's code at the end of Phase 3 (see
//! `docs/phase-3-safety.md`). Builds on Phase 2 (replication) by making the
//! vote's up-to-date check real, so a stale candidate can never win and
//! truncate a committed entry.

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod transport;
pub mod types;

pub use node::RaftNode;
pub use transport::{Event, Message, Transport};
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
