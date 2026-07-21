//! Phase 4 of a learning Raft implementation: persistence (crash + restart).
//!
//! Self-contained snapshot of the tutorial's code at the end of Phase 4 (see
//! `docs/phase-4-persistence.md`). Builds on Phase 3 (safety) by making the
//! three Figure-2 persistent fields — `current_term`, `voted_for`, `log` —
//! durable, so a node that crashes and restarts recovers its promises rather
//! than violating safety.

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod storage;
pub mod transport;
pub mod types;

pub use node::RaftNode;
pub use storage::{FileStorage, MemoryStorage, PersistentState, Storage};
pub use transport::{Event, Message, Transport};
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
