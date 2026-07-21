//! Phase 5 of a learning Raft implementation: state machine, client
//! interaction & the threaded runtime.
//!
//! Self-contained snapshot of the tutorial's code at the end of Phase 5 (see
//! `docs/phase-5-runtime.md`). Builds on Phase 4 (persistence) by actually
//! applying committed entries to a `StateMachine`, and by wrapping the
//! synchronous `RaftNode` in a threaded `RaftServer` runtime with a client API
//! (`propose_and_wait`, `read`, `is_leader`).
//!
//! Still deferred: snapshots (Phase 6), membership changes (Phase 7).

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod runtime;
pub mod state_machine;
pub mod storage;
pub mod transport;
pub mod types;

pub use node::{Applied, RaftNode};
pub use runtime::{ChannelNetwork, RaftServer};
pub use state_machine::{KvStore, NullStateMachine, StateMachine};
pub use storage::{FileStorage, MemoryStorage, PersistentState, Storage};
pub use transport::{Event, Message, Transport};
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
