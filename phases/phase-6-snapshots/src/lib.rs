//! Phase 6 of a learning Raft implementation: snapshots & log compaction.
//!
//! Self-contained snapshot of the tutorial's code at the end of Phase 6 (see
//! `docs/phase-6-snapshots.md`). Builds on Phase 5 (state machine + threaded
//! runtime) by adding log compaction: a leader folds applied entries into a
//! `snapshot` (via `StateMachine::snapshot`/`restore`), discards the covered
//! log entries, and ships the snapshot to a lagging follower with the new
//! `InstallSnapshot` RPC when the entries it needs are gone.
//!
//! Still deferred: membership changes (Phase 7).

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
