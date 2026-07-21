//! A learning implementation of the Raft consensus algorithm.
//!
//! Built incrementally, phase by phase:
//!   Phase 0: core types and RPC message shapes.
//!   Phase 1 (current): leader election.
//!   ...and so on.
//!
//! Reference: "In Search of an Understandable Consensus Algorithm" (Ongaro &
//! Ousterhout, 2014) — the Raft paper. Figure 2 is the one-page spec we keep
//! coming back to.

pub mod memory_transport;
pub mod node;
pub mod rpc;
pub mod runtime;
pub mod state_machine;
pub mod storage;
pub mod transport;
pub mod types;

// Re-export the most-used items at the crate root.
pub use node::{Applied, RaftNode};
pub use runtime::{ChannelNetwork, RaftServer};
pub use state_machine::{KvStore, NullStateMachine, StateMachine};
pub use storage::{FileStorage, MemoryStorage, PersistentState, Storage};
pub use transport::{Event, Message, Transport};
pub use types::{ClusterConfig, Command, LogEntry, LogIndex, NodeId, Role, Term};
