//! `KvServer`: one KV replica, wrapping a `raft::RaftServer` whose state machine
//! is a [`KvRaftStore`](crate::store::KvRaftStore).
//!
//! The server is deliberately thin: encode the client's `Op`, hand it to Raft
//! via `propose_and_wait`, and translate the outcome. All the interesting logic
//! (dedup, ordering) lives in the state machine; all the hard distributed logic
//! lives in Raft. This is the payoff of the layering.

use std::sync::Arc;
use std::time::Duration;

use raft::runtime::{ChannelNetwork, RaftServer};
use raft::storage::Storage;
use raft::NodeId;

use crate::op::Op;
use crate::store::KvRaftStore;

/// Why a request could not be completed here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvError {
    /// This node is not the leader; the client should try another server.
    NotLeader,
}

/// A single KV replica.
pub struct KvServer {
    raft: RaftServer,
}

impl KvServer {
    /// Start a KV replica. Mirrors `RaftServer::start` but installs a
    /// `KvRaftStore` as the state machine.
    pub fn start(
        id: NodeId,
        peers: Vec<NodeId>,
        net: ChannelNetwork,
        storage: Arc<dyn Storage>,
        election_timeout: Duration,
        heartbeat_interval: Duration,
    ) -> Self {
        let raft = RaftServer::start(
            id,
            peers,
            net,
            storage,
            Box::new(KvRaftStore::new()),
            election_timeout,
            heartbeat_interval,
        );
        KvServer { raft }
    }

    pub fn id(&self) -> NodeId {
        self.raft.id()
    }

    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    /// Submit an op through Raft and wait for it to be applied. Returns the
    /// state machine's result string, or `NotLeader` if this replica can't
    /// serve the request (client should retry elsewhere).
    ///
    /// Because dedup lives in the state machine, submitting the SAME `Op`
    /// (same client_id + seq) more than once is safe — the second time returns
    /// the cached result without re-applying.
    pub fn submit(&self, op: &Op) -> Result<String, KvError> {
        match self.raft.propose_and_wait(op.encode()) {
            Some(result) => Ok(String::from_utf8(result).unwrap_or_default()),
            None => Err(KvError::NotLeader),
        }
    }

    pub fn shutdown(self) {
        self.raft.shutdown();
    }

    /// Simulate a crash without consuming the handle (for tests where a client
    /// still holds a shared `Arc` to this server). See `RaftServer::stop`.
    pub fn stop(&self) {
        self.raft.stop();
    }

    /// Compact the Raft log into a snapshot of the KV state (folds applied
    /// entries away). The `KvRaftStore` snapshot includes the dedup session
    /// table, so at-most-once semantics survive compaction and restart.
    pub fn compact(&self) {
        self.raft.compact();
    }
}
