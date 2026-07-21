//! Phase 6 tests: snapshots / log compaction.
//!
//! Two things to prove:
//!   1. `compact()` discards applied log entries yet the state machine's data
//!      and future replication remain correct (indices still line up).
//!   2. A follower that has fallen *behind the snapshot boundary* is caught up
//!      via InstallSnapshot, not AppendEntries.

use std::sync::Arc;

use raft_phase6::memory_transport::MemoryTransport;
use raft_phase6::node::RaftNode;
use raft_phase6::rpc::RequestVoteReply;
use raft_phase6::state_machine::KvStore;
use raft_phase6::transport::{Event, Message};

/// Cluster with a message pump and optional partition, KV state machines.
struct Cluster {
    nodes: Vec<RaftNode>,
    transports: Vec<Arc<MemoryTransport>>,
}

impl Cluster {
    fn new(n: u64) -> Self {
        let peers: Vec<u64> = (0..n).collect();
        let mut nodes = Vec::new();
        let mut transports = Vec::new();
        for id in 0..n {
            let t = Arc::new(MemoryTransport::new());
            let node = RaftNode::new(id, peers.clone(), t.clone())
                .with_state_machine(Box::new(KvStore::new()));
            nodes.push(node);
            transports.push(t);
        }
        Cluster { nodes, transports }
    }

    fn pump_except(&mut self, partitioned: &[u64]) {
        loop {
            let mut in_flight: Vec<(u64, u64, Message)> = Vec::new();
            for (from, t) in self.transports.iter().enumerate() {
                for (to, msg) in t.drain() {
                    let from = from as u64;
                    if partitioned.contains(&from) || partitioned.contains(&to) {
                        continue;
                    }
                    in_flight.push((from, to, msg));
                }
            }
            if in_flight.is_empty() {
                return;
            }
            for (from, to, msg) in in_flight {
                self.nodes[to as usize].step(Event::Message { from, msg });
            }
        }
    }

    fn pump(&mut self) {
        self.pump_except(&[]);
    }

    fn elect(&mut self, id: u64) {
        self.nodes[id as usize].step(Event::ElectionTimeout);
        self.transports[id as usize].drain();
        let n = self.nodes.len() as u64;
        let term = self.nodes[id as usize].current_term();
        for voter in 0..n {
            if voter != id {
                self.nodes[id as usize].step(Event::Message {
                    from: voter,
                    msg: Message::RequestVoteReply(RequestVoteReply {
                        term,
                        vote_granted: true,
                    }),
                });
            }
        }
        self.pump();
    }
}

#[test]
fn compaction_preserves_state_and_replication() {
    let mut c = Cluster::new(3);
    c.elect(0);

    // Commit several entries.
    for i in 0..5 {
        c.nodes[0].propose(format!("SET k{i} v{i}").into_bytes());
        c.pump();
    }
    // Propagate commit index to followers, then let them apply.
    c.nodes[0].step(Event::HeartbeatTick);
    c.pump();

    assert_eq!(c.nodes[0].commit_index(), 5);

    // Compact the leader's log: it should shrink but reads stay correct.
    let before = c.nodes[0].live_log_len();
    c.nodes[0].compact();
    let after = c.nodes[0].live_log_len();
    assert!(after < before, "compaction shrank the live log ({before} -> {after})");
    assert_eq!(c.nodes[0].query(b"GET k3"), b"v3".to_vec());

    // Replication still works after compaction: propose more and converge.
    c.nodes[0].propose(b"SET k5 v5".to_vec());
    c.pump();
    c.nodes[0].step(Event::HeartbeatTick);
    c.pump();
    assert_eq!(c.nodes[0].commit_index(), 6);
    for node in &c.nodes {
        assert_eq!(node.query(b"GET k5"), b"v5".to_vec());
    }
}

#[test]
fn lagging_follower_caught_up_via_install_snapshot() {
    let mut c = Cluster::new(3);
    c.elect(0);

    // Node 2 is partitioned while the leader commits, applies, AND compacts —
    // so the entries node 2 missed are no longer in the leader's log.
    for i in 0..4 {
        c.nodes[0].propose(format!("SET n{i} {i}").into_bytes());
        c.pump_except(&[2]);
    }
    // Leader learns commit from node 1's acks; apply then compact.
    c.nodes[0].step(Event::HeartbeatTick);
    c.pump_except(&[2]);
    assert_eq!(c.nodes[0].commit_index(), 4);
    c.nodes[0].compact();
    assert!(c.nodes[0].live_log_len() < 4, "leader compacted past the gap");
    assert_eq!(c.nodes[2].live_log_len(), 0, "partitioned node saw nothing");

    // Heal. The leader can't back-fill via AppendEntries (entries are gone), so
    // it must ship an InstallSnapshot. A few heartbeat rounds let the snapshot
    // install and the reply advance node 2's progress.
    for _ in 0..3 {
        c.nodes[0].step(Event::HeartbeatTick);
        c.pump();
    }

    // Node 2 now reflects the snapshotted state.
    assert_eq!(c.nodes[2].query(b"GET n0"), b"0".to_vec());
    assert_eq!(c.nodes[2].query(b"GET n3"), b"3".to_vec());
    assert_eq!(c.nodes[2].commit_index(), 4);
}

#[test]
fn snapshot_survives_restart() {
    // Take a snapshot, "restart" from the same storage, and confirm the state
    // machine is rehydrated from the snapshot (log alone wouldn't have it).
    use raft_phase6::storage::MemoryStorage;

    let storage = Arc::new(MemoryStorage::new());
    let transport = Arc::new(MemoryTransport::new());
    let peers = vec![0u64];

    {
        let mut node = RaftNode::with_storage(0, peers.clone(), transport.clone(), storage.clone())
            .with_state_machine(Box::new(KvStore::new()));
        node.step(Event::ElectionTimeout); // single-node -> leader
        node.propose(b"SET persist yes".to_vec());
        node.propose(b"SET again ok".to_vec());
        assert_eq!(node.commit_index(), 2, "single-node leader commits at once");
        node.compact(); // fold applied entries into a snapshot
        assert_eq!(node.live_log_len(), 0, "both entries compacted into snapshot");
    }

    // Restart: fresh node + KV, same storage. The snapshot must rehydrate it.
    let recovered = RaftNode::with_storage(0, peers, transport, storage)
        .with_state_machine(Box::new(KvStore::new()));
    assert_eq!(recovered.query(b"GET persist"), b"yes".to_vec());
    assert_eq!(recovered.query(b"GET again"), b"ok".to_vec());
}
