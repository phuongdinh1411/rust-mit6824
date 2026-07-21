//! Phase 7 tests: cluster membership changes via joint consensus (§6).
//!
//! We drive the change synchronously (feeding events / pumping messages) so we
//! can observe the configuration move through: simple C_old -> joint C_old,new
//! -> simple C_new. We also confirm quorum math respects the joint config.

use std::collections::HashSet;
use std::sync::Arc;

use raft_phase7::memory_transport::MemoryTransport;
use raft_phase7::node::RaftNode;
use raft_phase7::rpc::RequestVoteReply;
use raft_phase7::state_machine::KvStore;
use raft_phase7::transport::{Event, Message};

/// A cluster whose membership can grow. We track *all* transports (including
/// for not-yet-added nodes) so a newly-added node can receive messages.
struct Cluster {
    nodes: Vec<RaftNode>,
    transports: Vec<Arc<MemoryTransport>>,
}

impl Cluster {
    /// Create `total` nodes but only put `initial` of them in the starting
    /// configuration. Nodes `initial..total` exist (so they can be added later)
    /// but begin knowing only the full membership; in this simplified harness
    /// every node is constructed with the full peer list and we rely on the
    /// config log entries to gate participation. For clarity we start every
    /// node with the *initial* config and add the rest via change_membership.
    fn new(initial: u64, total: u64) -> Self {
        let init_peers: Vec<u64> = (0..initial).collect();
        let mut nodes = Vec::new();
        let mut transports = Vec::new();
        for id in 0..total {
            let t = Arc::new(MemoryTransport::new());
            // New (not-yet-added) nodes also start with the initial config;
            // they'll adopt the joint/new config when they receive the config
            // log entry from the leader.
            let node = RaftNode::new(id, init_peers.clone(), t.clone())
                .with_state_machine(Box::new(KvStore::new()));
            nodes.push(node);
            transports.push(t);
        }
        Cluster { nodes, transports }
    }

    fn pump(&mut self) {
        loop {
            let mut in_flight: Vec<(u64, u64, Message)> = Vec::new();
            for (from, t) in self.transports.iter().enumerate() {
                for (to, msg) in t.drain() {
                    in_flight.push((from as u64, to, msg));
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

    fn elect(&mut self, id: u64, voters: &[u64]) {
        self.nodes[id as usize].step(Event::ElectionTimeout);
        self.transports[id as usize].drain();
        let term = self.nodes[id as usize].current_term();
        for &v in voters {
            if v != id {
                self.nodes[id as usize].step(Event::Message {
                    from: v,
                    msg: Message::RequestVoteReply(RequestVoteReply {
                        term,
                        vote_granted: true,
                    }),
                });
            }
        }
        self.pump();
    }

    fn settle(&mut self, leader: u64) {
        // A few heartbeat rounds to propagate commit + trigger the automatic
        // C_new append once the joint config commits.
        for _ in 0..5 {
            self.nodes[leader as usize].step(Event::HeartbeatTick);
            self.pump();
        }
    }
}

#[test]
fn adding_a_node_transitions_through_joint_then_final_config() {
    // Start with a 3-node cluster {0,1,2}; add node 3 -> {0,1,2,3}.
    let mut c = Cluster::new(3, 4);
    c.elect(0, &[1, 2]);
    assert!(c.nodes[0].is_leader());

    // Commit a normal entry first so there's data to carry across.
    c.nodes[0].propose(b"SET k v".to_vec());
    c.settle(0);

    // Kick off the membership change to include node 3.
    let idx = c.nodes[0].change_membership(vec![0, 1, 2, 3]);
    assert!(idx.is_some(), "leader accepts the change");

    // Immediately after appending, the leader is in the JOINT config.
    assert_eq!(
        c.nodes[0].config().old,
        Some(vec![0, 1, 2]),
        "leader entered joint consensus (C_old,new)"
    );
    assert_eq!(c.nodes[0].config().new, vec![0, 1, 2, 3]);

    // Let it replicate and commit; committing the joint config auto-appends the
    // final C_new, which also commits.
    c.settle(0);

    // Now the leader should be in the FINAL simple config C_new.
    assert_eq!(c.nodes[0].config().old, None, "left joint consensus");
    assert_eq!(c.nodes[0].config().new, vec![0, 1, 2, 3]);

    // The new node received the config entries and adopted C_new too.
    assert_eq!(c.nodes[3].config().new, vec![0, 1, 2, 3]);
    assert_eq!(c.nodes[3].config().old, None);

    // The new node also caught up on the earlier data.
    assert_eq!(c.nodes[3].query(b"GET k"), b"v".to_vec());
}

#[test]
fn new_node_participates_in_replication_after_join() {
    let mut c = Cluster::new(3, 4);
    c.elect(0, &[1, 2]);
    c.nodes[0].change_membership(vec![0, 1, 2, 3]);
    c.settle(0);
    assert_eq!(c.nodes[0].config().new, vec![0, 1, 2, 3]);

    // Propose after the change; it must replicate to all four, including the
    // newcomer.
    c.nodes[0].propose(b"SET after join".to_vec());
    c.settle(0);
    for i in 0..4 {
        assert_eq!(
            c.nodes[i].query(b"GET after"),
            b"join".to_vec(),
            "node {i} applied the post-join write"
        );
    }
}

#[test]
fn joint_quorum_requires_both_majorities() {
    // A white-box-ish check of the quorum rule via observable behavior:
    // shrink from {0,1,2} to {0}. During the joint phase, node 0 alone is a
    // majority of C_new={0} but NOT of C_old={0,1,2}, so the joint entry must
    // NOT commit on node 0's vote alone — it needs 1 and 2 as well.
    let mut c = Cluster::new(3, 3);
    c.elect(0, &[1, 2]);

    let joint_idx = c.nodes[0].change_membership(vec![0]).unwrap();

    // Before any follower acks, the joint entry is appended but NOT committed:
    // node 0 is a majority of {0} but not of {0,1,2}.
    assert!(
        c.nodes[0].commit_index() < joint_idx,
        "joint config must not commit without a majority of the OLD config too"
    );

    // Once followers ack, both majorities are satisfied and it commits.
    c.settle(0);
    assert!(c.nodes[0].commit_index() >= joint_idx);
    assert_eq!(c.nodes[0].config().new, vec![0]);
    assert_eq!(c.nodes[0].config().old, None);
}

/// Sanity: `members()` semantics via config inspection (union of old+new).
#[test]
fn joint_config_membership_is_the_union() {
    let mut c = Cluster::new(3, 5);
    c.elect(0, &[1, 2]);
    c.nodes[0].change_membership(vec![2, 3, 4]); // drop 0,1; add 3,4

    // Joint config union = {0,1,2} ∪ {2,3,4} = {0,1,2,3,4}.
    let cfg = c.nodes[0].config();
    let mut union: HashSet<u64> = cfg.new.iter().copied().collect();
    if let Some(old) = &cfg.old {
        union.extend(old.iter().copied());
    }
    assert_eq!(union, HashSet::from([0, 1, 2, 3, 4]));
}
