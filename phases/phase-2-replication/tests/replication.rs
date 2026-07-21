//! Phase 2 tests: log replication.
//!
//! These go beyond single-node stepping: we build several nodes and hand-carry
//! messages between them (draining one node's transport and feeding the
//! messages to the addressee). That simulates a perfect network and lets us
//! watch entries replicate and commit — still fully synchronous, no threads.

use std::sync::Arc;

use raft_phase2::memory_transport::MemoryTransport;
use raft_phase2::node::RaftNode;
use raft_phase2::rpc::RequestVoteReply;
use raft_phase2::transport::{Event, Message};
use raft_phase2::Role;

/// A tiny simulated cluster: nodes plus their transports, with a message pump.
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
            nodes.push(RaftNode::new(id, peers.clone(), t.clone()));
            transports.push(t);
        }
        Cluster { nodes, transports }
    }

    /// Deliver every currently-queued message to its destination, EXCEPT
    /// messages to/from any node in `partitioned`, which are dropped. Repeats
    /// until quiet. Modeling drops lets us test catch-up after a node was
    /// unreachable.
    fn pump_except(&mut self, partitioned: &[u64]) {
        loop {
            let mut in_flight: Vec<(u64, u64, Message)> = Vec::new();
            for (from, t) in self.transports.iter().enumerate() {
                for (to, msg) in t.drain() {
                    let from = from as u64;
                    // Drop anything touching a partitioned node.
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

    /// Deliver every currently-queued message to its destination, repeating
    /// until the network goes quiet. This models reliable, eventually-complete
    /// delivery. Returns when no node has anything left to send.
    fn pump(&mut self) {
        self.pump_except(&[]);
    }

    /// Force `id` to win an election unopposed: time it out, then feed it
    /// granted votes from a majority. Assumes an otherwise-quiet cluster.
    fn elect(&mut self, id: u64) {
        self.nodes[id as usize].step(Event::ElectionTimeout);
        // Drain the vote requests it produced (we grant manually below).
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
        // Deliver the heartbeats/append-entries the new leader emitted.
        self.pump();
    }
}

#[test]
fn leader_replicates_a_command_to_followers() {
    let mut c = Cluster::new(3);
    c.elect(0);
    assert_eq!(c.nodes[0].role(), Role::Leader);

    // Client proposes a command to the leader.
    let idx = c.nodes[0].propose(b"set x = 1".to_vec());
    assert_eq!(idx, Some(1), "first entry lands at log index 1");

    // Let replication + acks settle.
    c.pump();

    // Every node should now have the entry in its log at index 1, term 1.
    for node in &c.nodes {
        assert_eq!(node.log_len(), 1);
        assert_eq!(node.term_at(1), Some(1));
    }
}

#[test]
fn committed_after_majority_replication() {
    let mut c = Cluster::new(3);
    c.elect(0);

    c.nodes[0].propose(b"a".to_vec());
    c.pump();

    // Leader learned a majority has it -> committed at index 1.
    assert_eq!(c.nodes[0].commit_index(), 1);

    // Followers learn the commit index on the next AppendEntries round. The
    // leader's commit advanced during pump; a heartbeat carries it out. Force
    // one more round to propagate leader_commit.
    c.nodes[0].step(Event::HeartbeatTick);
    c.pump();
    assert_eq!(c.nodes[1].commit_index(), 1);
    assert_eq!(c.nodes[2].commit_index(), 1);
}

#[test]
fn multiple_commands_replicate_in_order() {
    let mut c = Cluster::new(3);
    c.elect(0);

    for cmd in [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()] {
        c.nodes[0].propose(cmd);
        c.pump();
    }

    assert_eq!(c.nodes[0].commit_index(), 3);
    for node in &c.nodes {
        assert_eq!(node.log_len(), 3);
        assert_eq!(node.term_at(1), Some(1));
        assert_eq!(node.term_at(3), Some(1));
    }
}

#[test]
fn follower_rejects_then_catches_up_after_gap() {
    // Node 2 is partitioned away while the leader commits two entries with the
    // help of node 1 (still a majority: {0,1}). When node 2 rejoins, the
    // leader must back-fill it via nextIndex backoff so it converges.
    let mut c = Cluster::new(3);
    c.elect(0);

    // Propose two commands while node 2 can't hear anything.
    c.nodes[0].propose(b"x".to_vec());
    c.nodes[0].propose(b"y".to_vec());
    c.pump_except(&[2]); // deliver only between 0 and 1

    // {0,1} is a majority, so both entries commit even without node 2.
    assert_eq!(c.nodes[0].commit_index(), 2);
    assert_eq!(c.nodes[1].log_len(), 2);
    assert_eq!(c.nodes[2].log_len(), 0, "partitioned node saw nothing yet");

    // Heal the partition. A heartbeat tick makes the leader probe node 2,
    // discover the gap (rejection + conflict hint), back off nextIndex, and
    // resend the missing entries.
    c.nodes[0].step(Event::HeartbeatTick);
    c.pump();

    assert_eq!(c.nodes[2].log_len(), 2, "lagging node caught up");
    assert_eq!(c.nodes[2].commit_index(), 2, "and learned the commit index");
}

#[test]
fn non_leader_propose_is_rejected() {
    let mut c = Cluster::new(3);
    // Nobody elected yet: node 0 is a follower.
    assert_eq!(c.nodes[0].propose(b"nope".to_vec()), None);
}
