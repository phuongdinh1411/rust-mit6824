//! Phase 5 tests: a real, threaded, multi-node cluster.
//!
//! Unlike earlier phases (which fed events synchronously), these spin up actual
//! `RaftServer` threads wired over a `ChannelNetwork`. Timers fire on their own,
//! a leader emerges on its own, and proposals replicate on their own. Tests are
//! therefore timing-based: we poll with a timeout instead of asserting
//! instantaneously.

use std::sync::Arc;
use std::time::{Duration, Instant};

use raft_phase5::runtime::{ChannelNetwork, RaftServer};
use raft_phase5::state_machine::KvStore;
use raft_phase5::storage::MemoryStorage;

/// Spin up an `n`-node cluster with fresh in-memory storage + KV state machines.
fn start_cluster(n: u64) -> Vec<RaftServer> {
    let net = ChannelNetwork::new();
    let peers: Vec<u64> = (0..n).collect();
    (0..n)
        .map(|id| {
            RaftServer::start(
                id,
                peers.clone(),
                net.clone(),
                Arc::new(MemoryStorage::new()),
                Box::new(KvStore::new()),
                Duration::from_millis(150), // election timeout base
                Duration::from_millis(40),  // heartbeat interval
            )
        })
        .collect()
}

/// Poll until exactly one server reports itself leader, or panic after
/// `timeout`. Returns the leader's index in the vec.
fn wait_for_leader(cluster: &[RaftServer], timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let leaders: Vec<usize> = cluster
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_leader())
            .map(|(i, _)| i)
            .collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        if Instant::now() >= deadline {
            panic!("no unique leader after {timeout:?} (leaders: {leaders:?})");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn shutdown(cluster: Vec<RaftServer>) {
    for s in cluster {
        s.shutdown();
    }
}

#[test]
fn cluster_elects_a_single_leader() {
    let cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));
    assert!(leader < 3);
    shutdown(cluster);
}

#[test]
fn leader_applies_a_command_and_returns_result() {
    let cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));

    // SET returns the OLD value ("" the first time).
    let old = cluster[leader].propose_and_wait(b"SET color blue".to_vec());
    assert_eq!(old, Some(Vec::new()), "first SET returns empty old value");

    // A second SET returns the previous value.
    let prev = cluster[leader].propose_and_wait(b"SET color green".to_vec());
    assert_eq!(prev, Some(b"blue".to_vec()));

    shutdown(cluster);
}

#[test]
fn followers_reject_proposals() {
    let cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));

    // Every non-leader must return None for a proposal.
    for (i, s) in cluster.iter().enumerate() {
        if i != leader {
            assert_eq!(
                s.propose_and_wait(b"SET k v".to_vec()),
                None,
                "follower {i} must not accept proposals"
            );
        }
    }
    shutdown(cluster);
}

#[test]
fn command_replicates_to_all_state_machines() {
    let cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));

    cluster[leader].propose_and_wait(b"SET x 42".to_vec());

    // The proposal returns after it's applied on the leader; give heartbeats a
    // moment to carry the commit index to followers so they apply too.
    std::thread::sleep(Duration::from_millis(300));

    for (i, s) in cluster.iter().enumerate() {
        let v = s.read(b"GET x".to_vec());
        assert_eq!(v, b"42".to_vec(), "node {i} should have applied x=42");
    }
    shutdown(cluster);
}

#[test]
fn cluster_survives_leader_failure() {
    let mut cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));

    // Commit something under the first leader.
    cluster[leader].propose_and_wait(b"SET a 1".to_vec());

    // Kill the leader by shutting it down and removing it from the cluster.
    let dead = cluster.remove(leader);
    dead.shutdown();

    // The remaining two must elect a new leader among themselves.
    let new_leader = wait_for_leader(&cluster, Duration::from_secs(3));

    // Raft subtlety (§5.4.2): a new leader may hold `a=1` in its log but cannot
    // mark it committed until it commits an entry from its OWN term. Proposing
    // a fresh write does exactly that — and by the Log Matching Property it
    // carries the earlier entry along, so both get applied.
    cluster[new_leader].propose_and_wait(b"SET b 2".to_vec());
    assert_eq!(cluster[new_leader].read(b"GET b".to_vec()), b"2".to_vec());

    // Now the earlier committed value is visible on the new leader too.
    let carried = cluster[new_leader].read(b"GET a".to_vec());
    assert_eq!(carried, b"1".to_vec(), "committed data survives leader loss");

    shutdown(cluster);
}
