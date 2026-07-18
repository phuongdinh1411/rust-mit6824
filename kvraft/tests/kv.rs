//! Integration tests for the KV-on-Raft service.
//!
//! These spin up a real threaded 3-node cluster (via the raft runtime), then
//! drive it through a `Clerk`. The headline tests are `dedup_*` and
//! `survives_leader_failure`: they prove linearizable, at-most-once behavior —
//! the whole reason this layer exists.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kvraft::server::KvServer;
use kvraft::{Clerk, Op, OpKind};
use raft::runtime::ChannelNetwork;
use raft::storage::{MemoryStorage, Storage};

/// Build an `n`-node KV cluster; return the servers as shared handles plus the
/// shared network and each node's storage (so we can simulate restart).
fn start_cluster(n: u64) -> (Vec<Arc<KvServer>>, ChannelNetwork, Vec<Arc<MemoryStorage>>) {
    let net = ChannelNetwork::new();
    let peers: Vec<u64> = (0..n).collect();
    let mut servers = Vec::new();
    let mut storages = Vec::new();
    for id in 0..n {
        let storage = Arc::new(MemoryStorage::new());
        storages.push(storage.clone());
        let s = KvServer::start(
            id,
            peers.clone(),
            net.clone(),
            storage as Arc<dyn Storage>,
            Duration::from_millis(150),
            Duration::from_millis(40),
        );
        servers.push(Arc::new(s));
    }
    (servers, net, storages)
}

fn wait_for_leader(servers: &[Arc<KvServer>], timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let leaders: Vec<usize> = servers
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_leader())
            .map(|(i, _)| i)
            .collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        if Instant::now() >= deadline {
            panic!("no unique leader after {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Stop every server. Uses `stop()` (signal-only) so it works even while the
/// test still holds shared `Arc` handles.
fn shutdown(servers: Vec<Arc<KvServer>>) {
    for s in servers {
        s.stop();
    }
}

#[test]
fn basic_put_get_append() {
    let (servers, _net, _st) = start_cluster(3);
    wait_for_leader(&servers, Duration::from_secs(3));

    let mut clerk = Clerk::new(1, servers.clone());
    clerk.put("name", "ada");
    assert_eq!(clerk.get("name"), "ada");

    clerk.append("name", "-lovelace");
    assert_eq!(clerk.get("name"), "ada-lovelace");

    // Reading a missing key returns empty.
    assert_eq!(clerk.get("missing"), "");

    shutdown(servers);
}

#[test]
fn duplicate_op_applied_at_most_once() {
    // The core linearizability property. Submit the *same* Op (same client_id +
    // seq) twice directly to the leader, bypassing the Clerk's seq increment.
    // The Append must take effect exactly once.
    let (servers, _net, _st) = start_cluster(3);
    let leader = wait_for_leader(&servers, Duration::from_secs(3));

    let op = Op {
        client_id: 42,
        seq: 1,
        kind: OpKind::Append,
        key: "log".to_string(),
        value: "X".to_string(),
    };

    // First submit: applies, returns the new value "X".
    let r1 = servers[leader].submit(&op).expect("leader should accept");
    assert_eq!(r1, "X");

    // Second submit of the identical op: recognized as a duplicate, returns the
    // cached result and does NOT append again.
    let r2 = servers[leader].submit(&op).expect("leader should accept");
    assert_eq!(r2, "X", "duplicate returns cached result, not \"XX\"");

    // Confirm via a fresh linearizable read through a Clerk.
    let mut clerk = Clerk::new(99, servers.clone());
    assert_eq!(clerk.get("log"), "X", "append happened exactly once");

    shutdown(servers);
}

#[test]
fn clerk_retries_are_deduped() {
    // A higher-level version: two Clerks, interleaved appends, and we check the
    // final value reflects each logical append exactly once even though the
    // Clerk may retry across servers internally.
    let (servers, _net, _st) = start_cluster(3);
    wait_for_leader(&servers, Duration::from_secs(3));

    let mut a = Clerk::new(1, servers.clone());
    let mut b = Clerk::new(2, servers.clone());

    a.put("k", "");
    for _ in 0..5 {
        a.append("k", "a");
        b.append("k", "b");
    }
    // 5 a's and 5 b's appended; order interleaves but count is exact.
    let final_val = a.get("k");
    assert_eq!(final_val.matches('a').count(), 5);
    assert_eq!(final_val.matches('b').count(), 5);
    assert_eq!(final_val.len(), 10);

    shutdown(servers);
}

#[test]
fn survives_leader_failure() {
    let (servers, _net, _st) = start_cluster(3);
    let leader = wait_for_leader(&servers, Duration::from_secs(3));

    let mut clerk = Clerk::new(7, servers.clone());
    clerk.put("k", "v1");
    assert_eq!(clerk.get("k"), "v1");

    // Crash the leader (signal-only stop; the Clerk still references it and
    // will fail over to a survivor).
    servers[leader].stop();

    // Survivors elect a new leader.
    let survivors: Vec<Arc<KvServer>> = servers
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, s)| s.clone())
        .collect();
    wait_for_leader(&survivors, Duration::from_secs(3));

    // The same Clerk keeps working: committed data survived, and new writes go
    // through (its retry loop finds the new leader). Reusing the Clerk also
    // exercises that its cached seq / leader hint recover gracefully.
    assert_eq!(clerk.get("k"), "v1", "committed data survived failover");
    clerk.put("k", "v2");
    assert_eq!(clerk.get("k"), "v2");

    shutdown(servers);
}

#[test]
fn snapshot_and_dedup_survive_restart() {
    // Single-node cluster: deterministic (self-elects, commits immediately).
    // Write data, then compact into a snapshot, then "restart" the node from
    // the SAME storage and confirm both the KV data AND the dedup session table
    // were restored from the snapshot.
    let net = ChannelNetwork::new();
    let storage = Arc::new(MemoryStorage::new());
    let peers = vec![0u64];

    {
        let s = KvServer::start(
            0,
            peers.clone(),
            net.clone(),
            storage.clone() as Arc<dyn Storage>,
            Duration::from_millis(150),
            Duration::from_millis(40),
        );
        let s = Arc::new(s);
        wait_for_leader(std::slice::from_ref(&s), Duration::from_secs(3));

        // Apply a Put and an Append under a known (client_id, seq).
        let put = Op { client_id: 5, seq: 1, kind: OpKind::Put, key: "k".into(), value: "a".into() };
        s.submit(&put).unwrap();
        let append = Op { client_id: 5, seq: 2, kind: OpKind::Append, key: "k".into(), value: "b".into() };
        assert_eq!(s.submit(&append).unwrap(), "ab");

        // Fold everything applied into a snapshot, then crash.
        s.compact();
        s.stop();
    }

    // Restart from the same storage. `RaftServer` rehydrates the KV store from
    // the snapshot via `StateMachine::restore`.
    let s2 = KvServer::start(
        0,
        peers,
        net,
        storage as Arc<dyn Storage>,
        Duration::from_millis(150),
        Duration::from_millis(40),
    );
    let s2 = Arc::new(s2);
    wait_for_leader(std::slice::from_ref(&s2), Duration::from_secs(3));

    // Data survived.
    let mut clerk = Clerk::new(1, vec![s2.clone()]);
    assert_eq!(clerk.get("k"), "ab", "KV data restored from snapshot");

    // Dedup table survived: re-submitting the OLD append (client 5, seq 2) must
    // be recognized as a duplicate and NOT append "b" again.
    let dup = Op { client_id: 5, seq: 2, kind: OpKind::Append, key: "k".into(), value: "b".into() };
    let r = s2.submit(&dup).unwrap();
    assert_eq!(r, "ab", "duplicate after restart returns cached result, no re-append");
    assert_eq!(clerk.get("k"), "ab", "value unchanged by the duplicate");

    s2.stop();
}
