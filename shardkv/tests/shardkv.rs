//! End-to-end tests for the sharded KV store with LIVE shard migration.
//!
//! These build a full deployment: one controller group + several shard groups,
//! all wired through a `GroupRegistry`, each shard server running its config
//! poller. Then a `ShardKvClerk` drives it while groups Join/Leave — shards
//! migrate between groups underneath, and the client keeps working.
//!
//! Timing-based (real threads), so we poll with timeouts.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft::runtime::ChannelNetwork;
use raft::storage::{MemoryStorage, Storage};
use shardkv::config::Gid;
use shardkv::ctrler::{CtrlerClerk, ShardCtrlerServer};
use shardkv::server::{GroupRegistry, ShardKvServer};
use shardkv::client::ShardKvClerk;

const ELECTION: Duration = Duration::from_millis(150);
const HEARTBEAT: Duration = Duration::from_millis(40);
const POLL: Duration = Duration::from_millis(60);

/// A whole deployment we can drive and tear down.
struct Deployment {
    ctrler: Vec<Arc<ShardCtrlerServer>>,
    groups: HashMap<Gid, Vec<Arc<ShardKvServer>>>,
}

impl Deployment {
    /// Build a controller (3 nodes) and `group_gids.len()` shard groups (3
    /// nodes each). Node ids are globally unique across all Raft groups because
    /// they share one `ChannelNetwork`.
    fn new(group_gids: &[Gid]) -> Deployment {
        let net = ChannelNetwork::new();
        let mut next_id: u64 = 0;

        // Controller group.
        let ctrler_ids: Vec<u64> = (0..3).map(|_| { let i = next_id; next_id += 1; i }).collect();
        let ctrler: Vec<Arc<ShardCtrlerServer>> = ctrler_ids
            .iter()
            .map(|&id| {
                Arc::new(ShardCtrlerServer::start(
                    id,
                    ctrler_ids.clone(),
                    net.clone(),
                    Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                    ELECTION,
                    HEARTBEAT,
                ))
            })
            .collect();

        // Shard groups.
        let registry = GroupRegistry::new();
        let mut groups: HashMap<Gid, Vec<Arc<ShardKvServer>>> = HashMap::new();
        for &gid in group_gids {
            let ids: Vec<u64> = (0..3).map(|_| { let i = next_id; next_id += 1; i }).collect();
            let servers: Vec<Arc<ShardKvServer>> = ids
                .iter()
                .map(|&id| {
                    Arc::new(ShardKvServer::start(
                        gid,
                        id,
                        ids.clone(),
                        net.clone(),
                        Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                        ELECTION,
                        HEARTBEAT,
                    ))
                })
                .collect();
            registry.register(gid, servers.clone());
            groups.insert(gid, servers);
        }

        // Attach the registry to every server, then start pollers (unique
        // controller-client ids per server).
        let mut poll_client_id: u64 = 1;
        for servers in groups.values() {
            for s in servers {
                s.attach_registry(registry.clone());
                s.start_poller(ctrler.clone(), poll_client_id, POLL);
                poll_client_id += 1;
            }
        }

        Deployment { ctrler, groups }
    }

    fn ctrler_clerk(&self, id: u64) -> CtrlerClerk {
        CtrlerClerk::new(id, self.ctrler.clone())
    }

    fn kv_clerk(&self, id: u64) -> ShardKvClerk {
        ShardKvClerk::new(id, self.ctrler.clone(), self.groups.clone())
    }

    fn wait_ctrler_leader(&self) {
        wait(|| self.ctrler.iter().filter(|s| s.is_leader()).count() == 1);
    }

    fn wait_group_leaders(&self) {
        for servers in self.groups.values() {
            let servers = servers.clone();
            wait(move || servers.iter().filter(|s| s.is_leader()).count() == 1);
        }
    }

    fn shutdown(self) {
        for s in &self.ctrler {
            s.stop();
        }
        for servers in self.groups.values() {
            for s in servers {
                s.stop();
            }
        }
    }
}

fn wait<F: Fn() -> bool>(cond: F) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("condition not met within timeout");
}

fn one_group(gid: Gid, servers: &[u64]) -> BTreeMap<Gid, Vec<u64>> {
    let mut m = BTreeMap::new();
    m.insert(gid, servers.to_vec());
    m
}

#[test]
fn single_group_serves_all_shards() {
    let dep = Deployment::new(&[1]);
    dep.wait_ctrler_leader();
    dep.wait_group_leaders();

    // Join group 1 so it owns all shards.
    let mut admin = dep.ctrler_clerk(1);
    admin.join(one_group(1, &[3, 4, 5])); // servers list is informational here

    // Give the pollers time to pick up config 1 and mark shards Serving.
    std::thread::sleep(Duration::from_millis(400));

    let mut c = dep.kv_clerk(1);
    c.put("apple", "red");
    c.put("banana", "yellow");
    assert_eq!(c.get("apple"), "red");
    assert_eq!(c.get("banana"), "yellow");
    assert_eq!(c.append("apple", "-fruit"), "red-fruit");

    dep.shutdown();
}

#[test]
fn shards_migrate_when_second_group_joins() {
    let dep = Deployment::new(&[1, 2]);
    dep.wait_ctrler_leader();
    dep.wait_group_leaders();

    let mut admin = dep.ctrler_clerk(1);
    // Only group 1 at first: it owns everything.
    admin.join(one_group(1, &[100]));
    std::thread::sleep(Duration::from_millis(400));

    // Write a spread of keys (they hash to various shards, all on group 1).
    let mut c = dep.kv_clerk(1);
    let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for (i, k) in keys.iter().enumerate() {
        c.put(k, &format!("v{i}"));
    }

    // Now group 2 joins -> controller rebalances -> ~half the shards migrate
    // from group 1 to group 2, LIVE, via the pollers.
    admin.join(one_group(2, &[200]));

    // Wait for migration to settle: both groups reach config 2 and are stable.
    std::thread::sleep(Duration::from_millis(1500));

    // Every key must still read back correctly, regardless of which group now
    // owns its shard. The client re-routes on wrong-group automatically.
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(c.get(k), format!("v{i}"), "key {k} survived migration");
    }

    dep.shutdown();
}

#[test]
fn dedup_survives_migration() {
    let dep = Deployment::new(&[1, 2]);
    dep.wait_ctrler_leader();
    dep.wait_group_leaders();

    let mut admin = dep.ctrler_clerk(1);
    admin.join(one_group(1, &[100]));
    std::thread::sleep(Duration::from_millis(400));

    // Append to a key under group 1.
    let mut c = dep.kv_clerk(7);
    c.put("counter", "");
    c.append("counter", "x");
    assert_eq!(c.get("counter"), "x");

    // Trigger migration by adding group 2.
    admin.join(one_group(2, &[200]));
    std::thread::sleep(Duration::from_millis(1500));

    // The same client keeps appending; each logical append lands exactly once
    // even though the owning group (and thus the dedup table) migrated.
    for _ in 0..5 {
        c.append("counter", "x");
    }
    assert_eq!(c.get("counter"), "xxxxxx", "6 appends total, none lost or doubled");

    dep.shutdown();
}
