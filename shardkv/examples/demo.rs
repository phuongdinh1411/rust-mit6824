//! A runnable demo of the sharded KV store with live migration.
//!
//!   cargo run -p shardkv --example demo
//!
//! Starts a controller + two shard groups, writes some keys, then adds the
//! second group so shards migrate live, and shows the data still reads back.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft::runtime::ChannelNetwork;
use raft::storage::{MemoryStorage, Storage};
use shardkv::client::ShardKvClerk;
use shardkv::config::Gid;
use shardkv::ctrler::{CtrlerClerk, ShardCtrlerServer};
use shardkv::server::{GroupRegistry, ShardKvServer};

fn wait<F: Fn() -> bool>(cond: F) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn main() {
    let net = ChannelNetwork::new();
    let election = Duration::from_millis(150);
    let heartbeat = Duration::from_millis(40);
    let poll = Duration::from_millis(60);
    let mut next_id = 0u64;
    let mut fresh = || {
        let i = next_id;
        next_id += 1;
        i
    };

    // Controller (3 nodes).
    let cids: Vec<u64> = (0..3).map(|_| fresh()).collect();
    let ctrler: Vec<Arc<ShardCtrlerServer>> = cids
        .iter()
        .map(|&id| {
            Arc::new(ShardCtrlerServer::start(
                id,
                cids.clone(),
                net.clone(),
                Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                election,
                heartbeat,
            ))
        })
        .collect();

    // Two shard groups (gids 1 and 2), 3 nodes each.
    let registry = GroupRegistry::new();
    let mut groups: HashMap<Gid, Vec<Arc<ShardKvServer>>> = HashMap::new();
    for gid in [1u64, 2u64] {
        let ids: Vec<u64> = (0..3).map(|_| fresh()).collect();
        let servers: Vec<Arc<ShardKvServer>> = ids
            .iter()
            .map(|&id| {
                Arc::new(ShardKvServer::start(
                    gid,
                    id,
                    ids.clone(),
                    net.clone(),
                    Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                    election,
                    heartbeat,
                ))
            })
            .collect();
        registry.register(gid, servers.clone());
        groups.insert(gid, servers);
    }
    let mut pid = 1u64;
    for servers in groups.values() {
        for s in servers {
            s.attach_registry(registry.clone());
            s.start_poller(ctrler.clone(), pid, poll);
            pid += 1;
        }
    }

    wait(|| ctrler.iter().any(|s| s.is_leader()));
    for servers in groups.values() {
        let servers = servers.clone();
        wait(move || servers.iter().any(|s| s.is_leader()));
    }

    let mut admin = CtrlerClerk::new(1, ctrler.clone());
    let mut client = ShardKvClerk::new(1, ctrler.clone(), groups.clone());

    // Start with only group 1.
    let mut g1 = BTreeMap::new();
    g1.insert(1u64, vec![]);
    admin.join(g1);
    std::thread::sleep(Duration::from_millis(400));
    println!("group 1 joined; it now owns all shards");

    for k in ["apple", "banana", "cherry", "date", "elderberry"] {
        client.put(k, &format!("{}!", k));
    }
    println!("wrote 5 keys via group 1");

    // Add group 2 -> shards rebalance and migrate live.
    let mut g2 = BTreeMap::new();
    g2.insert(2u64, vec![]);
    admin.join(g2);
    println!("group 2 joined; shards migrating live...");
    std::thread::sleep(Duration::from_millis(1500));

    println!("reading everything back after migration:");
    for k in ["apple", "banana", "cherry", "date", "elderberry"] {
        println!("  {k} = {:?}", client.get(k));
    }

    for s in &ctrler {
        s.stop();
    }
    for servers in groups.values() {
        for s in servers {
            s.stop();
        }
    }
    println!("done.");
}
