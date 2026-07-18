//! Tests for the shard controller: a replicated config service.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft::runtime::ChannelNetwork;
use raft::storage::{MemoryStorage, Storage};
use shardkv::config::{Gid, INVALID_GID, NSHARDS};
use shardkv::ctrler::{CtrlerClerk, ShardCtrlerServer};

fn start_ctrler(n: u64) -> Vec<Arc<ShardCtrlerServer>> {
    let net = ChannelNetwork::new();
    let peers: Vec<u64> = (0..n).collect();
    (0..n)
        .map(|id| {
            Arc::new(ShardCtrlerServer::start(
                id,
                peers.clone(),
                net.clone(),
                Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
                Duration::from_millis(150),
                Duration::from_millis(40),
            ))
        })
        .collect()
}

fn wait_for_leader(servers: &[Arc<ShardCtrlerServer>], timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if servers.iter().filter(|s| s.is_leader()).count() == 1 {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("no unique controller leader");
}

fn stop(servers: Vec<Arc<ShardCtrlerServer>>) {
    for s in servers {
        s.stop();
    }
}

fn groups(spec: &[(Gid, &[u64])]) -> BTreeMap<Gid, Vec<u64>> {
    spec.iter()
        .map(|(g, servers)| (*g, servers.to_vec()))
        .collect()
}

#[test]
fn initial_config_is_empty() {
    let servers = start_ctrler(3);
    wait_for_leader(&servers, Duration::from_secs(3));
    let mut clerk = CtrlerClerk::new(1, servers.clone());

    let c = clerk.query_latest();
    assert_eq!(c.num, 0);
    assert!(c.shards.iter().all(|&g| g == INVALID_GID));
    assert!(c.groups.is_empty());

    stop(servers);
}

#[test]
fn join_assigns_all_shards() {
    let servers = start_ctrler(3);
    wait_for_leader(&servers, Duration::from_secs(3));
    let mut clerk = CtrlerClerk::new(1, servers.clone());

    clerk.join(groups(&[(1, &[10, 11, 12])]));
    let c = clerk.query_latest();
    assert_eq!(c.num, 1);
    // One group -> it owns every shard.
    assert!(c.shards.iter().all(|&g| g == 1));

    // Add a second group; shards should split ~evenly.
    clerk.join(groups(&[(2, &[20, 21, 22])]));
    let c = clerk.query_latest();
    assert_eq!(c.num, 2);
    let n1 = c.shards.iter().filter(|&&g| g == 1).count();
    let n2 = c.shards.iter().filter(|&&g| g == 2).count();
    assert_eq!(n1 + n2, NSHARDS);
    assert!(n1 >= 4 && n2 >= 4, "roughly even: {n1}/{n2}");

    stop(servers);
}

#[test]
fn leave_reassigns_shards() {
    let servers = start_ctrler(3);
    wait_for_leader(&servers, Duration::from_secs(3));
    let mut clerk = CtrlerClerk::new(1, servers.clone());

    clerk.join(groups(&[(1, &[10]), (2, &[20])]));
    clerk.leave(vec![1]);
    let c = clerk.query_latest();
    // Group 1 gone; group 2 owns everything.
    assert!(c.shards.iter().all(|&g| g == 2));

    stop(servers);
}

#[test]
fn move_reassigns_one_shard() {
    let servers = start_ctrler(3);
    wait_for_leader(&servers, Duration::from_secs(3));
    let mut clerk = CtrlerClerk::new(1, servers.clone());

    clerk.join(groups(&[(1, &[10]), (2, &[20])]));
    clerk.move_shard(0, 2);
    let c = clerk.query_latest();
    assert_eq!(c.shards[0], 2, "shard 0 forced to group 2");

    stop(servers);
}

#[test]
fn query_by_number_returns_history() {
    let servers = start_ctrler(3);
    wait_for_leader(&servers, Duration::from_secs(3));
    let mut clerk = CtrlerClerk::new(1, servers.clone());

    clerk.join(groups(&[(1, &[10])])); // config 1
    clerk.join(groups(&[(2, &[20])])); // config 2

    assert_eq!(clerk.query(0).num, 0);
    assert_eq!(clerk.query(1).num, 1);
    assert!(clerk.query(1).shards.iter().all(|&g| g == 1));
    assert_eq!(clerk.query(usize::MAX).num, 2);

    stop(servers);
}
