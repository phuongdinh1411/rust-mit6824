//! A sharded, fault-tolerant key/value store (MIT 6.5840 Lab 4B).
//!
//! Built on the `raft` crate. See `docs/shardkv.md` for the full walkthrough.
//! Modules are added phase by phase; `config` comes first.

pub mod client;
pub mod config;
pub mod ctrler;
pub mod server;
pub mod shard;

pub use client::ShardKvClerk;
pub use config::{Config, Gid, INVALID_GID, NSHARDS, key_to_shard};
pub use ctrler::{CtrlerClerk, ShardCtrlerServer};
pub use server::{GroupRegistry, ShardKvServer};
pub use shard::{ClientOp, ClientOpKind, ShardCommand, ShardKvStore, ShardStatus};

#[cfg(test)]
mod config_tests {
    use super::config::*;

    fn cfg_with_groups(gids: &[Gid]) -> Config {
        let mut c = Config::initial();
        for &g in gids {
            c.groups.insert(g, vec![g * 10]); // dummy server ids
        }
        c
    }

    #[test]
    fn rebalance_spreads_evenly() {
        let mut c = cfg_with_groups(&[1, 2]);
        c.rebalance();
        // 10 shards over 2 groups -> 5 and 5.
        let n1 = c.shards.iter().filter(|&&g| g == 1).count();
        let n2 = c.shards.iter().filter(|&&g| g == 2).count();
        assert_eq!(n1, 5);
        assert_eq!(n2, 5);
        // No shard left unassigned.
        assert!(c.shards.iter().all(|&g| g != INVALID_GID));
    }

    #[test]
    fn rebalance_handles_remainder() {
        let mut c = cfg_with_groups(&[1, 2, 3]);
        c.rebalance();
        // 10 over 3 -> 4,3,3 (first group gets the extra).
        let counts: Vec<usize> = [1, 2, 3]
            .iter()
            .map(|&g| c.shards.iter().filter(|&&x| x == g).count())
            .collect();
        assert_eq!(counts.iter().sum::<usize>(), NSHARDS);
        let mut sorted = counts.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![3, 3, 4]);
    }

    #[test]
    fn rebalance_is_deterministic() {
        // Same inputs -> byte-identical output, every time (critical for the
        // replicated state machine).
        let mut a = cfg_with_groups(&[7, 3, 9, 1]);
        let mut b = cfg_with_groups(&[7, 3, 9, 1]);
        a.rebalance();
        b.rebalance();
        assert_eq!(a.shards, b.shards);
    }

    #[test]
    fn rebalance_after_leave_reassigns_orphans() {
        let mut c = cfg_with_groups(&[1, 2]);
        c.rebalance();
        // Group 2 leaves.
        c.groups.remove(&2);
        c.rebalance();
        // All shards now belong to group 1.
        assert!(c.shards.iter().all(|&g| g == 1));
    }

    #[test]
    fn empty_groups_all_invalid() {
        let mut c = Config::initial();
        c.rebalance();
        assert!(c.shards.iter().all(|&g| g == INVALID_GID));
    }

    #[test]
    fn key_to_shard_is_stable_and_in_range() {
        for key in ["apple", "banana", "", "a very long key here"] {
            let s = key_to_shard(key);
            assert!(s < NSHARDS);
            assert_eq!(s, key_to_shard(key), "same key -> same shard");
        }
    }
}
