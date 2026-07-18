//! Cluster configuration for the sharded KV store: which replica group owns
//! each shard.
//!
//! ## The big picture (read this first if you're new to sharding)
//!
//! A single Raft group can only scale so far — every write goes through one
//! leader. To go bigger, we split the key space into **shards** and let
//! *different* Raft groups own different shards. A key is mapped to a shard by
//! hashing, and whichever group owns that shard handles the key.
//!
//! ```text
//!   key "apple"  --hash--> shard 3  --Config--> group 100  (servers A,B,C)
//!   key "banana" --hash--> shard 7  --Config--> group 200  (servers D,E,F)
//! ```
//!
//! The **shard controller** (see `ctrler.rs`) hands out `Config`s that say, for
//! this moment in time, which group owns which shard. As groups join and leave,
//! the controller produces new numbered configs and rebalances shards so the
//! load stays even.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use raft::NodeId;

/// How many shards the key space is divided into. Small and fixed so examples
/// and tests are readable; real systems use hundreds or thousands.
pub const NSHARDS: usize = 10;

/// Identifies a replica group (a whole Raft cluster). Group 0 is the reserved
/// "invalid / unassigned" group — the initial config assigns every shard to it,
/// meaning "nobody owns this yet."
pub type Gid = u64;

/// The reserved id meaning "no group owns this shard."
pub const INVALID_GID: Gid = 0;

/// Map a key to a shard number in `0..NSHARDS`. A simple, deterministic hash —
/// every server MUST compute the same shard for the same key, so we use a fixed
/// algorithm (FNV-1a) rather than Rust's randomized `DefaultHasher`.
pub fn key_to_shard(key: &str) -> usize {
    // FNV-1a, 64-bit. Deterministic across runs and machines.
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in key.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % NSHARDS as u64) as usize
}

/// A single, numbered configuration: a snapshot of "who owns what" at one point
/// in the cluster's history. Configs form a sequence (num 0, 1, 2, ...); the
/// controller only ever appends new ones.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    /// Configuration number. 0 is the initial config (all shards -> group 0).
    pub num: usize,
    /// For each shard, the group that owns it. `shards[s]` is the `Gid` owning
    /// shard `s`.
    pub shards: [Gid; NSHARDS],
    /// The members of each group: group id -> its server node ids. A
    /// `BTreeMap` (not `HashMap`) so iteration order is deterministic — vital
    /// because rebalancing runs inside the replicated state machine and every
    /// replica must produce byte-identical results.
    pub groups: BTreeMap<Gid, Vec<NodeId>>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            num: 0,
            shards: [INVALID_GID; NSHARDS],
            groups: BTreeMap::new(),
        }
    }
}

impl Config {
    /// The initial configuration: every shard belongs to the invalid group
    /// (nobody), no groups exist yet.
    pub fn initial() -> Self {
        Config::default()
    }

    /// Rebalance shards as evenly as possible across the current groups, then
    /// return the updated shard assignment. Called after Join/Leave changes the
    /// group set.
    ///
    /// ## Why this must be deterministic
    /// This runs inside the controller's replicated state machine — every
    /// replica computes it independently and they MUST agree. So we:
    ///   - iterate groups in sorted id order (via `BTreeMap` / sorted vec),
    ///   - move shards in a fixed shard order (0, 1, 2, ...).
    /// No `HashMap` iteration, no randomness.
    pub fn rebalance(&mut self) {
        let gids: Vec<Gid> = self.groups.keys().copied().collect();

        if gids.is_empty() {
            // No groups left: all shards go back to the invalid group.
            self.shards = [INVALID_GID; NSHARDS];
            return;
        }

        // First, any shard owned by a group that no longer exists (or the
        // invalid group) is "unassigned" and needs a home.
        let ngroups = gids.len();
        let base = NSHARDS / ngroups; // minimum shards per group
        let remainder = NSHARDS % ngroups; // first `remainder` groups get one extra

        // Target count per group, in sorted gid order: the first `remainder`
        // groups get `base + 1`, the rest get `base`.
        let target = |i: usize| -> usize {
            if i < remainder { base + 1 } else { base }
        };

        // Count how many shards each group currently holds (only for groups
        // that still exist).
        let mut count: BTreeMap<Gid, usize> = gids.iter().map(|&g| (g, 0)).collect();
        for &g in self.shards.iter() {
            if let Some(c) = count.get_mut(&g) {
                *c += 1;
            }
        }

        // Build a pool of shards that must be (re)assigned: those owned by the
        // invalid group or a departed group, plus shards taken from
        // over-target groups.
        let mut free: Vec<usize> = Vec::new();
        for (shard, &g) in self.shards.iter().enumerate() {
            if !count.contains_key(&g) {
                free.push(shard); // owner gone / invalid
            }
        }
        // Take surplus from over-loaded groups (deterministic: sorted gids,
        // ascending shard indices).
        for (i, &g) in gids.iter().enumerate() {
            let want = target(i);
            let have = *count.get(&g).unwrap();
            if have > want {
                let mut surplus = have - want;
                for (shard, &owner) in self.shards.iter().enumerate() {
                    if surplus == 0 {
                        break;
                    }
                    if owner == g {
                        free.push(shard);
                        surplus -= 1;
                    }
                }
                *count.get_mut(&g).unwrap() = want;
            }
        }
        free.sort_unstable();
        free.dedup();

        // Hand the free shards to under-target groups, in sorted gid order.
        let mut free_iter = free.into_iter();
        for (i, &g) in gids.iter().enumerate() {
            let want = target(i);
            let have = count.get(&g).copied().unwrap_or(0);
            for _ in have..want {
                if let Some(shard) = free_iter.next() {
                    self.shards[shard] = g;
                }
            }
        }
    }
}
