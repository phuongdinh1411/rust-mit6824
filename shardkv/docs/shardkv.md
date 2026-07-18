---
title: shardkv — Sharded KV
layout: default
nav_order: 4
---

# Sharded KV Store — A Beginner's Walkthrough

This is the most advanced project in the series (MIT 6.5840 **Lab 4B**). If
you've followed the Raft docs and the single-group KV doc, you have everything
you need. This walkthrough assumes **no prior knowledge of sharding** and builds
up slowly, with concrete examples.

> **Where the code is:** the `shardkv/` crate. Run the tests with
> `cargo test -p shardkv` and the live demo with
> `cargo run -p shardkv --example demo`.

---

## Part 1 — Why shard at all?

Our single-group KV store (the `kvraft` crate) is correct and fault-tolerant,
but it has a ceiling: **every write goes through one leader.** One machine's CPU,
memory, and network cap the whole system. If you have a terabyte of data or a
million writes a second, one Raft group can't keep up.

**Sharding** is the fix: split the data into pieces ("shards") and let
*different* Raft groups own different pieces. Now the work is spread out — ten
groups can hold ten times the data and serve ten times the writes.

```text
  ┌─────────────────────────────────────────────────────────┐
  │                     the whole key space                   │
  │  shard0 shard1 shard2 shard3 shard4 ... shard9  (NSHARDS)  │
  └─────────────────────────────────────────────────────────┘
        │        │        │                    │
        └───┬────┘        └────────┬───────────┘
            ▼                       ▼
     Group 1 (Raft)          Group 2 (Raft)
     nodes A,B,C             nodes D,E,F
     owns shards 0-4         owns shards 5-9
```

Two new questions appear that a single group never had to answer:

1. **Who owns what?** Something must decide which group owns which shard, and
   change that decision as groups come and go. That's the **shard controller**.
2. **How does data move?** When ownership changes, the actual key/value data has
   to move from the old owner to the new one — ideally without downtime. That's
   **shard migration**, the hard part.

---

## Part 2 — Keys, shards, and the mapping

A **shard** is just a bucket of keys. We fix the number of shards up front
(`NSHARDS = 10` here — small so it's easy to follow). Each key belongs to exactly
one shard, decided by hashing:

```rust
// shardkv/src/config.rs
pub fn key_to_shard(key: &str) -> usize {
    // FNV-1a hash, then mod NSHARDS. DETERMINISTIC — every server must map a
    // key to the same shard, so we can't use Rust's randomized hasher.
    ...
    (hash % NSHARDS as u64) as usize
}
```

> **Beginner note — why not `HashMap`'s default hasher?** Rust randomizes it per
> process for security, so two servers would disagree on which shard a key is in.
> We need a *fixed* algorithm. FNV-1a is tiny and deterministic.

So: `"apple"` might hash to shard 3, `"banana"` to shard 7. The *shard* never
changes for a key; only *which group owns that shard* changes over time.

---

## Part 3 — The shard controller (who owns what)

The controller is a **separate little service** that stores the ownership map.
It's replicated with its own Raft group (yes — Raft inside a project about Raft;
that's the point, we reuse it). Its whole job is to hand out **configurations**.

A `Config` is one snapshot of ownership:

```rust
// shardkv/src/config.rs
pub struct Config {
    pub num: usize,                       // config #0, #1, #2, ...
    pub shards: [Gid; NSHARDS],           // shards[3] = 1  means "shard 3 -> group 1"
    pub groups: BTreeMap<Gid, Vec<NodeId>>, // group id -> its server node ids
}
```

Configs form a numbered sequence. Config 0 is the empty start (nobody owns
anything). Each admin action produces the *next* config:

| Command | Effect |
|---------|--------|
| `Join`  | add groups, then **rebalance** shards evenly across all groups |
| `Leave` | remove groups, reassign their shards to the survivors |
| `Move`  | force one shard to a specific group |
| `Query` | read a config (by number, or the latest) |

### Rebalancing, and why it must be deterministic

When groups join or leave, we spread shards as evenly as possible:

```text
1 group  → it gets all 10 shards
2 groups → 5 and 5
3 groups → 4, 3, 3   (the extra shard goes to the lowest group id)
```

This calculation runs **inside the controller's replicated state machine**, on
every replica independently. If two replicas computed *different* assignments,
they'd diverge and consensus would break. So `Config::rebalance` is carefully
deterministic: it iterates groups in **sorted id order** and moves shards in
**ascending shard order** — never over a `HashMap` (whose order is random).

> This is a recurring theme: **anything a state machine computes must be
> deterministic**, because it runs identically on every node.

The controller reuses the exact same `(client_id, seq)` de-duplication you built
in `kvraft` — see `ctrler.rs`.

---

## Part 4 — The shard groups (who holds the data)

Each shard group is a full Raft cluster running `ShardKvStore` as its state
machine. Beyond the key/value data, the store tracks, **per shard**, a *status*:

```rust
// shardkv/src/shard.rs
pub enum ShardStatus {
    NotOwned,  // not ours — reject client requests
    Serving,   // ours AND we have the data — serve reads/writes
    Pulling,   // ours per the new config, but we're still fetching the data
    BePulled,  // was ours, given away; hold the data until the new owner takes it
}
```

A client request for a key is served **only if** the shard is `Serving` *and*
the current config says this group owns it. Otherwise the store returns a
"wrong group" reply and the client re-routes (Part 6).

---

## Part 5 — Live migration (the hard part), step by step

When the controller publishes a new config, some shards change owners. We can't
teleport the data, so each moving shard walks through the statuses above. Here is
the **complete life of one shard** moving from group 1 to group 2:

```text
Config N: shard 3 owned by group 1        Config N+1: shard 3 owned by group 2

 GROUP 1 (old owner)                        GROUP 2 (new owner)
 ───────────────────                        ───────────────────
 status[3] = Serving                        status[3] = NotOwned
        │                                            │
        │  both groups' pollers see config N+1       │
        ▼                                            ▼
 status[3] = BePulled  (freeze the data)     status[3] = Pulling (need data)
        │                                            │
        │   group 2 asks group 1: "give me shard 3"  │
        │◄───────────────────────────────────────────┤  (handle_pull)
        │   returns shard 3's data + dedup table      │
        │────────────────────────────────────────────►
        │                                            │  commit InstallShard
        │                                     status[3] = Serving  ✔ now serving!
        │   group 2 says: "got it, you can delete"    │
        │◄───────────────────────────────────────────┤  (handle_delete)
   commit DeleteShard                                 │
 status[3] = NotOwned  (data freed)                   │
```

Every arrow that changes replicated state goes **through that group's Raft log**
(the `NewConfig`, `InstallShard`, `DeleteShard` commands in `ShardCommand`), so
all three replicas of each group agree. The cross-group arrows (`handle_pull`,
`handle_delete`) are in-process method calls via the shared `GroupRegistry` —
our stand-in for network RPCs.

### The two rules that make this tractable

Migration has a reputation for being a nest of race conditions. Two simple rules
tame almost all of them:

1. **One config at a time.** A group at config N only moves to N+1 — never skips.
   `apply_new_config` refuses any config that isn't `current + 1`.
2. **Only advance when stable.** A group won't start moving to the next config
   until *every* shard is settled (none `Pulling` or `BePulled`). `is_stable()`
   checks this; the poller only proposes `NewConfig` when it's true.

Together: a group finishes all of one move before starting the next. Much easier
to reason about — and to test.

### Who drives it? The config poller

Each shard server runs a background thread (`start_poller`) that, **only on the
leader**, wakes up periodically and:

```text
read our migration status
 ├─ if NOT stable  → for each shard we're Pulling:
 │                     find its old owner (from config N-1),
 │                     pull the data, commit InstallShard,
 │                     then tell the old owner to DeleteShard
 └─ if stable      → ask the controller for config (our_num + 1);
                      if it exists, commit NewConfig to begin the next move
```

The poller only *proposes* to Raft; Raft + the state machine decide what
actually happens. Followers do nothing here — they just apply the committed
commands like always.

### Dedup survives the move

The at-most-once session table travels *with* the shard data during a pull, and
the receiver merges it (keeping the higher `seq` per client). So a client whose
request was applied on the old owner won't have it re-applied after the shard
lands on the new owner. The `dedup_survives_migration` test pins this down.

---

## Part 6 — The client (`ShardKvClerk`)

From the app's view it's just `get` / `put` / `append`. Underneath:

```text
1. shard = key_to_shard(key)
2. gid   = my_cached_config.shards[shard]     // who owns it?
3. send the op to that group's servers (try replicas to find the leader)
4. got a result?          → done
   got "wrong group"?     → re-query the controller for the latest config,
                             then retry the SAME op (same seq → dedup-safe)
```

The client caches the config and only refreshes it when a group says "not mine"
— which happens naturally right after a migration. Because the op keeps its
`(client_id, seq)` across every retry and re-route, moving between groups is
safe.

---

## Part 7 — Putting it together (the demo)

`cargo run -p shardkv --example demo` builds a controller + two groups, writes
five keys through group 1 (which owns everything), then `Join`s group 2 so shards
rebalance and migrate live — and reads every key back correctly afterward. The
`shards_migrate_when_second_group_joins` test does the same assertion
automatically.

```text
controller (3 nodes)          group 1 (3 nodes)        group 2 (3 nodes)
      │                             │                        │
  Query/Join/Leave              pollers watch            pollers watch
      │                          controller               controller
      └──────────── ShardKvClerk routes here ─────────────┘
```

---

## Tests (`shardkv/tests/`)

| File | Proves |
|------|--------|
| `ctrler.rs` | controller: initial/join/leave/move/query + even, deterministic rebalance |
| `shardkv.rs` → `single_group_serves_all_shards` | end-to-end ops on one group |
| `shardkv.rs` → `shards_migrate_when_second_group_joins` | **live migration**: keys survive a rebalance |
| `shardkv.rs` → `dedup_survives_migration` | at-most-once holds across a shard move |
| plus `config` unit tests in `src/lib.rs` | rebalance math |

## Verify

```sh
cargo test -p shardkv                 # controller + config + migration tests
cargo run -p shardkv --example demo   # watch a live migration
cargo test --workspace                # everything: raft + kvraft + shardkv
```

---

## Honest scope notes (what a production system adds)

This is a real, working live-migration implementation, but kept teachable:

- **Cross-group "RPC" is in-process** (a shared `GroupRegistry` of `Arc`s), like
  the rest of the project. Real deployments use TCP; the seam is the same.
- **Pull reads are leader-local** (the `BePulled` data is frozen, so this is
  safe) rather than routed through Raft — a common, acceptable simplification.
- **No shard-level snapshots yet:** the store snapshots whole. Fine at this
  scale.
- **Reconfiguration is conservative** (one config at a time, fully stable
  between). Production systems overlap moves for speed; correctness first here.

## Checkpoint (test your understanding)

1. Why must `Config::rebalance` be deterministic? What would break otherwise?
2. Walk through the four `ShardStatus` values a shard passes through when it
   moves from group A to group B.
3. Why does a group refuse to advance to config N+2 before finishing N+1?
4. When a client gets "wrong group," what does it do — and why is retrying the
   *same* `(client_id, seq)` safe?
