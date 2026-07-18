# rust-mit6824

A from-scratch implementation of the [MIT 6.5840 (formerly 6.824) Distributed
Systems](https://pdos.csail.mit.edu/6.824/) labs in Rust, built as a learning
project: Raft consensus, a linearizable key/value store on top of it, and a
sharded key/value store with live shard migration.

Everything is in-process (threads + channels, no real network yet) and fully
tested — **53 tests across the workspace, zero warnings.**

## What's here

| Crate | What it is | 6.5840 lab |
|-------|------------|------------|
| `raft` (root) | The Raft consensus algorithm: leader election, log replication, safety, persistence, snapshots, membership changes | 3A–3D |
| `kvraft/` | A single-group, linearizable key/value store with at-most-once client sessions | 4A |
| `shardkv/` | A sharded key/value store: a shard controller + multiple groups with **live shard migration** | 4B |

## Learn it

The `docs/` folder is a step-by-step tutorial. Start at
[`docs/README.md`](docs/README.md) — it walks the Raft core phase by phase
(0–7), then the two services. Each service has its own deep-dive:

- [`kvraft/docs/kvraft.md`](kvraft/docs/kvraft.md)
- [`shardkv/docs/shardkv.md`](shardkv/docs/shardkv.md) — beginner-friendly walkthrough of sharding + migration

## Run it

```sh
cargo test --workspace                 # everything
cargo run -p kvraft   --example demo    # single-group KV cluster
cargo run -p shardkv  --example demo    # sharded cluster with live migration
```

Built with Claude Code as a guided learning exercise.
