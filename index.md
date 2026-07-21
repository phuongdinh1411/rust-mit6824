---
title: Home
layout: default
nav_order: 1
---

# rust-mit6824

A from-scratch implementation of the [MIT 6.5840](https://pdos.csail.mit.edu/6.824/)
distributed-systems labs in **Rust**, built as a guided learning project:
Raft consensus, a linearizable key/value store on top of it, and a sharded
key/value store with live shard migration.

Everything runs in-process (threads + channels) and is fully tested —
**53 tests across the workspace, zero warnings.**

## The three layers

| Layer | What it is | Lab |
|-------|------------|-----|
| **Raft core** | Leader election, log replication, safety, persistence, snapshots, membership changes | 3A–3D |
| **kvraft** | A single-group, linearizable KV store with at-most-once client sessions | 4A |
| **shardkv** | A sharded KV store: a shard controller + multiple groups with **live shard migration** | 4B |

## Start here

The Raft core is taught **phase by phase** — each phase leaves the project
compiling and fully tested:

- [Tutorial overview]({{ '/docs/README' | relative_url }})
- [Phase 0 — Scaffold & core types]({{ '/docs/phase-0-scaffold' | relative_url }})
- [Phase 1 — Leader election]({{ '/docs/phase-1-election' | relative_url }})
- [Phase 2 — Log replication]({{ '/docs/phase-2-replication' | relative_url }})
- [Phase 3 — Safety]({{ '/docs/phase-3-safety' | relative_url }})
- [Phase 4 — Persistence]({{ '/docs/phase-4-persistence' | relative_url }})
- [Phase 5 — State machine & threaded runtime]({{ '/docs/phase-5-runtime' | relative_url }})
- [Phase 6 — Snapshots / log compaction]({{ '/docs/phase-6-snapshots' | relative_url }})
- [Phase 7 — Membership changes]({{ '/docs/phase-7-membership' | relative_url }})

Then the services built on top:

- [kvraft — linearizable KV on Raft]({{ '/kvraft/docs/kvraft' | relative_url }})
- [shardkv — sharded KV with live migration]({{ '/shardkv/docs/shardkv' | relative_url }}) (beginner-friendly)

## Run it

```sh
cargo test --workspace                  # everything (53 tests)
cargo run -p kvraft   --example demo    # single-group KV cluster
cargo run -p shardkv  --example demo    # sharded cluster with live migration
```

Each Raft phase also ships as its own runnable crate under `phases/` (holding
only the code that exists at the end of that phase), e.g.
`cargo test -p phase-1-election`.

---

Source on [GitHub](https://github.com/phuongdinh1411/rust-mit6824). Built with
Claude Code as a guided learning exercise.
