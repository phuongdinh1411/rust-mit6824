---
title: Raft Tutorial
layout: default
nav_order: 2
has_children: true
---

# Building Raft in Rust — Guided Tutorial

A step-by-step, phase-by-phase implementation of the [Raft consensus
algorithm](https://raft.github.io/raft.pdf), written to teach both Raft and
idiomatic Rust.

## How to use these docs

Each phase has its own document. Read the doc, then read the code it points to,
then run the tests. Every phase leaves the project **compiling and fully
tested** — you always have a working system.

### How the code maps to the phases (read this once)

There's one thing to understand before you start:

**The docs build the code incrementally, phase by phase; the source is the
final, merged result.** There is no "Phase 1 version" of `src/node.rs` on disk —
there is one `src/node.rs` (~920 lines) that already contains election,
replication, safety, persistence, snapshots, *and* membership, all integrated.

Each phase document shows the code **as it grows at that step**: it presents the
structs and functions you'd write *for that phase*, then each later phase shows
mostly the **delta** — the fields and functions it *adds or changes* on top of
the previous phase. So a snippet in Phase 1 is the genuine Phase-1 version
(simpler than the final file), and later phases explain how it evolves into what
you'll ultimately find in `src/`. For example:

- Phase 1's `RaftNode` has a plain `peers: Vec<NodeId>` and a `votes_received:
  usize` counter.
- Phase 7 (membership) *changes* those to `config: ClusterConfig` and
  `votes_received: HashSet<NodeId>`, and says so explicitly as its delta — that's
  where the generalization is introduced and motivated.

So: **read the phases in order and the code accumulates**; by Phase 7 the
snippets match `src/` verbatim. If you jump straight to a late phase, read its
"what changes this phase" framing to see what it assumes from earlier. When you
want the whole integrated picture, open the named symbol in `src/`.

### Runnable code for each phase

You don't have to reconstruct the intermediate versions yourself — each phase
also ships as a **self-contained, runnable crate** under `phases/`, holding
*only* the code that exists at the end of that phase:

```sh
cargo test -p phase-1-election      # 8 tests
cargo test -p phase-2-replication   # 5
cargo test -p phase-3-safety        # 6
cargo test -p phase-4-persistence   # 3
cargo test -p phase-5-runtime       # 5 (threaded)
cargo test -p phase-6-snapshots     # 3
cargo test -p phase-7-membership    # 4  (== the final src/)
```

Each phase crate's library is named `raft_phaseN`, so its tests and the doc
snippets for that phase read `use raft_phaseN::…`. The top-level `raft` crate
(`src/`) remains the fully-integrated reference that `kvraft`/`shardkv` build on;
`phases/phase-7-membership` is a copy of it. `cargo test --workspace` runs
everything at once.

| Phase | Document | What you build |
|-------|----------|----------------|
| 0 | [phase-0-scaffold.md](phase-0-scaffold) | Project layout, core types, RPC message shapes |
| 1 | [phase-1-election.md](phase-1-election) | Leader election: terms, timers, RequestVote |
| 2 | [phase-2-replication.md](phase-2-replication) | Log replication, commit index, catch-up |
| 3 | [phase-3-safety.md](phase-3-safety) | Election restriction + commit safety |
| 4 | [phase-4-persistence.md](phase-4-persistence) | Surviving crash + restart |
| 5 | [phase-5-runtime.md](phase-5-runtime) | State machine, client interaction, threaded runtime |
| 6 | [phase-6-snapshots.md](phase-6-snapshots) | Log compaction / snapshots |
| 7 | [phase-7-membership.md](phase-7-membership) | Cluster membership changes |

## Building on Raft: the services (MIT 6.5840 Labs)

Once the Raft core is done, two services are built on top of it, each in its own
workspace crate:

| Crate | Doc | What it is |
|-------|-----|------------|
| `kvraft/` | [kvraft/docs/kvraft.md](../kvraft/docs/kvraft) | A single-group, linearizable key/value store with at-most-once client sessions (Lab 4A) |
| `shardkv/` | [shardkv/docs/shardkv.md](../shardkv/docs/shardkv) | A **sharded** KV store: a shard controller + multiple groups with **live shard migration** (Lab 4B) — beginner-friendly walkthrough |

Run everything with `cargo test --workspace`. Each service has a runnable demo:
`cargo run -p kvraft --example demo` and `cargo run -p shardkv --example demo`.

## The one design decision that shapes everything

**A single thread owns the `RaftNode`. It reacts to `Event`s, one at a time.**

```
   timer fires ─┐
   RPC arrives ─┼──►  RaftNode::step(event)  ──► outbound messages (via Transport)
   client req  ─┘         (single owner,
                           no locks, no races)
```

Timers and the network both become `Event`s fed to `step()`. The Raft core is
therefore a **synchronous, single-threaded state machine** — which is why every
test in this project runs without spawning a thread. Distributed-systems bugs
become deterministic, reproducible unit tests. This is the same architecture
used by production Raft libraries (etcd's raft, TiKV's raft-rs) and the MIT
6.824 labs.

## Source map

```
src/
├── lib.rs               crate root: module wiring + re-exports
├── types.rs             Term, LogIndex, NodeId, Role, LogEntry,
│                        Command, ClusterConfig                      (Phase 0, 7)
├── rpc.rs               RequestVote / AppendEntries / InstallSnapshot (Phase 0, 6)
├── transport.rs         Event enum, Message enum, Transport trait     (Phase 1)
├── node.rs              RaftNode — the state machine                  (Phases 1-7)
├── memory_transport.rs  MemoryTransport: records sent messages in an
│                        `outbox`, read back via `drain()` / `len()`   (Phase 1)
├── storage.rs           Storage trait, Memory + File backends         (Phase 4)
├── state_machine.rs     StateMachine trait, KvStore                   (Phase 5)
└── runtime.rs           RaftServer, ChannelNetwork (threads+timers)   (Phase 5)
tests/
├── election.rs          Phase 1 tests (8)
├── replication.rs       Phase 2 tests (5)
├── safety.rs            Phase 3 tests (6)
├── persistence.rs       Phase 4 tests (3)
├── cluster.rs           Phase 5 tests (5, threaded)
├── snapshot.rs          Phase 6 tests (3)
└── membership.rs        Phase 7 tests (4)
```

**34 tests total, all passing.**

## Roadmap / TODO

The Raft *algorithm* is complete and tested for its core properties (election,
replication, safety, persistence, snapshots, membership). What remains falls
into three buckets. Suggested order top-to-bottom: correctness refinements
first (they cause user-visible wrong behavior), then performance, then
deployment.

### Correctness refinements

- [ ] **Election-timer reset on leader contact.** The timer currently fires on a
      fixed period regardless of whether a leader is alive, so a healthy
      follower can start a spurious election and bump the term (needless leader
      churn). Reset the timer on every valid `AppendEntries` / granted vote.
      _Where:_ `src/runtime.rs` (timer thread) — likely a `recv_timeout` loop
      that restarts on a "heard from leader" signal. Small, high value.
- [ ] **Linearizable reads.** `read()` is a local query — a stale or partitioned
      ex-leader can return old data. Route reads through the log, or implement
      the read-index / leader-lease protocol. _Where:_ `src/node.rs::query`,
      `src/runtime.rs::read`.
- [ ] **Client de-duplication (exactly-once).** A client retry after a leader
      crash can apply the same command twice. Add client-id + sequence-number
      sessions and cache the last result per client. _Where:_
      `src/node.rs::propose`, `src/state_machine.rs`.
- [ ] **Pre-Vote.** A partitioned node that rejoins can disrupt the cluster with
      an inflated term. The PreVote optimization has a candidate confirm it
      could win *before* incrementing its term. _Where:_ `src/node.rs` election
      path + a new RPC.

### Completeness

- [ ] **Membership: learner catch-up.** Add a new server as a non-voting learner
      that catches up first, so a slow newcomer can't stall commits during the
      joint phase. _Where:_ `src/node.rs` membership path.
- [ ] **Membership: leader self-removal.** Handle a leader removing itself —
      step down cleanly once `C_new` (excluding it) commits. _Where:_
      `src/node.rs`.
- [ ] **Snapshot chunking.** Stream large snapshots across multiple
      `InstallSnapshot` messages (`offset` + `done`) instead of one whole
      message. _Where:_ `src/rpc.rs`, `src/node.rs` snapshot handlers.

### Performance

- [ ] **Incremental log persistence.** `persist()` rewrites the entire log on
      every append (O(n) per write). Switch to appending only new entries, with
      periodic snapshotting to bound growth. _Where:_ `src/storage.rs`,
      `src/node.rs::persist`.
- [ ] **Batching / pipelining.** Batch multiple client proposals per
      AppendEntries round; pipeline in-flight AppendEntries per follower.

### Deployment

- [ ] **TCP transport.** Make it a real multi-process, networked cluster:
      implement `Transport` over sockets and (de)serialize `Message` with serde.
      This is plumbing, not Raft logic — it doesn't change correctness, but it's
      what turns the project into something you can actually run across
      machines. _Where:_ a new `src/tcp_transport.rs` implementing the existing
      `Transport` trait.
- [ ] **Config-driven cluster bootstrap.** Load peer addresses from a config
      file / CLI args; a small `main.rs` binary to launch a node.

> None of these change the guarantees the current 34 tests verify — they add
> real-world hardening (correctness under retries/partitions), speed, and the
> ability to deploy across processes/machines.

## Running everything

```sh
cargo test            # run all tests
cargo test --test election   # just one phase's tests
cargo doc --open      # render the inline API docs
```

## Reference

Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus
Algorithm* (2014). **Figure 2** is the one-page specification we keep returning
to. The [visualization](https://raft.github.io/) is worth watching before
Phase 1.
