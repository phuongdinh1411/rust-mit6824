---
title: Phase 0 — Scaffold & Core Types
parent: Raft Tutorial
nav_order: 0
---

# Phase 0 — Scaffold & Core Types

**Goal:** set up the project and define the vocabulary the whole system speaks:
terms, log entries, node ids, roles, and the RPC message shapes.

**Files:** `src/types.rs`, `src/rpc.rs`, `src/lib.rs`

---

## 1. What Raft is (in one paragraph)

Raft keeps a cluster of servers agreeing on an ordered **log** of commands, even
when servers crash or the network drops messages. One server is the **leader**;
it accepts commands from clients, appends them to its log, and replicates them
to **followers**. Once a majority store an entry, it is **committed** and can be
applied to a **state machine** (e.g. a key-value store). If the leader fails,
the followers hold an **election** to pick a new one. The genius of Raft is
decomposing this into three understandable subproblems: *leader election*, *log
replication*, and *safety*.

## 2. The core types (`src/types.rs`)

```rust
pub type Term = u64;
pub type LogIndex = u64;
pub type NodeId = u64;
```

- **`Term`** is Raft's *logical clock*. Terms increase monotonically. Every
  election starts a new term. Terms are how the cluster detects a stale leader:
  a message from an old term is rejected, and seeing a newer term forces a node
  to step down. This single mechanism prevents split-brain.
- **`LogIndex`** positions an entry in the log. **The log is 1-indexed** (the
  paper's convention): index 0 is a conceptual empty slot *before* any entry,
  with term 0. Honoring this makes the AppendEntries boundary math clean in
  Phase 2 — "the entry before index 1" is index 0, which always trivially
  matches.
- **`NodeId`** identifies a server. Small integers (0, 1, 2) keep logs readable.

> **Rust note — type aliases vs newtypes.** `type Term = u64` is a zero-cost
> *alias*: `Term` and `u64` are interchangeable. It documents intent without
> ceremony. The stricter alternative is a *newtype*, `struct Term(u64)`, which
> makes the compiler reject `term + index` (mixing units). We chose aliases to
> keep early code readable; upgrading to newtypes later is a mechanical,
> compiler-guided refactor. Knowing the trade-off is the lesson.

### Roles

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role { Follower, Candidate, Leader }
```

A node is **always exactly one** of these. The entire algorithm is transitions
between them, driven by terms and timeouts. `enum` is the perfect fit: it makes
"exactly one of a fixed set" a compile-time guarantee.

> **Rust note — derives.** `#[derive(...)]` asks the compiler to generate trait
> implementations. `Debug` enables `{:?}` printing; `Clone` enables `.clone()`;
> `Copy` means the value is duplicated on assignment (no move) — appropriate
> because `Role` is a tiny tag; `PartialEq`/`Eq` enable `==`.

### Log entry

```rust
#[derive(Debug, Clone, PartialEq, Eq)]  // note: NOT Copy
pub struct LogEntry {
    pub term: Term,        // term of the leader that created this entry
    pub command: Vec<u8>,  // opaque payload for the state machine
}
```

- **`term`** stamps who created the entry. It is the heart of the *Log Matching
  Property* (Phase 2): two logs that agree on `(index, term)` at some position
  agree on everything before it.
- **`command`** is opaque bytes. The Raft core stays *agnostic* to what it
  replicates — a KV command, a SQL statement, anything. Separation of concerns.
  (In Phase 7 we widen `command` from `Vec<u8>` to a small `Command` enum so
  that membership changes can ride the log too — but that's a later delta; for
  now a log entry carries plain bytes.)

> **Rust note — why `LogEntry` is not `Copy`.** It owns a heap-allocated
> `Vec<u8>`. `Copy` requires a plain bitwise duplicate, which can't safely
> duplicate heap ownership. So `LogEntry` is `Clone` (explicit `.clone()`,
> which copies the vec) but not `Copy`. This `Copy`-vs-`Clone` distinction is a
> core piece of Rust ownership intuition: cheap value types are `Copy`;
> anything owning heap memory is only `Clone`.

## 3. The RPC messages (`src/rpc.rs`)

Raft's core protocol has exactly two RPCs, each with a request and a reply:

- **RequestVote** — a candidate asks peers for votes during an election.
- **AppendEntries** — the leader replicates entries *and* sends heartbeats. An
  empty entry list is a pure heartbeat.

```rust
pub struct RequestVoteArgs {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: LogIndex,  // for the up-to-date check (Phase 3)
    pub last_log_term: Term,
}
pub struct RequestVoteReply { pub term: Term, pub vote_granted: bool }

pub struct AppendEntriesArgs {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: LogIndex,  // entry immediately before the new ones
    pub prev_log_term: Term,       // its term — the consistency check
    pub entries: Vec<LogEntry>,    // empty = heartbeat
    pub leader_commit: LogIndex,   // leader's commit index
}
pub struct AppendEntriesReply { pub term: Term, pub success: bool }
```

Each field maps directly onto a line of Figure 2 in the paper. `prev_log_index`
+ `prev_log_term` are the machinery of the consistency check we build in Phase
2; `last_log_*` feed the safety check in Phase 3. They exist now so the shapes
are stable — but note they're **inert until then**: Phase 1 grants votes without
consulting `last_log_index`/`last_log_term` at all (the up-to-date check is a
`true` stub), and Phase 1's AppendEntries carry no real `entries`. The fields
are declared early; the logic that reads them arrives in the phase named.

> Note: in Phase 2 we add two fields to `AppendEntriesReply` (`match_index`,
> `conflict_index`) to make replies self-describing. Not in the paper's Figure
> 2, but standard in real implementations. Documented there. The
> `AppendEntriesReply` you'll find in `src/rpc.rs` therefore has **four** fields,
> not the two shown above.

## 4. Wiring it together (`src/lib.rs`)

```rust
pub mod rpc;
pub mod types;
pub use types::{LogEntry, LogIndex, NodeId, Role, Term};
```

`mod` declares a module (maps to a file). `pub use` *re-exports*, so users write
`raft::Role` instead of `raft::types::Role` — a small API-shaping courtesy.

## 5. Verify

```sh
cargo test
```

Phase 0 has no dedicated test file — there's nothing behavioral to test yet,
only type definitions. What `cargo test` confirms here is that the crate
**compiles**: the types compose, the modules wire together, and the `pub use`
re-exports resolve. (If you added a trivial `#[test]` like
`assert_eq!(Role::Follower, Role::Follower)` it would pass, but it isn't needed.)
Real behavioral tests start in Phase 1 with `tests/election.rs`.

---

## Checkpoint

You should now be able to answer:

1. Why is the log 1-indexed, and what lives at index 0?
2. Why is `Role` `Copy` but `LogEntry` not?
3. What is a `Term` *for* — what problem does the logical clock solve?

**Next:** [Phase 1 — Leader Election](phase-1-election).
