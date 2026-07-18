---
title: kvraft — Linearizable KV
layout: default
nav_order: 3
---

# KV-on-Raft — A Linearizable Key/Value Service

**Goal:** build a fault-tolerant, linearizable key/value store on top of the
`raft` crate — the natural payoff for having a working Raft. This is MIT 6.5840
**Lab 4A ("KVRaft")**.

**Crate:** `kvraft/` (a workspace member depending on `raft` as a library).

---

## 1. Why this layer exists

Raft gives us an agreed-upon, ordered log. But a *usable* KV service needs two
things Raft alone doesn't provide:

1. **Linearizability** — every client sees a single, consistent history. Reads
   must not return stale data from a deposed leader.
2. **At-most-once semantics** — a client that retries a request after a timeout
   (because the response was lost, not the request) must not have its command
   applied twice. Think `Append`: applying it twice corrupts the value.

The whole design is about closing these two gaps on top of Raft.

## 2. Architecture

```
Clerk (client)                         one KvServer per node
  client_id + monotonic seq              wraps a raft::RaftServer
      │                                        │
      │ Op{client_id, seq, kind, key, value}   │
      │            (serde_json bytes)           ▼
      └───── submit ──────────────►  RaftServer::propose_and_wait
                                             │ (Raft replicates + commits)
                                             ▼
                              KvRaftStore : raft::StateMachine
                                map: HashMap<String,String>
                                sessions: HashMap<ClientId, {last_seq, last_result}>
                                         │
                              apply(): DEDUP here, then mutate
```

Four small modules:

| Module | Responsibility |
|--------|----------------|
| `op.rs` | The `Op` command (client_id, seq, kind, key, value) + serde_json encode/decode |
| `store.rs` | `KvRaftStore` — the state machine that applies ops **and de-duplicates** |
| `server.rs` | `KvServer` — thin wrapper over `raft::RaftServer` |
| `client.rs` | `Clerk` — leader discovery, retries, per-request seq numbers |

## 3. The key idea: dedup lives in the state machine

The most important design decision. De-duplication happens inside
`KvRaftStore::apply`, **not** in the server:

```rust
fn apply(&mut self, command: &[u8]) -> Vec<u8> {
    let op = Op::decode(command)?;
    // Duplicate? Return the cached result WITHOUT mutating.
    if let Some(session) = self.sessions.get(&op.client_id) {
        if op.seq <= session.last_seq {
            return session.last_result.clone().into_bytes();
        }
    }
    // Fresh: apply, then record (seq, result) for this client.
    let result = self.apply_op(&op);
    self.sessions.insert(op.client_id, Session { last_seq: op.seq, last_result: result.clone() });
    result.into_bytes()
}
```

**Why here?** `apply` runs *identically on every replica, in log order*. If
dedup lived in the (leader-only) server, followers wouldn't dedup, and a newly
elected leader — replaying the log — would double-apply. Putting it in the state
machine makes the decision part of the replicated, deterministic computation, so
every node's `map` and `sessions` stay identical.

> **Rust note.** `HashMap::entry(key).or_default()` in `apply_op` for `Append` is
> the clean get-or-create-then-mutate idiom. The `Op`'s `#[derive(Serialize,
> Deserialize)]` (serde) is all we need to turn it into the `Vec<u8>` the Raft
> log carries.

## 4. The client half: seq numbers + retries

Each `Clerk` has a unique `client_id` and a monotonic `seq`. Crucially, **one
logical operation gets one seq, reused across every retry**:

```rust
fn run(&mut self, kind, key, value) -> String {
    let op = Op { client_id, seq: self.next_seq(), kind, key, value };
    loop {
        match self.servers[attempt % n].submit(&op) {   // SAME op each attempt
            Ok(result) => { self.leader_hint = attempt % n; return result; }
            Err(NotLeader) => { attempt += 1; sleep(20ms); }
        }
    }
}
```

If the request commits but the reply is lost, the Clerk retries with the *same*
`(client_id, seq)`. The state machine recognizes the duplicate and returns the
cached result — the operation took effect exactly once. Leader discovery is just
"try the hint, round-robin on `NotLeader`, cache whoever succeeds."

## 5. Reads go through the log

`Clerk::get` submits a `Get` op through Raft like any write. That makes reads
**linearizable**: the read is ordered in the log relative to all writes, so it
can't observe stale state from a partitioned ex-leader. (The faster read-index /
lease optimization is deliberately skipped — a good later exercise.)

## 6. Snapshots include the dedup table

When the Raft log is compacted, `KvRaftStore::snapshot` serializes **both** the
`map` and the `sessions`:

```rust
fn snapshot(&self) -> Vec<u8> { serde_json::to_vec(self).unwrap_or_default() }
fn restore(&mut self, bytes: &[u8]) { if let Ok(s) = serde_json::from_slice(bytes) { *self = s; } }
```

The session table **must** be in the snapshot. Otherwise, after a snapshot
discards the log, a delayed duplicate request would be re-applied — we'd have
forgotten we already saw its seq. The `snapshot_and_dedup_survive_restart` test
pins this down.

## 7. One correctness fix to the raft crate

Building this exposed a latent bug in `raft::runtime`: the commit-waiter keyed
on log **index** only. If leadership changed and a *different* command landed at
that index, a waiting client would get the wrong result. Fixed by keying waiters
on `(index, term)` and only fulfilling when the applied entry's term matches the
term we proposed under; otherwise the client gets `None` and retries. (See
`src/runtime.rs`.)

## 8. Tests (`kvraft/tests/kv.rs`)

| Test | Proves |
|------|--------|
| `basic_put_get_append` | end-to-end ops through a threaded 3-node cluster |
| `duplicate_op_applied_at_most_once` | the core: re-submitting the same `(client_id, seq)` Append doesn't double-apply |
| `clerk_retries_are_deduped` | interleaved multi-client appends land exactly once each |
| `survives_leader_failure` | kill the leader; committed data survives, the Clerk fails over and keeps working |
| `snapshot_and_dedup_survive_restart` | compact + restart restores both the map and the dedup table |

Plus a runnable demo: `cargo run -p kvraft --example demo`.

## Verify

```sh
cargo test                       # whole workspace: raft (34) + kvraft (5)
cargo test -p kvraft             # just the KV tests
cargo run -p kvraft --example demo
```

---

## What's next (if you continue toward full Lab 4)

- **Sharding + a shard controller** (Lab 4B): partition the keyspace across
  multiple Raft groups, with a controller that assigns/rebalances shards and
  handles shard migration. This is the big one.
- **Read-index / lease reads** for faster linearizable reads (skip the log).
- **Client-id assignment** from the cluster (rather than caller-chosen), and
  session expiry to bound the `sessions` table.
- **TCP transport** (from the raft crate's TODO) to run nodes as real
  processes across machines.

## Checkpoint

1. Why must de-duplication happen in `apply` (the state machine) rather than in
   the server that receives the client request?
2. Why does the Clerk reuse the same `seq` across retries of one operation?
3. Why must the snapshot include the session table, not just the KV map?
