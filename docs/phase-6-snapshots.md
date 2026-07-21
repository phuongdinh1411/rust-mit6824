---
title: Phase 6 — Snapshots
parent: Raft Tutorial
nav_order: 6
---

# Phase 6 — Snapshots & Log Compaction

**Goal:** stop the log from growing forever. Periodically snapshot the state
machine, discard the entries the snapshot covers, and teach the leader to ship
that snapshot to a follower who has fallen too far behind.

**Files:** `src/rpc.rs` (InstallSnapshot), `src/transport.rs` (Message
variants), `src/state_machine.rs` (snapshot/restore), `src/storage.rs`
(snapshot fields), `src/node.rs` (offset-based indexing + handlers),
`tests/snapshot.rs`

---

## 1. The problem and the shape of the fix

Every command is a log entry kept forever — restart-replay time and disk both
grow without bound. The fix (§7): capture the state machine's current state as a
**snapshot** tagged with the last index/term it covers, then **delete** every
log entry up to that index. A follower too far behind to back-fill from the log
gets the snapshot via a new **InstallSnapshot** RPC.

## 2. The one hard part: indices no longer start at 1

Before compaction, log index `i` lived at `Vec` offset `i - 1`. After discarding
entries `1..=k`, the live log starts at absolute index `k + 1`. Every access must
account for the boundary. So this phase introduces three new `RaftNode` fields
and funnels *all* index math through two helpers — replacing the direct
`self.log[i-1]` indexing the earlier phases used:

```rust
last_included_index: LogIndex,  // entries <= this are compacted away (0 = none)
last_included_term:  Term,      // term at the boundary, for log-matching
snapshot:            Option<Vec<u8>>,  // serialized SM state at the boundary

fn offset(&self, index: LogIndex) -> Option<usize> {
    if index <= self.last_included_index { return None; }        // gone
    let off = (index - self.last_included_index - 1) as usize;
    if off < self.log.len() { Some(off) } else { None }          // or past end
}

pub fn term_at(&self, index: LogIndex) -> Option<Term> {
    if index == self.last_included_index { return Some(self.last_included_term); }
    self.offset(index).map(|off| self.log[off].term)
}
```

`last_log_index()` becomes `last_included_index + log.len()`; `last_log_term()`
falls back to `last_included_term` when the live log is empty. **Crucially, when
`last_included_index == 0` these reduce exactly to the old behavior** — which is
why all of Phases 1–5's tests kept passing untouched after the refactor. That's
the payoff of having centralized index math from the start.

> **Rust note — `Option` as a safety net.** `offset` returns `Option<usize>`
> instead of panicking on an out-of-range index. Callers `match`/`map` on it, so
> "this index was compacted away" becomes a handled case, not a crash. Encoding
> partiality in the type is very Rust — the compiler forces you to consider the
> `None`.

## 3. Snapshot & restore on the state machine

```rust
fn snapshot(&self) -> Vec<u8>;         // serialize all state
fn restore(&mut self, snapshot: &[u8]); // replace all state
```

`KvStore` implements them with `serde_json` over its map. Both have default
(empty / no-op) bodies so replication-only state machines needn't care.

## 4. Compaction

```rust
pub fn compact(&mut self) {
    let up_to = self.last_applied;               // only snapshot what's applied
    if up_to <= self.last_included_index { return; }
    let data = self.state_machine.snapshot();
    let boundary_term = self.term_at(up_to).unwrap_or(self.last_included_term);
    if let Some(off) = self.offset(up_to) { self.log.drain(0..=off); }
    self.last_included_index = up_to;
    self.last_included_term  = boundary_term;
    self.snapshot = Some(data);
    self.persist();
}
```

Note it snapshots up to `last_applied`, never past it — you can only snapshot
state you've actually applied. In production this fires on a size threshold; the
runtime would call `compact()` when `live_log_len()` crosses a limit.

## 5. InstallSnapshot RPC

Two new `Message` variants and handlers.

**Leader** — in `send_append_entries`, if the follower's `nextIndex` is at or
below our boundary, the entries are gone, so ship the snapshot instead:

```rust
if next <= self.last_included_index { self.send_install_snapshot(peer); return; }
```

**Follower** (`handle_install_snapshot`) — after the term checks: if it already
has a matching entry at the boundary it keeps the suffix (only slightly behind);
otherwise the snapshot replaces the whole log. Then it rehydrates the state
machine, sets `last_included_*`, bumps `commit_index`/`last_applied` to the
boundary, and persists.

**Leader reply handler** — advances that follower's `match_index`/`next_index`
past the boundary so we don't re-ship the snapshot on every heartbeat. (This is
why the reply handler must thread the sender's `from` through — an early version
dropped it and would have looped forever.)

## 6. Restart with a snapshot

`with_storage` restores the snapshot metadata and sets `commit_index =
last_applied = last_included_index` (everything up to the boundary is already
applied). Then `with_state_machine` calls `restore(snapshot)` so the SM comes
back from the snapshot — the log alone no longer contains those commands.

## 7. A real bug this phase surfaced

Writing `snapshot_survives_restart` (a single-node cluster) exposed a latent
bug: **a single-node leader never committed anything.** `commit_index` only
advanced inside `handle_append_entries_reply`, which never fires when there are
no peers. Fix: call `maybe_advance_commit()` at the end of `propose` and
`become_leader` — the leader counts *itself*, so a lone node commits at once.
Earlier single-node tests had only checked role/log length, not commit, so it
hid until snapshotting forced the issue. A good reminder that edge cases stay
invisible until a test exercises them.

## Tests (`tests/snapshot.rs`)

- **`compaction_preserves_state_and_replication`** — commit 5 entries, compact
  (live log shrinks), reads still correct, and further replication converges
  across nodes with the offset indices.
- **`lagging_follower_caught_up_via_install_snapshot`** — partition a node while
  the leader commits *and compacts past the gap*, then heal: the follower can
  only be caught up by an InstallSnapshot, and it ends up with the snapshotted
  state.
- **`snapshot_survives_restart`** — snapshot, restart from the same storage,
  confirm the SM is rehydrated from the snapshot.

## Verify

```sh
cargo test --test snapshot   # 3 tests
cargo test                    # full suite: 30 tests
```

---

## Checkpoint

1. After compacting away indices `1..=k`, how do you find log entry `k+3` in the
   `Vec`? Why does the same formula still work when nothing has been compacted?
2. When does the leader send InstallSnapshot instead of AppendEntries?
3. Why can you only snapshot up to `last_applied`, not `commit_index` or the log
   end?

**Next:** Phase 7 — Membership changes (adding/removing nodes safely via joint
consensus).
