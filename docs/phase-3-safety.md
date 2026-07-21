---
title: Phase 3 — Safety
parent: Raft Tutorial
nav_order: 3
---

# Phase 3 — Safety

**Goal:** guarantee Raft's central promise — **a committed entry is never lost**,
no matter which node becomes leader next.

**Files:** `src/node.rs` (the `up_to_date` stub becomes real), `tests/safety.rs`

> **Runnable code for this phase:** [`phases/phase-3-safety/`](https://github.com/phuongdinh1411/rust-mit6824/tree/main/phases/phase-3-safety)
> — build/test with `cargo test -p phase-3-safety`. Its lib is `raft_phase3`, so
> tests write `use raft_phase3::…`.

---

## 1. The threat

After Phase 2, a node with a *stale, short* log could still win an election
(the vote check was stubbed `true`). If it did, its first AppendEntries would
truncate other nodes' logs down to its own — **erasing already-committed
entries.** That would violate the one thing a consensus algorithm must never do.

Two rules close this hole. One we add now; one we already added in Phase 2.

## 2. Rule 1 — the Election Restriction (§5.4.1)

**A voter grants its vote only if the candidate's log is at least as up-to-date
as its own.**

"Up-to-date" compares the *(last term, last index)* pair lexicographically:

- higher **last term** wins;
- if last terms tie, the **longer log** (higher last index) wins;
- equal counts as "at least as up-to-date" → grant.

```rust
let our_last_term = self.last_log_term();
let our_last_index = self.last_log_index();
let candidate_up_to_date =
    args.last_log_term > our_last_term
    || (args.last_log_term == our_last_term && args.last_log_index >= our_last_index);

let grant = args.term >= self.current_term
    && (self.voted_for.is_none() || self.voted_for == Some(args.candidate_id))
    && candidate_up_to_date;
```

This is the delta on Phase 1's `handle_request_vote`: its last conjunct was the
stub `&& true`, and Phase 3 swaps in `&& candidate_up_to_date`. Nothing else in
the handler changes — which is why the Phase-1 tests still pass.

> **Rust note.** This is a plain boolean expression — no traits needed. If you
> prefer, `(args.last_log_term, args.last_log_index) >= (our_last_term,
> our_last_index)` works too, because Rust derives *lexicographic* ordering for
> tuples. Same logic, terser.

### Why this is sufficient (the overlap argument)

- A committed entry lives on a **majority** of nodes.
- A winning candidate collected votes from a **majority**.
- Any two majorities **share at least one node** (that's what "majority" buys
  you).
- That shared node has the committed entry. It grants its vote *only* to a
  candidate whose log is at least as up-to-date — i.e. one that also has that
  entry (or something newer).
- Therefore **every new leader already holds every committed entry.** It can
  never truncate one away, because it never lacks one.

This is the crux of Raft's correctness. Sit with the overlap argument until it
feels obvious.

## 3. Rule 2 — the Current-Term Commit Guard (§5.4.2)

Already in `maybe_advance_commit` since Phase 2:

```rust
if self.term_at(n) != Some(self.current_term) { continue; }
```

**A leader may only advance `commitIndex` by counting replicas for an entry from
its own current term.** Older-term entries get committed *indirectly* — once a
current-term entry above them commits, the Log Matching Property drags them
along safely.

### Why (the Figure 8 scenario, briefly)

The paper's Figure 8 shows a sequence where an entry from an old term is
replicated to a majority, looks "committed" by count, but is then overwritten by
a different leader — because a later election (perfectly legal under Rule 1)
chose a leader whose log diverged at that point. Counting replicas is only safe
for the *current* term, where the leader's own election guarantees no competing
history can still win. Committing an old entry by count alone is the bug; the
guard forbids it.

## 4. Tests (`tests/safety.rs`)

We seed nodes with divergent logs and check the vote decision. Here's the
complete top of `tests/safety.rs` — imports and the three helpers the tests
share:

```rust
use std::sync::Arc;

use raft_phase3::memory_transport::MemoryTransport;
use raft_phase3::node::RaftNode;
use raft_phase3::rpc::RequestVoteArgs;
use raft_phase3::transport::{Event, Message};
use raft_phase3::{LogEntry, Term};

/// A log entry with the given term and an empty command payload. In Phase 3 the
/// command is plain bytes (the `Command` enum arrives in Phase 7).
fn entry(term: Term) -> LogEntry {
    LogEntry { term, command: vec![] }
}

/// Build a node with a preloaded log/term, return it plus its transport.
/// `seed_for_test` is a #[doc(hidden)] helper on RaftNode (see note below).
fn seeded(id: u64, n: u64, term: Term, log: Vec<LogEntry>) -> (RaftNode, Arc<MemoryTransport>) {
    let t = Arc::new(MemoryTransport::new());
    let peers: Vec<u64> = (0..n).collect();
    let mut node = RaftNode::new(id, peers, t.clone());
    node.seed_for_test(term, log);
    (node, t)
}

/// Send one RequestVote and return whether the node granted it.
fn granted(t: &MemoryTransport) -> bool {
    let sent = t.drain();
    assert_eq!(sent.len(), 1, "expected exactly one reply");
    match &sent[0].1 {
        Message::RequestVoteReply(r) => r.vote_granted,
        other => panic!("expected RequestVoteReply, got {other:?}"),
    }
}
```

Note `entry()` builds `command: vec![]` — in Phase 3 the log payload is just
opaque bytes. (Phase 7 wraps it in a `Command` enum to also carry config
changes.) Each test seeds a voter, feeds one `RequestVote`, and checks
`granted()`:

```rust
#[test]
fn grants_vote_to_candidate_with_longer_log_same_term() {
    // Voter has [t1]; candidate claims [t1, t1] (longer, same last term) -> grant.
    let (mut voter, t) = seeded(0, 3, 1, vec![entry(1)]);
    voter.step(Event::Message {
        from: 1,
        msg: Message::RequestVote(RequestVoteArgs {
            term: 1,
            candidate_id: 1,
            last_log_index: 2,   // longer than our 1
            last_log_term: 1,    // same last term
        }),
    });
    assert!(granted(&t));
}
```

The five cases (all following this shape):

| Voter's log (last term, len) | Candidate claims (last term, last idx) | Granted? |
|------------------------------|----------------------------------------|----------|
| (1, 1)                       | (1, 2) — longer, same term             | ✅ yes   |
| (1, 2)                       | (1, 1) — shorter, same term            | ❌ no    |
| (2, 2)                       | (1, 5) — longer but older last term    | ❌ no    |
| (1, 3)                       | (2, 1) — higher last term              | ✅ yes   |
| (1, 2)                       | (1, 2) — identical                     | ✅ yes   |

The capstone test `stale_candidate_cannot_win_against_up_to_date_majority`: two
voters holding `[t1, t2]` both **deny** a candidate holding only `[t1]`, so it
can never assemble a majority. Without Rule 1, they'd grant, and the stale node
could win and destroy the `t2` entry. Read all six in `tests/safety.rs`.

> **Rust note — `#[doc(hidden)]`.** `seed_for_test` is `pub` (integration tests
> live outside the crate and can only touch public API) but marked
> `#[doc(hidden)]` so it doesn't appear in generated docs — it's a test
> affordance, not part of the real interface.

## Verify

```sh
cargo test --test safety   # 6 tests
```

---

## Checkpoint

1. State the overlap argument in your own words: why does every new leader hold
   every committed entry?
2. Why is committing an old-term entry "by majority count" unsafe, when
   committing a current-term one the same way is fine?
3. How do old-term entries ever get committed, then?

**Next:** [Phase 4 — Persistence](phase-4-persistence).
