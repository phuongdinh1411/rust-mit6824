---
title: Phase 1 — Leader Election
parent: Raft Tutorial
nav_order: 1
---

# Phase 1 — Leader Election

**Goal:** nodes elect a single leader per term using timeouts, term numbers, and
the RequestVote RPC.

**Files:** `src/transport.rs`, `src/node.rs`, `src/memory_transport.rs`,
`tests/election.rs`

---

## 1. The architecture (read this first)

Everything hangs off one decision: **one thread owns the `RaftNode`, and it
reacts to `Event`s.**

```rust
pub enum Event {
    Message { from: NodeId, msg: Message }, // an RPC arrived
    ElectionTimeout,                         // no leader contact in time
    HeartbeatTick,                           // leader: time to send heartbeats
}
```

`RaftNode::step(event)` is the **entire input surface**. A timer firing and a
network packet arriving are both just `Event`s. Consequences:

- The core is a pure synchronous function of (state, event). No locks.
- Tests feed events directly and inspect the result. **Zero threads in tests.**
- We defer *when* timers fire to a runtime thread (Phase 5). The *logic* is
  independent of the plumbing.

### Talking to peers: the `Transport` trait

```rust
pub trait Transport: Send + Sync {
    fn send(&self, to: NodeId, msg: Message);  // fire-and-forget
}
```

The node calls `transport.send(...)`; it doesn't know if messages travel over
channels, TCP, or pigeons. `send` takes `&self` (shared, not exclusive) because
sending shouldn't require locking the whole node, and it returns nothing — Raft
tolerates loss/reorder/duplication by design, so a lost message is not an error.

> **Rust note — trait objects.** The node stores `Arc<dyn Transport>`. `dyn`
> means *dynamic dispatch*: a vtable pointer, resolved at runtime. `Arc`
> (atomic reference count) lets the node and a test both hold the same
> transport. `Send + Sync` are marker traits promising the type is safe to move
> to / share across threads — required because the node will eventually live on
> its own thread. This is the idiomatic "swappable implementation" pattern.

## 2. The node's state (`src/node.rs`)

```rust
pub struct RaftNode {
    id: NodeId,
    peers: Vec<NodeId>,          // full membership, including self

    // persistent (Phase 4 makes these durable)
    current_term: Term,
    voted_for: Option<NodeId>,   // who we voted for THIS term
    log: Vec<LogEntry>,

    // volatile
    role: Role,
    votes_received: usize,       // tally while a candidate

    transport: Arc<dyn Transport>,
}
```

`voted_for` is `Option<NodeId>` — `None` = haven't voted this term. It resets
whenever the term advances. This is what enforces **one vote per term**.

This is the whole struct *at this phase*. Later phases grow it: `log` +
`commit_index` + `next_index`/`match_index` (Phase 2), `storage` (Phase 4),
`state_machine` + `applied_tx` (Phase 5), snapshot fields (Phase 6). Two fields
here are also *widened* later — `peers` becomes `config: ClusterConfig` and
`votes_received` becomes a `HashSet<NodeId>` — but only in Phase 7, and only to
support membership changes. For election, a peer list and a vote counter are all
you need.

## 3. The rules, encoded

### The term rule — the most important invariant in Raft

```rust
fn maybe_step_down(&mut self, term: Term) {
    if term > self.current_term {
        self.current_term = term;
        self.role = Role::Follower;
        self.voted_for = None;      // new term -> can vote again
        self.votes_received = 0;
    }
}
```

Called at the **top of every message handler**. Any message carrying a higher
term proves we're stale: adopt the term and become a follower. This one rule is
why two leaders can't coexist — the moment a node hears of a newer term, it
yields. (Paper §5.1.)

### Election: becoming a candidate

```rust
fn become_candidate(&mut self) {
    self.current_term += 1;          // new term
    self.role = Role::Candidate;
    self.voted_for = Some(self.id);  // vote for self
    self.votes_received = 1;         // count our own vote

    let args = RequestVoteArgs {
        term: self.current_term,
        candidate_id: self.id,
        last_log_index: self.last_log_index(), // sent now; Phase 3 is where a voter reads it
        last_log_term: self.last_log_term(),
    };
    for &peer in &self.peers {
        if peer != self.id {
            self.transport.send(peer, Message::RequestVote(args.clone()));
        }
    }

    // A single-node cluster: our own vote is already a majority.
    if self.votes_received >= self.majority() {
        self.become_leader();
    }
}
```

`majority()` is `peers.len() / 2 + 1` — 2 of 3, 3 of 5. A strict majority
guarantees any two majorities overlap, which is the mathematical backbone of
Raft's safety. (Phase 7 replaces `self.peers`/`majority()` with config-aware
`members()`/`has_quorum()` helpers to handle membership changes; the election
logic is unchanged.)

### Counting votes → leader

```rust
fn handle_request_vote_reply(&mut self, reply: RequestVoteReply) {
    self.maybe_step_down(reply.term);
    if self.role != Role::Candidate || reply.term != self.current_term {
        return; // stale or no longer a candidate — ignore
    }
    if reply.vote_granted {
        self.votes_received += 1;             // one more vote
        if self.votes_received >= self.majority() {
            self.become_leader();
        }
    }
}
```

A bare counter is all Phase 1 needs. (Phase 7 turns `votes_received` into a
`HashSet<NodeId>` — recording *who* voted, not just how many — because joint
consensus must check "a majority in each group?"; that's why the final code
threads the voter's `from` in. For now, counting suffices.)

### Granting a vote

```rust
fn handle_request_vote(&mut self, from: NodeId, args: RequestVoteArgs) {
    self.maybe_step_down(args.term);
    let up_to_date = true; // Phase 3 replaces this stub with the real log check
    let grant = args.term >= self.current_term
        && (self.voted_for.is_none() || self.voted_for == Some(args.candidate_id))
        && up_to_date;
    if grant {
        self.voted_for = Some(args.candidate_id);
    }
    let reply = RequestVoteReply { term: self.current_term, vote_granted: grant };
    self.transport.send(from, Message::RequestVoteReply(reply));
}
```

Grant if: the candidate isn't behind us in term, **and** we haven't already
voted for someone else this term. (The `up_to_date` log check is a Phase 3
safety addition — flagged with a comment in the code so it isn't forgotten.)

### Leaders assert authority with heartbeats

A new leader immediately broadcasts empty `AppendEntries`. Followers that
receive a valid one reset their election timer and stay quiet; a *candidate*
that hears a legitimate leader in its own term steps down to follower. This is
why an election converges rather than oscillating.

## 4. Testing without threads (`tests/election.rs`)

To test the node without a network, we need a `Transport` that doesn't send
anywhere — it just **records** what the node tried to send, so the test can
inspect it. That's `MemoryTransport` (`src/memory_transport.rs`), and it's small
enough to show in full:

```rust
use std::sync::Mutex;

/// Records outbound messages instead of sending them anywhere.
#[derive(Default)]
pub struct MemoryTransport {
    // The "outbox": every (destination, message) the node handed us, in order.
    outbox: Mutex<Vec<(NodeId, Message)>>,
}

impl MemoryTransport {
    pub fn new() -> Self { Self::default() }

    /// Take everything sent so far, clearing the buffer. This is how tests read
    /// back what the node emitted.
    pub fn drain(&self) -> Vec<(NodeId, Message)> {
        let mut guard = self.outbox.lock().unwrap();
        std::mem::take(&mut *guard)
    }

    /// Count without clearing.
    pub fn len(&self) -> usize { self.outbox.lock().unwrap().len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
}

impl Transport for MemoryTransport {
    fn send(&self, to: NodeId, msg: Message) {
        self.outbox.lock().unwrap().push((to, msg)); // just remember it
    }
}
```

So `outbox` is simply the `Vec` of everything the node sent, and `drain()` is
how a test pulls it out. There is no real network anywhere.

> **Rust note — interior mutability.** `send` takes `&self` but must mutate the
> outbox. A `Mutex<Vec<...>>` provides *interior mutability*: shared reference
> outside, exclusive access inside the lock. You'll see `Mutex`/`RefCell`/`Cell`
> used this way constantly in Rust. (Tests are single-threaded here, so the
> mutex never actually contends — it's the cheapest way to satisfy `&self`.)

A test then reads like a story. Note the node and its transport share one
`Arc<MemoryTransport>`, so after `step(...)` the test drains the *same* outbox
the node just wrote to:

```rust
let transport = Arc::new(MemoryTransport::new());
let peers = vec![0, 1, 2];
let mut node = RaftNode::new(0, peers, transport.clone());

node.step(Event::ElectionTimeout);           // -> candidate, term 1, self-vote

let sent = transport.drain();                 // read the outbox
assert_eq!(sent.len(), 2);                    // RequestVote to peers 1 and 2

node.step(Event::Message {                    // one peer grants
    from: 1,
    msg: Message::RequestVoteReply(RequestVoteReply { term: 1, vote_granted: true }),
});
assert_eq!(node.role(), Role::Leader);        // 2 of 3 = majority
```

The 8 tests cover: starting as follower, timing out → candidate, winning on
majority, *not* winning without one, one-vote-per-term, stepping down on a
higher term, a candidate yielding to a current leader, and the single-node
instant-win edge case.

## 5. What we deliberately skipped

- **Real log entries** in AppendEntries — heartbeats only (Phase 2).
- **The up-to-date vote check** — `up_to_date = true` stub (Phase 3). Right now
  a stale node *could* win; that's the safety hole Phase 3 closes.
- **The timer thread** — tests inject `ElectionTimeout` manually. The live
  threaded runtime is Phase 5, built once the log machinery exists.

## Verify

```sh
cargo test --test election   # 8 tests
```

---

## Checkpoint

1. Why does a candidate step down when it receives an AppendEntries from the
   *same* term (not just a higher one)?
2. What exactly stops a node from voting for two different candidates in one
   term?
3. Why can tests exercise the whole election protocol with no threads?

**Next:** [Phase 2 — Log Replication](phase-2-replication).
