---
title: Phase 5 — State Machine & Runtime
parent: Raft Tutorial
nav_order: 5
---

# Phase 5 — State Machine, Client Interaction & the Threaded Runtime

**Goal:** make it *real*. Committed entries get applied to a state machine;
clients submit commands and get results; and we build actual threads and timers
running a live cluster.

**Files:** `src/state_machine.rs`, `src/runtime.rs`, `src/node.rs` (apply +
accessors), `tests/cluster.rs`

> **Runnable code for this phase:** [`phases/phase-5-runtime/`](https://github.com/phuongdinh1411/rust-mit6824/tree/main/phases/phase-5-runtime)
> — build/test with `cargo test -p phase-5-runtime` (threaded; ~1s). Its lib is
> `raft_phase5`, so tests write `use raft_phase5::…`.

> **A note on `pump()`.** Earlier phases drove the cluster with a manual
> `pump()` loop (the `Cluster` harness in `tests/replication.rs`). Phase 5 does
> **not** delete it — `pump()` is a *test-only* driver and the earlier tests
> still use it. What Phase 5 adds is a real, threaded runtime (`src/runtime.rs`)
> that pumps messages *for you* via timer threads and channels. Two ways to run
> the same core: `pump()` for deterministic synchronous tests, `RaftServer` for
> a live cluster. Same `RaftNode` underneath.

---

## 1. The state machine (`src/state_machine.rs`)

Raft replicates an ordered log of opaque commands; the **state machine** is what
those commands *do*. Because every node applies the same commands in the same
order, every node's state machine ends up identical — that's the entire point.

```rust
pub trait StateMachine: Send {
    fn apply(&mut self, command: &[u8]) -> Vec<u8>;      // called once per committed entry, in order
    fn query(&self, _q: &[u8]) -> Vec<u8> { Vec::new() } // read-only, local (may be stale)
}
```

`KvStore` implements it with a trivial text protocol (`SET k v`, `GET k`,
`DEL k`). `apply` returns the previous value; `query` handles read-only `GET`.
(Phase 6 adds two more methods to this trait — `snapshot()` and `restore()` —
for log compaction, both with default empty bodies. For applying committed
commands, `apply` + `query` are all you need here.)

> **Rust note — `Send`.** The trait requires `Send` because the state machine
> moves onto the owning thread. `Send` is an auto-derived marker meaning "safe
> to transfer ownership across threads." Most plain types are `Send`
> automatically; the bound just makes the requirement explicit at the trait.

> **Rust note — default methods.** `query` has a default body (`Vec::new()`), so
> implementors that don't need reads (like `NullStateMachine`) get it for free.

## 2. Applying committed entries (`src/node.rs`)

`apply_committed` now does real work, exactly once per entry, in index order:

```rust
fn apply_committed(&mut self) {
    while self.last_applied < self.commit_index {
        self.last_applied += 1;
        let idx = self.last_applied;
        let entry = self.log[(idx - 1) as usize].clone();   // clone: release the &self borrow
        let result = self.state_machine.apply(&entry.command);
        if let Some(tx) = &self.applied_tx {
            let _ = tx.send(Applied { index: idx, term: entry.term, result });
        }
    }
}
```

Each application emits an `Applied { index, term, result }` over an optional
channel; the runtime uses these to answer waiting clients.

Two later phases change the two lines that touch the log directly: Phase 6
replaces `self.log[(idx - 1)]` with an `offset(idx)` helper (once compaction
means index `i` no longer lives at `Vec` position `i-1`), and Phase 7 replaces
the single `apply` call with a `match` on `Command::Data` vs `Command::Config`
(so a committed membership entry drives the config change instead). The
apply-in-order skeleton is unchanged.

> **Rust note — the borrow-checker fix.** We `clone()` the entry before calling
> `self.state_machine.apply(...)`. Why? `&self.log[..]` borrows `self`
> immutably, but `apply` needs `&mut self.state_machine`. You can't hold a
> shared borrow of one field and a mutable borrow of another *through the same
> `self` reference* across a call. Cloning the small command ends the first
> borrow. (An alternative is to split the borrows with a helper that takes the
> fields separately — cloning is clearer here.)

## 3. The runtime (`src/runtime.rs`) — where threads finally appear

Every server has an inbox channel of `Command`s. **One owning thread** is the
sole mutator of the node; two timer threads and the network all just *send*
`Command`s to that inbox.

```rust
enum Command {
    Raft(Event),                                            // from network or a timer
    Propose { data: Vec<u8>, reply: Sender<Option<Vec<u8>>> },
    Read    { query: Vec<u8>, reply: Sender<Vec<u8>> },
    IsLeader(Sender<bool>),
    Shutdown,
}
```

Folding Raft events *and* client requests into one enum keeps the owning thread
on a single blocking `recv()` — no locks around the node, ever. This is the
single-owner design finally cashed out. (Phase 6 adds one more variant,
`Compact(Sender<()>)`, to trigger log compaction from a client call.)

### The pieces

- **`ChannelNetwork`** — a shared `HashMap<NodeId, Sender<Command>>`. Each
  server registers its inbox. It's how nodes find each other in-process.
- **`ChannelTransport`** — the node's `Transport`. `send(to, msg)` looks up the
  destination's inbox and delivers `Event::Message { from: me, msg }`. A missing
  peer = a dropped packet (best-effort), which Raft tolerates.
- **Election timer thread** — sleeps `[base, 2*base)` (jittered) then sends
  `ElectionTimeout`. Randomization is essential: if all nodes timed out
  simultaneously they'd split the vote forever. We use a tiny LCG for jitter so
  there's no `rand` dependency.
- **Heartbeat timer thread** — sends `HeartbeatTick` every interval; the node
  ignores it unless it's the leader.
- **Owning thread** — loops on `rx.recv()`, calls `node.step()` or answers a
  client request, and forwards `Applied` results to parked waiters.

### The client API

```rust
pub fn propose_and_wait(&self, data: Vec<u8>) -> Option<Vec<u8>>  // None = not leader
pub fn read(&self, query: Vec<u8>) -> Vec<u8>                      // local, maybe stale
pub fn is_leader(&self) -> bool
```

`propose_and_wait` sends the command, and the owning thread parks the reply
sender in a `waiters: HashMap<index, Sender>`. When `Applied` fires for that
index, the result is sent back and the client's blocking `recv()` returns. If
we're not the leader, `None` comes back immediately.

> **Rust note — threads, channels, ownership.** `thread::spawn` takes a closure
> that must be `'static` and `Send` — it can't borrow local variables, so we
> `clone()` the `Sender` and `Arc` handles into each thread. `mpsc::channel`
> gives a multi-producer/single-consumer queue: many `Sender`s, one `Receiver`
> (owned by the one thread that calls `recv`). The `Arc<Mutex<bool>> running`
> flag lets `shutdown()` tell the timer threads to exit.

> **Timer reset — an honest simplification.** A textbook election timer *resets*
> every time the node hears from a valid leader. Our timer instead fires
> periodically; a follower that just got a heartbeat is still a follower and, if
> the leader is truly alive, its next `ElectionTimeout` finds a healthy leader
> and (via `maybe_step_down`/heartbeats) doesn't disrupt it — but a *stale*
> election attempt can still cause an unnecessary term bump. A production
> version threads a "reset" signal to the timer (e.g. a `recv_timeout` that
> restarts on leader contact). Wiring that cleanly is a good exercise; it
> doesn't change the Raft logic, only the plumbing.

## 4. The payoff test (`tests/cluster.rs`)

These spin up *actual threads*: no manual `pump()`. A leader emerges on its own;
proposals replicate on their own. Because timing is nondeterministic, tests
**poll with a timeout** rather than asserting instantaneously. Here's the
complete top of `tests/cluster.rs` — the imports and the two helpers every test
uses:

```rust
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft_phase5::runtime::{ChannelNetwork, RaftServer};
use raft_phase5::state_machine::KvStore;
use raft_phase5::storage::MemoryStorage;

/// Spin up an `n`-node cluster with fresh in-memory storage + KV state machines.
fn start_cluster(n: u64) -> Vec<RaftServer> {
    let net = ChannelNetwork::new();
    let peers: Vec<u64> = (0..n).collect();
    (0..n)
        .map(|id| {
            RaftServer::start(
                id,
                peers.clone(),
                net.clone(),
                Arc::new(MemoryStorage::new()),
                Box::new(KvStore::new()),
                Duration::from_millis(150), // election timeout base
                Duration::from_millis(40),  // heartbeat interval
            )
        })
        .collect()
}

/// Poll until exactly one server reports itself leader, or panic after
/// `timeout`. Returns the leader's index.
fn wait_for_leader(cluster: &[RaftServer], timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        let leaders: Vec<usize> = cluster
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_leader())
            .map(|(i, _)| i)
            .collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        if Instant::now() >= deadline {
            panic!("no unique leader after {timeout:?} (leaders: {leaders:?})");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn shutdown(cluster: Vec<RaftServer>) {
    for s in cluster { s.shutdown(); }
}
```

A representative test — the client API end to end. `propose_and_wait` blocks
until the command is applied and returns the state machine's result:

```rust
#[test]
fn leader_applies_a_command_and_returns_result() {
    let cluster = start_cluster(3);
    let leader = wait_for_leader(&cluster, Duration::from_secs(3));

    // SET returns the OLD value ("" the first time).
    let old = cluster[leader].propose_and_wait(b"SET color blue".to_vec());
    assert_eq!(old, Some(Vec::new()));

    let prev = cluster[leader].propose_and_wait(b"SET color green".to_vec());
    assert_eq!(prev, Some(b"blue".to_vec()));

    shutdown(cluster);
}
```

The standout is **`cluster_survives_leader_failure`**, which taught the safety
rule live:

1. Elect a leader, commit `SET a 1`.
2. Kill the leader (`RaftServer::stop`).
3. Survivors elect a new leader.
4. **Read `a` on the new leader → empty!** Even though `a=1` was committed.

Why? The §5.4.2 rule from Phase 3: the new leader has `a=1` in its log but
**may not mark it committed until it commits an entry from its own term.** So it
hasn't applied it yet.

5. Propose `SET b 2` (a current-term entry). Committing it **carries `a=1`
   along** (Log Matching Property). Now both are applied, and `GET a` → `1`.

Seeing the safety rule *force* this ordering in a running cluster is worth more
than any amount of prose. Read all five tests in `tests/cluster.rs`.

## Verify

```sh
cargo test --test cluster   # 5 tests (threaded; ~1s)
cargo test                   # full suite: 27 tests
```

---

## Checkpoint

1. Why is there exactly one thread allowed to mutate the node, and how do
   clients and timers interact with it without locks?
2. Why must the election timeout be randomized?
3. Explain why a freshly elected leader can't immediately serve reads of an
   entry that was committed under the previous leader.

**Next:** Phase 6 — Snapshots / log compaction (bounding unbounded log growth).
