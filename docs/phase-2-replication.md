---
title: Phase 2 — Log Replication
parent: Raft Tutorial
nav_order: 2
---

# Phase 2 — Log Replication

**Goal:** the leader replicates client commands to followers, and an entry
becomes *committed* once a majority store it.

**Files:** `src/node.rs` (extended), `src/rpc.rs` (two reply fields added),
`tests/replication.rs`

> **Runnable code for this phase:** [`phases/phase-2-replication/`](https://github.com/phuongdinh1411/rust-mit6824/tree/main/phases/phase-2-replication)
> — build/test with `cargo test -p phase-2-replication`. Its lib is
> `raft_phase2`, so tests write `use raft_phase2::…`.

---

## 1. The mental model

```
log index:   1     2     3     4        (1-based, paper convention)
Vec offset:  0     1     2     3        (how we store it)
entries:    [t1]  [t1]  [t2]  [t2]
                          ^ to send index 4: prev_log_index=3, prev_log_term=2
```

Three mechanisms do all the work: the **consistency check**, per-follower
**nextIndex/matchIndex**, and **commit advancement**.

## 2. Client entry point: `propose`

```rust
pub fn propose(&mut self, command: Vec<u8>) -> Option<LogIndex> {
    if self.role != Role::Leader { return None; }   // client must retry elsewhere
    self.log.push(LogEntry { term: self.current_term, command });
    let index = self.last_log_index();
    self.broadcast_append_entries();                 // push out immediately
    self.maybe_advance_commit();                     // single-node: we're our own majority
    Some(index)
}
```

Only a leader accepts proposals. It appends locally, then replicates. Returning
`Option` models "I'm not the leader, ask someone else" without exceptions.

The trailing `maybe_advance_commit()` matters for a single-node cluster: with no
followers, no AppendEntries reply ever arrives to trigger a commit, so the leader
must count *itself* right away. (Two later deltas touch this function: Phase 4
adds a `persist()` after the `push`, and Phase 7 wraps the payload as
`Command::Data(command)` once `command` becomes an enum.)

## 3. Mechanism 1 — the Log Matching consistency check

When the leader sends entries starting at index `i`, it includes the entry
*just before*: `prev_log_index = i-1` and its `prev_log_term`. The follower
accepts only if its own log matches there:

```rust
let prev_ok = args.prev_log_index == 0
    || self.term_at(args.prev_log_index) == Some(args.prev_log_term);
```

Index 0 always matches (empty prefix). This gives an **inductive guarantee**: if
logs agree at some index, they agree on everything before it. On mismatch, the
follower rejects and hints where to retry (`conflict_index`), and the leader
walks `nextIndex` backward until the logs line up.

### Appending with conflict resolution

```rust
let mut insert_at = args.prev_log_index;
for entry in &args.entries {
    insert_at += 1;
    match self.term_at(insert_at) {
        Some(t) if t == entry.term => { /* already have it — skip (idempotent) */ }
        Some(_conflict) => {                 // term differs: this + rest are wrong
            self.log.truncate((insert_at - 1) as usize);
            self.log.push(entry.clone());
        }
        None => self.log.push(entry.clone()), // past our end: append
    }
}
```

**Critical subtlety:** we truncate *only on an actual term conflict*, never
blindly. A delayed/duplicate AppendEntries carrying entries we already have must
not erase good entries. The three-way `match` (matches / conflicts / beyond end)
handles loss, reordering, and duplication correctly.

> **Rust note — match guards.** `Some(t) if t == entry.term =>` combines a
> pattern (`Some(t)`) with a boolean guard (`if ...`). Very idiomatic for
> "this variant *and* this condition."

## 4. Mechanism 2 — nextIndex / matchIndex (leader-only)

Reinitialized every time we win an election:

```rust
let next = self.last_log_index() + 1;
for &peer in &self.peers {
    if peer != self.id {
        self.next_index.insert(peer, next);  // optimistic: assume caught up
        self.match_index.insert(peer, 0);    // pessimistic: known-replicated = nothing
    }
}
```

(As in Phase 1, `&self.peers` becomes `self.members()` in Phase 7 — identical
for a fixed cluster.)

- **`next_index[peer]`** — the next index to *try* sending. On rejection: back
  off. On success: advance.
- **`match_index[peer]`** — highest index *known* replicated there. Only grows on
  confirmed success. Drives commit decisions.

Processing a reply:

```rust
if reply.success {
    let m = reply.match_index;
    let e = self.match_index.entry(from).or_insert(0);
    *e = (*e).max(m);                        // .max: stale replies can't rewind
    self.next_index.insert(from, m + 1);
    self.maybe_advance_commit();
} else {
    let hint = reply.conflict_index.max(1);  // fast backup
    self.next_index.insert(from, hint);
    self.send_append_entries(from);          // retry immediately
}
```

> **Why `AppendEntriesReply` carries `match_index`.** The paper's leader infers
> matchIndex from what it sent. Under reordering/duplication that's fragile, so
> we have the follower *report* how far it now agrees. `conflict_index` is the
> "fast backup" optimization: instead of `nextIndex -= 1` per round trip, the
> follower says roughly where its log ends so the leader jumps back quickly.
> Neither field is in Figure 2, but both are standard in real implementations.

> **Rust note — `HashMap::entry`.** `.entry(from).or_insert(0)` is get-or-create:
> returns a mutable reference to the value, inserting `0` first if absent. The
> canonical "increment a counter in a map" idiom.

## 5. Mechanism 3 — commit advancement

An entry commits once it's on a **majority**. Scan from the log's end down,
counting how many nodes hold each index:

```rust
fn maybe_advance_commit(&mut self) {
    for n in (self.commit_index + 1..=self.last_log_index()).rev() {
        // SAFETY (§5.4.2): only commit-by-count an entry from OUR OWN term.
        if self.term_at(n) != Some(self.current_term) { continue; }

        let mut count = 1;                    // ourselves
        for &peer in &self.peers {
            if peer != self.id && *self.match_index.get(&peer).unwrap_or(&0) >= n {
                count += 1;
            }
        }
        if count >= self.majority() {
            self.commit_index = n;
            self.apply_committed();
            break;                            // highest committable found
        }
    }
}
```

(Phase 7 rewrites the count into a set-of-node-ids + `has_quorum()` check so it
can enforce joint consensus's two-majority rule; for a fixed cluster this simple
count is exactly equivalent.)

The follower learns the commit index from `leader_commit` on the next
AppendEntries and advances its own, clamped so it never commits past what it
actually holds:

```rust
if args.leader_commit > self.commit_index {
    let last_new = args.prev_log_index + args.entries.len() as u64;
    self.commit_index = args.leader_commit.min(last_new);
    self.apply_committed();
}
```

`apply_committed()` currently just advances a counter — a real state machine
arrives in Phase 5.

### The current-term commit guard (preview of Phase 3)

The `if self.term_at(n) != Some(self.current_term) { continue; }` line is here
because commit logic lives here, but the *reasoning* belongs to Phase 3. It
prevents the paper's **Figure 8** bug: committing an *old-term* entry merely
because it sits on a majority can later be overwritten and is therefore unsafe.
A leader may only advance commit by counting entries from its own term; older
entries commit indirectly, carried along once a current-term entry commits.

## 6. Testing with a simulated network (`tests/replication.rs`)

Single-node stepping isn't enough anymore — replication is about several nodes
exchanging messages. So the test file builds a small `Cluster` harness that holds
the nodes and their `MemoryTransport`s and *pumps* messages between them:
drain every node's outbox, deliver each message to its addressee (which may
produce more messages), and repeat until the network goes quiet. **This harness
lives in the test file, not in `src/`** — it's the manual stand-in for a real
network that Phase 5's threaded runtime eventually replaces.

Here is the complete top of `tests/replication.rs` — imports and the whole
harness. Paste it in and it compiles:

```rust
use std::sync::Arc;

use raft_phase2::memory_transport::MemoryTransport;
use raft_phase2::node::RaftNode;
use raft_phase2::rpc::RequestVoteReply;
use raft_phase2::transport::{Event, Message};
use raft_phase2::Role;

struct Cluster {
    nodes: Vec<RaftNode>,
    transports: Vec<Arc<MemoryTransport>>,
}

impl Cluster {
    fn new(n: u64) -> Self {
        let peers: Vec<u64> = (0..n).collect();
        let mut nodes = Vec::new();
        let mut transports = Vec::new();
        for id in 0..n {
            let t = Arc::new(MemoryTransport::new());
            nodes.push(RaftNode::new(id, peers.clone(), t.clone()));
            transports.push(t);
        }
        Cluster { nodes, transports }
    }

    /// Deliver every queued message, dropping anything to/from a partitioned
    /// node. Repeat until quiet. Dropping models a network partition.
    fn pump_except(&mut self, partitioned: &[u64]) {
        loop {
            let mut in_flight: Vec<(u64, u64, Message)> = Vec::new();
            for (from, t) in self.transports.iter().enumerate() {
                for (to, msg) in t.drain() {
                    let from = from as u64;
                    if partitioned.contains(&from) || partitioned.contains(&to) {
                        continue;
                    }
                    in_flight.push((from, to, msg));
                }
            }
            if in_flight.is_empty() { return; }
            for (from, to, msg) in in_flight {
                self.nodes[to as usize].step(Event::Message { from, msg });
            }
        }
    }

    /// Deliver everything (no partition) until quiet — a perfect network.
    fn pump(&mut self) { self.pump_except(&[]); }

    /// Force `id` to win an election unopposed: time it out, then feed it
    /// granted votes from a majority. Assumes an otherwise-quiet cluster.
    fn elect(&mut self, id: u64) {
        self.nodes[id as usize].step(Event::ElectionTimeout);
        self.transports[id as usize].drain(); // drop the vote requests
        let n = self.nodes.len() as u64;
        let term = self.nodes[id as usize].current_term();
        for voter in 0..n {
            if voter != id {
                self.nodes[id as usize].step(Event::Message {
                    from: voter,
                    msg: Message::RequestVoteReply(RequestVoteReply { term, vote_granted: true }),
                });
            }
        }
        self.pump(); // deliver the new leader's first heartbeats
    }
}
```

A representative test — one command replicates to every follower:

```rust
#[test]
fn leader_replicates_a_command_to_followers() {
    let mut c = Cluster::new(3);
    c.elect(0);
    assert_eq!(c.nodes[0].role(), Role::Leader);

    let idx = c.nodes[0].propose(b"set x = 1".to_vec());
    assert_eq!(idx, Some(1), "first entry lands at log index 1");

    c.pump(); // let replication + acks settle

    for node in &c.nodes {
        assert_eq!(node.log_len(), 1);
        assert_eq!(node.term_at(1), Some(1));
    }
}
```

The capstone test uses `pump_except` to model a **partition**:

1. Elect leader 0.
2. Partition node 2 away (`pump_except(&[2])`); propose two commands.
3. `{0,1}` is still a majority → both commit *without* node 2.
4. Heal the partition, tick a heartbeat → leader probes node 2, sees the gap,
   backs off `nextIndex`, back-fills both entries. Node 2 converges.

This exercises the whole rejection → backoff → catch-up path.

## Verify

```sh
cargo test --test replication   # 5 tests
```

---

## Checkpoint

1. Why do we truncate the follower's log only on a *term conflict*, never
   unconditionally?
2. Why does `match_index` update use `.max()` instead of plain assignment?
3. Why may a leader only commit-by-count entries from its own current term?

**Next:** [Phase 3 — Safety](phase-3-safety).
