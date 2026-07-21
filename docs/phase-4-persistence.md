---
title: Phase 4 — Persistence
parent: Raft Tutorial
nav_order: 4
---

# Phase 4 — Persistence

**Goal:** a node that crashes and restarts must not forget its promises. Three
fields survive; everything else is safely rebuilt.

**Files:** `src/storage.rs`, `src/node.rs` (persist calls + restore
constructor), `src/types.rs` (serde derive), `tests/persistence.rs`

> **Runnable code for this phase:** [`phases/phase-4-persistence/`](https://github.com/phuongdinh1411/rust-mit6824/tree/main/phases/phase-4-persistence)
> — build/test with `cargo test -p phase-4-persistence`. Its lib is
> `raft_phase4`, so tests write `use raft_phase4::…`.

---

## 1. What must survive, and why

Raft's Figure 2 marks exactly three fields **persistent** — written to stable
storage *before* the node responds to any RPC that changed them:

| Field | If forgotten... |
|-------|-----------------|
| `current_term` | node could re-participate in an old term, accept a stale leader |
| `voted_for` | node could **vote twice in one term** → two leaders → split brain |
| `log` | node could **lose a committed entry** → data loss |

Everything else — `role`, `commit_index`, `last_applied`, `next_index`,
`match_index` — is **volatile**. On restart a node comes up as a `Follower` with
`commit_index = 0`; the current leader re-informs it via AppendEntries. Rebuilding
volatile state is cheap and safe; losing persistent state is catastrophic.

## 2. The `Storage` trait

```rust
pub struct PersistentState {          // serde-serializable payload
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
}

pub trait Storage: Send + Sync {
    fn save(&self, state: &PersistentState) -> std::io::Result<()>;
    fn load(&self) -> std::io::Result<Option<PersistentState>>;
}
```

These are exactly the three fields Raft's Figure 2 marks persistent. Same
trait-object pattern as `Transport`: swap implementations without touching the
node. `load` returns `Option` — `None` means "fresh node, nothing saved."
(Phase 6 adds three more fields to `PersistentState` — snapshot metadata — as
its delta; for crash-recovery of term/vote/log, these three are the whole job.)

### Two implementations

- **`MemoryStorage`** — a `Mutex<Option<PersistentState>>`. Doesn't survive a real
  process restart, but tests simulate restart by building a new node from the
  *same handle*. Fast and deterministic.
- **`FileStorage`** — JSON on disk, written **durably and atomically**:

```rust
fn save(&self, state: &PersistentState) -> std::io::Result<()> {
    let json = serde_json::to_vec_pretty(state)?;
    let tmp = self.path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&json)?;
        f.sync_all()?;                 // fsync: force bytes to the physical disk
    }
    std::fs::rename(&tmp, &self.path)?; // atomic replace on POSIX
    Ok(())
}
```

> **Why write-temp-then-rename?** If the process crashes mid-write, a direct
> overwrite could leave a half-written, corrupt file — losing *everything*. By
> writing to `state.tmp`, fsyncing, then atomically renaming over `state.json`,
> a reader always sees either the complete old file or the complete new one,
> never a torn write. This "atomic file replace" is a fundamental durability
> pattern well beyond Raft. (JSON is for readability while learning; production
> uses compact binary + careful log-append formats.)

> **Rust note — error handling with `?`.** The `?` operator propagates errors:
> if the `Result` is `Err`, `save` returns it immediately; if `Ok`, it unwraps
> the value and continues. It's how Rust does exception-like control flow
> without exceptions. `std::io::Result<T>` is `Result<T, std::io::Error>`.

## 3. Wiring persistence into the node

### Restore on construction

```rust
pub fn with_storage(id, peers, transport, storage: Arc<dyn Storage>) -> Self {
    let restored = storage.load().expect("storage load failed");
    let (current_term, voted_for, log) = match restored {
        Some(s) => (s.current_term, s.voted_for, s.log),  // recover
        None    => (0, None, Vec::new()),                 // fresh
    };
    // ... role = Follower, commit_index = 0 (volatile always reset) ...
}
```

Passing the same `Storage` to a new node *is* the restart. `new()` now delegates
to `with_storage` with an in-memory store, so existing code is unaffected.
(Phase 6 extends this constructor to also restore snapshot state and set
`commit_index = last_applied = last_included_index`; with no snapshot yet, those
are `0` and this version is what runs.)

### Persist after every change to the three fields

```rust
fn persist(&self) {
    let state = PersistentState {
        current_term: self.current_term,
        voted_for: self.voted_for,
        log: self.log.clone(),
    };
    self.storage.save(&state).expect("failed to persist Raft state");
}
```

Call sites — every place those fields mutate:

| Site | What changed |
|------|--------------|
| `maybe_step_down` | term + voted_for |
| `become_candidate` | term + voted_for |
| `propose` | log |
| `handle_request_vote` (on grant) | voted_for — **before** replying |
| `handle_append_entries` (if entries non-empty) | log — **before** acking |

The ordering matters: persistence happens **before** the reply goes out. If we
told a candidate "you have my vote" and then crashed *before* recording it, we
could grant a second vote on restart. We only make promises we've already
written down. (We skip the disk write on pure heartbeats — no log change.)

> **A real-world caveat we're glossing:** `persist()` clones and rewrites the
> *entire* log every time — fine for learning, O(n) per append in production. A
> real system appends incrementally to a log file and snapshots periodically
> (Phase 6 introduces compaction, which bounds log growth). The `Storage` trait
> is exactly the seam where you'd swap in a smarter backend.

## 4. Tests (`tests/persistence.rs`)

The trick for testing persistence without real crashes: **drop the node and
build a new one from the same `Storage` handle** — that *is* a restart. Here's
the complete top of `tests/persistence.rs`:

```rust
use std::sync::Arc;

use raft_phase4::memory_transport::MemoryTransport;
use raft_phase4::node::RaftNode;
use raft_phase4::rpc::RequestVoteArgs;
use raft_phase4::storage::{FileStorage, MemoryStorage, PersistentState, Storage};
use raft_phase4::transport::{Event, Message};
use raft_phase4::{LogEntry, Role};

fn peers(n: u64) -> Vec<u64> {
    (0..n).collect()
}
```

The key test — a vote survives a restart. Note the **inner scope `{ ... }`**:
letting `node` drop at the end of the block is how we simulate the crash, after
which we rebuild from the *same* `storage`:

```rust
#[test]
fn term_and_vote_survive_restart() {
    let storage = Arc::new(MemoryStorage::new());
    let transport = Arc::new(MemoryTransport::new());

    {
        // Node grants a vote to candidate 1 in term 5, then "crashes" (drops).
        let mut node =
            RaftNode::with_storage(0, peers(3), transport.clone(), storage.clone());
        node.step(Event::Message {
            from: 1,
            msg: Message::RequestVote(RequestVoteArgs {
                term: 5, candidate_id: 1, last_log_index: 0, last_log_term: 0,
            }),
        });
        assert_eq!(node.current_term(), 5);
    } // <- node dropped here = crash

    // Restart: brand-new node, SAME storage handle.
    let recovered =
        RaftNode::with_storage(0, peers(3), transport.clone(), storage.clone());
    assert_eq!(recovered.current_term(), 5, "term survived");
    assert_eq!(recovered.role(), Role::Follower, "role reset (volatile)");
    // (The full test also asserts a *different* candidate is denied in term 5,
    //  proving voted_for was remembered.)
}
```

The other two tests: **`log_survives_restart`** (a single-node cluster commits
two entries, restart, log intact, `commit_index` reset to 0) and
**`file_storage_round_trips`** (write real JSON to a temp file via `FileStorage`,
read it back with a fresh handle, assert equality — this is why `FileStorage`
and `PersistentState` are imported above). Read all three in
`tests/persistence.rs`.

## Verify

```sh
cargo test --test persistence   # 3 tests
cargo test                       # full suite: 22 tests
```

---

## Checkpoint

1. Why must `persist()` run *before* sending a vote-granted reply, not after?
2. Which state is volatile, and why is it safe to lose on restart?
3. What does write-temp-then-rename protect against that a plain overwrite
   doesn't?

**Next:** Phase 5 — State machine, client interaction, and the threaded runtime
(where the manual `pump()` test loop is joined by real threads and timers).
