---
title: Phase 7 — Membership Changes
parent: Raft Tutorial
nav_order: 7
---

# Phase 7 — Cluster Membership Changes (Joint Consensus)

**Goal:** add or remove servers from a *running* cluster without ever risking
two leaders in the same term.

**Files:** `src/types.rs` (`Command`, `ClusterConfig`), `src/node.rs`
(config-aware quorum, `change_membership`), `tests/membership.rs`

---

## 1. Why you can't just swap the member list

Membership can't change atomically across all servers — they learn of the new
config at different times. Suppose we go straight from `C_old = {0,1,2}` to
`C_new = {0,1,2,3,4}`. For a moment, servers `{0,1}` still think a majority is 2
(old) while `{2,3,4}` think a majority is 3 (new). Now `{0,1}` could elect a
leader *and* `{2,3,4}` could elect a different one — **two leaders, same term.**
Disjoint majorities are the whole danger.

## 2. Joint consensus (§6)

Raft routes the change through an intermediate **joint** configuration
`C_old,new` in which **every decision needs a majority in BOTH the old and the
new member sets** — so the two sets can't independently form quorums. The
sequence:

1. Leader appends a `C_old,new` log entry. **A node adopts a config the instant
   it appears in its log — before commit.** (This is the one place Raft acts on
   an uncommitted entry, and it's safe precisely *because* joint consensus is
   conservative.)
2. Once `C_old,new` commits (needing both majorities), no split is possible.
3. Leader appends a `C_new` entry. Once *that* commits, the transition is done;
   servers not in `C_new` step down.

## 3. Config as a log entry (`src/types.rs`)

This is where the generalizations earlier phases kept pointing at finally land:
`command`'s widening to a `Command` enum (flagged in Phases 0/2/5), `peers` →
`config` and `majority()` → `has_quorum()` (flagged in Phases 1/2), and
`votes_received` → `HashSet` (flagged in Phase 1). After this phase the snippets
match `src/` verbatim.

Membership changes ride the log like any other entry, so they're ordered and
replicated by the machinery we already built. That meant generalizing the entry
payload:

```rust
pub enum Command {
    Data(Vec<u8>),          // ordinary state-machine command
    Config(ClusterConfig),  // a membership change
}

pub struct ClusterConfig {
    pub new: Vec<NodeId>,        // target members
    pub old: Option<Vec<NodeId>>, // Some(..) only during the joint phase
}
```

> **Rust note — evolving an enum with the compiler's help.** Changing
> `LogEntry.command` from `Vec<u8>` to `Command` broke every construction site.
> That's a *feature*: `cargo build` listed each one, and the exhaustive `match`
> in `apply_committed` forced us to decide what a `Config` entry does when
> applied. The type system turned "did I handle configs everywhere?" from a
> worry into a checklist.

## 4. Config-aware quorums (`src/node.rs`)

The scalar `majority()` became a set-based check that understands joint configs:

```rust
fn has_quorum(&self, votes: &HashSet<NodeId>) -> bool {
    let maj = |group: &[NodeId]| {
        votes.iter().filter(|id| group.contains(id)).count() >= group.len()/2 + 1
    };
    match &self.config.old {
        Some(old) => maj(&self.config.new) && maj(old), // joint: BOTH
        None      => maj(&self.config.new),             // simple
    }
}
```

Both **elections** (`votes_received` is now a `HashSet<NodeId>`) and **commit
advancement** (build the set of nodes holding index `n`, then `has_quorum`) go
through this one function. `members()` returns the union of old+new — who we
replicate to and request votes from.

> **Rust note — `HashSet` for quorum.** Vote tallies became a set of voter ids
> rather than a count, because joint consensus must ask "is this a majority
> *within each group*?", which a bare integer can't answer. Threading the
> voter's `from` into `handle_request_vote_reply` supplies the ids.

## 5. Driving the change

```rust
pub fn change_membership(&mut self, new_members: Vec<NodeId>) -> Option<LogIndex> {
    if self.role != Role::Leader || self.config.old.is_some() { return None; }
    self.append_config(ClusterConfig { new: new_members, old: Some(self.config.new.clone()) })
}
```

`append_config` appends the entry, **adopts it immediately**, adds
`next_index`/`match_index` slots for any new peers, and replicates. When the
joint entry commits, `apply_committed` sees a `Config` with `old = Some(..)` and
— if we're the leader — automatically appends the final `C_new`, completing the
protocol. Followers call `adopt_latest_config_from_log()` after each append so
they track membership the moment the entry lands.

## 6. Tests (`tests/membership.rs`)

- **`adding_a_node_transitions_through_joint_then_final_config`** — add node 3
  to `{0,1,2}`; observe the config go `simple → joint (old=Some) → simple
  (old=None)`, and the newcomer catch up on prior data.
- **`new_node_participates_in_replication_after_join`** — a write after the join
  reaches all four nodes.
- **`joint_quorum_requires_both_majorities`** — the safety heart: shrinking to
  `{0}`, the joint entry must **not** commit on node 0's vote alone (it's a
  majority of new `{0}` but not of old `{0,1,2}`); it commits only once 1 and 2
  ack. This test would pass even with buggy single-majority logic *unless* the
  two-majority rule is enforced — it pins the rule down.
- **`joint_config_membership_is_the_union`** — `members()` = old ∪ new.

## 7. Honest limitations (good next exercises)

This is a faithful but simplified joint-consensus implementation. A production
version would also:

- **Catch up new servers as non-voting learners** before adding them, so a slow
  newcomer can't stall commits during the joint phase.
- **Handle the leader removing itself** (step down after `C_new` commits).
- **Reject overlapping changes** more carefully and persist the "change in
  progress" state.
- Consider the **single-server change** approach (§4.3 of Ongaro's thesis / the
  later Raft refinement), which adds/removes one server at a time and avoids
  joint consensus entirely — simpler in practice, and what etcd/most real
  systems use.

## Verify

```sh
cargo test --test membership   # 4 tests
cargo test                      # full suite: 34 tests
```

---

## Checkpoint

1. Why does the joint config require a majority of *both* old and new, rather
   than just the new set?
2. Why does a node adopt a config as soon as it's in the log, not when it
   commits?
3. What triggers the automatic append of the final `C_new`?

---

## You've built Raft.

All seven phases: election, replication, safety, persistence, a threaded
multi-node runtime with a KV state machine, snapshots, and membership changes —
34 passing tests, every rule traceable to the paper. From here, the highest-value
next steps are: a **TCP transport** (implement `Transport` over sockets), a
**proper election-timer reset** on leader contact, **linearizable reads**
(read-index or lease), and **client request de-duplication** (session ids) for
exactly-once semantics. Each slots into a seam the current design already has.
