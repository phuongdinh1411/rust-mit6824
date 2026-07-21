//! The Raft node state machine — Phases 1–2: election + log replication.
//!
//! `RaftNode` holds all state and exposes `step(event)` plus `propose(cmd)`
//! (the client entry point on a leader). Everything is single-threaded and
//! synchronous, so tests drive the full protocol without threads.
//!
//! Phase 2 adds (Raft paper §5.3):
//!   - real entries carried in AppendEntries
//!   - the Log Matching consistency check on the follower
//!   - per-follower nextIndex / matchIndex on the leader
//!   - commitIndex advancement by majority
//!   - conflict-based fast backup on rejection
//!
//! Still deferred:
//!   - the election restriction / up-to-date vote check (Phase 3 safety)
//!   - persistence (Phase 4)
//!   - actually applying committed entries to a state machine (Phase 5)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::rpc::{AppendEntriesArgs, AppendEntriesReply, RequestVoteArgs, RequestVoteReply};
use crate::state_machine::StateMachine;
use crate::storage::{PersistentState, Storage};
use crate::transport::{Event, Message, Transport};
use crate::types::{LogEntry, LogIndex, NodeId, Role, Term};

/// Emitted each time an entry is applied to the state machine. The runtime
/// forwards these; a client waiting on a proposed index watches for its index.
#[derive(Debug, Clone)]
pub struct Applied {
    pub index: LogIndex,
    pub term: Term,
    /// The state machine's result for this command (leader-relevant).
    pub result: Vec<u8>,
}

/// A Raft node. Owns its state exclusively; only the owning thread touches it.
pub struct RaftNode {
    // ---- identity & cluster config ----
    pub id: NodeId,
    /// Current cluster configuration (Phase 7). Membership is derived from
    /// this, so it can change at runtime via config-change log entries. A node
    /// adopts a config the moment it appears in its log (even before commit) —
    /// the one place Raft acts on an uncommitted entry (§6).
    config: crate::types::ClusterConfig,

    // ---- persistent state (Phase 4 persists these; Phase 6 adds snapshot) ----
    current_term: Term,
    voted_for: Option<NodeId>,
    /// The replicated log. After compaction (Phase 6) it no longer starts at
    /// index 1: the first entry has absolute index `last_included_index + 1`.
    /// Use `offset()` / `term_at()` for all index math — never index `log`
    /// directly with an absolute index.
    log: Vec<LogEntry>,
    /// Snapshot boundary: entries up to and including this absolute index have
    /// been compacted away into `snapshot`. 0 = no snapshot taken yet.
    last_included_index: LogIndex,
    /// Term of the entry at `last_included_index` (for the log-matching
    /// boundary check).
    last_included_term: Term,
    /// The serialized state-machine state as of `last_included_index`, kept so
    /// the leader can ship it to a follower that has fallen behind the boundary.
    snapshot: Option<Vec<u8>>,

    // ---- volatile state on all nodes ----
    role: Role,
    /// The set of nodes that granted us a vote this term (candidates only),
    /// including ourself. A `HashSet` so joint-consensus quorum checks can ask
    /// "is this a majority in each config group?".
    votes_received: std::collections::HashSet<NodeId>,
    /// Highest log index known to be committed (safe to apply). 0 = nothing.
    commit_index: LogIndex,
    /// Highest log index actually applied to the state machine. `last_applied`
    /// <= `commit_index` always. Applying happens in Phase 5; for now we only
    /// track the number.
    last_applied: LogIndex,

    // ---- volatile state on leaders (reinitialized after each election) ----
    /// For each peer, the next log index to send it. Optimistically set to the
    /// leader's last index + 1 when we win.
    next_index: HashMap<NodeId, LogIndex>,
    /// For each peer, the highest index known to be replicated there. Grows
    /// only on confirmed success; drives commit decisions.
    match_index: HashMap<NodeId, LogIndex>,

    // ---- outbound side ----
    transport: Arc<dyn Transport>,

    // ---- durability ----
    /// Where persistent state (term, vote, log) is saved. Written before we
    /// act on any change to those fields.
    storage: Arc<dyn Storage>,

    // ---- application ----
    /// The replicated state machine. Committed commands are applied here in
    /// order. Defaults to a no-op sink so tests that only care about
    /// replication needn't provide one.
    state_machine: Box<dyn StateMachine>,
    /// Optional channel to broadcast `Applied` notifications (for clients /
    /// runtime). `None` = nobody's listening.
    applied_tx: Option<Sender<Applied>>,
}

impl RaftNode {
    pub fn new(id: NodeId, peers: Vec<NodeId>, transport: Arc<dyn Transport>) -> Self {
        // Default to in-memory storage that forgets on drop. Callers wanting
        // durability use `with_storage`.
        Self::with_storage(
            id,
            peers,
            transport,
            Arc::new(crate::storage::MemoryStorage::new()),
        )
    }

    /// Construct a node backed by the given storage, restoring any previously
    /// persisted state. This is how a node "recovers" after a restart: pass the
    /// same `Storage` and its term/vote/log come back.
    pub fn with_storage(
        id: NodeId,
        peers: Vec<NodeId>,
        transport: Arc<dyn Transport>,
        storage: Arc<dyn Storage>,
    ) -> Self {
        // Restore persistent fields if present; otherwise start fresh.
        let restored = storage.load().expect("storage load failed");
        let (current_term, voted_for, log, lii, lit, snapshot) = match restored {
            Some(s) => (
                s.current_term,
                s.voted_for,
                s.log,
                s.last_included_index,
                s.last_included_term,
                s.snapshot,
            ),
            None => (0, None, Vec::new(), 0, 0, None),
        };

        RaftNode {
            id,
            config: crate::types::ClusterConfig { new: peers, old: None },
            current_term,
            voted_for,
            log,
            last_included_index: lii,
            last_included_term: lit,
            snapshot,
            role: Role::Follower, // volatile: always start as follower
            votes_received: std::collections::HashSet::new(),
            // A restored snapshot means everything up to lii is already applied.
            commit_index: lii,
            last_applied: lii,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            transport,
            storage,
            state_machine: Box::new(crate::state_machine::NullStateMachine),
            applied_tx: None,
        }
    }

    /// Install the state machine committed commands are applied to. Builder
    /// style. If a snapshot was restored from storage, the state machine is
    /// rehydrated from it here (so it starts at `last_included_index`'s state).
    pub fn with_state_machine(mut self, mut sm: Box<dyn StateMachine>) -> Self {
        if let Some(snap) = &self.snapshot {
            sm.restore(snap);
        }
        self.state_machine = sm;
        self
    }

    /// Install a channel to receive `Applied` notifications as entries are
    /// applied. The runtime uses this to answer waiting clients.
    pub fn with_applied_sender(mut self, tx: Sender<Applied>) -> Self {
        self.applied_tx = Some(tx);
        self
    }

    /// Write the three persistent fields to stable storage. Called after every
    /// change to `current_term`, `voted_for`, or `log`, BEFORE we send any
    /// reply that depends on that change. A failure here is fatal — we cannot
    /// safely continue if we can't remember our promises.
    fn persist(&self) {
        let state = PersistentState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            log: self.log.clone(),
            last_included_index: self.last_included_index,
            last_included_term: self.last_included_term,
            snapshot: self.snapshot.clone(),
        };
        self.storage.save(&state).expect("failed to persist Raft state");
    }

    // ---- accessors for tests ----
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn current_term(&self) -> Term {
        self.current_term
    }
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }
    /// Read-only query against this node's applied state machine state.
    pub fn query(&self, q: &[u8]) -> Vec<u8> {
        self.state_machine.query(q)
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
    pub fn log_len(&self) -> usize {
        self.log.len()
    }

    /// Map an absolute log index to an offset into `self.log`, accounting for
    /// compaction. Returns `None` if the index is at/before the snapshot
    /// boundary (not in `log`) or past the end.
    fn offset(&self, index: LogIndex) -> Option<usize> {
        if index <= self.last_included_index {
            return None; // compacted away (or index 0)
        }
        let off = (index - self.last_included_index - 1) as usize;
        if off < self.log.len() { Some(off) } else { None }
    }

    /// Term stored at a given absolute 1-based log index.
    /// - `last_included_index` returns the snapshot's `last_included_term`.
    /// - indices inside the live log return that entry's term.
    /// - anything discarded-below-boundary or past-the-end returns `None`.
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.last_included_index {
            // Includes the index==0, lii==0 case -> Some(0), a harmless
            // "empty prefix" sentinel that makes prev-log checks at the very
            // start succeed.
            return Some(self.last_included_term);
        }
        self.offset(index).map(|off| self.log[off].term)
    }

    /// Test/bootstrap helper: seed the log and term directly, as if this node
    /// had already participated in earlier terms. Not part of the normal
    /// protocol — real state arrives via replication or (Phase 4) persistence.
    #[doc(hidden)]
    pub fn seed_for_test(&mut self, current_term: Term, entries: Vec<LogEntry>) {
        self.current_term = current_term;
        self.log = entries;
        self.persist();
    }

    // ---- membership helpers (config-aware, joint-consensus safe) ----

    /// All node ids in the current configuration (union of old+new during a
    /// joint config). These are who we replicate to / hear from.
    fn members(&self) -> Vec<NodeId> {
        let mut set: Vec<NodeId> = self.config.new.clone();
        if let Some(old) = &self.config.old {
            for &id in old {
                if !set.contains(&id) {
                    set.push(id);
                }
            }
        }
        set
    }

    /// Does `votes` constitute a quorum under the CURRENT config?
    ///
    /// Simple config: a majority of `new`.
    /// Joint config (§6): a majority of `new` AND a majority of `old` — the
    /// overlapping-majorities rule that makes membership changes safe.
    fn has_quorum(&self, votes: &std::collections::HashSet<NodeId>) -> bool {
        let maj = |group: &[NodeId]| -> bool {
            let need = group.len() / 2 + 1;
            let got = group.iter().filter(|id| votes.contains(id)).count();
            got >= need
        };
        if let Some(old) = &self.config.old {
            maj(&self.config.new) && maj(old) // joint: both must agree
        } else {
            maj(&self.config.new)
        }
    }

    fn last_log_index(&self) -> LogIndex {
        // Absolute index of the last entry: snapshot boundary + live entries.
        self.last_included_index + self.log.len() as u64
    }

    fn last_log_term(&self) -> Term {
        // Term of the last live entry, or the snapshot boundary term if the
        // live log is empty.
        self.log.last().map(|e| e.term).unwrap_or(self.last_included_term)
    }

    // -------------------------------------------------------------------------
    // Client entry point
    // -------------------------------------------------------------------------

    /// A client asks the leader to replicate `command`. Returns the assigned
    /// log index on success, or `None` if this node is not the leader (the
    /// client should retry against the real leader).
    ///
    /// The leader appends locally, then lets the next replication round (or an
    /// immediate one we trigger here) push it to followers.
    pub fn propose(&mut self, command: Vec<u8>) -> Option<LogIndex> {
        if self.role != Role::Leader {
            return None;
        }
        self.log.push(LogEntry {
            term: self.current_term,
            command: crate::types::Command::Data(command),
        });
        self.persist(); // log changed
        let index = self.last_log_index();
        // Push to followers right away so latency doesn't wait for the next
        // heartbeat tick.
        self.broadcast_append_entries();
        // Advance commit immediately in case we're our own majority (e.g. a
        // single-node cluster), where no AppendEntries reply will ever arrive
        // to trigger commit advancement.
        self.maybe_advance_commit();
        Some(index)
    }

    // -------------------------------------------------------------------------
    // Membership change (§6): joint consensus
    // -------------------------------------------------------------------------

    /// Begin changing the cluster to `new_members`. Only the leader may start
    /// this. It appends a JOINT config `C_old,new` (requiring both majorities);
    /// once that commits, `apply_committed` automatically appends the final
    /// `C_new`, and once THAT commits the change is complete. Returns the joint
    /// entry's index, or `None` if not the leader.
    pub fn change_membership(&mut self, new_members: Vec<NodeId>) -> Option<LogIndex> {
        if self.role != Role::Leader {
            return None;
        }
        // Don't start a new change while one is already in flight.
        if self.config.old.is_some() {
            return None;
        }
        let joint = crate::types::ClusterConfig {
            new: new_members,
            old: Some(self.config.new.clone()),
        };
        let idx = self.append_config(joint);
        Some(idx)
    }

    /// Append a config entry to our own log, adopt it immediately (§6: a node
    /// uses a config as soon as it appears in its log, before commit), refresh
    /// leader tracking for any new peers, and replicate.
    fn append_config(&mut self, cfg: crate::types::ClusterConfig) -> LogIndex {
        self.log.push(LogEntry {
            term: self.current_term,
            command: crate::types::Command::Config(cfg.clone()),
        });
        self.config = cfg;
        // Ensure next_index/match_index exist for any newly-added members.
        let next = self.last_log_index(); // will be +1 below per peer
        for peer in self.members() {
            if peer != self.id {
                self.next_index.entry(peer).or_insert(next);
                self.match_index.entry(peer).or_insert(0);
            }
        }
        self.persist();
        let index = self.last_log_index();
        self.broadcast_append_entries();
        self.maybe_advance_commit();
        index
    }

    /// Scan the log (newest first) for the latest config entry and adopt it.
    /// Followers call this after appending entries, so they track membership
    /// changes the moment the entry lands (before commit), per §6.
    fn adopt_latest_config_from_log(&mut self) {
        for entry in self.log.iter().rev() {
            if let crate::types::Command::Config(cfg) = &entry.command {
                self.config = cfg.clone();
                return;
            }
        }
        // If no config entry remains in the live log, the current `config`
        // (possibly restored from a snapshot boundary) still stands.
    }

    /// Current configuration (for tests/inspection).
    pub fn config(&self) -> &crate::types::ClusterConfig {
        &self.config
    }

    // -------------------------------------------------------------------------
    // Event dispatch
    // -------------------------------------------------------------------------

    pub fn step(&mut self, event: Event) {
        match event {
            Event::ElectionTimeout => self.on_election_timeout(),
            Event::HeartbeatTick => self.on_heartbeat_tick(),
            Event::Message { from, msg } => self.on_message(from, msg),
        }
    }

    fn maybe_step_down(&mut self, term: Term) {
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
            self.votes_received.clear();
            self.persist(); // term + voted_for changed
        }
    }

    fn on_election_timeout(&mut self) {
        if self.role == Role::Leader {
            return;
        }
        self.become_candidate();
    }

    fn on_heartbeat_tick(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        self.broadcast_append_entries();
    }

    // -------------------------------------------------------------------------
    // Role transitions
    // -------------------------------------------------------------------------

    fn become_candidate(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id); // vote for self
        self.persist(); // term + voted_for changed

        let args = RequestVoteArgs {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        for peer in self.members() {
            if peer != self.id {
                self.transport
                    .send(peer, Message::RequestVote(args.clone()));
            }
        }
        // A single-node config: our own vote is already a quorum.
        if self.has_quorum(&self.votes_received) {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;

        // Reinitialize per-follower tracking (§5.3). nextIndex is optimistic
        // (last index + 1); matchIndex is pessimistic (0 — we know nothing yet).
        let next = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for peer in self.members() {
            if peer != self.id {
                self.next_index.insert(peer, next);
                self.match_index.insert(peer, 0);
            }
        }

        // Assert authority immediately.
        self.broadcast_append_entries();
        // Single-node cluster: we're already a majority for any existing entry.
        self.maybe_advance_commit();
    }

    // -------------------------------------------------------------------------
    // Leader: sending AppendEntries
    // -------------------------------------------------------------------------

    /// Send each follower the entries it's missing, starting at its nextIndex.
    /// A follower already caught up simply receives an empty batch (heartbeat).
    fn broadcast_append_entries(&self) {
        for peer in self.members() {
            if peer != self.id {
                self.send_append_entries(peer);
            }
        }
    }

    /// Build and send the AppendEntries tailored to one follower — or an
    /// InstallSnapshot if the follower has fallen behind our snapshot boundary
    /// (the entries it needs are gone).
    fn send_append_entries(&self, peer: NodeId) {
        let next = *self.next_index.get(&peer).unwrap_or(&(self.last_log_index() + 1));

        // If the follower needs entries at or before our snapshot boundary, we
        // no longer have them as log entries — ship the snapshot instead.
        if next <= self.last_included_index {
            self.send_install_snapshot(peer);
            return;
        }

        let prev_log_index = next - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);

        // Entries from `next` to the end of our log (empty => heartbeat).
        let entries: Vec<LogEntry> = match self.offset(next) {
            Some(off) => self.log[off..].to_vec(),
            None => Vec::new(),
        };

        let args = AppendEntriesArgs {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        };
        self.transport.send(peer, Message::AppendEntries(args));
    }

    /// Ship our current snapshot to a lagging follower (§7).
    fn send_install_snapshot(&self, peer: NodeId) {
        let args = crate::rpc::InstallSnapshotArgs {
            term: self.current_term,
            leader_id: self.id,
            last_included_index: self.last_included_index,
            last_included_term: self.last_included_term,
            data: self.snapshot.clone().unwrap_or_default(),
        };
        self.transport.send(peer, Message::InstallSnapshot(args));
    }

    // -------------------------------------------------------------------------
    // Message handlers
    // -------------------------------------------------------------------------

    fn on_message(&mut self, from: NodeId, msg: Message) {
        match msg {
            Message::RequestVote(args) => self.handle_request_vote(from, args),
            Message::RequestVoteReply(reply) => self.handle_request_vote_reply(from, reply),
            Message::AppendEntries(args) => self.handle_append_entries(from, args),
            Message::AppendEntriesReply(reply) => self.handle_append_entries_reply(from, reply),
            Message::InstallSnapshot(args) => self.handle_install_snapshot(from, args),
            Message::InstallSnapshotReply(reply) => {
                self.handle_install_snapshot_reply(from, reply)
            }
        }
    }

    fn handle_request_vote(&mut self, from: NodeId, args: RequestVoteArgs) {
        self.maybe_step_down(args.term);

        // Election restriction (§5.4.1): grant only if the candidate's log is
        // at least as up-to-date as ours. This is what guarantees a new leader
        // holds every committed entry.
        let our_last_term = self.last_log_term();
        let our_last_index = self.last_log_index();
        let candidate_up_to_date = args.last_log_term > our_last_term
            || (args.last_log_term == our_last_term && args.last_log_index >= our_last_index);

        let grant = args.term >= self.current_term
            && (self.voted_for.is_none() || self.voted_for == Some(args.candidate_id))
            && candidate_up_to_date;
        if grant {
            self.voted_for = Some(args.candidate_id);
            self.persist(); // voted_for changed — must be durable before we reply
        }

        let reply = RequestVoteReply {
            term: self.current_term,
            vote_granted: grant,
        };
        self.transport.send(from, Message::RequestVoteReply(reply));
    }

    fn handle_request_vote_reply(&mut self, from: NodeId, reply: RequestVoteReply) {
        self.maybe_step_down(reply.term);
        if self.role != Role::Candidate || reply.term != self.current_term {
            return;
        }
        if reply.vote_granted {
            self.votes_received.insert(from);
            if self.has_quorum(&self.votes_received) {
                self.become_leader();
            }
        }
    }

    /// Follower side of replication (§5.3). Run the consistency check, then
    /// append/overwrite entries, then advance our commit index.
    fn handle_append_entries(&mut self, from: NodeId, args: AppendEntriesArgs) {
        self.maybe_step_down(args.term);

        // 1. Reject stale leaders.
        if args.term < self.current_term {
            self.reply_append(from, false, 0, 0);
            return;
        }

        // A valid leader for this term exists: we are a follower and the
        // election timer resets (timer reset handled by the runtime thread).
        self.role = Role::Follower;

        // 2. Log Matching check: our log must contain an entry at
        //    prev_log_index whose term equals prev_log_term. Index 0 always
        //    matches (empty prefix).
        let prev_ok = args.prev_log_index == 0
            || self.term_at(args.prev_log_index) == Some(args.prev_log_term);

        if !prev_ok {
            // Give the leader a hint: the first index we should be sent next.
            // Simple version: our log end + 1 (if we're too short) or the
            // conflicting index. We use "one past our last index, capped at
            // prev_log_index" — good enough to converge; the leader will
            // re-probe. A fuller fast-backup would report the conflicting
            // term's first index (we'll refine in Phase 3 if desired).
            let conflict = (self.last_log_index() + 1).min(args.prev_log_index);
            self.reply_append(from, false, 0, conflict);
            return;
        }

        // 3. Append entries, resolving conflicts. For each incoming entry,
        //    check the corresponding slot in our log:
        //      - if it's missing, append the rest;
        //      - if the term differs, this and everything after is wrong:
        //        truncate, then append the rest;
        //      - if it matches, skip it (idempotent — handles duplicates).
        let mut insert_at = args.prev_log_index; // absolute index before first new entry
        for entry in &args.entries {
            insert_at += 1;
            match self.term_at(insert_at) {
                Some(existing_term) if existing_term == entry.term => {
                    // Already have this entry; leave it.
                }
                Some(_conflict) => {
                    // Conflict: truncate from here (absolute -> offset) and
                    // append the rest.
                    if let Some(off) = self.offset(insert_at) {
                        self.log.truncate(off);
                    }
                    self.log.push(entry.clone());
                }
                None => {
                    // Beyond our log end: append.
                    self.log.push(entry.clone());
                }
            }
        }
        // The log may have changed; make it durable before we ack. Only bother
        // if this wasn't a pure heartbeat.
        if !args.entries.is_empty() {
            // A config entry among the new entries takes effect immediately (§6).
            self.adopt_latest_config_from_log();
            self.persist();
        }

        // 4. Advance commit index toward the leader's, but never past what we
        //    actually have. min(leaderCommit, index of last new entry).
        if args.leader_commit > self.commit_index {
            let last_new = args.prev_log_index + args.entries.len() as u64;
            self.commit_index = args.leader_commit.min(last_new);
            self.apply_committed();
        }

        // Success: report how far our log now agrees with the leader.
        let match_index = args.prev_log_index + args.entries.len() as u64;
        self.reply_append(from, true, match_index, 0);
    }

    fn reply_append(
        &self,
        to: NodeId,
        success: bool,
        match_index: LogIndex,
        conflict_index: LogIndex,
    ) {
        let reply = AppendEntriesReply {
            term: self.current_term,
            success,
            match_index,
            conflict_index,
        };
        self.transport.send(to, Message::AppendEntriesReply(reply));
    }

    /// Leader side: process a follower's reply, updating replication progress.
    fn handle_append_entries_reply(&mut self, from: NodeId, reply: AppendEntriesReply) {
        self.maybe_step_down(reply.term);

        // Only a leader in the matching term cares.
        if self.role != Role::Leader || reply.term != self.current_term {
            return;
        }

        if reply.success {
            // Advance our record of this follower's progress. Use max so an
            // out-of-order/duplicate reply can't move us backward.
            let m = reply.match_index;
            let entry = self.match_index.entry(from).or_insert(0);
            *entry = (*entry).max(m);
            self.next_index.insert(from, m + 1);

            // A new entry may now be on a majority — try to commit.
            self.maybe_advance_commit();
        } else {
            // Rejected: back off nextIndex using the follower's hint and retry.
            let hint = reply.conflict_index.max(1);
            self.next_index.insert(from, hint);
            self.send_append_entries(from);
        }
    }

    // -------------------------------------------------------------------------
    // InstallSnapshot (§7)
    // -------------------------------------------------------------------------

    /// Follower side: install a snapshot from the leader, replacing state up to
    /// its boundary and discarding now-redundant log entries.
    fn handle_install_snapshot(&mut self, from: NodeId, args: crate::rpc::InstallSnapshotArgs) {
        self.maybe_step_down(args.term);

        // Reject stale leaders; still report our term so they can step down.
        if args.term < self.current_term {
            self.transport.send(
                from,
                Message::InstallSnapshotReply(crate::rpc::InstallSnapshotReply {
                    term: self.current_term,
                }),
            );
            return;
        }
        self.role = Role::Follower;

        // Ignore a snapshot we've already covered.
        if args.last_included_index <= self.last_included_index {
            self.transport.send(
                from,
                Message::InstallSnapshotReply(crate::rpc::InstallSnapshotReply {
                    term: self.current_term,
                }),
            );
            return;
        }

        // If we happen to have a matching entry at the snapshot's boundary,
        // keep the suffix after it (we're only slightly behind). Otherwise the
        // snapshot supersedes our whole log.
        let keep_suffix = self.term_at(args.last_included_index) == Some(args.last_included_term);
        if keep_suffix {
            if let Some(off) = self.offset(args.last_included_index) {
                self.log.drain(0..=off);
            }
        } else {
            self.log.clear();
        }

        // Install snapshot metadata + data, and rehydrate the state machine.
        self.last_included_index = args.last_included_index;
        self.last_included_term = args.last_included_term;
        self.snapshot = Some(args.data.clone());
        self.state_machine.restore(&args.data);

        // Everything up to the boundary is now applied and committed.
        if self.commit_index < args.last_included_index {
            self.commit_index = args.last_included_index;
        }
        self.last_applied = args.last_included_index;

        self.persist();

        self.transport.send(
            from,
            Message::InstallSnapshotReply(crate::rpc::InstallSnapshotReply {
                term: self.current_term,
            }),
        );
    }

    /// Leader side: a follower acked a snapshot. Advance its progress to the
    /// boundary so subsequent AppendEntries pick up from there (rather than
    /// re-shipping the snapshot forever).
    fn handle_install_snapshot_reply(
        &mut self,
        from: NodeId,
        reply: crate::rpc::InstallSnapshotReply,
    ) {
        self.maybe_step_down(reply.term);
        if self.role != Role::Leader || reply.term != self.current_term {
            return;
        }
        // The follower now holds our snapshot boundary.
        let m = self.last_included_index;
        let entry = self.match_index.entry(from).or_insert(0);
        *entry = (*entry).max(m);
        self.next_index.insert(from, m + 1);
        self.maybe_advance_commit();
    }

    // -------------------------------------------------------------------------
    // Commit advancement
    // -------------------------------------------------------------------------

    /// Leader: find the highest index replicated on a majority and, if it's in
    /// the current term, advance commit_index to it (§5.3, §5.4).
    fn maybe_advance_commit(&mut self) {
        // Consider every index above our current commit, from the log end down.
        // For each, count how many nodes (including ourself) have it.
        for n in (self.commit_index + 1..=self.last_log_index()).rev() {
            // SAFETY (§5.4): a leader may only commit an entry from its OWN
            // current term this way. Committing an older-term entry by count
            // alone can be unsafe. (We enforce it here even though the full
            // reasoning belongs to Phase 3.)
            if self.term_at(n) != Some(self.current_term) {
                continue;
            }

            // Build the set of nodes that have index n: ourself plus every
            // follower whose matchIndex >= n. Then ask the config whether that
            // set is a quorum (handles joint consensus's two-majority rule).
            let mut have: std::collections::HashSet<NodeId> = std::collections::HashSet::new();
            have.insert(self.id);
            for (peer, &mi) in &self.match_index {
                if mi >= n {
                    have.insert(*peer);
                }
            }

            if self.has_quorum(&have) {
                self.commit_index = n;
                self.apply_committed();
                break; // n was the highest committable; done.
            }
        }
    }

    /// Apply newly-committed entries to the state machine, in order, exactly
    /// once each. Emits an `Applied` notification per entry so a waiting client
    /// (via the runtime) can learn its command's result.
    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied;
            let entry = match self.offset(idx) {
                Some(off) => self.log[off].clone(),
                None => continue,
            };
            match &entry.command {
                crate::types::Command::Data(bytes) => {
                    // Ordinary command: apply to the state machine.
                    let result = self.state_machine.apply(bytes);
                    if let Some(tx) = &self.applied_tx {
                        let _ = tx.send(Applied { index: idx, term: entry.term, result });
                    }
                }
                crate::types::Command::Config(cfg) => {
                    // A joint config just committed. If we're the leader and
                    // still in the transitional C_old,new, now append the final
                    // C_new to leave joint consensus (§6).
                    if self.role == Role::Leader && cfg.old.is_some() {
                        let final_cfg = crate::types::ClusterConfig {
                            new: cfg.new.clone(),
                            old: None,
                        };
                        self.append_config(final_cfg);
                    }
                    // Config entries produce no state-machine result, but still
                    // notify so a waiter on this index unblocks.
                    if let Some(tx) = &self.applied_tx {
                        let _ = tx.send(Applied { index: idx, term: entry.term, result: Vec::new() });
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Snapshots / log compaction (§7)
    // -------------------------------------------------------------------------

    /// Compact the log: capture the state machine's current state as a snapshot
    /// covering everything applied so far, then discard those log entries.
    /// Safe to call anytime; a no-op if there's nothing new to compact.
    pub fn compact(&mut self) {
        // We can only snapshot up to what's been applied.
        let up_to = self.last_applied;
        if up_to <= self.last_included_index {
            return; // nothing new
        }
        let data = self.state_machine.snapshot();
        // Term of the new boundary entry (must be known).
        let boundary_term = self.term_at(up_to).unwrap_or(self.last_included_term);

        // Drop entries with absolute index <= up_to. Keep the suffix.
        if let Some(off) = self.offset(up_to) {
            // off is the index of `up_to` in the live log; drain 0..=off.
            self.log.drain(0..=off);
        } else {
            // up_to is beyond our live log (shouldn't happen), clear all.
            self.log.clear();
        }

        self.last_included_index = up_to;
        self.last_included_term = boundary_term;
        self.snapshot = Some(data);
        self.persist();
    }

    /// Number of live (un-compacted) log entries — used by the runtime to
    /// decide when to trigger compaction.
    pub fn live_log_len(&self) -> usize {
        self.log.len()
    }
}
