//! The Raft node state machine — Phase 5: state machine + client interaction.
//!
//! Adds to Phase 4 the actual *application* of committed entries. Previously
//! `apply_committed` only advanced a counter; now it feeds each committed
//! command to a `StateMachine` (in order, exactly once) and emits an `Applied`
//! notification so the runtime can answer a waiting client with the result.
//!
//! The three Figure-2 persistent fields — `current_term`, `voted_for`, `log` —
//! remain durable (Phase 4). Each is written to stable storage BEFORE the node
//! acts on the change.
//!
//! Still deferred: snapshots (Phase 6), membership (Phase 7). The log stays
//! 1-indexed with no compaction, and commands remain opaque bytes.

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
    pub id: NodeId,
    /// Full cluster membership, including self. Phase 7 generalizes to a config.
    peers: Vec<NodeId>,

    // ---- persistent state (Phase 4 makes these durable) ----
    current_term: Term,
    voted_for: Option<NodeId>,
    log: Vec<LogEntry>,

    // ---- volatile state on all nodes ----
    role: Role,
    votes_received: usize,
    /// Highest log index known to be committed (safe to apply). 0 = nothing.
    commit_index: LogIndex,
    /// Highest log index applied to the state machine. Phase 5 actually applies
    /// entries here (earlier phases only tracked the number).
    last_applied: LogIndex,

    // ---- volatile state on leaders (reinitialized after each election) ----
    /// For each peer, the next log index to send it.
    next_index: HashMap<NodeId, LogIndex>,
    /// For each peer, the highest index known to be replicated there.
    match_index: HashMap<NodeId, LogIndex>,

    transport: Arc<dyn Transport>,

    // ---- durability (Phase 4) ----
    /// Where persistent state (term, vote, log) is saved. Written before we act
    /// on any change to those fields.
    storage: Arc<dyn Storage>,

    // ---- application (Phase 5) ----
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
    /// same `Storage` and its term/vote/log come back. Volatile fields
    /// (`role`, `commit_index`, `last_applied`) always reset.
    pub fn with_storage(
        id: NodeId,
        peers: Vec<NodeId>,
        transport: Arc<dyn Transport>,
        storage: Arc<dyn Storage>,
    ) -> Self {
        // Restore persistent fields if present; otherwise start fresh.
        let restored = storage.load().expect("storage load failed");
        let (current_term, voted_for, log) = match restored {
            Some(s) => (s.current_term, s.voted_for, s.log),
            None => (0, None, Vec::new()),
        };

        RaftNode {
            id,
            peers,
            current_term,
            voted_for,
            log,
            role: Role::Follower, // volatile: always start as follower
            votes_received: 0,
            commit_index: 0,
            last_applied: 0,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            transport,
            storage,
            state_machine: Box::new(crate::state_machine::NullStateMachine),
            applied_tx: None,
        }
    }

    /// Install the state machine committed commands are applied to. Builder
    /// style. (Snapshot rehydration is Phase 6; here it just sets the field.)
    pub fn with_state_machine(mut self, sm: Box<dyn StateMachine>) -> Self {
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
        };
        self.storage
            .save(&state)
            .expect("failed to persist Raft state");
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

    /// Test/bootstrap helper: seed the log and term directly, as if this node
    /// had already participated in earlier terms. Not part of the normal
    /// protocol — real state arrives via replication or (Phase 4) persistence.
    #[doc(hidden)]
    pub fn seed_for_test(&mut self, current_term: Term, entries: Vec<LogEntry>) {
        self.current_term = current_term;
        self.log = entries;
        self.persist();
    }

    /// Term stored at a given 1-based log index, or `None` if out of range.
    /// Index 0 is the empty-prefix sentinel (term 0).
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.log.get((index - 1) as usize).map(|e| e.term)
    }

    fn majority(&self) -> usize {
        self.peers.len() / 2 + 1
    }

    fn last_log_index(&self) -> LogIndex {
        self.log.len() as u64
    }

    fn last_log_term(&self) -> Term {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }

    // -------------------------------------------------------------------------
    // Client entry point
    // -------------------------------------------------------------------------

    /// A client asks the leader to replicate `command`. Returns the assigned
    /// index, or `None` if not the leader (client retries against the leader).
    pub fn propose(&mut self, command: Vec<u8>) -> Option<LogIndex> {
        if self.role != Role::Leader {
            return None;
        }
        self.log.push(LogEntry {
            term: self.current_term,
            command,
        });
        self.persist(); // log changed
        let index = self.last_log_index();
        self.broadcast_append_entries();
        // Single-node cluster: we're our own majority, so commit immediately.
        self.maybe_advance_commit();
        Some(index)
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
            self.votes_received = 0;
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
        self.votes_received = 1;
        self.persist(); // term + voted_for changed

        let args = RequestVoteArgs {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        for &peer in &self.peers {
            if peer != self.id {
                self.transport.send(peer, Message::RequestVote(args.clone()));
            }
        }
        if self.votes_received >= self.majority() {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;

        // Reinitialize per-follower tracking (§5.3). nextIndex is optimistic
        // (last index + 1); matchIndex is pessimistic (0).
        let next = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &peer in &self.peers {
            if peer != self.id {
                self.next_index.insert(peer, next);
                self.match_index.insert(peer, 0);
            }
        }

        self.broadcast_append_entries();
        // Single-node cluster: already a majority for any existing entry.
        self.maybe_advance_commit();
    }

    // -------------------------------------------------------------------------
    // Leader: sending AppendEntries
    // -------------------------------------------------------------------------

    fn broadcast_append_entries(&self) {
        for &peer in &self.peers {
            if peer != self.id {
                self.send_append_entries(peer);
            }
        }
    }

    /// Build and send the AppendEntries tailored to one follower, starting at
    /// its nextIndex. A caught-up follower gets an empty batch (heartbeat).
    fn send_append_entries(&self, peer: NodeId) {
        let next = *self
            .next_index
            .get(&peer)
            .unwrap_or(&(self.last_log_index() + 1));

        let prev_log_index = next - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);

        let entries: Vec<LogEntry> = if next <= self.last_log_index() {
            self.log[(next - 1) as usize..].to_vec()
        } else {
            Vec::new()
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

    // -------------------------------------------------------------------------
    // Message handlers
    // -------------------------------------------------------------------------

    fn on_message(&mut self, from: NodeId, msg: Message) {
        match msg {
            Message::RequestVote(args) => self.handle_request_vote(from, args),
            Message::RequestVoteReply(reply) => self.handle_request_vote_reply(from, reply),
            Message::AppendEntries(args) => self.handle_append_entries(from, args),
            Message::AppendEntriesReply(reply) => self.handle_append_entries_reply(from, reply),
        }
    }

    fn handle_request_vote(&mut self, from: NodeId, args: RequestVoteArgs) {
        self.maybe_step_down(args.term);

        // Election restriction (§5.4.1): grant only if the candidate's log is at
        // least as up-to-date as ours — higher last term wins; on a tie, the
        // longer log wins; equal counts as "at least as up-to-date".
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

    fn handle_request_vote_reply(&mut self, _from: NodeId, reply: RequestVoteReply) {
        self.maybe_step_down(reply.term);
        if self.role != Role::Candidate || reply.term != self.current_term {
            return;
        }
        if reply.vote_granted {
            self.votes_received += 1;
            if self.votes_received >= self.majority() {
                self.become_leader();
            }
        }
    }

    /// Follower side of replication (§5.3): consistency check, then
    /// append/overwrite entries, then advance commit.
    fn handle_append_entries(&mut self, from: NodeId, args: AppendEntriesArgs) {
        self.maybe_step_down(args.term);

        // 1. Reject stale leaders.
        if args.term < self.current_term {
            self.reply_append(from, false, 0, 0);
            return;
        }

        // A valid leader for this term exists.
        self.role = Role::Follower;

        // 2. Log Matching check.
        let prev_ok = args.prev_log_index == 0
            || self.term_at(args.prev_log_index) == Some(args.prev_log_term);

        if !prev_ok {
            // Hint: one past our last index, capped at prev_log_index.
            let conflict = (self.last_log_index() + 1).min(args.prev_log_index);
            self.reply_append(from, false, 0, conflict);
            return;
        }

        // 3. Append entries, resolving conflicts. Truncate ONLY on a real term
        //    conflict — a duplicate/reordered append must not erase good entries.
        let mut insert_at = args.prev_log_index;
        for entry in &args.entries {
            insert_at += 1;
            match self.term_at(insert_at) {
                Some(existing_term) if existing_term == entry.term => {
                    // Already have it; leave it (idempotent).
                }
                Some(_conflict) => {
                    self.log.truncate((insert_at - 1) as usize);
                    self.log.push(entry.clone());
                }
                None => {
                    self.log.push(entry.clone());
                }
            }
        }
        // The log may have changed; make it durable before we ack. Only bother
        // if this wasn't a pure heartbeat.
        if !args.entries.is_empty() {
            self.persist();
        }

        // 4. Advance commit toward the leader's, clamped to what we hold.
        if args.leader_commit > self.commit_index {
            let last_new = args.prev_log_index + args.entries.len() as u64;
            self.commit_index = args.leader_commit.min(last_new);
            self.apply_committed();
        }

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
        if self.role != Role::Leader || reply.term != self.current_term {
            return;
        }

        if reply.success {
            let m = reply.match_index;
            let entry = self.match_index.entry(from).or_insert(0);
            *entry = (*entry).max(m); // .max: stale replies can't rewind
            self.next_index.insert(from, m + 1);
            self.maybe_advance_commit();
        } else {
            // Rejected: back off using the hint and retry.
            let hint = reply.conflict_index.max(1);
            self.next_index.insert(from, hint);
            self.send_append_entries(from);
        }
    }

    // -------------------------------------------------------------------------
    // Commit advancement
    // -------------------------------------------------------------------------

    /// Leader: find the highest index replicated on a majority and, if it's in
    /// the current term, advance commit_index to it (§5.3, §5.4).
    fn maybe_advance_commit(&mut self) {
        for n in (self.commit_index + 1..=self.last_log_index()).rev() {
            // SAFETY (§5.4.2): only commit-by-count an entry from OUR OWN term.
            // (The reasoning belongs to Phase 3, but the guard lives here.)
            if self.term_at(n) != Some(self.current_term) {
                continue;
            }

            let mut count = 1; // ourselves
            for &peer in &self.peers {
                if peer != self.id && *self.match_index.get(&peer).unwrap_or(&0) >= n {
                    count += 1;
                }
            }
            if count >= self.majority() {
                self.commit_index = n;
                self.apply_committed();
                break;
            }
        }
    }

    /// Apply newly-committed entries to the state machine, in order, exactly
    /// once each. Emits an `Applied` notification per entry so a waiting client
    /// (via the runtime) can learn its command's result (Phase 5).
    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied;
            let entry = self.log[(idx - 1) as usize].clone();
            let result = self.state_machine.apply(&entry.command);
            if let Some(tx) = &self.applied_tx {
                let _ = tx.send(Applied {
                    index: idx,
                    term: entry.term,
                    result,
                });
            }
        }
    }
}
