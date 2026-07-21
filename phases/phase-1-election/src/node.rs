//! The Raft node state machine — Phase 1: leader election.
//!
//! `RaftNode` holds all state and exposes `step(event)`. Everything is
//! single-threaded and synchronous, so tests drive the full protocol without
//! threads.
//!
//! Deferred to later phases:
//!   - real log replication + commit (Phase 2)
//!   - the up-to-date vote check / election restriction (Phase 3)
//!   - persistence (Phase 4), state machine + runtime (Phase 5),
//!     snapshots (Phase 6), membership changes (Phase 7)

use std::sync::Arc;

use crate::rpc::{AppendEntriesArgs, AppendEntriesReply, RequestVoteArgs, RequestVoteReply};
use crate::transport::{Event, Message, Transport};
use crate::types::{LogEntry, LogIndex, NodeId, Role, Term};

/// A Raft node. Owns its state exclusively; only the owning thread touches it.
pub struct RaftNode {
    pub id: NodeId,
    /// Full cluster membership, including self. Phase 7 generalizes this to a
    /// `ClusterConfig` to support membership changes.
    peers: Vec<NodeId>,

    // ---- persistent state (Phase 4 makes these durable) ----
    current_term: Term,
    voted_for: Option<NodeId>,
    log: Vec<LogEntry>,

    // ---- volatile state ----
    role: Role,
    /// Votes tallied while a candidate (including our own). Phase 7 turns this
    /// into a `HashSet<NodeId>` so joint-consensus quorum checks work.
    votes_received: usize,

    transport: Arc<dyn Transport>,
}

impl RaftNode {
    pub fn new(id: NodeId, peers: Vec<NodeId>, transport: Arc<dyn Transport>) -> Self {
        RaftNode {
            id,
            peers,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            role: Role::Follower,
            votes_received: 0,
            transport,
        }
    }

    // ---- accessors for tests ----
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn current_term(&self) -> Term {
        self.current_term
    }
    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }
    pub fn log_len(&self) -> usize {
        self.log.len()
    }

    /// A strict majority of the cluster: 2 of 3, 3 of 5. Overlapping majorities
    /// are the backbone of Raft's safety.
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
    // Event dispatch
    // -------------------------------------------------------------------------

    pub fn step(&mut self, event: Event) {
        match event {
            Event::ElectionTimeout => self.on_election_timeout(),
            Event::HeartbeatTick => self.on_heartbeat_tick(),
            Event::Message { from, msg } => self.on_message(from, msg),
        }
    }

    /// The term rule (§5.1): any message carrying a higher term proves we're
    /// stale — adopt the term and become a follower. This is why two leaders
    /// can't coexist.
    fn maybe_step_down(&mut self, term: Term) {
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
            self.votes_received = 0;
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
        self.broadcast_heartbeats();
    }

    // -------------------------------------------------------------------------
    // Role transitions
    // -------------------------------------------------------------------------

    fn become_candidate(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.votes_received = 1; // vote for self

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
        // Single-node cluster: our own vote is already a majority.
        if self.votes_received >= self.majority() {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        // Assert authority immediately with heartbeats.
        self.broadcast_heartbeats();
    }

    /// Leaders broadcast empty AppendEntries as heartbeats.
    fn broadcast_heartbeats(&self) {
        let args = AppendEntriesArgs {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index: self.last_log_index(),
            prev_log_term: self.last_log_term(),
            entries: Vec::new(),
            leader_commit: 0,
        };
        for &peer in &self.peers {
            if peer != self.id {
                self.transport
                    .send(peer, Message::AppendEntries(args.clone()));
            }
        }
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

        // Phase 3 replaces this stub with the real up-to-date log check.
        let up_to_date = true;

        let grant = args.term >= self.current_term
            && (self.voted_for.is_none() || self.voted_for == Some(args.candidate_id))
            && up_to_date;
        if grant {
            self.voted_for = Some(args.candidate_id);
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

    /// Phase 1 only needs enough of this to make elections converge: reject
    /// stale leaders, otherwise become/stay a follower and acknowledge. Real
    /// log replication arrives in Phase 2.
    fn handle_append_entries(&mut self, from: NodeId, args: AppendEntriesArgs) {
        self.maybe_step_down(args.term);

        if args.term < self.current_term {
            self.reply_append(from, false);
            return;
        }

        // A valid leader for this term exists: a candidate steps down, a
        // follower stays a follower (its election timer would reset in the
        // runtime).
        self.role = Role::Follower;
        self.reply_append(from, true);
    }

    fn reply_append(&self, to: NodeId, success: bool) {
        let reply = AppendEntriesReply {
            term: self.current_term,
            success,
        };
        self.transport.send(to, Message::AppendEntriesReply(reply));
    }

    fn handle_append_entries_reply(&mut self, _from: NodeId, reply: AppendEntriesReply) {
        // In Phase 1 the leader has nothing to track yet; just watch for a
        // higher term. Phase 2 uses this to advance replication progress.
        self.maybe_step_down(reply.term);
    }
}
