//! The **shard controller**: a small replicated service that decides which
//! group owns which shard, and hands out numbered `Config`s.
//!
//! It is itself a Raft group (reusing `raft::RaftServer`), with its own state
//! machine (`CtrlerStore`). Think of it as the "brain" that all the shard
//! groups and clients consult to learn the current layout.
//!
//! Operations (all go through Raft, so every replica agrees):
//!   - **Join**  — add new groups, then rebalance shards over the larger set.
//!   - **Leave** — remove groups, reassigning their shards to those remaining.
//!   - **Move**  — force one shard to a specific group (manual override).
//!   - **Query** — read a config by number (or the latest).
//!
//! Like the KV service, requests carry `(client_id, seq)` so retries are
//! de-duplicated (at-most-once).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use raft::runtime::{ChannelNetwork, RaftServer};
use raft::storage::Storage;
use raft::{NodeId, StateMachine};

use crate::config::{Config, Gid};

// ---------------------------------------------------------------------------
// Operations (the commands that ride the controller's Raft log)
// ---------------------------------------------------------------------------

/// A controller command. `client_id` + `seq` drive de-duplication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CtrlerOp {
    pub client_id: u64,
    pub seq: u64,
    pub kind: CtrlerOpKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CtrlerOpKind {
    /// Add these groups (gid -> server node ids), then rebalance.
    Join(BTreeMap<Gid, Vec<NodeId>>),
    /// Remove these groups, then rebalance their shards onto the rest.
    Leave(Vec<Gid>),
    /// Assign one shard to one group directly.
    Move { shard: usize, gid: Gid },
    /// Read a config by number; `usize::MAX` means "the latest".
    Query(usize),
}

impl CtrlerOp {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }
    fn decode(bytes: &[u8]) -> Option<CtrlerOp> {
        serde_json::from_slice(bytes).ok()
    }
}

// ---------------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct Session {
    last_seq: u64,
    /// Cached serialized result (a Config as JSON) for Query dedup.
    last_result: Vec<u8>,
}

/// The controller's replicated state: the full history of configs plus the
/// per-client dedup table.
#[derive(Serialize, Deserialize)]
pub struct CtrlerStore {
    /// configs[i] has num == i. configs[0] is the initial (empty) config.
    configs: Vec<Config>,
    sessions: HashMap<u64, Session>,
}

impl Default for CtrlerStore {
    fn default() -> Self {
        CtrlerStore {
            configs: vec![Config::initial()],
            sessions: HashMap::new(),
        }
    }
}

impl CtrlerStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn latest(&self) -> &Config {
        self.configs.last().expect("always >= 1 config")
    }

    /// Clone the latest config, bump its number, and return it ready to mutate.
    fn next_config(&self) -> Config {
        let mut c = self.latest().clone();
        c.num += 1;
        c
    }

    fn do_join(&mut self, groups: BTreeMap<Gid, Vec<NodeId>>) {
        let mut c = self.next_config();
        for (gid, servers) in groups {
            c.groups.insert(gid, servers);
        }
        c.rebalance();
        self.configs.push(c);
    }

    fn do_leave(&mut self, gids: Vec<Gid>) {
        let mut c = self.next_config();
        for gid in gids {
            c.groups.remove(&gid);
        }
        c.rebalance();
        self.configs.push(c);
    }

    fn do_move(&mut self, shard: usize, gid: Gid) {
        let mut c = self.next_config();
        if shard < c.shards.len() {
            c.shards[shard] = gid;
        }
        self.configs.push(c);
    }

    /// Return the requested config, serialized. `usize::MAX` (or any num beyond
    /// the end) yields the latest.
    fn do_query(&self, num: usize) -> Vec<u8> {
        let cfg = if num == usize::MAX || num >= self.configs.len() {
            self.latest()
        } else {
            &self.configs[num]
        };
        serde_json::to_vec(cfg).unwrap_or_default()
    }
}

impl StateMachine for CtrlerStore {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        let op = match CtrlerOp::decode(command) {
            Some(op) => op,
            None => return Vec::new(),
        };

        // Dedup: Query is read-only so it never needs dedup, but Join/Leave/Move
        // mutate and MUST be applied at most once.
        let is_read = matches!(op.kind, CtrlerOpKind::Query(_));
        if !is_read {
            if let Some(s) = self.sessions.get(&op.client_id) {
                if op.seq <= s.last_seq {
                    return s.last_result.clone(); // duplicate: cached (empty) result
                }
            }
        }

        let result = match op.kind {
            CtrlerOpKind::Join(groups) => {
                self.do_join(groups);
                Vec::new()
            }
            CtrlerOpKind::Leave(gids) => {
                self.do_leave(gids);
                Vec::new()
            }
            CtrlerOpKind::Move { shard, gid } => {
                self.do_move(shard, gid);
                Vec::new()
            }
            CtrlerOpKind::Query(num) => self.do_query(num),
        };

        if !is_read {
            self.sessions.insert(
                op.client_id,
                Session {
                    last_seq: op.seq,
                    last_result: result.clone(),
                },
            );
        }
        result
    }

    fn snapshot(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }
    fn restore(&mut self, snapshot: &[u8]) {
        if let Ok(s) = serde_json::from_slice::<CtrlerStore>(snapshot) {
            *self = s;
        }
    }
}

// ---------------------------------------------------------------------------
// Server wrapper
// ---------------------------------------------------------------------------

/// One controller replica. Wraps a `raft::RaftServer` running `CtrlerStore`.
pub struct ShardCtrlerServer {
    raft: RaftServer,
}

impl ShardCtrlerServer {
    pub fn start(
        id: NodeId,
        peers: Vec<NodeId>,
        net: ChannelNetwork,
        storage: Arc<dyn Storage>,
        election_timeout: Duration,
        heartbeat_interval: Duration,
    ) -> Self {
        let raft = RaftServer::start(
            id,
            peers,
            net,
            storage,
            Box::new(CtrlerStore::new()),
            election_timeout,
            heartbeat_interval,
        );
        ShardCtrlerServer { raft }
    }

    pub fn id(&self) -> NodeId {
        self.raft.id()
    }
    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }
    pub fn stop(&self) {
        self.raft.stop();
    }

    /// Submit an op; returns the serialized result (a Config for Query, empty
    /// otherwise) or `None` if not the leader.
    fn submit(&self, op: &CtrlerOp) -> Option<Vec<u8>> {
        self.raft.propose_and_wait(op.encode())
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// A client of the shard controller. Used by both application clients (to find
/// which group holds a key) and by shard servers (to learn about reconfigs).
pub struct CtrlerClerk {
    servers: Vec<Arc<ShardCtrlerServer>>,
    client_id: u64,
    next_seq: u64,
    leader_hint: usize,
}

impl CtrlerClerk {
    pub fn new(client_id: u64, servers: Vec<Arc<ShardCtrlerServer>>) -> Self {
        CtrlerClerk {
            servers,
            client_id,
            next_seq: 1,
            leader_hint: 0,
        }
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    fn run(&mut self, kind: CtrlerOpKind) -> Vec<u8> {
        let op = CtrlerOp {
            client_id: self.client_id,
            seq: self.next_seq(),
            kind,
        };
        let n = self.servers.len();
        let mut attempt = self.leader_hint;
        loop {
            if let Some(result) = self.servers[attempt % n].submit(&op) {
                self.leader_hint = attempt % n;
                return result;
            }
            attempt += 1;
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn join(&mut self, groups: BTreeMap<Gid, Vec<NodeId>>) {
        self.run(CtrlerOpKind::Join(groups));
    }
    pub fn leave(&mut self, gids: Vec<Gid>) {
        self.run(CtrlerOpKind::Leave(gids));
    }
    pub fn move_shard(&mut self, shard: usize, gid: Gid) {
        self.run(CtrlerOpKind::Move { shard, gid });
    }

    /// Query a config by number (`usize::MAX` = latest).
    pub fn query(&mut self, num: usize) -> Config {
        let bytes = self.run(CtrlerOpKind::Query(num));
        serde_json::from_slice(&bytes).unwrap_or_else(|_| Config::initial())
    }

    pub fn query_latest(&mut self) -> Config {
        self.query(usize::MAX)
    }
}
