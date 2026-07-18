//! The shard KV **state machine** and the operations that reconfigure it.
//!
//! This is the heart of live shard migration. Each group runs one of these
//! (replicated by its own Raft group). It tracks, per shard:
//!   - the **data** (key/value pairs) for that shard, and
//!   - a **status** describing our relationship to that shard right now.
//!
//! ## Shard lifecycle during a reconfiguration (the key idea)
//!
//! When the controller publishes a new config, ownership of some shards moves
//! between groups. We can't move data instantly, so each shard walks through
//! states:
//!
//! ```text
//!   NotOwned ──(new config gives it to us, someone else had it)──► Pulling
//!   Pulling  ──(we fetched the data from the old owner)──────────► Serving
//!   Serving  ──(new config gives it to someone else)────────────► BePulled
//!   BePulled ──(the new owner confirmed it has the data)────────► NotOwned
//! ```
//!
//! We only serve client requests for a shard when it's **Serving** AND the
//! current config says it's ours. Everything else → "wrong group", and the
//! client re-queries the controller and retries elsewhere.
//!
//! Crucially, we advance configs **one number at a time**, and only when every
//! shard is stable (nothing mid-migration). That single rule tames almost all
//! of the concurrency.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use raft::StateMachine;

use crate::config::{Config, Gid, INVALID_GID, NSHARDS};

/// Our relationship to a shard at this instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardStatus {
    /// Not ours — reject client requests for it.
    NotOwned,
    /// Ours per the config, and we have the data: serve it.
    Serving,
    /// Ours per the new config, but we still need to fetch the data from the
    /// previous owner. Reject client requests until it arrives.
    Pulling,
    /// Was ours; the new config gave it away. We keep the data until the new
    /// owner pulls it, then discard. Reject client requests.
    BePulled,
}

/// A client command. `client_id` + `seq` drive de-duplication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientOp {
    pub client_id: u64,
    pub seq: u64,
    pub kind: ClientOpKind,
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientOpKind {
    Get,
    Put,
    Append,
}

/// The set of commands that ride a shard group's Raft log. Client ops plus the
/// three internal reconfiguration ops.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ShardCommand {
    Client(ClientOp),
    /// Adopt the next config (must be current num + 1, and all shards stable).
    NewConfig(Config),
    /// Install shard data pulled from the previous owner.
    InstallShard {
        num: usize,
        shard: usize,
        data: HashMap<String, String>,
        sessions: HashMap<u64, Session>,
    },
    /// Drop a shard we've handed off (its new owner has it now).
    DeleteShard { num: usize, shard: usize },
}

impl ShardCommand {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }
    pub fn decode(bytes: &[u8]) -> Option<ShardCommand> {
        serde_json::from_slice(bytes).ok()
    }
}

/// Per-client dedup entry. Public because it is migrated between groups.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Session {
    pub last_seq: u64,
    pub last_result: String,
}

/// The reply from applying a client op, so the server can distinguish "wrong
/// group" (client must retry elsewhere) from a real result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientReply {
    pub wrong_group: bool,
    pub value: String,
}

impl ClientReply {
    fn ok(value: String) -> Vec<u8> {
        serde_json::to_vec(&ClientReply { wrong_group: false, value }).unwrap_or_default()
    }
    fn wrong_group() -> Vec<u8> {
        serde_json::to_vec(&ClientReply { wrong_group: true, value: String::new() })
            .unwrap_or_default()
    }
}

/// Read-only requests the server issues against the store (via
/// `StateMachine::query`) to drive migration. These never mutate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReadReq {
    /// Snapshot of migration-relevant status.
    Status,
    /// Export a shard we're holding for handoff.
    Export { num: usize, shard: usize },
}

/// Response to `ReadReq::Status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusResp {
    pub config_num: usize,
    pub stable: bool,
    pub pulling: Vec<usize>,
    pub be_pulled: Vec<usize>,
}

/// Response to `ReadReq::Export`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportResp {
    pub found: bool,
    pub data: HashMap<String, String>,
    pub sessions: HashMap<u64, Session>,
}

/// The replicated state of one shard group.
#[derive(Serialize, Deserialize)]
pub struct ShardKvStore {
    /// This group's id — needed to decide which shards are "ours".
    gid: Gid,
    /// The config we're currently operating under.
    config: Config,
    /// Per-shard status.
    status: Vec<ShardStatus>,
    /// Per-shard key/value data.
    data: Vec<HashMap<String, String>>,
    /// Dedup table (migrated wholesale between groups on shard transfer).
    sessions: HashMap<u64, Session>,
}

impl ShardKvStore {
    pub fn new(gid: Gid) -> Self {
        ShardKvStore {
            gid,
            config: Config::initial(),
            status: vec![ShardStatus::NotOwned; NSHARDS],
            data: (0..NSHARDS).map(|_| HashMap::new()).collect(),
            sessions: HashMap::new(),
        }
    }

    // ---- read-only accessors used by the server / poller ----

    pub fn config_num(&self) -> usize {
        self.config.num
    }

    /// True when no shard is mid-migration — safe to advance to the next config.
    pub fn is_stable(&self) -> bool {
        self.status
            .iter()
            .all(|s| *s == ShardStatus::Serving || *s == ShardStatus::NotOwned)
    }

    /// Shards we still need to pull, with the group to pull each from (the owner
    /// in the PREVIOUS config). Used by the server to drive migration.
    pub fn shards_to_pull(&self, prev_config: &Config) -> Vec<(usize, Gid)> {
        self.status
            .iter()
            .enumerate()
            .filter(|(_, s)| **s == ShardStatus::Pulling)
            .map(|(shard, _)| (shard, prev_config.shards[shard]))
            .collect()
    }

    /// Shards we're holding for someone else to pull.
    pub fn shards_to_send(&self) -> Vec<usize> {
        self.status
            .iter()
            .enumerate()
            .filter(|(_, s)| **s == ShardStatus::BePulled)
            .map(|(shard, _)| shard)
            .collect()
    }

    /// Export a shard's data + the full dedup table, for handing to its new
    /// owner. Returns `None` unless we're holding it (BePulled) at this config
    /// number. Reading directly is safe because BePulled data is frozen.
    pub fn export_shard(
        &self,
        num: usize,
        shard: usize,
    ) -> Option<(HashMap<String, String>, HashMap<u64, Session>)> {
        if num == self.config.num && self.status[shard] == ShardStatus::BePulled {
            Some((self.data[shard].clone(), self.sessions.clone()))
        } else {
            None
        }
    }

    // ---- op application helpers ----

    fn apply_client(&mut self, op: &ClientOp) -> Vec<u8> {
        let shard = crate::config::key_to_shard(&op.key);

        // Gate: the config must say this shard is ours AND we must actually
        // have it ready (Serving). Both checks matter.
        if self.config.shards[shard] != self.gid || self.status[shard] != ShardStatus::Serving {
            return ClientReply::wrong_group();
        }

        // Dedup (writes only; Get is idempotent but we still cache for a
        // consistent retried result).
        if let Some(s) = self.sessions.get(&op.client_id) {
            if op.seq <= s.last_seq {
                return ClientReply::ok(s.last_result.clone());
            }
        }

        let map = &mut self.data[shard];
        let result = match op.kind {
            ClientOpKind::Get => map.get(&op.key).cloned().unwrap_or_default(),
            ClientOpKind::Put => {
                map.insert(op.key.clone(), op.value.clone());
                String::new()
            }
            ClientOpKind::Append => {
                let e = map.entry(op.key.clone()).or_default();
                e.push_str(&op.value);
                e.clone()
            }
        };
        self.sessions.insert(
            op.client_id,
            Session { last_seq: op.seq, last_result: result.clone() },
        );
        ClientReply::ok(result)
    }

    fn apply_new_config(&mut self, new_config: Config) {
        // One at a time, and only when everything is stable.
        if new_config.num != self.config.num + 1 || !self.is_stable() {
            return;
        }
        let old = &self.config;
        let mut new_status = self.status.clone();
        for shard in 0..NSHARDS {
            let old_owner = old.shards[shard];
            let new_owner = new_config.shards[shard];
            if new_owner == self.gid && old_owner != self.gid {
                // We're gaining this shard.
                if old_owner == INVALID_GID {
                    // Nobody had it (initial config) — no data to fetch.
                    new_status[shard] = ShardStatus::Serving;
                } else {
                    new_status[shard] = ShardStatus::Pulling;
                }
            } else if old_owner == self.gid && new_owner != self.gid {
                // We're giving this shard away; hold it until pulled.
                new_status[shard] = ShardStatus::BePulled;
            } else if new_owner == self.gid {
                new_status[shard] = ShardStatus::Serving; // kept
            } else {
                new_status[shard] = ShardStatus::NotOwned;
            }
        }
        self.status = new_status;
        self.config = new_config;
    }

    fn apply_install_shard(
        &mut self,
        num: usize,
        shard: usize,
        data: HashMap<String, String>,
        sessions: HashMap<u64, Session>,
    ) {
        if num != self.config.num || self.status[shard] != ShardStatus::Pulling {
            return; // stale or already installed — idempotent no-op
        }
        self.data[shard] = data;
        // Merge dedup tables by max seq so at-most-once survives migration.
        for (client, incoming) in sessions {
            let keep = match self.sessions.get(&client) {
                Some(existing) if existing.last_seq >= incoming.last_seq => existing.clone(),
                _ => incoming,
            };
            self.sessions.insert(client, keep);
        }
        self.status[shard] = ShardStatus::Serving;
    }

    fn apply_delete_shard(&mut self, num: usize, shard: usize) {
        if num != self.config.num || self.status[shard] != ShardStatus::BePulled {
            return; // idempotent
        }
        self.data[shard].clear();
        self.status[shard] = ShardStatus::NotOwned;
    }
}

impl StateMachine for ShardKvStore {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        let cmd = match ShardCommand::decode(command) {
            Some(c) => c,
            None => return Vec::new(),
        };
        match cmd {
            ShardCommand::Client(op) => self.apply_client(&op),
            ShardCommand::NewConfig(cfg) => {
                self.apply_new_config(cfg);
                Vec::new()
            }
            ShardCommand::InstallShard { num, shard, data, sessions } => {
                self.apply_install_shard(num, shard, data, sessions);
                Vec::new()
            }
            ShardCommand::DeleteShard { num, shard } => {
                self.apply_delete_shard(num, shard);
                Vec::new()
            }
        }
    }

    fn snapshot(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }
    fn restore(&mut self, snapshot: &[u8]) {
        if let Ok(s) = serde_json::from_slice::<ShardKvStore>(snapshot) {
            *self = s;
        }
    }

    /// Read-only migration queries (see `ReadReq`). Runs on the owning thread,
    /// so it sees a consistent snapshot of applied state.
    fn query(&self, query: &[u8]) -> Vec<u8> {
        let req: ReadReq = match serde_json::from_slice(query) {
            Ok(r) => r,
            Err(_) => return Vec::new(),
        };
        match req {
            ReadReq::Status => {
                let resp = StatusResp {
                    config_num: self.config.num,
                    stable: self.is_stable(),
                    pulling: self
                        .status
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| **s == ShardStatus::Pulling)
                        .map(|(i, _)| i)
                        .collect(),
                    be_pulled: self.shards_to_send(),
                };
                serde_json::to_vec(&resp).unwrap_or_default()
            }
            ReadReq::Export { num, shard } => {
                let resp = match self.export_shard(num, shard) {
                    Some((data, sessions)) => ExportResp { found: true, data, sessions },
                    None => ExportResp {
                        found: false,
                        data: HashMap::new(),
                        sessions: HashMap::new(),
                    },
                };
                serde_json::to_vec(&resp).unwrap_or_default()
            }
        }
    }
}
