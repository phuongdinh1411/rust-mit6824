//! `ShardKvClerk`: the application client for the sharded store.
//!
//! From the caller's view it's just `get` / `put` / `append`. Underneath it:
//!   1. hashes the key to a shard,
//!   2. asks the controller which group owns that shard (caching the config),
//!   3. sends the op to that group's servers (trying replicas to find the
//!      leader),
//!   4. on "wrong group" (the config moved under us) or timeout, re-queries the
//!      controller and retries.
//!
//! The `(client_id, seq)` on every op gives at-most-once semantics, exactly as
//! in the single-group KV service — retries across groups are safe.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::config::{key_to_shard, Config, Gid};
use crate::ctrler::{CtrlerClerk, ShardCtrlerServer};
use crate::server::ShardKvServer;
use crate::shard::{ClientOp, ClientOpKind};

/// Application client over a sharded KV deployment.
pub struct ShardKvClerk {
    /// Talks to the controller to learn the current config.
    ctrler: CtrlerClerk,
    /// All shard groups we might route to: gid -> its replicas.
    groups: HashMap<Gid, Vec<Arc<ShardKvServer>>>,
    /// Cached view of the current config (refreshed on wrong-group).
    config: Config,
    client_id: u64,
    next_seq: u64,
}

impl ShardKvClerk {
    pub fn new(
        client_id: u64,
        ctrler_servers: Vec<Arc<ShardCtrlerServer>>,
        groups: HashMap<Gid, Vec<Arc<ShardKvServer>>>,
    ) -> Self {
        ShardKvClerk {
            ctrler: CtrlerClerk::new(client_id.wrapping_add(1_000_000), ctrler_servers),
            groups,
            config: Config::initial(),
            client_id,
            next_seq: 1,
        }
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    fn run(&mut self, kind: ClientOpKind, key: String, value: String) -> String {
        let op = ClientOp {
            client_id: self.client_id,
            seq: self.next_seq(),
            kind,
            key: key.clone(),
            value,
        };
        let shard = key_to_shard(&key);

        loop {
            // Which group owns this shard right now?
            let gid = self.config.shards[shard];
            if let Some(servers) = self.groups.get(&gid) {
                // Try each replica; the leader (if it owns the shard) answers.
                for server in servers {
                    if let Ok(result) = server.client_op(&op) {
                        return result;
                    }
                }
            }
            // Either we don't know the owner yet, the group rejected us
            // (wrong group / not leader), or the config moved. Refresh the
            // config from the controller and retry the SAME op (its seq is
            // unchanged, so dedup makes retries safe).
            self.config = self.ctrler.query_latest();
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    pub fn get(&mut self, key: &str) -> String {
        self.run(ClientOpKind::Get, key.to_string(), String::new())
    }
    pub fn put(&mut self, key: &str, value: &str) {
        self.run(ClientOpKind::Put, key.to_string(), value.to_string());
    }
    pub fn append(&mut self, key: &str, value: &str) -> String {
        self.run(ClientOpKind::Append, key.to_string(), value.to_string())
    }
}
