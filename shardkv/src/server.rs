//! `ShardKvServer`: one replica of one shard group, plus the background
//! **config poller** that drives live migration.
//!
//! Cross-group communication (pulling shards from another group) is done with
//! direct in-process method calls via a shared [`GroupRegistry`] — the same
//! "hold an `Arc` to the other server and call it" pattern the clerks use. No
//! sockets; consistent with the whole project.
//!
//! ## What the poller does (leader only), every tick
//!
//! 1. Ask our own store for its migration `Status`.
//! 2. If we're **mid-migration** (some shard Pulling): for each shard we owe,
//!    find its previous owner (from the controller's older config), pull the
//!    data from that group, and commit an `InstallShard` through our Raft. Then
//!    tell the old owner to `DeleteShard`.
//! 3. If we're **stable**: ask the controller for the next config number. If it
//!    exists, commit a `NewConfig` through our Raft to begin the next move.
//!
//! Because every real change goes through this group's Raft log, all replicas
//! stay in lock-step — the poller only *proposes*; Raft decides.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use raft::runtime::{ChannelNetwork, RaftServer};
use raft::storage::Storage;
use raft::NodeId;

use crate::config::{Config, Gid};
use crate::ctrler::{CtrlerClerk, ShardCtrlerServer};
use crate::shard::{
    ClientOp, ClientReply, ExportResp, ReadReq, ShardCommand, ShardKvStore, StatusResp,
};

/// Maps a group id to that group's server replicas, so a group can reach
/// another to pull shards. Shared by every server in the deployment.
#[derive(Clone, Default)]
pub struct GroupRegistry {
    inner: Arc<Mutex<HashMap<Gid, Vec<Arc<ShardKvServer>>>>>,
}

impl GroupRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(&self, gid: Gid, servers: Vec<Arc<ShardKvServer>>) {
        self.inner.lock().unwrap().insert(gid, servers);
    }
    fn group(&self, gid: Gid) -> Option<Vec<Arc<ShardKvServer>>> {
        self.inner.lock().unwrap().get(&gid).cloned()
    }
}

/// One shard-group replica.
pub struct ShardKvServer {
    gid: Gid,
    raft: RaftServer,
    /// The shared registry, attached after all groups are built.
    registry: Mutex<Option<GroupRegistry>>,
    /// The background poller's control state.
    poller_running: Arc<Mutex<bool>>,
    poller_handle: Mutex<Option<JoinHandle<()>>>,
}

impl ShardKvServer {
    /// Construct a replica (does NOT start the poller — see `start_poller`,
    /// which is called after the registry is populated).
    pub fn start(
        gid: Gid,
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
            Box::new(ShardKvStore::new(gid)),
            election_timeout,
            heartbeat_interval,
        );
        ShardKvServer {
            gid,
            raft,
            registry: Mutex::new(None),
            poller_running: Arc::new(Mutex::new(false)),
            poller_handle: Mutex::new(None),
        }
    }

    /// Attach the shared group registry (call after every group is registered,
    /// before starting the poller).
    pub fn attach_registry(&self, registry: GroupRegistry) {
        *self.registry.lock().unwrap() = Some(registry);
    }

    pub fn gid(&self) -> Gid {
        self.gid
    }
    pub fn id(&self) -> NodeId {
        self.raft.id()
    }
    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    // ---- client-facing op path ----

    /// Apply a client op through Raft. Returns `Ok(value)` if served here, or
    /// `Err(())` meaning "wrong group / not leader" — the client should
    /// re-query the controller and retry.
    pub fn client_op(&self, op: &ClientOp) -> Result<String, ()> {
        let cmd = ShardCommand::Client(op.clone());
        match self.raft.propose_and_wait(cmd.encode()) {
            Some(bytes) => {
                let reply: ClientReply = serde_json::from_slice(&bytes).map_err(|_| ())?;
                if reply.wrong_group {
                    Err(())
                } else {
                    Ok(reply.value)
                }
            }
            None => Err(()), // not the leader
        }
    }

    // ---- cross-group migration entry points (called by other groups) ----

    /// Serve a shard-pull request: return the shard's data + dedup sessions if
    /// we're holding it for handoff. Leader-only (a follower's local read may be
    /// stale). Returns `None` if we can't serve it.
    fn handle_pull(&self, num: usize, shard: usize) -> Option<ExportResp> {
        if !self.is_leader() {
            return None;
        }
        let bytes = self.raft.read(serde_json::to_vec(&ReadReq::Export { num, shard }).unwrap());
        let resp: ExportResp = serde_json::from_slice(&bytes).ok()?;
        if resp.found { Some(resp) } else { None }
    }

    /// Commit a DeleteShard on this group (the shard has been handed off).
    fn handle_delete(&self, num: usize, shard: usize) {
        if !self.is_leader() {
            return;
        }
        let cmd = ShardCommand::DeleteShard { num, shard };
        let _ = self.raft.propose_and_wait(cmd.encode());
    }

    fn read_status(&self) -> Option<StatusResp> {
        let bytes = self.raft.read(serde_json::to_vec(&ReadReq::Status).unwrap());
        serde_json::from_slice(&bytes).ok()
    }

    // ---- the background poller ----

    /// Start the migration poller. Call AFTER `attach_registry` and after every
    /// group is registered. `ctrler_servers` lets the poller query the
    /// controller; `client_id` must be unique among controller clients.
    pub fn start_poller(
        self: &Arc<Self>,
        ctrler_servers: Vec<Arc<ShardCtrlerServer>>,
        client_id: u64,
        interval: Duration,
    ) {
        *self.poller_running.lock().unwrap() = true;
        let running = self.poller_running.clone();
        let me = Arc::clone(self);
        let handle = thread::spawn(move || {
            let mut ctrler = CtrlerClerk::new(client_id, ctrler_servers);
            while *running.lock().unwrap() {
                thread::sleep(interval);
                if !me.is_leader() {
                    continue; // only the leader drives migration
                }
                me.poll_once(&mut ctrler);
            }
        });
        *self.poller_handle.lock().unwrap() = Some(handle);
    }

    /// One poller iteration (leader only).
    fn poll_once(&self, ctrler: &mut CtrlerClerk) {
        let status = match self.read_status() {
            Some(s) => s,
            None => return,
        };

        if !status.stable {
            // Mid-migration: pull the shards we owe.
            self.do_pulls(ctrler, &status);
            return;
        }

        // Stable: try to advance to the next config, one number at a time.
        let next = ctrler.query(status.config_num + 1);
        if next.num == status.config_num + 1 {
            let cmd = ShardCommand::NewConfig(next);
            let _ = self.raft.propose_and_wait(cmd.encode());
        }
    }

    fn do_pulls(&self, ctrler: &mut CtrlerClerk, status: &StatusResp) {
        // We need the PREVIOUS config to learn who owned each pulling shard.
        let prev: Config = ctrler.query(status.config_num.saturating_sub(1));

        for &shard in &status.pulling {
            let source_gid = prev.shards[shard];
            let group = match self.registry_group(source_gid) {
                Some(g) => g,
                None => continue,
            };
            // Ask each replica of the source group; its leader answers.
            let mut pulled: Option<ExportResp> = None;
            for server in &group {
                if let Some(resp) = server.handle_pull(status.config_num, shard) {
                    pulled = Some(resp);
                    break;
                }
            }
            if let Some(resp) = pulled {
                // Commit the installed shard on our own Raft.
                let cmd = ShardCommand::InstallShard {
                    num: status.config_num,
                    shard,
                    data: resp.data,
                    sessions: resp.sessions,
                };
                if self.raft.propose_and_wait(cmd.encode()).is_some() {
                    // Tell the old owner to drop it.
                    for server in &group {
                        server.handle_delete(status.config_num, shard);
                    }
                }
            }
        }
    }

    /// Registry lookup — set once via `attach_registry`.
    fn registry_group(&self, gid: Gid) -> Option<Vec<Arc<ShardKvServer>>> {
        self.registry
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|r| r.group(gid))
    }

    pub fn stop(&self) {
        *self.poller_running.lock().unwrap() = false;
        self.raft.stop();
    }
}
