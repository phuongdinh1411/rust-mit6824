//! The threaded runtime: turns the synchronous `RaftNode` state machine into a
//! live server, and wires several servers into an in-process cluster (Phase 6).
//!
//! Recall the architecture: ONE thread owns the node and processes `Command`s
//! off a channel. Here we finally build that thread, plus:
//!   - an election-timer thread that injects `ElectionTimeout` periodically
//!     (with per-node jitter to avoid split votes)
//!   - a heartbeat-timer thread (its ticks are ignored unless we're leader)
//!   - a `ChannelNetwork` so nodes deliver messages to each other's inboxes
//!   - a client API: `propose_and_wait`, `is_leader`, `read`, `compact`
//!
//! Everything is in-process (channels, not TCP). A TCP transport later means
//! implementing `Transport` over sockets and feeding decoded messages into each
//! server's inbox — the Raft core does not change.

use std::collections::HashMap;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::node::{Applied, RaftNode};
use crate::state_machine::StateMachine;
use crate::storage::Storage;
use crate::transport::{Event, Message, Transport};
use crate::types::{LogIndex, NodeId, Term};

/// What the owning thread receives: a Raft `Event` (network or timer) or a
/// client request. Folding both into one enum keeps the owning thread on a
/// single blocking `recv()` — the whole point of the single-owner design.
enum Command {
    Raft(Event),
    /// Propose `data`; once it is applied on this node, send the state
    /// machine's result. If we're not the leader, send `None` immediately.
    Propose {
        data: Vec<u8>,
        reply: Sender<Option<Vec<u8>>>,
    },
    /// Read-only local query against the applied state machine.
    Read {
        query: Vec<u8>,
        reply: Sender<Vec<u8>>,
    },
    /// Are we currently the leader?
    IsLeader(Sender<bool>),
    /// Compact the log into a snapshot (up to what's applied). Replies when done.
    Compact(Sender<()>),
    Shutdown,
}

/// Routes messages between in-process servers. Each server registers its inbox;
/// `Transport::send` delivers an `Event::Message` to the destination's inbox.
#[derive(Clone, Default)]
pub struct ChannelNetwork {
    inboxes: Arc<Mutex<HashMap<NodeId, Sender<Command>>>>,
}

impl ChannelNetwork {
    pub fn new() -> Self {
        Self::default()
    }
    fn register(&self, id: NodeId, inbox: Sender<Command>) {
        self.inboxes.lock().unwrap().insert(id, inbox);
    }
}

/// The node's `Transport`: knows our own id so replies carry the right `from`.
struct ChannelTransport {
    me: NodeId,
    net: ChannelNetwork,
}

impl Transport for ChannelTransport {
    fn send(&self, to: NodeId, msg: Message) {
        let inboxes = self.net.inboxes.lock().unwrap();
        if let Some(inbox) = inboxes.get(&to) {
            // Best-effort delivery, tagged with our id. A failed send == a lost
            // packet, which Raft tolerates.
            let _ = inbox.send(Command::Raft(Event::Message { from: self.me, msg }));
        }
    }
}

/// A running Raft server: the owning thread plus timer threads, with a handle
/// to submit requests.
pub struct RaftServer {
    id: NodeId,
    tx: Sender<Command>,
    handles: Vec<JoinHandle<()>>,
    running: Arc<Mutex<bool>>,
}

impl RaftServer {
    /// Spawn a server for node `id`. All servers in a cluster share one `net`.
    ///
    /// The election timeout is randomized per round in `[base, 2*base)` to
    /// avoid repeated split votes; `heartbeat_interval` must be comfortably
    /// smaller than `election_timeout`.
    pub fn start(
        id: NodeId,
        peers: Vec<NodeId>,
        net: ChannelNetwork,
        storage: Arc<dyn Storage>,
        state_machine: Box<dyn StateMachine>,
        election_timeout: Duration,
        heartbeat_interval: Duration,
    ) -> Self {
        let (tx, rx): (Sender<Command>, Receiver<Command>) = channel();
        net.register(id, tx.clone());

        let (applied_tx, applied_rx) = channel::<Applied>();
        let transport = Arc::new(ChannelTransport { me: id, net: net.clone() });

        let mut node = RaftNode::with_storage(id, peers, transport, storage)
            .with_state_machine(state_machine)
            .with_applied_sender(applied_tx);

        let running = Arc::new(Mutex::new(true));
        let mut handles = Vec::new();

        // --- election timer ---
        {
            let tx = tx.clone();
            let running = running.clone();
            let base_ms = election_timeout.as_millis() as u64;
            let mut seed = id.wrapping_add(1);
            handles.push(thread::spawn(move || {
                while *running.lock().unwrap() {
                    // Deterministic LCG jitter in [base, 2*base) — no rng crate.
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let jitter = (seed >> 33) % (base_ms + 1);
                    thread::sleep(Duration::from_millis(base_ms + jitter));
                    if tx.send(Command::Raft(Event::ElectionTimeout)).is_err() {
                        break;
                    }
                }
            }));
        }

        // --- heartbeat timer ---
        {
            let tx = tx.clone();
            let running = running.clone();
            handles.push(thread::spawn(move || {
                while *running.lock().unwrap() {
                    thread::sleep(heartbeat_interval);
                    if tx.send(Command::Raft(Event::HeartbeatTick)).is_err() {
                        break;
                    }
                }
            }));
        }

        // --- owning thread: the sole mutator of `node` ---
        {
            handles.push(thread::spawn(move || {
                // Clients waiting for a specific log index to be applied. We key
                // on index but ALSO remember the term the entry was proposed
                // under: if leadership changes and a *different* command ends up
                // at that index, the applied term won't match and we return
                // `None` so the client retries instead of getting the wrong
                // command's result.
                let mut waiters: HashMap<LogIndex, (Term, Sender<Option<Vec<u8>>>)> =
                    HashMap::new();

                // Forward applied notifications to waiting clients, matching on
                // both index and term.
                let drain_applied =
                    |waiters: &mut HashMap<LogIndex, (Term, Sender<Option<Vec<u8>>>)>,
                     applied_rx: &Receiver<Applied>| {
                        while let Ok(applied) = applied_rx.try_recv() {
                            if let Some((expected_term, w)) = waiters.remove(&applied.index) {
                                if applied.term == expected_term {
                                    let _ = w.send(Some(applied.result));
                                } else {
                                    // A different entry took this index — the
                                    // command we proposed was overwritten by a
                                    // new leader. Tell the client to retry.
                                    let _ = w.send(None);
                                }
                            }
                        }
                    };

                loop {
                    match rx.recv() {
                        Ok(Command::Raft(event)) => {
                            node.step(event);
                            drain_applied(&mut waiters, &applied_rx);
                        }
                        Ok(Command::Propose { data, reply }) => {
                            match node.propose(data) {
                                Some(index) => {
                                    // Record the term we proposed under so the
                                    // applied entry can be verified as ours.
                                    let term = node.current_term();
                                    waiters.insert(index, (term, reply));
                                    drain_applied(&mut waiters, &applied_rx);
                                }
                                None => {
                                    let _ = reply.send(None); // not the leader
                                }
                            }
                        }
                        Ok(Command::Read { query, reply }) => {
                            let _ = reply.send(node.query(&query));
                        }
                        Ok(Command::IsLeader(reply)) => {
                            let _ = reply.send(node.is_leader());
                        }
                        Ok(Command::Compact(reply)) => {
                            node.compact();
                            let _ = reply.send(());
                        }
                        Ok(Command::Shutdown) | Err(_) => break,
                    }
                }
            }));
        }

        RaftServer { id, tx, handles, running }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Propose a command and block until it is applied on this node, returning
    /// the state machine's result — or `None` if this node is not the leader
    /// (the client should retry against another node).
    pub fn propose_and_wait(&self, data: Vec<u8>) -> Option<Vec<u8>> {
        let (reply_tx, reply_rx) = channel();
        self.tx
            .send(Command::Propose { data, reply: reply_tx })
            .ok()?;
        // Blocks until the owning thread reports apply (Some) or not-leader
        // (None). A dropped sender (server gone) also yields None.
        reply_rx.recv().ok().flatten()
    }

    /// Read-only local query (may be slightly stale on followers).
    pub fn read(&self, query: Vec<u8>) -> Vec<u8> {
        let (reply_tx, reply_rx) = channel();
        if self
            .tx
            .send(Command::Read { query, reply: reply_tx })
            .is_err()
        {
            return Vec::new();
        }
        reply_rx.recv().unwrap_or_default()
    }

    pub fn is_leader(&self) -> bool {
        let (reply_tx, reply_rx) = channel();
        if self.tx.send(Command::IsLeader(reply_tx)).is_err() {
            return false;
        }
        reply_rx.recv().unwrap_or(false)
    }

    /// Trigger log compaction (fold applied entries into a snapshot). Blocks
    /// until the owning thread has done it.
    pub fn compact(&self) {
        let (reply_tx, reply_rx) = channel();
        if self.tx.send(Command::Compact(reply_tx)).is_ok() {
            let _ = reply_rx.recv();
        }
    }

    pub fn shutdown(self) {
        *self.running.lock().unwrap() = false;
        let _ = self.tx.send(Command::Shutdown);
        for h in self.handles {
            let _ = h.join();
        }
    }

    /// Signal the server to stop WITHOUT consuming it or joining its threads.
    /// Useful in tests to simulate a node crash while other handles to it still
    /// exist (e.g. a client's shared `Arc`). The owning thread exits, so future
    /// requests to this node fail (as a crashed node's would). Threads are
    /// reaped when the process exits.
    pub fn stop(&self) {
        *self.running.lock().unwrap() = false;
        let _ = self.tx.send(Command::Shutdown);
    }
}
