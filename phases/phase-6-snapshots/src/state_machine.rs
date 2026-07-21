//! The state machine that committed log entries are applied to (Phase 6).
//!
//! Raft replicates an ordered log of opaque commands; the *state machine* is
//! what those commands actually do. Raft guarantees every node applies the same
//! commands in the same order, so every node's state machine ends up identical.
//!
//! We define a trait so the Raft core stays agnostic, plus a simple key-value
//! store as a concrete example. Phase 6 adds `snapshot`/`restore` so committed
//! state can be captured and rehydrated for log compaction (§7).

use std::collections::HashMap;

/// Applies committed commands in log order. `apply` is called exactly once per
/// committed entry, in increasing index order, on every node.
///
/// The return value is the result of the command (e.g. the previous value for a
/// write, or the looked-up value for a read-through-the-log). On the leader we
/// route it back to the waiting client; on followers it's ignored.
pub trait StateMachine: Send {
    /// Apply one command's bytes; return a result payload (may be empty).
    fn apply(&mut self, command: &[u8]) -> Vec<u8>;

    /// Read-only local query — does NOT go through the log, so it reflects only
    /// what THIS node has applied so far. Handy for tests and for reads that
    /// tolerate staleness. (Linearizable reads must go through the log or use
    /// a read-index protocol; that's a later refinement.) Defaults to empty.
    fn query(&self, _query: &[u8]) -> Vec<u8> {
        Vec::new()
    }

    /// Serialize the entire current state, for a snapshot (§7). The bytes must
    /// be enough for `restore` to reconstruct identical state. Default: empty
    /// (a state machine that can't snapshot — fine for replication-only tests).
    fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }

    /// Replace all state with that captured in a snapshot produced by
    /// `snapshot`. Default: no-op.
    fn restore(&mut self, _snapshot: &[u8]) {}
}

/// A tiny key-value store. Commands are a trivial text protocol so the tests
/// and examples stay readable:
///   "SET key value"   -> stores value, returns the old value (or empty)
///   "GET key"         -> returns the current value (or empty)
///   "DEL key"         -> removes key, returns the old value (or empty)
///
/// A real system would use a compact binary command encoding; text keeps the
/// learning example legible.
#[derive(Default)]
pub struct KvStore {
    map: HashMap<String, String>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Read helper for tests/inspection (does NOT go through the log).
    pub fn get(&self, key: &str) -> Option<&String> {
        self.map.get(key)
    }
}

/// A no-op state machine: applies nothing, returns empty. The default when a
/// node only cares about replication (e.g. Phase 2 tests) and not application.
#[derive(Default)]
pub struct NullStateMachine;

impl StateMachine for NullStateMachine {
    fn apply(&mut self, _command: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

impl StateMachine for KvStore {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        let text = match std::str::from_utf8(command) {
            Ok(t) => t,
            Err(_) => return Vec::new(), // ignore malformed commands
        };
        let mut parts = text.splitn(3, ' ');
        let op = parts.next().unwrap_or("");
        match op {
            "SET" => {
                let key = parts.next().unwrap_or("").to_string();
                let val = parts.next().unwrap_or("").to_string();
                let old = self.map.insert(key, val).unwrap_or_default();
                old.into_bytes()
            }
            "GET" => {
                let key = parts.next().unwrap_or("");
                self.map.get(key).cloned().unwrap_or_default().into_bytes()
            }
            "DEL" => {
                let key = parts.next().unwrap_or("");
                self.map.remove(key).unwrap_or_default().into_bytes()
            }
            _ => Vec::new(),
        }
    }

    /// Read-only: only "GET key" is meaningful. Reflects this node's applied
    /// state.
    fn query(&self, query: &[u8]) -> Vec<u8> {
        let text = match std::str::from_utf8(query) {
            Ok(t) => t,
            Err(_) => return Vec::new(),
        };
        let mut parts = text.splitn(2, ' ');
        match parts.next().unwrap_or("") {
            "GET" => {
                let key = parts.next().unwrap_or("");
                self.map.get(key).cloned().unwrap_or_default().into_bytes()
            }
            _ => Vec::new(),
        }
    }

    /// Snapshot = the whole map as JSON.
    fn snapshot(&self) -> Vec<u8> {
        serde_json::to_vec(&self.map).unwrap_or_default()
    }

    /// Restore = replace the map with the snapshot's contents.
    fn restore(&mut self, snapshot: &[u8]) {
        self.map = serde_json::from_slice(snapshot).unwrap_or_default();
    }
}
