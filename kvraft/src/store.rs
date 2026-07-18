//! `KvRaftStore`: the replicated state machine for the KV service.
//!
//! Beyond the key/value map, it keeps a per-client **session table** recording
//! the highest sequence number applied for each client and the result that
//! produced. This is what gives the service *at-most-once* (linearizable)
//! semantics: if a client retries a request that already committed, `apply`
//! recognizes the duplicate `(client_id, seq)` and returns the cached result
//! WITHOUT mutating state again.
//!
//! Why here and not in the server? Because `apply` runs identically on every
//! replica, in the same order. Putting dedup in `apply` means every node makes
//! the same decision — the map and the session table stay identical clusterwide.
//! Dedup in the (leader-only) server would not replicate, and a new leader would
//! double-apply.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use raft::StateMachine;

use crate::op::{ClientId, Op, OpKind, Seq};

/// What we remember about the last request we applied for a client.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Session {
    last_seq: Seq,
    last_result: String,
}

/// The KV state machine with built-in request de-duplication.
#[derive(Default, Serialize, Deserialize)]
pub struct KvRaftStore {
    map: HashMap<String, String>,
    /// Per-client session state for at-most-once semantics.
    sessions: HashMap<ClientId, Session>,
}

impl KvRaftStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inspect a value directly (tests only; does not go through the log).
    pub fn peek(&self, key: &str) -> Option<&String> {
        self.map.get(key)
    }

    /// Apply a decoded op to the map, returning the result string. Assumes the
    /// caller already handled dedup.
    fn apply_op(&mut self, op: &Op) -> String {
        match op.kind {
            OpKind::Get => self.map.get(&op.key).cloned().unwrap_or_default(),
            OpKind::Put => {
                self.map.insert(op.key.clone(), op.value.clone());
                String::new()
            }
            OpKind::Append => {
                let entry = self.map.entry(op.key.clone()).or_default();
                entry.push_str(&op.value);
                // Return the new full value — handy for testing/observability.
                entry.clone()
            }
        }
    }
}

impl StateMachine for KvRaftStore {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        let op = match Op::decode(command) {
            Some(op) => op,
            None => return Vec::new(), // malformed — ignore
        };

        // ---- Dedup (at-most-once) ----
        // If we've already applied this seq (or a newer one) for this client,
        // this is a retry: return the cached result and DO NOT mutate. Reads
        // (Get) are naturally idempotent, but we still cache/skip them so a
        // retried Get returns the value as of when it first committed.
        if let Some(session) = self.sessions.get(&op.client_id) {
            if op.seq <= session.last_seq {
                return session.last_result.clone().into_bytes();
            }
        }

        // ---- Fresh request: apply and record ----
        let result = self.apply_op(&op);
        self.sessions.insert(
            op.client_id,
            Session {
                last_seq: op.seq,
                last_result: result.clone(),
            },
        );
        result.into_bytes()
    }

    /// Local read (not linearizable) — used only for tests/inspection. The real
    /// client Get goes through the log via `apply`.
    fn query(&self, query: &[u8]) -> Vec<u8> {
        if let Some(op) = Op::decode(query) {
            if op.kind == OpKind::Get {
                return self.map.get(&op.key).cloned().unwrap_or_default().into_bytes();
            }
        }
        Vec::new()
    }

    /// Snapshot BOTH the map and the session table. The session table MUST be
    /// included: after a snapshot discards the log, a replayed/duplicate request
    /// could otherwise be re-applied because we'd have forgotten we already saw
    /// its seq.
    fn snapshot(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }

    fn restore(&mut self, snapshot: &[u8]) {
        if let Ok(restored) = serde_json::from_slice::<KvRaftStore>(snapshot) {
            *self = restored;
        }
    }
}
