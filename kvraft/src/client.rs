//! `Clerk`: the client. It hides leader discovery and retries behind simple
//! `get` / `put` / `append` calls.
//!
//! Each Clerk has a unique `client_id` and a monotonic `seq`. Every logical
//! operation gets ONE seq, reused across retries — so if a request commits but
//! the response is lost and the Clerk retries, the state machine recognizes the
//! duplicate and doesn't apply it twice. This is the client half of
//! at-most-once semantics.

use std::sync::Arc;

use crate::op::{ClientId, Op, OpKind, Seq};
use crate::server::{KvError, KvServer};

/// A client handle over a set of KV replicas.
pub struct Clerk {
    /// All replicas we can talk to. The Clerk doesn't know which is leader; it
    /// discovers that by trying.
    servers: Vec<Arc<KvServer>>,
    client_id: ClientId,
    /// Next sequence number to assign.
    next_seq: Seq,
    /// Index into `servers` we believe is the leader; a cache/hint.
    leader_hint: usize,
}

impl Clerk {
    /// Create a Clerk with a caller-chosen unique id. (A real system assigns
    /// ids via the cluster; a unique u64 is fine for our purposes.)
    pub fn new(client_id: ClientId, servers: Vec<Arc<KvServer>>) -> Self {
        Clerk {
            servers,
            client_id,
            next_seq: 1,
            leader_hint: 0,
        }
    }

    fn next_seq(&mut self) -> Seq {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    /// Run one op to completion: try the leader hint, then round-robin on
    /// `NotLeader`, reusing the SAME seq across all attempts. Loops until some
    /// replica applies it (our in-process cluster always eventually has a
    /// leader). Returns the result string.
    fn run(&mut self, kind: OpKind, key: String, value: String) -> String {
        let op = Op {
            client_id: self.client_id,
            seq: self.next_seq(),
            kind,
            key,
            value,
        };

        let n = self.servers.len();
        let mut attempt = self.leader_hint;
        loop {
            match self.servers[attempt % n].submit(&op) {
                Ok(result) => {
                    self.leader_hint = attempt % n; // remember who served us
                    return result;
                }
                Err(KvError::NotLeader) => {
                    // Try the next server. The `op` (and its seq) is unchanged,
                    // so any accidental double-submit is caught by dedup.
                    attempt += 1;
                    // Brief backoff so a mid-election cluster can settle rather
                    // than spinning the CPU.
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }

    /// Read the value at `key` (linearizable — goes through the log).
    pub fn get(&mut self, key: &str) -> String {
        self.run(OpKind::Get, key.to_string(), String::new())
    }

    /// Set `key` to `value`.
    pub fn put(&mut self, key: &str, value: &str) {
        self.run(OpKind::Put, key.to_string(), value.to_string());
    }

    /// Append `value` to `key`, returning the resulting full value.
    pub fn append(&mut self, key: &str, value: &str) -> String {
        self.run(OpKind::Append, key.to_string(), value.to_string())
    }
}
