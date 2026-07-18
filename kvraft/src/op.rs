//! The command a client sends, which rides the Raft log as opaque bytes.
//!
//! The key fields for correctness are `client_id` and `seq`: together they let
//! the state machine recognize a *retried* request and avoid applying it twice
//! (at-most-once semantics). Without them, a client that retries after a
//! timeout — even though its original request actually committed — would apply
//! e.g. an `Append` a second time.

use serde::{Deserialize, Serialize};

/// Uniquely identifies a client across the cluster's lifetime.
pub type ClientId = u64;

/// A per-client monotonically increasing request number. The state machine
/// tracks the highest `seq` it has applied per client.
pub type Seq = u64;

/// Which operation to perform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpKind {
    /// Read the value at `key` (routed through the log so the read is
    /// linearizable). `value` is unused.
    Get,
    /// Overwrite `key` with `value`.
    Put,
    /// Append `value` to the existing string at `key` (creating it if absent).
    Append,
}

/// A client command. Serialized to bytes and stored as a Raft log entry; every
/// replica decodes and applies it identically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Op {
    pub client_id: ClientId,
    pub seq: Seq,
    pub kind: OpKind,
    pub key: String,
    /// The value for Put/Append; ignored for Get.
    pub value: String,
}

impl Op {
    /// Serialize to the bytes that become the Raft command payload.
    pub fn encode(&self) -> Vec<u8> {
        // serde_json can't fail for these plain types; default to empty on the
        // impossible error rather than panicking.
        serde_json::to_vec(self).unwrap_or_default()
    }

    /// Decode from a Raft command payload. Returns `None` on malformed bytes
    /// (which a correct cluster never produces, but we stay defensive).
    pub fn decode(bytes: &[u8]) -> Option<Op> {
        serde_json::from_slice(bytes).ok()
    }
}
