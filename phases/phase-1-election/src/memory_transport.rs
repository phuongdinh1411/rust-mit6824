//! An in-memory transport for testing (Phase 1).
//!
//! Instead of a real network, this records every message that was sent, tagged
//! with its destination. Tests drive a node with `step(...)` then inspect
//! `drain()` to assert on what the node tried to send. No threads, no sockets.

use std::sync::Mutex;

use crate::transport::{Message, Transport};
use crate::types::NodeId;

/// Records outbound messages. `Mutex` because `Transport::send` takes `&self`
/// (shared) yet we need to mutate the buffer; the mutex gives interior
/// mutability. In tests there's no real contention.
#[derive(Default)]
pub struct MemoryTransport {
    outbox: Mutex<Vec<(NodeId, Message)>>,
}

impl MemoryTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take everything sent so far, clearing the buffer. Returns (dest, msg)
    /// pairs in send order.
    pub fn drain(&self) -> Vec<(NodeId, Message)> {
        let mut guard = self.outbox.lock().unwrap();
        std::mem::take(&mut *guard)
    }

    /// Peek without clearing — count of pending messages.
    pub fn len(&self) -> usize {
        self.outbox.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Transport for MemoryTransport {
    fn send(&self, to: NodeId, msg: Message) {
        self.outbox.lock().unwrap().push((to, msg));
    }
}
