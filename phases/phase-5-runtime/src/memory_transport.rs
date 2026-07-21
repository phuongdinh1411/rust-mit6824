//! An in-memory transport for testing (Phase 5 — unchanged from Phase 2).

use std::sync::Mutex;

use crate::transport::{Message, Transport};
use crate::types::NodeId;

/// Records outbound messages. `Mutex` gives interior mutability behind the
/// `&self` of `Transport::send`.
#[derive(Default)]
pub struct MemoryTransport {
    outbox: Mutex<Vec<(NodeId, Message)>>,
}

impl MemoryTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take everything sent so far, clearing the buffer.
    pub fn drain(&self) -> Vec<(NodeId, Message)> {
        let mut guard = self.outbox.lock().unwrap();
        std::mem::take(&mut *guard)
    }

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
