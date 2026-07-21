//! Persistence: the Raft state that must survive a crash+restart (Phase 6).
//!
//! Raft (Figure 2) mandates three persistent fields, written to stable storage
//! *before* responding to any RPC that changed them:
//!   - current_term
//!   - voted_for
//!   - log
//!
//! Losing any of these can violate safety. For example, forgetting `voted_for`
//! could let a node vote twice in one term and elect two leaders; forgetting
//! the log could lose a committed entry.
//!
//! Phase 6 adds the snapshot metadata (`last_included_index`,
//! `last_included_term`, `snapshot`) so a compacted log can be recovered.
//!
//! We express storage as a trait so tests can use an in-memory implementation
//! and deployments can use a file. The `PersistentState` struct is the payload.

use crate::types::{LogEntry, NodeId, Term};

/// The exact bytes-worth of state Raft must not forget. Serializable so a file
/// backend can round-trip it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
    /// Snapshot metadata (Phase 6). `last_included_index == 0` means no
    /// snapshot yet. The log's first entry then has index
    /// `last_included_index + 1`.
    #[serde(default)]
    pub last_included_index: crate::types::LogIndex,
    #[serde(default)]
    pub last_included_term: Term,
    /// The serialized state-machine snapshot, if any.
    #[serde(default)]
    pub snapshot: Option<Vec<u8>>,
}

/// A place to save and load `PersistentState`. Implementors must make `save`
/// durable (survive a crash) before it returns — for the file backend that
/// means fsync.
///
/// `Send + Sync` so the node (which owns a boxed `Storage`) can live on its own
/// thread.
pub trait Storage: Send + Sync {
    /// Persist the state durably. Returns an error if the write failed; the
    /// node treats a persistence failure as fatal (it cannot safely proceed).
    fn save(&self, state: &PersistentState) -> std::io::Result<()>;

    /// Load previously-saved state, or `None` if this is a fresh node (nothing
    /// saved yet).
    fn load(&self) -> std::io::Result<Option<PersistentState>>;
}

/// In-memory storage for tests. "Persists" to a mutex-guarded field — it does
/// NOT survive process restart, but it lets tests simulate restart by cloning
/// the handle and constructing a new node from the same store.
#[derive(Default)]
pub struct MemoryStorage {
    state: std::sync::Mutex<Option<PersistentState>>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Storage for MemoryStorage {
    fn save(&self, state: &PersistentState) -> std::io::Result<()> {
        *self.state.lock().unwrap() = Some(state.clone());
        Ok(())
    }
    fn load(&self) -> std::io::Result<Option<PersistentState>> {
        Ok(self.state.lock().unwrap().clone())
    }
}

/// File-backed storage: writes JSON to a path. For durability it writes to a
/// temp file then atomically renames over the target, so a crash mid-write
/// can't corrupt the existing file (you either see the old complete file or the
/// new complete file, never a half-written one).
pub struct FileStorage {
    path: std::path::PathBuf,
}

impl FileStorage {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        FileStorage { path: path.into() }
    }
}

impl Storage for FileStorage {
    fn save(&self, state: &PersistentState) -> std::io::Result<()> {
        use std::io::Write;

        let json = serde_json::to_vec_pretty(state)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        // Write to a sibling temp file first.
        let tmp = self.path.with_extension("tmp");
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            // fsync the file contents to disk before the rename.
            f.sync_all()?;
        }
        // Atomic replace. On POSIX, rename is atomic within a filesystem.
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    fn load(&self) -> std::io::Result<Option<PersistentState>> {
        match std::fs::read(&self.path) {
            Ok(bytes) => {
                let state = serde_json::from_slice(&bytes)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                Ok(Some(state))
            }
            // No file yet: a fresh node.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}
