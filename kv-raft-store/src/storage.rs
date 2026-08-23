//! Storage engine.
//!
//! Layout on disk (per node data directory):
//!   `wal.log`      — append-only write-ahead log, one JSON line per committed
//!                    `LogEntry` (newline-delimited for crash-safe recovery).
//!   `snapshot.json`— periodic full MemTable snapshot (compaction target).
//!
//! The in-memory `MemTable` is a `BTreeMap<String, String>` guarded by an
//! `RwLock`, giving O(log N) point lookups and ordered iteration for range
//! scans / snapshot dumps.
//!
//! `RawWalBuffer` demonstrates the required `unsafe`-isolated, page-aligned
//! staging buffer used to batch WAL writes before they're flushed to the
//! underlying file — the shape you'd swap for real `O_DIRECT` / `memmap2`
//! I/O in a production build without touching any other module.

use std::alloc::{alloc, dealloc, Layout};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

pub const WAL_ALIGNMENT: usize = 4096; // typical page / direct-IO sector alignment

/// Page-aligned staging buffer for batched WAL writes.
///
/// All `unsafe` in this crate's storage layer is confined to this struct:
/// raw allocation, raw pointer writes bounded by `len`, and raw deallocation
/// in `Drop`. Every public method enforces the invariants the `unsafe` blocks
/// rely on (bounds checks before any pointer arithmetic).
pub struct RawWalBuffer {
    ptr: *mut u8,
    capacity: usize,
    len: usize,
    alignment: usize,
}

// SAFETY: `RawWalBuffer` owns its allocation exclusively and is only ever
// accessed through `&mut self` methods; no interior mutability/aliasing.
unsafe impl Send for RawWalBuffer {}

impl RawWalBuffer {
    pub fn allocate_aligned(alignment: usize, size: usize) -> Self {
        let layout = Layout::from_size_align(size, alignment)
            .expect("invalid layout for aligned WAL buffer");
        // UNSAFE ISOLATION: explicitly aligned memory allocation, intended
        // for direct OS file I/O (O_DIRECT) or mmap-backed persistence.
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self {
            ptr,
            capacity: size,
            len: 0,
            alignment,
        }
    }

    /// Append `data` into the buffer, returning `false` if it doesn't fit
    /// (caller should flush and retry).
    pub fn push(&mut self, data: &[u8]) -> bool {
        if self.len + data.len() > self.capacity {
            return false;
        }
        // SAFETY: bounds-checked above; `ptr` is valid for `capacity` bytes
        // and `[len, len+data.len())` is within that range and not aliased.
        unsafe {
            let dst = self.ptr.add(self.len);
            std::ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len());
        }
        self.len += data.len();
        true
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: `[0, len)` was fully initialized by `push`.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for RawWalBuffer {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.capacity, self.alignment)
            .expect("invalid layout on drop");
        // SAFETY: `ptr`/`capacity`/`alignment` are exactly what was passed
        // to the matching `alloc` call in `allocate_aligned`.
        unsafe { dealloc(self.ptr, layout) };
    }
}

/// A single durable log entry as replicated by Raft and applied to the
/// MemTable once committed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Set { key: String, val: String },
    Del { key: String },
    NoOp, // committed on leader election to establish commit index
}

pub struct Wal {
    file: std::fs::File,
    stage: RawWalBuffer,
    path: PathBuf,
}

impl Wal {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("wal.log");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        Ok(Self {
            file,
            stage: RawWalBuffer::allocate_aligned(WAL_ALIGNMENT, WAL_ALIGNMENT * 4),
            path,
        })
    }

    /// Append one entry, staging it in the aligned buffer and flushing
    /// through to disk with an `fsync` before returning — Raft may only
    /// acknowledge a write after it is durable.
    pub fn append(&mut self, entry: &LogEntry) -> io::Result<()> {
        let mut line = serde_json::to_vec(entry).expect("serialize LogEntry");
        line.push(b'\n');

        if !self.stage.push(&line) {
            self.flush_stage()?;
            // entry itself may exceed the stage capacity for pathological
            // key/value sizes — fall back to a direct write in that case.
            if !self.stage.push(&line) {
                self.file.write_all(&line)?;
                self.file.sync_data()?;
                return Ok(());
            }
        }
        self.flush_stage()
    }

    fn flush_stage(&mut self) -> io::Result<()> {
        if self.stage.is_empty() {
            return Ok(());
        }
        self.file.write_all(self.stage.as_slice())?;
        self.file.sync_data()?;
        self.stage.clear();
        Ok(())
    }

    pub fn replay(dir: &Path) -> io::Result<Vec<LogEntry>> {
        let path = dir.join("wal.log");
        if !path.exists() {
            return Ok(Vec::new());
        }
        let file = std::fs::File::open(&path)?;
        let reader = io::BufReader::new(file);
        let mut entries = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(entry) = serde_json::from_str::<LogEntry>(&line) {
                entries.push(entry);
            }
        }
        Ok(entries)
    }
}

/// In-memory ordered key-value table, backed by the WAL for durability.
pub struct MemTable {
    map: RwLock<BTreeMap<String, String>>,
    pub key_count: AtomicUsize,
}

impl MemTable {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            map: RwLock::new(BTreeMap::new()),
            key_count: AtomicUsize::new(0),
        })
    }

    pub async fn apply(&self, command: &Command) {
        let mut map = self.map.write().await;
        match command {
            Command::Set { key, val } => {
                if map.insert(key.clone(), val.clone()).is_none() {
                    self.key_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            Command::Del { key } => {
                if map.remove(key).is_some() {
                    self.key_count.fetch_sub(1, Ordering::Relaxed);
                }
            }
            Command::NoOp => {}
        }
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        self.map.read().await.get(key).cloned()
    }

    pub async fn snapshot(&self) -> BTreeMap<String, String> {
        self.map.read().await.clone()
    }

    pub async fn load_snapshot(&self, snap: BTreeMap<String, String>) {
        let mut map = self.map.write().await;
        self.key_count.store(snap.len(), Ordering::Relaxed);
        *map = snap;
    }
}

/// Ties the WAL and MemTable together and handles startup recovery.
pub struct Storage {
    pub wal: std::sync::Mutex<Wal>,
    pub table: Arc<MemTable>,
    pub data_dir: PathBuf,
}

impl Storage {
    pub async fn open(data_dir: &Path) -> io::Result<Self> {
        let wal = Wal::open(data_dir)?;
        let table = MemTable::new();

        // Recovery: replay committed entries from the WAL into the MemTable.
        let entries = Wal::replay(data_dir)?;
        for entry in &entries {
            table.apply(&entry.command).await;
        }

        Ok(Self {
            wal: std::sync::Mutex::new(wal),
            table,
            data_dir: data_dir.to_path_buf(),
        })
    }

    pub fn persist(&self, entry: &LogEntry) -> io::Result<()> {
        self.wal.lock().unwrap().append(entry)
    }
}
