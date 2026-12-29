//! Hybrid RAM (L1) + NVMe SSD (L2) chunk cache and small-file writeback staging.
//!
//! Plugs into `SlabStore::with_cache` via `SyncChunkCache`. On L1 eviction,
//! chunks remain resident in the L2 NVMe directory (atomic write-once files
//! keyed by BLAKE3 hex) and promote back to L1 on hit.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::slab::{ChunkHash, SyncChunkCache};

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct CacheStatsSnapshot {
    pub ram_hits: u64,
    pub nvme_hits: u64,
    pub misses: u64,
    pub ram_evictions: u64,
    pub ram_bytes: u64,
    pub nvme_writes: u64,
}

struct L1Inner {
    entries: HashMap<ChunkHash, Bytes>,
    order: VecDeque<ChunkHash>,
    bytes: usize,
    max_bytes: usize,
}

impl L1Inner {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            max_bytes,
        }
    }

    fn get(&mut self, key: &ChunkHash) -> Option<Bytes> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: ChunkHash, val: Bytes) -> u64 {
        if self.entries.contains_key(&key) {
            return 0;
        }
        let sz = val.len();
        let mut evicted = 0u64;
        while self.bytes + sz > self.max_bytes && !self.order.is_empty() {
            if let Some(old_k) = self.order.pop_front()
                && let Some(old_v) = self.entries.remove(&old_k)
            {
                self.bytes = self.bytes.saturating_sub(old_v.len());
                evicted += 1;
            }
        }
        if sz <= self.max_bytes {
            self.bytes += sz;
            self.entries.insert(key, val);
            self.order.push_back(key);
        }
        evicted
    }
}

pub struct HybridChunkCache {
    l1: Mutex<L1Inner>,
    nvme_dir: Option<PathBuf>,
    ram_hits: AtomicU64,
    nvme_hits: AtomicU64,
    misses: AtomicU64,
    ram_evictions: AtomicU64,
    nvme_writes: AtomicU64,
}

impl HybridChunkCache {
    pub fn new(max_ram_bytes: usize, nvme_dir: Option<PathBuf>) -> std::io::Result<Self> {
        if let Some(ref dir) = nvme_dir {
            fs::create_dir_all(dir)?;
        }
        Ok(Self {
            l1: Mutex::new(L1Inner::new(max_ram_bytes)),
            nvme_dir,
            ram_hits: AtomicU64::new(0),
            nvme_hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            ram_evictions: AtomicU64::new(0),
            nvme_writes: AtomicU64::new(0),
        })
    }

    pub fn stats(&self) -> CacheStatsSnapshot {
        let ram_bytes = self.l1.lock().unwrap().bytes as u64;
        CacheStatsSnapshot {
            ram_hits: self.ram_hits.load(Ordering::Relaxed),
            nvme_hits: self.nvme_hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            ram_evictions: self.ram_evictions.load(Ordering::Relaxed),
            ram_bytes,
            nvme_writes: self.nvme_writes.load(Ordering::Relaxed),
        }
    }

    fn nvme_path(&self, hash: &ChunkHash) -> Option<PathBuf> {
        let dir = self.nvme_dir.as_ref()?;
        let hex = blake3::Hash::from_bytes(*hash).to_hex();
        Some(dir.join(&hex[..2]).join(format!("{hex}.chk")))
    }

    fn write_nvme(&self, hash: &ChunkHash, data: &[u8]) {
        let Some(path) = self.nvme_path(hash) else {
            return;
        };
        if path.exists() {
            return;
        }
        if let Some(parent) = path.parent()
            && let Err(e) = fs::create_dir_all(parent)
        {
            warn!(error = %e, path = %parent.display(), "failed to create NVMe cache dir");
            return;
        }
        let tmp = path.with_extension("tmp");
        if let Err(e) = fs::write(&tmp, data) {
            warn!(error = %e, path = %tmp.display(), "failed to write NVMe cache temp file");
            return;
        }
        match fs::rename(&tmp, &path) {
            Ok(()) => {
                self.nvme_writes.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                warn!(error = %e, path = %path.display(), "failed to commit NVMe cache file");
            }
        }
    }

    fn read_nvme(&self, hash: &ChunkHash) -> Option<Bytes> {
        let path = self.nvme_path(hash)?;
        let raw = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound => return None,
            Err(e) => {
                warn!(error = %e, path = %path.display(), "NVMe cache read failed");
                return None;
            }
        };
        if blake3::hash(&raw).as_bytes() != hash {
            if let Err(e) = fs::remove_file(&path) {
                warn!(error = %e, path = %path.display(), "failed to remove corrupt NVMe cache entry");
            }
            return None;
        }
        Some(Bytes::from(raw))
    }
}

impl SyncChunkCache for HybridChunkCache {
    fn get(&self, hash: &ChunkHash) -> Option<Bytes> {
        if let Some(hit) = self.l1.lock().unwrap().get(hash) {
            self.ram_hits.fetch_add(1, Ordering::Relaxed);
            return Some(hit);
        }
        if let Some(nvme_hit) = self.read_nvme(hash) {
            self.nvme_hits.fetch_add(1, Ordering::Relaxed);
            let ev = self.l1.lock().unwrap().insert(*hash, nvme_hit.clone());
            if ev > 0 {
                self.ram_evictions.fetch_add(ev, Ordering::Relaxed);
            }
            return Some(nvme_hit);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn insert(&self, hash: ChunkHash, raw: Bytes) {
        self.write_nvme(&hash, &raw);
        let ev = self.l1.lock().unwrap().insert(hash, raw);
        if ev > 0 {
            self.ram_evictions.fetch_add(ev, Ordering::Relaxed);
        }
    }
}

/// Coalesces rapid small writes to open files in memory before committing
/// a single FastCDC + SlateDB write on flush/close (critical for `npm install`
/// and compiler temp-file storms).
#[derive(Default)]
pub struct WritebackStage {
    dirty: Mutex<HashMap<u64, DirtyFile>>,
}

struct DirtyFile {
    path_hint: String,
    buf: Vec<u8>,
}

impl WritebackStage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stage_write(&self, ino: u64, offset: u64, data: &[u8], path_hint: &str) {
        let mut map = self.dirty.lock().unwrap();
        let entry = map.entry(ino).or_insert_with(|| DirtyFile {
            path_hint: path_hint.to_string(),
            buf: Vec::new(),
        });
        let end = offset as usize + data.len();
        if end > entry.buf.len() {
            entry.buf.resize(end, 0);
        }
        entry.buf[offset as usize..end].copy_from_slice(data);
    }

    pub fn take_dirty(&self, ino: u64) -> Option<(String, Vec<u8>)> {
        self.dirty
            .lock()
            .unwrap()
            .remove(&ino)
            .map(|d| (d.path_hint, d.buf))
    }

    pub fn take_all_dirty(&self) -> Vec<(u64, String, Vec<u8>)> {
        let mut map = self.dirty.lock().unwrap();
        map.drain()
            .map(|(ino, d)| (ino, d.path_hint, d.buf))
            .collect()
    }

    pub fn dirty_count(&self) -> usize {
        self.dirty.lock().unwrap().len()
    }
}
