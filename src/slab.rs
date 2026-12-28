//! Content-addressed FastCDC + BLAKE3 slab store backed by `object_store`.
//!
//! Small files and modified byte ranges are split with FastCDC (v2020 Gearhash),
//! hashed with BLAKE3, zstd-compressed, and packed into immutable multi-MB slabs.
//! Reads reconstruct exact byte ranges via `ObjectStore::get_range` without
//! downloading entire slabs.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use fastcdc::v2020::FastCDC;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjPath;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

pub type ChunkHash = [u8; 32];

/// Physical location of a compressed chunk inside an immutable slab object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkLocation {
    pub slab_id: String,
    pub offset: u64,
    pub compressed_len: u32,
    pub raw_len: u32,
}

/// Logical byte extent of a file pointing into a content-addressed chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileExtent {
    /// Start offset in the logical file.
    pub file_offset: u64,
    /// Offset inside the decompressed chunk where this extent starts.
    pub chunk_offset: u32,
    /// Number of bytes contributed by this extent.
    pub len: u32,
    /// BLAKE3 hash of the underlying chunk.
    pub chunk_hash: ChunkHash,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlabConfig {
    pub min_chunk: u32,
    pub avg_chunk: u32,
    pub max_chunk: u32,
    pub target_slab_bytes: usize,
    pub zstd_level: i32,
    pub prefix: String,
}

impl Default for SlabConfig {
    fn default() -> Self {
        Self {
            min_chunk: 4 * 1024,
            avg_chunk: 16 * 1024,
            max_chunk: 64 * 1024,
            target_slab_bytes: 4 * 1024 * 1024,
            zstd_level: 1,
            prefix: "slabs".to_string(),
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct SlabStatsSnapshot {
    pub raw_bytes_ingested: u64,
    pub unique_raw_bytes: u64,
    pub compressed_bytes_written: u64,
    pub slabs_flushed: u64,
    pub range_reads: u64,
    pub dedup_hits: u64,
}

struct ActiveSlab {
    slab_id: String,
    buf: Vec<u8>,
    pending_chunks: Vec<(ChunkHash, ChunkLocation)>,
}

impl ActiveSlab {
    fn new(seq: u64) -> Self {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        Self {
            slab_id: format!("slab-{now_ns:032x}-{seq:08x}.slab"),
            buf: Vec::with_capacity(256 * 1024),
            pending_chunks: Vec::new(),
        }
    }
}

/// Synchronous in-process cache hook trait (keeps Batch A dependency-light;
/// Batch B plugs `foyer` hybrid RAM + NVMe cache directly into this hook).
pub trait SyncChunkCache: Send + Sync {
    fn get(&self, hash: &ChunkHash) -> Option<Bytes>;
    fn insert(&self, hash: ChunkHash, raw: Bytes);
}

pub struct SlabStore {
    store: Arc<dyn ObjectStore>,
    cfg: SlabConfig,
    active: Mutex<ActiveSlab>,
    slab_seq: AtomicU64,
    /// In-memory mirror of uncommitted chunks in the active slab so reads
    /// immediately see recently written chunks even before slab flush.
    unflushed_raw: Mutex<HashMap<ChunkHash, Bytes>>,
    cache: Option<Arc<dyn SyncChunkCache>>,
    raw_bytes_ingested: AtomicU64,
    unique_raw_bytes: AtomicU64,
    compressed_bytes_written: AtomicU64,
    slabs_flushed: AtomicU64,
    range_reads: AtomicU64,
    dedup_hits: AtomicU64,
}

impl SlabStore {
    pub fn new(store: Arc<dyn ObjectStore>, cfg: SlabConfig) -> Self {
        Self {
            store,
            cfg,
            active: Mutex::new(ActiveSlab::new(0)),
            slab_seq: AtomicU64::new(1),
            unflushed_raw: Mutex::new(HashMap::new()),
            cache: None,
            raw_bytes_ingested: AtomicU64::new(0),
            unique_raw_bytes: AtomicU64::new(0),
            compressed_bytes_written: AtomicU64::new(0),
            slabs_flushed: AtomicU64::new(0),
            range_reads: AtomicU64::new(0),
            dedup_hits: AtomicU64::new(0),
        }
    }

    pub fn with_cache(mut self, cache: Arc<dyn SyncChunkCache>) -> Self {
        self.cache = Some(cache);
        self
    }

    pub fn stats(&self) -> SlabStatsSnapshot {
        SlabStatsSnapshot {
            raw_bytes_ingested: self.raw_bytes_ingested.load(Ordering::Relaxed),
            unique_raw_bytes: self.unique_raw_bytes.load(Ordering::Relaxed),
            compressed_bytes_written: self.compressed_bytes_written.load(Ordering::Relaxed),
            slabs_flushed: self.slabs_flushed.load(Ordering::Relaxed),
            range_reads: self.range_reads.load(Ordering::Relaxed),
            dedup_hits: self.dedup_hits.load(Ordering::Relaxed),
        }
    }

    /// Split `data` into content-defined chunks using FastCDC (v2020 Gearhash).
    /// Returns `(extents, newly_packed_chunk_locations, full_file_blake3)`.
    /// `known_chunks` is consulted to deduplicate chunks already stored in `MetaStore`.
    pub async fn ingest_bytes<F>(
        &self,
        data: &[u8],
        base_file_offset: u64,
        mut is_known: F,
    ) -> Result<(Vec<FileExtent>, Vec<(ChunkHash, ChunkLocation)>, ChunkHash)>
    where
        F: FnMut(&ChunkHash) -> bool,
    {
        let file_hash = *blake3::hash(data).as_bytes();
        self.raw_bytes_ingested
            .fetch_add(data.len() as u64, Ordering::Relaxed);

        if data.is_empty() {
            return Ok((Vec::new(), Vec::new(), file_hash));
        }

        let mut extents = Vec::new();
        let mut newly_added: Vec<(ChunkHash, ChunkLocation)> = Vec::new();
        let mut seen_in_call: HashMap<ChunkHash, ()> = HashMap::new();

        // FastCDC handles buffers smaller than min_chunk by emitting a single chunk.
        let chunk_slices: Vec<(usize, usize)> = if data.len() <= self.cfg.min_chunk as usize {
            vec![(0, data.len())]
        } else {
            let chunker = FastCDC::new(
                data,
                self.cfg.min_chunk as usize,
                self.cfg.avg_chunk as usize,
                self.cfg.max_chunk as usize,
            );
            chunker.map(|c| (c.offset, c.length)).collect()
        };

        let mut need_flush = false;
        {
            let mut active = self.active.lock().await;
            let mut unflushed = self.unflushed_raw.lock().await;

            for (off, len) in chunk_slices {
                let slice = &data[off..off + len];
                let hash = *blake3::hash(slice).as_bytes();

                extents.push(FileExtent {
                    file_offset: base_file_offset + off as u64,
                    chunk_offset: 0,
                    len: len as u32,
                    chunk_hash: hash,
                });

                if seen_in_call.contains_key(&hash)
                    || unflushed.contains_key(&hash)
                    || is_known(&hash)
                {
                    self.dedup_hits.fetch_add(1, Ordering::Relaxed);
                    continue;
                }

                seen_in_call.insert(hash, ());
                let compressed = zstd::bulk::compress(slice, self.cfg.zstd_level)
                    .context("zstd compress chunk")?;
                let offset = active.buf.len() as u64;
                let compressed_len = compressed.len() as u32;
                active.buf.extend_from_slice(&compressed);

                let loc = ChunkLocation {
                    slab_id: active.slab_id.clone(),
                    offset,
                    compressed_len,
                    raw_len: len as u32,
                };
                active.pending_chunks.push((hash, loc.clone()));
                unflushed.insert(hash, Bytes::copy_from_slice(slice));
                newly_added.push((hash, loc));
                self.unique_raw_bytes
                    .fetch_add(len as u64, Ordering::Relaxed);

                if active.buf.len() >= self.cfg.target_slab_bytes {
                    need_flush = true;
                }
            }
        }

        if need_flush {
            self.flush().await?;
        }

        Ok((extents, newly_added, file_hash))
    }

    /// Flush the active slab buffer to immutable object storage.
    pub async fn flush(&self) -> Result<Option<String>> {
        let (slab_id, payload, flushed_hashes) = {
            let mut active = self.active.lock().await;
            if active.buf.is_empty() {
                return Ok(None);
            }
            let seq = self.slab_seq.fetch_add(1, Ordering::Relaxed);
            let old = std::mem::replace(&mut *active, ActiveSlab::new(seq));
            let hashes: Vec<ChunkHash> = old.pending_chunks.into_iter().map(|(h, _)| h).collect();
            (old.slab_id, Bytes::from(old.buf), hashes)
        };

        let obj_path = ObjPath::from(format!("{}/{}", self.cfg.prefix, slab_id));
        let payload_len = payload.len() as u64;
        self.store
            .put(&obj_path, payload.into())
            .await
            .with_context(|| format!("put slab {obj_path}"))?;

        self.compressed_bytes_written
            .fetch_add(payload_len, Ordering::Relaxed);
        self.slabs_flushed.fetch_add(1, Ordering::Relaxed);

        // Move flushed chunks into cache (if configured) and drop from unflushed_raw.
        let mut unflushed = self.unflushed_raw.lock().await;
        for h in flushed_hashes {
            if let Some(raw) = unflushed.remove(&h) {
                if let Some(ref c) = self.cache {
                    c.insert(h, raw);
                }
            }
        }

        Ok(Some(slab_id))
    }

    /// Read a single chunk by hash & physical location using an exact byte-range GET.
    pub async fn read_chunk(&self, hash: &ChunkHash, loc: &ChunkLocation) -> Result<Bytes> {
        if let Some(raw) = self.unflushed_raw.lock().await.get(hash).cloned() {
            return Ok(raw);
        }
        if let Some(ref c) = self.cache {
            if let Some(raw) = c.get(hash) {
                return Ok(raw);
            }
        }

        let obj_path = ObjPath::from(format!("{}/{}", self.cfg.prefix, loc.slab_id));
        let range: Range<u64> = loc.offset..(loc.offset + loc.compressed_len as u64);
        let compressed = self
            .store
            .get_range(&obj_path, range)
            .await
            .with_context(|| format!("get_range {obj_path} @ {}", loc.offset))?;
        self.range_reads.fetch_add(1, Ordering::Relaxed);

        let raw = zstd::bulk::decompress(&compressed, loc.raw_len as usize)
            .context("zstd decompress chunk")?;
        if raw.len() != loc.raw_len as usize {
            bail!(
                "decompressed chunk len mismatch: expected {}, got {}",
                loc.raw_len,
                raw.len()
            );
        }
        let actual_hash = *blake3::hash(&raw).as_bytes();
        if actual_hash != *hash {
            bail!("chunk integrity failure: BLAKE3 mismatch on {}", loc.slab_id);
        }

        let bytes = Bytes::from(raw);
        if let Some(ref c) = self.cache {
            c.insert(*hash, bytes.clone());
        }
        Ok(bytes)
    }

    /// Reconstruct an arbitrary `[offset, offset + len)` byte slice across extents.
    pub async fn read_extents<F>(
        &self,
        extents: &[FileExtent],
        file_size: u64,
        offset: u64,
        len: usize,
        mut resolve_loc: F,
    ) -> Result<Vec<u8>>
    where
        F: FnMut(&ChunkHash) -> Result<ChunkLocation>,
    {
        if offset >= file_size || len == 0 {
            return Ok(Vec::new());
        }
        let read_end = (offset + len as u64).min(file_size);
        let out_len = (read_end - offset) as usize;
        // Zero-filled by default so sparse holes (from truncate extend) return zeroes.
        let mut out = vec![0u8; out_len];

        for ext in extents {
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset + ext.len as u64;
            if ext_end <= offset || ext_start >= read_end {
                continue;
            }
            let overlap_start = ext_start.max(offset);
            let overlap_end = ext_end.min(read_end);
            let copy_len = (overlap_end - overlap_start) as usize;

            let loc = resolve_loc(&ext.chunk_hash)?;
            let chunk_raw = self.read_chunk(&ext.chunk_hash, &loc).await?;

            let in_chunk_start = ext.chunk_offset as usize + (overlap_start - ext_start) as usize;
            let in_out_start = (overlap_start - offset) as usize;
            out[in_out_start..in_out_start + copy_len]
                .copy_from_slice(&chunk_raw[in_chunk_start..in_chunk_start + copy_len]);
        }

        Ok(out)
    }
}
