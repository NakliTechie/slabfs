//! Core POSIX filesystem engine (`SlabFsCore`) composing `SlabStore` + `MetaStore`.
//!
//! Handles full-file writes, random-offset overwrites via extent splicing,
//! truncate (shrink & zero-extend), path traversal, and durability flushes.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::prefix::PrefixStore;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

/// Open an `ObjectStore` from a local path or cloud bucket URL.
///
/// Supported schemes:
/// - `s3://<bucket>[/<prefix>]` (AWS S3 / MinIO / S3-compatible; reads `AWS_*` env vars)
/// - `r2://<bucket>[/<prefix>]` (Cloudflare R2; reads `AWS_*` plus `R2_ENDPOINT` or `CLOUDFLARE_ACCOUNT_ID`)
/// - `gs://<bucket>[/<prefix>]` (Google Cloud Storage; reads `GOOGLE_*` env vars)
/// - `file://<path>` or any plain filesystem path (local directory)
pub fn open_object_store(
    spec: &str,
    endpoint: Option<&str>,
    allow_http: bool,
) -> Result<Arc<dyn ObjectStore>> {
    if let Some(rest) = spec.strip_prefix("s3://").or_else(|| spec.strip_prefix("r2://")) {
        let is_r2 = spec.starts_with("r2://");
        let (bucket, prefix) = split_bucket_prefix(rest)?;
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if allow_http {
            builder = builder.with_allow_http(true);
        }
        let resolved_endpoint = endpoint.map(str::to_string).or_else(|| {
            if is_r2 {
                std::env::var("R2_ENDPOINT").ok().or_else(|| {
                    std::env::var("CLOUDFLARE_ACCOUNT_ID")
                        .ok()
                        .map(|id| format!("https://{id}.r2.cloudflarestorage.com"))
                })
            } else {
                None
            }
        });
        if let Some(ep) = resolved_endpoint {
            builder = builder.with_endpoint(ep);
        }
        if is_r2 && std::env::var("AWS_REGION").is_err() && std::env::var("AWS_DEFAULT_REGION").is_err() {
            builder = builder.with_region("auto");
        }
        let store = builder
            .build()
            .with_context(|| format!("build S3/R2 object store for {spec}"))?;
        return Ok(wrap_prefix(store, prefix));
    }

    if let Some(rest) = spec.strip_prefix("gs://") {
        let (bucket, prefix) = split_bucket_prefix(rest)?;
        let store = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(bucket)
            .build()
            .with_context(|| format!("build GCS object store for {spec}"))?;
        return Ok(wrap_prefix(store, prefix));
    }

    let local_path = spec.strip_prefix("file://").unwrap_or(spec);
    if local_path.is_empty() {
        bail!("store path cannot be empty");
    }
    std::fs::create_dir_all(local_path)
        .with_context(|| format!("create local store directory {local_path}"))?;
    let store = LocalFileSystem::new_with_prefix(local_path)
        .with_context(|| format!("open local store at {local_path}"))?;
    Ok(Arc::new(store))
}

fn split_bucket_prefix(rest: &str) -> Result<(&str, Option<&str>)> {
    let trimmed = rest.trim_matches('/');
    if trimmed.is_empty() {
        bail!("bucket URL must include a bucket name");
    }
    match trimmed.split_once('/') {
        Some((bucket, prefix)) if !prefix.is_empty() => Ok((bucket, Some(prefix))),
        Some((bucket, _)) => Ok((bucket, None)),
        None => Ok((trimmed, None)),
    }
}

fn wrap_prefix<T: ObjectStore>(store: T, prefix: Option<&str>) -> Arc<dyn ObjectStore> {
    match prefix {
        Some(p) => Arc::new(PrefixStore::new(store, ObjPath::from(p))),
        None => Arc::new(store),
    }
}

use crate::meta::{
    InodeAttr, InodeKind, MetaError, MetaResult, MetaStore, MutationEvent, ROOT_INO,
};
use crate::slab::{
    ChunkHash, ChunkLocation, FileExtent, SlabConfig, SlabStatsSnapshot, SlabStore, SyncChunkCache,
};
use crate::wlog::{DirtyInodeBatch, LsvdWriteLog, WriteLogStatsSnapshot};

/// Tool manifest entry (Build Doctrine: "two doors, one core").
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandSpec {
    pub name: &'static str,
    pub summary: &'static str,
    pub person_only: bool,
}

pub fn cli_manifest() -> Vec<CommandSpec> {
    vec![
        CommandSpec {
            name: "info",
            summary: "Print slabfs version, capabilities, and storage/search architecture",
            person_only: false,
        },
        CommandSpec {
            name: "manifest",
            summary: "Emit the machine-readable JSON tool manifest",
            person_only: false,
        },
        CommandSpec {
            name: "mount",
            summary: "Serve a slabfs bucket over NFSv3 (macOS/Linux) or FUSE (Linux)",
            person_only: false,
        },
        CommandSpec {
            name: "search",
            summary: "Run hybrid BM25 (Tantivy) + AST vector (RRF) search over indexed workspace",
            person_only: false,
        },
        CommandSpec {
            name: "bench",
            summary: "Run reproducible small-file, build, and concurrent-search benchmarks",
            person_only: false,
        },
        CommandSpec {
            name: "purge-bucket",
            summary: "Destructively wipe all slabs and metadata from a remote bucket",
            person_only: true,
        },
    ]
}

pub struct SlabFsCore {
    pub slabs: SlabStore,
    pub meta: MetaStore,
    /// In-memory index of known chunk locations (populated lazily from SlateDB
    /// and eagerly on ingest) so reads and dedup checks stay O(1) without extra
    /// metadata lookups.
    chunk_index: RwLock<HashMap<ChunkHash, ChunkLocation>>,
    /// Optional LSVD local NVMe sequential write-back log + group-commit flusher.
    wlog: Option<Arc<LsvdWriteLog>>,
}

impl SlabFsCore {
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        db_path: &str,
        slab_cfg: SlabConfig,
        cache: Option<Arc<dyn SyncChunkCache>>,
    ) -> Result<Self> {
        let mut slabs = SlabStore::new(store.clone(), slab_cfg);
        if let Some(c) = cache {
            slabs = slabs.with_cache(c);
        }
        let meta = MetaStore::open(db_path, store).await?;
        Ok(Self {
            slabs,
            meta,
            chunk_index: RwLock::new(HashMap::new()),
            wlog: None,
        })
    }

    pub fn with_write_log(mut self, wlog: Arc<LsvdWriteLog>) -> Self {
        self.wlog = Some(wlog);
        self
    }

    pub fn has_write_log(&self) -> bool {
        self.wlog.is_some()
    }

    pub fn wlog_stats(&self) -> Option<WriteLogStatsSnapshot> {
        self.wlog.as_ref().map(|w| w.stats())
    }

    pub fn effective_size(&self, ino: u64, base_size: u64) -> u64 {
        match &self.wlog {
            Some(w) => w.overlay_size(ino, base_size),
            None => base_size,
        }
    }

    pub async fn flush(&self) -> Result<()> {
        self.slabs.flush().await?;
        self.meta.flush().await?;
        Ok(())
    }

    pub async fn close(self) -> Result<()> {
        if self.wlog.is_some() {
            self.sync_write_log(0).await?;
        }
        self.slabs.flush().await?;
        self.meta.close().await?;
        Ok(())
    }

    /// Append a write to the local LSVD NVMe write-back log (if configured),
    /// returning the assigned log sequence number for optional `sync_write_log`.
    /// Falls back to direct `write_inode` when no write log is attached.
    pub async fn write_inode_logged(
        &self,
        ino: u64,
        offset: u64,
        data: &[u8],
        replace_all: bool,
        path_hint: &str,
    ) -> MetaResult<u64> {
        if let Some(ref wlog) = self.wlog {
            let seq = wlog
                .append(ino, offset, data, replace_all, path_hint)
                .map_err(MetaError::Other)?;
            return Ok(seq);
        }
        self.write_inode(ino, offset, data, replace_all, path_hint)
            .await?;
        Ok(0)
    }

    /// Leader-elected group commit: flushes all uncommitted LSVD write-log
    /// batches up to at least `target_seq` (`0` = flush all currently dirty)
    /// into immutable object-store slabs + SlateDB, then checkpoints `wlog.bin`.
    pub async fn sync_write_log(&self, target_seq: u64) -> Result<()> {
        let Some(ref wlog) = self.wlog else {
            return self.flush().await;
        };
        wlog.group_commit(target_seq, |batches| async move {
            self.apply_dirty_batches(batches).await?;
            self.flush().await
        })
        .await
    }

    /// Replay any prefix-consistent uncommitted records recovered from `wlog.bin`
    /// on startup. Returns the number of recovered records replayed.
    pub async fn recover_write_log(&self) -> Result<usize> {
        let Some(ref wlog) = self.wlog else {
            return Ok(0);
        };
        let recovered = wlog.stats().recovered_records as usize;
        if recovered > 0 {
            self.sync_write_log(0).await?;
        }
        Ok(recovered)
    }

    async fn apply_dirty_batches(&self, batches: Vec<DirtyInodeBatch>) -> Result<()> {
        for batch in batches {
            for patch in batch.patches {
                self.write_inode(
                    batch.ino,
                    patch.offset,
                    &patch.data,
                    patch.replace_all,
                    &batch.path_hint,
                )
                .await?;
            }
        }
        Ok(())
    }

    pub fn slab_stats(&self) -> SlabStatsSnapshot {
        self.slabs.stats()
    }

    pub async fn resolve_path(&self, path: &str) -> MetaResult<InodeAttr> {
        let mut cur = self.meta.getattr(ROOT_INO).await?;
        for seg in path.split('/').filter(|s| !s.is_empty()) {
            if cur.kind != InodeKind::Dir {
                return Err(MetaError::NotADirectory);
            }
            cur = self.meta.lookup(cur.ino, seg).await?;
        }
        Ok(cur)
    }

    pub async fn mkdir_p(&self, path: &str, mode: u32) -> MetaResult<InodeAttr> {
        let mut cur = self.meta.getattr(ROOT_INO).await?;
        let mut built = String::new();
        for seg in path.split('/').filter(|s| !s.is_empty()) {
            built.push('/');
            built.push_str(seg);
            match self.meta.lookup(cur.ino, seg).await {
                Ok(existing) => {
                    if existing.kind != InodeKind::Dir {
                        return Err(MetaError::NotADirectory);
                    }
                    cur = existing;
                }
                Err(MetaError::NotFound) => {
                    cur = self.meta.mkdir(cur.ino, seg, mode, &built).await?;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(cur)
    }

    /// Write an entire file at `path` (creating it if needed, overwriting if present).
    pub async fn write_file_path(&self, path: &str, data: &[u8]) -> MetaResult<InodeAttr> {
        let (parents, leaf) = split_parent_leaf(path)?;
        let mut parent_ino = ROOT_INO;
        for seg in parents {
            let child = self.meta.lookup(parent_ino, seg).await?;
            if child.kind != InodeKind::Dir {
                return Err(MetaError::NotADirectory);
            }
            parent_ino = child.ino;
        }
        let attr = match self.meta.lookup(parent_ino, leaf).await {
            Ok(existing) => existing,
            Err(MetaError::NotFound) => self.meta.create_file(parent_ino, leaf, 0o644).await?,
            Err(e) => return Err(e),
        };
        self.write_inode(attr.ino, 0, data, true, path).await
    }

    /// Write `data` into `ino` at `offset`. If `replace_all` is true, replaces
    /// the entire file contents; otherwise performs POSIX random-offset overwrite
    /// via extent splicing (preserving untouched extents without rewriting slabs).
    pub async fn write_inode(
        &self,
        ino: u64,
        offset: u64,
        data: &[u8],
        replace_all: bool,
        path_hint: &str,
    ) -> MetaResult<InodeAttr> {
        let existing = self.meta.getattr(ino).await?;
        if existing.kind != InodeKind::File {
            return Err(MetaError::IsADirectory);
        }

        let known_snapshot = self.chunk_index.read().await;
        let (new_extents, new_chunks, slice_hash) = self
            .slabs
            .ingest_bytes(data, offset, |h| known_snapshot.contains_key(h))
            .await
            .map_err(MetaError::Other)?;
        drop(known_snapshot);

        if !new_chunks.is_empty() {
            let mut idx = self.chunk_index.write().await;
            for (h, loc) in &new_chunks {
                idx.insert(*h, loc.clone());
            }
        }

        let (final_extents, final_size, content_hash) = if replace_all {
            (new_extents, data.len() as u64, slice_hash)
        } else {
            let write_end = offset + data.len() as u64;
            let spliced = splice_extents(&existing.extents, offset, write_end, &new_extents);
            let new_size = existing.size.max(write_end);
            let hash = hash_extents(new_size, &spliced);
            (spliced, new_size, hash)
        };

        self.meta
            .put_chunks_and_update_file(
                ino,
                final_size,
                content_hash,
                final_extents,
                &new_chunks,
                path_hint,
            )
            .await
    }

    pub async fn truncate_inode(
        &self,
        ino: u64,
        new_size: u64,
        path_hint: &str,
    ) -> MetaResult<InodeAttr> {
        if self.wlog.is_some() {
            self.sync_write_log(0).await.map_err(MetaError::Other)?;
        }
        let existing = self.meta.getattr(ino).await?;
        if existing.kind != InodeKind::File {
            return Err(MetaError::IsADirectory);
        }
        let mut trimmed = Vec::new();
        for ext in &existing.extents {
            if ext.file_offset >= new_size {
                continue;
            }
            let max_len = (new_size - ext.file_offset).min(ext.len as u64) as u32;
            if max_len > 0 {
                let mut e = ext.clone();
                e.len = max_len;
                trimmed.push(e);
            }
        }
        let content_hash = hash_extents(new_size, &trimmed);
        self.meta
            .put_chunks_and_update_file(
                ino,
                new_size,
                content_hash,
                trimmed,
                &[],
                path_hint,
            )
            .await
    }

    pub async fn read_inode(&self, ino: u64, offset: u64, len: usize) -> MetaResult<Vec<u8>> {
        let attr = self.meta.getattr(ino).await?;
        if attr.kind != InodeKind::File {
            return Err(MetaError::IsADirectory);
        }

        // Pre-populate any missing chunk locations from SlateDB (e.g. after restart)
        let mut missing = Vec::new();
        {
            let idx = self.chunk_index.read().await;
            for ext in &attr.extents {
                if !idx.contains_key(&ext.chunk_hash) {
                    missing.push(ext.chunk_hash);
                }
            }
        }
        if !missing.is_empty() {
            let mut idx = self.chunk_index.write().await;
            for h in missing {
                if !idx.contains_key(&h)
                    && let Some(loc) = self
                        .meta
                        .get_chunk_location(&h)
                        .await
                        .map_err(MetaError::Other)?
                {
                    idx.insert(h, loc);
                }
            }
        }

        let idx = self.chunk_index.read().await;
        let mut out = self
            .slabs
            .read_extents(&attr.extents, attr.size, offset, len, |h| {
                idx.get(h).cloned().ok_or_else(|| {
                    let hex = blake3::Hash::from_bytes(*h).to_hex();
                    anyhow::anyhow!("missing chunk location for {}", &hex[..8])
                })
            })
            .await
            .map_err(MetaError::Other)?;
        if let Some(ref wlog) = self.wlog {
            wlog.overlay_read(ino, offset, &mut out, len, attr.size);
        }
        Ok(out)
    }

    pub async fn read_file_path(&self, path: &str) -> MetaResult<Vec<u8>> {
        let attr = self.resolve_path(path).await?;
        let eff_size = self.effective_size(attr.ino, attr.size);
        self.read_inode(attr.ino, 0, eff_size as usize).await
    }

    pub async fn tail_wal(&self, after_seq: u64, limit: usize) -> Result<Vec<MutationEvent>> {
        self.meta.read_wal_since(after_seq, limit).await
    }
}

/// Compute a composite BLAKE3 hash over file size and ordered extents.
fn hash_extents(size: u64, extents: &[FileExtent]) -> ChunkHash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&size.to_le_bytes());
    for e in extents {
        hasher.update(&e.file_offset.to_le_bytes());
        hasher.update(&e.chunk_offset.to_le_bytes());
        hasher.update(&e.len.to_le_bytes());
        hasher.update(&e.chunk_hash);
    }
    *hasher.finalize().as_bytes()
}

/// Split a POSIX path into `(parent_segments, leaf_name)`.
fn split_parent_leaf(path: &str) -> MetaResult<(Vec<&str>, &str)> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let Some(&leaf) = parts.last() else {
        return Err(MetaError::Invalid("path cannot be root".to_string()));
    };
    Ok((parts[..parts.len() - 1].to_vec(), leaf))
}

/// Splice newly written extents `[write_start, write_end)` over `existing`,
/// trimming or splitting any overlapped old extents and sorting by `file_offset`.
fn splice_extents(
    existing: &[FileExtent],
    write_start: u64,
    write_end: u64,
    replacement: &[FileExtent],
) -> Vec<FileExtent> {
    let mut out = Vec::with_capacity(existing.len() + replacement.len() + 2);
    for ext in existing {
        let s = ext.file_offset;
        let e = ext.file_offset + ext.len as u64;
        if e <= write_start || s >= write_end {
            out.push(ext.clone());
            continue;
        }
        // Left surviving piece
        if s < write_start {
            let mut left = ext.clone();
            left.len = (write_start - s) as u32;
            out.push(left);
        }
        // Right surviving piece
        if e > write_end {
            let shift = (write_end - s) as u32;
            let mut right = ext.clone();
            right.file_offset = write_end;
            right.chunk_offset += shift;
            right.len = (e - write_end) as u32;
            out.push(right);
        }
    }
    out.extend(replacement.iter().cloned());
    out.sort_by_key(|e| e.file_offset);
    out
}
