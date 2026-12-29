//! LSVD-inspired local NVMe sequential write-back log with prefix-consistent
//! crash recovery and multi-writer group-commit flushing.
//!
//! Reference: Hajkazemi et al. (EuroSys '22), "Beating the I/O bottleneck: a
//! case for log-structured virtual disks".
//!
//! - Random file writes append sequentially to a local NVMe log (`wlog.bin`)
//!   with per-record `BLAKE3` checksums.
//! - On open/recovery, the log is scanned forward and truncated at the first
//!   incomplete or corrupt record, guaranteeing strict prefix consistency.
//! - Reads check the in-memory dirty write overlay before falling through to
//!   `HybridChunkCache` and remote S3/R2 slabs.
//! - Concurrent callers of `group_commit` coalesce into a single leader flush
//!   that commits one immutable slab + SlateDB batch and checkpoints the log.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify};

const RECORD_MAGIC: [u8; 4] = *b"LSV1";
const HEADER_LEN: usize = 4 + 8 + 8 + 8 + 1 + 4 + 4; // 37 bytes
const CHECKSUM_LEN: usize = 32;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct WriteLogStatsSnapshot {
    pub records_appended: u64,
    pub bytes_appended: u64,
    pub group_commits: u64,
    pub writers_batched: u64,
    pub recovered_records: u64,
    pub truncated_tail_bytes: u64,
    pub dirty_inodes: usize,
}

#[derive(Debug, Clone)]
pub struct WritePatch {
    pub seq: u64,
    pub offset: u64,
    pub data: Vec<u8>,
    pub replace_all: bool,
}

#[derive(Debug, Clone)]
pub struct DirtyInodeBatch {
    pub ino: u64,
    pub path_hint: String,
    pub patches: Vec<WritePatch>,
}

struct DirtyInodeState {
    path_hint: String,
    patches: Vec<WritePatch>,
    max_seq: u64,
}

struct LogInner {
    file: File,
    next_seq: u64,
    flushed_seq: u64,
    dirty: HashMap<u64, DirtyInodeState>,
}

pub struct LsvdWriteLog {
    log_path: PathBuf,
    inner: Mutex<LogInner>,
    /// Serializes group-commit flushes while letting concurrent writers coalesce.
    flush_lock: AsyncMutex<()>,
    flush_notify: Notify,
    records_appended: AtomicU64,
    bytes_appended: AtomicU64,
    group_commits: AtomicU64,
    writers_batched: AtomicU64,
    recovered_records: AtomicU64,
    truncated_tail_bytes: AtomicU64,
}

impl LsvdWriteLog {
    /// Open or create an LSVD write-back log in `dir`, validating all existing
    /// records and truncating any torn tail to preserve strict prefix consistency.
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)
            .with_context(|| format!("create write-log dir {}", dir.display()))?;
        let log_path = dir.join("wlog.bin");
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&log_path)
            .with_context(|| format!("open write-log {}", log_path.display()))?;

        let file_len = file.metadata()?.len();
        let mut raw = Vec::with_capacity(file_len as usize);
        file.seek(SeekFrom::Start(0))?;
        file.read_to_end(&mut raw)?;

        let mut cursor = 0usize;
        let mut max_seq = 0u64;
        let mut recovered = 0u64;
        let mut dirty: HashMap<u64, DirtyInodeState> = HashMap::new();

        while cursor + HEADER_LEN + CHECKSUM_LEN <= raw.len() {
            if raw[cursor..cursor + 4] != RECORD_MAGIC {
                break;
            }
            let seq = u64::from_le_bytes(raw[cursor + 4..cursor + 12].try_into().unwrap());
            let ino = u64::from_le_bytes(raw[cursor + 12..cursor + 20].try_into().unwrap());
            let offset = u64::from_le_bytes(raw[cursor + 20..cursor + 28].try_into().unwrap());
            let replace_all = raw[cursor + 28] != 0;
            let path_len =
                u32::from_le_bytes(raw[cursor + 29..cursor + 33].try_into().unwrap()) as usize;
            let data_len =
                u32::from_le_bytes(raw[cursor + 33..cursor + 37].try_into().unwrap()) as usize;

            let total_len = match HEADER_LEN
                .checked_add(path_len)
                .and_then(|v| v.checked_add(data_len))
                .and_then(|v| v.checked_add(CHECKSUM_LEN))
            {
                Some(n) => n,
                None => break,
            };
            if cursor + total_len > raw.len() {
                break;
            }

            let body_end = cursor + HEADER_LEN + path_len + data_len;
            let expected_hash = &raw[body_end..body_end + CHECKSUM_LEN];
            let actual_hash = blake3::hash(&raw[cursor..body_end]);
            if actual_hash.as_bytes() != expected_hash {
                break;
            }

            let path_start = cursor + HEADER_LEN;
            let data_start = path_start + path_len;
            let path_hint = String::from_utf8_lossy(&raw[path_start..data_start]).to_string();
            let data = raw[data_start..body_end].to_vec();

            max_seq = max_seq.max(seq);
            recovered += 1;
            let entry = dirty.entry(ino).or_insert_with(|| DirtyInodeState {
                path_hint: path_hint.clone(),
                patches: Vec::new(),
                max_seq: 0,
            });
            entry.path_hint = path_hint;
            if replace_all {
                entry.patches.clear();
            }
            entry.patches.push(WritePatch {
                seq,
                offset,
                data,
                replace_all,
            });
            entry.max_seq = entry.max_seq.max(seq);

            cursor += total_len;
        }

        let truncated_tail_bytes = file_len.saturating_sub(cursor as u64);
        if truncated_tail_bytes > 0 {
            file.set_len(cursor as u64)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            log_path,
            inner: Mutex::new(LogInner {
                file,
                next_seq: max_seq + 1,
                flushed_seq: 0,
                dirty,
            }),
            flush_lock: AsyncMutex::new(()),
            flush_notify: Notify::new(),
            records_appended: AtomicU64::new(0),
            bytes_appended: AtomicU64::new(0),
            group_commits: AtomicU64::new(0),
            writers_batched: AtomicU64::new(0),
            recovered_records: AtomicU64::new(recovered),
            truncated_tail_bytes: AtomicU64::new(truncated_tail_bytes),
        })
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    pub fn stats(&self) -> WriteLogStatsSnapshot {
        let dirty_inodes = self.inner.lock().unwrap().dirty.len();
        WriteLogStatsSnapshot {
            records_appended: self.records_appended.load(Ordering::Relaxed),
            bytes_appended: self.bytes_appended.load(Ordering::Relaxed),
            group_commits: self.group_commits.load(Ordering::Relaxed),
            writers_batched: self.writers_batched.load(Ordering::Relaxed),
            recovered_records: self.recovered_records.load(Ordering::Relaxed),
            truncated_tail_bytes: self.truncated_tail_bytes.load(Ordering::Relaxed),
            dirty_inodes,
        }
    }

    /// Append a write sequentially to the local NVMe log and update the in-memory
    /// write-cache overlay. Returns the assigned monotonic sequence number.
    pub fn append(
        &self,
        ino: u64,
        offset: u64,
        data: &[u8],
        replace_all: bool,
        path_hint: &str,
    ) -> Result<u64> {
        let path_bytes = path_hint.as_bytes();
        let mut inner = self.inner.lock().unwrap();
        let seq = inner.next_seq;
        inner.next_seq += 1;

        let mut frame = Vec::with_capacity(HEADER_LEN + path_bytes.len() + data.len() + CHECKSUM_LEN);
        frame.extend_from_slice(&RECORD_MAGIC);
        frame.extend_from_slice(&seq.to_le_bytes());
        frame.extend_from_slice(&ino.to_le_bytes());
        frame.extend_from_slice(&offset.to_le_bytes());
        frame.push(u8::from(replace_all));
        frame.extend_from_slice(&(path_bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
        frame.extend_from_slice(path_bytes);
        frame.extend_from_slice(data);
        let hash = blake3::hash(&frame);
        frame.extend_from_slice(hash.as_bytes());

        inner.file.write_all(&frame)?;

        let entry = inner.dirty.entry(ino).or_insert_with(|| DirtyInodeState {
            path_hint: path_hint.to_string(),
            patches: Vec::new(),
            max_seq: 0,
        });
        entry.path_hint = path_hint.to_string();
        if replace_all {
            entry.patches.clear();
        }
        entry.patches.push(WritePatch {
            seq,
            offset,
            data: data.to_vec(),
            replace_all,
        });
        entry.max_seq = entry.max_seq.max(seq);

        self.records_appended.fetch_add(1, Ordering::Relaxed);
        self.bytes_appended
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(seq)
    }

    /// Force local NVMe durability (`fdatasync`) without pushing to object storage.
    pub fn sync_local(&self) -> Result<()> {
        let inner = self.inner.lock().unwrap();
        inner.file.sync_data()?;
        Ok(())
    }

    /// Compute the effective file size for `ino` accounting for uncommitted writes.
    pub fn overlay_size(&self, ino: u64, base_size: u64) -> u64 {
        let inner = self.inner.lock().unwrap();
        let Some(state) = inner.dirty.get(&ino) else {
            return base_size;
        };
        let mut size = base_size;
        for p in &state.patches {
            let end = p.offset + p.data.len() as u64;
            if p.replace_all {
                size = end;
            } else {
                size = size.max(end);
            }
        }
        size
    }

    /// Apply any uncommitted dirty writes for `ino` over `buf` representing `[offset, offset + buf.len())`.
    pub fn overlay_read(&self, ino: u64, offset: u64, buf: &mut Vec<u8>, max_len: usize, base_size: u64) {
        let inner = self.inner.lock().unwrap();
        let Some(state) = inner.dirty.get(&ino) else {
            return;
        };
        let mut effective_size = base_size;
        for p in &state.patches {
            let end = p.offset + p.data.len() as u64;
            if p.replace_all {
                effective_size = end;
            } else {
                effective_size = effective_size.max(end);
            }
        }
        if offset >= effective_size || max_len == 0 {
            buf.clear();
            return;
        }
        let target_len = ((effective_size - offset) as usize).min(max_len);
        if buf.len() < target_len {
            buf.resize(target_len, 0);
        } else if buf.len() > target_len {
            buf.truncate(target_len);
        }
        let read_end = offset + target_len as u64;

        for p in &state.patches {
            if p.replace_all {
                buf.fill(0);
            }
            let p_start = p.offset;
            let p_end = p.offset + p.data.len() as u64;
            if p_end <= offset || p_start >= read_end {
                continue;
            }
            let ov_start = p_start.max(offset);
            let ov_end = p_end.min(read_end);
            let copy_len = (ov_end - ov_start) as usize;
            let src_start = (ov_start - p_start) as usize;
            let dst_start = (ov_start - offset) as usize;
            buf[dst_start..dst_start + copy_len]
                .copy_from_slice(&p.data[src_start..src_start + copy_len]);
        }
    }

    /// Snapshot all currently dirty inodes up to the current sequence watermark.
    pub fn snapshot_dirty(&self) -> (u64, Vec<DirtyInodeBatch>) {
        let inner = self.inner.lock().unwrap();
        let watermark = inner.next_seq.saturating_sub(1);
        let batches = inner
            .dirty
            .iter()
            .map(|(&ino, st)| DirtyInodeBatch {
                ino,
                path_hint: st.path_hint.clone(),
                patches: st.patches.clone(),
            })
            .collect();
        (watermark, batches)
    }

    /// Mark all dirty writes with `seq <= watermark` as durably flushed to remote
    /// object storage, truncating `wlog.bin` when no newer dirty writes remain.
    pub fn mark_flushed(&self, watermark: u64) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        inner.flushed_seq = inner.flushed_seq.max(watermark);
        inner.dirty.retain(|_, st| {
            st.patches.retain(|p| p.seq > watermark);
            !st.patches.is_empty()
        });
        if inner.dirty.is_empty() {
            inner.file.set_len(0)?;
            inner.file.seek(SeekFrom::Start(0))?;
            inner.file.sync_data()?;
        }
        Ok(())
    }

    /// Drop any uncommitted dirty state for a deleted or truncated inode.
    pub fn invalidate_inode(&self, ino: u64) {
        self.inner.lock().unwrap().dirty.remove(&ino);
    }

    /// Leader-elected group commit: if another caller is already flushing a batch
    /// that covers `target_seq`, wait for it instead of issuing a redundant flush.
    /// Otherwise acquire the flush lock, run `flush_fn(batches)`, and wake all
    /// coalesced waiters.
    pub async fn group_commit<F, Fut>(&self, target_seq: u64, flush_fn: F) -> Result<()>
    where
        F: FnOnce(Vec<DirtyInodeBatch>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        if target_seq == 0 {
            let current = self.inner.lock().unwrap().next_seq.saturating_sub(1);
            if current == 0 {
                return Ok(());
            }
            return self.group_commit_seq(current, flush_fn).await;
        }
        self.group_commit_seq(target_seq, flush_fn).await
    }

    async fn group_commit_seq<F, Fut>(&self, target_seq: u64, flush_fn: F) -> Result<()>
    where
        F: FnOnce(Vec<DirtyInodeBatch>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        // Fast path: already durably flushed by a concurrent leader.
        if self.inner.lock().unwrap().flushed_seq >= target_seq {
            self.writers_batched.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let _guard = self.flush_lock.lock().await;
        // Re-check after acquiring the flush lock — a leader may have just flushed us.
        if self.inner.lock().unwrap().flushed_seq >= target_seq {
            self.writers_batched.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let (watermark, batches) = self.snapshot_dirty();
        if !batches.is_empty() {
            let n_writers: u64 = batches.iter().map(|b| b.patches.len() as u64).sum();
            flush_fn(batches).await?;
            self.mark_flushed(watermark)?;
            self.group_commits.fetch_add(1, Ordering::Relaxed);
            self.writers_batched.fetch_add(n_writers, Ordering::Relaxed);
        }
        self.flush_notify.notify_waiters();
        Ok(())
    }
}
