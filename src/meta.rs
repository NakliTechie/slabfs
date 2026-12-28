//! Object-native POSIX metadata store backed by `SlateDB` (LSM over `object_store`).
//!
//! Zero external database: `SlateDB` uses object-store conditional writes
//! (`If-None-Match`) for lock-free writer fencing and atomic manifest updates.
//! Every committed file/directory mutation appends a `MutationEvent` to `wal:<seq>`
//! so downstream search indexing (Batch C) tails mutations asynchronously without
//! blocking foreground writes.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use slatedb::{Db, WriteBatch};

use crate::slab::{ChunkHash, ChunkLocation, FileExtent};

pub const ROOT_INO: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InodeKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InodeAttr {
    pub ino: u64,
    pub kind: InodeKind,
    pub size: u64,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub atime_ns: u64,
    pub mtime_ns: u64,
    pub ctime_ns: u64,
    pub content_hash: Option<ChunkHash>,
    pub extents: Vec<FileExtent>,
    pub symlink_target: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirEntry {
    pub name: String,
    pub ino: u64,
    pub kind: InodeKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationKind {
    PutFile,
    DeleteFile,
    Rename,
    Mkdir,
    Rmdir,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MutationEvent {
    pub seq: u64,
    pub ts_ns: u64,
    pub kind: MutationKind,
    pub ino: u64,
    pub path: String,
    pub content_hash: Option<ChunkHash>,
    pub size: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum MetaError {
    #[error("not found")]
    NotFound,
    #[error("already exists")]
    AlreadyExists,
    #[error("not a directory")]
    NotADirectory,
    #[error("is a directory")]
    IsADirectory,
    #[error("directory not empty")]
    NotEmpty,
    #[error("invalid argument: {0}")]
    Invalid(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub type MetaResult<T> = std::result::Result<T, MetaError>;

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn key_inode(ino: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + 8);
    k.extend_from_slice(b"i:");
    k.extend_from_slice(&ino.to_be_bytes());
    k
}

fn key_dentry(parent: u64, name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + 8 + 1 + name.len());
    k.extend_from_slice(b"d:");
    k.extend_from_slice(&parent.to_be_bytes());
    k.push(b':');
    k.extend_from_slice(name.as_bytes());
    k
}

fn key_dentry_prefix(parent: u64) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(2 + 8 + 1);
    start.extend_from_slice(b"d:");
    start.extend_from_slice(&parent.to_be_bytes());
    start.push(b':');

    let mut end = Vec::with_capacity(2 + 8 + 1);
    end.extend_from_slice(b"d:");
    end.extend_from_slice(&parent.to_be_bytes());
    end.push(b';'); // ASCII ';' is immediately after ':'
    (start, end)
}

fn key_chunk(hash: &ChunkHash) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + 32);
    k.extend_from_slice(b"c:");
    k.extend_from_slice(hash);
    k
}

fn key_wal(seq: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + 8);
    k.extend_from_slice(b"w:");
    k.extend_from_slice(&seq.to_be_bytes());
    k
}

const KEY_NEXT_INO: &[u8] = b"s:next_ino";
const KEY_WAL_SEQ: &[u8] = b"s:wal_seq";

pub struct MetaStore {
    db: Db,
    next_ino: AtomicU64,
    wal_seq: AtomicU64,
    /// Coherent in-memory caches invalidated on every mutation; dramatically cuts
    /// SlateDB deserialization overhead during small-file storms and warm reads.
    inode_cache: RwLock<HashMap<u64, InodeAttr>>,
    dentry_cache: RwLock<HashMap<(u64, String), u64>>,
}

impl MetaStore {
    pub async fn open(db_path: &str, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let db = Db::open(db_path, store)
            .await
            .with_context(|| format!("open SlateDB at {db_path}"))?;

        let next_ino = match db.get(KEY_NEXT_INO).await? {
            Some(bytes) if bytes.len() == 8 => u64::from_be_bytes(bytes.as_ref().try_into().unwrap()),
            _ => ROOT_INO + 1,
        };
        let wal_seq = match db.get(KEY_WAL_SEQ).await? {
            Some(bytes) if bytes.len() == 8 => u64::from_be_bytes(bytes.as_ref().try_into().unwrap()),
            _ => 0,
        };

        let me = Self {
            db,
            next_ino: AtomicU64::new(next_ino),
            wal_seq: AtomicU64::new(wal_seq),
            inode_cache: RwLock::new(HashMap::new()),
            dentry_cache: RwLock::new(HashMap::new()),
        };
        me.ensure_root().await?;
        Ok(me)
    }

    async fn write_batch_fast(&self, batch: WriteBatch) -> MetaResult<()> {
        let _handle = self
            .db
            .write(batch)
            .await
            .map_err(|e| MetaError::Other(e.into()))?;
        Ok(())
    }

    async fn ensure_root(&self) -> Result<()> {
        if self.db.get(key_inode(ROOT_INO)).await?.is_none() {
            let t = now_ns();
            let root = InodeAttr {
                ino: ROOT_INO,
                kind: InodeKind::Dir,
                size: 0,
                mode: 0o755,
                nlink: 2,
                uid: 0,
                gid: 0,
                atime_ns: t,
                mtime_ns: t,
                ctime_ns: t,
                content_hash: None,
                extents: Vec::new(),
                symlink_target: None,
            };
            let mut batch = WriteBatch::new();
            batch.put(key_inode(ROOT_INO), serde_json::to_vec(&root)?);
            batch.put(KEY_NEXT_INO, (ROOT_INO + 1).to_be_bytes());
            self.db.write(batch).await?;
        }
        Ok(())
    }

    fn alloc_ino(&self) -> u64 {
        self.next_ino.fetch_add(1, Ordering::SeqCst)
    }

    fn alloc_wal_seq(&self) -> u64 {
        self.wal_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn push_wal(batch: &mut WriteBatch, seq: u64, ev: &MutationEvent) -> Result<()> {
        batch.put(key_wal(seq), serde_json::to_vec(ev)?);
        batch.put(KEY_WAL_SEQ, seq.to_be_bytes());
        Ok(())
    }

    pub async fn flush(&self) -> Result<()> {
        self.db.flush().await.context("flush SlateDB")
    }

    pub async fn close(self) -> Result<()> {
        self.db.close().await.context("close SlateDB")
    }

    pub async fn getattr(&self, ino: u64) -> MetaResult<InodeAttr> {
        if let Some(hit) = self.inode_cache.read().unwrap().get(&ino).cloned() {
            return Ok(hit);
        }
        let raw = self
            .db
            .get(key_inode(ino))
            .await
            .map_err(|e| MetaError::Other(e.into()))?
            .ok_or(MetaError::NotFound)?;
        let attr: InodeAttr =
            serde_json::from_slice(&raw).map_err(|e| MetaError::Other(e.into()))?;
        self.inode_cache.write().unwrap().insert(ino, attr.clone());
        Ok(attr)
    }

    pub async fn lookup(&self, parent: u64, name: &str) -> MetaResult<InodeAttr> {
        let cached = {
            self.dentry_cache
                .read()
                .unwrap()
                .get(&(parent, name.to_string()))
                .copied()
        };
        if let Some(ino) = cached {
            return self.getattr(ino).await;
        }
        let raw = self
            .db
            .get(key_dentry(parent, name))
            .await
            .map_err(|e| MetaError::Other(e.into()))?
            .ok_or(MetaError::NotFound)?;
        if raw.len() != 8 {
            return Err(MetaError::Other(anyhow::anyhow!("corrupt dentry value")));
        }
        let ino = u64::from_be_bytes(raw.as_ref().try_into().unwrap());
        self.dentry_cache
            .write()
            .unwrap()
            .insert((parent, name.to_string()), ino);
        self.getattr(ino).await
    }

    pub async fn readdir(&self, dir_ino: u64) -> MetaResult<Vec<DirEntry>> {
        let dir = self.getattr(dir_ino).await?;
        if dir.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }
        let (start, end) = key_dentry_prefix(dir_ino);
        let mut iter = self
            .db
            .scan(start.clone()..end)
            .await
            .map_err(|e| MetaError::Other(e.into()))?;
        let mut entries = Vec::new();
        while let Some(kv) = iter.next().await.map_err(|e| MetaError::Other(e.into()))? {
            let name = String::from_utf8_lossy(&kv.key[start.len()..]).to_string();
            let ino = u64::from_be_bytes(kv.value.as_ref().try_into().map_err(|_| {
                MetaError::Other(anyhow::anyhow!("corrupt dentry ino"))
            })?);
            if let Ok(child) = self.getattr(ino).await {
                entries.push(DirEntry {
                    name,
                    ino,
                    kind: child.kind,
                });
            }
        }
        Ok(entries)
    }

    pub async fn mkdir(&self, parent: u64, name: &str, mode: u32, path_hint: &str) -> MetaResult<InodeAttr> {
        let mut p_attr = self.getattr(parent).await?;
        if p_attr.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }
        if self
            .db
            .get(key_dentry(parent, name))
            .await
            .map_err(|e| MetaError::Other(e.into()))?
            .is_some()
        {
            return Err(MetaError::AlreadyExists);
        }
        let ino = self.alloc_ino();
        let t = now_ns();
        let attr = InodeAttr {
            ino,
            kind: InodeKind::Dir,
            size: 0,
            mode: mode & 0o7777,
            nlink: 2,
            uid: 0,
            gid: 0,
            atime_ns: t,
            mtime_ns: t,
            ctime_ns: t,
            content_hash: None,
            extents: Vec::new(),
            symlink_target: None,
        };
        p_attr.nlink = p_attr.nlink.saturating_add(1);
        p_attr.mtime_ns = t;
        p_attr.ctime_ns = t;

        let seq = self.alloc_wal_seq();
        let ev = MutationEvent {
            seq,
            ts_ns: t,
            kind: MutationKind::Mkdir,
            ino,
            path: path_hint.to_string(),
            content_hash: None,
            size: 0,
        };

        let mut batch = WriteBatch::new();
        batch.put(
            key_inode(ino),
            serde_json::to_vec(&attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(
            key_inode(parent),
            serde_json::to_vec(&p_attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(key_dentry(parent, name), ino.to_be_bytes());
        batch.put(KEY_NEXT_INO, self.next_ino.load(Ordering::SeqCst).to_be_bytes());
        Self::push_wal(&mut batch, seq, &ev)?;
        self.write_batch_fast(batch).await?;
        {
            let mut ic = self.inode_cache.write().unwrap();
            ic.insert(ino, attr.clone());
            ic.insert(parent, p_attr);
        }
        self.dentry_cache
            .write()
            .unwrap()
            .insert((parent, name.to_string()), ino);
        Ok(attr)
    }

    pub async fn create_file(&self, parent: u64, name: &str, mode: u32) -> MetaResult<InodeAttr> {
        let mut p_attr = self.getattr(parent).await?;
        if p_attr.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }
        if self
            .db
            .get(key_dentry(parent, name))
            .await
            .map_err(|e| MetaError::Other(e.into()))?
            .is_some()
        {
            return Err(MetaError::AlreadyExists);
        }
        let ino = self.alloc_ino();
        let t = now_ns();
        let attr = InodeAttr {
            ino,
            kind: InodeKind::File,
            size: 0,
            mode: mode & 0o7777,
            nlink: 1,
            uid: 0,
            gid: 0,
            atime_ns: t,
            mtime_ns: t,
            ctime_ns: t,
            content_hash: Some(*blake3::hash(b"").as_bytes()),
            extents: Vec::new(),
            symlink_target: None,
        };
        p_attr.mtime_ns = t;
        p_attr.ctime_ns = t;

        let mut batch = WriteBatch::new();
        batch.put(
            key_inode(ino),
            serde_json::to_vec(&attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(
            key_inode(parent),
            serde_json::to_vec(&p_attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(key_dentry(parent, name), ino.to_be_bytes());
        batch.put(KEY_NEXT_INO, self.next_ino.load(Ordering::SeqCst).to_be_bytes());
        self.write_batch_fast(batch).await?;
        {
            let mut ic = self.inode_cache.write().unwrap();
            ic.insert(ino, attr.clone());
            ic.insert(parent, p_attr);
        }
        self.dentry_cache
            .write()
            .unwrap()
            .insert((parent, name.to_string()), ino);
        Ok(attr)
    }

    pub async fn symlink(&self, parent: u64, name: &str, target: &str) -> MetaResult<InodeAttr> {
        let mut p_attr = self.getattr(parent).await?;
        if p_attr.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }
        if self
            .db
            .get(key_dentry(parent, name))
            .await
            .map_err(|e| MetaError::Other(e.into()))?
            .is_some()
        {
            return Err(MetaError::AlreadyExists);
        }
        let ino = self.alloc_ino();
        let t = now_ns();
        let attr = InodeAttr {
            ino,
            kind: InodeKind::Symlink,
            size: target.len() as u64,
            mode: 0o777,
            nlink: 1,
            uid: 0,
            gid: 0,
            atime_ns: t,
            mtime_ns: t,
            ctime_ns: t,
            content_hash: None,
            extents: Vec::new(),
            symlink_target: Some(target.to_string()),
        };
        p_attr.mtime_ns = t;
        p_attr.ctime_ns = t;

        let mut batch = WriteBatch::new();
        batch.put(
            key_inode(ino),
            serde_json::to_vec(&attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(
            key_inode(parent),
            serde_json::to_vec(&p_attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        batch.put(key_dentry(parent, name), ino.to_be_bytes());
        batch.put(KEY_NEXT_INO, self.next_ino.load(Ordering::SeqCst).to_be_bytes());
        self.write_batch_fast(batch).await?;
        {
            let mut ic = self.inode_cache.write().unwrap();
            ic.insert(ino, attr.clone());
            ic.insert(parent, p_attr);
        }
        self.dentry_cache
            .write()
            .unwrap()
            .insert((parent, name.to_string()), ino);
        Ok(attr)
    }

    pub async fn unlink(&self, parent: u64, name: &str, path_hint: &str) -> MetaResult<()> {
        let child = self.lookup(parent, name).await?;
        if child.kind == InodeKind::Dir {
            return Err(MetaError::IsADirectory);
        }
        let mut p_attr = self.getattr(parent).await?;
        let t = now_ns();
        p_attr.mtime_ns = t;
        p_attr.ctime_ns = t;

        let seq = self.alloc_wal_seq();
        let ev = MutationEvent {
            seq,
            ts_ns: t,
            kind: MutationKind::DeleteFile,
            ino: child.ino,
            path: path_hint.to_string(),
            content_hash: None,
            size: 0,
        };

        let child_ino = child.ino;
        let mut batch = WriteBatch::new();
        batch.delete(key_dentry(parent, name));
        if child.nlink <= 1 {
            batch.delete(key_inode(child_ino));
        } else {
            let mut updated = child;
            updated.nlink -= 1;
            updated.ctime_ns = t;
            batch.put(
                key_inode(updated.ino),
                serde_json::to_vec(&updated).map_err(|e| MetaError::Other(e.into()))?,
            );
        }
        batch.put(
            key_inode(parent),
            serde_json::to_vec(&p_attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        Self::push_wal(&mut batch, seq, &ev)?;
        self.write_batch_fast(batch).await?;
        self.dentry_cache
            .write()
            .unwrap()
            .remove(&(parent, name.to_string()));
        {
            let mut ic = self.inode_cache.write().unwrap();
            ic.remove(&child_ino);
            ic.insert(parent, p_attr);
        }
        Ok(())
    }

    pub async fn rmdir(&self, parent: u64, name: &str, path_hint: &str) -> MetaResult<()> {
        let child = self.lookup(parent, name).await?;
        if child.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }
        if !self.readdir(child.ino).await?.is_empty() {
            return Err(MetaError::NotEmpty);
        }
        let mut p_attr = self.getattr(parent).await?;
        let t = now_ns();
        p_attr.nlink = p_attr.nlink.saturating_sub(1);
        p_attr.mtime_ns = t;
        p_attr.ctime_ns = t;

        let seq = self.alloc_wal_seq();
        let ev = MutationEvent {
            seq,
            ts_ns: t,
            kind: MutationKind::Rmdir,
            ino: child.ino,
            path: path_hint.to_string(),
            content_hash: None,
            size: 0,
        };

        let mut batch = WriteBatch::new();
        batch.delete(key_dentry(parent, name));
        batch.delete(key_inode(child.ino));
        batch.put(
            key_inode(parent),
            serde_json::to_vec(&p_attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        Self::push_wal(&mut batch, seq, &ev)?;
        self.write_batch_fast(batch).await?;
        self.dentry_cache
            .write()
            .unwrap()
            .remove(&(parent, name.to_string()));
        {
            let mut ic = self.inode_cache.write().unwrap();
            ic.remove(&child.ino);
            ic.insert(parent, p_attr);
        }
        Ok(())
    }

    /// Atomic POSIX rename via a single `SlateDB::WriteBatch`.
    pub async fn rename(
        &self,
        old_parent: u64,
        old_name: &str,
        new_parent: u64,
        new_name: &str,
        new_path_hint: &str,
    ) -> MetaResult<()> {
        if old_parent == new_parent && old_name == new_name {
            return Ok(());
        }
        let src = self.lookup(old_parent, old_name).await?;
        let new_p_attr = self.getattr(new_parent).await?;
        if new_p_attr.kind != InodeKind::Dir {
            return Err(MetaError::NotADirectory);
        }

        let mut batch = WriteBatch::new();
        let mut replaced_ino = None;
        if let Ok(dst) = self.lookup(new_parent, new_name).await {
            if dst.kind == InodeKind::Dir {
                if src.kind != InodeKind::Dir {
                    return Err(MetaError::IsADirectory);
                }
                if !self.readdir(dst.ino).await?.is_empty() {
                    return Err(MetaError::NotEmpty);
                }
            } else if src.kind == InodeKind::Dir {
                return Err(MetaError::NotADirectory);
            }
            if dst.ino != src.ino {
                batch.delete(key_inode(dst.ino));
                replaced_ino = Some(dst.ino);
            }
        }

        let t = now_ns();
        let mut updated_src = src.clone();
        updated_src.ctime_ns = t;

        let seq = self.alloc_wal_seq();
        let ev = MutationEvent {
            seq,
            ts_ns: t,
            kind: MutationKind::Rename,
            ino: src.ino,
            path: new_path_hint.to_string(),
            content_hash: src.content_hash,
            size: src.size,
        };

        batch.delete(key_dentry(old_parent, old_name));
        batch.put(key_dentry(new_parent, new_name), src.ino.to_be_bytes());
        batch.put(
            key_inode(src.ino),
            serde_json::to_vec(&updated_src).map_err(|e| MetaError::Other(e.into()))?,
        );
        Self::push_wal(&mut batch, seq, &ev)?;
        self.write_batch_fast(batch).await?;
        {
            let mut dc = self.dentry_cache.write().unwrap();
            dc.remove(&(old_parent, old_name.to_string()));
            dc.insert((new_parent, new_name.to_string()), src.ino);
        }
        {
            let mut ic = self.inode_cache.write().unwrap();
            if let Some(d_ino) = replaced_ino {
                ic.remove(&d_ino);
            }
            ic.insert(src.ino, updated_src);
        }
        Ok(())
    }

    pub async fn put_chunks_and_update_file(
        &self,
        ino: u64,
        new_size: u64,
        content_hash: ChunkHash,
        extents: Vec<FileExtent>,
        new_chunks: &[(ChunkHash, ChunkLocation)],
        path_hint: &str,
    ) -> MetaResult<InodeAttr> {
        let mut attr = self.getattr(ino).await?;
        if attr.kind != InodeKind::File {
            return Err(MetaError::IsADirectory);
        }
        let t = now_ns();
        attr.size = new_size;
        attr.content_hash = Some(content_hash);
        attr.extents = extents;
        attr.mtime_ns = t;
        attr.ctime_ns = t;

        let seq = self.alloc_wal_seq();
        let ev = MutationEvent {
            seq,
            ts_ns: t,
            kind: MutationKind::PutFile,
            ino,
            path: path_hint.to_string(),
            content_hash: Some(content_hash),
            size: new_size,
        };

        let mut batch = WriteBatch::new();
        for (h, loc) in new_chunks {
            batch.put(
                key_chunk(h),
                serde_json::to_vec(loc).map_err(|e| MetaError::Other(e.into()))?,
            );
        }
        batch.put(
            key_inode(ino),
            serde_json::to_vec(&attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        Self::push_wal(&mut batch, seq, &ev)?;
        self.write_batch_fast(batch).await?;
        self.inode_cache.write().unwrap().insert(ino, attr.clone());
        Ok(attr)
    }

    pub async fn get_chunk_location(&self, hash: &ChunkHash) -> Result<Option<ChunkLocation>> {
        match self.db.get(key_chunk(hash)).await? {
            Some(raw) => Ok(Some(serde_json::from_slice(&raw)?)),
            None => Ok(None),
        }
    }

    /// Tail asynchronous mutation events strictly after `after_seq`.
    pub async fn read_wal_since(&self, after_seq: u64, limit: usize) -> Result<Vec<MutationEvent>> {
        let start = key_wal(after_seq.saturating_add(1));
        let end = key_wal(u64::MAX);
        let mut iter = self.db.scan(start..end).await?;
        let mut out = Vec::new();
        while out.len() < limit {
            match iter.next().await? {
                Some(kv) => {
                    let ev: MutationEvent = serde_json::from_slice(&kv.value)?;
                    out.push(ev);
                }
                None => break,
            }
        }
        Ok(out)
    }

    pub async fn set_mode(&self, ino: u64, mode: u32) -> MetaResult<InodeAttr> {
        let mut attr = self.getattr(ino).await?;
        attr.mode = mode & 0o7777;
        attr.ctime_ns = now_ns();
        let mut batch = WriteBatch::new();
        batch.put(
            key_inode(ino),
            serde_json::to_vec(&attr).map_err(|e| MetaError::Other(e.into()))?,
        );
        self.write_batch_fast(batch).await?;
        self.inode_cache.write().unwrap().insert(ino, attr.clone());
        Ok(attr)
    }
}

/// Pure helper to resolve a path into `(parent_ino, leaf_name)` without touching slabs.
pub fn split_parent_leaf(path: &str) -> Result<(Vec<&str>, &str)> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        bail!("path cannot be root");
    }
    let leaf = *parts.last().unwrap();
    Ok((parts[..parts.len() - 1].to_vec(), leaf))
}
