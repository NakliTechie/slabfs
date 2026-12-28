//! NFSv3 VFS server over `SlabFsCore` via `nfsserve`.
//!
//! Works natively on macOS (`mount_nfs -o nolocks,vers=3,tcp,port=12049,mountport=12049 127.0.0.1:/ /tmp/mnt`)
//! and Linux without kernel extensions or macFUSE.

use std::sync::Arc;

use async_trait::async_trait;
use nfsserve::nfs::{
    fattr3, fileid3, filename3, ftype3, nfspath3, nfsstat3, nfstime3, sattr3, set_mode3,
    set_size3, specdata3,
};
use nfsserve::vfs::{DirEntry as NfsDirEntry, NFSFileSystem, ReadDirResult, VFSCapabilities};

use crate::fs_core::SlabFsCore;
use crate::meta::{InodeAttr, InodeKind, MetaError, ROOT_INO};

pub struct SlabNfs {
    fs: Arc<SlabFsCore>,
}

impl SlabNfs {
    pub fn new(fs: Arc<SlabFsCore>) -> Self {
        Self { fs }
    }

    pub fn core(&self) -> &Arc<SlabFsCore> {
        &self.fs
    }
}

fn map_err(e: MetaError) -> nfsstat3 {
    match e {
        MetaError::NotFound => nfsstat3::NFS3ERR_NOENT,
        MetaError::AlreadyExists => nfsstat3::NFS3ERR_EXIST,
        MetaError::NotADirectory => nfsstat3::NFS3ERR_NOTDIR,
        MetaError::IsADirectory => nfsstat3::NFS3ERR_ISDIR,
        MetaError::NotEmpty => nfsstat3::NFS3ERR_NOTEMPTY,
        MetaError::Invalid(_) => nfsstat3::NFS3ERR_INVAL,
        MetaError::Other(_) => nfsstat3::NFS3ERR_IO,
    }
}

fn to_nfstime(ns: u64) -> nfstime3 {
    nfstime3 {
        seconds: (ns / 1_000_000_000) as u32,
        nseconds: (ns % 1_000_000_000) as u32,
    }
}

fn to_fattr3(a: &InodeAttr) -> fattr3 {
    let ftype = match a.kind {
        InodeKind::File => ftype3::NF3REG,
        InodeKind::Dir => ftype3::NF3DIR,
        InodeKind::Symlink => ftype3::NF3LNK,
    };
    fattr3 {
        ftype,
        mode: a.mode,
        nlink: a.nlink,
        uid: a.uid,
        gid: a.gid,
        size: a.size,
        used: a.size,
        rdev: specdata3::default(),
        fsid: 1,
        fileid: a.ino,
        atime: to_nfstime(a.atime_ns),
        mtime: to_nfstime(a.mtime_ns),
        ctime: to_nfstime(a.ctime_ns),
    }
}

fn name_str(name: &filename3) -> String {
    String::from_utf8_lossy(name.as_ref()).to_string()
}

#[async_trait]
impl NFSFileSystem for SlabNfs {
    fn capabilities(&self) -> VFSCapabilities {
        VFSCapabilities::ReadWrite
    }

    fn root_dir(&self) -> fileid3 {
        ROOT_INO
    }

    async fn lookup(&self, dirid: fileid3, filename: &filename3) -> Result<fileid3, nfsstat3> {
        let name = name_str(filename);
        if name == "." {
            return Ok(dirid);
        }
        let attr = self.fs.meta.lookup(dirid, &name).await.map_err(map_err)?;
        Ok(attr.ino)
    }

    async fn getattr(&self, id: fileid3) -> Result<fattr3, nfsstat3> {
        let attr = self.fs.meta.getattr(id).await.map_err(map_err)?;
        Ok(to_fattr3(&attr))
    }

    async fn setattr(&self, id: fileid3, setattr: sattr3) -> Result<fattr3, nfsstat3> {
        if let set_mode3::mode(m) = setattr.mode {
            self.fs.meta.set_mode(id, m).await.map_err(map_err)?;
        }
        if let set_size3::size(sz) = setattr.size {
            let hint = format!("ino:{id}");
            self.fs
                .truncate_inode(id, sz, &hint)
                .await
                .map_err(map_err)?;
        }
        let attr = self.fs.meta.getattr(id).await.map_err(map_err)?;
        Ok(to_fattr3(&attr))
    }

    async fn read(&self, id: fileid3, offset: u64, count: u32) -> Result<(Vec<u8>, bool), nfsstat3> {
        let attr = self.fs.meta.getattr(id).await.map_err(map_err)?;
        let data = self
            .fs
            .read_inode(id, offset, count as usize)
            .await
            .map_err(map_err)?;
        let eof = offset + data.len() as u64 >= attr.size;
        Ok((data, eof))
    }

    async fn write(&self, id: fileid3, offset: u64, data: &[u8]) -> Result<fattr3, nfsstat3> {
        let hint = format!("ino:{id}");
        let attr = self
            .fs
            .write_inode(id, offset, data, false, &hint)
            .await
            .map_err(map_err)?;
        Ok(to_fattr3(&attr))
    }

    async fn create(
        &self,
        dirid: fileid3,
        filename: &filename3,
        attr: sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = name_str(filename);
        let mode = match attr.mode {
            set_mode3::mode(m) => m,
            set_mode3::Void => 0o644,
        };
        let created = match self.fs.meta.lookup(dirid, &name).await {
            Ok(existing) => existing,
            Err(MetaError::NotFound) => self
                .fs
                .meta
                .create_file(dirid, &name, mode)
                .await
                .map_err(map_err)?,
            Err(e) => return Err(map_err(e)),
        };
        Ok((created.ino, to_fattr3(&created)))
    }

    async fn create_exclusive(
        &self,
        dirid: fileid3,
        filename: &filename3,
    ) -> Result<fileid3, nfsstat3> {
        let name = name_str(filename);
        let created = self
            .fs
            .meta
            .create_file(dirid, &name, 0o644)
            .await
            .map_err(map_err)?;
        Ok(created.ino)
    }

    async fn mkdir(
        &self,
        dirid: fileid3,
        dirname: &filename3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = name_str(dirname);
        let hint = format!("ino:{dirid}/{name}");
        let created = self
            .fs
            .meta
            .mkdir(dirid, &name, 0o755, &hint)
            .await
            .map_err(map_err)?;
        Ok((created.ino, to_fattr3(&created)))
    }

    async fn remove(&self, dirid: fileid3, filename: &filename3) -> Result<(), nfsstat3> {
        let name = name_str(filename);
        let child = self.fs.meta.lookup(dirid, &name).await.map_err(map_err)?;
        let hint = format!("ino:{dirid}/{name}");
        if child.kind == InodeKind::Dir {
            self.fs
                .meta
                .rmdir(dirid, &name, &hint)
                .await
                .map_err(map_err)
        } else {
            self.fs
                .meta
                .unlink(dirid, &name, &hint)
                .await
                .map_err(map_err)
        }
    }

    async fn rename(
        &self,
        from_dirid: fileid3,
        from_filename: &filename3,
        to_dirid: fileid3,
        to_filename: &filename3,
    ) -> Result<(), nfsstat3> {
        let from = name_str(from_filename);
        let to = name_str(to_filename);
        let hint = format!("ino:{to_dirid}/{to}");
        self.fs
            .meta
            .rename(from_dirid, &from, to_dirid, &to, &hint)
            .await
            .map_err(map_err)
    }

    async fn readdir(
        &self,
        dirid: fileid3,
        start_after: fileid3,
        max_entries: usize,
    ) -> Result<ReadDirResult, nfsstat3> {
        let mut entries = self.fs.meta.readdir(dirid).await.map_err(map_err)?;
        entries.sort_by_key(|e| e.ino);

        let start_idx = if start_after == 0 {
            0
        } else {
            entries
                .iter()
                .position(|e| e.ino == start_after)
                .map(|i| i + 1)
                .unwrap_or(entries.len())
        };

        let mut out = Vec::new();
        for e in entries.iter().skip(start_idx).take(max_entries) {
            if let Ok(a) = self.fs.meta.getattr(e.ino).await {
                out.push(NfsDirEntry {
                    fileid: e.ino,
                    name: e.name.as_bytes().to_vec().into(),
                    attr: to_fattr3(&a),
                });
            }
        }
        let end = start_idx + out.len() >= entries.len();
        Ok(ReadDirResult { entries: out, end })
    }

    async fn symlink(
        &self,
        dirid: fileid3,
        linkname: &filename3,
        symlink: &nfspath3,
        _attr: &sattr3,
    ) -> Result<(fileid3, fattr3), nfsstat3> {
        let name = name_str(linkname);
        let target = String::from_utf8_lossy(symlink.as_ref()).to_string();
        let created = self
            .fs
            .meta
            .symlink(dirid, &name, &target)
            .await
            .map_err(map_err)?;
        Ok((created.ino, to_fattr3(&created)))
    }

    async fn readlink(&self, id: fileid3) -> Result<nfspath3, nfsstat3> {
        let attr = self.fs.meta.getattr(id).await.map_err(map_err)?;
        match attr.symlink_target {
            Some(t) => Ok(t.into_bytes().into()),
            None => Err(nfsstat3::NFS3ERR_INVAL),
        }
    }
}
