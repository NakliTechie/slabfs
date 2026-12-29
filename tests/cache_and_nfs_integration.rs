use std::sync::Arc;

use nfsserve::nfs::{nfsstat3, sattr3, set_mode3, set_size3};
use nfsserve::tcp::NFSTcpListener;
use nfsserve::vfs::NFSFileSystem;
use object_store::local::LocalFileSystem;
use slabfs::cache::{HybridChunkCache, WritebackStage};
use slabfs::fs_core::SlabFsCore;
use slabfs::nfs::SlabNfs;
use slabfs::slab::{SlabConfig, SyncChunkCache};
use tempfile::TempDir;

#[tokio::test]
async fn hybrid_ram_and_nvme_cache_eviction_and_promotion() {
    let tmp = TempDir::new().unwrap();
    let obj_dir = tmp.path().join("obj");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
    // Tight 20 KiB RAM budget so chunks evict to L2 NVMe quickly
    let cache = Arc::new(
        HybridChunkCache::new(20 * 1024, Some(tmp.path().join("nvme_cache"))).unwrap(),
    );

    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), Some(cache.clone()))
        .await
        .unwrap();
    fs.mkdir_p("/data", 0o755).await.unwrap();

    let payload_a = vec![0x11u8; 16 * 1024];
    let payload_b = vec![0x22u8; 16 * 1024];
    fs.write_file_path("/data/a.bin", &payload_a).await.unwrap();
    fs.write_file_path("/data/b.bin", &payload_b).await.unwrap();
    fs.flush().await.unwrap();

    // Reading a.bin (evicted from 20 KiB L1 by b.bin) must hit L2 NVMe, not object store!
    let reads_before = fs.slab_stats().range_reads;
    let got_a = fs.read_file_path("/data/a.bin").await.unwrap();
    assert_eq!(got_a, payload_a);
    assert_eq!(fs.slab_stats().range_reads, reads_before);

    let st = cache.stats();
    assert!(st.nvme_writes >= 2, "expected chunks persisted to L2 NVMe: {st:?}");
    assert!(st.nvme_hits >= 1, "expected L2 NVMe hit after L1 eviction: {st:?}");
}

#[tokio::test]
async fn writeback_stage_coalesces_small_writes() {
    let stage = WritebackStage::new();
    for i in 0..50u64 {
        stage.stage_write(42, i * 64, &[i as u8; 64], "/build/out.o");
    }
    assert_eq!(stage.dirty_count(), 1);
    let (path, buf) = stage.take_dirty(42).unwrap();
    assert_eq!(path, "/build/out.o");
    assert_eq!(buf.len(), 50 * 64);
    assert_eq!(buf[0], 0);
    assert_eq!(buf[49 * 64], 49);
}

#[tokio::test]
async fn nfsv3_posix_parity_matrix_and_tcp_bind() {
    let tmp = TempDir::new().unwrap();
    let obj_dir = tmp.path().join("obj");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());
    let cache: Arc<dyn SyncChunkCache> = Arc::new(
        HybridChunkCache::new(16 * 1024 * 1024, Some(tmp.path().join("nvme"))).unwrap(),
    );
    let core = Arc::new(
        SlabFsCore::open(store, "meta", SlabConfig::default(), Some(cache))
            .await
            .unwrap(),
    );
    let nfs = SlabNfs::new(core.clone());

    let root = nfs.root_dir();
    let (dir_id, dir_attr) = nfs.mkdir(root, &b"proj".to_vec().into()).await.unwrap();
    assert_eq!(dir_attr.fileid, dir_id);

    // create_exclusive succeeds once, fails with NFS3ERR_EXIST on duplicate
    let f_id = nfs
        .create_exclusive(dir_id, &b"main.rs".to_vec().into())
        .await
        .unwrap();
    assert!(matches!(
        nfs.create_exclusive(dir_id, &b"main.rs".to_vec().into()).await,
        Err(nfsstat3::NFS3ERR_EXIST)
    ));

    // Write + random-offset overwrite + read + EOF check
    nfs.write(f_id, 0, b"fn main() { println!(\"hi\"); }")
        .await
        .unwrap();
    nfs.write(f_id, 22, b"YO").await.unwrap();
    let (bytes, eof) = nfs.read(f_id, 0, 1024).await.unwrap();
    assert!(eof);
    assert_eq!(bytes, b"fn main() { println!(\"YO\"); }");

    // setattr truncate + mode
    let sa = sattr3 {
        size: set_size3::size(9),
        mode: set_mode3::mode(0o600),
        ..Default::default()
    };
    let new_attr = nfs.setattr(f_id, sa).await.unwrap();
    assert_eq!(new_attr.size, 9);
    assert_eq!(new_attr.mode, 0o600);

    // symlink + readlink
    let (sym_id, _) = nfs
        .symlink(dir_id, &b"link.rs".to_vec().into(), &b"main.rs".to_vec().into(), &sattr3::default())
        .await
        .unwrap();
    let target = nfs.readlink(sym_id).await.unwrap();
    assert_eq!(target.as_ref(), b"main.rs");

    // atomic rename + readdir pagination
    nfs.rename(dir_id, &b"main.rs".to_vec().into(), dir_id, &b"app.rs".to_vec().into())
        .await
        .unwrap();
    let page1 = nfs.readdir(dir_id, 0, 1).await.unwrap();
    assert_eq!(page1.entries.len(), 1);
    assert!(!page1.end);
    let page2 = nfs.readdir(dir_id, page1.entries[0].fileid, 10).await.unwrap();
    assert_eq!(page2.entries.len(), 1);
    assert!(page2.end);

    // remove non-empty dir must fail with NFS3ERR_NOTEMPTY
    assert!(matches!(
        nfs.remove(root, &b"proj".to_vec().into()).await,
        Err(nfsstat3::NFS3ERR_NOTEMPTY)
    ));

    // Verify TCP NFSv3 server binds cleanly on an ephemeral port
    let _listener = NFSTcpListener::bind("127.0.0.1:0", nfs).await.unwrap();
}
