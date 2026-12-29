use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;

use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use slabfs::fs_core::SlabFsCore;
use slabfs::slab::SlabConfig;
use slabfs::wlog::LsvdWriteLog;
use tempfile::TempDir;

#[tokio::test]
async fn lsvd_write_log_overlay_and_prefix_consistent_crash_recovery() {
    let tmp = TempDir::new().unwrap();
    let obj_dir = tmp.path().join("obj");
    let wlog_dir = tmp.path().join("wlog");
    std::fs::create_dir_all(&obj_dir).unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir).unwrap());

    // 1. Seed a file, flush metadata, then append 3 uncommitted writes to the NVMe write-back log.
    let ino = {
        let wlog = Arc::new(LsvdWriteLog::open(&wlog_dir).unwrap());
        let fs = SlabFsCore::open(store.clone(), "meta", SlabConfig::default(), None)
            .await
            .unwrap()
            .with_write_log(wlog.clone());
        fs.mkdir_p("/db", 0o755).await.unwrap();
        let attr = fs.write_file_path("/db/page.bin", b"0123456789abcdef").await.unwrap();
        fs.flush().await.unwrap();

        fs.write_inode_logged(attr.ino, 4, b"AAAA", false, "/db/page.bin")
            .await
            .unwrap();
        fs.write_inode_logged(attr.ino, 12, b"BBBB", false, "/db/page.bin")
            .await
            .unwrap();
        fs.write_inode_logged(attr.ino, 16, b"TAIL", false, "/db/page.bin")
            .await
            .unwrap();
        wlog.sync_local().unwrap();

        // Reads immediately see all 3 uncommitted writes through the write-cache overlay.
        assert_eq!(
            fs.read_file_path("/db/page.bin").await.unwrap(),
            b"0123AAAA89abBBBBTAIL"
        );
        // Simulate sudden process crash: drop without calling sync_write_log or close().
        let ino = attr.ino;
        // Close SlateDB metadata handle only (simulating clean SlateDB + un-flushed local NVMe log).
        fs.meta.close().await.unwrap();
        ino
    };

    // 2. Append a torn/corrupt partial record to the end of wlog.bin.
    let garbage = b"LSV1\x01\x00\x00\x00corrupted-torn-tail-bytes";
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(wlog_dir.join("wlog.bin"))
            .unwrap();
        f.write_all(garbage).unwrap();
        f.sync_data().unwrap();
    }

    // 3. Reopen: LsvdWriteLog must validate the prefix, truncate the torn tail, and replay 3 records.
    let wlog2 = Arc::new(LsvdWriteLog::open(&wlog_dir).unwrap());
    let st = wlog2.stats();
    assert_eq!(st.recovered_records, 3);
    assert_eq!(st.truncated_tail_bytes, garbage.len() as u64);

    let fs2 = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .unwrap()
        .with_write_log(wlog2);
    let replayed = fs2.recover_write_log().await.unwrap();
    assert_eq!(replayed, 3);
    assert_eq!(
        fs2.read_inode(ino, 0, 64).await.unwrap(),
        b"0123AAAA89abBBBBTAIL"
    );
    fs2.close().await.unwrap();
}

#[tokio::test]
async fn lsvd_group_commit_coalesces_concurrent_writers() {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(InMemory::new());
    let wlog = Arc::new(LsvdWriteLog::open(&tmp.path().join("wlog")).unwrap());
    let fs = Arc::new(
        SlabFsCore::open(store, "meta", SlabConfig::default(), None)
            .await
            .unwrap()
            .with_write_log(wlog.clone()),
    );

    fs.mkdir_p("/conc", 0o755).await.unwrap();
    let mut targets = Vec::new();
    for i in 0..16 {
        let path = format!("/conc/f_{i}.txt");
        let attr = fs.write_file_path(&path, b"seed").await.unwrap();
        targets.push((attr.ino, path, format!("payload-from-writer-{i:02}")));
    }
    fs.flush().await.unwrap();

    // Launch 16 concurrent writers that append and call sync_write_log(seq).
    let mut handles = Vec::new();
    for (ino, path, payload) in targets.clone() {
        let fs_c = fs.clone();
        handles.push(tokio::spawn(async move {
            let seq = fs_c
                .write_inode_logged(ino, 0, payload.as_bytes(), true, &path)
                .await
                .unwrap();
            fs_c.sync_write_log(seq).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Every writer's payload must be durably committed and readable.
    for (_, path, payload) in &targets {
        assert_eq!(fs.read_file_path(path).await.unwrap(), payload.as_bytes());
    }

    let st = wlog.stats();
    assert_eq!(st.dirty_inodes, 0);
    assert!(
        st.group_commits >= 1 && st.group_commits < 16,
        "expected 16 concurrent synced writers to coalesce into < 16 group commits, got {st:?}"
    );
}
