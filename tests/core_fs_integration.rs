use std::sync::Arc;

use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use slabfs::fs_core::SlabFsCore;
use slabfs::meta::{InodeKind, MetaError, MutationKind, ROOT_INO};
use slabfs::slab::SlabConfig;
use tempfile::TempDir;

#[tokio::test]
async fn fastcdc_dedup_and_range_reads() {
    let store = Arc::new(InMemory::new());
    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .expect("open");

    // Create a 200 KiB deterministic buffer with varied structure
    let mut base = vec![0u8; 200 * 1024];
    for (i, b) in base.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(31) ^ (i >> 5)) & 0xff) as u8;
    }

    fs.mkdir_p("/src", 0o755).await.unwrap();
    fs.write_file_path("/src/a.bin", &base).await.unwrap();

    // Prepend 777 bytes (a shift that defeats fixed-size chunking, but FastCDC deduplicates!)
    let mut shifted = vec![0xABu8; 777];
    shifted.extend_from_slice(&base);
    fs.write_file_path("/src/b.bin", &shifted).await.unwrap();
    fs.flush().await.unwrap();

    let stats = fs.slab_stats();
    assert!(
        stats.dedup_hits > 0,
        "FastCDC should deduplicate shifted payload, stats={stats:?}"
    );
    assert!(
        stats.unique_raw_bytes < stats.raw_bytes_ingested * 65 / 100,
        "expected strong dedup ratio on shifted 200 KiB file, stats={stats:?}"
    );

    // Verify exact full read and mid-file byte-range read
    let read_b = fs.read_file_path("/src/b.bin").await.unwrap();
    assert_eq!(read_b, shifted);

    let b_attr = fs.resolve_path("/src/b.bin").await.unwrap();
    let slice = fs.read_inode(b_attr.ino, 50_000, 12_345).await.unwrap();
    assert_eq!(slice, &shifted[50_000..62_345]);
}

#[tokio::test]
async fn posix_metadata_random_overwrite_truncate_and_wal() {
    let store = Arc::new(InMemory::new());
    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .expect("open");

    let dir = fs.mkdir_p("/pkg/node_modules", 0o755).await.unwrap();
    assert_eq!(dir.kind, InodeKind::Dir);

    let f = fs
        .write_file_path("/pkg/node_modules/index.js", b"0123456789abcdef")
        .await
        .unwrap();
    assert_eq!(f.size, 16);

    // Random-offset overwrite in the middle
    fs.write_inode(f.ino, 4, b"XXXX", false, "/pkg/node_modules/index.js")
        .await
        .unwrap();
    assert_eq!(
        fs.read_file_path("/pkg/node_modules/index.js").await.unwrap(),
        b"0123XXXX89abcdef"
    );

    // Truncate shrink and zero-extend
    fs.truncate_inode(f.ino, 8, "/pkg/node_modules/index.js")
        .await
        .unwrap();
    assert_eq!(
        fs.read_file_path("/pkg/node_modules/index.js").await.unwrap(),
        b"0123XXXX"
    );
    fs.truncate_inode(f.ino, 12, "/pkg/node_modules/index.js")
        .await
        .unwrap();
    assert_eq!(
        fs.read_file_path("/pkg/node_modules/index.js").await.unwrap(),
        b"0123XXXX\0\0\0\0"
    );

    // Atomic rename + symlink + non-empty rmdir rejection
    let pkg = fs.resolve_path("/pkg").await.unwrap();
    let nm = fs.resolve_path("/pkg/node_modules").await.unwrap();
    fs.meta
        .rename(nm.ino, "index.js", pkg.ino, "moved.js", "/pkg/moved.js")
        .await
        .unwrap();
    assert!(matches!(
        fs.resolve_path("/pkg/node_modules/index.js").await,
        Err(MetaError::NotFound)
    ));
    assert_eq!(
        fs.read_file_path("/pkg/moved.js").await.unwrap(),
        b"0123XXXX\0\0\0\0"
    );

    let link = fs.meta.symlink(pkg.ino, "cur", "moved.js").await.unwrap();
    assert_eq!(link.symlink_target.as_deref(), Some("moved.js"));

    // Non-empty rmdir must fail
    assert!(matches!(
        fs.meta.rmdir(ROOT_INO, "pkg", "/pkg").await,
        Err(MetaError::NotEmpty)
    ));

    // WAL mutation stream recorded PutFile and Rename events
    let events = fs.tail_wal(0, 100).await.unwrap();
    assert!(events.iter().any(|e| e.kind == MutationKind::PutFile));
    assert!(events.iter().any(|e| e.kind == MutationKind::Rename && e.path == "/pkg/moved.js"));
}

#[tokio::test]
async fn persistence_across_slatedb_reopen() {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(tmp.path()).unwrap());

    {
        let fs = SlabFsCore::open(store.clone(), "meta", SlabConfig::default(), None)
            .await
            .unwrap();
        fs.mkdir_p("/docs", 0o755).await.unwrap();
        fs.write_file_path("/docs/hello.txt", b"durable across restarts via SlateDB + slabs")
            .await
            .unwrap();
        fs.close().await.unwrap();
    }

    // Reopen fresh instance against the same local object store
    let fs2 = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .unwrap();
    let data = fs2.read_file_path("/docs/hello.txt").await.unwrap();
    assert_eq!(data, b"durable across restarts via SlateDB + slabs");
    fs2.close().await.unwrap();
}

#[test]
fn open_object_store_parses_local_and_cloud_urls() {
    let tmp = TempDir::new().unwrap();
    let local = slabfs::fs_core::open_object_store(tmp.path().to_str().unwrap(), None, false);
    assert!(local.is_ok(), "local path should open: {local:?}");

    let file_url = format!("file://{}", tmp.path().display());
    assert!(slabfs::fs_core::open_object_store(&file_url, None, false).is_ok());

    // S3 and R2 URLs build cleanly with explicit endpoint override
    assert!(
        slabfs::fs_core::open_object_store(
            "s3://test-bucket/my-prefix",
            Some("http://127.0.0.1:9000"),
            true,
        )
        .is_ok()
    );
    assert!(
        slabfs::fs_core::open_object_store(
            "r2://test-bucket/sub",
            Some("https://example.r2.cloudflarestorage.com"),
            false,
        )
        .is_ok()
    );

    // Empty bucket name is rejected
    assert!(slabfs::fs_core::open_object_store("s3://", None, false).is_err());
    assert!(slabfs::fs_core::open_object_store("", None, false).is_err());
}

#[tokio::test]
#[ignore = "requires live S3-compatible endpoint via SLABFS_TEST_S3_URL"]
async fn live_s3_roundtrip_slabs_slatedb_and_reopen() {
    let url = std::env::var("SLABFS_TEST_S3_URL").expect("set SLABFS_TEST_S3_URL");
    let endpoint = std::env::var("SLABFS_TEST_S3_ENDPOINT").ok();
    let allow_http = std::env::var("SLABFS_TEST_ALLOW_HTTP").ok().as_deref() == Some("1");

    let store = slabfs::fs_core::open_object_store(&url, endpoint.as_deref(), allow_http)
        .expect("open live S3 store");
    {
        let fs = SlabFsCore::open(store.clone(), "meta", SlabConfig::default(), None)
            .await
            .expect("open SlabFsCore on live S3");
        fs.mkdir_p("/src", 0o755).await.unwrap();
        fs.write_file_path(
            "/src/engine.rs",
            b"pub fn versity_s3_conditional_fence() -> &'static str { \"ok\" }\n",
        )
        .await
        .unwrap();
        fs.close().await.unwrap();
    }

    // Reopen fresh instance against the same live S3 bucket and verify persistence + range reads
    let fs2 = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .expect("reopen SlabFsCore on live S3");
    let data = fs2.read_file_path("/src/engine.rs").await.unwrap();
    assert!(std::str::from_utf8(&data).unwrap().contains("versity_s3_conditional_fence"));
    let stats = fs2.slab_stats();
    assert!(stats.range_reads >= 1, "expected S3 get_range read, stats={stats:?}");
    fs2.close().await.unwrap();
}
