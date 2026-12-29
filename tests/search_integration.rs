use std::sync::Arc;

use object_store::memory::InMemory;
use slabfs::fs_core::SlabFsCore;
use slabfs::search::{HybridSearchEngine, is_excluded_path};
use slabfs::slab::SlabConfig;
use tempfile::TempDir;

#[tokio::test]
async fn async_wal_indexing_ast_dedup_exclusions_and_delete_tombstones() {
    assert!(is_excluded_path("/app/node_modules/react/index.js"));
    assert!(is_excluded_path("/app/target/debug/slabfs"));
    assert!(!is_excluded_path("/app/src/slab.rs"));

    let tmp = TempDir::new().unwrap();
    let store = Arc::new(InMemory::new());
    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .unwrap();

    fs.mkdir_p("/repo/src", 0o755).await.unwrap();
    fs.mkdir_p("/repo/node_modules/pkg", 0o755).await.unwrap();

    let rust_src = r#"
pub struct SlabCompactor {
    pub target_bytes: usize,
}

pub fn compact_cold_slabs(min_ratio: f64) -> usize {
    if min_ratio > 0.5 { 42 } else { 0 }
}
"#;
    let js_src = r#"
export function verifyConditionalWrite(etag, expected) {
    return etag === expected;
}
"#;

    fs.write_file_path("/repo/src/compactor.rs", rust_src.as_bytes())
        .await
        .unwrap();
    // Write a copy of the exact same Rust function in another file to test AST embedding dedup
    fs.write_file_path("/repo/src/compactor_copy.rs", rust_src.as_bytes())
        .await
        .unwrap();
    fs.write_file_path("/repo/src/client.js", js_src.as_bytes())
        .await
        .unwrap();
    // Excluded dependency file should never enter the search index
    fs.write_file_path(
        "/repo/node_modules/pkg/index.js",
        b"function compact_cold_slabs() { return 'noise'; }",
    )
    .await
    .unwrap();

    let engine = HybridSearchEngine::open_in_dir(tmp.path().join("idx").as_path()).unwrap();
    let consumed = engine.sync_wal_once(&fs, 100).await.unwrap();
    assert!(consumed >= 4);

    let st = engine.stats();
    assert_eq!(st.files_indexed, 3);
    assert_eq!(st.files_skipped_excluded, 1);
    assert!(
        st.embedding_dedup_hits >= 2,
        "identical AST chunks across compactor.rs and compactor_copy.rs must deduplicate embeddings: {st:?}"
    );

    // Hybrid search finds Rust symbol via both BM25 and AST vector RRF
    let hits = engine.search_hybrid("compact_cold_slabs", 5).unwrap();
    assert!(!hits.is_empty());
    assert!(hits.iter().all(|h| !h.path.contains("node_modules")));
    assert!(hits[0].bm25_rank.is_some() && hits[0].vec_rank.is_some());

    // Delete compactor_copy.rs and verify tombstone removes it from search results
    let src_dir = fs.resolve_path("/repo/src").await.unwrap();
    fs.meta
        .unlink(src_dir.ino, "compactor_copy.rs", "/repo/src/compactor_copy.rs")
        .await
        .unwrap();
    engine.sync_wal_once(&fs, 100).await.unwrap();

    let hits_after = engine.search_hybrid("compact_cold_slabs", 5).unwrap();
    assert!(
        hits_after.iter().all(|h| h.path != "/repo/src/compactor_copy.rs"),
        "deleted file must be removed from search results: {hits_after:?}"
    );
}

#[tokio::test]
async fn rename_overwrite_and_rename_into_excluded_dir_clean_index() {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(InMemory::new());
    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), None)
        .await
        .unwrap();

    fs.mkdir_p("/repo/src", 0o755).await.unwrap();
    fs.mkdir_p("/repo/node_modules", 0o755).await.unwrap();

    fs.write_file_path(
        "/repo/src/alpha.rs",
        b"pub fn quartz_handler() -> u32 { 1 }",
    )
    .await
    .unwrap();
    let beta_attr = fs
        .write_file_path(
            "/repo/src/beta.rs",
            b"pub fn xylophone_legacy() -> u32 { 2 }",
        )
        .await
        .unwrap();

    let engine = HybridSearchEngine::open_in_dir(tmp.path().join("idx2").as_path()).unwrap();
    engine.sync_wal_once(&fs, 100).await.unwrap();
    let before = engine.search_hybrid("xylophone", 5).unwrap();
    assert!(before.iter().any(|h| h.ino == beta_attr.ino));

    // Overwrite beta.rs by renaming alpha.rs over it: overwritten beta inode must leave the index.
    let src_dir = fs.resolve_path("/repo/src").await.unwrap();
    fs.meta
        .rename(src_dir.ino, "alpha.rs", src_dir.ino, "beta.rs", "/repo/src/beta.rs")
        .await
        .unwrap();
    engine.sync_wal_once(&fs, 100).await.unwrap();
    let after_overwrite = engine.search_hybrid("xylophone", 5).unwrap();
    assert!(
        after_overwrite.iter().all(|h| h.ino != beta_attr.ino),
        "overwritten destination inode must be removed from search index: {after_overwrite:?}"
    );
    let alpha_hits = engine.search_hybrid("quartz", 5).unwrap();
    assert_eq!(alpha_hits.len(), 1);
    assert_eq!(alpha_hits[0].path, "/repo/src/beta.rs");

    // Rename beta.rs into excluded node_modules/: it must be de-indexed immediately.
    let nm_dir = fs.resolve_path("/repo/node_modules").await.unwrap();
    fs.meta
        .rename(
            src_dir.ino,
            "beta.rs",
            nm_dir.ino,
            "beta.rs",
            "/repo/node_modules/beta.rs",
        )
        .await
        .unwrap();
    engine.sync_wal_once(&fs, 100).await.unwrap();
    assert!(
        engine.search_hybrid("quartz", 5).unwrap().is_empty(),
        "file renamed into excluded path must be removed from search index"
    );
}
