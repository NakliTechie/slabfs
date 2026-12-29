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
