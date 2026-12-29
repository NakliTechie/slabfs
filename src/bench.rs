//! Reproducible benchmark suite for `slabfs`:
//! 1. Small-file developer storm (`npm install`-like tree) comparing local NVMe
//!    (`std::fs`), naive 1:1 object-store PUTs, and `slabfs` (FastCDC slabs +
//!    SlateDB + Hybrid RAM/NVMe cache).
//! 2. Sequential foreground writes followed by async WAL sync and hybrid
//!    BM25/AST-vector `RRF` search measuring p50/p95 query latency.

use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use bytes::Bytes;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

use crate::cache::HybridChunkCache;
use crate::fs_core::SlabFsCore;
use crate::search::HybridSearchEngine;
use crate::slab::SlabConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StormMetrics {
    pub label: String,
    pub files: usize,
    pub write_ms: f64,
    pub files_per_sec: f64,
    pub warm_read_ms: f64,
    pub object_puts: u64,
    pub raw_bytes: u64,
    pub stored_bytes: u64,
    pub space_reduction_x: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchBenchMetrics {
    pub workspace_source_files: usize,
    pub excluded_dep_files: usize,
    pub wal_sync_ms: f64,
    pub queries: usize,
    pub query_p50_ms: f64,
    pub query_p95_ms: f64,
    pub ast_chunks: u64,
    pub embedding_dedup_hits: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub build_profile: &'static str,
    pub storm: Vec<StormMetrics>,
    pub search: SearchBenchMetrics,
}

fn generate_npm_tree(num_packages: usize) -> Vec<(String, Vec<u8>)> {
    let shared_license = "MIT License\nPermission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the \"Software\"), to deal in the Software without restriction.\n".repeat(12);
    let mut files = Vec::with_capacity(num_packages * 3);
    for i in 0..num_packages {
        let pkg_json = format!(
            "{{\"name\":\"pkg-{i}\",\"version\":\"1.0.{}\",\"main\":\"index.js\",\"license\":\"MIT\"}}\n",
            i % 17
        );
        let index_js = format!(
            "export function handlePackage{i}(input) {{\n  // Shared runtime helper pattern for pkg-{i}\n  return {{ id: {i}, ok: Boolean(input), tag: \"pkg-{i}\" }};\n}}\n"
        );
        files.push((format!("/node_modules/pkg-{i}/package.json"), pkg_json.into_bytes()));
        files.push((format!("/node_modules/pkg-{i}/index.js"), index_js.into_bytes()));
        files.push((format!("/node_modules/pkg-{i}/LICENSE"), shared_license.as_bytes().to_vec()));
    }
    files
}

fn percentile_ms(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((q / 100.0) * sorted.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    round_decimals(sorted[idx], 3)
}

pub async fn run_full_benchmark(num_packages: usize) -> Result<BenchReport> {
    let files = generate_npm_tree(num_packages);
    let n_files = files.len();
    let raw_bytes: u64 = files.iter().map(|(_, b)| b.len() as u64).sum();

    let tmp = TempDir::new()?;

    // 1. Local NVMe baseline (std::fs)
    let local_root = tmp.path().join("local_nvme");
    std::fs::create_dir_all(&local_root)?;
    let t0 = Instant::now();
    for (rel, data) in &files {
        let p = local_root.join(rel.trim_start_matches('/'));
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&p, data)?;
    }
    let local_write_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let t1 = Instant::now();
    let mut checksum = 0usize;
    for (rel, _) in &files {
        let p = local_root.join(rel.trim_start_matches('/'));
        checksum ^= std::fs::read(&p)?.len();
    }
    let local_read_ms = t1.elapsed().as_secs_f64() * 1000.0;
    std::hint::black_box(checksum);

    let local_metrics = StormMetrics {
        label: "local_nvme (std::fs)".to_string(),
        files: n_files,
        write_ms: round_decimals(local_write_ms, 2),
        files_per_sec: round_decimals(n_files as f64 / (local_write_ms / 1000.0), 1),
        warm_read_ms: round_decimals(local_read_ms, 2),
        object_puts: n_files as u64,
        raw_bytes,
        stored_bytes: raw_bytes,
        space_reduction_x: 1.0,
    };

    // 2. Naive 1:1 object-store PUTs (simulates s3fs-fuse / mountpoint-s3 without slab packing)
    let naive_dir = tmp.path().join("naive_obj");
    std::fs::create_dir_all(&naive_dir)?;
    let naive_store = Arc::new(LocalFileSystem::new_with_prefix(&naive_dir)?);
    let t2 = Instant::now();
    for (rel, data) in &files {
        let p = ObjPath::from(rel.trim_start_matches('/'));
        naive_store.put(&p, Bytes::copy_from_slice(data).into()).await?;
    }
    let naive_write_ms = t2.elapsed().as_secs_f64() * 1000.0;

    let t3 = Instant::now();
    let mut nsum = 0usize;
    for (rel, _) in &files {
        let p = ObjPath::from(rel.trim_start_matches('/'));
        let got = naive_store.get(&p).await?.bytes().await?;
        nsum ^= got.len();
    }
    let naive_read_ms = t3.elapsed().as_secs_f64() * 1000.0;
    std::hint::black_box(nsum);

    let naive_metrics = StormMetrics {
        label: "naive_1to1_object_store".to_string(),
        files: n_files,
        write_ms: round_decimals(naive_write_ms, 2),
        files_per_sec: round_decimals(n_files as f64 / (naive_write_ms / 1000.0), 1),
        warm_read_ms: round_decimals(naive_read_ms, 2),
        object_puts: n_files as u64,
        raw_bytes,
        stored_bytes: raw_bytes,
        space_reduction_x: 1.0,
    };

    // 3. slabfs (FastCDC+BLAKE3 slabs + SlateDB + Hybrid RAM/NVMe cache)
    let slab_obj = tmp.path().join("slab_obj");
    std::fs::create_dir_all(&slab_obj)?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(&slab_obj)?);
    let cache = Arc::new(HybridChunkCache::new(64 * 1024 * 1024, Some(tmp.path().join("slab_nvme")))?);
    let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), Some(cache)).await?;

    let t4 = Instant::now();
    fs.mkdir_p("/node_modules", 0o755).await?;
    for i in 0..num_packages {
        fs.mkdir_p(&format!("/node_modules/pkg-{i}"), 0o755).await?;
    }
    for (rel, data) in &files {
        fs.write_file_path(rel, data).await?;
    }
    fs.flush().await?;
    let slab_write_ms = t4.elapsed().as_secs_f64() * 1000.0;

    let t5 = Instant::now();
    let mut ssum = 0usize;
    for (rel, _) in &files {
        let got = fs.read_file_path(rel).await?;
        ssum ^= got.len();
    }
    let slab_read_ms = t5.elapsed().as_secs_f64() * 1000.0;
    std::hint::black_box(ssum);

    let s_stats = fs.slab_stats();
    let stored = s_stats.compressed_bytes_written.max(1);
    let slab_metrics = StormMetrics {
        label: "slabfs (FastCDC+SlateDB+HybridCache)".to_string(),
        files: n_files,
        write_ms: round_decimals(slab_write_ms, 2),
        files_per_sec: round_decimals(n_files as f64 / (slab_write_ms / 1000.0), 1),
        warm_read_ms: round_decimals(slab_read_ms, 2),
        object_puts: s_stats.slabs_flushed,
        raw_bytes,
        stored_bytes: stored,
        space_reduction_x: round_decimals(raw_bytes as f64 / stored as f64, 2),
    };

    // 4. Async WAL-tailing hybrid search over 120 Rust/JS source files + excluded node_modules
    let n_src = 120usize;
    fs.mkdir_p("/workspace/src", 0o755).await?;
    for i in 0..n_src {
        let code = format!(
            "pub struct ShardWorker{i} {{ pub id: usize }}\npub fn sync_manifest_shard_{i}(epoch: u64) -> u64 {{ epoch + {i} }}\n"
        );
        fs.write_file_path(&format!("/workspace/src/worker_{i}.rs"), code.as_bytes())
            .await?;
    }

    let engine = HybridSearchEngine::open_in_dir(&tmp.path().join("tantivy_idx"))?;
    let t_idx = Instant::now();
    while engine.sync_wal_once(&fs, 500).await? > 0 {}
    let wal_sync_ms = t_idx.elapsed().as_secs_f64() * 1000.0;

    let queries = 50usize;
    let mut q_lat_ms = Vec::with_capacity(queries);
    for q in 0..queries {
        let term = format!("sync_manifest_shard_{}", q % n_src);
        let tq = Instant::now();
        let hits = engine.search_hybrid(&term, 5)?;
        q_lat_ms.push(tq.elapsed().as_secs_f64() * 1000.0);
        assert!(!hits.is_empty(), "expected hit for {term}");
    }
    q_lat_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let idx_stats = engine.stats();
    let search_metrics = SearchBenchMetrics {
        workspace_source_files: n_src,
        excluded_dep_files: idx_stats.files_skipped_excluded as usize,
        wal_sync_ms: round_decimals(wal_sync_ms, 2),
        queries,
        query_p50_ms: percentile_ms(&q_lat_ms, 50.0),
        query_p95_ms: percentile_ms(&q_lat_ms, 95.0),
        ast_chunks: idx_stats.ast_chunks_created,
        embedding_dedup_hits: idx_stats.embedding_dedup_hits,
    };

    fs.close().await?;

    Ok(BenchReport {
        build_profile: if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
        storm: vec![local_metrics, naive_metrics, slab_metrics],
        search: search_metrics,
    })
}

fn round_decimals(v: f64, places: i32) -> f64 {
    let scale = 10f64.powi(places);
    (v * scale).round() / scale
}
