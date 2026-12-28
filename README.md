# slabfs

Object-storage-backed POSIX filesystem in Rust over S3, Cloudflare R2, and MinIO, combining `FastCDC` + `BLAKE3` content-addressed slab packing, `SlateDB` conditional-write metadata, hybrid RAM/NVMe caching, and asynchronous `Tantivy` + `tree-sitter` hybrid search.

Tier: **Tool** (systems-level storage and search runtime; Apache-2.0).

## Install

TODO — release binaries and `cargo install` instructions will land after Batch A + B compile and pass `pjdfstest`.

```bash
git clone https://github.com/NakliTechie/slabfs.git
cd slabfs
cargo build --release
```

## Context

Built as a working, benchmarked proof-of-work implementing the core primitives of a modern object-storage-backed distributed filesystem for AI and developer workloads (`npm install`, `cargo build`, and live semantic/lexical search without degrading foreground build I/O):

- **Data layout:** `FastCDC` (`fastcdc-rs`) + `BLAKE3` content-defined chunking packed into multi-MB immutable slabs (`zstd`/`lz4`) on S3/R2/MinIO via `object_store` / `Apache OpenDAL`.
- **Metadata & consistency:** `SlateDB` object-native LSM backed by `If-None-Match` conditional writes (zero external database) for atomic manifests, writer fencing, and extent-to-chunk indirection.
- **Transport & caching:** Async FUSE (`rfuse3` / `fuser`) with `writeback_cache` + local RAM/NVMe read-writeback staging (`foyer`).
- **Decoupled live search:** Asynchronous WAL/manifest tailer indexing changed files into `Tantivy` (custom code/n-gram tokenizer) + AST-aware `tree-sitter` vector chunks deduplicated by `BLAKE3` hash, combined via Reciprocal Rank Fusion (`RRF`), excluding generated trees (`node_modules/`, `target/`).

## Benchmarks (planned)

- `pjdfstest` POSIX compliance matrix.
- Wall-clock `npm install` and `cargo build` vs. local NVMe, `s3fs-fuse`, and `mountpoint-s3`.
- Live hybrid search p95 query latency while `npm install` runs in the foreground.

## License

Apache-2.0.
