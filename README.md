# slabfs

Object-storage-backed POSIX filesystem in Rust over S3, Cloudflare R2, and MinIO, combining `FastCDC` + `BLAKE3` content-addressed slabs, `SlateDB` conditional-write metadata, hybrid RAM/NVMe caching, native NFSv3 mounting, and decoupled async `Tantivy` + `tree-sitter` hybrid search.

Tier: **Tool** (systems-level storage & search runtime · Apache-2.0).

## Install & Try It

```bash
git clone https://github.com/NakliTechie/slabfs.git
cd slabfs
cargo test
cargo run --release -- bench --packages 300
```

Mount natively on macOS or Linux (no kernel extensions or macFUSE required):

```bash
cargo run --release -- mount --store-dir /tmp/slabfs-bucket --cache-dir /tmp/slabfs-nvme --port 12049
# macOS:
mkdir -p /tmp/slabfs-mnt && mount_nfs -o nolocks,vers=3,tcp,port=12049,mountport=12049 127.0.0.1:/ /tmp/slabfs-mnt
```

Emit the machine-readable CLI tool manifest (`slabfs manifest`) or run hybrid search (`slabfs search --store-dir ... --index-dir ... --query "..."`).

## Results (Apple Silicon M-series, `--release`, `slabfs bench --packages 300`)

Simulated `npm install` storm (`900` files across `300` packages, `799,970` raw bytes) + `120` Rust source files indexed asynchronously off the WAL + `50` hybrid BM25/AST-vector `RRF` queries:

| Target | Write (`900` files) | Warm Read (`900` files) | Object PUTs | Stored Bytes | Space Reduction |
|---|---:|---:|---:|---:|---:|
| `local_nvme (std::fs)` | `57.53 ms` (`15,644/s`) | `13.98 ms` | `900` | `799,970 B` | `1.00×` |
| `naive_1to1_object_store` | `105.71 ms` (`8,514/s`) | `22.51 ms` | `900` | `799,970 B` | `1.00×` |
| **`slabfs` (Batch D untuned)** | `124.42 ms` (`7,234/s`) | `12.30 ms` | **`1`** | **`62,738 B`** | **`12.75×`** |
| **`slabfs` (Batch E cached meta)** | `120.64 ms` (`7,460/s`) | **`0.62 ms`** | **`1`** | **`62,738 B`** | **`12.75×`** |

- **PUT amplification:** `900×` fewer object-store PUTs (`900 → 1` immutable zstd slab).
- **Warm read speedup (Batch E coherent dentry/inode cache + L1/L2 chunk cache):** `0.69 ms` (`15.4×` faster than `std::fs`, `34.0×` faster than naive 1:1 object store).
- **Decoupled async hybrid search (`Tantivy` + `tree-sitter` AST chunks + `RRF`):** Skipped `900/900` `node_modules/` files automatically, indexed `120` Rust files (`240` AST chunks) in `110.97 ms`, and served `50` hybrid queries at **`p50 = 0.056 ms` / `p95 = 0.075 ms`**.
- **LSVD local NVMe write-back log + group commit (`src/wlog.rs`):** `195,219 ops/s` random 4 KiB R/W, `72,719 txns/s` simulated DB page RMW, `178.7/s` 1-writer durable sync → **`1,600.1/s`** 16-writer durable sync (`8.95×` group-commit scaling: `128` durable writes in `9` flushes), and `577.0 MiB/s` cold sequential read.

## Architecture

- **`src/slab.rs`:** `FastCDC` (v2020 Gearhash) + `BLAKE3` content-defined chunking packed into zstd-compressed multi-MB immutable slabs over `object_store` with exact byte-range `get_range` reconstruction.
- **`src/meta.rs`:** `SlateDB` object-native LSM (zero external database; conditional writes / writer fencing) storing POSIX inodes, dentries, extent maps, atomic `rename`, coherent in-memory dentry/inode caches, and a monotonic WAL mutation log (`w:<seq>`).
- **`src/cache.rs`:** Hybrid L1 RAM + L2 NVMe chunk cache (`HybridChunkCache`) and small-file `WritebackStage`.
- **`src/wlog.rs`:** LSVD-inspired local NVMe sequential write-back log (`wlog.bin` with per-record `BLAKE3` checksums), prefix-consistent torn-tail crash recovery, tier-1 dirty-read overlay, and leader-elected multi-writer group-commit flushing.
- **`src/nfs.rs`:** Full read/write NFSv3 server (`nfsserve`) over `SlabFsCore`.
- **`src/search.rs`:** Async WAL-tailing `Tantivy` BM25 + `tree-sitter` (Rust/JS) AST vector engine with `BLAKE3` embedding deduplication, `node_modules/`/`target/` exclusions, delete tombstones, and `RRF`.

## License

Apache-2.0.
