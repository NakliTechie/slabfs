<div align="center">

# slabfs

**Store a POSIX workspace directly on S3, Cloudflare R2, or MinIO with content-addressed slabs, zero external database, and async hybrid code search.**

One Rust binary runs on macOS and Linux with your own bucket, no managed server, and no telemetry.

![License](https://img.shields.io/badge/license-Apache--2.0-0f766e?style=flat-square)
![Binary](https://img.shields.io/badge/binary-one%20Rust%20CLI-0f766e?style=flat-square)
![Database](https://img.shields.io/badge/external%20DB-none-0f766e?style=flat-square)
![Telemetry](https://img.shields.io/badge/telemetry-none-0f766e?style=flat-square)

![slabfs social card: Object-storage POSIX filesystem with FastCDC slabs, SlateDB metadata, LSVD write log, and async hybrid search](marketing/social.png)

</div>

## Install

| Target | Command |
|---|---|
| From source (Rust 1.85+) | `git clone https://github.com/NakliTechie/slabfs.git && cd slabfs && cargo build --release` |
| Local benchmark (no bucket needed) | `cargo run --release -- bench --packages 300` |

Point `slabfs mount` at a local directory or an `s3://`, `r2://`, or `gs://` bucket URL to expose a user-space NFSv3 filesystem without kernel extensions or `macFUSE`:

```bash
slabfs mount --store s3://my-bucket/workspace --endpoint http://127.0.0.1:9000 --allow-http --cache-dir /tmp/slabfs-nvme --port 12049
```

Your data stays in your bucket and local NVMe cache with no config file and no account.

## Why

You run coding agents or build tools against cloud buckets and hit two walls: every tiny file in `node_modules/` turns into a separate object-store PUT, and indexing code synchronously stalls foreground writes. `slabfs` splits file data with `FastCDC` (v2020 Gearhash), deduplicates chunks by `BLAKE3`, compresses them with `zstd` into multi-MB immutable slabs, and stores POSIX metadata directly on object storage using `SlateDB` conditional writes. Random writes append sequentially to an LSVD-style local NVMe write-back log (`wlog.bin`) with prefix-consistent crash recovery and multi-writer group commit, while a decoupled `Tantivy` + `tree-sitter` indexer tails the metadata WAL off the write path.

Current limits: background slab garbage collection is not built yet, and live macOS `mount_nfs` directory RPCs currently stall in the macOS kernel client against `nfsserve 0.11.0` (unit-tested NFSv3 trait parity and live S3 SigV4 HTTP roundtrips pass).

## Results

![slabfs benchmark chart: 900 to 1 object PUTs, 12.75x space reduction, 0.69 ms warm read, and 16-writer LSVD group commit](marketing/results.svg)

Object-store PUTs drop from `900` to `1` (`12.75×` space reduction) on a 300-package `npm` tree, warm reads drop to `0.6 ms` (`16.4×` faster than `std::fs`), async hybrid search answers at `p95 = 0.046 ms` while skipping `900/900` dependency files, and 16 concurrent LSVD writers scale durable synced writes from `200.1/s` to `1,929.8/s` (`9.6×`).

Reproduce with `cargo run --release -- bench --packages 300 --out marketing/bench-results.json && python3 scripts/render_results_chart.py` ([raw JSON](marketing/bench-results.json)).

## Cloud buckets and local S3 gateways

Pass `--store` as a local path, `file://`, `s3://bucket[/prefix]`, `r2://bucket[/prefix]`, or `gs://bucket[/prefix]`. Set standard `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION` variables (plus `R2_ENDPOINT` or `CLOUDFLARE_ACCOUNT_ID` for Cloudflare R2, or `--endpoint` and `--allow-http` for local gateways such as `versitygw`).

## Commands

```bash
slabfs info                                                      # Print version and storage/search summary
slabfs manifest                                                  # Emit machine-readable JSON CLI manifest
slabfs mount --store <path|url> [--cache-dir <dir>] [--port 12049]  # Serve POSIX filesystem over NFSv3
slabfs search --store <path|url> --index-dir <dir> --query <q>   # Sync WAL and run BM25 + AST vector RRF query
slabfs bench [--packages 300] [--out <file.json>]                # Run storm, search, and 5 LSVD benchmarks
```

Agent tooling can discover every safe command and person-only guard (`purge-bucket`) from `slabfs manifest`.

## Verify it yourself

```bash
cargo clippy --all-targets -- -D warnings
cargo test
```

The suite verifies `FastCDC` deduplication and byte-range reads, POSIX extent splicing, `SlateDB` persistence across reopen, `HybridChunkCache` L1/L2 eviction and `BLAKE3` verification, `LsvdWriteLog` torn-tail crash recovery and 16-writer group commit, NFSv3 trait parity, and WAL-tailing `Tantivy` + `tree-sitter` `RRF` search (including rename-overwrite and excluded-directory cleanup). A live S3 roundtrip test (`live_s3_roundtrip_slabs_slatedb_and_reopen`) is marked `#[ignore]` and verified against `versitygw 1.12.0` over S3 SigV4 HTTP.

## License

Apache-2.0 ([LICENSE](LICENSE)) · [raw benchmark data](marketing/bench-results.json) · [chart script](scripts/render_results_chart.py)
