# AGENTS.md — slabfs

Tier: **Tool** (systems-level storage and search runtime).
Build order: **Feature complete → Benchmark → Optimise**.

## Verification budget

- Build the whole batch before running tests, evals, or diagnostics; no intermediate test runs between edits.
- Run only checks covering the changed batch; never repeat an unchanged suite.
- Put all generated test/eval data in one temp directory (≤ 5,000 files, ≤ 500 MB), preferring one aggregate file, and delete on success, failure, or interrupt.
- One diagnostic batch per failure naming 2–4 hypotheses; no second batch without a new hypothesis.
- No new process tooling until the feature it gates exists.
- Log any artifact > 50 MB or > 1,000 files in `plan/disk-footprint.md`.

## Systems-level rules

- Reach feature parity on the approved POSIX + search scope matrix first; record a benchmark against local NVMe, `s3fs-fuse`, and `mountpoint-s3` without tuning before any optimization pass.
- Keep foreground FUSE/VFS writes strictly decoupled from search indexing (async WAL/manifest tailing only).
- Never couple `slabfs` to an external database for metadata: use `SlateDB` + object-store conditional writes (`If-None-Match`).
