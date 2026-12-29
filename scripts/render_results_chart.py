#!/usr/bin/env python3
"""Generate marketing/results.svg from marketing/bench-results.json."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = json.loads((ROOT / "marketing" / "bench-results.json").read_text())

storm = DATA["storm"]
lsvd = DATA["lsvd"]
search = DATA["search"]

local_m, naive_m, slab_m = storm[0], storm[1], storm[2]

W, H = 960, 420
bg = "#f8fafc"
card = "#ffffff"
border = "#e2e8f0"
ink = "#0f172a"
muted = "#475569"
accent = "#0f766e"
accent_soft = "#ccfbf1"
bar_gray = "#94a3b8"
bar_dark = "#334155"

def bar_width(val, max_val, max_px=260):
    if max_val <= 0:
        return 2
    return max(4, round((val / max_val) * max_px, 1))

max_read = max(local_m["warm_read_ms"], naive_m["warm_read_ms"], slab_m["warm_read_ms"])
max_sync = max(lsvd["synced_1_writer_per_sec"], lsvd["synced_16_writers_per_sec"])

svg = f'''<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" aria-label="slabfs benchmark results: 900 to 1 object PUTs, 0.69 ms warm read, and 16-writer LSVD group commit">
  <style>
    text {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }}
    .title {{ font-size: 16px; font-weight: 700; fill: {ink}; }}
    .sub {{ font-size: 12px; fill: {muted}; }}
    .label {{ font-size: 12px; font-weight: 600; fill: {ink}; }}
    .val {{ font-size: 12px; font-weight: 700; fill: {ink}; }}
    .val-accent {{ font-size: 12px; font-weight: 700; fill: {accent}; }}
    .kpi {{ font-size: 24px; font-weight: 800; fill: {accent}; }}
    .kpi-label {{ font-size: 11px; fill: {muted}; }}
  </style>
  <rect width="{W}" height="{H}" rx="12" fill="{bg}" stroke="{border}"/>

  <!-- Header -->
  <text x="28" y="34" class="title">slabfs release benchmark (Apple Silicon, 900 npm files + 120 Rust files + LSVD NVMe log)</text>
  <text x="28" y="53" class="sub">Generated from marketing/bench-results.json via scripts/render_results_chart.py</text>

  <!-- Top KPI strip -->
  <rect x="28" y="70" width="212" height="68" rx="8" fill="{card}" stroke="{border}"/>
  <text x="44" y="102" class="kpi">{local_m["object_puts"]} → {slab_m["object_puts"]} PUT</text>
  <text x="44" y="122" class="kpi-label">900× fewer object-store PUTs</text>

  <rect x="256" y="70" width="212" height="68" rx="8" fill="{card}" stroke="{border}"/>
  <text x="272" y="102" class="kpi">{slab_m["space_reduction_x"]}×</text>
  <text x="272" y="122" class="kpi-label">{slab_m["raw_bytes"]:,} B → {slab_m["stored_bytes"]:,} B (FastCDC+zstd)</text>

  <rect x="484" y="70" width="212" height="68" rx="8" fill="{card}" stroke="{border}"/>
  <text x="500" y="102" class="kpi">{search["query_p95_ms"]} ms</text>
  <text x="500" y="122" class="kpi-label">RRF search p95 ({search["excluded_dep_files"]} deps skipped)</text>

  <rect x="712" y="70" width="220" height="68" rx="8" fill="{card}" stroke="{border}"/>
  <text x="728" y="102" class="kpi">{int(round(lsvd["random_rw_iops"])):,}/s</text>
  <text x="728" y="122" class="kpi-label">LSVD 4 KiB random R/W (NVMe log)</text>

  <!-- Left chart: Warm Read Latency (lower is better) -->
  <rect x="28" y="156" width="444" height="236" rx="10" fill="{card}" stroke="{border}"/>
  <text x="46" y="184" class="title">Warm read of 900 files (ms, lower is better)</text>
  <text x="46" y="202" class="sub">Coherent dentry/inode cache + L1/L2 chunk cache</text>

  <text x="46" y="238" class="label">naive 1:1 object store</text>
  <rect x="46" y="246" width="{bar_width(naive_m['warm_read_ms'], max_read, 310)}" height="22" rx="4" fill="{bar_gray}"/>
  <text x="{54 + bar_width(naive_m['warm_read_ms'], max_read, 310)}" y="261" class="val">{naive_m["warm_read_ms"]} ms</text>

  <text x="46" y="294" class="label">local NVMe (std::fs)</text>
  <rect x="46" y="302" width="{bar_width(local_m['warm_read_ms'], max_read, 310)}" height="22" rx="4" fill="{bar_dark}"/>
  <text x="{54 + bar_width(local_m['warm_read_ms'], max_read, 310)}" y="317" class="val">{local_m["warm_read_ms"]} ms</text>

  <text x="46" y="350" class="label">slabfs (cached meta + L1/L2)</text>
  <rect x="46" y="358" width="{bar_width(slab_m['warm_read_ms'], max_read, 310)}" height="22" rx="4" fill="{accent}"/>
  <text x="{54 + bar_width(slab_m['warm_read_ms'], max_read, 310)}" y="373" class="val-accent">{slab_m["warm_read_ms"]} ms</text>

  <!-- Right chart: LSVD Durable Synced Writes (higher is better) -->
  <rect x="488" y="156" width="444" height="236" rx="10" fill="{card}" stroke="{border}"/>
  <text x="506" y="184" class="title">LSVD durable synced writes (writes/s, higher is better)</text>
  <text x="506" y="202" class="sub">128 concurrent durable writes coalesced into {lsvd["group_commits_16w"]} group commits</text>

  <text x="506" y="246" class="label">1 writer (object-store RTT bound)</text>
  <rect x="506" y="254" width="{bar_width(lsvd['synced_1_writer_per_sec'], max_sync, 310)}" height="26" rx="4" fill="{bar_dark}"/>
  <text x="{514 + bar_width(lsvd['synced_1_writer_per_sec'], max_sync, 310)}" y="272" class="val">{lsvd["synced_1_writer_per_sec"]}/s</text>

  <text x="506" y="312" class="label">16 concurrent writers (group commit)</text>
  <rect x="506" y="320" width="{bar_width(lsvd['synced_16_writers_per_sec'], max_sync, 310)}" height="26" rx="4" fill="{accent}"/>
  <text x="{514 + bar_width(lsvd['synced_16_writers_per_sec'], max_sync, 310)}" y="338" class="val-accent">{lsvd["synced_16_writers_per_sec"]}/s</text>

  <rect x="506" y="362" width="408" height="20" rx="4" fill="{accent_soft}"/>
  <text x="514" y="376" class="val-accent">Cold seq read: {lsvd["cold_seq_read_mib_s"]} MiB/s  ·  DB RMW: {int(round(lsvd["db_tps"])):,}/s</text>
</svg>
'''

out = ROOT / "marketing" / "results.svg"
out.write_text(svg)
print(f"wrote {out} ({len(svg)} bytes)")
