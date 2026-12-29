use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use slabfs::cache::HybridChunkCache;
use slabfs::fs_core::{SlabFsCore, open_object_store};
use slabfs::nfs::SlabNfs;
use slabfs::search::HybridSearchEngine;
use slabfs::slab::SlabConfig;
use slabfs::wlog::LsvdWriteLog;

#[derive(Parser)]
#[command(
    name = "slabfs",
    version,
    about = "Object-storage-backed POSIX filesystem with FastCDC slabs, SlateDB metadata, hybrid caching, and async hybrid search"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print version and architecture summary
    Info,
    /// Print the machine-readable JSON tool manifest
    Manifest,
    /// Serve a slabfs object store over NFSv3 (native mount on macOS and Linux)
    Mount {
        /// Local directory or cloud URL (s3://bucket[/prefix], r2://bucket[/prefix], gs://bucket[/prefix])
        #[arg(long = "store", alias = "store-dir")]
        store: String,
        /// Optional S3/R2 custom endpoint override (e.g. http://127.0.0.1:9000)
        #[arg(long)]
        endpoint: Option<String>,
        /// Allow plaintext HTTP for local S3-compatible endpoints (e.g. MinIO)
        #[arg(long, default_value_t = false)]
        allow_http: bool,
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        /// Optional local NVMe LSVD write-back log directory (defaults to <cache-dir>/wlog)
        #[arg(long)]
        wlog_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 64)]
        ram_cache_mb: usize,
        #[arg(long, default_value_t = 12049)]
        port: u16,
    },
    /// Sync WAL mutations and run a hybrid BM25 + AST vector (RRF) query
    Search {
        /// Local directory or cloud URL (s3://bucket[/prefix], r2://bucket[/prefix], gs://bucket[/prefix])
        #[arg(long = "store", alias = "store-dir")]
        store: String,
        /// Optional S3/R2 custom endpoint override
        #[arg(long)]
        endpoint: Option<String>,
        /// Allow plaintext HTTP for local S3-compatible endpoints
        #[arg(long, default_value_t = false)]
        allow_http: bool,
        #[arg(long)]
        index_dir: PathBuf,
        #[arg(long)]
        query: String,
        #[arg(long, default_value_t = 10)]
        top_k: usize,
    },
    /// Run reproducible small-file storm and concurrent hybrid search benchmarks
    Bench {
        /// Number of simulated npm packages (3 files per package)
        #[arg(long, default_value_t = 300)]
        packages: usize,
        /// Optional JSON report output path
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    match cli.cmd {
        Command::Info => {
            println!(
                "slabfs {} (FastCDC+BLAKE3 slabs · SlateDB conditional-write metadata · Hybrid RAM/NVMe cache · NFSv3 · Tantivy+tree-sitter RRF)",
                slabfs::VERSION
            );
        }
        Command::Manifest => {
            println!(
                "{}",
                serde_json::to_string_pretty(&slabfs::fs_core::cli_manifest())?
            );
        }
        Command::Mount {
            store,
            endpoint,
            allow_http,
            cache_dir,
            wlog_dir,
            ram_cache_mb,
            port,
        } => {
            let obj_store = open_object_store(&store, endpoint.as_deref(), allow_http)?;
            let effective_wlog = wlog_dir.or_else(|| cache_dir.as_ref().map(|d| d.join("wlog")));
            let cache = Arc::new(HybridChunkCache::new(ram_cache_mb * 1024 * 1024, cache_dir)?);
            let mut fs =
                SlabFsCore::open(obj_store, "meta", SlabConfig::default(), Some(cache)).await?;
            if let Some(wdir) = effective_wlog {
                let wlog = Arc::new(LsvdWriteLog::open(&wdir)?);
                fs = fs.with_write_log(wlog);
                let recovered = fs.recover_write_log().await?;
                if recovered > 0 {
                    eprintln!("slabfs: recovered {recovered} prefix-consistent write-log records");
                }
            }
            let nfs = SlabNfs::new(Arc::new(fs));
            let bind_addr = format!("127.0.0.1:{port}");
            let listener = NFSTcpListener::bind(&bind_addr, nfs).await?;
            println!(
                "slabfs NFSv3 listening on {bind_addr}\nMount on macOS: mount_nfs -o nolocks,vers=3,tcp,nordirplus,rsize=131072,actimeo=120,port={port},mountport={port} 127.0.0.1:/ /tmp/slabfs-mnt"
            );
            listener.handle_forever().await?;
        }
        Command::Search {
            store,
            endpoint,
            allow_http,
            index_dir,
            query,
            top_k,
        } => {
            let obj_store = open_object_store(&store, endpoint.as_deref(), allow_http)?;
            let fs = SlabFsCore::open(obj_store, "meta", SlabConfig::default(), None).await?;
            let engine = HybridSearchEngine::open_in_dir(&index_dir)?;
            while engine.sync_wal_once(&fs, 500).await? > 0 {}
            let hits = engine.search_hybrid(&query, top_k)?;
            println!("{}", serde_json::to_string_pretty(&hits)?);
            fs.close().await?;
        }
        Command::Bench { packages, out } => {
            let report = slabfs::bench::run_full_benchmark(packages).await?;
            let json = serde_json::to_string_pretty(&report)?;
            if let Some(p) = out {
                if let Some(parent) = p.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&p, format!("{json}\n"))?;
            }
            println!("{json}");
        }
    }
    Ok(())
}
