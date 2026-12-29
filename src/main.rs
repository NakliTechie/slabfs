use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use object_store::local::LocalFileSystem;
use slabfs::cache::HybridChunkCache;
use slabfs::fs_core::SlabFsCore;
use slabfs::nfs::SlabNfs;
use slabfs::search::HybridSearchEngine;
use slabfs::slab::SlabConfig;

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
        #[arg(long)]
        store_dir: PathBuf,
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 64)]
        ram_cache_mb: usize,
        #[arg(long, default_value_t = 12049)]
        port: u16,
    },
    /// Sync WAL mutations and run a hybrid BM25 + AST vector (RRF) query
    Search {
        #[arg(long)]
        store_dir: PathBuf,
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
            store_dir,
            cache_dir,
            ram_cache_mb,
            port,
        } => {
            std::fs::create_dir_all(&store_dir)?;
            let store = Arc::new(LocalFileSystem::new_with_prefix(&store_dir)?);
            let cache = Arc::new(HybridChunkCache::new(ram_cache_mb * 1024 * 1024, cache_dir)?);
            let fs = Arc::new(
                SlabFsCore::open(store, "meta", SlabConfig::default(), Some(cache)).await?,
            );
            let nfs = SlabNfs::new(fs);
            let bind_addr = format!("127.0.0.1:{port}");
            let listener = NFSTcpListener::bind(&bind_addr, nfs).await?;
            println!(
                "slabfs NFSv3 listening on {bind_addr}\nMount on macOS: mount_nfs -o nolocks,vers=3,tcp,port={port},mountport={port} 127.0.0.1:/ /tmp/slabfs-mnt"
            );
            listener.handle_forever().await?;
        }
        Command::Search {
            store_dir,
            index_dir,
            query,
            top_k,
        } => {
            let store = Arc::new(LocalFileSystem::new_with_prefix(&store_dir)?);
            let fs = SlabFsCore::open(store, "meta", SlabConfig::default(), None).await?;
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
