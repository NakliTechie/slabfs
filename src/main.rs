use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use nfsserve::tcp::{NFSTcp, NFSTcpListener};
use object_store::local::LocalFileSystem;
use slabfs::cache::HybridChunkCache;
use slabfs::fs_core::SlabFsCore;
use slabfs::nfs::SlabNfs;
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
        /// Local object-store directory (e.g. /tmp/slabfs-bucket)
        #[arg(long)]
        store_dir: PathBuf,
        /// Optional NVMe L2 chunk cache directory
        #[arg(long)]
        cache_dir: Option<PathBuf>,
        /// RAM L1 cache budget in MiB
        #[arg(long, default_value_t = 64)]
        ram_cache_mb: usize,
        /// TCP port for NFSv3 listener
        #[arg(long, default_value_t = 12049)]
        port: u16,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Info => {
            println!(
                "slabfs {} (FastCDC+BLAKE3 slabs · SlateDB conditional-write metadata · Hybrid RAM/NVMe cache · NFSv3)",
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
    }
    Ok(())
}
