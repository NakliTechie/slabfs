use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "slabfs", version, about = "Object-storage-backed POSIX filesystem with FastCDC slabs, SlateDB metadata, and async hybrid search")]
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
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Command::Info => {
            println!("slabfs {} (FastCDC+BLAKE3 slabs · SlateDB conditional-write metadata)", slabfs::VERSION);
        }
        Command::Manifest => {
            println!("{}", serde_json::to_string_pretty(&slabfs::fs_core::cli_manifest())?);
        }
    }
    Ok(())
}
