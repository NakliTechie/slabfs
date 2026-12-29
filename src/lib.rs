//! slabfs — object-storage-backed POSIX filesystem with FastCDC slabs,
//! SlateDB metadata, hybrid RAM/NVMe caching, NFSv3 mount, and decoupled async hybrid search.

pub mod bench;
pub mod cache;
pub mod fs_core;
pub mod meta;
pub mod nfs;
pub mod search;
pub mod slab;
pub mod wlog;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
