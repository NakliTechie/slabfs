//! slabfs — object-storage-backed POSIX filesystem with FastCDC slabs,
//! SlateDB metadata, hybrid RAM/NVMe caching, and decoupled async hybrid search.

pub mod fs_core;
pub mod meta;
pub mod slab;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
