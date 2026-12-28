//! slabfs — object-storage-backed POSIX filesystem with FastCDC slabs,
//! SlateDB metadata, hybrid RAM/NVMe caching, and decoupled async hybrid search.

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
