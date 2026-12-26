//! Building blocks for I/O through Linux io_uring; see `README.md`.

#[cfg(target_os = "linux")]
mod error;
mod id_allocator;
#[cfg(target_os = "linux")]
mod sparse_table;
#[cfg(target_os = "linux")]
mod uring;

#[cfg(target_os = "linux")]
pub use error::Error;
pub use id_allocator::ReloadableIDAllocator;
#[cfg(target_os = "linux")]
pub use uring::{AsyncIoRing, AsyncIoRingBuilder, AsyncIoRingSQE};
