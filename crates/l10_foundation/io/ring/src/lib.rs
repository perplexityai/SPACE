//! Building blocks for I/O through Linux io_uring; see `README.md`.

mod id_allocator;

pub use id_allocator::ReloadableIDAllocator;
