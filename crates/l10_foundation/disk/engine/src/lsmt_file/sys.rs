// Ported from AgentENV storage/overlaybd/src/sys/mod.rs at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Platform-specific filesystem primitives.
//!
//! The module is split by *capability*, not by platform: each submodule owns
//! the portable public signature, whatever portable logic that capability
//! needs, and the per-OS implementations. Two consequences are deliberate:
//!
//! - The Linux and macOS versions of one syscall sit next to each other, so a
//!   reviewer can compare them without jumping between files.
//! - Bringing up a new target means adding one `imp` arm per capability file
//!   and touching nothing else. A platform that simply lacks a capability
//!   returns [`SysError::Unsupported`] from its own arm, right beside the
//!   implementations it is standing in for.
//!
//! Callers outside this module should never name a `libc` type or constant for
//! these operations.

use nix::errno::Errno;

mod file_sync;
mod open_flags;
mod page_cache;
mod release_space;
mod reserve_space;
mod sparse;

pub use file_sync::start_writeback;
pub use open_flags::{direct_io_alignment, direct_io_open_flag, enable_direct_io};
pub use page_cache::evict_page_cache;
pub use release_space::release_space_hint;
pub use reserve_space::{preallocate_extending, reserve_space};
pub use sparse::sparse_extents_are_reliable;

/// Failure of a platform primitive.
///
/// `Unsupported` is a separate variant rather than an errno because callers
/// legitimately disagree about what it means: page-cache eviction is a hint and
/// degrades to a no-op, a cache refill has to keep working without a space
/// reservation, while a failed hole punch has to surface. Distinguishing these by
/// matching on this enum is sturdier than downcasting a boxed error.
#[derive(Debug, thiserror::Error)]
pub enum SysError {
    /// The current platform has no equivalent of this operation. The payload is
    /// the operation name, for diagnostics only.
    ///
    /// Constructed on every target: the macOS arms report the capabilities
    /// Darwin lacks, and `reserve_space` also reports it on Linux for
    /// filesystems without `fallocate`.
    #[error("{0} is not supported on this platform")]
    Unsupported(&'static str),
    /// The syscall was attempted and failed.
    #[error("{0}")]
    Errno(Errno),
}

impl SysError {
    /// True when the platform never attempted the operation.
    pub fn is_unsupported(&self) -> bool {
        matches!(self, Self::Unsupported(_))
    }

    /// Capture the thread's current `errno`.
    fn last() -> Self {
        Self::Errno(Errno::last())
    }
}

pub type SysResult<T> = Result<T, SysError>;

/// Convert a byte offset or length to `off_t`.
///
/// Reports `EOVERFLOW` rather than panicking. On every target this refuses any
/// value above `i64::MAX`.
fn to_off_t(value: u64) -> SysResult<libc::off_t> {
    libc::off_t::try_from(value).map_err(|_| SysError::Errno(Errno::EOVERFLOW))
}
