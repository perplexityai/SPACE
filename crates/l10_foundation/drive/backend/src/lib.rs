//! The host side of one virtual machine drive.
//!
//! A [`DriveBackend`] checks a host endpoint that a hypervisor can open as a
//! guest drive, and holds it open. It holds no hypervisor, jail or guest
//! code. Those are the caller's, and so are these duties:
//!
//! - Give each drive one fixed path where the hypervisor looks for it, and
//!   bind the endpoint that [`DriveBackend::pinned`] returns at that path.
//!   The hypervisor never gets the host device name. Firecracker saves a
//!   drive's path in a snapshot and opens that path again on restore, and
//!   its releases 1.15.1 and 1.17.0 cannot change the path at restore
//!   (Firecracker's `docs/snapshotting/snapshot-support.md`, "Loading
//!   snapshots": host
//!   resources must be "at the same relative paths"). A host device name
//!   can differ after a restart or on another host.
//! - Attach the drive read-only when [`Attachment::read_only`] says so.
//! - Pause the guest before [`DriveBackend::flush`].

use std::os::fd::BorrowedFd;
use std::path::{Path, PathBuf};

use pplx_space_byte_size::DiskSize;

pub mod file;

/// The sector size a virtio block device counts in.
pub const SECTOR_BYTES: u64 = 512;

/// One drive's host endpoint.
///
/// A value owns one drive and keeps no state on disk: after a crash, a new
/// value built from the same inputs returns an equal [`Attachment`]. Dropping
/// a value does what [`release`](Self::release) does.
///
/// A backend that opens a path must not let a symbolic link or a second
/// name send it to another host file:
///
/// - It opens the endpoint from a descriptor on a fixed root (`/dev` for a
///   block device, the volume directory for a file), one path component at
///   a time, each with `O_NOFOLLOW`. `O_NOFOLLOW` on the whole path guards
///   only the last component.
/// - A regular file must not have more than one link.
/// - Anything else fails `prepare` with [`DriveError::Unsafe`], and nothing
///   is pinned.
///
/// The walk is the one in `pplx-space-nofollow-fs` (`contained_copy`), not
/// a second one. So the caller gives the device node itself (`/dev/dm-0`),
/// not a name that links to the node (`/dev/mapper/<name>`).
///
/// [`pinned`](Self::pinned), [`check`](Self::check) and
/// [`flush`](Self::flush) fail with [`DriveError::NotPrepared`] before
/// [`prepare`](Self::prepare) succeeds and after `release`.
pub trait DriveBackend: Send {
    /// Checks the endpoint and holds it open. It never creates, resizes or
    /// writes the endpoint. With nothing pinned, a call that fails leaves
    /// nothing pinned. With an endpoint pinned, it does not open the path
    /// again and does not fail for what is at the path: it returns the
    /// attachment that the pinning call returned and leaves the pin as it
    /// is, even when the path is empty or leads to another endpoint. That
    /// attachment's size and other fields are those found at the pinning
    /// call; a caller that needs new ones calls `release` and then
    /// `prepare`.
    ///
    /// A backend can fail with an endpoint pinned when it keeps a mark
    /// that the endpoint must not be served: [`file::FileDrive`] does while
    /// a put back of a point is pending.
    ///
    /// Another case fails with an endpoint pinned: a backend that keeps a
    /// record that a drive is gone for good looks for it on each call, and
    /// fails when it finds it or cannot tell. It says so, and it leaves
    /// the pin as it is. [`file::FileDrive`] does this for a retired
    /// drive.
    fn prepare(&mut self) -> Result<Attachment, DriveError>;

    /// The descriptor `prepare` checked. Binding this descriptor, not a
    /// path, attaches the endpoint that was checked.
    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError>;

    /// Whether the path still leads to the endpoint `prepare` pinned, and
    /// that endpoint can still serve I/O. Fails with
    /// [`DriveError::Missing`] when the path is empty and with
    /// [`DriveError::Replaced`] when it leads to another endpoint. The pin
    /// stays on the endpoint that was checked until `release`.
    fn check(&self) -> Result<(), DriveError>;

    /// Returns once every write the guest completed is durable on this
    /// host. The caller pauses the guest first. Does nothing on a read-only
    /// drive.
    ///
    /// A flush that fails is final. The writes since the last flush that
    /// succeeded are then not known to be durable, and the caller must not
    /// report the drive as saved. Every later `flush` fails with
    /// [`DriveError::FlushFailed`] and syncs nothing, until `release`: an
    /// OS can report a failed write-back once and then take the data as
    /// written, so a second sync of the same endpoint can succeed for
    /// writes that are lost. A `prepare` with the endpoint pinned changes
    /// none of this. A `release` and a new `prepare` make no lost write
    /// durable either: a `flush` after them can succeed, and it covers
    /// only what the endpoint holds then.
    fn flush(&mut self) -> Result<(), DriveError>;

    /// Gives up the endpoint without flushing it. It never deletes,
    /// truncates or rewrites data, and succeeds when nothing is pinned.
    fn release(&mut self) -> Result<(), DriveError>;
}

/// What [`DriveBackend::prepare`] found.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attachment {
    host_path: PathBuf,
    size: DiskSize,
    read_only: bool,
    growth_bytes: u64,
}

impl Attachment {
    /// Fails with [`DriveError::InvalidSize`] unless `size` is a multiple of
    /// [`SECTOR_BYTES`]. A [`DiskSize`] is never zero. A hypervisor may
    /// accept another size and hide the tail from the guest; a backend must
    /// not.
    pub fn new(
        host_path: PathBuf,
        size: DiskSize,
        read_only: bool,
        growth_bytes: u64,
    ) -> Result<Self, DriveError> {
        if !size.as_bytes().is_multiple_of(SECTOR_BYTES) {
            return Err(DriveError::InvalidSize(size.as_bytes()));
        }
        Ok(Self {
            host_path,
            size,
            read_only,
            growth_bytes,
        })
    }

    /// Where the endpoint is on the host: the device node, never a symbolic
    /// link to it. For logs; to attach the drive, bind
    /// [`DriveBackend::pinned`].
    pub fn host_path(&self) -> &Path {
        &self.host_path
    }

    /// A nonzero multiple of [`SECTOR_BYTES`]. Alignment to a larger unit is
    /// the caller's to check.
    pub fn size(&self) -> DiskSize {
        self.size
    }

    /// Whether the endpoint refuses writes. The backend only reports this:
    /// the caller must attach the drive read-only.
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// How many more bytes of host storage the drive can come to use. The
    /// backend only reports this: admission is the caller's.
    /// A plain `u64`: 0 means no growth, and a [`DiskSize`] cannot hold 0.
    pub fn growth_bytes(&self) -> u64 {
        self.growth_bytes
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DriveError {
    #[error("drive endpoint does not exist")]
    Missing,
    /// The endpoint is not a kind this backend attaches, a symbolic link is
    /// on the way to it, or it is a regular file with more than one link.
    #[error("drive endpoint is not safe to attach")]
    Unsafe,
    #[error("drive size {0} is not a nonzero multiple of 512 bytes")]
    InvalidSize(u64),
    #[error("drive endpoint is not the one that was prepared")]
    Replaced,
    #[error("drive is not prepared")]
    NotPrepared,
    /// The endpoint is the one prepared, but what serves it has stopped.
    #[error("drive endpoint is not serving I/O")]
    Unavailable,
    #[error("drive endpoint I/O failed")]
    Io(#[source] std::io::Error),
    /// A flush of the pinned endpoint failed before, and the endpoint was
    /// not released since. The drive is not saved; see
    /// [`DriveBackend::flush`].
    #[error("an earlier flush of the drive endpoint failed")]
    FlushFailed,
    /// A lock was taken a fixed number of times, and each time the file
    /// that was locked was no longer at the path of the lock.
    #[error("the drive's lock was not at its path when it was held")]
    LockMoved,
    /// The name has a point, and its identity is not the one that the call
    /// was given: another take made it.
    #[error("the name has a point of another identity")]
    OtherPoint,
    /// A put back of a point replaces the drive's file and is not
    /// finished. Only the same request finishes it: see
    /// [`file::FileDrive::pending_put_back`].
    #[error("a put back of the drive is not finished")]
    PutBackPending,
    /// An attribute that marks a put back holds what this crate does not
    /// write.
    #[error("the drive's file has a bad mark of a put back")]
    BadPutBackMark,
    /// The name is longer than the name of a point can be:
    /// [`file::POINT_NAME_MAX_BYTES`].
    #[error("point name of {0} bytes is longer than 212")]
    PointNameTooLong(usize),
}

#[cfg(test)]
mod tests;
