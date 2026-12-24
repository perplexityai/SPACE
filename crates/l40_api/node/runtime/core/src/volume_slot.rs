//! The drive slots of one running sandbox, as the node fills them.
//!
//! A sandbox starts with a number of drive slots. Each slot is a hypervisor
//! drive with a fixed ID and a fixed path inside the jail, and holds a small
//! placeholder file until a disk is attached. Firecracker saves a drive's
//! path in a snapshot and cannot change it at restore, so the path of a slot
//! never changes: an attach changes what is at the path and tells the
//! hypervisor to open the path again, and a detach does the same with the
//! placeholder.
//!
//! [`VolumeSlots`] holds no hypervisor, jail or storage code. It orders the
//! calls on a [`DriveBackend`], a [`SlotHost`] and a [`SlotHypervisor`], and
//! keeps what each slot holds. It makes no file system and waits on no timer.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::os::fd::BorrowedFd;

use pplx_space_drive_backend::{Attachment, DriveBackend, DriveError};
use pplx_space_firecracker_api::{FcApiClient, FcApiError};

pub mod record;
pub mod volumes;

/// The names of one drive slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotNames {
    /// The hypervisor's ID of the drive.
    pub drive_id: String,
    /// Where the hypervisor looks for the drive's file, inside the jail.
    pub jail_path: String,
}

/// The one place that spells the names of slot `index`. The launch gives
/// the slot's drive the same ID and puts its placeholder at the same path.
pub fn slot_names(index: u8) -> SlotNames {
    SlotNames {
        drive_id: format!("slot_{index}"),
        jail_path: format!("/slot_{index}.img"),
    }
}

/// What the guest may do with an attached disk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiskAccess {
    Read,
    Write,
}

/// The jail side of the slots of one sandbox.
pub trait SlotHost: Send {
    /// Puts the endpoint behind `disk` at `jail_path`, over the placeholder.
    /// A call that fails leaves the placeholder at the path.
    fn bind(&mut self, jail_path: &str, disk: BorrowedFd<'_>) -> io::Result<()>;

    /// Shows the placeholder at `jail_path` again. The hypervisor may still
    /// hold the disk open, and the call does not wait for it. It succeeds
    /// when the placeholder is already at the path.
    fn unbind(&mut self, jail_path: &str) -> io::Result<()>;
}

/// The one hypervisor call a slot needs.
pub trait SlotHypervisor: Send + Sync {
    /// Makes the hypervisor open the file at the slot's path again and
    /// serve it as the slot's drive.
    fn reopen_drive(
        &self,
        names: &SlotNames,
    ) -> impl Future<Output = Result<(), FcApiError>> + Send;
}

impl SlotHypervisor for FcApiClient {
    async fn reopen_drive(&self, names: &SlotNames) -> Result<(), FcApiError> {
        self.update_drive_path(&names.drive_id, &names.jail_path)
            .await
    }
}

/// What a slot holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlotState {
    /// The placeholder.
    Empty,
    /// A disk the hypervisor serves.
    Attached,
    /// A disk whose attach or detach did not finish or was dropped. The
    /// hypervisor may serve it. The slot keeps the disk's backend until a
    /// [`VolumeSlots::detach`] succeeds.
    Unconfirmed,
}

/// Why [`VolumeSlots::attach`] attached nothing.
#[derive(Debug, thiserror::Error)]
pub enum AttachError {
    #[error("the sandbox started without a drive slot")]
    NoSlots,
    #[error("the sandbox has no drive slot {0}")]
    SlotOutOfRange(u8),
    #[error("drive slot {0} holds a disk")]
    SlotTaken(u8),
    #[error("the disk is read-only and write access was asked for")]
    ReadOnlyDisk,
    #[error("a drive slot cannot keep the guest from writing to a disk")]
    ReadAccessUnsupported,
    #[error("the disk cannot be attached")]
    Backend(#[source] DriveError),
    #[error("the disk could not be put at the slot's path")]
    Bind(#[source] io::Error),
    /// The hypervisor did not open the disk. The placeholder is back at the
    /// path and the hypervisor has opened it again.
    #[error("the hypervisor did not open the disk")]
    Reopen(#[source] FcApiError),
    /// The hypervisor did not answer that it opened the disk, and the node
    /// could not make it open the placeholder again.
    #[error("the hypervisor may serve the disk")]
    Unconfirmed(#[source] FcApiError),
}

impl AttachError {
    /// Whether the slot is as it was before the call and the disk's backend
    /// is released. False means [`SlotState::Unconfirmed`].
    pub const fn slot_unchanged(&self) -> bool {
        match self {
            Self::NoSlots
            | Self::SlotOutOfRange(_)
            | Self::SlotTaken(_)
            | Self::ReadOnlyDisk
            | Self::ReadAccessUnsupported
            | Self::Backend(_)
            | Self::Bind(_)
            | Self::Reopen(_) => true,
            Self::Unconfirmed(_) => false,
        }
    }
}

/// Why [`VolumeSlots::detach`] did not finish.
#[derive(Debug, thiserror::Error)]
pub enum DetachError {
    #[error("the drive slot holds no disk")]
    NotAttached,
    /// Nothing changed: the hypervisor serves the disk as before.
    #[error("the placeholder could not be put back at the slot's path")]
    Unbind(#[source] io::Error),
    /// The placeholder is at the path and the hypervisor did not answer
    /// that it opened it. The slot is [`SlotState::Unconfirmed`].
    #[error("the hypervisor did not open the placeholder")]
    Reopen(#[source] FcApiError),
    /// The slot is empty and the hypervisor serves the placeholder; only
    /// giving up the endpoint failed.
    #[error("the disk is out of the slot and its endpoint was not given up")]
    Release(#[source] DriveError),
}

impl DetachError {
    /// Whether the hypervisor no longer serves a disk in the slot.
    pub const fn disconnected(&self) -> bool {
        match self {
            Self::NotAttached | Self::Release(_) => true,
            Self::Unbind(_) | Self::Reopen(_) => false,
        }
    }
}

/// A disk that could not be made durable.
#[derive(Debug, thiserror::Error)]
#[error("the disk in drive slot {slot} could not be flushed")]
pub struct FlushError {
    pub slot: u8,
    #[source]
    pub source: DriveError,
}

struct Held {
    backend: Box<dyn DriveBackend>,
    confirmed: bool,
}

/// The drive slots of one sandbox and the disks in them.
pub struct VolumeSlots<H, V> {
    count: u8,
    host: H,
    hypervisor: V,
    held: BTreeMap<u8, Held>,
}

// Which disks a slot takes. A slot's drive is writable for the life of the
// VM, because Firecracker fixes that when the VM starts. So the node cannot
// keep the guest from writing, and it refuses READ rather than hand out a
// writable disk. A change here is the whole change once a slot can start
// read-only.
fn admit(access: DiskAccess, attachment: &Attachment) -> Result<(), AttachError> {
    match (access, attachment.read_only()) {
        (DiskAccess::Read, _) => Err(AttachError::ReadAccessUnsupported),
        (DiskAccess::Write, true) => Err(AttachError::ReadOnlyDisk),
        (DiskAccess::Write, false) => Ok(()),
    }
}

// Dropping a backend does what `release` does, so a failed release leaves
// nothing to do but to say so.
fn give_up(mut backend: Box<dyn DriveBackend>) {
    if let Err(error) = backend.release() {
        tracing::warn!(%error, "a disk's endpoint was not given up cleanly");
    }
}

impl<H: SlotHost, V: SlotHypervisor> VolumeSlots<H, V> {
    /// `count` is the number of drive slots the sandbox started with.
    pub fn new(count: u8, host: H, hypervisor: V) -> Self {
        Self {
            count,
            host,
            hypervisor,
            held: BTreeMap::new(),
        }
    }

    pub fn state(&self, slot: u8) -> SlotState {
        match self.held.get(&slot) {
            None => SlotState::Empty,
            Some(held) if held.confirmed => SlotState::Attached,
            Some(_) => SlotState::Unconfirmed,
        }
    }

    /// Whether an attach can use `slot`: the sandbox has the slot and it
    /// holds no disk.
    pub fn check_free(&self, slot: u8) -> Result<(), AttachError> {
        if self.count == 0 {
            return Err(AttachError::NoSlots);
        }
        if slot >= self.count {
            return Err(AttachError::SlotOutOfRange(slot));
        }
        if self.held.contains_key(&slot) {
            return Err(AttachError::SlotTaken(slot));
        }
        Ok(())
    }

    /// Takes `slot` as holding the disk behind `backend`, with no call on
    /// the jail or the hypervisor. For a node that started again while the
    /// sandbox ran: the disk is at the slot's path, and what the node kept
    /// of it in memory is gone. `confirmed` says whether the node knows that
    /// the hypervisor serves the disk.
    ///
    /// The backend is prepared, so that a flush reaches the disk. A slot
    /// whose backend does not prepare is held all the same, as
    /// [`SlotState::Unconfirmed`]: the disk may be in it, and only a
    /// [`detach`](Self::detach) frees a slot. On an error the slot is as it
    /// was.
    pub fn restore(
        &mut self,
        slot: u8,
        mut backend: Box<dyn DriveBackend>,
        confirmed: bool,
    ) -> Result<SlotState, AttachError> {
        self.check_free(slot)?;
        let prepared = match backend.prepare() {
            Ok(_) => true,
            Err(error) => {
                tracing::warn!(slot, %error, "the disk of a held slot did not open again");
                false
            }
        };
        let confirmed = confirmed && prepared;
        self.held.insert(slot, Held { backend, confirmed });
        Ok(self.state(slot))
    }

    /// Puts the disk behind `backend` into `slot`: checks and pins the
    /// endpoint, puts it at the slot's path and makes the hypervisor open
    /// the path again. The guest is not paused.
    ///
    /// On an error for which [`AttachError::slot_unchanged`] holds, the slot
    /// is as it was and `backend` is released. Otherwise, and when the call
    /// is dropped while it waits for the hypervisor, the slot keeps
    /// `backend` and is [`SlotState::Unconfirmed`].
    pub async fn attach(
        &mut self,
        slot: u8,
        access: DiskAccess,
        mut backend: Box<dyn DriveBackend>,
    ) -> Result<Attachment, AttachError> {
        let attachment = match self.put_at_path(slot, access, backend.as_mut()) {
            Ok(attachment) => attachment,
            Err(error) => {
                give_up(backend);
                return Err(error);
            }
        };
        // The disk is at the path, so the slot holds it before the first
        // wait: a dropped call must not leave a slot that looks empty.
        let confirmed = false;
        self.held.insert(slot, Held { backend, confirmed });
        let names = slot_names(slot);
        let Err(error) = self.hypervisor.reopen_drive(&names).await else {
            if let Some(held) = self.held.get_mut(&slot) {
                held.confirmed = true;
            }
            return Ok(attachment);
        };
        // The hypervisor may have opened the disk all the same. It is out
        // for certain only once the hypervisor has opened the placeholder.
        let placeholder_back = self.host.unbind(&names.jail_path).is_ok();
        if placeholder_back && self.hypervisor.reopen_drive(&names).await.is_ok() {
            if let Some(held) = self.held.remove(&slot) {
                give_up(held.backend);
            }
            Err(AttachError::Reopen(error))
        } else {
            Err(AttachError::Unconfirmed(error))
        }
    }

    // Every step before the hypervisor call. An error leaves the placeholder
    // at the path.
    fn put_at_path(
        &mut self,
        slot: u8,
        access: DiskAccess,
        backend: &mut dyn DriveBackend,
    ) -> Result<Attachment, AttachError> {
        self.check_free(slot)?;
        let attachment = backend.prepare().map_err(AttachError::Backend)?;
        admit(access, &attachment)?;
        let disk = backend.pinned().map_err(AttachError::Backend)?;
        self.host
            .bind(&slot_names(slot).jail_path, disk)
            .map_err(AttachError::Bind)?;
        Ok(attachment)
    }

    /// Takes the disk out of `slot`: puts the placeholder back at the
    /// slot's path, makes the hypervisor open the path again and releases
    /// the disk's backend. It does not flush the disk and does not pause
    /// the guest; the caller has unmounted the disk in the guest. A slot
    /// that is [`SlotState::Unconfirmed`] is detached in the same way. A
    /// call that is dropped while it waits for the hypervisor leaves the
    /// slot [`SlotState::Unconfirmed`].
    pub async fn detach(&mut self, slot: u8) -> Result<(), DetachError> {
        let Some(held) = self.held.get_mut(&slot) else {
            return Err(DetachError::NotAttached);
        };
        let names = slot_names(slot);
        self.host
            .unbind(&names.jail_path)
            .map_err(DetachError::Unbind)?;
        // Until the hypervisor answers, it may serve either file.
        held.confirmed = false;
        self.hypervisor
            .reopen_drive(&names)
            .await
            .map_err(DetachError::Reopen)?;
        match self.held.remove(&slot) {
            Some(mut held) => held.backend.release().map_err(DetachError::Release),
            None => Ok(()),
        }
    }

    /// Makes every write the guest completed durable, for each slot that
    /// holds a disk. The caller has paused the guest. It stops at the first
    /// disk that fails.
    pub fn flush_paused(&mut self) -> Result<(), FlushError> {
        for (slot, held) in &mut self.held {
            held.backend.flush().map_err(|source| FlushError {
                slot: *slot,
                source,
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
