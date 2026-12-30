//! The volumes of one running sandbox: a disk in a drive slot and its mount
//! in the guest, as one call each way.
//!
//! [`SandboxVolumes`] orders the steps of [`VolumeSlots`] and of the guest.
//! It writes each command to the volume's [`OperationRecord`] before the
//! first step and the answer after the last, so that a command that comes
//! again does nothing new, also after the node starts again. The record of
//! a volume that holds a slot names that slot; a command that is refused
//! because the volume is held is not written, so that the record stays, and
//! only its counter is kept. A
//! node that started again reads what each record holds with
//! [`recorded_hold`] and takes it with [`SandboxVolumes::restore`].
//!
//! A record that says that a command started holds the command's slot. So
//! the sandbox keeps a slot for a volume from before the attach is written,
//! and gives it to another volume only after an answer that holds nothing
//! is written. An answer that holds nothing and needs no step is written
//! with its command in one write: the record never says that such a
//! command started.
//!
//! A write that fails late leaves an answer that the record shows and that
//! the node did not give. The slot stays kept then, and the record lets
//! another sandbox of the node attach the volume. So the slot is free when
//! the command comes again and gets that answer, which is durable then. And
//! a detach of a kept slot is written only over a record that names no
//! hold, or the hold of that slot: over the hold of another sandbox, or of
//! another attach, nothing is written. Over the hold of another sandbox
//! the detach still frees the slot that it names when no disk is in it:
//! the attach that the slot was kept for holds nothing.
//!
//! It makes no file system: the guest mounts the file system whose UUID the
//! request names, or nothing. Nothing here frees a slot or a disk on a
//! timer.
//!
//! Before the disk of a volume connects, the volume is marked as attached
//! once ([`OperationRecord::mark_attached_once`]). The mark stays for good.
//! A disk whose volume cannot be marked does not connect.
//!
//! A command either does all of its steps, or leaves the sandbox as it was,
//! or leaves the disk held: its slot stays taken, and the answer says that
//! the disk's place is not known, until a detach succeeds.
//!
//! The guest asks the node what a slot holds before it takes a call to mount
//! or to unmount. [`SlotReader`] answers with no lock of a volume or of a
//! sandbox, because a command can hold them while the guest asks. It answers
//! that the volume is leaving from before each call to unmount until the slot
//! is free, so that a late call to mount mounts nothing after the unmount.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pplx_space_drive_backend::DriveBackend;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use super::record::{ATTACH_STEP, DETACH_STEP};
use super::record::{Begin, Command, OperationRecord, RecordError, RecordStore, Recorded};
use super::{
    AttachError, DiskAccess, FlushError, SlotHost, SlotHypervisor, SlotState, VolumeSlots,
};

/// What the node asks the guest to mount.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GuestMount {
    /// The drive slot of the disk. The guest finds the device from it.
    pub slot: u8,
    /// The volume of the disk. An unmount of the mount names it.
    pub volume_id: String,
    /// The file system the disk must hold.
    pub filesystem_uuid: String,
    /// Where the guest mounts it.
    pub path: String,
    /// The directory of the file system to mount, when it is not the root.
    pub subpath: Option<String>,
}

/// What the node asks the guest to unmount.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GuestUnmount {
    /// The drive slot of the disk.
    pub slot: u8,
    /// The volume of the disk.
    pub volume_id: String,
    /// Where the guest mounted it.
    pub path: String,
}

#[derive(Debug, thiserror::Error)]
pub enum GuestError {
    #[error("the mount path holds files")]
    PathNotEmpty,
    #[error("the guest step failed: {0}")]
    Failed(String),
}

/// The guest side of a volume.
pub trait GuestVolumes: Send + Sync {
    /// Whether the guest can mount at `path`. Fails with
    /// [`GuestError::PathNotEmpty`] when the path holds files. Changes
    /// nothing in the guest.
    fn check_path(&self, path: &str) -> impl Future<Output = Result<(), GuestError>> + Send;

    /// Mounts the file system. Succeeds when the same mount is in place.
    fn mount(&self, mount: &GuestMount) -> impl Future<Output = Result<(), GuestError>> + Send;

    /// Unmounts what the guest mounted at the path from the disk that
    /// `unmount` names. A mount of another disk at the path stays: a path
    /// that one volume left can hold the mount of the next. Succeeds when
    /// nothing of the named disk is mounted there.
    fn unmount(
        &self,
        unmount: &GuestUnmount,
    ) -> impl Future<Output = Result<(), GuestError>> + Send;
}

/// One command to attach a volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttachVolume {
    /// A new attach comes with an operation ID of its own. The volume's
    /// record refuses an attach under the ID of the detach that it holds,
    /// at every counter. It holds only the volume's latest operation, so
    /// it cannot refuse an ID from before that one.
    pub operation_id: String,
    /// The volume's command counter when this command was made.
    pub counter: u64,
    pub volume_id: String,
    pub slot: u8,
    pub access: DiskAccess,
    pub path: String,
    pub subpath: Option<String>,
    pub filesystem_uuid: String,
}

/// One command to detach a volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DetachVolume {
    pub operation_id: String,
    /// The volume's command counter when this command was made.
    pub counter: u64,
    pub volume_id: String,
    /// The slot the volume's disk is in.
    pub slot: u8,
    /// Where the guest mounted the volume.
    pub path: String,
    /// The operation that attached the volume. A detach that names another
    /// operation, slot or path changes nothing.
    pub attach_operation_id: String,
}

/// Where a volume's disk is after a command.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskAfter {
    /// The command never put the disk at a slot's path.
    NeverConnected,
    /// The hypervisor serves the placeholder. The guest may have seen the
    /// disk before.
    Disconnected,
    /// The disk is in a slot of the sandbox.
    InUse,
    /// The hypervisor or the guest may still have the disk.
    Unknown,
}

impl DiskAfter {
    /// Whether the node knows that the sandbox does not have the disk.
    pub const fn disconnected(self) -> bool {
        match self {
            Self::NeverConnected | Self::Disconnected => true,
            Self::InUse | Self::Unknown => false,
        }
    }

    /// Whether the node knows that the sandbox never had the disk.
    pub const fn never_exposed(self) -> bool {
        match self {
            Self::NeverConnected => true,
            Self::Disconnected | Self::InUse | Self::Unknown => false,
        }
    }
}

/// The answer to an [`AttachVolume`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeAttachOutcome {
    /// The disk is in the slot and the guest mounted it.
    Attached,
    /// The sandbox started without a drive slot.
    NoSlots,
    SlotOutOfRange,
    SlotTaken,
    /// A slot holds the volume: a slot of the sandbox, or one that only
    /// the volume's record names. The command is refused: the node took no
    /// step for it, and wrote no more than its counter as the highest that
    /// it saw. So this answer does not prove that the volume is attached,
    /// and a command under a lower counter is stale after it. `disk` is
    /// [`DiskAfter::InUse`] only when a slot of the sandbox that answers
    /// holds the volume and the hypervisor serves the disk for certain. Of
    /// a hold that only the record names it is [`DiskAfter::Unknown`].
    VolumeAlreadyAttached {
        disk: DiskAfter,
    },
    /// Write access was asked for a disk that refuses writes.
    ReadOnlyDisk,
    /// A slot cannot keep the guest from writing.
    ReadAccessUnsupported,
    PathNotEmpty,
    /// The disk did not get into the slot, and the slot is empty.
    DeviceAttachFailed {
        disk: DiskAfter,
    },
    /// The guest did not mount the disk.
    MountFailed {
        disk: DiskAfter,
    },
    /// The node cannot say whether the disk is in the slot: a step did not
    /// answer, or an earlier run of the command did not finish, or the
    /// answer could not be written down. A slot that got the disk stays
    /// taken until a [`DetachVolume`] succeeds.
    Unknown,
}

impl VolumeAttachOutcome {
    /// Where the disk is after this answer. The one place that says it.
    pub const fn disk(&self) -> DiskAfter {
        match self {
            Self::Attached => DiskAfter::InUse,
            Self::NoSlots
            | Self::SlotOutOfRange
            | Self::SlotTaken
            | Self::ReadOnlyDisk
            | Self::ReadAccessUnsupported
            | Self::PathNotEmpty => DiskAfter::NeverConnected,
            Self::VolumeAlreadyAttached { disk }
            | Self::DeviceAttachFailed { disk }
            | Self::MountFailed { disk } => *disk,
            Self::Unknown => DiskAfter::Unknown,
        }
    }
}

/// The answer to a [`DetachVolume`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeDetachOutcome {
    /// The guest unmounted the disk and the slot is empty.
    Detached,
    /// The slot the command names does not hold the volume under the attach
    /// operation and the path the command names.
    /// Or the sandbox keeps the slot for that attach, and the volume's
    /// record names the hold of another sandbox or of another attach. Under
    /// the hold of another sandbox the slot is free after this answer when
    /// no disk is in it.
    /// Written only when nothing holds the volume, with
    /// [`DiskAfter::Disconnected`]: with any other `disk` the node wrote no
    /// more than the command's counter.
    AttachmentNotFound { disk: DiskAfter },
    /// The guest did not unmount the disk of a slot that was certain, and
    /// the disk is in the slot as before. Answered, and written down, only
    /// for such a slot: a failed unmount on any other slot answers
    /// [`Unknown`](Self::Unknown).
    UnmountFailed,
    /// The guest unmounted. The hypervisor may still serve the disk.
    DeviceDetachFailed,
    /// An earlier run of the command did not finish, or the answer could
    /// not be written down, or the guest did not unmount the disk of a slot
    /// of which the node does not know whether the hypervisor serves it. A
    /// failed unmount on such a slot gets this answer the first time and
    /// each time after.
    Unknown,
}

impl VolumeDetachOutcome {
    /// Where the disk is after this answer. The one place that says it.
    pub const fn disk(&self) -> DiskAfter {
        match self {
            Self::Detached => DiskAfter::Disconnected,
            Self::AttachmentNotFound { disk } => *disk,
            // Answered only for a slot that was certain, so "in use" is
            // true.
            Self::UnmountFailed => DiskAfter::InUse,
            Self::DeviceDetachFailed | Self::Unknown => DiskAfter::Unknown,
        }
    }
}

/// What the record keeps of an attach command: the type that is written and
/// the type that is read. A repeat of the command must ask for the same. It
/// names the sandbox, the slot and the path, so that the record says what
/// the operation holds: see [`recorded_hold`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AttachInput {
    pub sandbox_id: String,
    pub volume_id: String,
    pub slot: u8,
    pub access: RecordedAccess,
    pub path: String,
    pub subpath: Option<String>,
    pub filesystem_uuid: String,
}

/// The access of an attach, in the words of the record.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordedAccess {
    Read,
    Write,
}

/// What the record keeps of a detach command, as [`AttachInput`] does for an
/// attach. The slot and the path are those of the attachment it names.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DetachInput {
    pub sandbox_id: String,
    pub volume_id: String,
    pub slot: u8,
    pub path: String,
    pub attach_operation_id: String,
}

impl AttachInput {
    fn of(sandbox_id: &str, request: &AttachVolume) -> Self {
        Self {
            sandbox_id: sandbox_id.to_owned(),
            volume_id: request.volume_id.clone(),
            slot: request.slot,
            access: match request.access {
                DiskAccess::Read => RecordedAccess::Read,
                DiskAccess::Write => RecordedAccess::Write,
            },
            path: request.path.clone(),
            subpath: request.subpath.clone(),
            filesystem_uuid: request.filesystem_uuid.clone(),
        }
    }
}

impl DetachInput {
    fn of(sandbox_id: &str, request: &DetachVolume) -> Self {
        Self {
            sandbox_id: sandbox_id.to_owned(),
            volume_id: request.volume_id.clone(),
            slot: request.slot,
            path: request.path.clone(),
            attach_operation_id: request.attach_operation_id.clone(),
        }
    }
}

// The form in which the record keeps a command's input.
fn written<I: Serialize>(input: &I) -> Result<Value, RecordError> {
    serde_json::to_value(input).map_err(|error| unreadable(&error))
}

// A command's input, read back from the record. An input that does not read
// as its type is an error, and never "nothing held".
fn read<I: DeserializeOwned>(input: &Value) -> Result<I, RecordError> {
    I::deserialize(input).map_err(|error| unreadable(&error))
}

/// What the record of a volume says that a sandbox holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedHold {
    pub sandbox_id: String,
    pub volume_id: String,
    pub slot: u8,
    /// Where the guest mounted the volume, or was asked to.
    pub path: String,
    /// The operation that attached the volume.
    pub attach_operation_id: String,
    /// Whether the record says that the disk is in the slot. When it does
    /// not, the node cannot say where the disk is.
    pub confirmed: bool,
}

fn unreadable(error: &serde_json::Error) -> RecordError {
    RecordError::Unreadable(error.to_string())
}

// Where the disk is after a command with this written answer. A command with
// no answer did not finish.
fn disk_after<O: DeserializeOwned>(
    outcome: Option<&Value>,
    disk: impl FnOnce(&O) -> DiskAfter,
) -> Result<DiskAfter, RecordError> {
    let Some(outcome) = outcome else {
        return Ok(DiskAfter::Unknown);
    };
    let outcome = O::deserialize(outcome).map_err(|error| unreadable(&error))?;
    Ok(disk(&outcome))
}

// Whether a disk in this place holds its slot: `None` when it does not, else
// whether the record says that the disk is in the slot.
const fn holds(disk: DiskAfter) -> Option<bool> {
    match disk {
        DiskAfter::NeverConnected | DiskAfter::Disconnected => None,
        DiskAfter::InUse => Some(true),
        DiskAfter::Unknown => Some(false),
    }
}

/// What `recorded` says that a sandbox holds, for a node that started again
/// and has lost what it kept in memory. The one place that reads it.
///
/// A slot is free only when the record says that the disk is out of it: the
/// operation's last command has an answer, and the answer says so. A
/// command with no answer holds its slot with `confirmed` false. An
/// operation that neither attached nor detached holds nothing.
pub fn recorded_hold(recorded: &Recorded) -> Result<Option<RecordedHold>, RecordError> {
    // A detach of the operation came after its attach, so it decides.
    if let Some(step) = recorded.steps.get(DETACH_STEP) {
        let disk = disk_after(step.outcome.as_ref(), VolumeDetachOutcome::disk)?;
        let Some(confirmed) = holds(disk) else {
            return Ok(None);
        };
        let input: DetachInput = read(&step.input)?;
        return Ok(Some(RecordedHold {
            sandbox_id: input.sandbox_id,
            volume_id: input.volume_id,
            slot: input.slot,
            path: input.path,
            attach_operation_id: input.attach_operation_id,
            confirmed,
        }));
    }
    let Some(step) = recorded.steps.get(ATTACH_STEP) else {
        return Ok(None);
    };
    let disk = disk_after(step.outcome.as_ref(), VolumeAttachOutcome::disk)?;
    let Some(confirmed) = holds(disk) else {
        return Ok(None);
    };
    let input: AttachInput = read(&step.input)?;
    Ok(Some(RecordedHold {
        sandbox_id: input.sandbox_id,
        volume_id: input.volume_id,
        slot: input.slot,
        path: input.path,
        // The attach is the operation of this record.
        attach_operation_id: recorded.operation_id.clone(),
        confirmed,
    }))
}

// The hold that the volume's record names, if it names one.
fn record_hold<S: RecordStore>(
    record: &OperationRecord<S>,
) -> Result<Option<RecordedHold>, RecordError> {
    match record.recorded()? {
        Some(recorded) => recorded_hold(&recorded),
        None => Ok(None),
    }
}

/// Why [`SandboxVolumes::restore`] took nothing.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error("the record is of another sandbox")]
    OtherSandbox,
    #[error("the sandbox cannot hold a disk in the recorded slot")]
    Slot(#[source] AttachError),
}

// The answer to a command that is not new: the node does nothing for it.
// `None` when the command is new.
fn recorded<O: DeserializeOwned>(
    begin: Result<Begin, RecordError>,
    unknown: O,
) -> Option<Result<O, RecordError>> {
    match begin {
        Ok(Begin::New) => None,
        Ok(Begin::Finished(outcome)) => Some(
            serde_json::from_value(outcome)
                .map_err(|error| RecordError::Unreadable(error.to_string())),
        ),
        Ok(Begin::Unfinished) => Some(Ok(unknown)),
        Err(error) => Some(Err(error)),
    }
}

// Writes the answer down and gives it back. An answer that cannot be written
// is `unknown`, because that is what the command gets when it comes again.
fn settle<S: RecordStore, O: Serialize>(
    record: &mut OperationRecord<S>,
    operation_id: &str,
    step: &str,
    outcome: O,
    unknown: O,
) -> O {
    let written = serde_json::to_value(&outcome)
        .map_err(|error| error.to_string())
        .and_then(|outcome| {
            record
                .finish(operation_id, step, &outcome)
                .map_err(|error| error.to_string())
        });
    match written {
        Ok(()) => outcome,
        Err(error) => {
            tracing::warn!(operation_id, step, %error, "the answer was not written down");
            unknown
        }
    }
}

// Writes a new command and its answer in one write and gives the answer
// back: for an answer that holds nothing and needs no step. The record never
// says that such a command started, so a node that stops at any point reads
// no hold from it.
fn answer_at_once<S: RecordStore, O: Serialize + DeserializeOwned>(
    record: &mut OperationRecord<S>,
    command: &Command<'_>,
    outcome: O,
    unknown: O,
) -> Result<O, RecordError> {
    let answer = written(&outcome)?;
    recorded(record.begin_finished(command, &answer), unknown).unwrap_or(Ok(outcome))
}

// The answer for each way the slot step fails.
const fn attach_error_outcome(error: &AttachError) -> VolumeAttachOutcome {
    match error {
        AttachError::NoSlots => VolumeAttachOutcome::NoSlots,
        AttachError::SlotOutOfRange(_) => VolumeAttachOutcome::SlotOutOfRange,
        AttachError::SlotTaken(_) => VolumeAttachOutcome::SlotTaken,
        AttachError::ReadOnlyDisk => VolumeAttachOutcome::ReadOnlyDisk,
        AttachError::ReadAccessUnsupported => VolumeAttachOutcome::ReadAccessUnsupported,
        AttachError::Backend(_) | AttachError::Bind(_) => VolumeAttachOutcome::DeviceAttachFailed {
            disk: DiskAfter::NeverConnected,
        },
        // The hypervisor may have served the disk for a moment.
        AttachError::Reopen(_) => VolumeAttachOutcome::DeviceAttachFailed {
            disk: DiskAfter::Disconnected,
        },
        AttachError::Unconfirmed(_) => VolumeAttachOutcome::Unknown,
    }
}

// What a slot is kept for: the attach that asked for it. The slot can be
// empty still, or again.
struct Attached {
    operation_id: String,
    volume_id: String,
    path: String,
    // The last call for the slot that the node sent, or was about to send, to
    // the guest. `None` before the first one, and after the node started
    // again: the answer is then that the node does not know.
    guest_call: Option<GuestCall>,
}

#[derive(Clone, Copy)]
struct GuestCall {
    // The counter of the command that sends the call.
    counter: u64,
    // Set by a call to unmount, and never taken back: it ends when the slot
    // is free.
    leaving: bool,
}

/// The volume that a call to the guest is about, the counter of the command
/// that makes the call, and the state the call puts the slot in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotHolder {
    pub volume_id: String,
    /// The counter of the command that makes the call: of an attach, also
    /// for the unmount after its mount failed, and of a detach for its own.
    pub counter: u64,
    /// The call is one to unmount: the node asked the guest to unmount the
    /// slot, or is about to. The guest takes no call to mount for such a slot.
    pub leaving: bool,
}

/// What the node answers the guest about one slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SlotAnswer {
    /// This process cannot say what the slot holds. It permits no mount.
    NotKnown,
    /// The slot is kept for no volume.
    Empty,
    /// The slot is kept for this volume. Its disk can be out of the slot.
    Held(SlotHolder),
}

/// What the slots of one sandbox hold, for the guest's question. It takes no
/// lock of a volume or of a sandbox and reads no file: it reads what
/// [`SandboxVolumes`] keeps of each slot, and that is written before a call
/// for the slot goes to the guest.
#[derive(Clone)]
pub struct SlotReader {
    count: u8,
    attached: Slots,
}

impl SlotReader {
    /// How many slots the sandbox has.
    pub const fn count(&self) -> u8 {
        self.count
    }

    /// A slot that the sandbox does not have is not known, never empty.
    pub fn answer(&self, slot: u8) -> SlotAnswer {
        if slot >= self.count {
            return SlotAnswer::NotKnown;
        }
        let attached = kept(&self.attached);
        let Some(attached) = attached.get(&slot) else {
            return SlotAnswer::Empty;
        };
        attached.guest_call.map_or(SlotAnswer::NotKnown, |call| {
            SlotAnswer::Held(SlotHolder {
                volume_id: attached.volume_id.clone(),
                counter: call.counter,
                leaving: call.leaving,
            })
        })
    }
}

// What each slot is kept for, where the guest's question reads it.
type Slots = Arc<Mutex<BTreeMap<u8, Attached>>>;

// No holder of this lock waits or fails while it has it, and a map that a
// writer left is whole after each of its steps.
fn kept(slots: &Slots) -> MutexGuard<'_, BTreeMap<u8, Attached>> {
    slots.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The volumes of one sandbox.
pub struct SandboxVolumes<H, V, G> {
    sandbox_id: String,
    slots: VolumeSlots<H, V>,
    guest: G,
    attached: Slots,
}

impl<H: SlotHost, V: SlotHypervisor, G: GuestVolumes> SandboxVolumes<H, V, G> {
    pub fn new(sandbox_id: impl Into<String>, slots: VolumeSlots<H, V>, guest: G) -> Self {
        Self {
            sandbox_id: sandbox_id.into(),
            slots,
            guest,
            attached: Slots::default(),
        }
    }

    /// The answers to the guest's question about the slots of this sandbox.
    /// It stays true while this value changes.
    pub fn slot_reader(&self) -> SlotReader {
        SlotReader {
            count: self.slots.count(),
            attached: Arc::clone(&self.attached),
        }
    }

    pub fn slot_state(&self, slot: u8) -> SlotState {
        self.slots.state(slot)
    }

    /// Takes what a record says that this sandbox holds, with no call on
    /// the guest, the jail or the hypervisor. For a node that started again
    /// while the sandbox ran: call it once for each record whose
    /// [`recorded_hold`] is of this sandbox, before any command. `backend`
    /// is the disk of the record's volume and `name` the one name of that
    /// disk's directory under the node's volume root. Answers what the
    /// slot holds now; see [`VolumeSlots::restore`].
    pub fn restore(
        &mut self,
        hold: &RecordedHold,
        name: &str,
        backend: Box<dyn DriveBackend>,
    ) -> Result<SlotState, RestoreError> {
        if hold.sandbox_id != self.sandbox_id {
            return Err(RestoreError::OtherSandbox);
        }
        self.check_free(hold.slot).map_err(RestoreError::Slot)?;
        let state = self
            .slots
            .restore(hold.slot, name, backend, hold.confirmed)
            .map_err(RestoreError::Slot)?;
        kept(&self.attached).insert(
            hold.slot,
            Attached {
                operation_id: hold.attach_operation_id.clone(),
                volume_id: hold.volume_id.clone(),
                path: hold.path.clone(),
                guest_call: None,
            },
        );
        Ok(state)
    }

    /// See [`VolumeSlots::flush_paused`].
    pub fn flush_paused(&mut self) -> Result<(), FlushError> {
        self.slots.flush_paused()
    }

    // Where the disk of a volume is that a slot holds, and `None` when no
    // slot holds the volume. One disk must not be in two slots: two drives
    // would write one file system. A slot of this sandbox says it first.
    // Else the volume's record does: it names one hold, of this sandbox or
    // of another one on the node, so a second attach would lose the first,
    // and a detach written over it would lose the one record of the hold.
    // Of a hold that only the record names this sandbox has no proof: the
    // sandbox that took it may not serve the disk as the record says. So
    // "in use" comes only from a slot of this sandbox.
    fn hold_of<S: RecordStore>(
        &self,
        volume_id: &str,
        record: &OperationRecord<S>,
    ) -> Result<Option<DiskAfter>, RecordError> {
        let slot = kept(&self.attached)
            .iter()
            .find(|(_, attached)| attached.volume_id == volume_id)
            .map(|(slot, _)| *slot);
        if let Some(slot) = slot {
            return Ok(Some(self.disk_in(slot)));
        }
        Ok(record_hold(record)?.map(|_| DiskAfter::Unknown))
    }

    // Whether an attach can take `slot`: the sandbox has it, no disk is in
    // it and it is kept for no command.
    fn check_free(&self, slot: u8) -> Result<(), AttachError> {
        self.slots.check_free(slot)?;
        if kept(&self.attached).contains_key(&slot) {
            return Err(AttachError::SlotTaken(slot));
        }
        Ok(())
    }

    // Whether `slot` is kept for the volume under the attach `operation_id`.
    fn keeps(&self, slot: u8, volume_id: &str, operation_id: &str) -> bool {
        kept(&self.attached).get(&slot).is_some_and(|attached| {
            attached.volume_id == volume_id && attached.operation_id == operation_id
        })
    }

    // Whether a detach of the kept `slot` may be written over the volume's
    // record: the record names no hold, or the hold of that slot under the
    // attach that the slot is kept for. A slot can stay kept after the
    // record showed an answer that holds nothing, and another sandbox can
    // have attached the volume since. A command written over its record
    // would lose the one record of that hold.
    fn record_is_of<S: RecordStore>(
        &self,
        slot: u8,
        record: &OperationRecord<S>,
    ) -> Result<bool, RecordError> {
        let Some(hold) = record_hold(record)? else {
            return Ok(true);
        };
        Ok(hold.sandbox_id == self.sandbox_id
            && hold.slot == slot
            && self.keeps(slot, &hold.volume_id, &hold.attach_operation_id))
    }

    /// Puts the disk behind `backend` into the slot and mounts it in the
    /// guest. `name` is the one name of the disk's directory under the
    /// node's volume root. The guest is asked about the path before the
    /// disk connects. When the guest does not mount, the disk is taken out
    /// again.
    ///
    /// `record` is the record of the request's volume. The command is
    /// written to it before the first step, and the answer after the last.
    /// A slot that cannot take the disk is answered with no step, in one
    /// write. The slot is kept for the volume from before the command is
    /// written until an answer that holds nothing is written: a command
    /// with no written answer keeps it, until a [`DetachVolume`] that names
    /// the attach is answered.
    /// The same command again gets the written answer and nothing is done;
    /// when that answer holds nothing, the slot is free from then on.
    /// When it has no answer, because the call was dropped or the node
    /// stopped, the answer is [`VolumeAttachOutcome::Unknown`]. A command
    /// that the record refuses is an `Err`, and nothing is done for it.
    pub async fn attach_volume<S: RecordStore>(
        &mut self,
        request: &AttachVolume,
        name: &str,
        backend: Box<dyn DriveBackend>,
        record: &mut OperationRecord<S>,
    ) -> Result<VolumeAttachOutcome, RecordError> {
        let input = written(&AttachInput::of(&self.sandbox_id, request))?;
        let command = Command {
            counter: request.counter,
            operation_id: &request.operation_id,
            step: ATTACH_STEP,
            input: &input,
        };
        if let Some(answer) = recorded(record.check(&command), VolumeAttachOutcome::Unknown) {
            // An answer that holds nothing is durable when the record gives
            // it. The write of it can have failed late: the slot was kept
            // then, and is free from here on.
            if matches!(&answer, Ok(outcome) if holds(outcome.disk()).is_none())
                && self.keeps(request.slot, &request.volume_id, &request.operation_id)
            {
                kept(&self.attached).remove(&request.slot);
            }
            return answer;
        }
        // The record of a held volume says which slot holds it. A new
        // command must not take its place.
        if let Some(disk) = self.hold_of(&request.volume_id, record)? {
            record.saw(request.counter)?;
            return Ok(VolumeAttachOutcome::VolumeAlreadyAttached { disk });
        }
        // A slot that cannot take the disk is answered before the command
        // starts: a record that said "started" would name a slot that the
        // sandbox does not have or that is another volume's.
        if let Err(error) = self.check_free(request.slot) {
            let refused = attach_error_outcome(&error);
            return answer_at_once(record, &command, refused, VolumeAttachOutcome::Unknown);
        }
        // The slot is the volume's from before the command is written, so
        // that no other volume gets a slot that a record names. It also
        // leaves what a detach needs when the call is dropped from here on.
        kept(&self.attached).insert(
            request.slot,
            Attached {
                operation_id: request.operation_id.clone(),
                volume_id: request.volume_id.clone(),
                path: request.path.clone(),
                guest_call: None,
            },
        );
        if let Some(answer) = recorded(record.begin(&command), VolumeAttachOutcome::Unknown) {
            // The command did not start. A write that failed late can have
            // left it in the record all the same, and the slot is then kept.
            if matches!(record_hold(record), Ok(None)) {
                kept(&self.attached).remove(&request.slot);
            }
            return answer;
        }
        let outcome = self.attach_steps(request, name, backend, record).await;
        let outcome = settle(
            record,
            &request.operation_id,
            ATTACH_STEP,
            outcome,
            VolumeAttachOutcome::Unknown,
        );
        // Free only once the record says that the slot holds nothing.
        if holds(outcome.disk()).is_none() {
            kept(&self.attached).remove(&request.slot);
        }
        Ok(outcome)
    }

    async fn attach_steps<S: RecordStore>(
        &mut self,
        request: &AttachVolume,
        name: &str,
        backend: Box<dyn DriveBackend>,
        record: &mut OperationRecord<S>,
    ) -> VolumeAttachOutcome {
        match self.guest.check_path(&request.path).await {
            Ok(()) => {}
            Err(GuestError::PathNotEmpty) => return VolumeAttachOutcome::PathNotEmpty,
            Err(error) => {
                tracing::warn!(operation_id = %request.operation_id, %error, "the guest did not check the mount path");
                return VolumeAttachOutcome::MountFailed {
                    disk: DiskAfter::NeverConnected,
                };
            }
        }
        // From the next step on the sandbox may get the disk and write to
        // it. The volume keeps that fact for good, and it is durable before
        // the disk connects, so that nothing makes a file system on the
        // volume again.
        if let Err(error) = record.mark_attached_once() {
            tracing::warn!(operation_id = %request.operation_id, %error, "the volume was not marked as attached once");
            return VolumeAttachOutcome::DeviceAttachFailed {
                disk: DiskAfter::NeverConnected,
            };
        }
        if let Err(error) = self
            .slots
            .attach(request.slot, request.access, name, backend)
            .await
        {
            tracing::warn!(operation_id = %request.operation_id, slot = request.slot, %error, "the disk did not get into the slot");
            return attach_error_outcome(&error);
        }
        let mount = GuestMount {
            slot: request.slot,
            volume_id: request.volume_id.clone(),
            filesystem_uuid: request.filesystem_uuid.clone(),
            path: request.path.clone(),
            subpath: request.subpath.clone(),
        };
        let call = GuestCall {
            counter: request.counter,
            leaving: false,
        };
        self.before_guest_call(request.slot, call);
        let Err(error) = self.guest.mount(&mount).await else {
            return VolumeAttachOutcome::Attached;
        };
        tracing::warn!(operation_id = %request.operation_id, slot = request.slot, %error, "the guest did not mount the disk");
        let unmount = GuestUnmount {
            slot: request.slot,
            volume_id: request.volume_id.clone(),
            path: request.path.clone(),
        };
        let disk = match self.take_out(&unmount, request.counter).await {
            Ok(()) => DiskAfter::Disconnected,
            Err(_) => DiskAfter::Unknown,
        };
        VolumeAttachOutcome::MountFailed { disk }
    }

    /// Unmounts the volume in the guest and takes its disk out of the slot.
    /// When the guest does not unmount, the disk stays where it was, and
    /// the command has one answer, the first time and each time after:
    /// `UnmountFailed` of a slot that was certain, `Unknown` of any other.
    /// The record says "in use" only from a proof, a step that the
    /// hypervisor answered, and never from a failure: a record that says
    /// "in use" makes a node that starts again take the slot as certain.
    ///
    /// The record is used as in [`attach_volume`](Self::attach_volume). A
    /// detach of a volume that nothing holds, or of a slot that is kept for
    /// an attach and has no disk in it, asks nothing of the guest and is
    /// answered in one write. A detach of a kept slot whose volume's record
    /// names the hold of another sandbox, or of another attach, takes no
    /// step and writes no more than its counter. The slot stays kept, but
    /// for one case: under the hold of another sandbox the slot that the
    /// command names is free from then on when no disk is in it. A
    /// detach can be an operation of its own, or a second command of the
    /// operation that attached. After it the record refuses each attach
    /// whose counter is not above the detach's, also the attach it undid.
    pub async fn detach_volume<S: RecordStore>(
        &mut self,
        request: &DetachVolume,
        record: &mut OperationRecord<S>,
    ) -> Result<VolumeDetachOutcome, RecordError> {
        let input = written(&DetachInput::of(&self.sandbox_id, request))?;
        let command = Command {
            counter: request.counter,
            operation_id: &request.operation_id,
            step: DETACH_STEP,
            input: &input,
        };
        if let Some(answer) = recorded(record.check(&command), VolumeDetachOutcome::Unknown) {
            // As in an attach: the slot that this detach emptied is free
            // once the answer that says so is durable.
            if matches!(&answer, Ok(outcome) if holds(outcome.disk()).is_none())
                && let Some((unmount, true)) = self.held(request)
            {
                kept(&self.attached).remove(&unmount.slot);
            }
            return answer;
        }
        let nothing_held = VolumeDetachOutcome::AttachmentNotFound {
            disk: DiskAfter::Disconnected,
        };
        let Some((unmount, named)) = self.held(request) else {
            // No slot of this sandbox holds the volume, and the record may
            // still name a hold. As in an attach: that record stays.
            if let Some(disk) = self.hold_of(&request.volume_id, record)? {
                record.saw(request.counter)?;
                return Ok(VolumeDetachOutcome::AttachmentNotFound { disk });
            }
            // Nothing holds the volume. A record that said "started" would
            // hold the slot that the command names, and that slot can be
            // another volume's.
            return answer_at_once(record, &command, nothing_held, VolumeDetachOutcome::Unknown);
        };
        let slot = unmount.slot;
        // The slot stays kept, and the record stays: of the attach that the
        // command does not name, or of the hold that the record names.
        if !named || !self.record_is_of(slot, record)? {
            // One kept slot goes all the same: the one that the command
            // names, with no disk in it, when another sandbox holds the
            // volume. Its attach holds nothing, and the slot would else
            // stay kept for as long as the other sandbox holds the volume.
            // A slot with a disk in it stays kept: only a detach that takes
            // the disk out frees it.
            let free = named
                && self.slots.state(slot) == SlotState::Empty
                && record_hold(record)?.is_some_and(|hold| hold.sandbox_id != self.sandbox_id);
            record.saw(request.counter)?;
            if free {
                kept(&self.attached).remove(&slot);
            }
            return Ok(VolumeDetachOutcome::AttachmentNotFound {
                disk: self.disk_in(slot),
            });
        }
        let outcome = if self.slots.state(slot) == SlotState::Empty {
            // The slot is kept for the attach and no disk is in it, so no
            // step is due.
            answer_at_once(record, &command, nothing_held, VolumeDetachOutcome::Unknown)?
        } else {
            if let Some(answer) = recorded(record.begin(&command), VolumeDetachOutcome::Unknown) {
                return answer;
            }
            let outcome = match self.take_out(&unmount, request.counter).await {
                Ok(()) => VolumeDetachOutcome::Detached,
                // One command has one answer. "In use" is true only of a
                // slot that was certain before the command: of any other
                // slot the caller gets `Unknown`, and the record keeps it.
                Err(VolumeDetachOutcome::UnmountFailed)
                    if self.disk_in(slot) != DiskAfter::InUse =>
                {
                    VolumeDetachOutcome::Unknown
                }
                Err(outcome) => outcome,
            };
            settle(
                record,
                &request.operation_id,
                DETACH_STEP,
                outcome,
                VolumeDetachOutcome::Unknown,
            )
        };
        // Free only once the record says that the slot holds nothing.
        if holds(outcome.disk()).is_none() {
            kept(&self.attached).remove(&slot);
        }
        Ok(outcome)
    }

    // What the guest must unmount of the slot that is kept for the request's
    // volume, and whether the request names that slot, its path and the
    // attach that it is kept for.
    fn held(&self, request: &DetachVolume) -> Option<(GuestUnmount, bool)> {
        kept(&self.attached)
            .iter()
            .find(|(_, attached)| attached.volume_id == request.volume_id)
            .map(|(slot, attached)| {
                let named = *slot == request.slot
                    && attached.path == request.path
                    && attached.operation_id == request.attach_operation_id;
                let unmount = GuestUnmount {
                    slot: *slot,
                    volume_id: attached.volume_id.clone(),
                    path: attached.path.clone(),
                };
                (unmount, named)
            })
    }

    // Where the disk of a slot that this sandbox holds is: in use only when
    // the hypervisor serves it for certain.
    fn disk_in(&self, slot: u8) -> DiskAfter {
        if self.slots.state(slot) == SlotState::Attached {
            DiskAfter::InUse
        } else {
            DiskAfter::Unknown
        }
    }

    // The slot's answer says what a call names before the call goes.
    fn before_guest_call(&self, slot: u8, call: GuestCall) {
        if let Some(attached) = kept(&self.attached).get_mut(&slot) {
            attached.guest_call = Some(call);
        }
    }

    // Unmount in the guest, then the slot step. The caller gives the slot to
    // another volume only after the answer is written.
    async fn take_out(
        &mut self,
        unmount: &GuestUnmount,
        counter: u64,
    ) -> Result<(), VolumeDetachOutcome> {
        let slot = unmount.slot;
        // Also when the unmount fails or is cut: a call to mount that the
        // guest gets late must mount nothing after it.
        let call = GuestCall {
            counter,
            leaving: true,
        };
        self.before_guest_call(slot, call);
        if let Err(error) = self.guest.unmount(unmount).await {
            tracing::warn!(slot, %error, "the guest did not unmount the disk");
            return Err(VolumeDetachOutcome::UnmountFailed);
        }
        match self.slots.detach(slot).await {
            Ok(()) => Ok(()),
            Err(error) if error.disconnected() => {
                tracing::warn!(slot, %error, "the disk is out of the slot");
                Ok(())
            }
            Err(error) => {
                tracing::warn!(slot, %error, "the disk did not get out of the slot");
                Err(VolumeDetachOutcome::DeviceDetachFailed)
            }
        }
    }
}
