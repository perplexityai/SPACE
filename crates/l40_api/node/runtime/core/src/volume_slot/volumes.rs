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

use std::collections::BTreeMap;
use std::future::Future;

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
    /// The file system the disk must hold.
    pub filesystem_uuid: String,
    /// Where the guest mounts it.
    pub path: String,
    /// The directory of the file system to mount, when it is not the root.
    pub subpath: Option<String>,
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

    /// Unmounts what is mounted at `path`. Succeeds when nothing is.
    fn unmount(&self, path: &str) -> impl Future<Output = Result<(), GuestError>> + Send;
}

/// One command to attach a volume.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttachVolume {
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
    /// the volume's record names. The command is refused and did nothing,
    /// so this answer does not prove that the volume is attached. `disk` is
    /// [`DiskAfter::InUse`] only when the hold is certain.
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

struct Attached {
    operation_id: String,
    volume_id: String,
    path: String,
}

/// The volumes of one sandbox.
pub struct SandboxVolumes<H, V, G> {
    sandbox_id: String,
    slots: VolumeSlots<H, V>,
    guest: G,
    attached: BTreeMap<u8, Attached>,
}

impl<H: SlotHost, V: SlotHypervisor, G: GuestVolumes> SandboxVolumes<H, V, G> {
    pub fn new(sandbox_id: impl Into<String>, slots: VolumeSlots<H, V>, guest: G) -> Self {
        Self {
            sandbox_id: sandbox_id.into(),
            slots,
            guest,
            attached: BTreeMap::new(),
        }
    }

    pub fn slot_state(&self, slot: u8) -> SlotState {
        self.slots.state(slot)
    }

    /// Takes what a record says that this sandbox holds, with no call on
    /// the guest, the jail or the hypervisor. For a node that started again
    /// while the sandbox ran: call it once for each record whose
    /// [`recorded_hold`] is of this sandbox, before any command. `backend`
    /// is the disk of the record's volume. Answers what the slot holds
    /// now; see [`VolumeSlots::restore`].
    pub fn restore(
        &mut self,
        hold: &RecordedHold,
        backend: Box<dyn DriveBackend>,
    ) -> Result<SlotState, RestoreError> {
        if hold.sandbox_id != self.sandbox_id {
            return Err(RestoreError::OtherSandbox);
        }
        let state = self
            .slots
            .restore(hold.slot, backend, hold.confirmed)
            .map_err(RestoreError::Slot)?;
        self.attached.insert(
            hold.slot,
            Attached {
                operation_id: hold.attach_operation_id.clone(),
                volume_id: hold.volume_id.clone(),
                path: hold.path.clone(),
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
    // of another one on the node, so a second attach would lose the first.
    fn hold_of<S: RecordStore>(
        &self,
        volume_id: &str,
        record: &OperationRecord<S>,
    ) -> Result<Option<DiskAfter>, RecordError> {
        let slot = self
            .attached
            .iter()
            .find(|(_, attached)| attached.volume_id == volume_id);
        if let Some((slot, _)) = slot {
            return Ok(Some(self.disk_in(*slot)));
        }
        let Some(recorded) = record.recorded()? else {
            return Ok(None);
        };
        Ok(recorded_hold(&recorded)?.map(|hold| {
            if hold.confirmed {
                DiskAfter::InUse
            } else {
                DiskAfter::Unknown
            }
        }))
    }

    /// Puts the disk behind `backend` into the slot and mounts it in the
    /// guest. The guest is asked about the path before the disk connects.
    /// When the guest does not mount, the disk is taken out again.
    ///
    /// `record` is the record of the request's volume. The command is
    /// written to it before the first step, and the answer after the last.
    /// The same command again gets the written answer and nothing is done.
    /// When it has no answer, because the call was dropped or the node
    /// stopped, the answer is [`VolumeAttachOutcome::Unknown`]. A command
    /// that the record refuses is an `Err`, and nothing is done for it.
    pub async fn attach_volume<S: RecordStore>(
        &mut self,
        request: &AttachVolume,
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
            return answer;
        }
        // The record of a held volume says which slot holds it. A new
        // command must not take its place.
        if let Some(disk) = self.hold_of(&request.volume_id, record)? {
            record.saw(request.counter)?;
            return Ok(VolumeAttachOutcome::VolumeAlreadyAttached { disk });
        }
        if let Some(answer) = recorded(record.begin(&command), VolumeAttachOutcome::Unknown) {
            return answer;
        }
        let outcome = self.attach_steps(request, backend, record).await;
        Ok(settle(
            record,
            &request.operation_id,
            ATTACH_STEP,
            outcome,
            VolumeAttachOutcome::Unknown,
        ))
    }

    async fn attach_steps<S: RecordStore>(
        &mut self,
        request: &AttachVolume,
        backend: Box<dyn DriveBackend>,
        record: &mut OperationRecord<S>,
    ) -> VolumeAttachOutcome {
        if let Err(error) = self.slots.check_free(request.slot) {
            return attach_error_outcome(&error);
        }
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
        // Kept from before the disk connects, so that a call dropped from
        // here on leaves what a detach needs.
        self.attached.insert(
            request.slot,
            Attached {
                operation_id: request.operation_id.clone(),
                volume_id: request.volume_id.clone(),
                path: request.path.clone(),
            },
        );
        if let Err(error) = self
            .slots
            .attach(request.slot, request.access, backend)
            .await
        {
            if error.slot_unchanged() {
                self.attached.remove(&request.slot);
            }
            tracing::warn!(operation_id = %request.operation_id, slot = request.slot, %error, "the disk did not get into the slot");
            return attach_error_outcome(&error);
        }
        let mount = GuestMount {
            slot: request.slot,
            filesystem_uuid: request.filesystem_uuid.clone(),
            path: request.path.clone(),
            subpath: request.subpath.clone(),
        };
        let Err(error) = self.guest.mount(&mount).await else {
            return VolumeAttachOutcome::Attached;
        };
        tracing::warn!(operation_id = %request.operation_id, slot = request.slot, %error, "the guest did not mount the disk");
        let disk = match self.take_out(request.slot, &request.path).await {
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
            return answer;
        }
        let held = self.held(request);
        // As in an attach: the record of a volume that stays held stays.
        if let Some((slot, _, false)) = &held {
            record.saw(request.counter)?;
            return Ok(VolumeDetachOutcome::AttachmentNotFound {
                disk: self.disk_in(*slot),
            });
        }
        // No slot of this sandbox holds the volume, and the record may still
        // name a hold. A detach written over it would lose the one record of
        // that hold, and the next attach would put the disk into a second
        // slot.
        if held.is_none()
            && let Some(disk) = self.held_elsewhere(record)?
        {
            record.saw(request.counter)?;
            return Ok(VolumeDetachOutcome::AttachmentNotFound { disk });
        }
        if let Some(answer) = recorded(record.begin(&command), VolumeDetachOutcome::Unknown) {
            return answer;
        }
        let outcome = match held {
            Some((slot, path, _)) => match self.take_out(slot, &path).await {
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
            },
            None => VolumeDetachOutcome::AttachmentNotFound {
                disk: DiskAfter::Disconnected,
            },
        };
        Ok(settle(
            record,
            &request.operation_id,
            DETACH_STEP,
            outcome,
            VolumeDetachOutcome::Unknown,
        ))
    }

    // The slot that holds the request's volume and the path of its mount,
    // and whether the request names that slot, that path and the attach that
    // filled the slot.
    fn held(&self, request: &DetachVolume) -> Option<(u8, String, bool)> {
        self.attached
            .iter()
            .find(|(_, attached)| attached.volume_id == request.volume_id)
            .map(|(slot, attached)| {
                let named = *slot == request.slot
                    && attached.path == request.path
                    && attached.operation_id == request.attach_operation_id;
                (*slot, attached.path.clone(), named)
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

    // Where the record says that the volume's disk is, when the record names
    // a hold that no slot of this sandbox stands for: a hold of another
    // sandbox of the node, or one of this sandbox that it did not take again
    // after the node started. `None` when a detach may write over the
    // record: it names no hold, or it names an attach of this sandbox that
    // has no answer. This sandbox keeps a volume from before its disk
    // connects, so such an attach did not connect the disk.
    fn held_elsewhere<S: RecordStore>(
        &self,
        record: &OperationRecord<S>,
    ) -> Result<Option<DiskAfter>, RecordError> {
        let Some(recorded) = record.recorded()? else {
            return Ok(None);
        };
        let Some(hold) = recorded_hold(&recorded)? else {
            return Ok(None);
        };
        if hold.sandbox_id == self.sandbox_id && !hold.confirmed {
            return Ok(None);
        }
        Ok(Some(if hold.confirmed {
            DiskAfter::InUse
        } else {
            DiskAfter::Unknown
        }))
    }

    // Unmount in the guest, then the slot step. The slot's record goes only
    // when the hypervisor serves the placeholder.
    async fn take_out(&mut self, slot: u8, path: &str) -> Result<(), VolumeDetachOutcome> {
        if let Err(error) = self.guest.unmount(path).await {
            tracing::warn!(slot, %error, "the guest did not unmount the disk");
            return Err(VolumeDetachOutcome::UnmountFailed);
        }
        match self.slots.detach(slot).await {
            Ok(()) => {}
            Err(error) if error.disconnected() => {
                tracing::warn!(slot, %error, "the disk is out of the slot");
            }
            Err(error) => {
                tracing::warn!(slot, %error, "the disk did not get out of the slot");
                return Err(VolumeDetachOutcome::DeviceDetachFailed);
            }
        }
        self.attached.remove(&slot);
        Ok(())
    }
}
