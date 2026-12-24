//! The work of an `attach_volume` operation: attach one volume to one sandbox
//! and mount it at a path of that sandbox. The attach includes the mount, so a
//! mount that fails fails the operation.
//!
//! Three seams carry the work. [`MountStateStore`] keeps the state of the
//! volume: `available`, `attaching`, `attached` or `failed_bound`.
//! [`MountTargets`] tells where a sandbox runs. [`VolumeMountNode`] is the
//! node of the sandbox, which makes the file system of a new volume, attaches
//! the device and mounts it in the guest.
//!
//! The request that asks for a mount reserves the volume with
//! [`MountStateStore::reserve`], so a second mount of the volume is refused
//! at once. [`VolumeMountOperationExecutor`] then does the mount in steps.
//! The store holds how far the mount is, so an attempt that follows another
//! goes on where that one stopped:
//!
//! 1. The guest checks that the mount path is empty and answers the user
//!    that owns a new file system. A volume whose file system is made is
//!    mounted only where that user is the owner it was made for. The check
//!    changes nothing, so a mount that ends here is cancelled and its volume
//!    is `available` again.
//! 2. The store records that the node is asked, with the node, the UUID of
//!    the file system and its owner. From here on the node may have changed
//!    the disk or the sandbox. Every failure leaves the volume
//!    `failed_bound` to its sandbox, and nothing here takes it out of that
//!    state: that is the work of a cleanup that this module does not have.
//! 3. The node makes the file system of a volume that has none, for the
//!    owner that the store holds, and the store records that. The guest is
//!    asked nothing after step 1, so each repeat of the command carries the
//!    same owner.
//! 4. The node attaches the disk and mounts it, and the store records the
//!    volume as `attached`.
//!
//! [`failed_mount`] is the one place that tells how each failure ends.
//!
//! An attempt runs under the claim of its operation, and each write of the
//! store carries that claim: the store makes no write for a claim that does
//! not hold the operation. The write that ends the mount ends the operation
//! too, in the same step, so the two never differ: see [`MountEnd`].
//!
//! [`admission`] decides whether a request for a mount is accepted.

use std::{fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_public_api::{
    OperationId, OperationState, PublicErrorCode, PublicSandboxId, PublicVolumeId,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// The types of a volume's state, for a store or a node that another crate
// builds: the module that defines them is private to this crate.
pub use crate::routes::public::volumes::{
    VolumeAccess, VolumeAttachment, VolumeFailureReason, VolumeState,
};
use crate::{
    public_operation_driver::{OperationEnd, OperationExecution, PublicOperationExecutionResult},
    public_operations::{ClaimedPublicOperation, PublicOperationRequeueReason},
};

pub mod admission;
#[cfg(any(test, feature = "test-support"))]
pub mod fakes;
#[cfg(test)]
mod tests;

/// How long one attempt waits for the node, over all its commands after the
/// store recorded that the node is asked, before it gives the mount up.
pub const VOLUME_MOUNT_NODE_DEADLINE: Duration = Duration::from_secs(120);

/// How long one ask of the check of the mount path waits for the guest.
pub const VOLUME_MOUNT_CHECK_DEADLINE: Duration = Duration::from_secs(30);

/// How many times one attempt asks the guest to check the mount path when
/// the guest gives no answer. The check changes nothing, so it is safe to
/// ask again.
const PATH_CHECK_ASKS: u32 = 2;

/// How long an operation waits before its next attempt when the state store
/// did not answer.
const STORE_RETRY_AFTER: Duration = Duration::from_secs(5);

/// The result of an attempt that waits: the operation is queued for its next
/// attempt, and the wait spends none of its attempts. A wait that spent them
/// would let the last one end the operation as failed while its volume is
/// still `attaching` and holds its slot, with no attempt left to end the
/// mount.
fn waiting(progress: &'static str) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::workflow_progress(progress, STORE_RETRY_AFTER)
}

/// The place of a sandbox that a mounted disk takes. A sandbox boots with a
/// fixed number of them, counted from zero. The reservation of a volume
/// chooses the slot; a caller of the public API never names one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MountSlot(u16);

impl MountSlot {
    pub const fn new(index: u16) -> Self {
        Self(index)
    }

    pub const fn index(self) -> u16 {
        self.0
    }
}

/// One mount of a volume in a sandbox, as the caller asked for it. It is the
/// payload of an `attach_volume` operation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeMount {
    pub volume_id: PublicVolumeId,
    pub sandbox_id: PublicSandboxId,
    /// The mount path in the sandbox, in the canonical form of admission.
    pub path: String,
    /// The directory of the volume to mount, in the canonical form of
    /// admission; `None` mounts the root of the volume.
    pub subpath: Option<String>,
    pub access: VolumeAccess,
}

// The two paths are the caller's text. Keep them out of logs, as the path
// types of the guest do.
impl fmt::Debug for VolumeMount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VolumeMount")
            .field("volume_id", &self.volume_id)
            .field("sandbox_id", &self.sandbox_id)
            .field("path", &"<redacted>")
            .field("subpath", &self.subpath.as_ref().map(|_| "<redacted>"))
            .field("access", &self.access)
            .finish()
    }
}

/// The claim of a volume for one mount.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountReservation {
    pub org_id: OrgId,
    /// The operation that does the mount.
    pub operation_id: OperationId,
    pub mount: VolumeMount,
    /// How many slots of the sandbox the mount may choose from. The
    /// reservation takes the lowest free one below this number.
    pub slots: u16,
}

/// What a reservation gave its mount. The store holds it and the operation
/// does not: an operation is stored before its volume is reserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReservedMount {
    /// The slot of the sandbox that the disk takes.
    pub slot: MountSlot,
    /// The count of the reservations of the volume, this one included. Each
    /// command to the node carries it, so a node can refuse a command that is
    /// older than one it has seen for the volume.
    pub operation_counter: u64,
}

/// What the store holds once the node is asked to work on a volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeAsked {
    /// The node that is asked. A mount asks one node only.
    pub node_id: NodeId,
    /// The UUID of the file system of the volume. The store keeps the first
    /// one it is given for a volume, for every mount of it.
    pub filesystem_uuid: Uuid,
    /// The owner that the file system is made for. The store keeps the
    /// first one it is given for a file system, and never changes the owner
    /// of one that is made.
    pub owner: FileSystemOwner,
    /// Whether the store holds that the file system is made.
    pub formatted: bool,
}

/// How far the mount of an operation is, as the store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountRecord {
    pub reserved: ReservedMount,
    /// The owner that the file system of the volume was made for; `None`
    /// while the store does not hold that it is made.
    pub made_for: Option<FileSystemOwner>,
    /// `None` until [`MountStateStore::mark_node_asked`] is recorded.
    pub node_asked: Option<NodeAsked>,
    /// `None` while the volume is `attaching`.
    pub outcome: Option<MountOutcome>,
}

/// Names one reservation in the calls that follow [`MountStateStore::reserve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountReservationKey {
    pub org_id: OrgId,
    pub volume_id: PublicVolumeId,
    pub operation_id: OperationId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReserveMountError {
    #[error("the organization has no such volume")]
    VolumeNotFound,
    /// The volume is not `available`: it is mounted, a mount of it is in
    /// progress, or a failed mount still binds it.
    #[error("the volume is in use")]
    VolumeInUse,
    /// The path equals, contains or is inside the path of another mount of
    /// the same sandbox.
    #[error("the path overlaps another mount of the sandbox")]
    PathOverlap,
    /// Every slot the mount may choose from is held by a mount of the
    /// sandbox.
    #[error("the sandbox has no free slot")]
    NoFreeSlot,
    #[error("the volume state store is temporarily unavailable")]
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MountStateError {
    /// The volume holds no reservation of this operation.
    #[error("the volume holds no reservation of this operation")]
    NotReserved,
    /// [`MountStateStore::mark_node_asked`] named another node than the one
    /// that the store holds as asked.
    #[error("another node is asked to mount the volume")]
    OtherNode,
    /// [`MountStateStore::cancel`] came after the node was asked.
    #[error("the node is asked to mount the volume")]
    NodeAsked,
    /// [`MountStateStore::confirm`] came before the store held that the file
    /// system is made.
    #[error("the file system of the volume is not recorded as made")]
    NotFormatted,
    /// The sandbox of the mount is deleted. The calls that move a mount on
    /// answer it and change nothing: [`MountStateStore::mark_node_asked`],
    /// [`MountStateStore::confirm_formatted`] and
    /// [`MountStateStore::confirm`]. A call that ends a mount never answers
    /// it, so a mount of a deleted sandbox still has an end.
    #[error("the sandbox of the mount is deleted")]
    SandboxGone,
    /// The organization has no such volume.
    #[error("the organization has no such volume")]
    VolumeNotFound,
    /// The claim that the write carries does not hold the operation: another
    /// claimant took the operation, or the operation has ended. The write
    /// changes nothing.
    #[error("the claim does not hold the operation of the mount")]
    ClaimLost,
    #[error("the volume state store is temporarily unavailable")]
    Unavailable,
}

/// How the mount of a reservation ended, as the store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MountOutcome {
    Attached,
    /// The mount failed and the volume is `available` again.
    Cancelled,
    FailedBound(VolumeFailureReason),
}

/// The end of an operation whose volume is mounted, for the store to write
/// in the step that records the mount. The operation of a mount has no
/// result, so the store ends it with none: a read of the volume gives the
/// path, the access and the id of the operation.
#[derive(Debug, Clone, PartialEq)]
pub struct OperationSuccess {
    /// The claim of the attempt that ends the operation.
    pub claim_token: String,
    pub progress_message: String,
}

/// The end of an operation whose mount failed, for the store to write in
/// the step that records the failure.
#[derive(Debug, Clone, PartialEq)]
pub struct OperationFailure {
    /// The claim of the attempt that ends the operation.
    pub claim_token: String,
    pub progress_message: String,
    pub terminal_error_code: PublicErrorCode,
    pub terminal_error_json: serde_json::Value,
}

/// What a call that ends a mount did.
#[derive(Debug, Clone, PartialEq)]
pub enum MountEnd {
    /// The call recorded its outcome for the volume and ended the operation
    /// with the end that it carried. The two are one step: the step that
    /// answers this has written both, and no other step writes one of them.
    Ended(OperationEnd),
    /// The store held this outcome for the reservation before the call. The
    /// call changed nothing: not the volume and not the operation.
    Recorded(MountOutcome),
}

pub type MountStateFuture<'a, T, E> = Pin<Box<dyn Future<Output = Result<T, E>> + Send + 'a>>;

/// The state of volumes through a mount. Each call is one atomic step, and a
/// store that replicas share must hold that across replicas and restarts.
///
/// The calls that follow [`Self::reserve`] answer
/// [`MountStateError::VolumeNotFound`] for a volume that the organization
/// does not have.
///
/// Each of those calls that writes carries the claim of the attempt that
/// makes it. A write for a volume that the operation holds as `attaching`
/// is made only while the claim holds the operation. Else it is refused as
/// [`MountStateError::ClaimLost`] and changes nothing, so an attempt that
/// another one took over writes no more.
///
/// The three calls that end a mount, [`Self::confirm`], [`Self::fail`] and
/// [`Self::cancel`], also end the operation, with the end that they carry
/// and in the same step: both are written or neither is. A store on a
/// database does the two writes in one transaction, and answers
/// [`MountEnd::Ended`] only after the commit of that transaction returned.
/// A store that does not know whether its commit took effect answers
/// [`MountStateError::Unavailable`]; the next attempt, if the operation
/// still has one, reads what the store holds.
pub trait MountStateStore: Send + Sync {
    /// Take an `available` volume of the organization to `attaching`, with
    /// the mount as its attachment and the operation as its latest one.
    ///
    /// A volume serves one mount at a time, so a volume in any other state is
    /// refused as [`ReserveMountError::VolumeInUse`]. This check is the only
    /// place that holds the rule. A sandbox may hold several mounts, of
    /// several volumes, when no two of their paths overlap.
    ///
    /// The mount takes the lowest free slot of its sandbox and holds it until
    /// [`Self::cancel`] frees it, so a mount that is `failed_bound` keeps its
    /// slot. The answer carries the slot and the count of the reservations of
    /// the volume.
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError>;

    /// How far the mount of the operation is. The call reads and changes
    /// nothing.
    ///
    /// A volume that the operation holds as `attaching`, `attached` or
    /// `failed_bound` has the answer. Every other volume of the
    /// organization, also one that [`Self::cancel`] freed from the
    /// operation, answers [`MountStateError::NotReserved`].
    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError>;

    /// Record, for a volume that the operation holds as `attaching`, that
    /// the node is asked to work on it. The call comes before the first
    /// command that can change the disk or the sandbox.
    ///
    /// Each of the node, the UUID and the owner is written only where the
    /// store holds none, in one step, and the answer is what the store holds
    /// after the call. So a second call of an operation finds the node, the
    /// UUID and the owner of the first, and a volume that was mounted before
    /// keeps the UUID and the owner of its file system. A call that names
    /// another node than the one the store holds is refused as
    /// [`MountStateError::OtherNode`] and changes nothing.
    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError>;

    /// Record that the node made the file system of the volume. The fact is
    /// written once and stays for every later mount of the volume.
    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError>;

    /// Record that the node mounted the volume, `attaching` to `attached`,
    /// and end the operation as `succeeded` with `end`. A volume whose file
    /// system is not recorded as made is refused as
    /// [`MountStateError::NotFormatted`].
    ///
    /// The outcome that the store first recorded for a reservation stands.
    /// Each of the three calls that end a mount answers it as
    /// [`MountEnd::Recorded`] and changes nothing: a second confirmation
    /// finds [`MountOutcome::Attached`], and a confirmation that follows a
    /// recorded failure finds that failure.
    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError>;

    /// Record a failure of a mount whose node was asked, `attaching` to
    /// `failed_bound` with the reason, and end the operation as `failed`
    /// with `end`. The volume keeps its attachment.
    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError>;

    /// Record a failure of a mount whose node was not asked, and end the
    /// operation as `failed` with `end`: `attaching` to `available`, without
    /// the attachment and its slot, and with the operation as the latest one
    /// of the volume. Once the node is asked the call is refused as
    /// [`MountStateError::NodeAsked`]: it writes nothing and does not end
    /// the operation. It frees no volume that is `attached` or
    /// `failed_bound`.
    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError>;
}

/// The owner of the root directory of a new file system, as the numbers of
/// the guest: the user that a process of the sandbox runs as when it names
/// no user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSystemOwner {
    pub uid: u32,
    pub gid: u32,
}

/// Where the sandbox of a mount runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MountTarget {
    pub node_id: NodeId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MountTargetError {
    #[error("the organization has no such sandbox")]
    SandboxNotFound,
    #[error("the sandbox records are temporarily unavailable")]
    Unavailable,
}

/// The records of sandboxes, as far as a mount reads them.
pub trait MountTargets: Send + Sync {
    fn target(
        &self,
        org_id: OrgId,
        sandbox_id: PublicSandboxId,
    ) -> MountStateFuture<'_, MountTarget, MountTargetError>;
}

/// The question whether the path of a mount is empty in the guest, and who
/// owns a new file system there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountPathCheck {
    pub org_id: OrgId,
    pub node_id: NodeId,
    pub operation_id: OperationId,
    pub mount: VolumeMount,
}

/// The command to make the file system of a volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MakeFileSystemCommand {
    pub org_id: OrgId,
    pub node_id: NodeId,
    pub operation_id: OperationId,
    /// See [`ReservedMount::operation_counter`].
    pub operation_counter: u64,
    pub volume_id: PublicVolumeId,
    pub filesystem_uuid: Uuid,
    /// The owner that the store holds for the file system: the one that the
    /// guest answered before the node was asked. The node holds no such
    /// number of its own.
    pub owner: FileSystemOwner,
}

/// The command to attach a volume and mount it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeMountNodeRequest {
    pub org_id: OrgId,
    pub node_id: NodeId,
    pub operation_id: OperationId,
    pub mount: VolumeMount,
    pub reserved: ReservedMount,
    /// The file system that the disk must hold.
    pub filesystem_uuid: Uuid,
}

/// The text of the UUID of a file system in a command to a node: lower case
/// with hyphens. The guest takes no other form, so each caller that writes a
/// command for a node takes the text from here.
pub fn filesystem_uuid_text(filesystem_uuid: Uuid) -> String {
    filesystem_uuid.as_hyphenated().to_string()
}

/// The text of the node about a step that it did not finish, for the one
/// that calls the node. It can name a path of the sandbox, so `Debug` shows
/// none of it and a log line of the error does not carry it.
#[derive(Clone, PartialEq, Eq)]
pub struct NodeDetail(pub String);

impl fmt::Debug for NodeDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NodeDetail(..)")
    }
}

/// A step that the node did not finish. No text of this error holds the
/// `detail` of the node, and it never reaches the caller.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VolumeMountNodeError {
    /// The mount path holds files.
    #[error("the mount path is not empty")]
    PathNotEmpty,
    /// The guest could not tell whether the mount path is empty.
    #[error("the mount path was not checked")]
    CheckFailed { detail: NodeDetail },
    /// The guest has no user that owns a new file system.
    #[error("the guest has no default user")]
    NoDefaultUser,
    /// The file system was not made.
    #[error("the file system was not made")]
    FormatFailed { detail: NodeDetail },
    /// The sandbox has no free place for a disk, or the place that the
    /// store chose is taken: the store and the node differ.
    #[error("the sandbox has no free place for the disk")]
    NoFreeSlot,
    /// The disk could not be connected to the sandbox.
    #[error("the disk was not attached")]
    AttachFailed { detail: NodeDetail },
    /// The disk was connected and the mount in the guest failed.
    #[error("the mount failed")]
    MountFailed { detail: NodeDetail },
    /// The node holds a command of a later operation for the volume and did
    /// nothing for this one.
    #[error("the node holds a later command for the volume")]
    Superseded,
}

pub type VolumeMountNodeFuture<'a, T = ()> =
    Pin<Box<dyn Future<Output = Result<T, VolumeMountNodeError>> + Send + 'a>>;

/// The node of a sandbox.
///
/// An operation may run more than once, so the same command may arrive
/// again. The node keeps the answer it gave to a command of an operation,
/// gives it again and does nothing new. The call is the kind of the command:
/// the same operation sends one command of each kind.
///
/// A command that changes something carries the counter of its reservation.
/// The node does nothing for a command whose counter is lower than the
/// highest it took for the volume, and answers `Superseded`.
pub trait VolumeMountNode: Send + Sync {
    /// Ask the guest whether the mount path is empty. `Ok` means that it
    /// is, and holds the owner of a new file system. The call changes
    /// nothing in the sandbox and nothing on the disk.
    fn check_path(&self, check: MountPathCheck) -> VolumeMountNodeFuture<'_, FileSystemOwner>;

    /// Make the file system of the volume with the UUID and the owner of the
    /// command. A volume that holds a file system with that UUID is left as
    /// it is.
    fn make_file_system(&self, command: MakeFileSystemCommand) -> VolumeMountNodeFuture<'_>;

    /// Attach the volume to the sandbox with the access of the mount, then
    /// mount it at the path. `Ok` means the sandbox can use the path.
    fn attach_and_mount(&self, request: VolumeMountNodeRequest) -> VolumeMountNodeFuture<'_>;
}

/// Runs a claimed `attach_volume` operation.
#[derive(Clone)]
pub struct VolumeMountOperationExecutor {
    store: Arc<dyn MountStateStore>,
    targets: Arc<dyn MountTargets>,
    node: Arc<dyn VolumeMountNode>,
    node_deadline: Duration,
}

/// Why an attempt goes no further.
enum Stopped {
    /// The attempt ends with this result and records nothing for the mount.
    Attempt(Box<PublicOperationExecutionResult>),
    /// The mount failed, and the store must record how.
    Mount(FailedMount),
}

impl VolumeMountOperationExecutor {
    /// `node_deadline` is how long one attempt waits for the node; see
    /// [`VOLUME_MOUNT_NODE_DEADLINE`].
    pub fn new(
        store: Arc<dyn MountStateStore>,
        targets: Arc<dyn MountTargets>,
        node: Arc<dyn VolumeMountNode>,
        node_deadline: Duration,
    ) -> Self {
        Self {
            store,
            targets,
            node,
            node_deadline,
        }
    }

    /// Do the steps of the mount that the store does not hold as done, under
    /// the claim `claim_token` of the operation, and end the mount and the
    /// operation in one step of the store. The operation succeeds only when
    /// the volume is `attached`. Else it fails with
    /// `terminal_error.failure_reason`.
    ///
    /// The answer is [`OperationExecution::Ended`] when that step ended the
    /// operation: the driver records nothing more. Every other attempt
    /// answers a result for the driver to record, and has ended no mount.
    /// That result ends the operation only where no mount of it is left to
    /// end: its volume is not reserved for it or is gone (it fails before
    /// the node is called), or the store holds the outcome already (it ends
    /// with that outcome and calls no node). Every other such attempt waits
    /// for its next one, and the wait spends none of the attempts of the
    /// operation: see [`waiting`]. So no count of attempts ends an operation
    /// whose volume is `attaching`, and nothing bounds that wait in time.
    ///
    /// `operation` is one that `claim_token` held when the attempt began.
    /// The operation store hands no operation that has ended to a claim, so
    /// an attempt begins for none. An operation that another attempt ended
    /// meanwhile gets a result here that the driver does not record: for a
    /// mount that was cancelled it is an internal failure, not the failure
    /// that the operation holds.
    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
        claim_token: &str,
    ) -> OperationExecution {
        match self.attempt(operation, claim_token).await {
            Ok(end) => OperationExecution::Ended(end),
            Err(result) => OperationExecution::Result(Box::new((*result).into())),
        }
    }

    /// One attempt. `Ok` is the end that the store wrote to the operation
    /// with the outcome of the mount. `Err` is the result of an attempt that
    /// ended no mount.
    async fn attempt(
        &self,
        operation: &ClaimedPublicOperation,
        claim_token: &str,
    ) -> Result<OperationEnd, Box<PublicOperationExecutionResult>> {
        let mount = match serde_json::from_value::<VolumeMount>(operation.payload.clone()) {
            Ok(mount) => mount,
            Err(error) => {
                tracing::error!(
                    operation_id = %operation.id,
                    %error,
                    "volume mount operation has an unreadable payload"
                );
                // The payload names the volume, so this attempt can end no
                // mount. The operation waits for an attempt that reads it.
                return Err(Box::new(waiting(
                    "waiting for an attempt that reads the volume mount",
                )));
            }
        };
        let key = MountReservationKey {
            org_id: operation.org_id,
            volume_id: mount.volume_id,
            operation_id: operation.id,
        };
        let step = NodeStep {
            operation,
            mount: &mount,
            claim_token,
        };
        let record = match self.store.reservation(key.clone()).await {
            Ok(record) => record,
            Err(error) => {
                return Err(step.refused(error, "waiting to read the record of the volume mount"));
            }
        };
        if let Some(outcome) = record.outcome {
            return Err(Box::new(recorded_end(outcome, None, operation, &mount)));
        }

        let mut failure = match self.ask_node(&step, &key, &record).await {
            Ok(()) => None,
            Err(Stopped::Attempt(result)) => return Err(result),
            Err(Stopped::Mount(failure)) => Some(failure),
        };
        let mut recorded = self.record_end(&step, &key, failure.as_ref()).await;
        if failure.is_none() && matches!(recorded, Err(MountStateError::SandboxGone)) {
            // The sandbox was deleted while the node worked, so the store
            // records no mount of it. The node was asked: the mount ends as
            // every failure after that does.
            let gone = step.ended(MountPhase::NodeAsked, MountFailure::SandboxGone);
            recorded = self.record_end(&step, &key, Some(&gone)).await;
            failure = Some(gone);
        }
        match recorded {
            Ok(MountEnd::Ended(end)) => Ok(end),
            Ok(MountEnd::Recorded(outcome)) => {
                Err(Box::new(recorded_end(outcome, failure, operation, &mount)))
            }
            Err(error) => {
                Err(step.refused(error, "waiting to record the outcome of the volume mount"))
            }
        }
    }

    /// Record how the mount ended, that the node mounted the volume or
    /// `failure`, and end the operation with it in the same step.
    async fn record_end(
        &self,
        step: &NodeStep<'_>,
        key: &MountReservationKey,
        failure: Option<&FailedMount>,
    ) -> Result<MountEnd, MountStateError> {
        let Some(failure) = failure else {
            let end = OperationSuccess {
                claim_token: step.claim_token.to_owned(),
                progress_message: MOUNTED.to_owned(),
            };
            return self.store.confirm(key.clone(), end).await;
        };
        let end = failed_operation(failure.operation).under(step.claim_token);
        match &failure.volume {
            VolumeAfterFailure::Available => self.store.cancel(key.clone(), end).await,
            VolumeAfterFailure::FailedBound(reason) => {
                self.store.fail(key.clone(), reason.clone(), end).await
            }
        }
    }

    /// The steps between the record of the mount and its outcome. `Ok` means
    /// that the node mounted the volume.
    async fn ask_node(
        &self,
        step: &NodeStep<'_>,
        key: &MountReservationKey,
        record: &MountRecord,
    ) -> Result<(), Stopped> {
        let NodeStep {
            operation,
            mount,
            claim_token,
        } = *step;
        let phase = if record.node_asked.is_some() {
            MountPhase::NodeAsked
        } else {
            MountPhase::BeforeNodeAsked
        };
        let target = match self
            .targets
            .target(operation.org_id, mount.sandbox_id)
            .await
        {
            Ok(target) => target,
            Err(MountTargetError::Unavailable) => {
                return Err(Stopped::Attempt(Box::new(waiting(
                    "waiting to read the sandbox of the volume mount",
                ))));
            }
            Err(MountTargetError::SandboxNotFound) => {
                return Err(step.failed(phase, MountFailure::SandboxGone));
            }
        };

        let asked = match record.node_asked {
            // An earlier attempt asked the node. The store holds the owner
            // of the file system, so the guest is asked nothing.
            Some(asked) if asked.node_id == target.node_id => asked,
            Some(_) => return Err(step.failed(phase, MountFailure::OtherNode)),
            None => {
                let owner = self.check_path(step, target.node_id).await?;
                // The mount writes nothing to the volume, so the numbers
                // tell whether the sandbox can use the path: a file system
                // that is made keeps its owner.
                if record.made_for.is_some_and(|made_for| made_for != owner) {
                    return Err(step.failed(phase, MountFailure::OtherOwner));
                }
                match self
                    .store
                    .mark_node_asked(
                        key.clone(),
                        claim_token.to_owned(),
                        target.node_id,
                        Uuid::now_v7(),
                        owner,
                    )
                    .await
                {
                    Ok(asked) => asked,
                    Err(MountStateError::OtherNode) => {
                        return Err(step.failed(MountPhase::NodeAsked, MountFailure::OtherNode));
                    }
                    // The store did not record that the node is asked, so
                    // no command goes to the node.
                    Err(MountStateError::SandboxGone) => {
                        return Err(step.failed(phase, MountFailure::SandboxGone));
                    }
                    Err(error) => {
                        return Err(Stopped::Attempt(step.refused(
                            error,
                            "waiting to record that the node is asked to mount the volume",
                        )));
                    }
                }
            }
        };

        let deadline = tokio::time::Instant::now() + self.node_deadline;
        if !asked.formatted {
            let command = MakeFileSystemCommand {
                org_id: operation.org_id,
                node_id: asked.node_id,
                operation_id: operation.id,
                operation_counter: record.reserved.operation_counter,
                volume_id: mount.volume_id,
                filesystem_uuid: asked.filesystem_uuid,
                owner: asked.owner,
            };
            step.run(deadline, self.node.make_file_system(command))
                .await?;
            match self
                .store
                .confirm_formatted(key.clone(), claim_token.to_owned())
                .await
            {
                Ok(()) => {}
                // The disk is not attached to a sandbox that is deleted.
                Err(MountStateError::SandboxGone) => {
                    return Err(step.failed(MountPhase::NodeAsked, MountFailure::SandboxGone));
                }
                Err(error) => {
                    return Err(Stopped::Attempt(
                        step.refused(error, "waiting to record the file system of the volume"),
                    ));
                }
            }
        }

        let request = VolumeMountNodeRequest {
            org_id: operation.org_id,
            node_id: asked.node_id,
            operation_id: operation.id,
            mount: mount.clone(),
            reserved: record.reserved,
            filesystem_uuid: asked.filesystem_uuid,
        };
        step.run(deadline, self.node.attach_and_mount(request))
            .await
    }

    /// Ask the guest whether the mount path is empty, before the node is
    /// asked. An ask that gets no answer is made again, up to
    /// [`PATH_CHECK_ASKS`] in all.
    async fn check_path(
        &self,
        step: &NodeStep<'_>,
        node_id: NodeId,
    ) -> Result<FileSystemOwner, Stopped> {
        let phase = MountPhase::BeforeNodeAsked;
        let mut asks_left = PATH_CHECK_ASKS;
        loop {
            asks_left -= 1;
            let check = self.node.check_path(MountPathCheck {
                org_id: step.operation.org_id,
                node_id,
                operation_id: step.operation.id,
                mount: step.mount.clone(),
            });
            match tokio::time::timeout(VOLUME_MOUNT_CHECK_DEADLINE, check).await {
                Ok(Ok(owner)) => return Ok(owner),
                Ok(Err(error)) => return Err(step.failed(phase, MountFailure::Node(&error))),
                Err(_elapsed) if asks_left > 0 => {}
                Err(_elapsed) => return Err(step.failed(phase, MountFailure::NoAnswer)),
            }
        }
    }
}

/// What the steps of one attempt share.
#[derive(Clone, Copy)]
struct NodeStep<'a> {
    operation: &'a ClaimedPublicOperation,
    mount: &'a VolumeMount,
    /// The claim under which the attempt runs the operation.
    claim_token: &'a str,
}

impl NodeStep<'_> {
    /// The result of an attempt whose call to the store was refused or not
    /// answered.
    fn refused(
        &self,
        error: MountStateError,
        progress: &'static str,
    ) -> Box<PublicOperationExecutionResult> {
        Box::new(store_refusal(error, progress, self.operation, self.mount))
    }

    /// Wait until `deadline` for the answer of the node to one command. The
    /// store holds that the node is asked.
    async fn run(
        &self,
        deadline: tokio::time::Instant,
        command: VolumeMountNodeFuture<'_>,
    ) -> Result<(), Stopped> {
        let phase = MountPhase::NodeAsked;
        match tokio::time::timeout_at(deadline, command).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(self.failed(phase, MountFailure::Node(&error))),
            Err(_elapsed) => Err(self.failed(phase, MountFailure::NoAnswer)),
        }
    }

    fn failed(&self, phase: MountPhase, failure: MountFailure<'_>) -> Stopped {
        Stopped::Mount(self.ended(phase, failure))
    }

    /// How a mount that did not finish ends, with a line in the log.
    fn ended(&self, phase: MountPhase, failure: MountFailure<'_>) -> FailedMount {
        tracing::warn!(
            operation_id = %self.operation.id,
            volume_id = %self.mount.volume_id,
            sandbox_id = %self.mount.sandbox_id,
            ?phase,
            ?failure,
            "a volume mount failed"
        );
        failed_mount(phase, failure)
    }
}

/// The end of an operation whose mount the store held as ended before this
/// attempt could end it. `failure` is what this attempt asked the store to
/// record, if it was a failure.
fn recorded_end(
    outcome: MountOutcome,
    failure: Option<FailedMount>,
    operation: &ClaimedPublicOperation,
    mount: &VolumeMount,
) -> PublicOperationExecutionResult {
    match (outcome, failure) {
        (MountOutcome::Attached, _) => mounted(),
        // The store holds the failure that this attempt found, so the
        // operation keeps its exact reason.
        (MountOutcome::FailedBound(reason), Some(failure))
            if failure.volume == VolumeAfterFailure::FailedBound(reason.clone()) =>
        {
            failed_operation(failure.operation).result()
        }
        // The store holds another failure. The operation takes the reason of
        // the volume.
        (MountOutcome::FailedBound(reason), _) => mount_failure(reason.into()).result(),
        (MountOutcome::Cancelled, Some(failure)) => failed_operation(failure.operation).result(),
        (MountOutcome::Cancelled, None) => not_reserved(operation, mount),
    }
}

/// The end of an attempt whose call to the store was refused or not
/// answered. `progress` is the progress of an operation that tries again.
/// The operation ends only where the refusal tells that no mount of it is
/// left to end.
fn store_refusal(
    error: MountStateError,
    progress: &'static str,
    operation: &ClaimedPublicOperation,
    mount: &VolumeMount,
) -> PublicOperationExecutionResult {
    match error {
        MountStateError::Unavailable => waiting(progress),
        // Another attempt of the operation asked the node meanwhile. The
        // next attempt goes on from its record.
        MountStateError::NodeAsked => waiting("waiting for another attempt of the volume mount"),
        // Another attempt holds the operation, or the operation has ended.
        // The driver writes a result only under a claim that holds its
        // operation, so it records nothing for this one.
        MountStateError::ClaimLost => waiting("the volume mount runs under another claim"),
        MountStateError::NotReserved => not_reserved(operation, mount),
        // No volume is left to change, so the operation is the one write.
        MountStateError::VolumeNotFound => TerminalError {
            message: VOLUME_NOT_FOUND,
            code: PublicErrorCode::NotFound,
            error: serde_json::json!({ "message": VOLUME_NOT_FOUND }),
        }
        .result(),
        // The steps that the store can refuse for a deleted sandbox end the
        // mount themselves, so that refusal does not come here. None of the
        // three tells that the mount has ended, so the operation waits.
        MountStateError::OtherNode
        | MountStateError::NotFormatted
        | MountStateError::SandboxGone => {
            tracing::error!(
                operation_id = %operation.id,
                volume_id = %mount.volume_id,
                sandbox_id = %mount.sandbox_id,
                %error,
                "the store refused a step of a volume mount"
            );
            waiting("waiting for the volume mount to be in the state for its next step")
        }
    }
}

/// The end of an operation whose volume the store does not hold for it.
fn not_reserved(
    operation: &ClaimedPublicOperation,
    mount: &VolumeMount,
) -> PublicOperationExecutionResult {
    tracing::error!(
        operation_id = %operation.id,
        volume_id = %mount.volume_id,
        sandbox_id = %mount.sandbox_id,
        "volume mount operation has no reservation of its volume"
    );
    internal_failure("The volume is not reserved for this operation.")
}

/// The `terminal_error.failure_reason` of a mount operation that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountFailureReason {
    PathNotEmpty,
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

impl MountFailureReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PathNotEmpty => "path_not_empty",
            Self::DeviceAttachFailed => "device_attach_failed",
            Self::MountFailed => "mount_failed",
            Self::AttachOutcomeUnknown => "attach_outcome_unknown",
        }
    }

    /// The text a caller reads. It names no path and no detail of the node,
    /// so it is the same for every mount that fails the same way.
    const fn message(self) -> &'static str {
        match self {
            Self::PathNotEmpty => "The mount path in the sandbox is not empty.",
            Self::DeviceAttachFailed => "Could not attach the volume to the sandbox.",
            Self::MountFailed => "Could not mount the volume in the sandbox.",
            Self::AttachOutcomeUnknown => {
                "The sandbox did not confirm the mount in time, so its outcome is not known."
            }
        }
    }
}

impl From<VolumeFailureReason> for MountFailureReason {
    fn from(reason: VolumeFailureReason) -> Self {
        match reason {
            VolumeFailureReason::DeviceAttachFailed => Self::DeviceAttachFailed,
            VolumeFailureReason::MountFailed => Self::MountFailed,
            VolumeFailureReason::AttachOutcomeUnknown => Self::AttachOutcomeUnknown,
        }
    }
}

/// Whether the store holds that the node is asked to work on the volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MountPhase {
    /// Nothing changed the disk or the sandbox.
    BeforeNodeAsked,
    NodeAsked,
}

/// Why a mount did not finish.
#[derive(Debug, Clone, Copy)]
enum MountFailure<'a> {
    /// The organization has no such sandbox any more.
    SandboxGone,
    /// The store holds another node as asked than the one of the sandbox.
    OtherNode,
    /// The file system of the volume was made for another owner than the
    /// user that the guest answers.
    OtherOwner,
    Node(&'a VolumeMountNodeError),
    /// The node gave no answer in time.
    NoAnswer,
}

/// How the operation of a failed mount ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailedOperation {
    Mount(MountFailureReason),
    SandboxNotFound,
}

/// Where a failed mount leaves its volume.
#[derive(Debug, Clone, PartialEq, Eq)]
enum VolumeAfterFailure {
    Available,
    FailedBound(VolumeFailureReason),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FailedMount {
    operation: FailedOperation,
    volume: VolumeAfterFailure,
}

/// How a mount that did not finish ends. Every outcome of a failed mount is
/// a row of this match.
///
/// Before the node is asked nothing has changed, so the volume is
/// `available` again. After that every failure leaves the volume bound: the
/// disk may be connected, and only a cleanup that confirms the opposite may
/// free it. A bound volume shows one of its three reasons, and the operation
/// keeps the exact one.
fn failed_mount(phase: MountPhase, failure: MountFailure<'_>) -> FailedMount {
    use FailedOperation::{Mount, SandboxNotFound};
    use MountFailure::{NoAnswer, Node, OtherNode, OtherOwner, SandboxGone};
    use MountFailureReason as Reason;
    use MountPhase::{BeforeNodeAsked, NodeAsked};
    use VolumeAfterFailure::{Available, FailedBound};
    use VolumeFailureReason as Bound;
    use VolumeMountNodeError as E;

    let (operation, volume) = match (phase, failure) {
        (BeforeNodeAsked, SandboxGone) => (SandboxNotFound, Available),
        (BeforeNodeAsked, Node(E::PathNotEmpty)) => (Mount(Reason::PathNotEmpty), Available),
        (BeforeNodeAsked, Node(_) | NoAnswer | OtherNode | OtherOwner) => {
            (Mount(Reason::MountFailed), Available)
        }

        (NodeAsked, SandboxGone) => (SandboxNotFound, FailedBound(Bound::AttachOutcomeUnknown)),
        (NodeAsked, Node(E::PathNotEmpty)) => {
            (Mount(Reason::PathNotEmpty), FailedBound(Bound::MountFailed))
        }
        (NodeAsked, Node(E::FormatFailed { .. } | E::NoFreeSlot | E::AttachFailed { .. })) => (
            Mount(Reason::DeviceAttachFailed),
            FailedBound(Bound::DeviceAttachFailed),
        ),
        (
            NodeAsked,
            Node(E::CheckFailed { .. } | E::NoDefaultUser | E::MountFailed { .. }) | OtherOwner,
        ) => (Mount(Reason::MountFailed), FailedBound(Bound::MountFailed)),
        (NodeAsked, Node(E::Superseded) | NoAnswer | OtherNode) => (
            Mount(Reason::AttachOutcomeUnknown),
            FailedBound(Bound::AttachOutcomeUnknown),
        ),
    };
    FailedMount { operation, volume }
}

/// How a failed operation ends, whoever writes the end.
struct TerminalError {
    message: &'static str,
    code: PublicErrorCode,
    error: serde_json::Value,
}

impl TerminalError {
    /// The end for the driver to record.
    fn result(self) -> PublicOperationExecutionResult {
        PublicOperationExecutionResult::failed(self.message, self.code, self.error)
    }

    /// The end for the store to write under the claim, with the outcome of
    /// the mount.
    fn under(self, claim_token: &str) -> OperationFailure {
        OperationFailure {
            claim_token: claim_token.to_owned(),
            progress_message: self.message.to_owned(),
            terminal_error_code: self.code,
            terminal_error_json: self.error,
        }
    }
}

fn failed_operation(operation: FailedOperation) -> TerminalError {
    match operation {
        FailedOperation::Mount(reason) => mount_failure(reason),
        FailedOperation::SandboxNotFound => TerminalError {
            message: SANDBOX_NOT_FOUND,
            code: PublicErrorCode::NotFound,
            error: serde_json::json!({ "message": SANDBOX_NOT_FOUND }),
        },
    }
}

/// The text of an operation whose sandbox is gone.
const SANDBOX_NOT_FOUND: &str = "sandbox not found";

/// The text of an operation whose volume is gone.
const VOLUME_NOT_FOUND: &str = "volume not found";

/// The progress text of an operation whose volume is mounted.
const MOUNTED: &str = "volume mounted";

/// The end of an operation whose volume is mounted, for the driver to
/// record. The operation of a mount has no result. The JSON null tells that
/// to the store of the operations, which then keeps none.
fn mounted() -> PublicOperationExecutionResult {
    PublicOperationExecutionResult {
        state: OperationState::Succeeded,
        progress_message: MOUNTED.to_owned(),
        result_json: Some(serde_json::Value::Null),
        terminal_error_code: None,
        terminal_error_json: None,
        retry_after: None,
        requeue_reason: PublicOperationRequeueReason::TransientFailure,
    }
}

fn mount_failure(reason: MountFailureReason) -> TerminalError {
    TerminalError {
        message: reason.message(),
        code: PublicErrorCode::OperationFailed,
        error: serde_json::json!({
            "failure_reason": reason.as_str(),
            "message": reason.message(),
        }),
    }
}

/// A failure that is a fault of the service and not an outcome of the mount.
/// It carries no `failure_reason`.
fn internal_failure(message: &'static str) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::failed(
        message,
        PublicErrorCode::Internal,
        serde_json::json!({ "message": message }),
    )
}
