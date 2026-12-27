//! The steps that attach, mount and save volumes, as one trait over a
//! transaction.
//!
//! A caller runs a step inside its own transaction, so a step commits or rolls
//! back with whatever else the caller writes. Each step does everything or
//! nothing, and is safe to repeat.
//!
//! Lock order, for every implementation: the node (attach only, `FOR SHARE`,
//! because a drain's `FOR NO KEY UPDATE` does not wait for `FOR KEY SHARE`), sandboxes in id order, the run, volumes in id order, saved states,
//! then layers, deepest first: within one volume by the parent chain, even
//! where `created_at` says otherwise, and across the branches of forks by
//! `created_at` and then id. Row locks are `FOR NO KEY UPDATE`.
//!
//! Before a step inserts a mount, attachment or saved state, or changes
//! `current_layer_id`, it locks the volume row and refuses a volume whose
//! delete has been asked for; an attach does so on a repeat too.
//!
//! While the old expiry job runs, every verb that makes, attaches or deletes a
//! volume also writes `bind_state = 'kept'` and the nil UUID to
//! `bound_sandbox_id` in its own transaction. No read of these tables consults
//! the two columns; [`VolumeSteps::request_mounts`] alone refuses a volume that
//! the older mount path has bound. A verb only ever raises a volume's fencing token.
//!
//! The caller picks mount and layer ids before it calls, and the store makes
//! attachment ids. That is how a repeat after a lost answer is told from new
//! work.
//!
//! Any answer of a writing step that is not `Done`, `AlreadyDone` or one that
//! the step's doc calls done means: drop the transaction. Every refusal says
//! whether it is final ([`Refusal::is_final`], `is_final` on the answers):
//! final means that the same call can never succeed.
//!
//! Which node may call: every verb that takes a node id compares it, in the
//! same transaction, with the node of the sandbox's open run. A Kubernetes
//! run is its open execution row, whose node name gives the live node id; a
//! Direct sandbox is on `sandboxes.active_node_id`. No open run or another
//! node is [`Refusal::NotOnSandboxNode`]; a run with no node yet is
//! [`Refusal::NotPlacedYet`]. The caller's node is never written. The verbs
//! that take no node id are calls of the control plane: they hand out the
//! live token, so their caller must not pass it to another node.
//!
//! Whose an attachment is: every verb that opens one takes the VM's run id,
//! a random name that is new at each start attempt, and the attachment id is
//! [`attachment_id`] of it. An open attachment with that id is a repeat and is
//! returned; a late call for an old VM never matches a newer one's.
//!
//! Verbs may share a transaction. Lock in this order: the run row (`FOR
//! SHARE`; the `sandboxes` row first if the caller locks it at all), then
//! volume rows in id order, `FOR NO KEY UPDATE`, then layer rows by depth in
//! the stack, deepest first. An attach reads whether the volume's delete was
//! asked for under its lock.
//!
//! A new layer row and the move of its volume's current layer are one
//! transaction, or a sweep could take the row. A merged layer that is
//! registered but not current is protected by its writer's open attachment,
//! and after that by [`layer::UNSTORED_LAYER_GRACE`]. Whoever points a volume
//! or a saved state at a layer that exists already first locks the volume that
//! made it, or the layer row, and checks that the layer is not marked.
//!
//! Ending an attachment keeps the recorded layers only. What the guest wrote
//! after the last of them is lost, and no answer says so: end an attachment
//! only once its VM is confirmed off, or to undo one that no VM used.
//!
//! Release rule: while a volume has an open attachment, none of its layers is
//! marked for delete, by any verb. That holds for the layers that the volume
//! made and for the layers under its current one. A VM that runs for long
//! therefore keeps the old layers of every merge in the object store until
//! its attachment ends; [`VolumeSteps::sweep_unused_layers`] then takes them.
//! A volume's layer, a merged one too, stays while anything names it: a
//! volume's current layer, a live saved state of any origin, or a layer above.
//!
//! [`Tx`] implements [`VolumeSteps`]; a step with no body yet returns
//! [`StepError::NotBuilt`]. `memory::MemTx` implements it in full.

use std::collections::BTreeSet;
use std::future::Future;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::{VolumeId, VolumeLayerId, volume_layer_object_key};
use pplx_space_node_model::NodeVolumeNeed;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use sha2::{Digest as _, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::layer::{
    self, InsertLayer, InsertMerged, Layer, LayerStorage, MarkBackedUp, NewLayer, Release,
};

pub type LayerId = VolumeLayerId;

macro_rules! id_type {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            pub const fn from_uuid(value: Uuid) -> Self {
                Self(value)
            }

            pub const fn as_uuid(self) -> Uuid {
                self.0
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

id_type!(
    /// One attach of a volume to one VM. A save names it.
    VolumeAttachmentId
);
id_type!(
    /// One path that the user asked for in one sandbox.
    SandboxMountId
);

/// The token that a volume raises whenever an attachment of it starts or ends.
pub type FencingToken = i64;

/// The most volumes one sandbox may have.
pub const MAX_SANDBOX_VOLUMES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}

/// Why a step could not run or was refused. Nothing was written.
#[derive(Debug, thiserror::Error)]
pub enum StepError {
    #[error("volume step not built: {step}")]
    NotBuilt { step: &'static str },
    #[error(transparent)]
    Database(#[from] DbError),
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("unknown volume type")]
    UnknownVolumeType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("volume {volume_id} is gone or being deleted")]
    VolumeUnavailable { volume_id: VolumeId },
    #[error("volume {volume_id} is in use by another sandbox")]
    VolumeInUse { volume_id: VolumeId },
    #[error("no slot or volume count left for volume {volume_id}")]
    MountLimit { volume_id: VolumeId },
    #[error("a request needs at least one mount, and no id or path twice")]
    BadMountList,
    #[error("a live mount already has this path")]
    PathInUse,
    #[error("the mount id belongs to a different or an ended mount")]
    MountConflict,
    #[error("no such mount")]
    NoSuchMount,
    #[error("the mount already worked")]
    MountAlreadyWorked,
    #[error("volume {volume_id} is not as it was saved")]
    SavedMismatch { volume_id: VolumeId },
    #[error("layer {layer_id} is being deleted or is gone")]
    LayerBeingDeleted { layer_id: LayerId },
    #[error("layer id {layer_id} is taken by a different layer")]
    LayerConflict { layer_id: LayerId },
    /// Not final: a merge makes room.
    #[error("the layer stack of volume {volume_id} is full")]
    StackFull { volume_id: VolumeId },
    /// Name only: no fork verb is built. `merge_can_help` is true while the
    /// source runs, so that a merge of its layers can shorten the list.
    #[error("volume {volume_id} is too deep to fork")]
    TooDeepToFork {
        volume_id: VolumeId,
        merge_can_help: bool,
    },
    /// The sandbox has no open run, or its run is on another node.
    #[error("sandbox {sandbox_id} is not placed on node {node_id}")]
    NotOnSandboxNode {
        sandbox_id: SandboxId,
        node_id: NodeId,
    },
    #[error("layer {layer_id} has no size")]
    BadLayerSize { layer_id: LayerId },
    #[error("layer {layer_id} has a digest that is not 64 lower-case hex characters")]
    BadLayerDigest { layer_id: LayerId },
    #[error("volume {volume_id} is asked for read-only paths only")]
    OnlyReadOnlyPaths { volume_id: VolumeId },
    #[error("the VM run id is empty")]
    EmptyVmRunId,
    /// The sandbox's run names no node yet. Nothing was done; ask again.
    #[error("sandbox {sandbox_id} is not placed yet")]
    NotPlacedYet { sandbox_id: SandboxId },
    #[error("the subpath is empty, not relative, or has `..` in it")]
    BadSubpath,
    #[error("a mount of volume {volume_id} is in progress")]
    MountInProgress { volume_id: VolumeId },
    #[error("volume {volume_id} is attached read-only")]
    ReadOnly { volume_id: VolumeId },
    #[error("node {node_id} is draining")]
    NodeDraining { node_id: NodeId },
    #[error("the attachment ids do not fit the volumes to attach")]
    AttachmentConflict,
    #[error("volume {volume_id} still has an unsaved open attachment")]
    UnsavedAttachmentOpen {
        volume_id: VolumeId,
        attachment_id: VolumeAttachmentId,
    },
    #[error("volume {volume_id} is still attached to the sandbox")]
    AttachmentOpen { volume_id: VolumeId },
    /// No such volume in this organization.
    #[error("volume {volume_id} was not found")]
    VolumeNotFound { volume_id: VolumeId },
    #[error("sandbox {sandbox_id} is gone")]
    SandboxGone { sandbox_id: SandboxId },
    /// The sandbox is not deleted, or a run of it is still open.
    #[error("sandbox {sandbox_id} is not deleted")]
    SandboxNotDeleted { sandbox_id: SandboxId },
    #[error("volume {volume_id} holds data and cannot be added to a running sandbox")]
    VolumeHasData { volume_id: VolumeId },
    #[error("no disk slot is free for volume {volume_id}")]
    NoFreeSlot { volume_id: VolumeId },
    /// Being deleted, or no node can take it now.
    #[error("volume {volume_id} is not available")]
    Unavailable { volume_id: VolumeId },
    /// No accepted request mounts the volume in the sandbox.
    #[error("no mount of volume {volume_id} was requested")]
    NotRequested { volume_id: VolumeId },
    #[error("the saved state of volume {volume_id} has ended")]
    SavedStateEnded { volume_id: VolumeId },
    #[error("volume {volume_id} has its only copy on another node")]
    PinnedToAnotherNode { volume_id: VolumeId },
    #[error("the node did not make layer {layer_id}")]
    NotThisNodesLayer { layer_id: LayerId },
    /// The VM run id is not the one that the attachment was made for.
    #[error("attachment {attachment_id} was not made for this VM run")]
    VmRunMismatch { attachment_id: VolumeAttachmentId },
    /// No run of the attachment's sandbox names the one node that holds it.
    /// Not final.
    #[error("the node of attachment {attachment_id} cannot be told")]
    NodeUnknown { attachment_id: VolumeAttachmentId },
    /// The sandbox still has an open attachment or a live mount. Not final: a
    /// delete of the sandbox first has its road settle the attachment (a stop
    /// and a settle through the node), then removes the sandbox. If it cannot
    /// be settled yet, the delete stays pending with this reason and is
    /// retried; it is never dropped and never forced.
    #[error("the sandbox still holds volume {volume_id}")]
    SandboxHoldsVolume { volume_id: VolumeId },
    /// A volume of the sandbox is marked for delete and is not gone yet. Not
    /// final.
    #[error("the delete of volume {volume_id} has not finished")]
    VolumeDeleteUnfinished { volume_id: VolumeId },
    /// The named attachment is open and belongs to another VM run.
    #[error("attachment {attachment_id} is not of this VM run")]
    NotOfRun { attachment_id: VolumeAttachmentId },
    /// A new layer, and no bucket to keep it in.
    #[error("no layer storage is set")]
    LayerStorageNotSet,
    #[error("sandbox {sandbox_id} has failed")]
    SandboxFailed { sandbox_id: SandboxId },
    /// The sandbox had volume mounts, none is open, and a VM booted now would
    /// lack them.
    #[error("every volume mount of sandbox {sandbox_id} is closed")]
    MountsClosed { sandbox_id: SandboxId },
    /// An attachment of this VM run has ended: a start needs a new run id.
    #[error("this VM run has ended")]
    RunEnded,
}

impl Refusal {
    /// Whether the same call can never succeed.
    pub const fn is_final(self) -> bool {
        !matches!(
            self,
            Self::LayerStorageNotSet
                | Self::VolumeInUse { .. }
                | Self::MountLimit { .. }
                | Self::PathInUse
                | Self::StackFull { .. }
                | Self::MountInProgress { .. }
                | Self::NodeDraining { .. }
                | Self::UnsavedAttachmentOpen { .. }
                | Self::AttachmentOpen { .. }
                | Self::NoFreeSlot { .. }
                | Self::Unavailable { .. }
                | Self::PinnedToAnotherNode { .. }
                | Self::NotPlacedYet { .. }
                | Self::NodeUnknown { .. }
                | Self::SandboxNotDeleted { .. }
                | Self::SandboxHoldsVolume { .. }
                | Self::VolumeDeleteUnfinished { .. }
                | Self::TooDeepToFork {
                    merge_can_help: true,
                    ..
                }
        )
    }
}

/// What a writer shows to prove that it may still write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteClaim {
    pub volume_id: VolumeId,
    pub attachment_id: VolumeAttachmentId,
    pub fencing_token: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenAttachment {
    pub attachment_id: VolumeAttachmentId,
    pub volume_id: VolumeId,
    pub fencing_token: i64,
    /// Empty until the first save.
    pub current_layer: Option<LayerId>,
    pub access: Access,
    pub slot: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachedVolume {
    /// Carries the claim that a later save shows.
    pub attachment: OpenAttachment,
    /// The live mounts of the volume in this sandbox.
    pub mounts: Vec<BootMount>,
    /// The volume's layers, oldest first.
    pub layers: Vec<Layer>,
    /// True only when the volume has no current layer: the node makes a new
    /// file.
    pub first_file: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attached {
    /// The attachments that this call ended. A repeat ends none.
    pub ended: Vec<EndedAttachment>,
    pub volumes: Vec<AttachedVolume>,
}

/// Where the layers of new saves are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerBucket {
    pub bucket: String,
    pub key_prefix: String,
}

impl LayerBucket {
    /// `new`, at the place this bucket gives the layer: a key made of the
    /// organization, the volume and the layer. Whoever uploads a file uses
    /// this place.
    #[must_use]
    pub fn place(&self, org_id: OrgId, volume_id: VolumeId, new: &NewLayer) -> NewLayer {
        let id = LayerId::from_uuid(new.id);
        let object_key = volume_layer_object_key(&self.key_prefix, org_id, volume_id, id);
        NewLayer {
            storage: LayerStorage::S3 {
                bucket: self.bucket.clone(),
                object_key,
            },
            ..new.clone()
        }
    }
}

impl NewLayer {
    /// Whether a repeat of this recorded layer can stand for the object under
    /// `recorded`. A caller that names none passes. A named key has to be the
    /// recorded one or end in this layer's id, as every layer key does.
    #[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
    pub(crate) fn names_no_other_object(&self, recorded: Option<&str>) -> bool {
        let LayerStorage::S3 { object_key, .. } = &self.storage;
        object_key.is_empty()
            || recorded == Some(object_key.as_str())
            || object_key.ends_with(&self.id.to_string())
    }
}

#[cfg(test)]
pub(crate) fn test_bucket() -> LayerBucket {
    LayerBucket {
        bucket: "layers".to_owned(),
        key_prefix: String::new(),
    }
}

/// A layer that stands for a run of layers ending at the top one. The save
/// that uses it records it, together with the new layer above it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedLayer {
    /// The top layer of the run: must be the layer the save is built on.
    pub run_top: Uuid,
    /// The layer under the run.
    pub parent_id: Option<Uuid>,
    pub layer: NewLayer,
}

/// The kind of save that a seal starts. The kind sets how deep a volume's
/// stack may be before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SealKind {
    /// A save on a timer. It waits at [`layer::TIMED_STACK_LAYERS`].
    Timed,
    /// A checkpoint that a caller asked for.
    Checkpoint,
    Stop,
    Suspend,
}

impl SealKind {
    /// With this many layers or more under the new one, the answer is
    /// [`SealCheck::StackFull`].
    pub const fn stack_limit(self) -> usize {
        match self {
            Self::Timed => layer::TIMED_STACK_LAYERS,
            Self::Checkpoint => layer::CHECKPOINT_STACK_LAYERS,
            Self::Stop | Self::Suspend => layer::MAX_STACK_LAYERS,
        }
    }
}

/// One volume of a seal.
#[derive(Debug, Clone, Copy)]
pub struct SealVolume<'a> {
    pub claim: WriteClaim,
    /// The layer that the new one will sit on, or, with `merged`, the top of
    /// the run that `merged` stands for. Empty before the first save.
    pub built_on: Option<LayerId>,
    /// The merged layer that the new one is to be sealed onto.
    pub merged: Option<&'a MergedLayer>,
}

/// The answer of [`VolumeSteps::check_before_seal`]. Only
/// [`SealCheck::Proceed`] allows a seal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum SealCheck {
    Proceed,
    /// Ask again later.
    NotYet {
        volume_id: VolumeId,
        why: NotYet,
    },
    /// The stack is at the limit of this kind. Not final: a merge makes room.
    StackFull {
        volume_id: VolumeId,
    },
    /// The merged layer cannot be used.
    MergedUnusable {
        volume_id: VolumeId,
        why: MergedUnusable,
    },
    /// Final: the token is an old one.
    StaleToken {
        volume_id: VolumeId,
    },
    /// Final.
    AttachmentEnded {
        volume_id: VolumeId,
    },
}

impl SealCheck {
    /// Whether asking the same again cannot change the answer.
    pub const fn is_final(self) -> bool {
        match self {
            Self::Proceed | Self::StaleToken { .. } | Self::AttachmentEnded { .. } => true,
            Self::NotYet { .. } | Self::StackFull { .. } => false,
            Self::MergedUnusable { why, .. } => why.is_final(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotYet {
    /// A mount or an unmount of this volume is not finished.
    MountRunning,
    /// `built_on` is not the volume's current layer: an earlier seal of the
    /// volume is not recorded yet.
    BuiltOnNotCurrent,
    /// A layer under the merged one is not in the object store yet.
    RunNotStored,
}

/// Why a merged layer cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergedUnusable {
    /// The run does not end at `built_on`.
    RunNotAtTop,
    /// `parent_id` is not a layer below the run.
    ParentNotBelowRun,
    /// The layer under the run has no row yet. Not final.
    ParentNotRecorded,
    /// A layer under the merged one, or the merged one at a save, is not in
    /// the object store yet. Not final.
    RunNotStored,
    /// The merged layer is another volume's.
    OtherVolume,
    /// The run goes down into layers that the volume did not make: those of
    /// the volume that it was forked from.
    SourceLayers,
    /// The merged layer or one under it is marked for delete.
    MarkedForDelete,
    /// Other content is recorded under the merged layer's id.
    OtherContent,
    /// [`VolumeSteps::insert_merged_layer`] did not record it. The same call
    /// succeeds after that.
    NotRegistered,
}

impl MergedUnusable {
    pub const fn is_final(self) -> bool {
        !matches!(
            self,
            Self::ParentNotRecorded | Self::RunNotStored | Self::NotRegistered
        )
    }
}

/// The answer of [`VolumeSteps::clear_merged_layer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum ClearMerged {
    /// The row is marked for delete, now or before. A later check refuses the
    /// layer with [`MergedUnusable::MarkedForDelete`].
    Cleared,
    /// Something names it, or an attachment holds it. Final for the merge job,
    /// which ends without touching the object: the layer now belongs to the
    /// sweep, and a later merge takes a new id. It never reads as cleared.
    StillHeld,
    Refused(ClearRefusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearRefusal {
    StaleToken,
    OtherVolume,
    OtherObjectKey,
    NotRegistered,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attach {
    Done(Attached),
    /// The sandbox's open attachments are these already. Nothing was written.
    AlreadyDone(Attached),
}

/// One path that the user asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewMount<'a> {
    /// Picked by the caller, so that a repeat does not mount twice.
    pub mount_id: SandboxMountId,
    pub path: &'a str,
    pub read_only: bool,
    /// The directory of the volume that the path shows; none for the whole
    /// volume. When given it is relative, not empty and has no `..`. It is
    /// kept in `sandbox_mounts.source_settings`, which has no column for it.
    pub subpath: Option<&'a str>,
}

/// One live mount, as a node needs it at every start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootMount {
    pub mount_id: SandboxMountId,
    pub path: String,
    pub subpath: Option<String>,
    pub read_only: bool,
}

/// The paths of one volume in a [`MountRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeMounts<'a> {
    pub volume_id: VolumeId,
    /// At least one, and at least one of them writable.
    pub mounts: &'a [NewMount<'a>],
}

/// Every volume that one accepted request mounts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountRequest<'a> {
    pub operation_id: Uuid,
    pub sandbox_id: SandboxId,
    /// At least one, with no volume, mount id or path twice.
    pub volumes: Vec<VolumeMounts<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Requested {
    Done,
    AlreadyDone,
}

/// How the node is to open the volume's writable file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteStart {
    /// The volume has no layer and no earlier writer: make a new file. The
    /// only answer that may. A writer that ended as never sent, or that the
    /// node says never mounted, does not count. One whose mount was not
    /// reported does, also one that a failed start report ended.
    New,
    /// Go on with what the node holds under `from`, never with a new file.
    /// Until a mount has worked under an attachment, a repeat of it answers as
    /// the first call did, so a lost answer changes nothing; after that it
    /// names itself. While the volume has no layer, an attachment names the
    /// latest writer before it under which a mount worked, if that one and
    /// every writer after it are the same sandbox's and every run since was on
    /// the start's node. A run on another node is
    /// [`Refusal::PinnedToAnotherNode`].
    GoOn { from: VolumeAttachmentId },
    /// Start from the saved layers and drop what was not saved. With no layer
    /// the volume had a writer whose work was never saved: the node refuses
    /// and makes no file.
    BackToSave,
}

impl WriteStart {
    /// `repeat` says that the attachment was open before this call, and
    /// `written` that the volume has a layer or had an earlier writer.
    #[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
    pub(crate) const fn of(
        access: Access,
        repeat: bool,
        attachment_id: VolumeAttachmentId,
        written: bool,
    ) -> Self {
        match access {
            Access::Write if repeat => Self::GoOn {
                from: attachment_id,
            },
            _ if written => Self::BackToSave,
            _ => Self::New,
        }
    }
}

/// One attachment, with what a node needs to put the volume in the VM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootAttachment {
    pub volume_id: VolumeId,
    pub attachment_id: VolumeAttachmentId,
    pub fencing_token: FencingToken,
    pub slot: i64,
    pub disk_access: Access,
    /// A repeat of a writable attachment under which a mount worked is
    /// [`WriteStart::GoOn`]. A read attachment writes nothing, so it is never
    /// that.
    pub write_start: WriteStart,
    /// The volume has no layer, no earlier writer and no mount confirmed under
    /// this attachment.
    pub first_file: bool,
    pub layers: Vec<Layer>,
    pub size_limit_mib: i64,
    /// `None` until the volume has been given one.
    pub owner: Option<FileOwner>,
    /// The live mounts of the volume in this sandbox.
    pub mounts: Vec<BootMount>,
}

/// Who owns the files of a volume in the VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOwner {
    pub uid: u32,
    pub gid: u32,
}

/// Why a mount never worked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountFailure {
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

/// One page of [`VolumeSteps::layers_to_back_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupPage {
    pub layers: Vec<Layer>,
    /// More are owed after the last one.
    pub has_more: bool,
}

/// What happened to one mount of a start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MountResult {
    pub mount_id: SandboxMountId,
    pub attachment_id: VolumeAttachmentId,
    /// `None` when it worked.
    pub failure: Option<MountFailure>,
}

/// The volumes that [`VolumeSteps::attach_for_start`] is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartAttach<'a> {
    pub org_id: OrgId,
    pub sandbox_id: SandboxId,
    pub node_id: NodeId,
    /// Random, and new at each start attempt.
    pub vm_run_id: &'a str,
    pub booted_slots: u32,
    /// Volumes that must get these slots.
    pub keep: &'a [(VolumeId, i64)],
    /// The saved state that the VM starts from.
    pub resume: Option<LocalArtifactId>,
}

/// The answer of a node about a mount. It counts only while the attachment
/// that it names is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountAnswer {
    Done,
    AlreadyDone,
    AttachmentEnded,
    /// The start failed for good and the report went in: the caller marks the
    /// sandbox failed in the same transaction.
    FailedForGood,
}

/// What the caller of an end verb knows about the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndProof {
    /// The node says that the VM is off and that it holds nothing unsaved.
    NodeHoldsNothing,
    /// The machine is gone for good and cannot be asked.
    MachineLost,
    /// The caller never sent this attach to a node. Ends this attachment only,
    /// and records that the mounts closed under it failed to attach. Only the
    /// caller's own record, read under its lock, proves this: an unknown
    /// outcome or a late answer does not.
    AttachNeverSent { attachment_id: VolumeAttachmentId },
    /// The node answered that the attach failed and the disk was never
    /// mounted. Ends that attachment only, and only for the node it was made
    /// on: any other node keeps it.
    AttachFailedNeverMounted(NeverMounted),
}

/// A node's answer that an attachment was never mounted. Only
/// [`Self::from_answer`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeverMounted {
    node_id: NodeId,
    attachment_id: VolumeAttachmentId,
}

impl NeverMounted {
    /// `None` unless the node says `false`: no word is not a `false`.
    #[must_use]
    pub const fn from_answer(
        node_id: NodeId,
        attachment_id: VolumeAttachmentId,
        was_mounted: Option<bool>,
    ) -> Option<Self> {
        match was_mounted {
            Some(false) => Some(Self {
                node_id,
                attachment_id,
            }),
            Some(true) | None => None,
        }
    }

    #[must_use]
    pub const fn node_id(self) -> NodeId {
        self.node_id
    }

    #[must_use]
    pub const fn attachment_id(self) -> VolumeAttachmentId {
        self.attachment_id
    }
}

impl EndProof {
    /// The one attachment that the proof is about, when it is about one only.
    #[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
    pub(crate) const fn only(self) -> Option<VolumeAttachmentId> {
        match self {
            Self::NodeHoldsNothing | Self::MachineLost => None,
            Self::AttachNeverSent { attachment_id } => Some(attachment_id),
            Self::AttachFailedNeverMounted(never) => Some(never.attachment_id),
        }
    }
}

/// Why an end verb left an attachment open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptWhy {
    /// [`EndProof::MachineLost`] on a writable volume: what was written since
    /// its last save, or all of it, is on the lost machine.
    NeverSaved,
    /// A mount worked under it, or may have, so only a proof about the whole
    /// VM ends it.
    EverMounted,
    /// A mount of the volume in the sandbox is still live: fail it first, in
    /// the same transaction.
    StillMounted,
    /// The node that answered is not the sandbox's node.
    OtherNode,
}

/// An attachment that an end verb left open, and why.
///
/// [`KeptWhy::NeverSaved`]: [`EndProof::MachineLost`] does not end a writable
/// attachment on a volume whose delete is not asked for, saved or not. Ending
/// it would let the next start drop the lost writes with nothing said. It
/// stays open, so a start is refused by name; the caller raises an alarm.
/// Deleting frees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeptAttachment {
    pub attachment_id: VolumeAttachmentId,
    pub volume_id: VolumeId,
    pub why: KeptWhy,
}

/// The answer of an end verb.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ended {
    pub ended: Vec<EndedAttachment>,
    pub kept: Vec<KeptAttachment>,
}

/// The answer of [`VolumeSteps::delete_sandbox_volumes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SandboxVolumesDeleted {
    pub ended: Ended,
    pub mounts_closed: u64,
    /// The volumes that this call marked for delete, in id order.
    pub marked: Vec<VolumeId>,
}

/// How the caller takes a sandbox out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    /// The row goes.
    Remove,
    /// The row stays and reads as deleted.
    Tombstone,
}

/// What a start that is given up or reported was for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartOf {
    Create,
    Wake,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Done {
    Done,
}

/// The answer of [`VolumeSteps::save_layer`] about the layer. A node that has
/// sealed on a merged layer and gets no answer sends the same save again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum SaveLayer {
    Done,
    AlreadyDone,
    /// The token is an old one.
    StaleToken,
    /// The layer it was built on is recorded and is not current.
    WrongBaseLayer,
    /// The writer's attachment has ended.
    AttachmentEnded,
    /// The merged layer that the save brings cannot be used. The save never
    /// goes in without it.
    MergedUnusable(MergedUnusable),
    /// The layer it was built on has no row yet. Not final: send it again.
    ParentNotRecorded,
    /// A mount of the sandbox is running, or the disk of a failed one is not
    /// out yet.
    MountRunning,
}

impl SaveLayer {
    /// Whether sending the same save again cannot change the answer.
    pub const fn is_final(self) -> bool {
        match self {
            Self::Done
            | Self::AlreadyDone
            | Self::StaleToken
            | Self::WrongBaseLayer
            | Self::AttachmentEnded => true,
            Self::MergedUnusable(why) => why.is_final(),
            Self::ParentNotRecorded | Self::MountRunning => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SavedOrigin {
    /// Stored as `snapshot`.
    Checkpoint,
    Suspend,
}

/// What a node saved for one volume at a checkpoint or suspend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedVolume {
    pub volume_id: VolumeId,
    pub attachment_id: VolumeAttachmentId,
    pub fencing_token: i64,
    pub built_on: Option<LayerId>,
    /// Empty when nothing changed since `built_on`. Both empty is refused.
    pub new_layer: Option<NewLayer>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedState {
    pub volume_id: VolumeId,
    pub layer_id: LayerId,
    pub slot: Option<i64>,
}

/// Final answers, as for [`SaveLayer`], are those that
/// [`Self::is_final`] names. [`Self::StaleToken`], [`Self::WrongBuiltOnLayer`]
/// and [`Self::AttachmentEnded`] mean that the layer can never go in.
/// [`Self::StateRefused`] means that the saved state is refused and the layer
/// is in: a layer that has its row is never reported as refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum SaveOutcome {
    Done,
    AlreadyDone,
    StaleToken {
        volume_id: VolumeId,
    },
    /// Also when a volume has neither a layer to build on nor a new one.
    WrongBuiltOnLayer {
        volume_id: VolumeId,
    },
    AttachmentEnded {
        volume_id: VolumeId,
    },
    StateRefused {
        volume_id: VolumeId,
        why: StateRefused,
    },
    /// The named attachments are not exactly the sandbox's open ones.
    VolumeSetMismatch,
    /// A mount is running, or the disk of a failed one is not out yet.
    MountRunning,
    /// Nothing was written. The same layers may come again as a plain save.
    SavedStateEnded,
    /// The layer a volume's save was built on has no row yet. Not final.
    ParentNotRecorded {
        volume_id: VolumeId,
    },
}

/// Why a saved state is refused whose new layer is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateRefused {
    AttachmentEnded,
    StaleToken,
    /// A later save replaced the layer as the current one.
    NotCurrent,
}

impl SaveOutcome {
    /// Whether sending the same save again cannot change the answer.
    pub const fn is_final(self) -> bool {
        matches!(
            self,
            Self::Done
                | Self::AlreadyDone
                | Self::StaleToken { .. }
                | Self::WrongBuiltOnLayer { .. }
                | Self::AttachmentEnded { .. }
                | Self::StateRefused { .. }
                | Self::SavedStateEnded
        )
    }
}

/// All three are done: commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndSavedState {
    Ended(u64),
    AlreadyEnded,
    /// A sandbox is paused on it or starting from it.
    InUse,
}

/// The answer of [`VolumeSteps::volume_delete_nodes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteNodes {
    pub nodes: BTreeSet<NodeId>,
    /// Attachments for which `nodes` is not shown to be whole: while there is
    /// one, the delete has to ask every volume node.
    pub unnamed_attachments: BTreeSet<VolumeAttachmentId>,
}

/// Which volumes a node pin is asked for.
#[derive(Debug, Clone, Copy)]
pub enum PinBy<'a> {
    /// The volumes of the sandbox's live mounts.
    Sandbox(SandboxId),
    Volumes(&'a [VolumeId]),
}

/// What keeps a node needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeHolds {
    /// Open attachments of the sandboxes asked about.
    pub attachments: Vec<(SandboxId, OpenAttachment)>,
    /// Layers that the node made, not backed up and not marked for delete.
    pub layers: Vec<LayerId>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeVolumeHolds {
    /// Open attachments of VMs that run on the node.
    pub open_attachments: i64,
    /// Layers that the node made, not backed up and not marked for delete.
    pub unstored_layers: i64,
}

/// One open attachment that no active run is using.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leftover {
    pub sandbox_id: SandboxId,
    pub attachment_id: VolumeAttachmentId,
    pub volume_id: VolumeId,
    pub fencing_token: FencingToken,
    pub node_id: NodeId,
    /// For a grace period: an attach commits before its run is active.
    pub attached_at: OffsetDateTime,
    pub sandbox_gone: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndedAttachment {
    pub attachment_id: VolumeAttachmentId,
    pub volume_id: VolumeId,
    pub fencing_token: FencingToken,
}

/// The sandboxes that a lost layer takes down with it, in id order. `paused`
/// is every paused sandbox whose saved state uses the layer, also one whose own
/// memory and disk are in the object store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LostLayerUsers {
    pub paused: Vec<SandboxId>,
    pub unstarted_forks: Vec<SandboxId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostLayerOutcome {
    Done {
        ended_snapshots: Vec<SnapshotId>,
        moved_back: Vec<MovedBack>,
    },
    AlreadyDone,
    /// The layer is backed up, so it is not lost.
    Stored,
    /// The users are no longer those that the caller locked.
    UsersChanged,
    StillAttached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MovedBack {
    pub volume_id: VolumeId,
    /// The sandbox of the volume's latest attachment, if its row is still
    /// there.
    pub sandbox_id: Option<SandboxId>,
    pub from: LayerId,
    pub to: Option<LayerId>,
    pub fencing_token: i64,
}

macro_rules! step {
    ($lt:lifetime, $out:ty) => {
        impl Future<Output = Result<$out, StepError>> + Send + $lt
    };
}

/// Where a caller gets the transaction that [`VolumeSteps`] run in, so that it
/// can do several steps as one. Dropping it without a commit undoes them.
///
/// The stop path is [`VolumeSteps::save_layer`] for each file and then
/// [`VolumeSteps::end_attachments`] with the exact ids, in one transaction.
/// Commit only if every save answered `Done` or `AlreadyDone`. A repeat of the
/// whole is answered the same way: a saved file is found by its own id before
/// its attachment is looked at, and an ended id ends nothing.
pub trait VolumeStore: Send + Sync {
    type Tx: VolumeSteps;
    type CommitError: std::error::Error + Send + Sync + 'static;

    fn begin(&self) -> impl Future<Output = Result<Self::Tx, DbError>> + Send;

    fn commit(tx: Self::Tx) -> impl Future<Output = Result<(), Self::CommitError>> + Send;
}

impl VolumeStore for Db {
    type Tx = Tx<'static>;
    type CommitError = DbError;

    async fn begin(&self) -> Result<Tx<'static>, DbError> {
        Db::begin(self).await
    }

    async fn commit(tx: Tx<'static>) -> Result<(), DbError> {
        tx.commit().await
    }
}

/// The steps. Every method runs in the transaction it is called on.
pub trait VolumeSteps: Send {
    /// The Postgres transaction that the steps run in, for another store's
    /// write that has to commit with them. `None` for a store that is not on
    /// Postgres. A write to a sandbox row comes before any step that locks a
    /// volume row, unless an earlier step has locked that sandbox.
    fn postgres(&mut self) -> Option<&mut Tx<'static>>;

    /// For a new VM, which runs on `node_id` and has `slots` disk slots:
    /// attaches every volume of the sandbox's live mounts, which `new` must
    /// name exactly. The store makes the ids. An open attachment of the
    /// sandbox and volume on this node, with the same access, is reused and
    /// its token stays; the sandbox's other open attachments are ended, and
    /// [`Attached::ended`] names them. When every one is reused and none is
    /// ended the answer is [`Attach::AlreadyDone`], so the same call twice
    /// gives the same ids. Such a repeat does not look at `saved`: it answers
    /// so also after a saved state has ended. A volume marked for delete is
    /// [`Refusal::VolumeUnavailable`], on a repeat too.
    ///
    /// Volumes in `saved` (a resume) must be on that layer and get that slot;
    /// the rest get the lowest free slot. A call that is not such a repeat
    /// refuses a `saved` entry whose saved state has ended with
    /// [`Refusal::SavedStateEnded`].
    ///
    /// The caller checks the claim token of its operation in the same
    /// transaction; a finished operation returns its stored answer and does
    /// not call this again. It ends an attachment only on a confirmed undo or
    /// once the old VM is confirmed gone.
    ///
    /// Refused with [`Refusal::PinnedToAnotherNode`], before any token moves,
    /// when a volume has a layer that only another node holds, and with
    /// [`Refusal::StackFull`], before the VM starts, when a new attachment's
    /// stack has [`layer::CHECKPOINT_STACK_LAYERS`] layers or more. An
    /// attachment that it would end and that may hold unsaved writes
    /// (writable, with a mount that has not failed or been cancelled: the
    /// guest can write before the mount is confirmed) refuses the call with
    /// [`Refusal::UnsavedAttachmentOpen`]. Refused with
    /// [`Refusal::NodeDraining`] when the node has a drain phase or engine.
    fn attach_for_new_vm<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &'a str,
        slots: u32,
        new: &'a [VolumeId],
        saved: &'a [SavedState],
    ) -> step!('a, Attach);

    /// Writes the mount rows of one volume, all or none. Only the code that
    /// accepts a request calls it, in the operation's transaction, after it has
    /// checked the caller's claim; the attach verbs read these rows and never
    /// write them. No attachment and no token change. The same operation id
    /// with the same mounts is [`Requested::AlreadyDone`]. A failed or
    /// cancelled operation closes its own rows.
    ///
    /// The request names no user, so the caller checks that the one who asks
    /// may use each volume. The Postgres store also answers
    /// [`Refusal::VolumeUnavailable`] for a volume of another organization
    /// than the sandbox's; the in-memory store does not know a sandbox's
    /// organization and cannot.
    ///
    /// While the sandbox is stopping, suspending or paused, or has no run, a
    /// volume it still has attached is
    /// [`Refusal::UnsavedAttachmentOpen`].
    fn request_mounts<'a>(&'a mut self, request: &'a MountRequest<'a>) -> step!('a, Requested);

    /// Attaches one volume that an accepted request mounts into a running
    /// sandbox, on the node of its active run. The store makes the id.
    ///
    /// The answer is the open attachment of the sandbox and volume, if there is
    /// one, so a repeat raises no token and two calls at once make one row.
    /// Such a repeat answers as the first call did until a mount has worked
    /// under the attachment, and [`WriteStart::GoOn`] after that.
    /// Otherwise a new row is made. While the sandbox is stopping, suspending
    /// or paused, or has no run, there is no repeat:
    /// [`Refusal::UnsavedAttachmentOpen`].
    ///
    /// The caller checks its claim in the same transaction, so a stale copy
    /// cannot attach, and commits before it tells the node. An operation that
    /// has finished returns its stored answer and does not call this again.
    ///
    /// Refused with [`Refusal::SandboxGone`], [`Refusal::VolumeNotFound`],
    /// [`Refusal::NotRequested`], [`Refusal::VolumeInUse`],
    /// [`Refusal::VolumeHasData`] (no unmount exists yet),
    /// [`Refusal::NoFreeSlot`], [`Refusal::Unavailable`],
    /// [`Refusal::SandboxFailed`] or, for a new row,
    /// [`Refusal::StackFull`] at [`layer::CHECKPOINT_STACK_LAYERS`].
    fn ensure_attachment<'a>(
        &'a mut self,
        org_id: OrgId,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        vm_run_id: &'a str,
        booted_slots: u32,
    ) -> step!('a, BootAttachment);

    /// Attaches, all or none, every volume that the sandbox's live mounts name,
    /// for a VM that is about to boot, in volume id order. Volumes in `keep`
    /// get that slot. The store makes the ids.
    ///
    /// The answer has every volume that the live mounts name, or the call is
    /// refused: never a shorter list.
    ///
    /// `first_file` is true only while the volume has no layer, no other
    /// writer (see [`WriteStart::New`]), its write start is not
    /// [`WriteStart::GoOn`], the older mount path never
    /// made its file system, and no mount of it has been confirmed under this
    /// attachment. A node that gets false
    /// with an empty layer list and finds no file refuses the start and never
    /// creates one. One case stays open: a machine replaced under the same
    /// node id before the start was reported gets true again, when no user
    /// program has run yet. If that start is then never reported, its
    /// attachment stays open, the next run is refused by name, and only
    /// deleting the sandbox frees it; "no report" never ends it.
    ///
    /// It ends nothing. Once the old VM is confirmed gone the caller ends its
    /// attachments. A repeat with the same `vm_run_id` returns the same attachments, the
    /// writable ones as [`WriteStart::GoOn`];
    /// any other open attachment is [`Refusal::UnsavedAttachmentOpen`], which
    /// names it, so of two starts at once one wins. A volume whose only copy of a layer is on
    /// another node is [`Refusal::PinnedToAnotherNode`].
    ///
    /// `resume` is the saved state that the VM starts from. Its volumes get
    /// their saved slots; one that has ended is
    /// [`Refusal::SavedStateEnded`], and a volume that has moved on or is no
    /// longer mounted is [`Refusal::SavedMismatch`].
    ///
    /// A `keep` entry with no live mount is [`Refusal::NotRequested`]. A
    /// sandbox that has failed is [`Refusal::SandboxFailed`]. With no live
    /// mount the answer is empty, unless one of its closed mounts was once
    /// confirmed, or it is still being created and has closed ones, or one of
    /// its closed mounts came with its create, that is, it is older than every
    /// run row of the sandbox: that is [`Refusal::MountsClosed`]. While any
    /// mount is live the answer has the volumes of the live ones alone, also
    /// if another of the create's mounts was closed. An empty answer says nothing of the slot
    /// rows of the old mounts: the sandbox has no volume only if
    /// [`crate::sandbox_has_volumes`] is false too. A volume that needs a new row on a stack of
    /// [`layer::CHECKPOINT_STACK_LAYERS`] layers or more is
    /// [`Refusal::StackFull`], before the VM starts.
    fn attach_for_start<'a>(&'a mut self, start: StartAttach<'a>)
    -> step!('a, Vec<BootAttachment>);

    /// The one report of a start about all its mounts. With no failure every
    /// mount is confirmed. All or none; a repeat is
    /// [`MountAnswer::AlreadyDone`]. A report that names a mount twice or
    /// leaves one out is [`Refusal::BadMountList`]. Every `attachment_id` is one of
    /// [`attachment_id`] of this `vm_run_id` for the mount's volume, or the
    /// report is [`Refusal::AttachmentConflict`]. A sandbox that is placed on
    /// another node than `node_id` is [`Refusal::NotOnSandboxNode`].
    ///
    /// A failure ends open attachments of this VM with no save, as far as the
    /// rule below allows. A failure after a mount of
    /// this VM was confirmed is [`Refusal::MountAlreadyWorked`]; a mount into
    /// a running sandbox is answered with [`Self::fail_mount`], which ends no
    /// attachment.
    ///
    /// A failure never ends the attachment of a volume that was ever in use:
    /// one with a layer, or with a mount that was ever confirmed, in any
    /// sandbox. Code that runs before this report may have written to it.
    /// Such an attachment stays open until a proof ends it. A volume never in
    /// use is still empty, and its attachment ends here.
    ///
    /// Mounts close only on a failed [`StartOf::Create`] of a sandbox no mount
    /// of which was ever confirmed. A failed [`StartOf::Wake`] keeps every
    /// mount row, and its answer is [`MountAnswer::Done`].
    ///
    /// [`MountFailure::DeviceAttachFailed`] and
    /// [`MountFailure::AttachOutcomeUnknown`] may work on another try: every
    /// mount row stays, and the next [`Self::attach_for_start`] attaches the
    /// whole set again. The caller tries again only after the node said that
    /// the old VM is off. [`MountFailure::MountFailed`] is for good: on a create,
    /// every volume mount of the sandbox ends and the answer is
    /// [`MountAnswer::FailedForGood`].
    fn report_start_mounts<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &'a str,
        of: StartOf,
        results: &'a [MountResult],
    ) -> step!('a, MountAnswer);

    fn confirm_mounted<'a>(
        &'a mut self,
        mount_id: SandboxMountId,
        attachment_id: VolumeAttachmentId,
    ) -> step!('a, MountAnswer);

    /// Ends the mount with its reason. The attachment stays open until the
    /// node confirms that the disk is out ([`Self::end_attachments`]).
    fn fail_mount<'a>(
        &'a mut self,
        mount_id: SandboxMountId,
        attachment_id: VolumeAttachmentId,
        reason: MountFailure,
    ) -> step!('a, MountAnswer);

    /// Ends a mount that has not worked, with no failure reason, when its
    /// caller gives it up. The attachment stays open, as after a failure.
    fn cancel_mount<'a>(&'a mut self, mount_id: SandboxMountId) -> step!('a, MountAnswer);

    /// In the caller's transaction, ends these attachments and raises their tokens. Every
    /// ender uses it: stop, forced stop, the periodic check, a VM that died
    /// and a lost node. One that has ended already is done, and no other
    /// attachment is touched.
    ///
    /// [`EndProof::AttachNeverSent`] marks the mounts of the sandbox and volume
    /// that are closed, not mounted and have no reason when it runs, also ones
    /// closed before the attach; one closed after it stays without a reason.
    /// So close first and end second. It and
    /// [`EndProof::AttachFailedNeverMounted`] record on the attachment's own
    /// mount rows that nothing was written under it, so it no longer counts as
    /// a writer.
    ///
    /// [`EndProof::AttachNeverSent`] and
    /// [`EndProof::AttachFailedNeverMounted`] end the one attachment they name
    /// and leave every other id alone. The caller fails every mount of the
    /// volume first ([`Self::fail_mount`]), in the same transaction; a
    /// refusal is a [`KeptAttachment`] in the answer, not an error.
    ///
    /// [`EndProof::NodeHoldsNothing`] ends any open attachment it is given.
    /// With [`EndProof::MachineLost`] a writable attachment on a volume whose
    /// delete is not asked for stays open ([`KeptAttachment`]), whatever its
    /// mounts said. [`EndProof::AttachNeverSent`] and
    /// [`EndProof::AttachFailedNeverMounted`] keep an attachment under which a
    /// mount worked, and a writable one under which a mount had an unknown
    /// outcome.
    ///
    /// The start report ([`Self::report_start_mounts`]) takes no proof and
    /// does not ask about an unknown outcome: a failed one ends an attachment
    /// of this VM on a volume never in use, also where an outcome is
    /// [`MountFailure::AttachOutcomeUnknown`].
    ///
    /// The store does not check that a save happened and cannot prove that the
    /// VM did not run after one. The caller ends an attachment only after its
    /// save, or when the machine is gone for good, or through a named give-up
    /// call. An attachment whose machine is alive is not ended just because its
    /// VM is gone.
    ///
    /// At a stop, the caller pauses the VM before the cut, does not let it run
    /// again before it is off, and records the result of the last save before
    /// it marks the sandbox stopped.
    fn end_attachments<'a>(
        &'a mut self,
        ids: &'a [VolumeAttachmentId],
        proof: EndProof,
    ) -> step!('a, Ended);

    /// Ends every open attachment of the sandbox, on the terms of
    /// [`Self::end_attachments`]. Only for a sandbox that is deleted (no row,
    /// or a row that reads `deleted`) and has no open run row, else
    /// [`Refusal::SandboxNotDeleted`], so that a late repeat never ends what a
    /// new run attached. A sandbox without run rows is covered by `deleted`
    /// alone. A stop uses [`Self::end_attachments`] with exact ids.
    fn end_sandbox_attachments<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        proof: EndProof,
    ) -> step!('a, Ended);

    /// Ends every open attachment of many sandboxes, on the terms of
    /// [`Self::end_attachments`]: for the paths that write off a gone node, in the run's
    /// transaction, so with [`EndProof::MachineLost`].
    fn end_attachments_of_sandboxes<'a>(
        &'a mut self,
        sandbox_ids: &'a [SandboxId],
    ) -> step!('a, Ended);

    /// For the delete of a sandbox. It marks for delete every volume of
    /// sandbox lifetime, not already marked or expired, that was mounted in
    /// this sandbox and that no other sandbox holds: no open
    /// attachment, no live mount and no earlier successful mount of a sandbox
    /// that still has its row. It closes the sandbox's live mounts and ends its
    /// attachments on the terms of [`Self::end_attachments`]. It refuses
    /// nothing, and a repeat finds nothing to do.
    fn delete_sandbox_volumes<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        proof: EndProof,
    ) -> step!('a, SandboxVolumesDeleted);

    /// For the periodic check, in attachment id order: the open attachments of
    /// sandboxes that are gone or have no active run. Those of a gone sandbox
    /// are listed also when it has no run rows. Never those of a sandbox that
    /// still has its row and has no run rows at all, or one that has its row
    /// and `managed_by = 'space'`. Listing
    /// ends nothing, and the caller must not end what it lists while the
    /// machine is alive.
    fn sandboxes_with_leftover_volumes<'a>(
        &'a mut self,
        after: Option<VolumeAttachmentId>,
        limit: i64,
    ) -> step!('a, Vec<Leftover>);

    /// Ends the live mounts of a gone sandbox and returns how many, after it
    /// checks again that the sandbox row is gone. Does nothing while the row is
    /// there. Refused with [`Refusal::AttachmentOpen`], with nothing written,
    /// while the sandbox has an open attachment.
    fn clean_up_gone_sandbox_volumes<'a>(&'a mut self, sandbox_id: SandboxId) -> step!('a, u64);

    /// Whether the sandbox may start a VM: not while it has an open
    /// attachment of an earlier VM run, whose writes have no saved record
    /// yet, whatever the start mounts. The refusal is
    /// [`Refusal::UnsavedAttachmentOpen`] and is not final.
    ///
    /// The node's road passes the new `vm_run_id`, in the transaction of its
    /// attach and before it. A request that has no run id yet passes `None`,
    /// which every open attachment refuses; it is the early answer only.
    ///
    /// A sandbox with no open attachment costs one read and locks nothing.
    fn check_start<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        vm_run_id: Option<&'a str>,
    ) -> step!('a, ());

    fn open_attachments<'a>(&'a mut self, sandbox_id: SandboxId) -> step!('a, Vec<OpenAttachment>);

    /// For a start that found no node and is given up. A failed
    /// [`StartOf::Create`] closes the sandbox's mounts that never worked and
    /// returns how many; with an open attachment it is
    /// [`Refusal::AttachmentOpen`]. A failed [`StartOf::Wake`] keeps every row
    /// and returns 0.
    fn close_unplaced_start<'a>(&'a mut self, sandbox_id: SandboxId, of: StartOf)
    -> step!('a, u64);

    /// Every node that a delete of the volume has to reach: those that made a
    /// layer of it, a deleted one too, and those that any run of an
    /// attached sandbox named since the attach, for ended attachments too.
    /// Those rows are rewritten in place, so every attachment is also in
    /// [`DeleteNodes::unnamed_attachments`].
    fn volume_delete_nodes<'a>(&'a mut self, volume_id: VolumeId) -> step!('a, DeleteNodes);

    /// One save of one volume, from `node_id`.
    ///
    /// A layer id that a save already recorded, with the same file, parent and
    /// merged layer, is [`SaveLayer::AlreadyDone`]: this is judged first, and
    /// neither the claim nor the node is part of the comparison. The same id
    /// with another digest, size, parent or merged layer is refused with
    /// [`Refusal::LayerConflict`]. A recorded layer that is marked for delete
    /// and not backed up is refused with [`Refusal::LayerBeingDeleted`], never
    /// [`SaveLayer::AlreadyDone`]: the node's file may be the only copy.
    ///
    /// Else the open attachment, the sandbox's node
    /// ([`Refusal::NotOnSandboxNode`]), the token, `built_on` and no running
    /// mount are required. `claim` names the attachment the layer was sealed
    /// under: if that one has ended, the answer is
    /// [`SaveLayer::AttachmentEnded`] even if the volume has a new one.
    ///
    /// Records `new` before its upload and makes it current. With `merged`,
    /// `new` sits on the merged layer, which must be registered
    /// ([`Self::insert_merged_layer`]), pass the rules of
    /// [`Self::check_before_seal`] and be in the object store. A file that was
    /// sealed onto a merged layer is only ever saved with it: the store never
    /// drops `merged` itself, and the caller sends it on every repeat.
    ///
    /// At a suspend or checkpoint, call this and then
    /// [`Self::record_saved_state`] in the same transaction: the state's row is
    /// for `new`, and a refusal of the second undoes the first when the
    /// transaction is dropped.
    ///
    /// The stack limit here is [`layer::MAX_STACK_LAYERS`] after the swap.
    /// When a seal onto a merged layer passed the check and the save is then
    /// refused for good or the stack is full, that is a fault: keep the file
    /// and the merged layer, start no new save of the volume, alert, and
    /// delete nothing.
    ///
    /// A new layer is recorded in `bucket`, under its object key, whatever
    /// place `new` names; with no bucket it is
    /// [`Refusal::LayerStorageNotSet`]. A repeat compares no bucket. An
    /// object key that `new` names then has to be the recorded one or end in
    /// the layer's id; send it empty.
    ///
    /// `vm_run_id` is that of the VM which saves. Empty is
    /// [`Refusal::EmptyVmRunId`], and one that does not derive the claimed
    /// attachment is [`Refusal::VmRunMismatch`]. It also stands in for the
    /// node: where the runs of the sandbox cannot tell the node of the
    /// attachment, the save is taken.
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument for each fact of the save"
    )]
    fn save_layer<'a>(
        &'a mut self,
        node_id: NodeId,
        vm_run_id: &'a str,
        claim: &'a WriteClaim,
        built_on: Option<LayerId>,
        new: &'a NewLayer,
        bucket: Option<&'a LayerBucket>,
        merged: Option<&'a MergedLayer>,
    ) -> step!('a, SaveLayer);

    /// The question before every seal, with or without a merged layer, for all
    /// volumes of the seal at once. Call it only when every earlier seal of
    /// each volume is recorded. All or none: the first volume that cannot go
    /// on gives the answer and nothing is written.
    ///
    /// Required for each: the attachment open under the token, on the
    /// sandbox's node ([`Refusal::NotOnSandboxNode`]), writable
    /// ([`Refusal::ReadOnly`]), `built_on` current, and room in the stack for
    /// this kind. With a merged layer also: it is registered with this
    /// content and storage, is this volume's, not marked for delete, stands for a run of
    /// the volume's own layers that ends at `built_on`, and every layer under
    /// it is in the object store. Its own object is there too: the caller
    /// uploads it before it asks. On [`SealCheck::Proceed`] the merged layer's
    /// row is set as stored; it makes no row.
    fn check_before_seal<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        kind: SealKind,
        volumes: &'a [SealVolume<'a>],
    ) -> step!('a, SealCheck);

    /// Gives up a registered merged layer. It marks the row and never touches
    /// the object store. The token counts only while `attachment_id` is open.
    /// [`ClearMerged::Cleared`] is done: commit.
    fn clear_merged_layer<'a>(
        &'a mut self,
        volume_id: VolumeId,
        fencing_token: FencingToken,
        merged_layer_id: LayerId,
        attachment_id: VolumeAttachmentId,
        object_key: &'a str,
    ) -> step!('a, ClearMerged);

    /// The rows of one checkpoint or suspend, one for each open attachment,
    /// from `node_id`, which must be the sandbox's node
    /// ([`Refusal::NotOnSandboxNode`]). A repeat is answered first and is not
    /// refused for its node, token or ended attachment.
    ///
    /// A suspend also ends the sandbox's attachments and raises their tokens,
    /// in this step. Call it only once the VM is confirmed off; ending the run
    /// is the caller's own work. A checkpoint ends nothing.
    ///
    /// Every open attachment that the report names is of `vm_run_id`, also one
    /// with no new layer and also on a repeat; else
    /// [`Refusal::NotOfRun`].
    ///
    /// Any answer but `Done` and `AlreadyDone`: drop the transaction, with
    /// whatever [`Self::save_layer`] wrote in it.
    ///
    /// A stop keeps no saved state: it is one [`Self::save_layer`] for each
    /// changed volume and then [`Self::end_attachments`] on the ids of the
    /// run's attachments, never the sandbox-wide verb.
    ///
    /// Two volumes of one report with the same new layer id are refused with
    /// [`Refusal::LayerConflict`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument for each fact of the save"
    )]
    fn record_saved_state<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &'a str,
        local_artifact_id: LocalArtifactId,
        origin: SavedOrigin,
        volumes: &'a [SavedVolume],
        bucket: Option<&'a LayerBucket>,
    ) -> step!('a, SaveOutcome);

    /// Ends one saved state. It is in use while a sandbox's current local
    /// artifact is this one. `node_id` must be the sandbox's node
    /// ([`Refusal::NotOnSandboxNode`]), unless there is nothing to end: the
    /// state has ended already, or it has no row and the sandbox has no open
    /// attachment, as a stopped sandbox without volumes. The answer is then
    /// [`EndSavedState::AlreadyEnded`].
    ///
    /// A state whose save has not arrived is remembered as ended, by a row
    /// that is ended already for each open attachment's volume with a current
    /// layer, so that the late save is [`SaveOutcome::SavedStateEnded`]; the
    /// answer is `Ended(0)`. When no open volume has a layer yet, no row can be
    /// written, the answer is [`EndSavedState::AlreadyEnded`] and a late save
    /// of the first layers revives the state.
    fn end_saved_state<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        local_artifact_id: LocalArtifactId,
    ) -> step!('a, EndSavedState);

    /// For the sandbox's delete. Returns how many rows ended.
    fn end_sandbox_saved_states<'a>(&'a mut self, sandbox_id: SandboxId) -> step!('a, u64);

    /// The live rows of one checkpoint or suspend.
    fn saved_states<'a>(
        &'a mut self,
        local_artifact_id: LocalArtifactId,
    ) -> step!('a, Vec<SavedState>);

    /// Whether the artifact has rows of volume saved states and none is live.
    /// For a repair pass.
    fn saved_states_all_ended<'a>(
        &'a mut self,
        local_artifact_id: LocalArtifactId,
    ) -> step!('a, bool);

    fn layer_stack<'a>(&'a mut self, top: Uuid) -> step!('a, Vec<Layer>);

    /// The layer is recorded at [`LayerBucket::place`] of `bucket`, whatever
    /// place `new` names.
    fn insert_layer<'a>(
        &'a mut self,
        volume_id: Uuid,
        parent_id: Option<Uuid>,
        new: &'a NewLayer,
        bucket: &'a LayerBucket,
    ) -> step!('a, InsertLayer);

    /// Sets `backup_completed_at`, only when every layer below has it.
    fn mark_layer_backed_up<'a>(
        &'a mut self,
        layer_id: Uuid,
        node_id: Uuid,
        content_sha256: &'a str,
    ) -> step!('a, MarkBackedUp);

    /// Registers a merged layer: its row, with where the object will be and no
    /// stored date, written before the upload starts. The claimed attachment
    /// has to be writable.
    ///
    /// The place is [`LayerBucket::place`] of `bucket`, whatever `merged`
    /// names, so no layer is recorded at another one's object. Upload there,
    /// and pass the placed layer to [`Self::check_before_seal`].
    fn insert_merged_layer<'a>(
        &'a mut self,
        claim: &'a WriteClaim,
        parent_id: Option<Uuid>,
        merged: &'a NewLayer,
        bucket: &'a LayerBucket,
    ) -> step!('a, InsertMerged);

    /// Layers of the node that still need an upload, in the order of their
    /// ids, after `after_layer_id`. The ids are random, so the order is only
    /// there to page by: a child can come before its parent, is then refused
    /// by [`Self::mark_layer_backed_up`], and is taken on the next full pass
    /// from the start. The caller pages to the end, so that uploads which keep
    /// failing do not hide the rest.
    fn layers_to_back_up<'a>(
        &'a mut self,
        source_node_id: Uuid,
        after_layer_id: Option<Uuid>,
        limit: u32,
    ) -> step!('a, BackupPage);

    fn release_layer_if_unused<'a>(&'a mut self, layer_id: Uuid) -> step!('a, Release);

    /// The periodic pass: marks for delete the layers that nothing names and no
    /// open attachment holds, at most `limit`, and returns how many. A layer
    /// with no stored date is taken only once its row is
    /// [`layer::UNSTORED_LAYER_GRACE`] old. It works from the rows, so one that
    /// an earlier pass missed, or that was held then, is found later. An
    /// implementation locks the volume row first and reads attachments, current
    /// layer and saved states in statements after the lock.
    fn sweep_unused_layers<'a>(&'a mut self, limit: u32) -> step!('a, u64);

    fn release_layers_of_volume<'a>(
        &'a mut self,
        volume_id: Uuid,
        former_current: Option<Uuid>,
    ) -> step!('a, u64);

    fn volume_has_layers_waiting_for_delete<'a>(&'a mut self, volume_id: Uuid) -> step!('a, bool);

    fn stack_backup_state<'a>(&'a mut self, top: Uuid) -> step!('a, Vec<(Uuid, bool)>);

    fn node_volume_need<'a>(&'a mut self, sandbox_id: SandboxId) -> step!('a, NodeVolumeNeed);

    /// Each volume of the sandbox's live mounts with its type.
    fn sandbox_volume_types<'a>(
        &'a mut self,
        sandbox_id: SandboxId,
    ) -> step!('a, Vec<(VolumeId, String)>);

    fn volume_types<'a>(&'a mut self, ids: &'a [VolumeId]) -> step!('a, Vec<(VolumeId, String)>);

    /// The nodes that hold the only copy of a current layer, or of a layer
    /// below one, and of each open attachment. A volume with an open
    /// attachment whose node cannot be told is [`Refusal::NodeUnknown`], never
    /// an empty answer: the placement then asks round.
    ///
    /// The node of an attachment is that of the sandbox's open run. With no
    /// open run, every run from the newest one at or before the attach has to
    /// name the same node. A sandbox with no run rows is on its active node,
    /// else on its target node.
    fn node_pin<'a>(&'a mut self, by: PinBy<'a>) -> step!('a, BTreeSet<NodeId>);

    fn node_holds<'a>(
        &'a mut self,
        node_id: NodeId,
        sandbox_ids: &'a [SandboxId],
    ) -> step!('a, NodeHolds);

    /// What keeps the node: open attachments and layers only it holds.
    fn node_volume_holds<'a>(&'a mut self, node_id: NodeId) -> step!('a, NodeVolumeHolds);

    fn nodes_with_unstored_layers<'a>(
        &'a mut self,
        after: Option<NodeId>,
        limit: i64,
    ) -> step!('a, Vec<NodeId>);

    /// The newest layer of the node that is not backed up and still in use.
    fn next_lost_layer<'a>(&'a mut self, node_id: NodeId) -> step!('a, Option<LayerId>);

    fn lost_layer_users<'a>(&'a mut self, layer_id: LayerId) -> step!('a, LostLayerUsers);

    /// A layer's file is gone with its node. Ends the saved states of the
    /// layer and of every layer above it, and moves volumes on any of them
    /// back to the layer below. Writes only when it returns
    /// [`LostLayerOutcome::Done`]. The caller has locked the node and the
    /// sandboxes in `locked`, and failed them.
    ///
    /// It locks the layer row before it reads whether the layer is backed up, so
    /// a mark that committed first is answered with [`LostLayerOutcome::Stored`].
    ///
    /// Before a caller gives a file up it looks for it in the object store,
    /// oldest layer first; one found whole is marked with
    /// [`Self::mark_layer_backed_up`] instead.
    fn give_up_lost_layer<'a>(
        &'a mut self,
        node_id: NodeId,
        layer_id: LayerId,
        locked: &'a LostLayerUsers,
    ) -> step!('a, LostLayerOutcome);

    /// A new volume that starts on a layer of another. Not built in any
    /// implementation.
    fn fork_volume<'a>(
        &'a mut self,
        source: VolumeId,
        layer_id: LayerId,
        new_volume: VolumeId,
    ) -> step!('a, Done);
}

/// The id of the `n`th attachment that one VM gets to one volume, `n` from 0.
/// Both stores derive it, so a repeat finds its row without a column for the
/// VM. A `vm_run_id` that is a version 7 UUID gives an id of that version and
/// time, so ids still sort by when the VM started.
#[must_use]
pub fn attachment_id(
    sandbox_id: SandboxId,
    volume_id: VolumeId,
    vm_run_id: &str,
    n: u32,
) -> VolumeAttachmentId {
    let digest = Sha256::new()
        .chain_update(b"volume-attachment\0")
        .chain_update(sandbox_id.as_uuid())
        .chain_update(volume_id.as_uuid())
        .chain_update(n.to_be_bytes())
        .chain_update(vm_run_id)
        .finalize();
    let mut bytes = [0; 16];
    for (byte, part) in bytes.iter_mut().zip(digest) {
        *byte = part;
    }
    let timed = Uuid::try_parse(vm_run_id)
        .ok()
        .filter(|run| run.get_version_num() == 7);
    let id = match timed {
        Some(run) => {
            let [a, b, c, d, e, f, ..] = run.into_bytes();
            let [.., g, h, i, j, k, l, m, n, o, p] = bytes;
            let millis = u64::from_be_bytes([0, 0, a, b, c, d, e, f]);
            uuid::Builder::from_unix_timestamp_millis(millis, &[g, h, i, j, k, l, m, n, o, p])
                .into_uuid()
        }
        None => uuid::Builder::from_custom_bytes(bytes).into_uuid(),
    };
    VolumeAttachmentId::from_uuid(id)
}

fn not_built<T>(step: &'static str) -> Result<T, StepError> {
    Err(StepError::NotBuilt { step })
}

/// [`not_built`] for the functions whose signature has [`DbError`].
pub(crate) fn not_built_db(step: &'static str) -> DbError {
    DbError::from(sqlx::Error::Configuration(
        format!("volume step not built: {step}").into(),
    ))
}

/// What the sandbox needs from a node on account of its volumes. Not built:
/// it returns an error, never [`NodeVolumeNeed::Nothing`].
pub async fn sandbox_node_volume_need(
    _executor: impl Executor<'_>,
    _sandbox_id: Uuid,
) -> Result<NodeVolumeNeed, DbError> {
    Err(not_built_db("sandbox_node_volume_need"))
}

/// One statement: open attachments of VMs whose sandbox's active run is on the
/// node, and layers the node made that are not backed up, marked for delete or
/// deleted. Not
/// built.
pub async fn node_volume_holds(
    _executor: impl Executor<'_>,
    _node: NodeId,
) -> Result<NodeVolumeHolds, DbError> {
    Err(not_built_db("node_volume_holds"))
}

pub async fn nodes_with_unstored_layers(
    _executor: impl Executor<'_>,
    _after: Option<NodeId>,
    _limit: i64,
) -> Result<Vec<NodeId>, DbError> {
    Err(not_built_db("nodes_with_unstored_layers"))
}

/// Still in use, newest first. Not built.
pub async fn next_lost_layer(
    _executor: impl Executor<'_>,
    _node: NodeId,
) -> Result<Option<LayerId>, DbError> {
    Err(not_built_db("next_lost_layer"))
}

pub async fn lost_layer_users(
    _executor: impl Executor<'_>,
    _layer: LayerId,
) -> Result<LostLayerUsers, DbError> {
    Err(not_built_db("lost_layer_users"))
}

/// [`VolumeSteps::end_attachments_of_sandboxes`] on the caller's transaction.
pub async fn end_attachments_of_sandboxes(
    _tx: &mut Tx<'_>,
    _sandbox_ids: &[SandboxId],
) -> Result<Ended, DbError> {
    Err(not_built_db("end_attachments_of_sandboxes"))
}

/// [`VolumeSteps::give_up_lost_layer`] for a caller that holds an executor. In
/// the caller's transaction: the node row `FOR SHARE`, the node check, the
/// sandboxes in id order, fail them, then this. Not built.
pub async fn give_up_lost_layer<C>(
    _tx: &mut C,
    _node: NodeId,
    _layer: LayerId,
    _locked: &LostLayerUsers,
) -> Result<LostLayerOutcome, DbError>
where
    C: Send,
    for<'a> &'a mut C: Executor<'a>,
{
    Err(not_built_db("give_up_lost_layer"))
}

/// The longest mount path that `sandbox_mounts` takes, in bytes.
#[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
pub(crate) const MAX_PATH_BYTES: usize = 1024;

/// Whether one path is the other or lies inside it.
#[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
pub(crate) fn overlaps(a: &str, b: &str) -> bool {
    let inside = |child: &str, parent: &str| {
        child
            .strip_prefix(parent.trim_end_matches('/'))
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    inside(a, b) || inside(b, a)
}

/// The rules of a [`MountRequest`] that need no stored row.
#[cfg_attr(not(any(test, feature = "test-support")), allow(dead_code))]
pub(crate) fn check_mount_list(request: &MountRequest<'_>) -> Result<(), Refusal> {
    let volumes = &request.volumes;
    let all: Vec<_> = volumes
        .iter()
        .flat_map(|volume| volume.mounts.iter().map(|mount| (volume.volume_id, mount)))
        .collect();
    let named: BTreeSet<_> = volumes.iter().map(|volume| volume.volume_id).collect();
    let ids: BTreeSet<_> = all.iter().map(|(_, mount)| mount.mount_id).collect();
    let paths: BTreeSet<_> = all.iter().map(|(_, mount)| mount.path).collect();
    if volumes.is_empty()
        || volumes.iter().any(|volume| volume.mounts.is_empty())
        || named.len() != volumes.len()
        || ids.len() != all.len()
        || paths.len() != all.len()
    {
        return Err(Refusal::BadMountList);
    }
    let bad = |subpath: &str| {
        subpath.is_empty()
            || subpath.starts_with('/')
            || subpath.split('/').any(|part| part == "..")
    };
    if all.iter().any(|(_, mount)| mount.subpath.is_some_and(bad)) {
        return Err(Refusal::BadSubpath);
    }
    if let Some(volume) = volumes
        .iter()
        .find(|volume| volume.mounts.iter().all(|mount| mount.read_only))
    {
        return Err(Refusal::OnlyReadOnlyPaths {
            volume_id: volume.volume_id,
        });
    }
    Ok(())
}

impl VolumeSteps for Tx<'static> {
    fn postgres(&mut self) -> Option<&mut Tx<'static>> {
        Some(self)
    }

    async fn attach_for_new_vm(
        &mut self,
        _sandbox_id: SandboxId,
        _node_id: NodeId,
        _vm_run_id: &str,
        _slots: u32,
        _new: &[VolumeId],
        _saved: &[SavedState],
    ) -> Result<Attach, StepError> {
        not_built("attach_for_new_vm")
    }

    async fn request_mounts(
        &mut self,
        _request: &MountRequest<'_>,
    ) -> Result<Requested, StepError> {
        not_built("request_mounts")
    }

    async fn ensure_attachment(
        &mut self,
        _org_id: OrgId,
        _sandbox_id: SandboxId,
        _volume_id: VolumeId,
        _vm_run_id: &str,
        _booted_slots: u32,
    ) -> Result<BootAttachment, StepError> {
        not_built("ensure_attachment")
    }

    async fn attach_for_start(
        &mut self,
        _start: StartAttach<'_>,
    ) -> Result<Vec<BootAttachment>, StepError> {
        not_built("attach_for_start")
    }

    async fn report_start_mounts(
        &mut self,
        _sandbox_id: SandboxId,
        _node_id: NodeId,
        _vm_run_id: &str,
        _of: StartOf,
        _results: &[MountResult],
    ) -> Result<MountAnswer, StepError> {
        not_built("report_start_mounts")
    }

    async fn confirm_mounted(
        &mut self,
        _mount_id: SandboxMountId,
        _attachment_id: VolumeAttachmentId,
    ) -> Result<MountAnswer, StepError> {
        not_built("confirm_mounted")
    }

    async fn fail_mount(
        &mut self,
        _mount_id: SandboxMountId,
        _attachment_id: VolumeAttachmentId,
        _reason: MountFailure,
    ) -> Result<MountAnswer, StepError> {
        not_built("fail_mount")
    }

    async fn cancel_mount(&mut self, _mount_id: SandboxMountId) -> Result<MountAnswer, StepError> {
        not_built("cancel_mount")
    }

    async fn end_attachments(
        &mut self,
        _ids: &[VolumeAttachmentId],
        _proof: EndProof,
    ) -> Result<Ended, StepError> {
        not_built("end_attachments")
    }

    async fn end_sandbox_attachments(
        &mut self,
        _sandbox_id: SandboxId,
        _proof: EndProof,
    ) -> Result<Ended, StepError> {
        not_built("end_sandbox_attachments")
    }

    async fn delete_sandbox_volumes(
        &mut self,
        _sandbox_id: SandboxId,
        _proof: EndProof,
    ) -> Result<SandboxVolumesDeleted, StepError> {
        not_built("delete_sandbox_volumes")
    }

    async fn end_attachments_of_sandboxes(
        &mut self,
        _sandbox_ids: &[SandboxId],
    ) -> Result<Ended, StepError> {
        not_built("end_attachments_of_sandboxes")
    }

    async fn sandboxes_with_leftover_volumes(
        &mut self,
        _after: Option<VolumeAttachmentId>,
        _limit: i64,
    ) -> Result<Vec<Leftover>, StepError> {
        not_built("sandboxes_with_leftover_volumes")
    }

    async fn clean_up_gone_sandbox_volumes(
        &mut self,
        _sandbox_id: SandboxId,
    ) -> Result<u64, StepError> {
        not_built("clean_up_gone_sandbox_volumes")
    }

    async fn check_start(
        &mut self,
        _sandbox_id: SandboxId,
        _vm_run_id: Option<&str>,
    ) -> Result<(), StepError> {
        not_built("check_start")
    }

    async fn open_attachments(
        &mut self,
        _sandbox_id: SandboxId,
    ) -> Result<Vec<OpenAttachment>, StepError> {
        not_built("open_attachments")
    }

    async fn save_layer(
        &mut self,
        _node_id: NodeId,
        _vm_run_id: &str,
        _claim: &WriteClaim,
        _built_on: Option<LayerId>,
        _new: &NewLayer,
        _bucket: Option<&LayerBucket>,
        _merged: Option<&MergedLayer>,
    ) -> Result<SaveLayer, StepError> {
        not_built("save_layer")
    }

    async fn check_before_seal(
        &mut self,
        _sandbox_id: SandboxId,
        _node_id: NodeId,
        _kind: SealKind,
        _volumes: &[SealVolume<'_>],
    ) -> Result<SealCheck, StepError> {
        not_built("check_before_seal")
    }

    async fn clear_merged_layer(
        &mut self,
        _volume_id: VolumeId,
        _fencing_token: FencingToken,
        _merged_layer_id: LayerId,
        _attachment_id: VolumeAttachmentId,
        _object_key: &str,
    ) -> Result<ClearMerged, StepError> {
        not_built("clear_merged_layer")
    }

    async fn sweep_unused_layers(&mut self, _limit: u32) -> Result<u64, StepError> {
        not_built("sweep_unused_layers")
    }

    async fn saved_states_all_ended(
        &mut self,
        _local_artifact_id: LocalArtifactId,
    ) -> Result<bool, StepError> {
        not_built("saved_states_all_ended")
    }

    async fn record_saved_state(
        &mut self,
        _sandbox_id: SandboxId,
        _node_id: NodeId,
        _vm_run_id: &str,
        _local_artifact_id: LocalArtifactId,
        _origin: SavedOrigin,
        _volumes: &[SavedVolume],
        _bucket: Option<&LayerBucket>,
    ) -> Result<SaveOutcome, StepError> {
        not_built("record_saved_state")
    }

    async fn end_saved_state(
        &mut self,
        _sandbox_id: SandboxId,
        _node_id: NodeId,
        _local_artifact_id: LocalArtifactId,
    ) -> Result<EndSavedState, StepError> {
        not_built("end_saved_state")
    }

    async fn end_sandbox_saved_states(&mut self, _sandbox_id: SandboxId) -> Result<u64, StepError> {
        not_built("end_sandbox_saved_states")
    }

    async fn saved_states(
        &mut self,
        _local_artifact_id: LocalArtifactId,
    ) -> Result<Vec<SavedState>, StepError> {
        not_built("saved_states")
    }

    async fn layer_stack(&mut self, top: Uuid) -> Result<Vec<Layer>, StepError> {
        Ok(layer::layer_stack(self, top).await?)
    }

    async fn insert_layer(
        &mut self,
        volume_id: Uuid,
        parent_id: Option<Uuid>,
        new: &NewLayer,
        bucket: &LayerBucket,
    ) -> Result<InsertLayer, StepError> {
        Ok(layer::insert_layer(self, volume_id, parent_id, new, bucket).await?)
    }

    async fn mark_layer_backed_up(
        &mut self,
        layer_id: Uuid,
        node_id: Uuid,
        content_sha256: &str,
    ) -> Result<MarkBackedUp, StepError> {
        Ok(layer::mark_layer_backed_up(self, layer_id, node_id, content_sha256).await?)
    }

    async fn insert_merged_layer(
        &mut self,
        claim: &WriteClaim,
        parent_id: Option<Uuid>,
        merged: &NewLayer,
        bucket: &LayerBucket,
    ) -> Result<InsertMerged, StepError> {
        Ok(layer::insert_merged_layer(self, claim, parent_id, merged, bucket).await?)
    }

    async fn layers_to_back_up(
        &mut self,
        source_node_id: Uuid,
        after_layer_id: Option<Uuid>,
        limit: u32,
    ) -> Result<BackupPage, StepError> {
        Ok(layer::layers_to_back_up(self, source_node_id, after_layer_id, limit).await?)
    }

    async fn release_layer_if_unused(&mut self, layer_id: Uuid) -> Result<Release, StepError> {
        Ok(layer::release_layer_if_unused(self, layer_id).await?)
    }

    async fn release_layers_of_volume(
        &mut self,
        volume_id: Uuid,
        former_current: Option<Uuid>,
    ) -> Result<u64, StepError> {
        Ok(layer::release_layers_of_volume(self, volume_id, former_current).await?)
    }

    async fn volume_has_layers_waiting_for_delete(
        &mut self,
        volume_id: Uuid,
    ) -> Result<bool, StepError> {
        Ok(layer::volume_has_layers_waiting_for_delete(self, volume_id).await?)
    }

    async fn stack_backup_state(&mut self, top: Uuid) -> Result<Vec<(Uuid, bool)>, StepError> {
        Ok(layer::stack_backup_state(self, top).await?)
    }

    async fn node_volume_need(
        &mut self,
        _sandbox_id: SandboxId,
    ) -> Result<NodeVolumeNeed, StepError> {
        not_built("node_volume_need")
    }

    async fn sandbox_volume_types(
        &mut self,
        _sandbox_id: SandboxId,
    ) -> Result<Vec<(VolumeId, String)>, StepError> {
        not_built("sandbox_volume_types")
    }

    async fn volume_types(
        &mut self,
        _ids: &[VolumeId],
    ) -> Result<Vec<(VolumeId, String)>, StepError> {
        not_built("volume_types")
    }

    async fn node_pin(&mut self, _by: PinBy<'_>) -> Result<BTreeSet<NodeId>, StepError> {
        not_built("node_pin")
    }

    async fn close_unplaced_start(
        &mut self,
        _sandbox_id: SandboxId,
        _of: StartOf,
    ) -> Result<u64, StepError> {
        not_built("close_unplaced_start")
    }

    async fn volume_delete_nodes(
        &mut self,
        _volume_id: VolumeId,
    ) -> Result<DeleteNodes, StepError> {
        not_built("volume_delete_nodes")
    }

    async fn node_holds(
        &mut self,
        _node_id: NodeId,
        _sandbox_ids: &[SandboxId],
    ) -> Result<NodeHolds, StepError> {
        not_built("node_holds")
    }

    async fn node_volume_holds(&mut self, _node_id: NodeId) -> Result<NodeVolumeHolds, StepError> {
        not_built("node_volume_holds")
    }

    async fn nodes_with_unstored_layers(
        &mut self,
        _after: Option<NodeId>,
        _limit: i64,
    ) -> Result<Vec<NodeId>, StepError> {
        not_built("nodes_with_unstored_layers")
    }

    async fn next_lost_layer(&mut self, _node_id: NodeId) -> Result<Option<LayerId>, StepError> {
        not_built("next_lost_layer")
    }

    async fn lost_layer_users(&mut self, _layer_id: LayerId) -> Result<LostLayerUsers, StepError> {
        not_built("lost_layer_users")
    }

    async fn give_up_lost_layer(
        &mut self,
        _node_id: NodeId,
        _layer_id: LayerId,
        _locked: &LostLayerUsers,
    ) -> Result<LostLayerOutcome, StepError> {
        not_built("give_up_lost_layer")
    }

    async fn fork_volume(
        &mut self,
        _source: VolumeId,
        _layer_id: LayerId,
        _new_volume: VolumeId,
    ) -> Result<Done, StepError> {
        not_built("fork_volume")
    }
}
