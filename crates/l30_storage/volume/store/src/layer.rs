//! Layers: the saved files that a volume is made of.
//!
//! Each step runs in the caller's transaction, at `READ COMMITTED`. Whoever
//! starts or stops using a layer locks its row first, so the statement that
//! follows the lock sees what the other one committed. Rows are locked
//! `FOR NO KEY UPDATE`, which the foreign key checks of new rows do not wait
//! for: volumes before layers, and a layer before the layer below it.
//!
//! A release first locks the volumes that made the layers it may mark, so it
//! takes turns with an attach of one of them.
//! [`crate::memory`] holds the behaviour that the stand-in follows.

use time::OffsetDateTime;
use uuid::Uuid;

/// The most layers one stack may hold: a stop or suspend goes up to here.
pub const MAX_STACK_LAYERS: usize = 255;
/// A checkpoint that a caller asked for, a fork, and a start or resume are
/// refused on a stack of this many layers or more.
pub const CHECKPOINT_STACK_LAYERS: usize = 240;
/// A save on a timer waits on a stack of this many layers or more.
pub const TIMED_STACK_LAYERS: usize = 200;
/// A fork is refused when the layer it starts from is deeper than this,
/// counting that layer. A fork cannot merge its source's layers, so it cannot
/// get shallower than it started.
pub const FORK_STACK_LAYERS: usize = 100;
/// The sweep leaves a layer with no stored date alone until its row is this
/// old, so that a merged layer is not taken while its upload runs.
pub const UNSTORED_LAYER_GRACE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// Where the file of a layer is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayerStorage {
    S3 { bucket: String, object_key: String },
}

/// A layer to record. The node that made the file picks `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewLayer {
    pub id: Uuid,
    pub storage: LayerStorage,
    pub size_bytes: i64,
    /// 64 lower-case hex characters. The column is `BYTEA`: the Postgres body
    /// decodes this.
    pub content_sha256: String,
    pub source_node_id: Uuid,
}

/// A recorded layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layer {
    pub id: Uuid,
    /// The volume whose save made it.
    pub volume_id: Uuid,
    pub parent_id: Option<Uuid>,
    pub storage: LayerStorage,
    pub size_bytes: i64,
    pub content_sha256: String,
    pub source_node_id: Uuid,
    pub created_at: OffsetDateTime,
    /// Set once this layer and every layer below it are in the object store.
    pub backup_completed_at: Option<OffsetDateTime>,
    pub delete_requested_at: Option<OffsetDateTime>,
    pub deleted_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertLayer {
    Inserted,
    AlreadyDone,
    /// The id is taken by a different layer.
    OtherLayer,
    ParentBeingDeleted,
    StackFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkBackedUp {
    Done,
    AlreadyDone,
    BelowNotBackedUp { layer_id: Uuid },
    OtherNode,
    OtherDigest,
    BeingDeleted,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertMerged {
    Inserted,
    AlreadyDone,
    StaleToken,
    AttachmentEnded,
    OtherLayer,
    ParentNotBackedUp,
    ParentBeingDeleted,
    /// `parent_id` has no row.
    NoSuchParent,
    /// `parent_id` is not a layer of the volume's current stack.
    ParentNotInVolume,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Release {
    MarkedForDelete,
    StillUsed,
    AlreadyMarked,
    NotFound,
}

/// A layer whose file the cleanup job may delete now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerToDelete {
    pub id: Uuid,
    pub storage: LayerStorage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkDeleted {
    Done,
    AlreadyDone,
    /// Nobody asked for the delete of this layer.
    NotMarked,
    /// Never recorded as stored and marked less than 24 hours ago: an upload
    /// of it may still be running.
    TooEarly,
    NotFound,
}
