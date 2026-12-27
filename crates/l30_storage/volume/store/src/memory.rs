//! An in-memory stand-in for the volume tables, for callers that test without
//! Postgres.
//!
//! [`MemVolumes::begin`] gives a [`MemTx`], which implements
//! [`VolumeSteps`](crate::contract::VolumeSteps). One transaction runs at a
//! time, so `begin` waits for the open one, as a step waits for a row lock.
//! [`MemTx::commit`] applies its writes and dropping it discards them.
//!
//! It keeps every row, ended ones too ([`MemVolumes::rows`]), and can stop or
//! fail around a commit. The state lives in this process only, so it does not
//! outlive a killed caller.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::VolumeId;
use pplx_space_node_model::NodeVolumeNeed;
use pplx_space_postgres_pool::DbError;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use time::OffsetDateTime;
use tokio::sync::{Mutex, OwnedMutexGuard};
use uuid::Uuid;

use crate::contract::{
    Access, FencingToken, FileOwner, LayerId, MountFailure, SandboxMountId, SavedOrigin,
    VolumeAttachmentId, VolumeStore,
};
use crate::layer::Layer;

mod steps;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeRow {
    /// `s3` or `ebs`.
    pub volume_type: String,
    /// `sandbox` unless the volume outlives the sandboxes that mount it.
    pub lifetime: String,
    pub current_layer: Option<LayerId>,
    pub fencing_token: FencingToken,
    pub delete_requested: bool,
    pub org_id: Option<OrgId>,
    pub limit_mib: i64,
    pub owner: Option<FileOwner>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentRow {
    pub id: VolumeAttachmentId,
    pub volume_id: VolumeId,
    pub sandbox_id: SandboxId,
    pub node_id: NodeId,
    pub access: Access,
    pub slot: i64,
    pub created_at: OffsetDateTime,
    /// Set when it ended.
    pub ended: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountRow {
    pub id: SandboxMountId,
    pub operation_id: Uuid,
    pub sandbox_id: SandboxId,
    pub volume_id: VolumeId,
    pub path: String,
    pub access: Access,
    pub subpath: Option<String>,
    pub mounted: bool,
    /// The attachment under which it last worked.
    pub mounted_by: Option<VolumeAttachmentId>,
    pub failure: Option<MountFailure>,
    pub unmounted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerRow {
    pub layer: Layer,
    /// Orders layers by age.
    pub seq: u64,
    /// Whether a save ever made it current.
    pub was_current: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedStateRow {
    pub id: SnapshotId,
    pub volume_id: VolumeId,
    pub layer_id: LayerId,
    pub origin: SavedOrigin,
    pub sandbox_id: SandboxId,
    pub local_artifact_id: LocalArtifactId,
    pub slot: i64,
    pub deleted: bool,
}

/// Every row, ended and deleted ones too.
#[derive(Debug, Clone, Default)]
pub struct Rows {
    pub volumes: BTreeMap<VolumeId, VolumeRow>,
    pub attachments: Vec<AttachmentRow>,
    pub mounts: Vec<MountRow>,
    pub layers: Vec<LayerRow>,
    pub saved_states: Vec<SavedStateRow>,
}

#[derive(Debug, Clone, Default)]
struct State {
    rows: Rows,
    seq: u64,
    draining: BTreeSet<NodeId>,
    in_use: BTreeSet<LocalArtifactId>,
    gone_sandboxes: BTreeSet<SandboxId>,
    creating_sandboxes: BTreeSet<SandboxId>,
    failed_sandboxes: BTreeSet<SandboxId>,
    going_down_sandboxes: BTreeSet<SandboxId>,
    idle_sandboxes: BTreeSet<SandboxId>,
    /// The open run of each sandbox. A sandbox with none has no run.
    runs: BTreeMap<SandboxId, Option<NodeId>>,
    /// The runs of a sandbox that has run rows, in order. One with none here
    /// stands for a sandbox that has no rows to read.
    run_rows: BTreeMap<SandboxId, Vec<(u64, NodeId)>>,
    /// Where in that order the newest run row with no node was made.
    unnamed_runs: BTreeMap<SandboxId, u64>,
    /// Where in that order each attachment was made.
    opened_at: BTreeMap<VolumeAttachmentId, u64>,
    /// When each ended attachment ended.
    ended_at: BTreeMap<VolumeAttachmentId, OffsetDateTime>,
    /// Ended attachments under which nothing was ever written.
    never_wrote: BTreeSet<VolumeAttachmentId>,
    /// Attachments under which an attach has an unknown outcome.
    outcome_unknown: BTreeSet<VolumeAttachmentId>,
    /// Mounts confirmed into a running sandbox.
    confirmed_running: BTreeSet<SandboxMountId>,
    /// Mounts asked for after the sandbox's first run row.
    added_running: BTreeSet<SandboxMountId>,
    need: BTreeMap<SandboxId, NodeVolumeNeed>,
    failing_need: BTreeSet<SandboxId>,
}

/// Where a [`MemTx::commit`] is, with the steps of the transaction that wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitPoint {
    Before(Vec<&'static str>),
    After(Vec<&'static str>),
}

/// A commit whose answer the caller did not get, or that did not happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CommitError {
    #[error("the commit failed: nothing was written")]
    Failed,
    /// The caller cannot tell whether the writes were applied.
    #[error("the answer to the commit is not known")]
    AnswerNotKnown,
}

impl VolumeStore for MemVolumes {
    type Tx = MemTx;
    type CommitError = CommitError;

    async fn begin(&self) -> Result<MemTx, DbError> {
        Ok(MemVolumes::begin(self).await)
    }

    async fn commit(tx: MemTx) -> Result<(), CommitError> {
        tx.commit()
    }
}

type Hook = Arc<dyn Fn(&CommitPoint) + Send + Sync>;

#[derive(Default)]
struct Faults {
    hook: Option<Hook>,
    next: Option<CommitError>,
}

/// The stand-in database. Clones share it.
#[derive(Clone, Default)]
pub struct MemVolumes {
    state: Arc<Mutex<State>>,
    faults: Arc<StdMutex<Faults>>,
}

impl MemVolumes {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn begin(&self) -> MemTx {
        let guard = Arc::clone(&self.state).lock_owned().await;
        MemTx {
            work: guard.clone(),
            guard,
            wrote: Vec::new(),
            faults: Arc::clone(&self.faults),
        }
    }

    /// The committed rows. Waits for an open transaction.
    pub async fn rows(&self) -> Rows {
        self.state.lock().await.rows.clone()
    }

    pub async fn insert_volume(&self, id: VolumeId, volume_type: &str) {
        self.state.lock().await.rows.volumes.insert(
            id,
            VolumeRow {
                volume_type: volume_type.to_owned(),
                lifetime: "sandbox".to_owned(),
                current_layer: None,
                fencing_token: 0,
                delete_requested: false,
                org_id: None,
                limit_mib: 0,
                owner: None,
            },
        );
    }

    /// Whose the volume is. A volume with no owner is not found by
    /// `ensure_attachment` or `attach_for_start`.
    pub async fn set_volume_owner(&self, id: VolumeId, org_id: OrgId, limit_mib: i64) {
        if let Some(volume) = self.state.lock().await.rows.volumes.get_mut(&id) {
            volume.org_id = Some(org_id);
            volume.limit_mib = limit_mib;
        }
    }

    pub async fn set_volume_lifetime(&self, id: VolumeId, lifetime: &str) {
        if let Some(volume) = self.state.lock().await.rows.volumes.get_mut(&id) {
            lifetime.clone_into(&mut volume.lifetime);
        }
    }

    pub async fn set_volume_file_owner(&self, id: VolumeId, owner: FileOwner) {
        if let Some(volume) = self.state.lock().await.rows.volumes.get_mut(&id) {
            volume.owner = Some(owner);
        }
    }

    /// Gives the sandbox a new run on `node_id`.
    pub async fn set_sandbox_node(&self, sandbox_id: SandboxId, node_id: NodeId) {
        self.open_run(sandbox_id, Some(node_id)).await;
    }

    /// The sandbox has a new run that names no node yet.
    pub async fn set_sandbox_unplaced(&self, sandbox_id: SandboxId) {
        self.open_run(sandbox_id, None).await;
    }

    /// The sandbox has no open run.
    pub async fn end_sandbox_run(&self, sandbox_id: SandboxId) {
        self.state.lock().await.runs.remove(&sandbox_id);
    }

    /// Gives the sandbox a new run on `node_id` that leaves a run row.
    pub async fn add_run_row(&self, sandbox_id: SandboxId, node_id: NodeId) {
        let mut state = self.state.lock().await;
        state.run_rows.entry(sandbox_id).or_default();
        drop(state);
        self.open_run(sandbox_id, Some(node_id)).await;
    }

    async fn open_run(&self, sandbox_id: SandboxId, node: Option<NodeId>) {
        let mut state = self.state.lock().await;
        state.runs.insert(sandbox_id, node);
        state.idle_sandboxes.remove(&sandbox_id);
        state.going_down_sandboxes.remove(&sandbox_id);
        state.seq += 1;
        let seq = state.seq;
        match (state.run_rows.get_mut(&sandbox_id), node) {
            (Some(rows), Some(node)) => rows.push((seq, node)),
            (_, None) => {
                state.unnamed_runs.insert(sandbox_id, seq);
            }
            (None, Some(_)) => {}
        }
    }

    /// Makes a layer and the ends of its volume's attachments older, for the
    /// sweep's grace period, which starts at the later of the two.
    #[cfg(test)]
    pub(crate) async fn age_layer(&self, id: Uuid, by: std::time::Duration) {
        let mut state = self.state.lock().await;
        let State { rows, ended_at, .. } = &mut *state;
        let Some(row) = rows.layers.iter_mut().find(|row| row.layer.id == id) else {
            return;
        };
        row.layer.created_at -= by;
        for attachment in &rows.attachments {
            if attachment.volume_id.as_uuid() == row.layer.volume_id
                && let Some(ended) = ended_at.get_mut(&attachment.id)
            {
                *ended -= by;
            }
        }
    }

    /// Stands for the delete verb, which checks nothing here.
    pub async fn set_delete_requested(&self, id: VolumeId) {
        if let Some(volume) = self.state.lock().await.rows.volumes.get_mut(&id) {
            volume.delete_requested = true;
        }
    }

    pub async fn set_node_draining(&self, node_id: NodeId) {
        self.state.lock().await.draining.insert(node_id);
    }

    /// A sandbox's current local artifact is this one.
    pub async fn set_saved_state_in_use(&self, local_artifact_id: LocalArtifactId) {
        self.state.lock().await.in_use.insert(local_artifact_id);
    }

    /// The sandbox's row is removed, so that its mounts of the past no longer
    /// tie a volume to it.
    pub async fn remove_sandbox(&self, sandbox_id: SandboxId) {
        self.state.lock().await.gone_sandboxes.insert(sandbox_id);
    }

    /// The sandbox is still being created.
    pub async fn set_sandbox_creating(&self, sandbox_id: SandboxId) {
        let mut state = self.state.lock().await;
        state.creating_sandboxes.insert(sandbox_id);
    }

    pub async fn set_sandbox_failed(&self, sandbox_id: SandboxId) {
        let mut state = self.state.lock().await;
        state.creating_sandboxes.remove(&sandbox_id);
        state.failed_sandboxes.insert(sandbox_id);
    }

    /// The sandbox is stopping, suspending or paused.
    pub async fn set_sandbox_going_down(&self, sandbox_id: SandboxId) {
        let mut state = self.state.lock().await;
        state.going_down_sandboxes.insert(sandbox_id);
    }

    /// The sandbox has run rows and none is active.
    pub async fn set_no_active_run(&self, sandbox_id: SandboxId) {
        self.state.lock().await.idle_sandboxes.insert(sandbox_id);
    }

    /// Overrides what `node_volume_need` answers for the sandbox.
    pub async fn set_node_volume_need(&self, sandbox_id: SandboxId, need: NodeVolumeNeed) {
        self.state.lock().await.need.insert(sandbox_id, need);
    }

    pub async fn fail_node_volume_need(&self, sandbox_id: SandboxId) {
        self.state.lock().await.failing_need.insert(sandbox_id);
    }

    /// Runs `hook` before and after each commit that writes. The hook may
    /// block to hold the caller there.
    pub fn set_commit_hook(&self, hook: impl Fn(&CommitPoint) + Send + Sync + 'static) {
        lock(&self.faults).hook = Some(Arc::new(hook));
    }

    /// The next commit that writes returns `error`. With
    /// [`CommitError::AnswerNotKnown`] the writes are applied first.
    pub fn fail_next_commit(&self, error: CommitError) {
        lock(&self.faults).next = Some(error);
    }
}

fn lock(faults: &StdMutex<Faults>) -> MutexGuard<'_, Faults> {
    faults.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An open transaction of [`MemVolumes`].
pub struct MemTx {
    guard: OwnedMutexGuard<State>,
    work: State,
    /// The steps that wrote.
    wrote: Vec<&'static str>,
    faults: Arc<StdMutex<Faults>>,
}

impl MemTx {
    /// Applies the writes. A transaction that wrote nothing cannot fail.
    pub fn commit(mut self) -> Result<(), CommitError> {
        if self.wrote.is_empty() {
            return Ok(());
        }
        let (hook, fault) = {
            let mut faults = lock(&self.faults);
            (faults.hook.clone(), faults.next.take())
        };
        if let Some(hook) = &hook {
            hook(&CommitPoint::Before(self.wrote.clone()));
        }
        if fault == Some(CommitError::Failed) {
            return Err(CommitError::Failed);
        }
        *self.guard = self.work;
        drop(self.guard);
        if let Some(hook) = &hook {
            hook(&CommitPoint::After(self.wrote));
        }
        fault.map_or(Ok(()), Err)
    }
}
