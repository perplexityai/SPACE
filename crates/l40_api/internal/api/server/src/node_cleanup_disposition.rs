//! `CheckNodeCleanupDisposition`: whether the calling node may remove each
//! local leftover it names. Read-only: answering changes nothing.
//!
//! Only `DROP` lets a node remove anything, so every answer this module can't
//! prove is `KEEP`: an unknown candidate kind, a malformed or duplicate
//! candidate, a snapshot that isn't the named sandbox's, a sandbox with no
//! row, and a caller at an address with no registered node.
//!
//! An abandoned remote restore (the node row a remote restore left when it
//! failed, holding no bytes that are the sandbox's only copy) is `DROP` when
//! one of these holds:
//!
//! 1. the sandbox is `deleted` or `failed`;
//! 2. its active execution runs, proven by a materialized pod in `running`,
//!    on a registered node that isn't the caller, and the row is `started` or
//!    `paused` there;
//! 3. a wake would restore it from a remote snapshot now: the user wake's
//!    selector, [`restore_source::suspend_restore_storage_uri`], returns a
//!    storage URI for the snapshot choice that wake makes
//!    ([`wake_snapshot_choice`]). The wake reads a storage URI a live restore
//!    pod already carries before that selector; this server can't see pods,
//!    so such a pod alone answers `KEEP`.
//!
//! Placement elsewhere alone proves none of them. A restore that failed with
//! abandoned-restore retirement off leaves its execution active on the node
//! it failed on, and a re-placement moves the row's node columns without
//! running anything; neither says the node's row is unneeded. An execution
//! running on the caller itself contradicts the node's own record of a failed
//! restore, so it answers `KEEP` whatever else holds. `ALREADY_UPLOADED` is
//! never an answer for this kind.
//!
//! `failed` is not final. When the retire a transient-lifecycle sweeper fail
//! was meant to enable is refused, the sweeper puts the row back, bound to
//! the failing write's own token: `undo_reap_command_ready_pending_query`
//! returns a reaped row to `started`, and `undo_fail_aged_candidate_query`
//! returns an aged-out row to the lifecycle it failed from (in
//! `pplx_space_sandbox_store::sweeper`). A `DROP` answered from arm 1 in that
//! window can therefore outlive the `failed` it was answered from. That is
//! safe here only because an abandoned remote restore's bytes were loaded
//! from a remote snapshot and are never the sandbox's only copy: removing the
//! node's row loses nothing a returning sandbox needs. A new candidate kind
//! whose leftover can be the only copy must not take arm 1 as it stands; it
//! needs a terminal state that no compensation reverses, such as `deleted`.

use std::collections::HashMap;
use std::str::FromStr;

use pplx_space_accounts::NodeId;
use pplx_space_artifact_model::StorageUri;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::k8s_executions;
use pplx_space_sandbox_store::restore_source::{self, SuspendRestoreSnapshot};
use pplx_space_snapshot_model::{SnapshotId, SnapshotKind};
use pplx_space_snapshot_store as snapshot_store;
use tonic::{Request, Response, Status};

use crate::ClusterApiService;
use crate::proto::{
    AbandonedRemoteRestoreCandidate, CheckNodeCleanupDispositionRequest,
    CheckNodeCleanupDispositionResponse, NodeCleanupCandidate, NodeCleanupDecision,
    NodeCleanupDisposition, node_cleanup_candidate,
};

/// The most candidates one request may name.
const MAX_CLEANUP_CANDIDATES: usize = 64;

/// The execution state a pod reaches once the control plane has seen it
/// serving.
const RUNNING_EXECUTION_STATE: &str = "running";

impl ClusterApiService {
    pub(crate) async fn check_node_cleanup_disposition(
        &self,
        request: Request<CheckNodeCleanupDispositionRequest>,
    ) -> Result<Response<CheckNodeCleanupDispositionResponse>, Status> {
        if request.get_ref().candidates.len() > MAX_CLEANUP_CANDIDATES {
            return Err(Status::invalid_argument(format!(
                "at most {MAX_CLEANUP_CANDIDATES} cleanup candidates per request"
            )));
        }
        let caller = self.caller_node_ids(&request).await?;
        let candidates = request.into_inner().candidates;
        // A candidate id or sandbox named twice can't be matched to one
        // answer, so each of its candidates keeps.
        let mut candidate_ids = HashMap::<&str, usize>::new();
        let mut sandbox_ids = HashMap::<&str, usize>::new();
        for candidate in &candidates {
            *candidate_ids.entry(&candidate.candidate_id).or_default() += 1;
            *sandbox_ids.entry(candidate.sandbox_id.trim()).or_default() += 1;
        }
        let mut decisions = Vec::with_capacity(candidates.len());
        for candidate in &candidates {
            let duplicate = candidate_ids.get(candidate.candidate_id.as_str()) > Some(&1)
                || sandbox_ids.get(candidate.sandbox_id.trim()) > Some(&1);
            let disposition = if duplicate || caller.is_empty() {
                NodeCleanupDisposition::Keep
            } else {
                self.candidate_disposition(&caller, candidate).await?
            };
            decisions.push(NodeCleanupDecision {
                candidate_id: candidate.candidate_id.clone(),
                disposition: disposition.into(),
            });
        }
        Ok(Response::new(CheckNodeCleanupDispositionResponse {
            decisions,
        }))
    }

    async fn candidate_disposition(
        &self,
        caller: &[NodeId],
        candidate: &NodeCleanupCandidate,
    ) -> Result<NodeCleanupDisposition, Status> {
        if candidate.candidate_id.is_empty() {
            return Ok(NodeCleanupDisposition::Keep);
        }
        let Ok(sandbox_id) = SandboxId::from_str(candidate.sandbox_id.trim()) else {
            return Ok(NodeCleanupDisposition::Keep);
        };
        match &candidate.kind {
            Some(node_cleanup_candidate::Kind::AbandonedRemoteRestore(
                AbandonedRemoteRestoreCandidate { snapshot_id },
            )) => {
                let Ok(snapshot_id) = SnapshotId::from_str(snapshot_id.trim()) else {
                    return Ok(NodeCleanupDisposition::Keep);
                };
                self.abandoned_remote_restore_disposition(caller, sandbox_id, snapshot_id)
                    .await
            }
            None => Ok(NodeCleanupDisposition::Keep),
        }
    }

    async fn abandoned_remote_restore_disposition(
        &self,
        caller: &[NodeId],
        sandbox_id: SandboxId,
        snapshot_id: SnapshotId,
    ) -> Result<NodeCleanupDisposition, Status> {
        use NodeCleanupDisposition::{Drop, Keep};

        // The snapshot the restore loaded scopes the question: it must be a
        // full snapshot of the named sandbox.
        let snapshot = snapshot_store::get(&self.db, snapshot_id)
            .await
            .map_err(|e| Status::internal(format!("cleanup snapshot lookup: {e}")))?;
        if !snapshot.is_some_and(|snapshot| {
            snapshot.sandbox_id() == sandbox_id && snapshot.kind() == SnapshotKind::Full
        }) {
            return Ok(Keep);
        }
        let Some(sandbox) = pplx_space_sandbox_store::get(&self.db, sandbox_id)
            .await
            .map_err(|e| Status::internal(format!("cleanup sandbox lookup: {e}")))?
        else {
            return Ok(Keep);
        };
        let Ok(lifecycle) = StoredSandboxLifecycle::from_str(&sandbox.lifecycle) else {
            return Ok(Keep);
        };
        let lifecycle = match lifecycle {
            StoredSandboxLifecycle::Deleted
            | StoredSandboxLifecycle::Live(SandboxLifecycle::Failed) => return Ok(Drop),
            StoredSandboxLifecycle::Live(lifecycle) => lifecycle,
        };

        if let Some(execution) = k8s_executions::active_execution_node(&self.db, sandbox_id)
            .await
            .map_err(|e| Status::internal(format!("cleanup execution lookup: {e}")))?
            && execution.pod_materialized
            && execution.state == RUNNING_EXECUTION_STATE
            && !execution.node_ids.is_empty()
        {
            if execution.node_ids.iter().any(|node| caller.contains(node)) {
                return Ok(Keep);
            }
            if matches!(
                lifecycle,
                SandboxLifecycle::Started | SandboxLifecycle::Paused
            ) && sandbox
                .active_node_id
                .is_some_and(|node| execution.node_ids.contains(&node))
            {
                return Ok(Drop);
            }
        }

        let Some(choice) = wake_snapshot_choice(lifecycle) else {
            return Ok(Keep);
        };
        let storage_uri = restore_source::suspend_restore_storage_uri(&self.db, sandbox_id, choice)
            .await
            .map_err(|e| Status::internal(format!("cleanup restore source lookup: {e}")))?;
        Ok(
            if storage_uri.is_some_and(|uri| StorageUri::parse(&uri).is_ok()) {
                Drop
            } else {
                Keep
            },
        )
    }
}

/// The snapshot a user wake of a sandbox in `lifecycle` selects when no
/// restore pod already names one, as the Kubernetes store's
/// `selected_suspend_restore_storage_uri` chooses it for
/// `RestoreSnapshotChoice::SourceNodeOrFresh`: a restore retry's source for a
/// `restoring` row, a placement-fresh snapshot for a `suspended` one. `None`
/// for a lifecycle a wake doesn't restore from a suspend snapshot.
fn wake_snapshot_choice(lifecycle: SandboxLifecycle) -> Option<SuspendRestoreSnapshot> {
    match lifecycle {
        SandboxLifecycle::Restoring => Some(SuspendRestoreSnapshot::RestoreRetrySource),
        SandboxLifecycle::Suspended => Some(SuspendRestoreSnapshot::PlacementFresh),
        _ => None,
    }
}
