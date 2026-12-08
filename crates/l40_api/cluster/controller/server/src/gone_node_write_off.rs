//! Bookkeeping shared by the give-ups that mark sandboxes lost because the
//! node holding their only copy is gone: `drained_node_terminator`'s
//! drained-node give-up and `lost_started_sandboxes`.
//!
//! Each caller owns its own candidate claim and terminal flip. What they share
//! is the identity re-check that keeps a same-name replacement node from
//! inheriting the dead node's verdict, and the events a committed flip emits.
//! The rows a lost sandbox leaves behind that nothing else would clean up are
//! written off by the stores:
//! [`pplx_space_snapshot_store::lost::fail_quiet_full_uploads_from_node`], then
//! [`pplx_space_sandbox_store::lost::write_off_lost_sandboxes`].

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
use pplx_space_node_registration_store::locks;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_store::{
    drain as sandbox_drain,
    lost::{DEAD_UPLOAD_SETTLE, release_created_residents_on_gone_node, write_off_lost_sandboxes},
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_snapshot_store::lost::{
    fail_quiet_disk_uploads_from_node, fail_quiet_full_uploads_from_node,
    fail_quiet_non_fork_uploads, lock_creating_non_fork_uploads,
};
use sqlx::{PgPool, Postgres, Transaction};

/// Whether the Kubernetes node row is still in `drain_phase` (`None` = outside
/// any drain) and still carries the kube uid the EC2 cross-check observed.
///
/// Both rows are read `FOR SHARE`. The give-up's flip only reads `nodes` and
/// `node_k8s`, so without the lock a concurrent drain-phase change or a
/// reflector uid bump committing mid-transaction would be invisible to it.
/// The shared lock holds those writers off until commit, or waits for theirs
/// and then reads the committed version, refusing on drift. The caller must
/// pass its open transaction: the locks last until it ends, and outside one
/// each lock ends with its own statement.
pub(crate) async fn node_identity_holds<C>(
    tx: &mut C,
    node_id: NodeId,
    drain_phase: Option<&str>,
    expected_uid: Option<&str>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if !locks::share_lock_k8s_node_in_drain_phase(&mut *tx, node_id, drain_phase).await? {
        return Ok(false);
    }
    locks::share_lock_k8s_registration_with_uid(&mut *tx, node_id, expected_uid).await
}

/// Emit the `sandbox_lost` and `sandbox_failed` pair for a committed flip. The
/// failed event also names the `operation` that gave the sandbox up.
pub(crate) fn emit_lost_and_failed(
    sandbox_id: SandboxId,
    details: SandboxEventDetails,
    operation: &str,
) {
    SandboxEvent::new(
        sandbox_id,
        SandboxEventType::SandboxLost,
        SandboxEventSource::ClusterController,
    )
    .emit_with(details.clone());
    SandboxEvent::new(
        sandbox_id,
        SandboxEventType::SandboxFailed,
        SandboxEventSource::ClusterController,
    )
    .emit_with(details.operation(operation));
}

pub(crate) async fn begin_verified_gone_node_tx<'a>(
    pool: &'a PgPool,
    node_id: NodeId,
    drain_phase: &str,
    expected_uid: Option<&str>,
) -> Result<Option<Transaction<'a, Postgres>>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    if !node_identity_holds(&mut *tx, node_id, Some(drain_phase), expected_uid).await? {
        tx.rollback().await?;
        return Ok(None);
    }
    Ok(Some(tx))
}

pub(crate) fn warn_or_propagate_followup_err(
    committed: usize,
    node_id: NodeId,
    step: &'static str,
    err: sqlx::Error,
) -> Result<(), sqlx::Error> {
    if committed == 0 {
        return Err(err);
    }
    tracing::warn!(%node_id, committed, step, %err, "gone-node follow-up failed after earlier commit; retrying next tick");
    Ok(())
}

pub(crate) async fn release_gone_node_created_residents(
    pool: &PgPool,
    node_id: NodeId,
    drain_phase: &str,
    expected_uid: Option<&str>,
) -> Result<(Vec<SandboxId>, bool), sqlx::Error> {
    let Some(mut tx) =
        begin_verified_gone_node_tx(pool, node_id, drain_phase, expected_uid).await?
    else {
        return Ok((Vec::new(), false));
    };
    let (ids, complete) =
        release_created_residents_on_gone_node(&mut *tx, node_id, drain_phase, expected_uid)
            .await?;
    tx.commit().await?;
    if !ids.is_empty() {
        let node_label = node_id.to_string();
        for id in &ids {
            let details = SandboxEventDetails::default()
                .operation("gone_node_created_release")
                .reason("gone_node_created_release")
                .trigger(SandboxEventTrigger::System)
                .source_node_id(node_label.clone());
            SandboxEvent::new(
                *id,
                SandboxEventType::CleanupCompleted,
                SandboxEventSource::ClusterController,
            )
            .emit_with(details);
        }
        tracing::info!(%node_id, drain_phase, count = ids.len(), sandbox_ids = ?ids, "gone-node recovery released created residents");
    }
    Ok((ids, complete))
}

pub(crate) async fn fail_gone_node_residents_tx(
    pool: &PgPool,
    node_id: NodeId,
    drain_phase: &str,
    lifecycles: &[&str],
    expected_uid: Option<&str>,
) -> Result<Vec<(SandboxId, String)>, sqlx::Error> {
    let Some(mut tx) =
        begin_verified_gone_node_tx(pool, node_id, drain_phase, expected_uid).await?
    else {
        return Ok(Vec::new());
    };
    let claimed =
        sandbox_drain::lock_failable_residents_on_gone_node(&mut *tx, node_id, lifecycles).await?;
    if claimed.is_empty() {
        tx.rollback().await?;
        return Ok(Vec::new());
    }
    let _locked: Vec<SnapshotId> = lock_creating_non_fork_uploads(&mut *tx, &claimed).await?;
    let flips = sandbox_drain::fail_resident_sandboxes_on_gone_node(
        &mut *tx,
        node_id,
        drain_phase,
        lifecycles,
        expected_uid,
        &claimed,
        DEAD_UPLOAD_SETTLE,
    )
    .await?;
    let ids: Vec<SandboxId> = flips.iter().map(|(id, _)| *id).collect();
    if !ids.is_empty() {
        let stopped_ids: Vec<SandboxId> = flips
            .iter()
            .filter(|(_, lc)| lc == SandboxLifecycle::Stopped.as_str())
            .map(|(id, _)| *id)
            .collect();
        if !stopped_ids.is_empty() {
            fail_quiet_non_fork_uploads(&mut *tx, &stopped_ids, DEAD_UPLOAD_SETTLE).await?;
        }
        fail_quiet_disk_uploads_from_node(&mut *tx, node_id, &ids, DEAD_UPLOAD_SETTLE).await?;
        fail_quiet_full_uploads_from_node(&mut *tx, node_id, &ids, DEAD_UPLOAD_SETTLE).await?;
        write_off_lost_sandboxes(&mut *tx, node_id, &ids).await?;
    }
    tx.commit().await?;
    Ok(flips)
}
