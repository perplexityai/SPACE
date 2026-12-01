//! Postgres-backed [`super::LostStartedSink`].

use std::time::Duration;

use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;

use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
    SandboxRestoreProvenance,
};
use pplx_space_node_registration_store::locks;
use pplx_space_postgres_pool::TxSettings as _;
use pplx_space_sandbox_store::lost::{
    DEAD_UPLOAD_SETTLE, LostStartedRollback, drop_rolled_back_backup_pending, mark_started_lost,
    roll_back_started_to_suspend, source_reported_within, started_lost_candidates,
    write_off_lost_sandboxes,
};
use pplx_space_sandbox_store::row_locks;
use pplx_space_snapshot_store::lost::{
    fail_quiet_full_uploads_from_node, lock_creating_full_uploads,
};
use sqlx::{PgPool, Postgres, Transaction};

use super::{LostCandidate, LostDisposition, LostStartedSink, SourceNode, before_commit};
use crate::gone_node_write_off::{emit_lost_and_failed, node_identity_holds};
use crate::node_drain::store::retire_reverted_resident;
use crate::reconcile_queue_gc::detector::DEFAULT_ABSENCE_GRACE;

/// `lock_timeout` for each lock the give-up takes.
const LOCK_TIMEOUT: Duration = Duration::from_secs(2);
/// `statement_timeout` for the candidate scan and each give-up statement.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

pub struct LostStartedDbStore {
    pool: PgPool,
}

impl LostStartedDbStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl LostStartedSink for LostStartedDbStore {
    async fn list_candidates(
        &self,
        limit: u32,
        after: Option<SandboxId>,
    ) -> Result<Vec<LostCandidate>, sqlx::Error> {
        // The scan walks every `started` row before its LIMIT, so bound it on
        // the server: a slow scan is cancelled and the tick skipped, rather
        // than held until the role's own `statement_timeout`.
        let mut tx = self.pool.begin().await?;
        tx.set_local_statement_timeout(STATEMENT_TIMEOUT).await?;
        let rows = started_lost_candidates(&mut *tx, after, limit, DEAD_UPLOAD_SETTLE).await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let source_node = match (row.node_row_exists, row.k8s_node_name) {
                    (false, _) => SourceNode::RowDeleted,
                    (true, Some(k8s_node_name)) => SourceNode::Registered {
                        k8s_node_name,
                        k8s_node_uid: row.k8s_node_uid,
                    },
                    (true, None) => SourceNode::Unverifiable,
                };
                LostCandidate {
                    sandbox_id: row.sandbox_id,
                    generation: row.generation,
                    source_node_id: row.active_node_id,
                    source_node,
                }
            })
            .collect())
    }

    async fn mark_lost(&self, candidate: &LostCandidate) -> Result<LostDisposition, sqlx::Error> {
        // Only the work before `COMMIT` runs under the client deadline. A
        // `COMMIT` that returns has flipped the row, so its event is always
        // emitted after it; a deadline firing in between would leave a
        // changed row with no record of why.
        match before_commit(self.decide(candidate)).await? {
            Decision::Refused => Ok(LostDisposition::Refused),
            Decision::SourceReporting => Ok(LostDisposition::SourceReporting),
            Decision::RollBack(tx, rollback) => {
                tx.commit().await?;
                emit_rolled_back(candidate, rollback);
                Ok(LostDisposition::RolledBack(rollback))
            }
            Decision::Fail(tx) => {
                tx.commit().await?;
                let node_id = candidate.source_node_id;
                let details = SandboxEventDetails::default()
                    .with_from_state("started")
                    .with_to_state("failed")
                    .source_node_id(node_id.to_string())
                    .execution_generation(candidate.generation.to_string())
                    .reason(candidate.source_node.gone_reason())
                    .trigger(SandboxEventTrigger::System);
                emit_lost_and_failed(candidate.sandbox_id, details, "lost_started_sandboxes");
                Ok(LostDisposition::Failed)
            }
        }
    }
}

/// What [`LostStartedDbStore::decide`] staged, still uncommitted.
enum Decision {
    /// A guard refused; the transaction is rolled back.
    Refused,
    /// The source node still reports; the transaction is rolled back.
    SourceReporting,
    /// Revert to `suspended` on the snapshot.
    RollBack(Transaction<'static, Postgres>, LostStartedRollback),
    /// Flip to `failed`.
    Fail(Transaction<'static, Postgres>),
}

impl LostStartedDbStore {
    /// Everything [`LostStartedSink::mark_lost`] does before its `COMMIT`.
    async fn decide(&self, candidate: &LostCandidate) -> Result<Decision, sqlx::Error> {
        let node_id = candidate.source_node_id;
        let mut tx = self.pool.begin().await?;
        // Each lock wait and statement is bounded, so a row contended by the
        // API or the drain fails this candidate (`55P03` or `57014`) instead
        // of holding the node share lock until the role's timeout. The tick
        // counts the error and moves on; the next tick retries the candidate.
        tx.set_local_lock_timeout(LOCK_TIMEOUT).await?;
        tx.set_local_statement_timeout(STATEMENT_TIMEOUT).await?;

        // Re-check that the node is gone the way the scan found it, before
        // taking the sandbox lock: pod placement and the drained-node give-up
        // both lock the node rows before the sandbox row, so this order can't
        // deadlock against them.
        let gone = match &candidate.source_node {
            // `FOR SHARE` on a missing row locks nothing, so a registration
            // committing after this read isn't fenced. A row that reappears
            // before the read refuses the flip; one that reappears after it
            // can't make the flip wrong. `nodes.id` is derived from the node
            // name and role, so the row is a new instance under the old name,
            // and the sandbox's runtime and local disk went with the old one.
            SourceNode::RowDeleted => !locks::share_lock_node(&mut *tx, node_id).await?,
            // Reached only after the tick found the node absent from
            // Kubernetes with no live EC2 instance. The row must still be
            // outside any drain and carry the uid the scan observed, so a
            // same-name replacement refuses.
            SourceNode::Registered { k8s_node_uid, .. } => {
                node_identity_holds(&mut tx, node_id, None, k8s_node_uid.as_deref()).await?
            }
            SourceNode::Unverifiable => false,
        };
        if !gone {
            tx.rollback().await?;
            return Ok(Decision::Refused);
        }
        // Absence from the reflector, EC2 and the API server isn't silence
        // from the node itself. A node, or this sandbox's runtime on it, that
        // reported within the same grace the reflector absence must outlast
        // defers both outcomes; a dead node stops reporting, so a real loss
        // only waits out the grace it already waited. The exclusive
        // observation lock, taken before the sandbox row as the orphan
        // reconciler takes it, makes a publication of this sandbox either
        // visible to the read below or wait for this transaction, so none can
        // land between the read and the flip.
        pplx_space_sandbox_store::orphan::lock_orphan_observation(&mut *tx, candidate.sandbox_id)
            .await?;
        if source_reported_within(
            &mut *tx,
            candidate.sandbox_id,
            node_id,
            DEFAULT_ABSENCE_GRACE,
        )
        .await?
        {
            tx.rollback().await?;
            return Ok(Decision::SourceReporting);
        }

        // Started recovery's claim takes the sandbox row lock before it re-arms
        // the execution, so a wake either commits first (the flip's execution
        // check then refuses) or waits for this transaction, then finds the
        // row `failed` and claims nothing.
        let locked = row_locks::lock_lifecycle(&mut *tx, candidate.sandbox_id).await?;
        if locked.as_deref() != Some("started") {
            tx.rollback().await?;
            return Ok(Decision::Refused);
        }

        // Lock the sandbox's in-flight uploads before the flip evaluates its
        // restore-source condition. A finalize that committed first is visible
        // to the flip's statement snapshot and spares the sandbox. A finalize
        // racing this transaction updates its snapshot row before it locks the
        // sandbox row, the opposite order, so Postgres aborts one of the two.
        // An aborted flip is retried on a later tick. An aborted finalize from
        // the gone node isn't retried, so the flip lands and the uploaded
        // bytes are left for the storage sweeper: the residual the drained-node
        // give-up accepts for the same race.
        let _locked_uploads: Vec<SnapshotId> =
            lock_creating_full_uploads(&mut *tx, candidate.sandbox_id).await?;

        // Fail the gone node's dead uploads before either flip reads the
        // snapshots. Their worker died with the instance, so a row quiet for
        // the settle window can't finalize; failing it first keeps it from
        // blocking the rollback below, which refuses any newer full snapshot
        // that isn't `failed`. Rows still inside the window are untouched
        // and keep vetoing both flips. A transaction that flips nothing rolls
        // this back with everything else.
        fail_quiet_full_uploads_from_node(
            &mut *tx,
            node_id,
            &[candidate.sandbox_id],
            DEAD_UPLOAD_SETTLE,
        )
        .await?;

        // Prefer the rollback. The writes since the sandbox last woke died
        // with the node, but the suspend it woke from is usually still in
        // object storage. Reverting to `suspended` on that copy keeps
        // everything up to the suspend; failing the sandbox would throw it
        // away too.
        if let Some(rollback) = roll_back_started_to_suspend(
            &mut *tx,
            candidate.sandbox_id,
            node_id,
            candidate.generation,
            DEAD_UPLOAD_SETTLE,
        )
        .await?
        {
            drop_rolled_back_backup_pending(&mut *tx, node_id, candidate.sandbox_id).await?;
            retire_reverted_resident(&mut tx, candidate.sandbox_id).await?;
            return Ok(Decision::RollBack(tx, rollback));
        }

        if !mark_started_lost(
            &mut *tx,
            candidate.sandbox_id,
            node_id,
            candidate.generation,
            DEAD_UPLOAD_SETTLE,
        )
        .await?
        {
            tx.rollback().await?;
            return Ok(Decision::Refused);
        }
        write_off_lost_sandboxes(&mut *tx, node_id, &[candidate.sandbox_id]).await?;
        Ok(Decision::Fail(tx))
    }
}

/// Record a rollback: the sandbox event that says the sandbox is `suspended`
/// again, and a warning with the window of activity that died with the node,
/// so the loss is visible per sandbox rather than only as a count.
fn emit_rolled_back(candidate: &LostCandidate, rollback: LostStartedRollback) {
    tracing::warn!(
        sandbox_id = %candidate.sandbox_id,
        source_node_id = %candidate.source_node_id,
        generation = candidate.generation,
        reason = candidate.source_node.gone_reason(),
        snapshot_timestamp = %rollback.snapshot_timestamp,
        last_activity_at = ?rollback.last_activity_at,
        lost_window_secs = ?rollback.lost_window_secs(),
        "lost_started_sandboxes: source node gone; rolled the sandbox back to its last \
         durable suspend snapshot"
    );
    let details = SandboxEventDetails::default()
        .with_from_state("started")
        .with_to_state("suspended")
        .source_node_id(candidate.source_node_id.to_string())
        .execution_generation(candidate.generation.to_string())
        .reason(candidate.source_node.gone_reason())
        .operation("lost_started_sandboxes_rollback")
        .restore_provenance(SandboxRestoreProvenance::StaleAfterNodeLoss)
        .trigger(SandboxEventTrigger::System);
    // `sandbox_lost`, not a suspend event: the running state was lost, and
    // the sandbox lands in `suspended` only because its last suspend survives.
    SandboxEvent::new(
        candidate.sandbox_id,
        SandboxEventType::SandboxLost,
        SandboxEventSource::ClusterController,
    )
    .emit_with(details);
}
