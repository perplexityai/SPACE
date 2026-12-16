//! Characterization of node publication's writes to Postgres
//! `sandboxes.lifecycle`, through [`publish_sandbox_states`] against the real
//! Postgres fixture: which stored lifecycles each projection moves, what it
//! moves them to, and the columns and rows that move with them (placement,
//! `active_node_id`/`target_node_id`, the `sandbox_k8s_executions` row, the
//! Postgres quarantine tables and open port exposures).
//!
//! Each projection gets one sweep over every stored Postgres
//! `sandboxes.lifecycle` value ([`StoredSandboxLifecycle::all`]: every
//! [`SandboxLifecycle`] variant plus the stored tombstones). The `failed`,
//! `quarantined`, activation-completion, activation-rollback,
//! `suspended`-report and ready-backup projections also get a report from a
//! node the row is not active on; the pause-failed
//! recovery's node refusal is pinned in `tests/published_state.rs`
//! (`node_inventory_only_recovers_sbx_manager_pause_failed_quarantines`). The
//! `started` and `stopped` convergence of `publish_sandbox_states` is swept
//! in `node_publication_converges_only_from_its_source_lifecycles`.
//! Publication runs in one transaction, as `publish_node_state` runs it, and
//! rows are read after that transaction commits.
//!
//! The node-local sbx-mgr SQLite store is not involved: these tests stand in
//! for the node by building the `PublishedSandboxState` it would send.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxQuarantineReasonCode,
};
use pplx_space_sandbox_quarantine_store::{active_quarantine, quarantine_history};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state;
use pplx_space_sandbox_store::restore_lease::{self, restore_ownership_snapshot};
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_sandbox_store::{debug_reads, drain, wake};
use pplx_space_sandbox_test_fixtures::matrix;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::support::{
    insert_active_sandbox_with_managed_by, insert_k8s_execution, insert_ready_suspend_snapshot,
    published_sandbox_state, register_snapshot, timestamp,
};
use super::{
    claim_activation_attempt, finalize_cold_create_started, insert_cold_create_placed,
    set_activation_attempt,
};
use crate::proto::PublishedSandboxState;
use crate::publish_sandbox_states;

/// The Postgres rows a publication projection moves for one sandbox. The
/// execution columns read the sandbox's newest `sandbox_k8s_executions` row;
/// only a stopped re-placement has two, and its test compares the lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    execution_active: Option<bool>,
    execution_state: Option<String>,
    activation_attempt_id: Option<Uuid>,
    quarantined_from: Option<String>,
    quarantine_history: Vec<String>,
}

/// The most quarantine events [`row`] reads; no test records this many.
const HISTORY_LIMIT: u32 = 64;

async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Row> {
    let sandbox = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?;
    let execution = debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .next();
    let quarantine = active_quarantine(pool, sandbox_id).await?;
    let mut history = quarantine_history(pool, sandbox_id, HISTORY_LIMIT).await?;
    if history.len() == HISTORY_LIMIT as usize {
        return Err(format!("sandbox {sandbox_id} has too many quarantine events").into());
    }
    // Oldest first, ties by action.
    history.sort_by(|a, b| (a.occurred_at, &a.action).cmp(&(b.occurred_at, &b.action)));
    Ok(Row {
        lifecycle: sandbox.lifecycle,
        placement: sandbox.placement,
        active_node_id: sandbox.active_node_id,
        target_node_id: sandbox.target_node_id,
        execution_active: execution.as_ref().map(|e| e.active),
        execution_state: execution.as_ref().map(|e| e.state.clone()),
        activation_attempt_id: execution
            .as_ref()
            .and_then(|e| e.activation_attempt_id)
            .map(SandboxActivationAttemptId::as_uuid),
        quarantined_from: quarantine.and_then(|q| q.entered_from_lifecycle),
        quarantine_history: history.into_iter().map(|h| h.action).collect(),
    })
}

/// Publish `state` from `node_id` in one transaction and commit it.
async fn publish(pool: &PgPool, node_id: NodeId, state: PublishedSandboxState) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;
    Ok(())
}

fn with_receipt(
    mut state: PublishedSandboxState,
    kind: &str,
    target_state: &str,
    execution_generation: i64,
    activation_attempt_id: Option<Uuid>,
    reason_code: &str,
) -> PublishedSandboxState {
    state.transition_receipt = Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
        id: Uuid::now_v7().to_string(),
        kind: kind.to_owned(),
        target_state: target_state.to_owned(),
        execution_generation,
        reason_code: reason_code.to_owned(),
        activation_attempt_id: activation_attempt_id.map(|id| id.to_string()),
    });
    state
}

fn quarantined_report(sandbox_id: SandboxId) -> PublishedSandboxState {
    let mut report = published_sandbox_state(sandbox_id, "quarantined");
    report.failure_reason = Some("synthetic conflicting local artifacts".to_owned());
    report.quarantine_reason_code =
        Some(SandboxQuarantineReasonCode::SuspendSnapshotPublicationFailed.to_string());
    report
}

async fn clear_target_node(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    matrix::target_node_cleared(pool, sandbox_id).await?;
    Ok(())
}

async fn ready_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    Ok(node_id)
}

/// A `k8s` row placed on `node_id`, with one running execution.
async fn insert_running(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult<(SandboxId, Row)> {
    let sandbox_id = SandboxId::new();
    insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, lifecycle, "k8s").await?;
    insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    let before = row(pool, sandbox_id).await?;
    Ok((sandbox_id, before))
}

/// Publish `report` for a row active on `node_id` from another ready node,
/// and assert the row is unchanged.
async fn assert_other_node_report_is_inert(
    pool: &PgPool,
    sandbox_id: SandboxId,
    report: PublishedSandboxState,
) -> TestResult {
    let before = row(pool, sandbox_id).await?;
    let other_node_id = ready_node(pool).await?;
    publish(pool, other_node_id, report).await?;
    assert_eq!(row(pool, sandbox_id).await?, before);
    Ok(())
}

/// Put `node_id` in a forced drain, as the admin `:drain` route does.
async fn force_drain(pool: &PgPool, node_id: NodeId) -> TestResult {
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    let update = DrainColumnsUpdate {
        phase: Some(NodeDrainPhase::Draining.as_str()),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: Some(NodeDrainMode::Forced),
    };
    if !update_drain_columns(pool, node_id, update).await? {
        return Err(format!("node {node_id} has no row to drain").into());
    }
    Ok(())
}

/// Evacuate the `pre_lifecycle` row active on the force-drained `node_id` as
/// the drain does, up to its restore claim: the suspend claim marks it with
/// `pre_lifecycle`, the suspend commits, and the restore claim moves it to
/// `restoring` with the marker still set.
async fn evacuate_to_restoring(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    pre_lifecycle: SandboxLifecycle,
) -> TestResult {
    if !drain::claim_evacuation_suspend(pool, sandbox_id, node_id, pre_lifecycle).await? {
        return Err(format!("sandbox {sandbox_id}: the evacuation claim was refused").into());
    }
    drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    restore_lease::claim_evacuation_restore(pool, sandbox_id, 0, 0, None)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id}: the evacuation restore claim lost"))?;
    Ok(())
}

/// Evacuate the `stopped` row active on the force-drained `source` as the
/// drain's stopped re-placement does, up to its restore on `destination`: the
/// claim marks the row, the node's durable stop-origin disk backup is
/// recorded as its artifact, the execution retires, the drain releases the
/// row from `source`, the restore claim moves it to `restoring` with the
/// marker still set, and the restore's pod lands on `destination` with a new
/// execution.
async fn evacuate_stopped_to_restoring(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source: NodeId,
    destination: NodeId,
) -> TestResult {
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

    if !drain::claim_stopped_evacuation(pool, sandbox_id, source, true, None)
        .await?
        .holds()
    {
        return Err(
            format!("sandbox {sandbox_id}: the stopped evacuation claim was refused").into(),
        );
    }
    let snapshot_id = SnapshotId::new();
    let artifact = LocalArtifactId::new();
    register_snapshot(
        pool,
        NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Disk,
            SnapshotState::Ready,
            pplx_space_accounts::OrgId::from_uuid(super::support::TEST_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(
                "s3://space-test/stop-disk?region=us-east-1",
            )?,
        )
        .with_source_node_id(Some(source))
        .with_artifact(SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            None,
        )?),
    )
    .await?;
    if !drain::record_stopped_evacuation_artifact(pool, sandbox_id, source, artifact).await? {
        return Err(format!("sandbox {sandbox_id}: the disk artifact was not recorded").into());
    }
    if !pplx_space_sandbox_store::k8s_executions::retire::finish_active(pool, sandbox_id, "stopped")
        .await?
    {
        return Err(format!("sandbox {sandbox_id}: no active execution to retire").into());
    }
    let mut tx = Db::from(pool.clone()).begin().await?;
    if !pplx_space_sandbox_store::pod_tracking::release_published_stopped_evacuation(
        &mut tx, sandbox_id, source,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the drain could not release the row").into());
    }
    tx.commit().await?;
    restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        0,
        0,
        Some(SandboxLifecycle::Stopped),
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}: the stopped re-placement claim lost"))?;
    wake::record_pod_node_placement(&mut *pool.acquire().await?, sandbox_id, destination).await?;
    let placed = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id}: no row after the restore's placement"))?;
    if placed.active_node_id != Some(destination) {
        return Err(format!(
            "sandbox {sandbox_id}: the restore's pod did not place the row on {destination}"
        )
        .into());
    }
    insert_k8s_execution(pool, sandbox_id, 8, "running", Some("100.64.0.8")).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// `stopped` convergence and the drain's restores.
// ---------------------------------------------------------------------------

/// A `stopped` report doesn't converge a `restoring` row marked for a stopped
/// re-placement: that row is the drain's restore in flight, and its node
/// reports `stopped` before the drain has confirmed and finalized it. The same
/// report still converges the row unmarked, or marked for a suspended
/// sandbox's restore, so the refusal is that one marker's.
#[tokio::test(flavor = "current_thread")]
async fn stopped_report_leaves_a_stopped_re_placement_to_the_drain() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    // The drain's evacuation claims need the node in a forced drain.
    force_drain(pool, node_id).await?;

    // The stopped re-placement restores onto another node, which reports.
    let destination = ready_node(pool).await?;

    for marker in [Some("stopped"), Some("paused"), Some("started"), None] {
        let (sandbox_id, reporter, before) = match marker {
            Some(pre_lifecycle @ ("paused" | "started")) => {
                let (sandbox_id, _) = insert_running(pool, node_id, pre_lifecycle).await?;
                evacuate_to_restoring(pool, sandbox_id, node_id, pre_lifecycle.parse()?).await?;
                (sandbox_id, node_id, row(pool, sandbox_id).await?)
            }
            Some(_) => {
                // The drain's stopped re-placement in flight, between its
                // restore claim and its finalize.
                let (sandbox_id, _) = insert_running(pool, node_id, "stopped").await?;
                evacuate_stopped_to_restoring(pool, sandbox_id, node_id, destination).await?;
                (sandbox_id, destination, row(pool, sandbox_id).await?)
            }
            // A user restore's markerless `restoring` row.
            None => {
                let (sandbox_id, before) = insert_running(pool, node_id, "restoring").await?;
                (sandbox_id, node_id, before)
            }
        };
        publish(
            pool,
            reporter,
            published_sandbox_state(sandbox_id, "stopped"),
        )
        .await?;
        let after = row(pool, sandbox_id).await?;
        if marker == Some("stopped") {
            assert_eq!(
                after.lifecycle, before.lifecycle,
                "the drain owns a restoring row marked for a stopped re-placement"
            );
        } else {
            assert_eq!(
                after.lifecycle, "stopped",
                "{marker:?}: any other restoring row still converges to stopped"
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `failed` and `quarantined` projections.
// ---------------------------------------------------------------------------

/// A `failed` report moves only `k8s` rows on the reporting node to
/// `failed`, out of every lifecycle but `failed`, `quarantined`, `deleting`
/// and the stored non-variants. The guard compares the lifecycle trimmed and
/// lower-cased, so a padded `quarantined` is refused like the canonical one
/// and an unknown value is failed. Placement, both node columns and the
/// execution are left as they were.
#[rstest::rstest]
#[case::k8s("k8s")]
#[case::space("space")]
#[tokio::test(flavor = "current_thread")]
async fn failed_report_moves_every_live_k8s_lifecycle_to_failed(
    #[case] managed_by: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str().chain([" Quarantined ", "bogus"]) {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, stored, managed_by)
            .await?;
        // Only a Kubernetes row runs in an execution row.
        if managed_by == "k8s" {
            insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        }
        let before = row(pool, sandbox_id).await?;

        let mut report = published_sandbox_state(sandbox_id, "failed");
        report.failure_reason = Some("synthetic guest failure".to_owned());
        publish(pool, node_id, report).await?;

        let fails = managed_by == "k8s"
            && !matches!(
                stored,
                "failed" | "quarantined" | "deleting" | "deleted" | " Quarantined "
            );
        let mut expected = before.clone();
        if fails {
            expected.lifecycle = "failed".to_owned();
        }
        let actual = row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{managed_by} {stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    let (sandbox_id, _) = insert_running(pool, node_id, "started").await?;
    assert_other_node_report_is_inert(
        pool,
        sandbox_id,
        published_sandbox_state(sandbox_id, "failed"),
    )
    .await
}

/// A `quarantined` report moves a row on the reporting node to
/// `quarantined` from every lifecycle but `quarantined` and `deleted`, with
/// no substrate scope, and records a Postgres quarantine (a state row naming
/// the lifecycle it entered from, plus an `entered_quarantine` history row).
/// That includes `deleting`: a quarantine is a stronger hold than delete
/// intent, which a later delete re-claims. The claim compares the lifecycle
/// trimmed and lower-cased, so a padded `quarantined` is left as the
/// canonical one is, and an unknown value is quarantined and recorded as
/// stored. Placement, both node columns and the execution are left as they
/// were.
#[rstest::rstest]
#[case::k8s("k8s")]
#[case::space("space")]
#[tokio::test(flavor = "current_thread")]
async fn quarantined_report_moves_every_unquarantined_lifecycle_and_records_it(
    #[case] managed_by: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str().chain([" Quarantined ", "bogus"]) {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, stored, managed_by)
            .await?;
        // Only a Kubernetes row runs in an execution row.
        if managed_by == "k8s" {
            insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        }
        let before = row(pool, sandbox_id).await?;

        publish(pool, node_id, quarantined_report(sandbox_id)).await?;

        let quarantines = !matches!(stored, "quarantined" | "deleted" | " Quarantined ");
        let mut expected = before.clone();
        if quarantines {
            expected.lifecycle = "quarantined".to_owned();
            expected.quarantined_from = Some(stored.to_owned());
            expected.quarantine_history = vec!["entered_quarantine".to_owned()];
        }
        let actual = row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{managed_by} {stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    let (sandbox_id, _) = insert_running(pool, node_id, "started").await?;
    assert_other_node_report_is_inert(pool, sandbox_id, quarantined_report(sandbox_id)).await
}

// ---------------------------------------------------------------------------
// Transition receipts: activation completion and rollback.
// ---------------------------------------------------------------------------

/// A cold create's `k8s` row on `node_id` with one running execution at
/// generation 7, still unplaced with `node_id` recorded as active: `creating`
/// while the create waits, `failed` once a `failed` report from its node
/// moved it, or `paused`, `stopped` or `started` once a pause, stop or resume
/// stamped it before the create finalized (the stamps admit `creating` and
/// write only the lifecycle). These are the rows an activation-completion
/// receipt finds unplaced on its node.
async fn insert_unplaced_running(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_cold_create_placed(pool, sandbox_id, node_id).await?;
    insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    // A pause, stop or resume that lands before the create finalizes stamps
    // the lifecycle and leaves the row unplaced on its node.
    let stamp = match lifecycle {
        "paused" => Some(pplx_space_sandbox_store::action_stamp::ActionStamp::Pause),
        "stopped" => Some(pplx_space_sandbox_store::action_stamp::ActionStamp::Stop),
        "started" => Some(pplx_space_sandbox_store::action_stamp::ActionStamp::Resume),
        _ => None,
    };
    if let Some(stamp) = stamp
        && !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(pool, sandbox_id, stamp)
            .await?
    {
        return Err(format!("{lifecycle}: the action stamp was refused").into());
    }
    if lifecycle == "failed" {
        let mut report = published_sandbox_state(sandbox_id, "failed");
        report.failure_reason = Some("synthetic guest failure".to_owned());
        publish(pool, node_id, report).await?;
    }
    let record = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?;
    if (record.lifecycle.as_str(), record.placement.as_str()) != (lifecycle, "unplaced") {
        return Err(format!("{lifecycle}: the seed left {record:?}").into());
    }
    Ok(sandbox_id)
}

/// An activation-completion receipt that matches the active execution's
/// generation and attempt releases that attempt whatever the row's
/// lifecycle, and moves the row to the receipt's `started` or `paused`
/// target, placed `on_node`, out of every lifecycle but the suspend window
/// (`suspending`, `suspended`), `quarantined`, `deleting` and the stored
/// non-variants. A row is unplaced but active on its node only while its
/// create is in flight: `creating`, or `failed`, `paused`, `stopped` or
/// `started` once a report or an action stamp moved the create's row before
/// it finalized. Those five start unplaced and the others placed. A `created` target
/// releases the attempt and keeps the row only when it is still `created`.
/// Both guards compare the lifecycle trimmed and lower-cased: a padded
/// `created` counts as `created` and a padded `suspended` as the suspend
/// window, while an unknown value is projected like any other lifecycle.
#[rstest::rstest]
#[case::started("started")]
#[case::paused("paused")]
#[case::created("created")]
#[tokio::test(flavor = "current_thread")]
async fn activation_completion_receipt_projects_its_target_outside_the_suspend_window(
    #[case] target: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    let rows = StoredSandboxLifecycle::all_as_str().chain([" Created ", " Suspended ", "bogus"]);
    for stored in rows {
        let sandbox_id = match stored {
            "creating" | "failed" | "paused" | "stopped" | "started" => {
                insert_unplaced_running(pool, node_id, stored).await?
            }
            _ => insert_running(pool, node_id, stored).await?.0,
        };
        let attempt = Uuid::now_v7();
        set_activation_attempt(pool, sandbox_id, attempt, target).await?;
        let before = row(pool, sandbox_id).await?;

        let report = with_receipt(
            published_sandbox_state(sandbox_id, target),
            "activation_completed",
            target,
            7,
            Some(attempt),
            "",
        );
        publish(pool, node_id, report).await?;

        let mut expected = before.clone();
        if target == "created" {
            if matches!(stored, "created" | " Created ") {
                // The release writes the receipt's target, so a padded
                // `created` is stored canonically.
                expected.activation_attempt_id = None;
                expected.lifecycle = target.to_owned();
            }
        } else {
            expected.activation_attempt_id = None;
            let projects = !matches!(
                stored,
                "suspending" | "suspended" | "quarantined" | "deleting" | "deleted" | " Suspended "
            );
            if projects {
                expected.lifecycle = target.to_owned();
                expected.placement = "on_node".to_owned();
            }
        }
        let actual = row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("target {target}, stored {stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    // A receipt for another attempt or generation, or from another node,
    // neither releases the attempt nor moves the row.
    // (receipt generation, receipt names the execution's current attempt)
    for (generation, current_attempt) in [(7, false), (8, true)] {
        let (sandbox_id, _) = insert_running(pool, node_id, "stopped").await?;
        let current = Uuid::now_v7();
        set_activation_attempt(pool, sandbox_id, current, "started").await?;
        let attempt = if current_attempt {
            current
        } else {
            Uuid::now_v7()
        };
        let before = row(pool, sandbox_id).await?;
        let report = with_receipt(
            published_sandbox_state(sandbox_id, "started"),
            "activation_completed",
            "started",
            generation,
            Some(attempt),
            "",
        );
        publish(pool, node_id, report).await?;
        assert_eq!(
            row(pool, sandbox_id).await?,
            before,
            "generation {generation}"
        );
    }
    let (sandbox_id, _) = insert_running(pool, node_id, "stopped").await?;
    let attempt = Uuid::now_v7();
    set_activation_attempt(pool, sandbox_id, attempt, "started").await?;
    let report = with_receipt(
        published_sandbox_state(sandbox_id, "started"),
        "activation_completed",
        "started",
        7,
        Some(attempt),
        "",
    );
    assert_other_node_report_is_inert(pool, sandbox_id, report).await
}

async fn command_ready_pending(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(
        pplx_space_sandbox_store::direct::route_reads::service_route_row(pool, sandbox_id)
            .await?
            .ok_or("no sandbox row")?
            .command_ready_pending,
    )
}

/// A `started` row whose create gave up waiting for its guest, carrying
/// `command_ready_pending` and the create's still-held activation attempt on
/// a running execution with `pod_ip`.
async fn insert_pending_create(
    pool: &PgPool,
    node_id: NodeId,
    attempt: Uuid,
    pod_ip: Option<&str>,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_cold_create_placed(pool, sandbox_id, node_id).await?;
    insert_k8s_execution(pool, sandbox_id, 7, "running", pod_ip).await?;
    set_activation_attempt(pool, sandbox_id, attempt, "started").await?;
    finalize_cold_create_started(pool, sandbox_id, node_id, false).await?;
    Ok(sandbox_id)
}

/// An activation-completion receipt for `started` is the node's evidence
/// that the guest passed its readiness gate, so the receipt that releases a
/// create's attempt also clears the `command_ready_pending` marker the create
/// left when it stopped waiting. A receipt that releases nothing (another
/// attempt or generation, another node, or an execution without a pod IP)
/// leaves the marker for the data-plane confirmation.
#[tokio::test(flavor = "current_thread")]
async fn activation_completion_receipt_clears_the_command_ready_marker_of_its_attempt() -> TestResult
{
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let receipt = |sandbox_id, generation, attempt| {
        with_receipt(
            published_sandbox_state(sandbox_id, "started"),
            "activation_completed",
            "started",
            generation,
            Some(attempt),
            "",
        )
    };

    let attempt = Uuid::now_v7();
    let sandbox_id = insert_pending_create(pool, node_id, attempt, Some("100.64.0.7")).await?;
    publish(pool, node_id, receipt(sandbox_id, 7, attempt)).await?;
    let after = row(pool, sandbox_id).await?;
    assert_eq!(
        (after.lifecycle.as_str(), after.activation_attempt_id),
        ("started", None)
    );
    assert!(!command_ready_pending(pool, sandbox_id).await?);

    // (receipt generation, receipt names the held attempt)
    for (generation, current_attempt) in [(7, false), (8, true)] {
        let held = Uuid::now_v7();
        let sandbox_id = insert_pending_create(pool, node_id, held, Some("100.64.0.7")).await?;
        let attempt = if current_attempt {
            held
        } else {
            Uuid::now_v7()
        };
        publish(pool, node_id, receipt(sandbox_id, generation, attempt)).await?;
        assert!(
            command_ready_pending(pool, sandbox_id).await?,
            "generation {generation}, current attempt {current_attempt}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?.activation_attempt_id,
            Some(held)
        );
    }

    let attempt = Uuid::now_v7();
    let sandbox_id = insert_pending_create(pool, node_id, attempt, None).await?;
    publish(pool, node_id, receipt(sandbox_id, 7, attempt)).await?;
    assert!(command_ready_pending(pool, sandbox_id).await?, "no pod IP");

    let attempt = Uuid::now_v7();
    let sandbox_id = insert_pending_create(pool, node_id, attempt, Some("100.64.0.7")).await?;
    let other_node_id = ready_node(pool).await?;
    publish(pool, other_node_id, receipt(sandbox_id, 7, attempt)).await?;
    assert!(command_ready_pending(pool, sandbox_id).await?, "other node");
    Ok(())
}

/// One open and one closed port exposure on `sandbox_id`, each applied on
/// `node_id` and then failed there with an error; `node_id` is the node the
/// sandbox is active on.
async fn insert_port_exposures(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    use pplx_space_sandbox_store::port_exposures::{
        ApplyStateReport, record_apply_states, upsert_closed, upsert_open,
    };
    upsert_open(pool, sandbox_id, "tcp", 8080, "private", "api").await?;
    upsert_closed(pool, sandbox_id, "tcp", 8081).await?;
    let applied = |guest_port| ApplyStateReport {
        sandbox_id,
        protocol: "tcp",
        guest_port,
        apply_state: "applied",
        error: None,
        bridge_status: None,
        service_generation: None,
    };
    let missed = record_apply_states(pool, node_id, &[applied(8080), applied(8081)]).await?;
    if !missed.is_empty() {
        return Err(format!("sandbox {sandbox_id}: no exposure took the report {missed:?}").into());
    }
    // Each exposure's next apply on the node fails: it keeps the node and
    // carries an error. A converging rollback must clear the open one's and
    // leave the closed one's.
    let failed = |guest_port| ApplyStateReport {
        apply_state: "failed",
        error: Some("synthetic"),
        ..applied(guest_port)
    };
    let missed = record_apply_states(pool, node_id, &[failed(8080), failed(8081)]).await?;
    if !missed.is_empty() {
        return Err(
            format!("sandbox {sandbox_id}: an exposure missed its failure {missed:?}").into(),
        );
    }
    Ok(())
}

/// `(desired_state, apply_state, last_applied_node_id, last_error)` per port,
/// in port order.
type PortExposure = (String, String, Option<NodeId>, Option<String>);

async fn port_exposures(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<PortExposure>> {
    Ok(
        pplx_space_sandbox_store::port_exposures::list(pool, sandbox_id)
            .await?
            .into_iter()
            .map(|exposure| {
                (
                    exposure.desired_state,
                    exposure.apply_state,
                    exposure.last_applied_node_id,
                    exposure.last_error,
                )
            })
            .collect(),
    )
}

/// An activation-rollback receipt that matches the active execution's
/// generation and attempt moves the row to the receipt's `created`,
/// `stopped` or `suspended` target out of every lifecycle but `quarantined`,
/// `deleting` and the stored non-variants. The move unplaces the row, clears
/// `active_node_id`, backfills an empty `target_node_id` from it, retires the
/// execution (`replaced`, or `suspended` for a suspended target, since this
/// publishes with abandoned-restore retirement disabled), and
/// resets the observation of open port exposures only. The candidate query
/// compares the lifecycle trimmed and lower-cased, so a padded `quarantined`
/// is refused like the canonical one. It also reads the normalized lifecycle
/// back as a `SandboxLifecycle`, so an unknown value skips that receipt: the
/// publication commits and leaves the row as it was.
#[rstest::rstest]
#[case::created("created", SandboxQuarantineReasonCode::CreateInterrupted)]
#[case::stopped("stopped", SandboxQuarantineReasonCode::ColdActivationInterrupted)]
#[case::suspended("suspended", SandboxQuarantineReasonCode::RestoreActivationInterrupted)]
#[tokio::test(flavor = "current_thread")]
async fn activation_rollback_receipt_converges_its_target_out_of_every_live_lifecycle(
    #[case] target: &str,
    #[case] reason_code: SandboxQuarantineReasonCode,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str().chain([" Quarantined ", "bogus"]) {
        let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
        clear_target_node(pool, sandbox_id).await?;
        insert_port_exposures(pool, sandbox_id, node_id).await?;
        let attempt = Uuid::now_v7();
        // The rollback matches the attempt, not a route, so the claim alone
        // stands for the activation the node rolled back.
        claim_activation_attempt(pool, sandbox_id, attempt, target).await?;
        let before = row(pool, sandbox_id).await?;
        let exposures_before = port_exposures(pool, sandbox_id).await?;

        let report = with_receipt(
            published_sandbox_state(sandbox_id, target),
            "activation_rollback",
            target,
            7,
            Some(attempt),
            reason_code.as_str(),
        );
        let published = publish(pool, node_id, report).await;

        let converges = !matches!(
            stored,
            "quarantined" | "deleting" | "deleted" | " Quarantined " | "bogus"
        );
        let mut expected = before.clone();
        let mut expected_exposures = exposures_before.clone();
        if converges {
            expected.lifecycle = target.to_owned();
            expected.placement = "unplaced".to_owned();
            expected.active_node_id = None;
            expected.target_node_id = Some(node_id);
            expected.execution_active = Some(false);
            expected.execution_state = Some(
                if target == "suspended" {
                    "suspended"
                } else {
                    "replaced"
                }
                .to_owned(),
            );
            expected_exposures[0] = ("open".to_owned(), "pending".to_owned(), None, None);
        }
        let actual = row(pool, sandbox_id).await?;
        let actual_exposures = port_exposures(pool, sandbox_id).await?;
        if published.is_err() || actual != expected || actual_exposures != expected_exposures {
            mismatches.push(format!(
                "target {target}, stored {stored:?}: published {:?}, {actual:?}, \
                 {actual_exposures:?}",
                published.as_ref().map(|_| ())
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    // A receipt for another execution generation, or from another node,
    // moves nothing.
    let rollback = |sandbox_id: SandboxId, generation: i64, attempt: Uuid| {
        with_receipt(
            published_sandbox_state(sandbox_id, "stopped"),
            "activation_rollback",
            "stopped",
            generation,
            Some(attempt),
            SandboxQuarantineReasonCode::ColdActivationInterrupted.as_str(),
        )
    };
    let (sandbox_id, before) = insert_running(pool, node_id, "starting").await?;
    let attempt = Uuid::now_v7();
    claim_activation_attempt(pool, sandbox_id, attempt, "stopped").await?;
    let before = Row {
        activation_attempt_id: Some(attempt),
        ..before
    };
    publish(pool, node_id, rollback(sandbox_id, 8, attempt)).await?;
    assert_eq!(row(pool, sandbox_id).await?, before, "generation 8");
    assert_other_node_report_is_inert(pool, sandbox_id, rollback(sandbox_id, 7, attempt)).await
}

/// An activation-rollback receipt skipped for an unknown stored lifecycle
/// skips only its own row: another rollback receipt in the same publication
/// still converges its row, and the skipped row keeps its lifecycle,
/// placement, execution and port exposures.
#[tokio::test(flavor = "current_thread")]
async fn activation_rollback_converges_past_a_receipt_skipped_for_its_stored_lifecycle()
-> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut reports = Vec::new();
    let mut before = Vec::new();
    for stored in ["bogus", "starting"] {
        let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
        clear_target_node(pool, sandbox_id).await?;
        insert_port_exposures(pool, sandbox_id, node_id).await?;
        let attempt = Uuid::now_v7();
        claim_activation_attempt(pool, sandbox_id, attempt, "stopped").await?;
        before.push((
            sandbox_id,
            row(pool, sandbox_id).await?,
            port_exposures(pool, sandbox_id).await?,
        ));
        reports.push(with_receipt(
            published_sandbox_state(sandbox_id, "stopped"),
            "activation_rollback",
            "stopped",
            7,
            Some(attempt),
            SandboxQuarantineReasonCode::ColdActivationInterrupted.as_str(),
        ));
    }
    let mut tx = Db::from(pool.clone()).begin().await?;
    Box::pin(publish_sandbox_states(&mut tx, node_id, &reports)).await?;
    tx.commit().await?;

    let [
        (skipped, skipped_row, skipped_exposures),
        (converged, converged_row, converged_exposures),
    ] = <[_; 2]>::try_from(before).map_err(|_| "two fixture rows")?;
    assert_eq!(row(pool, skipped).await?, skipped_row);
    assert_eq!(port_exposures(pool, skipped).await?, skipped_exposures);

    let mut expected_exposures = converged_exposures;
    expected_exposures[0] = ("open".to_owned(), "pending".to_owned(), None, None);
    assert_eq!(
        row(pool, converged).await?,
        Row {
            lifecycle: "stopped".to_owned(),
            placement: "unplaced".to_owned(),
            active_node_id: None,
            target_node_id: Some(node_id),
            execution_active: Some(false),
            execution_state: Some("replaced".to_owned()),
            ..converged_row
        }
    );
    assert_eq!(port_exposures(pool, converged).await?, expected_exposures);
    Ok(())
}

// ---------------------------------------------------------------------------
// `suspended` projections and quarantine recovery.
// ---------------------------------------------------------------------------

/// A `suspended` report with a durable snapshot of the current cycle moves
/// a row to `suspended` out of `started`, `paused` and `restoring` only, for
/// either substrate: it unplaces the row, clears `active_node_id`, backfills
/// an empty `target_node_id` from it, and retires a `k8s` row's execution as
/// `suspended`. A `suspending` row needs the node's commit evidence, which a
/// bare report does not carry. The guard compares the lifecycle trimmed and
/// lower-cased, so a padded `restoring` is projected like the canonical one;
/// an unknown value is not.
#[rstest::rstest]
#[case::k8s("k8s")]
#[case::space("space")]
#[tokio::test(flavor = "current_thread")]
async fn suspended_report_projects_only_out_of_running_and_restoring_lifecycles(
    #[case] managed_by: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str().chain([" Restoring ", "bogus"]) {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, stored, managed_by)
            .await?;
        clear_target_node(pool, sandbox_id).await?;
        if managed_by == "k8s" {
            insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        }
        insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        let before = row(pool, sandbox_id).await?;

        publish(
            pool,
            node_id,
            published_sandbox_state(sandbox_id, "suspended"),
        )
        .await?;

        let mut expected = before.clone();
        if matches!(stored, "started" | "paused" | "restoring" | " Restoring ") {
            expected.lifecycle = "suspended".to_owned();
            expected.placement = "unplaced".to_owned();
            expected.active_node_id = None;
            expected.target_node_id = Some(node_id);
            if managed_by == "k8s" {
                expected.execution_active = Some(false);
                expected.execution_state = Some("suspended".to_owned());
            }
        }
        let actual = row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{managed_by} {stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    // Without a snapshot of the current cycle the report moves nothing, and
    // neither does a report from another node.
    let (sandbox_id, before) = insert_running(pool, node_id, "started").await?;
    publish(
        pool,
        node_id,
        published_sandbox_state(sandbox_id, "suspended"),
    )
    .await?;
    assert_eq!(row(pool, sandbox_id).await?, before);
    insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
    assert_other_node_report_is_inert(
        pool,
        sandbox_id,
        published_sandbox_state(sandbox_id, "suspended"),
    )
    .await
}

async fn pin_snapshot_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> TestResult<Uuid> {
    let snapshot = pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or("no snapshot row")?;
    let artifact = snapshot
        .artifact()
        .ok_or("the snapshot names no artifact")?;
    let local_artifact_id = artifact
        .local_artifact_id()
        .ok_or("the snapshot names no local artifact")?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((local_artifact_id, artifact.kind())),
        artifact.origin(),
    )
    .await?;
    Ok(local_artifact_id.as_uuid())
}

/// Run the ready-backup projection for `snapshot_id` in one transaction, as
/// `finalize_artifact_backup` runs it, and commit.
async fn project_ready_backup(pool: &PgPool, snapshot_id: SnapshotId) -> TestResult<bool> {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let projected = super::super::project_ready_suspend_snapshot(&mut tx, snapshot_id)
        .await?
        .is_some();
    tx.commit().await?;
    Ok(projected)
}

/// A finalized ready backup projects `suspended` out of `started`, `paused`
/// and `restoring` only: it unplaces the row, clears `active_node_id`,
/// backfills an empty `target_node_id` from it, and retires the execution as
/// `suspended`. A `suspending` row is projected only once its own suspend
/// has committed: the execution is `suspended` and the row names the
/// backed-up artifact; either alone is refused. A backup taken on a node the
/// row is not active on projects nothing. The lifecycle gate is the same
/// trimmed and lower-cased one as the `suspended` report's, so a padded
/// `restoring` is projected and an unknown value is not.
#[tokio::test(flavor = "current_thread")]
async fn ready_backup_projects_suspended_only_out_of_running_and_restoring_lifecycles() -> TestResult
{
    #[derive(Debug, Clone, Copy)]
    enum Suspend {
        NotCommitted,
        Committed,
        ExecutionOnly,
        ArtifactOnly,
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let sweep = StoredSandboxLifecycle::all_as_str().map(|stored| (stored, Suspend::NotCommitted));
    let commits = [
        ("suspending", Suspend::Committed),
        ("suspending", Suspend::ExecutionOnly),
        ("suspending", Suspend::ArtifactOnly),
        (" Restoring ", Suspend::NotCommitted),
        ("bogus", Suspend::NotCommitted),
    ];
    let mut mismatches = Vec::new();
    for (stored, suspend) in sweep.chain(commits) {
        let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
        clear_target_node(pool, sandbox_id).await?;
        let snapshot_id = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        if matches!(suspend, Suspend::Committed | Suspend::ArtifactOnly) {
            pin_snapshot_artifact(pool, sandbox_id, snapshot_id).await?;
        }
        if matches!(suspend, Suspend::Committed | Suspend::ExecutionOnly) {
            let written =
                compare_and_set_active_state(pool, sandbox_id, 7, "suspended", "running").await?;
            if written.is_none() {
                return Err(format!("{stored}: no running execution to suspend").into());
            }
        }
        let before = row(pool, sandbox_id).await?;

        let projected = project_ready_backup(pool, snapshot_id).await?;

        let projects = matches!(stored, "started" | "paused" | "restoring" | " Restoring ")
            || matches!(suspend, Suspend::Committed);
        let mut expected = before.clone();
        if projects {
            expected.lifecycle = "suspended".to_owned();
            expected.placement = "unplaced".to_owned();
            expected.active_node_id = None;
            expected.target_node_id = Some(node_id);
            expected.execution_active = Some(false);
            expected.execution_state = Some("suspended".to_owned());
        }
        let actual = row(pool, sandbox_id).await?;
        if projected != projects || actual != expected {
            mismatches.push(format!(
                "{stored}, {suspend:?}: projected {projected}, {actual:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    let other_node_id = ready_node(pool).await?;
    let (sandbox_id, before) = insert_running(pool, node_id, "started").await?;
    let snapshot_id = insert_ready_suspend_snapshot(pool, sandbox_id, other_node_id).await?;
    assert!(!project_ready_backup(pool, snapshot_id).await?);
    assert_eq!(row(pool, sandbox_id).await?, before);

    let (unranked_sbx, _) = insert_running(pool, node_id, "started").await?;
    let unranked_snap = insert_ready_suspend_snapshot(pool, unranked_sbx, node_id).await?;
    assert!(project_ready_backup(pool, unranked_snap).await?);
    let unranked_stored = pplx_space_sandbox_store::get(pool, unranked_sbx)
        .await?
        .ok_or("missing unranked projected sandbox")?;
    assert_eq!(unranked_stored.current_local_artifact_id, None);

    let (ranked_sbx, _) = insert_running(pool, node_id, "started").await?;
    let legacy_snap = insert_ready_suspend_snapshot(pool, ranked_sbx, node_id).await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET local_artifact_id = NULL,
                artifact_kind = NULL,
                artifact_origin = NULL,
                generation = NULL
          WHERE id = $1"
    ))
    .bind(legacy_snap)
    .execute(pool)
    .await?;
    let ranked_snap = insert_ready_suspend_snapshot(pool, ranked_sbx, node_id).await?;
    sqlx::query(sql!("UPDATE snapshots SET generation = 7 WHERE id = $1"))
        .bind(ranked_snap)
        .execute(pool)
        .await?;
    let unpinned_snap = insert_ready_suspend_snapshot(pool, ranked_sbx, node_id).await?;
    assert!(!project_ready_backup(pool, unpinned_snap).await?);
    sqlx::query(sql!(
        "WITH dl AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1)
         DELETE FROM snapshots WHERE id = $1"
    ))
    .bind(unpinned_snap)
    .execute(pool)
    .await?;
    let expected_artifact = pplx_space_snapshot_store::get(pool, ranked_snap)
        .await?
        .and_then(|s| s.artifact()?.local_artifact_id())
        .ok_or("missing ranked local_artifact_id")?;
    assert!(project_ready_backup(pool, ranked_snap).await?);
    let ranked_stored = pplx_space_sandbox_store::get(pool, ranked_sbx)
        .await?
        .ok_or("missing ranked projected sandbox")?;
    assert_eq!(ranked_stored.lifecycle, "suspended");
    assert_eq!(
        ranked_stored.current_local_artifact_id,
        Some(expected_artifact)
    );
    assert_eq!(
        ranked_stored.current_local_artifact_kind.as_deref(),
        Some("full")
    );
    assert_eq!(
        ranked_stored.current_local_artifact_origin.as_deref(),
        Some("suspend")
    );
    Ok(())
}

/// A quarantine-recovery receipt for the node's own restore quarantine moves
/// the row to `suspended` only while it is still `quarantined`: the move
/// unplaces it, clears `active_node_id`, retires the execution as
/// `suspended`, deletes the Postgres quarantine state and records
/// `recovered_to_suspended`. Once another writer has moved the row out of
/// `quarantined`, the receipt changes nothing and the quarantine state
/// stays. The sweep covers the whole stored vocabulary: a delete moves the row
/// to `deleting` as production does, and every other value is written over
/// the quarantined row. The guard compares the lifecycle trimmed and
/// lower-cased, so a padded `quarantined` is recovered like the canonical one;
/// an unknown value is not.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn recovery_receipt_suspends_only_a_still_quarantined_row(
    #[values(0, 1)] shard: usize,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let reason_code = SandboxQuarantineReasonCode::RestorePrepareFailed;

    let mut mismatches = Vec::new();
    // Every other row of the sweep, so its two halves run side by side.
    let rows = StoredSandboxLifecycle::all_as_str().chain([" Quarantined ", "bogus"]);
    for stored in rows.skip(shard).step_by(2) {
        let (sandbox_id, _) = insert_running(pool, node_id, "restoring").await?;
        let snapshot_id = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        let local_artifact_id = pin_snapshot_artifact(pool, sandbox_id, snapshot_id).await?;
        // The node quarantines the failed restore, then another writer may
        // move the row before the node's recovery receipt arrives.
        let mut quarantined = published_sandbox_state(sandbox_id, "quarantined");
        quarantined.quarantine_reason_code = Some(reason_code.to_string());
        publish(pool, node_id, quarantined).await?;
        let quarantine_id = active_quarantine(pool, sandbox_id)
            .await?
            .ok_or("no quarantine state row")?
            .quarantine_id;
        match stored {
            "quarantined" => {}
            "deleting" => {
                pplx_space_sandbox_store::delete::mark_deleting(
                    &mut *pool.acquire().await?,
                    sandbox_id,
                )
                .await?;
            }
            other => matrix::stored_lifecycle(pool, sandbox_id, other).await?,
        }
        let before = row(pool, sandbox_id).await?;
        if before.lifecycle != stored {
            return Err(format!("{stored}: the seed left the row {}", before.lifecycle).into());
        }

        let mut receipt = with_receipt(
            published_sandbox_state(sandbox_id, "suspended"),
            "quarantine_recovery",
            "suspended",
            7,
            None,
            reason_code.as_str(),
        );
        if let Some(transition_receipt) = receipt.transition_receipt.as_mut() {
            transition_receipt.id = quarantine_id.to_string();
        }
        receipt.current_local_artifact_id = Some(local_artifact_id.to_string());
        receipt.current_local_artifact_kind =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
        receipt.current_local_artifact_origin =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
        publish(pool, node_id, receipt).await?;

        let mut expected = before.clone();
        if matches!(stored, "quarantined" | " Quarantined ") {
            expected.lifecycle = "suspended".to_owned();
            expected.placement = "unplaced".to_owned();
            expected.active_node_id = None;
            expected.execution_active = Some(false);
            expected.execution_state = Some("suspended".to_owned());
            expected.quarantined_from = None;
            expected
                .quarantine_history
                .push("recovered_to_suspended".to_owned());
        }
        let actual = row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A healthy `started` or `paused` report recovers only a `quarantined` row
/// whose Postgres quarantine is sbx-mgr's `pause_failed`, to the reported
/// lifecycle, deleting the quarantine state and recording the recovery in
/// the history. A row in any other lifecycle keeps its quarantine state. An
/// unknown value is not a candidate. A padded `quarantined` is: the candidate
/// query compares the lifecycle trimmed and lower-cased, but the recovery's
/// CAS compares it exactly, so the recovery skips that row: the publication
/// commits and leaves the row and its quarantine as they were.
#[rstest::rstest]
#[case::started("started")]
#[case::paused("paused")]
#[tokio::test(flavor = "current_thread")]
async fn healthy_report_recovers_only_a_pause_failed_quarantine(
    #[case] reported: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str().chain([" Quarantined ", "bogus"]) {
        let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
        super::insert_pause_failed_quarantine(pool, sandbox_id, node_id).await?;
        let before = row(pool, sandbox_id).await?;

        let published = publish(pool, node_id, published_sandbox_state(sandbox_id, reported)).await;

        let mut expected = before.clone();
        if stored == "quarantined" {
            expected.lifecycle = reported.to_owned();
            expected.quarantined_from = None;
            expected.quarantine_history = vec![format!("recovered_to_{reported}")];
        } else if stored == "restoring" && reported == "started" {
            // The restore convergence, swept with the `started` report.
            expected.lifecycle = "started".to_owned();
        }
        let actual = row(pool, sandbox_id).await?;
        if published.is_err() || actual != expected {
            mismatches.push(format!(
                "reported {reported}, stored {stored:?}: published {:?}, {actual:?}",
                published.as_ref().map(|_| ())
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The execution identity [`insert_running`] gives its row.
const RRF_GENERATION: i64 = 7;
const RRF_POD_UID: &str = "pod-uid-7";

/// A `paused` row on `node_id` whose node quarantined it with `reason`,
/// with its active execution set to `execution_state`, plus a ready full
/// suspend capture registered on the node after the episode began. Returns
/// the sandbox, the capture and its local artifact.
async fn quarantined_resident_resume_fixture(
    pool: &PgPool,
    node_id: NodeId,
    reason: SandboxQuarantineReasonCode,
    execution_state: &str,
) -> TestResult<(SandboxId, SnapshotId, Uuid)> {
    let (sandbox_id, _) = insert_running(pool, node_id, "paused").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET state = $2 WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(execution_state)
    .execute(pool)
    .await?;
    let mut quarantined = published_sandbox_state(sandbox_id, "quarantined");
    quarantined.quarantine_reason_code = Some(reason.to_string());
    quarantined.execution_generation = Some(RRF_GENERATION);
    quarantined.pod_uid = Some(RRF_POD_UID.to_owned());
    publish(pool, node_id, quarantined).await?;
    let quarantine = active_quarantine(pool, sandbox_id)
        .await?
        .ok_or("no quarantine state row")?;
    assert_eq!(quarantine.reason_code, reason.as_str());
    assert_eq!(row(pool, sandbox_id).await?.lifecycle, "quarantined");
    let snapshot_id = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
    // Register the capture strictly after the episode began.
    sqlx::query(sql!(
        "UPDATE snapshots s SET timestamp = qs.entered_at + INTERVAL '1 second'
           FROM sandbox_quarantine_state qs
          WHERE s.id = $1 AND qs.sandbox_id = s.sandbox_id"
    ))
    .bind(snapshot_id)
    .execute(pool)
    .await?;
    let local_artifact_id = super::support::snapshot_local_artifact_id(pool, snapshot_id).await?;
    Ok((sandbox_id, snapshot_id, local_artifact_id))
}

/// The node's `suspended` publication of a teardown suspend that retired
/// `generation`/`pod_uid` and captured `local_artifact_id`.
fn exact_suspended_report(
    sandbox_id: SandboxId,
    local_artifact_id: Uuid,
    generation: i64,
    pod_uid: &str,
) -> PublishedSandboxState {
    let mut report = published_sandbox_state(sandbox_id, "suspended");
    report.execution_generation = Some(generation);
    report.pod_uid = Some(pod_uid.to_owned());
    report.current_local_artifact_id = Some(local_artifact_id.to_string());
    report.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    report.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
    report
}

/// The row an accepted recovery leaves: suspended, unplaced, its execution
/// retired as `suspended`, its quarantine state gone and the recovery in its
/// history, with the published capture pinned.
async fn assert_resident_resume_recovered(
    pool: &PgPool,
    sandbox_id: SandboxId,
    before: &Row,
    local_artifact_id: Uuid,
) -> TestResult {
    let mut expected = before.clone();
    expected.lifecycle = "suspended".to_owned();
    expected.placement = "unplaced".to_owned();
    expected.active_node_id = None;
    expected.execution_active = Some(false);
    expected.execution_state = Some("suspended".to_owned());
    expected.quarantined_from = None;
    expected
        .quarantine_history
        .push("recovered_to_suspended".to_owned());
    assert_eq!(row(pool, sandbox_id).await?, expected);
    assert!(active_quarantine(pool, sandbox_id).await?.is_none());
    let stored = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?;
    assert_eq!(
        stored.current_local_artifact_id.map(|id| id.as_uuid()),
        Some(local_artifact_id)
    );
    let active_executions: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(active_executions, 0);
    Ok(())
}

/// A row sbx-manager quarantined for a resident resume failure becomes
/// `suspended` when the node publishes the suspend of exactly its active
/// execution, `running` or `recovery_failed`, with a fresh full suspend
/// capture: the execution is retired, the episode retired and the recovery
/// recorded.
#[rstest::rstest]
#[case::recovery_failed("recovery_failed")]
#[case::running("running")]
#[tokio::test(flavor = "current_thread")]
async fn exact_suspend_recovers_a_resident_resume_failed_quarantine(
    #[case] execution_state: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, _, local_artifact_id) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        execution_state,
    )
    .await?;
    let before = row(pool, sandbox_id).await?;
    assert_eq!(before.execution_state.as_deref(), Some(execution_state));

    publish(
        pool,
        node_id,
        exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID),
    )
    .await?;

    assert_resident_resume_recovered(pool, sandbox_id, &before, local_artifact_id).await
}

/// A suspend that names another execution, by generation or by pod UID,
/// leaves the quarantine untouched; the same fixture's exact report then
/// recovers it.
#[rstest::rstest]
#[case::generation(RRF_GENERATION + 1, RRF_POD_UID)]
#[case::pod_uid(RRF_GENERATION, "pod-uid-other")]
#[tokio::test(flavor = "current_thread")]
async fn mismatched_execution_suspend_keeps_a_resident_resume_failed_quarantine(
    #[case] generation: i64,
    #[case] pod_uid: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, _, local_artifact_id) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        "recovery_failed",
    )
    .await?;
    let before = row(pool, sandbox_id).await?;

    publish(
        pool,
        node_id,
        exact_suspended_report(sandbox_id, local_artifact_id, generation, pod_uid),
    )
    .await?;
    assert_eq!(row(pool, sandbox_id).await?, before);
    assert!(active_quarantine(pool, sandbox_id).await?.is_some());

    // Non-vacuity: only the execution identity differed.
    publish(
        pool,
        node_id,
        exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID),
    )
    .await?;
    assert_resident_resume_recovered(pool, sandbox_id, &before, local_artifact_id).await
}

/// A capture registered before the episode began is not evidence of the
/// suspend that followed it; the same capture re-registered after it is.
#[tokio::test(flavor = "current_thread")]
async fn pre_quarantine_capture_keeps_a_resident_resume_failed_quarantine() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, snapshot_id, local_artifact_id) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        "recovery_failed",
    )
    .await?;
    let shift_capture = |offset: &'static str| {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE snapshots s SET timestamp = qs.entered_at + INTERVAL '{offset}'
               FROM sandbox_quarantine_state qs
              WHERE s.id = $1 AND qs.sandbox_id = s.sandbox_id"
        )))
        .bind(snapshot_id)
    };
    shift_capture("-1 second").execute(pool).await?;
    let before = row(pool, sandbox_id).await?;
    let report = exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID);

    publish(pool, node_id, report.clone()).await?;
    assert_eq!(row(pool, sandbox_id).await?, before);
    assert!(active_quarantine(pool, sandbox_id).await?.is_some());

    // Non-vacuity: only the capture's registration time differed.
    shift_capture("0 seconds").execute(pool).await?;
    publish(pool, node_id, report).await?;
    assert_resident_resume_recovered(pool, sandbox_id, &before, local_artifact_id).await
}

/// A re-upload registers late but captures early: an artifact whose first
/// backup row registered before the episode began is not evidence of the
/// suspend that followed it, even when its ready backup row registered
/// after. The same artifact first registered after the episode is.
#[tokio::test(flavor = "current_thread")]
async fn reuploaded_pre_quarantine_capture_keeps_a_resident_resume_failed_quarantine() -> TestResult
{
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, snapshot_id, local_artifact_id) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        "recovery_failed",
    )
    .await?;
    // An earlier, failed backup row of the same artifact, registered just
    // before the episode began.
    let first_backup: Uuid = sqlx::query_scalar(sql!(
        "INSERT INTO snapshots
         SELECT (jsonb_populate_record(
                    NULL::snapshots,
                    to_jsonb(s) || jsonb_build_object(
                        'id', gen_random_uuid(),
                        'state', 'failed',
                        'timestamp', qs.entered_at - INTERVAL '1 second'
                    )
                )).*
           FROM snapshots s
           JOIN sandbox_quarantine_state qs ON qs.sandbox_id = s.sandbox_id
          WHERE s.id = $1
         RETURNING id"
    ))
    .bind(snapshot_id)
    .fetch_one(pool)
    .await?;
    let before = row(pool, sandbox_id).await?;
    let report = exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID);

    publish(pool, node_id, report.clone()).await?;
    assert_eq!(row(pool, sandbox_id).await?, before);
    assert!(active_quarantine(pool, sandbox_id).await?.is_some());

    // Non-vacuity: only the first registration of the artifact differed.
    sqlx::query(sql!(
        "UPDATE snapshots s SET timestamp = qs.entered_at
           FROM sandbox_quarantine_state qs
          WHERE s.id = $1 AND qs.sandbox_id = s.sandbox_id"
    ))
    .bind(first_backup)
    .execute(pool)
    .await?;
    publish(pool, node_id, report).await?;
    assert_resident_resume_recovered(pool, sandbox_id, &before, local_artifact_id).await
}

/// Declare `ALL_QUARANTINE_REASONS` from one list, with an exhaustive match
/// over the same list, so a reason missing from it fails to compile.
macro_rules! all_quarantine_reasons {
    ($($reason:ident),+ $(,)?) => {
        /// Every quarantine reason.
        const ALL_QUARANTINE_REASONS: &[SandboxQuarantineReasonCode] =
            &[$(SandboxQuarantineReasonCode::$reason),+];
        const _: fn(SandboxQuarantineReasonCode) = |reason| match reason {
            $(SandboxQuarantineReasonCode::$reason)|+ => {}
        };
    };
}

all_quarantine_reasons!(
    Unspecified,
    RuntimeProbeInconsistent,
    SuspendSnapshotPublicationFailed,
    OrphanedSandboxRowMissing,
    CreateInterrupted,
    ColdActivationInterrupted,
    RestoreActivationInterrupted,
    ColdActivationPrepareFailed,
    ColdActivationMetadataFailed,
    ColdActivationEncryptedRootfsPrepareFailed,
    ColdActivationFirecrackerLaunchFailed,
    ColdActivationSidecarLaunchFailed,
    RestorePrepareFailed,
    RestoreMetadataFailed,
    RestoreEncryptedDevicesPrepareFailed,
    RestoreFirecrackerLaunchFailed,
    RestoreNetGatewayLaunchFailed,
    RestoreSnapshotLoadFailed,
    RestoreSpacedHostLaunchFailed,
    RestoreResumeFailed,
    PauseFailed,
    CheckpointResumeFailed,
    ResidentResumeFailed,
    SnapshotRollbackCleanupFailed,
    NodePublishedQuarantined,
    OrphanedExecutionMissingArtifact,
    OrphanedExecutionLegacyDeletingState,
);

/// Whether the exact `suspended` publication recovers a quarantine for
/// `reason` without a receipt. Exhaustive, so a new reason must decide.
fn exact_suspend_recovers(reason: SandboxQuarantineReasonCode) -> bool {
    match reason {
        SandboxQuarantineReasonCode::ResidentResumeFailed => true,
        SandboxQuarantineReasonCode::Unspecified
        | SandboxQuarantineReasonCode::RuntimeProbeInconsistent
        | SandboxQuarantineReasonCode::SuspendSnapshotPublicationFailed
        | SandboxQuarantineReasonCode::OrphanedSandboxRowMissing
        | SandboxQuarantineReasonCode::CreateInterrupted
        | SandboxQuarantineReasonCode::ColdActivationInterrupted
        | SandboxQuarantineReasonCode::RestoreActivationInterrupted
        | SandboxQuarantineReasonCode::ColdActivationPrepareFailed
        | SandboxQuarantineReasonCode::ColdActivationMetadataFailed
        | SandboxQuarantineReasonCode::ColdActivationEncryptedRootfsPrepareFailed
        | SandboxQuarantineReasonCode::ColdActivationFirecrackerLaunchFailed
        | SandboxQuarantineReasonCode::ColdActivationSidecarLaunchFailed
        | SandboxQuarantineReasonCode::RestorePrepareFailed
        | SandboxQuarantineReasonCode::RestoreMetadataFailed
        | SandboxQuarantineReasonCode::RestoreEncryptedDevicesPrepareFailed
        | SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed
        | SandboxQuarantineReasonCode::RestoreNetGatewayLaunchFailed
        | SandboxQuarantineReasonCode::RestoreSnapshotLoadFailed
        | SandboxQuarantineReasonCode::RestoreSpacedHostLaunchFailed
        | SandboxQuarantineReasonCode::RestoreResumeFailed
        | SandboxQuarantineReasonCode::PauseFailed
        | SandboxQuarantineReasonCode::CheckpointResumeFailed
        | SandboxQuarantineReasonCode::SnapshotRollbackCleanupFailed
        | SandboxQuarantineReasonCode::NodePublishedQuarantined
        | SandboxQuarantineReasonCode::OrphanedExecutionMissingArtifact
        | SandboxQuarantineReasonCode::OrphanedExecutionLegacyDeletingState => false,
    }
}

/// Only a resident resume failure takes this recovery: every other reason
/// with the same exact suspend publication stays quarantined, while the
/// same fixture quarantined for a resident resume failure recovers.
#[tokio::test(flavor = "current_thread")]
async fn exact_suspend_recovers_only_a_resident_resume_failed_reason() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    for &reason in ALL_QUARANTINE_REASONS {
        let recovers = exact_suspend_recovers(reason);
        let (sandbox_id, _, local_artifact_id) =
            quarantined_resident_resume_fixture(pool, node_id, reason, "recovery_failed").await?;
        let before = row(pool, sandbox_id).await?;
        publish(
            pool,
            node_id,
            exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID),
        )
        .await?;
        if recovers {
            assert_resident_resume_recovered(pool, sandbox_id, &before, local_artifact_id).await?;
        } else {
            assert_eq!(row(pool, sandbox_id).await?, before, "{reason}");
            assert!(active_quarantine(pool, sandbox_id).await?.is_some());
        }
    }
    Ok(())
}

/// When the episode of `sandbox_id`'s quarantine began, in whole seconds
/// rounded down: one second later is strictly after it.
async fn episode_entered_at_secs(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT FLOOR(EXTRACT(EPOCH FROM entered_at))::BIGINT
           FROM sandbox_quarantine_state
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Move the episode of `sandbox_id` to have begun `secs` seconds earlier.
async fn age_episode(pool: &PgPool, sandbox_id: SandboxId, secs: i64) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_quarantine_state
            SET entered_at = entered_at - make_interval(secs => $2)
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(secs as f64)
    .execute(pool)
    .await?;
    Ok(())
}

/// The node's report of `sandbox_id` as `status` for `generation`/`pod_uid`,
/// changed at `changed_at` seconds since the epoch.
fn rrf_report(
    sandbox_id: SandboxId,
    status: &str,
    generation: Option<i64>,
    pod_uid: Option<&str>,
    changed_at: Option<i64>,
) -> PublishedSandboxState {
    let mut report = published_sandbox_state(sandbox_id, status);
    report.execution_generation = generation;
    report.pod_uid = pod_uid.map(str::to_owned);
    report.state_changed_at = changed_at.map(timestamp);
    report
}

/// The node's exact `paused` report for the fixture's execution, changed
/// `after_secs` after the episode began.
async fn fresh_paused_report(
    pool: &PgPool,
    sandbox_id: SandboxId,
    after_secs: i64,
) -> TestResult<PublishedSandboxState> {
    let entered = episode_entered_at_secs(pool, sandbox_id).await?;
    Ok(rrf_report(
        sandbox_id,
        "paused",
        Some(RRF_GENERATION),
        Some(RRF_POD_UID),
        Some(entered + after_secs),
    ))
}

/// The row a recovery to paused leaves: `paused` on its node, its execution
/// active and `running`, its quarantine state gone and the recovery in its
/// history.
async fn assert_recovered_to_paused(
    pool: &PgPool,
    sandbox_id: SandboxId,
    before: &Row,
) -> TestResult {
    let mut expected = before.clone();
    expected.lifecycle = "paused".to_owned();
    expected.execution_active = Some(true);
    expected.execution_state = Some("running".to_owned());
    expected.quarantined_from = None;
    expected
        .quarantine_history
        .push("recovered_to_paused".to_owned());
    assert_eq!(row(pool, sandbox_id).await?, expected);
    assert!(active_quarantine(pool, sandbox_id).await?.is_none());
    Ok(())
}

/// A resident-resume-failed quarantine retires to `paused` from the node's
/// exact `paused` report, changed after the episode began, of the active
/// execution, `running` or `recovery_failed`; a `recovery_failed` execution
/// returns to `running`.
#[rstest::rstest]
#[case::running("running")]
#[case::recovery_failed("recovery_failed")]
#[tokio::test(flavor = "current_thread")]
async fn fresh_exact_paused_report_recovers_a_resident_resume_failed_quarantine(
    #[case] execution_state: &str,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, _, _) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        execution_state,
    )
    .await?;
    let before = row(pool, sandbox_id).await?;
    publish(
        pool,
        node_id,
        fresh_paused_report(pool, sandbox_id, 1).await?,
    )
    .await?;
    assert_recovered_to_paused(pool, sandbox_id, &before).await
}

/// How a refusal case departs from the exact, fresh `paused` report.
#[derive(Clone, Copy, Debug)]
enum PausedRefusal {
    ChangedAtEpisodeStart,
    ChangedBeforeEpisode,
    NoChangeTime,
    OtherGeneration,
    OtherPodUid,
    NoPodUid,
    NoGeneration,
    InactiveExecution,
    SuspendedExecution,
    RecoveryFailedWithoutPodAddress,
    OtherNode,
    OtherReason,
    OtherSource,
    EvacuationRestoreTarget,
    StartedReport,
}

/// Every departure from the exact, fresh `paused` report of the active
/// execution, or from the episode it must name, leaves the row and its
/// quarantine unchanged.
#[tokio::test(flavor = "current_thread")]
async fn inexact_or_stale_reports_keep_a_resident_resume_failed_quarantine() -> TestResult {
    use PausedRefusal as R;
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let other_node = ready_node(pool).await?;
    let mut mismatches = Vec::new();
    for case in [
        R::ChangedAtEpisodeStart,
        R::ChangedBeforeEpisode,
        R::NoChangeTime,
        R::OtherGeneration,
        R::OtherPodUid,
        R::NoPodUid,
        R::NoGeneration,
        R::InactiveExecution,
        R::SuspendedExecution,
        R::RecoveryFailedWithoutPodAddress,
        R::OtherNode,
        R::OtherReason,
        R::OtherSource,
        R::EvacuationRestoreTarget,
        R::StartedReport,
    ] {
        let reason = match case {
            R::OtherReason => SandboxQuarantineReasonCode::CheckpointResumeFailed,
            _ => SandboxQuarantineReasonCode::ResidentResumeFailed,
        };
        let execution_state = match case {
            R::RecoveryFailedWithoutPodAddress => "recovery_failed",
            _ => "running",
        };
        let (sandbox_id, _, _) =
            quarantined_resident_resume_fixture(pool, node_id, reason, execution_state).await?;
        let fixture_update = match case {
            R::InactiveExecution => {
                Some("UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1")
            }
            R::SuspendedExecution => {
                Some("UPDATE sandbox_k8s_executions SET state = 'suspended' WHERE sandbox_id = $1")
            }
            R::RecoveryFailedWithoutPodAddress => {
                Some("UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1")
            }
            R::OtherSource => Some(
                "UPDATE sandbox_quarantine_state SET source = 'node_state_publish'
                  WHERE sandbox_id = $1",
            ),
            R::EvacuationRestoreTarget => {
                Some("UPDATE sandboxes SET evacuation_restore_target = 'paused' WHERE id = $1")
            }
            // A whole second, so the report below carries exactly `entered_at`
            // and only the strict fence refuses it.
            R::ChangedAtEpisodeStart => Some(
                "UPDATE sandbox_quarantine_state
                    SET entered_at = date_trunc('second', entered_at)
                  WHERE sandbox_id = $1",
            ),
            _ => None,
        };
        if let Some(update) = fixture_update {
            sqlx::query(sqlx::AssertSqlSafe(update))
                .bind(sandbox_id)
                .execute(pool)
                .await?;
        }
        let entered = episode_entered_at_secs(pool, sandbox_id).await?;
        let (status, generation, pod_uid, changed_at) = match case {
            R::ChangedAtEpisodeStart => (
                "paused",
                Some(RRF_GENERATION),
                Some(RRF_POD_UID),
                Some(entered),
            ),
            R::ChangedBeforeEpisode => (
                "paused",
                Some(RRF_GENERATION),
                Some(RRF_POD_UID),
                Some(entered - 60),
            ),
            R::NoChangeTime => ("paused", Some(RRF_GENERATION), Some(RRF_POD_UID), None),
            R::OtherGeneration => (
                "paused",
                Some(RRF_GENERATION + 1),
                Some(RRF_POD_UID),
                Some(entered + 1),
            ),
            R::OtherPodUid => (
                "paused",
                Some(RRF_GENERATION),
                Some("pod-uid-other"),
                Some(entered + 1),
            ),
            R::NoPodUid => ("paused", Some(RRF_GENERATION), None, Some(entered + 1)),
            R::NoGeneration => ("paused", None, Some(RRF_POD_UID), Some(entered + 1)),
            R::StartedReport => (
                "started",
                Some(RRF_GENERATION),
                Some(RRF_POD_UID),
                Some(entered + 1),
            ),
            _ => (
                "paused",
                Some(RRF_GENERATION),
                Some(RRF_POD_UID),
                Some(entered + 1),
            ),
        };
        let publisher = match case {
            R::OtherNode => other_node,
            _ => node_id,
        };
        let before = row(pool, sandbox_id).await?;
        let published = publish(
            pool,
            publisher,
            rrf_report(sandbox_id, status, generation, pod_uid, changed_at),
        )
        .await;
        let after = row(pool, sandbox_id).await?;
        let still_quarantined = active_quarantine(pool, sandbox_id).await?.is_some();
        if published.is_err() || after != before || !still_quarantined {
            mismatches.push(format!(
                "{case:?}: published {:?}, quarantined {still_quarantined}, {after:?}",
                published.as_ref().map(|_| ())
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A row recovered once and quarantined again refuses a `paused` report made
/// between the two episodes that arrives late, and recovers from a report
/// made after the second episode began.
#[tokio::test(flavor = "current_thread")]
async fn late_report_from_an_earlier_episode_keeps_the_later_quarantine() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, _, _) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        "running",
    )
    .await?;
    // The first episode began ten minutes ago; the node recovered it a
    // second later.
    age_episode(pool, sandbox_id, 600).await?;
    let between = fresh_paused_report(pool, sandbox_id, 1).await?;
    publish(pool, node_id, between.clone()).await?;
    assert_eq!(row(pool, sandbox_id).await?.lifecycle, "paused");

    let mut quarantined = rrf_report(
        sandbox_id,
        "quarantined",
        Some(RRF_GENERATION),
        Some(RRF_POD_UID),
        None,
    );
    quarantined.quarantine_reason_code =
        Some(SandboxQuarantineReasonCode::ResidentResumeFailed.to_string());
    publish(pool, node_id, quarantined).await?;
    assert_eq!(row(pool, sandbox_id).await?.lifecycle, "quarantined");
    let before = row(pool, sandbox_id).await?;

    publish(pool, node_id, between).await?;
    assert_eq!(
        row(pool, sandbox_id).await?,
        before,
        "the late report is refused"
    );
    assert!(active_quarantine(pool, sandbox_id).await?.is_some());

    publish(
        pool,
        node_id,
        fresh_paused_report(pool, sandbox_id, 1).await?,
    )
    .await?;
    assert_recovered_to_paused(pool, sandbox_id, &before).await
}

/// The control plane sees the node's `paused` report, then the node's
/// teardown suspend: the paused recovery retires the episode, and the
/// ordinary suspend projection, not the resident-resume suspended branch,
/// finalizes the row.
#[tokio::test(flavor = "current_thread")]
async fn paused_then_suspended_reports_recover_then_suspend_once() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let (sandbox_id, _, local_artifact_id) = quarantined_resident_resume_fixture(
        pool,
        node_id,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        "running",
    )
    .await?;
    let before = row(pool, sandbox_id).await?;
    publish(
        pool,
        node_id,
        fresh_paused_report(pool, sandbox_id, 1).await?,
    )
    .await?;
    assert_recovered_to_paused(pool, sandbox_id, &before).await?;
    let entered = episode_entered_at_secs(pool, sandbox_id).await.ok();
    assert_eq!(entered, None, "the episode is gone");

    publish(
        pool,
        node_id,
        rrf_report(
            sandbox_id,
            "suspending",
            Some(RRF_GENERATION),
            Some(RRF_POD_UID),
            None,
        ),
    )
    .await?;
    publish(
        pool,
        node_id,
        exact_suspended_report(sandbox_id, local_artifact_id, RRF_GENERATION, RRF_POD_UID),
    )
    .await?;
    let after = row(pool, sandbox_id).await?;
    assert_eq!(after.lifecycle, "suspended", "{after:?}");
    assert_eq!(
        after.quarantine_history,
        [
            before.quarantine_history.as_slice(),
            &["recovered_to_paused".to_owned()]
        ]
        .concat(),
        "only the paused recovery retired the episode"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Absent reports.
// ---------------------------------------------------------------------------

/// A report that its node no longer holds a sandbox deletes the central row
/// only out of `stopped`, and only for a Direct (`space`) row; every other
/// stored lifecycle, and every `k8s` row, keeps its row and lifecycle. Each row
/// is active on the reporting node with no durable artifact. Columns are
/// `managed_by`; `A`: the row is deleted; `.`: it is kept unchanged.
#[tokio::test(flavor = "current_thread")]
async fn absent_report_deletes_only_a_stopped_direct_row() -> TestResult {
    const EXPECTED: &[&str] = &[
        //              space  k8s
        "created          .     .",
        "creating         .     .",
        "starting         .     .",
        "started          .     .",
        "restoring        .     .",
        "pausing          .     .",
        "paused           .     .",
        "resuming         .     .",
        "suspending       .     .",
        "suspended        .     .",
        "stopping         .     .",
        "stopped          A     .",
        "deleting         .     .",
        "checkpointing    .     .",
        "quarantined      .     .",
        "failed           .     .",
        "deleted          .     .",
        "bogus            .     .",
        "_Suspended_      .     .",
    ];
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (stored, cells) in stored_lifecycle_matrix(["space", "k8s"], EXPECTED) {
        for (managed_by, deletes) in cells {
            let deletes = deletes.applies();
            let sandbox_id = SandboxId::new();
            insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, stored, managed_by)
                .await?;
            let before = row(pool, sandbox_id).await?;

            let absent = PublishedSandboxState {
                sandbox_id: sandbox_id.to_string(),
                present: false,
                ..PublishedSandboxState::default()
            };
            publish(pool, node_id, absent).await?;

            let after: Option<Row> = if sandbox_exists(pool, sandbox_id).await? {
                Some(row(pool, sandbox_id).await?)
            } else {
                None
            };
            let expected = (!deletes).then_some(before);
            if after != expected {
                mismatches.push(format!("{managed_by} {stored}: {after:?}"));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

async fn sandbox_exists(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(
        pplx_space_sandbox_store::debug_reads::record(pool, sandbox_id)
            .await?
            .is_some(),
    )
}

// ---------------------------------------------------------------------------
// Interleavings with a writer holding the row lock.
// ---------------------------------------------------------------------------

/// Bound for each interleaving step: waiting for the lock, and joining the
/// publication that waited.
const INTERLEAVING_BOUND: Duration = Duration::from_secs(10);

/// Poll `pg_blocking_pids` every 10 ms until backend `publication_pid` is
/// blocked by backend `writer_pid`, within [`INTERLEAVING_BOUND`].
async fn wait_until_blocked(pool: &PgPool, publication_pid: i32, writer_pid: i32) -> TestResult {
    let poll = async {
        loop {
            let blocked: bool = sqlx::query_scalar(sql!("SELECT $2 = ANY(pg_blocking_pids($1))"))
                .bind(publication_pid)
                .bind(writer_pid)
                .fetch_one(pool)
                .await?;
            if blocked {
                return TestResult::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(INTERLEAVING_BOUND, poll)
        .await
        .map_err(|_| format!("publication not blocked within {INTERLEAVING_BOUND:?}"))?
}

/// A publication that reaches a row while another writer holds it decides on
/// the row that writer leaves. Committed, a node-drain evacuation claim's
/// `suspending` (with its marker) stands against a `stopped` report and
/// against the activation-completion receipt of a `paused` row's resume,
/// whose attempt is still released. A `quarantined` report records no
/// quarantine behind a committed `stopped`, nor behind a committed move of
/// `active_node_id` to another node with the lifecycle unchanged, as a pod
/// placement write makes: its CAS is the only node check on the row version
/// it writes. Rolled back, the publication moves the row as it would alone.
#[tokio::test(flavor = "current_thread")]
async fn publication_waiting_on_a_row_lock_decides_on_the_committed_row() -> TestResult {
    #[derive(Clone, Copy, Debug)]
    enum Report {
        Stopped,
        Completion,
        Quarantined,
    }
    #[derive(Clone, Copy, Debug)]
    enum Concurrent {
        EvacuationClaim,
        Stop,
        MoveNode,
    }
    let cases = [
        (Report::Stopped, "started", Concurrent::EvacuationClaim),
        (Report::Completion, "paused", Concurrent::EvacuationClaim),
        (Report::Quarantined, "started", Concurrent::Stop),
        (Report::Quarantined, "started", Concurrent::MoveNode),
    ];

    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let other_node_id = ready_node(pool).await?;
    // The evacuation claim needs its node in a forced drain.
    force_drain(pool, node_id).await?;
    for (report_kind, stored, concurrent) in cases {
        for writer_commits in [true, false] {
            let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
            let attempt = Uuid::now_v7();
            let report = match report_kind {
                Report::Stopped => published_sandbox_state(sandbox_id, "stopped"),
                Report::Completion => {
                    set_activation_attempt(pool, sandbox_id, attempt, "started").await?;
                    with_receipt(
                        published_sandbox_state(sandbox_id, "started"),
                        "activation_completed",
                        "started",
                        7,
                        Some(attempt),
                        "",
                    )
                }
                Report::Quarantined => quarantined_report(sandbox_id),
            };
            let before = row(pool, sandbox_id).await?;

            let mut writer = pool.begin().await?;
            let writer_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                .fetch_one(&mut *writer)
                .await?;
            match concurrent {
                // The evacuation claim's write: the listed lifecycle becomes
                // the restore target.
                Concurrent::EvacuationClaim => {
                    if !drain::claim_evacuation_suspend(
                        &mut *writer,
                        sandbox_id,
                        node_id,
                        stored.parse()?,
                    )
                    .await?
                    {
                        return Err(format!("{stored}: the evacuation claim was refused").into());
                    }
                }
                Concurrent::Stop => {
                    if !stamp_action_lifecycle(&mut *writer, sandbox_id, ActionStamp::Stop).await? {
                        return Err(format!("{stored}: the stop stamp refused the row").into());
                    }
                }
                Concurrent::MoveNode => {
                    wake::record_pod_node_placement(&mut *writer, sandbox_id, other_node_id)
                        .await?;
                }
            }

            // The publication's own connection, so the backend that has to
            // block is known.
            let mut tx = Db::from(pool.clone()).begin().await?;
            let publication_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                .fetch_one((&mut tx).into_sqlx())
                .await?;
            let publication = tokio::spawn(async move {
                publish_sandbox_states(&mut tx, node_id, &[report]).await?;
                tx.commit().await?;
                TestResult::Ok(())
            });
            wait_until_blocked(pool, publication_pid, writer_pid).await?;
            if writer_commits {
                writer.commit().await?;
            } else {
                writer.rollback().await?;
            }
            tokio::time::timeout(INTERLEAVING_BOUND, publication)
                .await
                .map_err(|_| {
                    format!("publication did not finish within {INTERLEAVING_BOUND:?}")
                })???;

            let mut expected = before.clone();
            let mut expected_marker = None;
            match (report_kind, writer_commits) {
                (Report::Stopped | Report::Completion, true) => {
                    expected.lifecycle = "suspending".to_owned();
                    expected_marker = Some(stored.to_owned());
                }
                (Report::Stopped, false) => expected.lifecycle = "stopped".to_owned(),
                (Report::Completion, false) => expected.lifecycle = "started".to_owned(),
                (Report::Quarantined, true) => match concurrent {
                    Concurrent::MoveNode => {
                        expected.active_node_id = Some(other_node_id);
                        expected.target_node_id = Some(other_node_id);
                    }
                    Concurrent::Stop | Concurrent::EvacuationClaim => {
                        expected.lifecycle = "stopped".to_owned();
                    }
                },
                (Report::Quarantined, false) => {
                    expected.lifecycle = "quarantined".to_owned();
                    expected.quarantined_from = Some(stored.to_owned());
                    expected.quarantine_history = vec!["entered_quarantine".to_owned()];
                }
            }
            if matches!(report_kind, Report::Completion) {
                expected.activation_attempt_id = None;
            }
            let case = format!(
                "{report_kind:?} on {stored} behind {concurrent:?}, writer commits {writer_commits}"
            );
            assert_eq!(row(pool, sandbox_id).await?, expected, "{case}");
            let marker = restore_ownership_snapshot(pool, sandbox_id, 0)
                .await?
                .ok_or("no sandbox row")?
                .evacuation_restore_target;
            assert_eq!(marker, expected_marker, "{case}");
        }
    }
    Ok(())
}
