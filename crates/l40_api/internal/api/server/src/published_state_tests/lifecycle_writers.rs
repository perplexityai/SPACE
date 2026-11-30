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
use pplx_space_db_test_fixtures::{
    insert_ready_worker_node, pg_test_db, pg_test_db_with_max_connections,
};
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sandbox_model::{SandboxId, SandboxQuarantineReasonCode};
use pplx_space_sandbox_quarantine_store::active_quarantine;
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state;
use pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::support::{
    insert_active_sandbox_with_managed_by, insert_k8s_execution, insert_ready_suspend_snapshot,
    published_sandbox_state,
};
use crate::proto::PublishedSandboxState;
use crate::publish_sandbox_states;

/// The Postgres rows a publication projection moves for one sandbox. The
/// execution columns read the sandbox's only `sandbox_k8s_executions` row.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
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

async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Row> {
    Ok(sqlx::query_as::<_, Row>(sql!(
        "SELECT s.lifecycle, s.placement, s.active_node_id, s.target_node_id,
                e.active AS execution_active, e.state AS execution_state,
                e.activation_attempt_id,
                q.entered_from_lifecycle AS quarantined_from,
                ARRAY(SELECT h.action FROM sandbox_quarantine_history h
                       WHERE h.sandbox_id = s.id ORDER BY h.occurred_at, h.action)
                    AS quarantine_history
           FROM sandboxes s
           LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id
           LEFT JOIN sandbox_quarantine_state q ON q.sandbox_id = s.id
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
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

async fn set_activation_attempt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    attempt: Uuid,
    target_state: &str,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                route_activation_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                activation_attempt_target_state = $3
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(attempt)
    .bind(target_state)
    .execute(pool)
    .await?;
    Ok(())
}

async fn clear_target_node(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = NULL WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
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

    for marker in [Some("stopped"), Some("paused"), Some("started"), None] {
        let (sandbox_id, before) = insert_running(pool, node_id, "restoring").await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET evacuation_restore_target = $2 WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(marker)
        .execute(pool)
        .await?;
        publish(
            pool,
            node_id,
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
        insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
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
        insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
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

/// An activation-completion receipt that matches the active execution's
/// generation and attempt releases that attempt whatever the row's
/// lifecycle, and moves the row to the receipt's `started` or `paused`
/// target, placed `on_node` (the fixture starts it unplaced), out of every
/// lifecycle but the suspend window (`suspending`, `suspended`),
/// `quarantined`, `deleting` and the stored non-variants. A `created` target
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
        let (sandbox_id, _) = insert_running(pool, node_id, stored).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement = 'unplaced' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(pool)
        .await?;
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
/// `command_ready_pending` and the create's still-held activation attempt.
async fn insert_pending_create(
    pool: &PgPool,
    node_id: NodeId,
    attempt: Uuid,
) -> TestResult<SandboxId> {
    let (sandbox_id, _) = insert_running(pool, node_id, "started").await?;
    set_activation_attempt(pool, sandbox_id, attempt, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET command_ready_pending = TRUE WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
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
    let sandbox_id = insert_pending_create(pool, node_id, attempt).await?;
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
        let sandbox_id = insert_pending_create(pool, node_id, held).await?;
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
    let sandbox_id = insert_pending_create(pool, node_id, attempt).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    publish(pool, node_id, receipt(sandbox_id, 7, attempt)).await?;
    assert!(command_ready_pending(pool, sandbox_id).await?, "no pod IP");

    let attempt = Uuid::now_v7();
    let sandbox_id = insert_pending_create(pool, node_id, attempt).await?;
    let other_node_id = ready_node(pool).await?;
    publish(pool, other_node_id, receipt(sandbox_id, 7, attempt)).await?;
    assert!(command_ready_pending(pool, sandbox_id).await?, "other node");
    Ok(())
}

/// One open and one closed port exposure on `sandbox_id`, both observed as
/// applied on `node_id`.
async fn insert_port_exposures(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    for (guest_port, desired_state) in [(8080, "open"), (8081, "closed")] {
        sqlx::query(sql!(
            "INSERT INTO sandbox_port_exposures (
                 sandbox_id, protocol, guest_port, visibility, source,
                 desired_state, apply_state, last_applied_node_id, last_error
             )
             VALUES ($1, 'tcp', $2, 'private', 'api', $3, 'applied', $4, 'synthetic')"
        ))
        .bind(sandbox_id)
        .bind(guest_port)
        .bind(desired_state)
        .bind(node_id)
        .execute(pool)
        .await?;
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
        set_activation_attempt(pool, sandbox_id, attempt, target).await?;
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
    set_activation_attempt(pool, sandbox_id, attempt, "stopped").await?;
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
        set_activation_attempt(pool, sandbox_id, attempt, "stopped").await?;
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
            if written != 1 {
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
    Ok(())
}

/// What a node-local suspend's capture looks like when its projection runs.
#[derive(Debug, Clone, Copy)]
enum Capture {
    /// Records the generation of the execution being suspended.
    OfActiveExecution,
    /// Records no generation: the node didn't vouch for it.
    NoGeneration,
    /// Records no generation, after the earlier cycle's capture recorded one:
    /// the history is unordered.
    NoGenerationAfterStamped,
    /// Records the generation of the sandbox's previous, retired execution:
    /// an older capture's re-upload.
    OfRetiredExecution,
    /// Records the active execution's generation, but a later capture
    /// outranks it, so the row doesn't finalize yet.
    Outranked,
    /// A re-upload, after the row's last lifecycle change, of a capture the
    /// active execution took before it, as a reverted suspend leaves.
    ReuploadOfEarlier,
    /// An earlier capture of the active execution, finalized after a later
    /// one of the same execution registered.
    SupersededInExecution,
    /// A re-upload, after the row's last lifecycle change, of the earlier
    /// cycle's capture the row is still pinned to: it registered before that
    /// change, so it doesn't prove the pin current.
    ReuploadOfPinned,
}

/// Insert the ready backup a node-local suspend of `sandbox_id` (whose
/// active execution is generation 7) uploaded, shaped as `capture`.
async fn insert_capture(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    capture: Capture,
) -> TestResult<(SnapshotId, Uuid)> {
    let snapshot_id = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
    let generation = match capture {
        Capture::OfActiveExecution
        | Capture::Outranked
        | Capture::ReuploadOfEarlier
        | Capture::SupersededInExecution => Some(7_i64),
        Capture::NoGeneration | Capture::NoGenerationAfterStamped => None,
        Capture::OfRetiredExecution | Capture::ReuploadOfPinned => Some(6),
    };
    let artifact: Uuid = sqlx::query_scalar(sql!(
        "UPDATE snapshots SET generation = $2 WHERE id = $1 RETURNING local_artifact_id"
    ))
    .bind(snapshot_id)
    .bind(generation)
    .fetch_one(pool)
    .await?;
    if matches!(capture, Capture::NoGenerationAfterStamped) {
        sqlx::query(sql!(
            "UPDATE snapshots SET generation = 6
              WHERE sandbox_id = $1 AND id <> $2 AND generation IS NULL"
        ))
        .bind(sandbox_id)
        .bind(snapshot_id)
        .execute(pool)
        .await?;
    }
    if matches!(
        capture,
        Capture::OfRetiredExecution | Capture::ReuploadOfPinned
    ) {
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (
                 sandbox_id, generation, pod_name, pod_namespace, state, active
             )
             VALUES ($1, 6, $2, 'sandboxes', 'suspended', FALSE)"
        ))
        .bind(sandbox_id)
        .bind(format!("space-sbx-{}-g6", sandbox_id.as_uuid().simple()))
        .execute(pool)
        .await?;
    }
    if matches!(capture, Capture::ReuploadOfEarlier) {
        let first = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        sqlx::query(sql!(
            "UPDATE snapshots sn
                SET local_artifact_id = $2, generation = 7,
                    timestamp = s.lifecycle_changed_at - INTERVAL '2 hours'
               FROM sandboxes s
              WHERE sn.id = $1 AND s.id = sn.sandbox_id"
        ))
        .bind(first)
        .bind(artifact)
        .execute(pool)
        .await?;
        // The earlier cycle's capture was the previous execution's, so the
        // history stays ordered and only the re-upload rule decides.
        sqlx::query(sql!(
            "UPDATE snapshots SET generation = 6 WHERE sandbox_id = $1 AND generation IS NULL"
        ))
        .bind(sandbox_id)
        .execute(pool)
        .await?;
    }
    if matches!(capture, Capture::SupersededInExecution) {
        let later = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET generation = 7, timestamp = timestamp + INTERVAL '1 second'
              WHERE id = $1"
        ))
        .bind(later)
        .execute(pool)
        .await?;
    }
    if matches!(capture, Capture::Outranked) {
        let later = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET generation = 8, state = 'creating' WHERE id = $1"
        ))
        .bind(later)
        .execute(pool)
        .await?;
    }
    Ok((snapshot_id, artifact))
}

async fn pin(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(Option<Uuid>, Option<String>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT current_local_artifact_id, current_local_artifact_kind,
                current_local_artifact_origin
           FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// A node's `suspended` report pins a capture without a generation only when
/// the report comes from the row's active execution. A late report from an
/// earlier execution can't pin the capture it names, so a newer execution's
/// restore never loads that older state; the row still finalizes. A report
/// that names no execution, as an older node's does, pins as before.
#[tokio::test(flavor = "current_thread")]
async fn a_report_from_another_execution_doesnt_pin_its_capture() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    // (the report's execution generation, pinned): the active one is 7.
    for (generation, pinned) in [(Some(6_i64), false), (Some(7), true), (None, true)] {
        let (sandbox_id, _) = insert_running(pool, node_id, "started").await?;
        let (_, artifact) =
            insert_capture(pool, sandbox_id, node_id, Capture::NoGeneration).await?;
        let mut report = published_sandbox_state(sandbox_id, "suspended");
        report.current_local_artifact_id = Some(artifact.to_string());
        report.current_local_artifact_kind =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
        report.current_local_artifact_origin =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
        report.execution_generation = generation;
        publish(pool, node_id, report).await?;
        let expected = if pinned {
            (
                Some(artifact),
                Some("full".to_owned()),
                Some("suspend".to_owned()),
            )
        } else {
            (None, None, None)
        };
        assert_eq!(
            pin(pool, sandbox_id).await?,
            expected,
            "generation {generation:?}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?.lifecycle,
            "suspended",
            "generation {generation:?}: the report still finalizes the suspend"
        );
    }
    Ok(())
}

/// A node-local suspend's projection pins the row to the capture that records
/// its active execution's generation, through either path that finalizes it: the ready
/// backup and the node's `suspended` report naming that artifact. It replaces
/// a pin left from an earlier cycle. A capture with another execution's
/// generation, or one a later capture outranks, isn't pinned, and the stale
/// pin is cleared: pinning a re-upload of an older capture would restore the
/// older state. A capture with no generation is pinned only on the node's
/// report that it holds it. Either finalizes after an earlier cycle's capture
/// with a generation too, an unordered history: finalizing chooses no restore
/// source. While a later capture outranks it, the row doesn't finalize and
/// keeps its pin. A re-upload of the pinned capture, after the row's last
/// lifecycle change, doesn't keep the pin: the capture registered before it.
/// A ready re-upload of an earlier capture doesn't finalize the row by
/// itself; the node's report that it holds the sandbox suspended does.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn node_local_suspend_pins_only_its_executions_capture(
    #[values(false, true)] by_report: bool,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for capture in [
        Capture::OfActiveExecution,
        Capture::NoGeneration,
        Capture::NoGenerationAfterStamped,
        Capture::OfRetiredExecution,
        Capture::Outranked,
        Capture::ReuploadOfEarlier,
        Capture::SupersededInExecution,
        Capture::ReuploadOfPinned,
    ] {
        let (sandbox_id, _) = insert_running(pool, node_id, "started").await?;
        // A pin from an earlier cycle: its capture registered before the row's
        // last lifecycle change.
        let earlier = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        sqlx::query(sql!(
            "UPDATE snapshots sn
                SET timestamp = s.lifecycle_changed_at - INTERVAL '1 hour'
               FROM sandboxes s
              WHERE sn.id = $1 AND s.id = sn.sandbox_id"
        ))
        .bind(earlier)
        .execute(pool)
        .await?;
        let earlier_artifact = pin_snapshot_artifact(pool, sandbox_id, earlier).await?;
        let (snapshot_id, mut artifact) =
            insert_capture(pool, sandbox_id, node_id, capture).await?;
        if matches!(capture, Capture::ReuploadOfPinned) {
            // The earlier cycle ran the retired execution 6, and this cycle's
            // backup re-uploads its capture.
            sqlx::query(sql!(
                "UPDATE snapshots
                    SET local_artifact_id = $3, generation = 6
                  WHERE id IN ($1, $2)"
            ))
            .bind(snapshot_id)
            .bind(earlier)
            .bind(earlier_artifact)
            .execute(pool)
            .await?;
            artifact = earlier_artifact;
        }

        if by_report {
            let mut report = published_sandbox_state(sandbox_id, "suspended");
            report.current_local_artifact_id = Some(artifact.to_string());
            report.current_local_artifact_kind =
                Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
            report.current_local_artifact_origin =
                Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
            publish(pool, node_id, report).await?;
        } else {
            project_ready_backup(pool, snapshot_id).await?;
        }

        let full_suspend = |id| {
            (
                Some(id),
                Some("full".to_owned()),
                Some("suspend".to_owned()),
            )
        };
        let (expected_lifecycle, expected) = match capture {
            Capture::OfActiveExecution => ("suspended", full_suspend(artifact)),
            Capture::NoGeneration | Capture::NoGenerationAfterStamped if by_report => {
                ("suspended", full_suspend(artifact))
            }
            Capture::NoGeneration
            | Capture::NoGenerationAfterStamped
            | Capture::OfRetiredExecution => ("suspended", (None, None, None)),
            Capture::Outranked => ("started", full_suspend(earlier_artifact)),
            // A ready backup of an earlier capture isn't evidence the row
            // suspended since its last lifecycle change, so the backup alone
            // doesn't finalize it; the node's report does.
            Capture::ReuploadOfEarlier | Capture::ReuploadOfPinned if !by_report => {
                ("started", full_suspend(earlier_artifact))
            }
            Capture::ReuploadOfEarlier
            | Capture::SupersededInExecution
            | Capture::ReuploadOfPinned => ("suspended", (None, None, None)),
        };
        let lifecycle: String =
            sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                .bind(sandbox_id)
                .fetch_one(pool)
                .await?;
        let actual = pin(pool, sandbox_id).await?;
        if lifecycle != expected_lifecycle || actual != expected {
            mismatches.push(format!("{capture:?}: {lifecycle}, {actual:?}"));
        }
    }
    assert!(
        mismatches.is_empty(),
        "by_report {by_report}: {mismatches:#?}"
    );
    Ok(())
}

/// A quarantine-recovery receipt for the node's own restore quarantine moves
/// the row to `suspended` only while it is still `quarantined`: the move
/// unplaces it, clears `active_node_id`, retires the execution as
/// `suspended`, deletes the Postgres quarantine state and records
/// `recovered_to_suspended`. Once another writer has moved the row out of
/// `quarantined`, the receipt changes nothing and the quarantine state
/// stays. The guard compares the lifecycle trimmed and lower-cased, so a
/// padded `quarantined` is recovered like the canonical one; an unknown value
/// is not.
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
        if stored != "quarantined" {
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                .bind(sandbox_id)
                .bind(stored)
                .execute(pool)
                .await?;
        }
        let before = row(pool, sandbox_id).await?;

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
                    sqlx::query(sql!(
                        "UPDATE sandboxes
                        SET evacuation_restore_target = lifecycle, lifecycle = 'suspending'
                      WHERE id = $1"
                    ))
                    .bind(sandbox_id)
                    .execute(&mut *writer)
                    .await?;
                }
                Concurrent::Stop => {
                    if !stamp_action_lifecycle(&mut *writer, sandbox_id, ActionStamp::Stop).await? {
                        return Err(format!("{stored}: the stop stamp refused the row").into());
                    }
                }
                Concurrent::MoveNode => {
                    sqlx::query(sql!(
                        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
                    ))
                    .bind(sandbox_id)
                    .bind(other_node_id)
                    .execute(&mut *writer)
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
                    Concurrent::MoveNode => expected.active_node_id = Some(other_node_id),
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
