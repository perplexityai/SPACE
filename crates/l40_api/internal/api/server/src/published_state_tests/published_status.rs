//! How node publication reads `PublishedSandboxState.status`, through
//! [`publish_sandbox_states`] against the real Postgres fixture.
//!
//! The status is parsed once where the publication enters: trimmed and
//! compared without regard to ASCII case against the stored lifecycle
//! vocabulary. Each sweep below covers one ingest statement that decides on
//! the published status, and publishes ASCII spellings of the lifecycle it
//! acts on: every spelling the parse accepts must reach the decision the
//! canonical one does, and every near miss the decision an unrelated status
//! does. A status whose trimmed text is outside ASCII is unrecognized,
//! whatever the database collation would lower-case it to.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{
    SandboxId, SandboxQuarantineNextAction, SandboxQuarantineReasonCode, SandboxQuarantineSource,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_state_reconciliation::{
    FACET_SANDBOX_DESIRED_STATE, SANDBOX_FAILURE_EPISODE_KEY, SANDBOX_LOCAL_SUSPEND_KEY,
};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::support::{
    insert_active_sandbox, insert_k8s_execution, insert_ready_suspend_snapshot,
    published_sandbox_state,
};
use super::{finalize_cold_create_started, insert_cold_create_placed, set_activation_attempt};
use crate::proto::PublishedSandboxState;
use crate::publish_sandbox_states;

/// ASCII spellings of `canonical`, each with whether the parse reads it as
/// `canonical`. Padding covers every ASCII whitespace the parse trims.
fn ascii_spellings(canonical: &str) -> Vec<(String, bool)> {
    let upper = canonical.to_ascii_uppercase();
    let (head, tail) = canonical.split_at(1);
    let title = format!("{}{tail}", head.to_ascii_uppercase());
    vec![
        (canonical.to_owned(), true),
        (upper.clone(), true),
        (format!("  {title}\t"), true),
        (format!("\n\x0b{upper}\r\x0c"), true),
        (format!("{canonical}x"), false),
        (format!("{head} {tail}"), false),
        ("bogus".to_owned(), false),
    ]
}

async fn ready_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    Ok(node_id)
}

/// A `k8s` row in `lifecycle` on `node_id` with one running execution at
/// generation 7.
async fn insert_running(pool: &PgPool, node_id: NodeId, lifecycle: &str) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_active_sandbox(pool, sandbox_id, node_id, lifecycle).await?;
    insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    Ok(sandbox_id)
}

/// Publish `state` from `node_id` in one transaction and commit it.
async fn publish(pool: &PgPool, node_id: NodeId, state: PublishedSandboxState) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    Box::pin(publish_sandbox_states(&mut tx, node_id, &[state])).await?;
    tx.commit().await?;
    Ok(())
}

async fn lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    super::stored_lifecycle(pool, sandbox_id).await
}

async fn observed_status(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<String>> {
    Ok(
        pplx_space_sandbox_teardown::observed_states::get_with_node(pool, sandbox_id)
            .await?
            .ok_or("no observed state row")?
            .status,
    )
}

/// Whether the node's desired-state facet observation of `sandbox_id`
/// carries `key`.
async fn facet_has(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    key: &str,
) -> TestResult<bool> {
    Ok(pplx_space_sandbox_teardown::test_support::facet_status(
        pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        &sandbox_id.to_string(),
    )
    .await?
    .and_then(|status| status.observed_payload)
    .is_some_and(|payload| payload.get(key).is_some()))
}

/// The attempt the sandbox's execution holds. The execution stays active
/// through these tests, so a missing active execution is an error rather
/// than `None`.
async fn activation_attempt(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<Uuid>> {
    Ok(
        pplx_space_sandbox_store::k8s_executions::active_execution(pool, sandbox_id, 0)
            .await?
            .ok_or("no active execution")?
            .activation_attempt_id
            .map(|attempt| attempt.as_uuid()),
    )
}

fn with_receipt(
    mut state: PublishedSandboxState,
    kind: &str,
    target_state: &str,
    attempt: Uuid,
    reason_code: &str,
) -> PublishedSandboxState {
    state.transition_receipt = Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
        id: Uuid::now_v7().to_string(),
        kind: kind.to_owned(),
        target_state: target_state.to_owned(),
        execution_generation: 7,
        reason_code: reason_code.to_owned(),
        activation_attempt_id: Some(attempt.to_string()),
    });
    state
}

fn failed_report(sandbox_id: SandboxId, status: &str) -> PublishedSandboxState {
    let mut report = published_sandbox_state(sandbox_id, status);
    report.execution_generation = Some(7);
    report.pod_uid = Some("pod-uid-7".to_owned());
    report.failure_reason = Some("synthetic guest failure".to_owned());
    report
}

/// A `failed` report spelled outside ASCII is unrecognized: it neither moves
/// a `k8s` row to `failed` nor opens a failure episode, though a database
/// collation that lower-cases `İ` to `i` would read it as `failed`. The
/// observed state still records the node's spelling.
#[tokio::test(flavor = "current_thread")]
async fn non_ascii_failed_spelling_is_unrecognized() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let sandbox_id = insert_running(pool, node_id, "started").await?;

    publish(pool, node_id, failed_report(sandbox_id, "FAİLED")).await?;

    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    assert!(!facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?);
    assert_eq!(
        observed_status(pool, sandbox_id).await?.as_deref(),
        Some("FAİLED")
    );
    Ok(())
}

/// A `failed` report spelled outside ASCII closes a failure episode an earlier
/// `failed` report opened, as any other unrecognized status does. A database
/// collation that lower-cases `İ` to `i` would keep it open.
#[tokio::test(flavor = "current_thread")]
async fn non_ascii_failed_spelling_closes_an_open_failure_episode() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;
    let sandbox_id = insert_running(pool, node_id, "started").await?;

    publish(pool, node_id, failed_report(sandbox_id, "failed")).await?;
    assert_eq!(lifecycle(pool, sandbox_id).await?, "failed");
    assert!(facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?);

    publish(pool, node_id, failed_report(sandbox_id, "FAİLED")).await?;

    assert!(!facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?);
    assert_eq!(lifecycle(pool, sandbox_id).await?, "failed");
    assert_eq!(
        observed_status(pool, sandbox_id).await?.as_deref(),
        Some("FAİLED")
    );
    Ok(())
}

/// `mark_published_failed`: an accepted spelling of `failed` moves a
/// `started` `k8s` row to `failed`. The observed state records each spelling
/// as published, trimmed.
#[tokio::test(flavor = "current_thread")]
async fn failed_projection_reads_every_ascii_spelling_of_failed() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("failed") {
        let sandbox_id = insert_running(pool, node_id, "started").await?;
        publish(pool, node_id, failed_report(sandbox_id, &status)).await?;
        let actual = (
            lifecycle(pool, sandbox_id).await?,
            observed_status(pool, sandbox_id).await?,
        );
        let expected = (
            if accepted { "failed" } else { "started" }.to_owned(),
            Some(status.trim().to_owned()),
        );
        if actual != expected {
            mismatches.push(format!("{status:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The failure-episode write: an accepted spelling of `failed` with an
/// execution generation records the episode.
#[tokio::test(flavor = "current_thread")]
async fn failure_episode_records_every_ascii_spelling_of_failed() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("failed") {
        let sandbox_id = insert_running(pool, node_id, "failed").await?;
        publish(pool, node_id, failed_report(sandbox_id, &status)).await?;
        let recorded = facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?;
        if recorded != accepted {
            mismatches.push(format!("{status:?}: recorded {recorded}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The failure-episode clear: once an episode is open, an accepted spelling
/// of `failed` keeps it and any other status clears it.
#[tokio::test(flavor = "current_thread")]
async fn failure_episode_clear_keeps_every_ascii_spelling_of_failed() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("failed") {
        let sandbox_id = insert_running(pool, node_id, "failed").await?;
        publish(pool, node_id, failed_report(sandbox_id, "failed")).await?;
        assert!(facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?);
        publish(pool, node_id, failed_report(sandbox_id, &status)).await?;
        let kept = facet_has(pool, node_id, sandbox_id, SANDBOX_FAILURE_EPISODE_KEY).await?;
        if kept != accepted {
            mismatches.push(format!("{status:?}: kept {kept}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The local suspend handoff: an accepted spelling of `suspended` with a
/// full suspend artifact records the handoff for a `k8s` row.
#[tokio::test(flavor = "current_thread")]
async fn local_suspend_handoff_records_every_ascii_spelling_of_suspended() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("suspended") {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox(pool, sandbox_id, node_id, "started").await?;
        insert_k8s_execution(pool, sandbox_id, 1, "running", None).await?;
        let mut report = published_sandbox_state(sandbox_id, &status);
        report.execution_generation = Some(1);
        report.pod_uid = Some("pod-uid-1".to_owned());
        report.current_local_artifact_id = Some(Uuid::now_v7().to_string());
        report.current_local_artifact_kind =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
        report.current_local_artifact_origin =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
        publish(pool, node_id, report).await?;
        let recorded = facet_has(pool, node_id, sandbox_id, SANDBOX_LOCAL_SUSPEND_KEY).await?;
        if recorded != accepted {
            mismatches.push(format!("{status:?}: recorded {recorded}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `converge_published_restoring_to_started`: an accepted spelling of
/// `started` converges a `restoring` row with a routable execution.
#[tokio::test(flavor = "current_thread")]
async fn restored_convergence_reads_every_ascii_spelling_of_started() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("started") {
        let sandbox_id = insert_running(pool, node_id, "restoring").await?;
        publish(pool, node_id, published_sandbox_state(sandbox_id, &status)).await?;
        let actual = lifecycle(pool, sandbox_id).await?;
        if actual != if accepted { "started" } else { "restoring" } {
            mismatches.push(format!("{status:?}: {actual}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `converge_published_stopped`: an accepted spelling of `stopped` converges
/// a `started` row.
#[tokio::test(flavor = "current_thread")]
async fn stopped_convergence_reads_every_ascii_spelling_of_stopped() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("stopped") {
        let sandbox_id = insert_running(pool, node_id, "started").await?;
        publish(pool, node_id, published_sandbox_state(sandbox_id, &status)).await?;
        let actual = lifecycle(pool, sandbox_id).await?;
        if actual != if accepted { "stopped" } else { "started" } {
            mismatches.push(format!("{status:?}: {actual}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `release_completed_activations`: an activation-completed receipt for
/// `started` whose status is an accepted spelling of `started` releases the
/// attempt and projects `started`. Any other status disagrees with the
/// receipt, which is then ignored.
#[tokio::test(flavor = "current_thread")]
async fn activation_completion_reads_every_ascii_spelling_of_its_target() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("started") {
        let sandbox_id = insert_running(pool, node_id, "stopped").await?;
        let attempt = Uuid::now_v7();
        set_activation_attempt(pool, sandbox_id, attempt, "started").await?;
        let report = with_receipt(
            published_sandbox_state(sandbox_id, &status),
            "activation_completed",
            "started",
            attempt,
            "",
        );
        publish(pool, node_id, report).await?;
        let actual = (
            lifecycle(pool, sandbox_id).await?,
            activation_attempt(pool, sandbox_id).await?,
        );
        let expected = if accepted {
            ("started".to_owned(), None)
        } else {
            ("stopped".to_owned(), Some(attempt))
        };
        if actual != expected {
            mismatches.push(format!("{status:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `select_activation_rollback_candidates`: an activation-rollback receipt
/// for `stopped` whose status is an accepted spelling of `stopped` moves a
/// `starting` row to `stopped`. Any other status disagrees with the receipt,
/// which is then ignored.
#[tokio::test(flavor = "current_thread")]
async fn activation_rollback_reads_every_ascii_spelling_of_its_target() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("stopped") {
        let sandbox_id = insert_running(pool, node_id, "starting").await?;
        let attempt = Uuid::now_v7();
        set_activation_attempt(pool, sandbox_id, attempt, "stopped").await?;
        let report = with_receipt(
            published_sandbox_state(sandbox_id, &status),
            "activation_rollback",
            "stopped",
            attempt,
            SandboxQuarantineReasonCode::ColdActivationInterrupted.as_str(),
        );
        publish(pool, node_id, report).await?;
        let actual = lifecycle(pool, sandbox_id).await?;
        if actual != if accepted { "stopped" } else { "starting" } {
            mismatches.push(format!("{status:?}: {actual}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `recover_pause_failed_from_inventory`: an accepted spelling of `started`
/// or `paused` recovers an sbx-manager pause-failed quarantine to that
/// lifecycle.
#[tokio::test(flavor = "current_thread")]
async fn pause_failed_recovery_reads_every_ascii_spelling_of_a_healthy_state() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for target in ["started", "paused"] {
        for (status, accepted) in ascii_spellings(target) {
            let sandbox_id = insert_running(pool, node_id, "quarantined").await?;
            super::insert_pause_failed_quarantine(pool, sandbox_id, node_id).await?;
            publish(pool, node_id, published_sandbox_state(sandbox_id, &status)).await?;
            let actual = lifecycle(pool, sandbox_id).await?;
            if actual != if accepted { target } else { "quarantined" } {
                mismatches.push(format!("{status:?}: {actual}"));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

async fn seed_k8s_resident_resume_quarantine(
    pool: &PgPool,
    node_id: NodeId,
    execution_state: &str,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
    reason_code: SandboxQuarantineReasonCode,
    evacuation_restore_target: Option<&str>,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_cold_create_placed(pool, sandbox_id, node_id).await?;
    insert_k8s_execution(pool, sandbox_id, 7, execution_state, pod_ip).await?;
    if let Some(uid) = pod_uid {
        sqlx::query(
            "UPDATE sandbox_k8s_executions SET pod_uid = $1 WHERE sandbox_id = $2 AND generation = 7",
        )
        .bind(uid)
        .bind(sandbox_id)
        .execute(pool)
        .await?;
    }
    sqlx::query(
        "UPDATE sandboxes SET lifecycle = 'quarantined', placement = 'on_node' WHERE id = $1",
    )
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    if let Some(target) = evacuation_restore_target {
        sqlx::query("UPDATE sandboxes SET evacuation_restore_target = $2 WHERE id = $1")
            .bind(sandbox_id)
            .bind(target)
            .execute(pool)
            .await?;
    }
    pplx_space_sandbox_quarantine_store::published_quarantine::upsert_states(
        pool,
        node_id,
        SandboxQuarantineNextAction::RequiresOperatorAttention,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "from_lifecycle": "paused",
            "failure_reason": "resume timed out",
            "source": SandboxQuarantineSource::SbxManager.as_str(),
            "reason_code": reason_code.as_str(),
            "quarantine_id": Uuid::now_v7(),
        }]),
    )
    .await?;
    Ok(sandbox_id)
}

/// `recover_resident_resume_failed_from_inventory`: converges only when the
/// owning node publishes `started` for the exact active execution generation
/// and pod UID (reconciling `recovery_failed` -> `running` in the same
/// transaction), and refuses stale generations, pod mismatches, missing
/// evidence, `paused` publications, conflicting evacuation targets, non-running
/// execution states, and unrelated quarantine reasons.
async fn publish_with_resident_resume_recovery(
    pool: &PgPool,
    node_id: NodeId,
    state: PublishedSandboxState,
    enabled: bool,
) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    crate::published_state::publish_sandbox_states_with_census_and_resident_resume_recovery(
        &mut tx,
        node_id,
        &[state],
        pplx_space_sandbox_model::AbandonedRestoreRetirement::Disabled,
        &[],
        enabled,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// `recover_resident_resume_failed_from_inventory`: stays off by default,
/// converges when enabled for matching Kubernetes executions (reconciling
/// `recovery_failed` -> `running`) and Direct route identities with fresh
/// `state_changed_at`, refuses stale/missing timestamps, stale generations,
/// pod mismatches, missing evidence, `paused` publications, conflicting
/// evacuation targets, non-running execution states, unrelated quarantine
/// reasons, and concurrent execution retirement.
#[tokio::test(flavor = "current_thread")]
async fn resident_resume_failed_quarantine_recovers_only_for_matching_running_execution()
-> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let now_secs = time::OffsetDateTime::now_utc().unix_timestamp();
    let fresh_ts = Some(prost_types::Timestamp {
        seconds: now_secs + 60,
        nanos: 0,
    });
    let stale_ts = Some(prost_types::Timestamp {
        seconds: now_secs - 60,
        nanos: 0,
    });

    // 0. Default-off switch leaves the quarantine untouched even with valid fresh evidence.
    let gated_id = seed_k8s_resident_resume_quarantine(
        pool,
        node_id,
        "running",
        Some("pod-uid-7"),
        Some("100.64.0.7"),
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        None,
    )
    .await?;
    let mut gated_state = published_sandbox_state(gated_id, "started");
    gated_state.execution_generation = Some(7);
    gated_state.pod_uid = Some("pod-uid-7".to_string());
    gated_state.state_changed_at = fresh_ts;
    publish(pool, node_id, gated_state).await?;
    assert_eq!(lifecycle(pool, gated_id).await?, "quarantined");

    // 1. Convergence for both `running` and `recovery_failed` active Kubernetes executions.
    for initial_exec_state in ["running", "recovery_failed"] {
        let sandbox_id = seed_k8s_resident_resume_quarantine(
            pool,
            node_id,
            initial_exec_state,
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
        )
        .await?;
        let mut state = published_sandbox_state(sandbox_id, "started");
        state.execution_generation = Some(7);
        state.pod_uid = Some("pod-uid-7".to_string());
        state.state_changed_at = fresh_ts;
        publish_with_resident_resume_recovery(pool, node_id, state, true).await?;

        assert_eq!(
            lifecycle(pool, sandbox_id).await?,
            "started",
            "{initial_exec_state}"
        );
        let exec_state: String = sqlx::query_scalar(
            "SELECT state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 7 AND active",
        )
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(exec_state, "running", "{initial_exec_state}");
        let active_quarantines: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sandbox_quarantine_state WHERE sandbox_id = $1",
        )
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(active_quarantines, 0, "{initial_exec_state}");
    }

    // 2. Refusal cases: all must keep lifecycle `quarantined` and leave quarantine/execution untouched.
    for (
        label,
        exec_state,
        exec_pod_uid,
        exec_pod_ip,
        reason_code,
        evac_target,
        pub_status,
        pub_gen,
        pub_pod_uid,
        pub_ts,
    ) in [
        (
            "delayed pre-quarantine started report",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-7"),
            stale_ts,
        ),
        (
            "missing state_changed_at",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-7"),
            None,
        ),
        (
            "stale generation",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(6),
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "mismatched pod UID",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-other"),
            fresh_ts,
        ),
        (
            "missing generation",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            None,
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "missing pod UID",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            None,
            fresh_ts,
        ),
        (
            "paused publication must not recover",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "paused",
            Some(7),
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "conflicting evacuation restore target",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            Some("started"),
            "started",
            Some(7),
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "execution is suspended",
            "suspended",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "execution missing pod_ip",
            "recovery_failed",
            Some("pod-uid-7"),
            None,
            SandboxQuarantineReasonCode::ResidentResumeFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-7"),
            fresh_ts,
        ),
        (
            "unrelated quarantine reason",
            "running",
            Some("pod-uid-7"),
            Some("100.64.0.7"),
            SandboxQuarantineReasonCode::SuspendSnapshotPublicationFailed,
            None,
            "started",
            Some(7),
            Some("pod-uid-7"),
            fresh_ts,
        ),
    ] {
        let sandbox_id = seed_k8s_resident_resume_quarantine(
            pool,
            node_id,
            exec_state,
            exec_pod_uid,
            exec_pod_ip,
            reason_code,
            evac_target,
        )
        .await?;
        let mut state = published_sandbox_state(sandbox_id, pub_status);
        state.execution_generation = pub_gen;
        state.pod_uid = pub_pod_uid.map(str::to_string);
        state.state_changed_at = pub_ts;
        publish_with_resident_resume_recovery(pool, node_id, state, true).await?;

        assert_eq!(lifecycle(pool, sandbox_id).await?, "quarantined", "{label}");
        let active_quarantines: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sandbox_quarantine_state WHERE sandbox_id = $1",
        )
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(active_quarantines, 1, "{label}");
        let stored_exec_state: String = sqlx::query_scalar(
            "SELECT state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 7 AND active",
        )
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        assert_eq!(stored_exec_state, exec_state, "{label}");
    }

    // 3. Direct substrate without a matching Direct route identity is refused.
    let direct_id = SandboxId::new();
    super::insert_active_sandbox_with_managed_by(pool, direct_id, node_id, "quarantined", "space")
        .await?;
    pplx_space_sandbox_quarantine_store::published_quarantine::upsert_states(
        pool,
        node_id,
        SandboxQuarantineNextAction::RequiresOperatorAttention,
        serde_json::json!([{
            "sandbox_id": direct_id.as_uuid(),
            "from_lifecycle": "resuming",
            "failure_reason": "resume timed out",
            "source": SandboxQuarantineSource::SbxManager.as_str(),
            "reason_code": SandboxQuarantineReasonCode::ResidentResumeFailed.as_str(),
            "quarantine_id": Uuid::now_v7(),
        }]),
    )
    .await?;
    let mut direct_unowned = published_sandbox_state(direct_id, "started");
    direct_unowned.execution_generation = Some(9);
    direct_unowned.state_changed_at = fresh_ts;
    publish_with_resident_resume_recovery(pool, node_id, direct_unowned, true).await?;
    assert_eq!(lifecycle(pool, direct_id).await?, "quarantined");

    // 4. Two-transaction MVCC race: concurrent retirement of the Kubernetes execution
    // between candidate lock and recovery write must refuse quarantine retirement.
    let race_id = seed_k8s_resident_resume_quarantine(
        pool,
        node_id,
        "recovery_failed",
        Some("pod-uid-7"),
        Some("100.64.0.7"),
        SandboxQuarantineReasonCode::ResidentResumeFailed,
        None,
    )
    .await?;
    let fresh_rfc3339 = (time::OffsetDateTime::now_utc() + time::Duration::seconds(60))
        .format(&time::format_description::well_known::Rfc3339)?;
    let mut tx1 = Db::from(pool.clone()).begin().await?;
    let candidates =
        pplx_space_sandbox_store::quarantine_publication::lock_resident_resume_failed_recovery_candidates(
            &mut tx1,
            node_id,
            serde_json::json!([{
                "sandbox_id": race_id.as_uuid(),
                "execution_generation": 7,
                "pod_uid": "pod-uid-7",
                "state_changed_at": fresh_rfc3339,
            }]),
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::ResidentResumeFailed,
        )
        .await?;
    assert_eq!(candidates.len(), 1);
    let candidate = &candidates[0];

    // Concurrent transaction retires the execution row before tx1 locks it.
    sqlx::query(
        "UPDATE sandbox_k8s_executions
            SET active = FALSE, state = 'stopped'
          WHERE sandbox_id = $1 AND generation = 7",
    )
    .bind(race_id)
    .execute(pool)
    .await?;

    let recovered = pplx_space_sandbox_store::ingest::recover_published_resident_resume_failed(
        &mut tx1,
        node_id,
        candidate.id,
        candidate.quarantine_id,
        candidate.managed_by,
        candidate.execution_generation,
        candidate.pod_uid.as_deref(),
        &candidate.state_changed_at,
    )
    .await?;
    assert_eq!(
        recovered,
        pplx_space_sandbox_store::ingest::ResidentResumeRecoveryOutcome::Ineligible,
        "concurrent execution retirement must refuse recovery before any write"
    );
    tx1.rollback().await?;
    assert_eq!(lifecycle(pool, race_id).await?, "quarantined");

    Ok(())
}

/// `select_suspended_projection_candidates`: an accepted spelling of
/// `suspended` with a durable snapshot of the current cycle moves a `started`
/// row to `suspended`.
#[tokio::test(flavor = "current_thread")]
async fn suspended_projection_reads_every_ascii_spelling_of_suspended() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    let mut mismatches = Vec::new();
    for (status, accepted) in ascii_spellings("suspended") {
        // A cold create's `started` row, which records no target node.
        let sandbox_id = SandboxId::new();
        insert_cold_create_placed(pool, sandbox_id, node_id).await?;
        insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        finalize_cold_create_started(pool, sandbox_id, node_id, true).await?;
        insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
        publish(pool, node_id, published_sandbox_state(sandbox_id, &status)).await?;
        let actual = lifecycle(pool, sandbox_id).await?;
        if actual != if accepted { "suspended" } else { "started" } {
            mismatches.push(format!("{status:?}: {actual}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// `release_completed_activations`: completing a `started` or `paused`
/// activation clears a stopped `disk` artifact pin so the cluster row matches
/// the node's cold-boot clear (`action_stamp::stamp_started_after_start`),
/// while preserving `full` suspend pins and `created` materializations.
#[tokio::test(flavor = "current_thread")]
async fn activation_completion_clears_disk_artifact_pin_on_started_or_paused_and_keeps_full_pin()
-> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = ready_node(pool).await?;

    for (initial_lifecycle, target, kind, origin, should_clear) in [
        (
            "stopped",
            "started",
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            true,
        ),
        (
            "stopped",
            "paused",
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            true,
        ),
        (
            "restoring",
            "started",
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            false,
        ),
        (
            "created",
            "created",
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            false,
        ),
    ] {
        let sandbox_id = insert_running(pool, node_id, initial_lifecycle).await?;
        let artifact_id = LocalArtifactId::new();
        let mut tx = Db::from(pool.clone()).begin().await?;
        pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
            &mut tx,
            sandbox_id,
            Some((artifact_id, kind)),
            origin,
        )
        .await?;
        tx.commit().await?;

        let attempt = Uuid::now_v7();
        set_activation_attempt(pool, sandbox_id, attempt, target).await?;
        let report = with_receipt(
            published_sandbox_state(sandbox_id, target),
            "activation_completed",
            target,
            attempt,
            "",
        );
        publish(pool, node_id, report).await?;

        let row = pplx_space_sandbox_store::get(pool, sandbox_id)
            .await?
            .ok_or("no sandbox row")?;
        assert_eq!(
            (
                row.lifecycle.as_str(),
                activation_attempt(pool, sandbox_id).await?
            ),
            (target, None)
        );
        let got = row
            .current_local_artifact_id
            .zip(row.current_local_artifact_kind.as_deref())
            .zip(row.current_local_artifact_origin.as_deref());
        let expected = (!should_clear).then_some(((artifact_id, kind.as_str()), origin.as_str()));
        assert_eq!(got, expected, "target {target} from {initial_lifecycle}");
    }
    Ok(())
}

/// A node-reported observed policy that carries a forward rule is not stored;
/// the sandbox's lifecycle still publishes. A rule-free policy is the control.
#[tokio::test(flavor = "current_thread")]
async fn an_observed_policy_with_forward_rules_is_not_stored() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = ready_node(&db.pool).await?;
    let stored_policy = |sandbox_id: SandboxId| {
        let pool = db.pool.clone();
        async move {
            pplx_space_sandbox_teardown::test_support::facet_status(
                &pool,
                node_id,
                pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
                &format!("sandbox:{}", sandbox_id.as_uuid()),
            )
            .await
            .map(|status| status.and_then(|status| status.observed_payload))
        }
    };
    let observed = |sandbox_id: SandboxId, policy: &pplx_space_net_common::NetworkPolicyV1| {
        PublishedSandboxState {
            observed_network_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(
                policy,
            )),
            observed_network_policy_generation: 1,
            ..published_sandbox_state(sandbox_id, "running")
        }
    };

    let rule_free = insert_running(&db.pool, node_id, "running").await?;
    publish(
        &db.pool,
        node_id,
        observed(
            rule_free,
            &pplx_space_net_common::NetworkPolicyV1::deny_all(),
        ),
    )
    .await?;
    assert!(stored_policy(rule_free).await?.is_some());

    let forwarding: pplx_space_net_common::NetworkPolicyV1 =
        serde_json::from_value(serde_json::json!({
            "version": "v1",
            "tls_interception": "on",
            "egress": {
                "default_action": "deny",
                "allow": [{"domain": "api.example.test"}],
                "forward_rules": [{
                    "rule_id": "r1",
                    "destination": {"exact_host": "api.example.test"},
                    "target": {"host": "proxy.example.net"}
                }]
            }
        }))?;
    let sandbox_id = insert_running(&db.pool, node_id, "running").await?;
    publish(&db.pool, node_id, observed(sandbox_id, &forwarding)).await?;
    assert_eq!(stored_policy(sandbox_id).await?, None);
    assert_eq!(
        observed_status(&db.pool, sandbox_id).await?.as_deref(),
        Some("running")
    );
    Ok(())
}
