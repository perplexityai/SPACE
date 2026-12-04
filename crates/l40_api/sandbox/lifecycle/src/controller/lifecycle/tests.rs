use pplx_space_accounts::NodeId;
use pplx_space_accounts::OrgId;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use pplx_space_node_model::SubstrateKind;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::delete::delete_with_dependents;

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections, raise_sqlstate,
};

use super::*;

use pplx_space_test_env::TestResult;

/// Insert `sandbox_id` as a warm-pool adoption does, `paused` and `on_node`
/// with `active_node_id` as its active and target node, and then, with
/// `stamp`, end that action on it.
///
/// A copy of this lives in `crates/l40_api/api/src/controllers/sandbox/lifecycle/tests.rs`; change both
/// until they move into the sandbox test-fixtures crate.
async fn insert_pooled_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    managed_by: &str,
    active_node_id: Option<NodeId>,
    network_policy_override_json: Option<&serde_json::Value>,
    stamp: Option<ActionStamp>,
) -> TestResult {
    let mut tx = pool.begin().await?;
    sandbox_store::insert_pooled(
        &mut *tx,
        &sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by,
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json,
            egress_profiles: &[],
            activating_client_id: None,
        },
        active_node_id,
    )
    .await?;
    tx.commit().await?;
    if let Some(stamp) = stamp
        && !stamp_action_lifecycle(pool, sandbox_id, stamp).await?
    {
        return Err(format!("the paused row takes {stamp:?}").into());
    }
    Ok(())
}

/// `sandbox_id`'s stored lifecycle; an error when it has no row.
async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("sandbox row exists")?
        .lifecycle)
}

#[test]
fn cluster_delete_miss_reason_classifies_by_substrate_error() {
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Unavailable {
            message: "sandbox is not assigned to an active worker node".into(),
        }),
        "node_unavailable",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Unschedulable {
            message: "sandbox pod is unschedulable: 0/3 nodes are available".into(),
        }),
        "node_unavailable",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Failed {
            message: "node-api delete error".into(),
        }),
        "node_delete_failed",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::RetainedFilesystemOnlyCopy {
            message: "retained filesystem is the only copy".into(),
        }),
        "retained_filesystem_only_copy",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Timeout {
            message: "deadline".into(),
            phase: None,
        }),
        "node_delete_timeout",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Cancelled {
            message: "cancelled".into(),
        }),
        "node_delete_cancelled",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::NotFound {
            message: "absent".into(),
        }),
        "node_already_absent",
    );
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::Conflict {
            message: "conflict".into(),
        }),
        "other",
    );
    // Its own bucket, not `other`: a lost lock race on a control-plane
    // statement is one of the outcomes the `lock_timeout` rollout watches, and
    // `other` is where a newly-added variant silently lands.
    assert_eq!(
        cluster_delete_miss_reason(&SubstrateError::LockContention {
            message: "lost race".into(),
        }),
        "lock_contention",
    );
}

#[test]
fn wake_entry_accepts_recoverable_states_and_rejects_teardown_states() {
    for lifecycle in [
        SandboxLifecycle::Created,
        SandboxLifecycle::Creating,
        SandboxLifecycle::Starting,
        SandboxLifecycle::Started,
        SandboxLifecycle::Restoring,
        SandboxLifecycle::Pausing,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Resuming,
        SandboxLifecycle::Suspending,
        SandboxLifecycle::Suspended,
        SandboxLifecycle::Checkpointing,
    ] {
        assert!(
            post_wake_lifecycle_allows_started_update(lifecycle),
            "{lifecycle} should allow post-wake completion"
        );
    }

    for lifecycle in [
        SandboxLifecycle::Stopping,
        SandboxLifecycle::Stopped,
        SandboxLifecycle::Deleting,
        SandboxLifecycle::Quarantined,
        SandboxLifecycle::Failed,
    ] {
        assert!(
            !post_wake_lifecycle_allows_started_update(lifecycle),
            "{lifecycle} should reject post-wake completion"
        );
    }

    for lifecycle in pplx_space_sandbox_store::StoredSandboxLifecycle::tombstones_as_str() {
        assert!(
            !wake_lifecycle_allows_started_update(lifecycle),
            "{lifecycle} should reject wake before substrate work"
        );
    }
}

/// Admission refusals at request entry and those the substrate charges later
/// share one constructor, [`ActivationRejectionKind::controller_error`], which
/// marks them as admission refusals. Only a rate-limited refusal carries the
/// backpressure cause the async dispatcher re-queues behind; an empty cluster,
/// a cluster with no free slot and a client at its live cap keep their
/// bounded retry, and only the slot refusal is a 503.
#[test]
fn admission_refusals_keep_their_dispatcher_retry_causes() {
    use crate::substrate::ActivationRejectionKind;
    use axum::http::StatusCode;

    let kinds = [
        (
            ActivationRejectionKind::RateLimited,
            StatusCode::TOO_MANY_REQUESTS,
            Some(ControllerRetryAfterCause::ClusterActivationAdmission),
        ),
        (
            ActivationRejectionKind::EmptyCluster,
            StatusCode::TOO_MANY_REQUESTS,
            None,
        ),
        (
            ActivationRejectionKind::NoFreeSlot,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
        ),
        (
            ActivationRejectionKind::UnscheduledPodBacklog,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
        ),
        (
            ActivationRejectionKind::LiveCap,
            StatusCode::TOO_MANY_REQUESTS,
            None,
        ),
    ];
    for (kind, status, cause) in kinds {
        let cases = [
            (
                "request entry",
                kind.controller_error("refused".into(), Some(Duration::from_secs(1))),
                Some(Duration::from_secs(1)),
            ),
            (
                "substrate charge",
                ControllerError::from(SubstrateError::AdmissionRejected {
                    message: "refused".into(),
                    retry_after: None,
                    kind,
                    live_cap: false,
                }),
                None,
            ),
        ];
        for (case, error, retry_after_header) in cases {
            assert_eq!(error.status(), status, "{kind:?}, {case}");
            assert_eq!(
                error.retry_after_header(),
                retry_after_header,
                "{kind:?}, {case}"
            );
            assert_eq!(error.retry_after(), None, "{kind:?}, {case}");
            assert_eq!(error.retry_after_cause(), cause, "{kind:?}, {case}");
            assert_eq!(error.activation_rejection(), Some(kind), "{kind:?}, {case}");
            assert!(error.is_cluster_admission_rejection(), "{kind:?}, {case}");
        }
    }
    // A 429 from anything else, such as a per-client limiter, is not one.
    assert!(
        !ControllerError::rate_limited("client concurrency limit").is_cluster_admission_rejection()
    );
}

#[test]
fn protected_node_delete_defers_control_plane_delete() {
    assert!(cluster_delete_must_defer_control_plane(
        &SubstrateError::SuspendInFlight {
            message: "suspend publication pending".into(),
        }
    ));
    assert!(cluster_delete_must_defer_control_plane(
        &SubstrateError::RetainedFilesystemOnlyCopy {
            message: "retained filesystem is the only copy".into(),
        }
    ));
    assert!(!cluster_delete_must_defer_control_plane(
        &SubstrateError::Unavailable {
            message: "node is unreachable".into(),
        }
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_sandbox_db_delete_removes_live_sandbox() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();

    register_node(
        &db.pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("192.0.2.111"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: None,
            stamp_heartbeat: false,
        },
    )
    .await?;

    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        Some(node_id),
        Some(&serde_json::to_value(NetworkPolicyV1::default())?),
        Some(ActionStamp::Resume),
    )
    .await?;

    let mut tx = db.pool.begin().await?;
    delete_with_dependents(&mut *tx, sandbox_id).await?;
    tx.commit().await?;

    let row = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .map(|record| record.id);

    assert_eq!(row, None);
    Ok(())
}

/// Invalid activation options must be rejected before admission and before
/// the requested event: the malformed request returns a 400 (not the
/// admission 429) — proving validation ran first — and emits no orphaned
/// `start_requested` event, so no token is spent on a request that can't run.
#[tokio::test(flavor = "current_thread")]
async fn delete_fork_guard_persists_delete_intent_before_runtime_teardown() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        None,
        Some(ActionStamp::Resume),
    )
    .await?;

    begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id).await?;

    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "deleting");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deferred_delete_restores_the_previous_lifecycle() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(&db.pool, sandbox_id, "space", None, None, None).await?;

    let previous = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id).await?;
    restore_lifecycle_after_failed_delete(
        &Db::from(db.pool.clone()),
        sandbox_id,
        previous.expect("persisted sandbox has a previous lifecycle"),
    )
    .await?;

    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "paused");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_failure_restores_the_previous_lifecycle() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(&db.pool, sandbox_id, "space", None, None, None).await?;

    let previous = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id).await?;
    restore_lifecycle_after_failed_finalize_delete(
        &Db::from(db.pool.clone()),
        sandbox_id,
        previous,
    )
    .await?;

    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "paused");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_failure_accepts_an_already_deleted_row() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;

    restore_lifecycle_after_failed_finalize_delete(
        &Db::from(db.pool.clone()),
        SandboxId::new(),
        Some(SandboxLifecycle::Paused),
    )
    .await?;

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_fork_guard_allows_observed_only_cleanup_without_a_sandbox_row() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;

    let previous =
        begin_delete_against_active_fork(&Db::from(db.pool.clone()), SandboxId::new()).await?;

    assert_eq!(previous, None);
    Ok(())
}

/// With a `lock_timeout` on the application role, the finalize transaction's
/// two lock acquisitions — the fork-source advisory lock and the sandbox row
/// `FOR UPDATE` — abort with `55P03` where they previously blocked until the
/// peer committed. The retry loop exists for exactly that: a bounded wait is
/// not a refusal. Before the bound, `55P03` could only reach this predicate
/// from a `NOWAIT` acquisition, which the finalize path does not use, so the
/// omission was invisible.
#[tokio::test(flavor = "current_thread")]
async fn finalize_delete_retries_bounded_lock_waits() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;

    for sqlstate in ["55P03", "40001", "40P01"] {
        let error = raise_sqlstate(&db.pool, sqlstate).await;
        assert!(
            is_retryable_finalize_sandbox_db_delete_error(&DbError::from(error)),
            "{sqlstate} must be retryable"
        );
    }

    // A unique violation is a real conflict: retrying reproduces it, and
    // burning the retry budget on it only delays the caller's error.
    let unique_violation = raise_sqlstate(&db.pool, "23505").await;
    assert!(!is_retryable_finalize_sandbox_db_delete_error(
        &DbError::from(unique_violation)
    ));
    Ok(())
}

/// The delete guard runs before any runtime teardown, so a contention abort
/// leaves nothing half-done and the caller can just retry. It has no retry
/// loop of its own, so the disposition has to be in the status code: a 503,
/// not the 500 every other guard failure maps to. Exercises the guard
/// end-to-end rather than `db_contention_error` in isolation, so a call site
/// that reverts to `internal_error` fails here.
#[tokio::test(flavor = "current_thread")]
async fn delete_guard_contention_is_retryable_not_internal() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        None,
        Some(ActionStamp::Resume),
    )
    .await?;

    // Inject the abort at the guard's delete-intent UPDATE. A real
    // `lock_timeout` expiry raises the same SQLSTATE from the same statement;
    // the trigger just makes it deterministic without a second connection
    // racing for the row.
    sqlx::query(sql!(
        "CREATE FUNCTION fail_delete_intent_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION USING
                 ERRCODE = '55P03',
                 MESSAGE = 'injected delete-intent lock timeout';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_delete_intent_for_test
         BEFORE UPDATE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_delete_intent_for_test()"
    ))
    .execute(&db.pool)
    .await?;

    let error = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id)
        .await
        .expect_err("an injected lock timeout must fail the guard");
    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);

    // The sandbox keeps its lifecycle: the guard's transaction rolled back, so
    // a retry sees the same starting state rather than a row stranded in
    // `deleting`.
    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    Ok(())
}
