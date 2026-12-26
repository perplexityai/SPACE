use pplx_space_accounts::NodeId;
use pplx_space_accounts::OrgId;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use pplx_space_node_model::SubstrateKind;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate, stamp_action_lifecycle};
use pplx_space_sandbox_store::delete::delete_with_dependents;

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections, raise_sqlstate,
};

use super::*;
use crate::public_operations::{
    ApiProduct, ClaimedPublicOperation, CreateClaimedPublicOperationResult, CreatePublicOperation,
    PublicOperationStore,
};
use crate::public_sandbox_operations::{
    DeleteIfIdle, SandboxLifecycleOperationExecutor, SandboxLifecycleOperationPayload,
};
use pplx_space_public_api::{
    OperationKind, OperationState, OperationTargetType, PublicErrorCode, PublicSandboxId,
    SandboxLifecycleAction,
};

use pplx_space_test_env::TestResult;

#[cfg(feature = "kubernetes")]
mod kubernetes;

/// Insert `sandbox_id` as a warm-pool adoption does, `paused` and `on_node`
/// with `active_node_id` as its active and target node, and then, with
/// `stamp`, end that action on it.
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

/// Insert `sandbox_id` as a Direct create does, `creating` and unplaced
/// with the default network policy override, and finish the create as
/// `created`, the lifecycle a substrate reports for a sandbox it made but
/// did not start.
async fn insert_created_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let network_policy = serde_json::to_value(NetworkPolicyV1::default())?;
    sandbox_store::insert_unplaced(
        pool,
        &sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !sandbox_store::create::finalize_created(
        pool, sandbox_id, "created", "unplaced", None, true, None,
    )
    .await?
    {
        return Err("the creating row takes the create's finalize".into());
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
    use crate::controllers::substrate::ActivationRejectionKind;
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

/// Captures sandbox events (`event_stream = "space.sandbox"`) emitted on the
/// current thread, keyed by `event_type`, so a test can assert which
/// lifecycle events a controller call did (or did not) emit.
#[derive(Clone, Default)]
struct SandboxEventCapture {
    types: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl<S> tracing_subscriber::Layer<S> for SandboxEventCapture
where
    S: tracing::Subscriber,
{
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = pplx_space_observability::test_capture::RecordingVisitor::default();
        event.record(&mut visitor);
        let fields = visitor.into_fields();
        if pplx_space_observability::test_capture::field_value(&fields, "event_stream")
            == Some("space.sandbox")
            && let Some(event_type) =
                pplx_space_observability::test_capture::field_value(&fields, "event_type")
        {
            self.types.lock().unwrap().push(event_type.to_string());
        }
    }
}

/// A rejected cluster activation must not leave an orphaned `*_requested`
/// sandbox event behind. The async operation dispatcher re-drives the
/// action on every requeue, so a `start_requested` emitted *before* the
/// admission gate — with no terminal `start_completed`/`start_failed` —
/// repeats on each backpressured retry and corrupts the event timeline.
/// Admission has to gate before the requested event is emitted.
#[tokio::test(flavor = "current_thread")]
async fn rejected_activation_emits_no_orphaned_requested_event() -> TestResult {
    use tracing_subscriber::layer::SubscriberExt as _;

    // Empty node inventory → the direct substrate reports zero eligible
    // start nodes → cluster admission rejects the Start with empty_cluster
    // before any runtime work.
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_created_sandbox(&db.pool, sandbox_id).await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    // Direct is only a placeholder capacity source: it reports zero eligible nodes,
    // as a synced, empty Kubernetes node cache would.
    let make_substrate = || {
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )
    };
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::test_support::enabled_config(),
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);

    let capture = SandboxEventCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let guard = tracing::subscriber::set_default(subscriber);
    let result = controller
        .action(
            &Db::from(db.pool.clone()),
            sandbox_id,
            Some(&sandbox),
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("start"),
            SandboxAction::Start,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await;
    drop(guard);

    assert!(
        result.is_err(),
        "an empty cluster must reject the start activation",
    );
    let emitted = capture.types.lock().unwrap().clone();
    assert!(
        !emitted
            .iter()
            .any(|event_type| event_type == "start_requested"),
        "a rejected activation must not emit an orphaned start_requested event; saw {emitted:?}",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_start_restore_spends_deferred_admission_at_entry() -> TestResult {
    // Arrange.
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let network_policy = serde_json::to_value(NetworkPolicyV1::default())?;
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        Some(&network_policy),
        Some(ActionStamp::Suspend),
    )
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let make_substrate = || {
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )
    };
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::test_support::enabled_config(),
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);

    // Act.
    let error = controller
        .action(
            &Db::from(db.pool.clone()),
            sandbox_id,
            Some(&sandbox),
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("start"),
            SandboxAction::Start,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("direct restore-shaped Start must pay admission");

    // Assert.
    assert_eq!(error.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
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

    begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None).await?;

    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "deleting");
    Ok(())
}

async fn queue_unguarded_lifecycle_operation(
    pool: &PgPool,
    id: SandboxId,
    action: SandboxLifecycleAction,
) -> TestResult {
    let sandbox_id = PublicSandboxId::from(id);
    PublicOperationStore::new(pool.clone())
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: action.operation_kind(),
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id.to_string()),
            payload_json: SandboxLifecycleOperationPayload {
                sandbox_id,
                action,
                rollback: None,
                wake_activity: None,
                delete_if_idle: None,
            }
            .into_json(),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    Ok(())
}

fn access_idle_policy(stages: &str) -> pplx_space_auto_lifecycle::AutoLifecyclePolicy {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId::AccessIdle, AutoLifecyclePolicy,
        AutoLifecycleStageChain,
    };
    AutoLifecyclePolicy {
        condition_sets: [(AccessIdle, AutoLifecycleConditionSet::access_idle())].into(),
        stages: stages
            .parse::<AutoLifecycleStageChain>()
            .expect("stage chain")
            .into_condition_stages(AccessIdle),
        ..AutoLifecyclePolicy::default()
    }
}

async fn observe_guarded_delete(
    pool: &PgPool,
    managed_by: &str,
    queued_wake: bool,
) -> TestResult<(SandboxId, ClaimedPublicOperation)> {
    let id = SandboxId::new();
    insert_pooled_sandbox(pool, id, managed_by, None, None, Some(ActionStamp::Suspend)).await?;
    sandbox_store::set_auto_lifecycle_policy(
        pool,
        id,
        &access_idle_policy("suspend@1m,delete@30m"),
    )
    .await?;
    let idle_since: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = '2025-01-01T00:00:00Z'
         WHERE id = $1 RETURNING lifecycle_changed_at"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    let sandbox_id = PublicSandboxId::from(id);
    let store = PublicOperationStore::new(pool.clone());
    if queued_wake {
        queue_unguarded_lifecycle_operation(pool, id, SandboxLifecycleAction::Wake).await?;
    }
    let CreateClaimedPublicOperationResult::Claimed { operation, .. } = store
        .create_claimed_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::DeleteSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id.to_string()),
            payload_json: SandboxLifecycleOperationPayload {
                sandbox_id,
                action: SandboxLifecycleAction::Delete,
                rollback: None,
                wake_activity: None,
                delete_if_idle: Some(DeleteIfIdle { idle_since }),
            }
            .into_json(),
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        panic!("expected a fresh delete claim");
    };
    Ok((id, operation))
}

#[tokio::test]
async fn guarded_delete_refuses_an_ineligible_suspension() -> TestResult {
    let fixture = pg_test_db_with_max_connections(3).await?;
    let pool = &fixture.pool;
    let executor = SandboxLifecycleOperationExecutor::new(
        pool.clone(),
        SandboxController::new(crate::test_support::direct_substrate(pool)),
    );
    for (managed_by, change) in [
        ("k8s", "re-suspended"),
        ("k8s", "active execution"),
        ("k8s", "queued wake"),
        ("k8s", "queued delete"),
        ("k8s", "delete stage removed"),
        ("k8s", "delete stage pushed out"),
        ("space", "direct"),
    ] {
        let (id, operation) =
            observe_guarded_delete(pool, managed_by, change == "queued wake").await?;
        let expected = match change {
            "re-suspended" => {
                assert!(
                    stamp_action_lifecycle(
                        pool,
                        id,
                        ActionStamp::Start(StartSubstrate::LeavesSuspended)
                    )
                    .await?
                );
                assert!(stamp_action_lifecycle(pool, id, ActionStamp::Suspend).await?);
                "suspended"
            }
            "active execution" => {
                let mut tx = Db::from(pool.clone()).begin().await?;
                lock_delete_precondition(&mut tx, id)
                    .await?
                    .expect("sandbox");
                let generation =
                    sandbox_store::k8s_executions::claim::mint_generation(&mut tx, id).await?;
                assert!(
                    sandbox_store::k8s_executions::claim::insert_creating_claim(
                        &mut tx,
                        id,
                        generation,
                        "guarded-delete-active-pod",
                        "space",
                    )
                    .await?
                    .is_some()
                );
                tx.commit().await?;
                "suspended"
            }
            "delete stage removed" | "delete stage pushed out" => {
                let stages = if change == "delete stage removed" {
                    "suspend@1m"
                } else {
                    "suspend@1m,delete@100000d"
                };
                sandbox_store::set_auto_lifecycle_policy(pool, id, &access_idle_policy(stages))
                    .await?;
                "suspended"
            }
            "queued delete" => {
                queue_unguarded_lifecycle_operation(pool, id, SandboxLifecycleAction::Delete)
                    .await?;
                begin_delete_against_active_fork(&Db::from(pool.clone()), id, None).await?;
                "deleting"
            }
            _ => "suspended",
        };
        let result = executor.execute(&operation).await;
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::FailedPrecondition),
            "{change}: {result:?}"
        );
        assert_eq!(lifecycle_of(pool, id).await?, expected, "{change}");
    }
    Ok(())
}

#[tokio::test]
async fn guarded_delete_continues_a_committed_mark_and_succeeds_when_missing() -> TestResult {
    let fixture = pg_test_db_with_max_connections(3).await?;
    let pool = &fixture.pool;
    let (id, operation) = observe_guarded_delete(pool, "k8s", false).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        pool.clone(),
        SandboxController::new(crate::test_support::direct_substrate(pool)),
    );
    fail_finalize_with_contention(pool).await?;
    let failed = executor.execute(&operation).await;
    assert_ne!(failed.state, OperationState::Succeeded, "{failed:?}");
    assert_eq!(lifecycle_of(pool, id).await?, "deleting");
    sqlx::query(sql!(
        "DROP TRIGGER fail_finalize_with_contention_for_test ON sandboxes"
    ))
    .execute(pool)
    .await?;
    queue_unguarded_lifecycle_operation(pool, id, SandboxLifecycleAction::Wake).await?;
    for _ in 0..2 {
        let result = executor.execute(&operation).await;
        assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
        assert!(sandbox_store::get(pool, id).await?.is_none());
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deferred_delete_restores_the_previous_lifecycle() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(&db.pool, sandbox_id, "space", None, None, None).await?;
    let before = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?
        .lifecycle_changed_at;

    let previous =
        begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None).await?;
    restore_lifecycle_after_failed_delete(
        &Db::from(db.pool.clone()),
        sandbox_id,
        previous.expect("persisted sandbox has a previous lifecycle"),
    )
    .await?;

    let lifecycle = lifecycle_of(&db.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "paused");
    let after = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?
        .lifecycle_changed_at;
    assert_eq!(after, before);
    Ok(())
}

/// Two deletes that overlap and both fail leave the lifecycle from before the
/// first, whichever fails last, and never a row stuck in `deleting`. The
/// second read `deleting` as its previous lifecycle, so its own undo changes
/// nothing, and reports that the row moved when the first got there before it.
/// The stamp stays new: the first delete's mark is gone, so it can't vouch for
/// what happened since.
#[rstest::rstest]
#[case::the_first_fails_first(true)]
#[case::the_second_fails_first(false)]
#[tokio::test(flavor = "current_thread")]
async fn overlapping_failed_deletes_restore_the_lifecycle_with_a_new_stamp(
    #[case] first_fails_first: bool,
) -> TestResult {
    let test_db = pg_test_db_with_max_connections(3).await?;
    let db = Db::from(test_db.pool.clone());
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(&test_db.pool, sandbox_id, "space", None, None, None).await?;

    let first = begin_delete_against_active_fork(&db, sandbox_id, None)
        .await?
        .ok_or("the sandbox is missing")?;
    let second = begin_delete_against_active_fork(&db, sandbox_id, None)
        .await?
        .ok_or("the sandbox is missing")?;
    let second_marked_at = second
        .mark
        .as_ref()
        .ok_or("the second delete left no mark")?
        .marked_at;
    assert_eq!(first.lifecycle, SandboxLifecycle::Paused);
    assert_eq!(second.lifecycle, SandboxLifecycle::Deleting);

    if first_fails_first {
        restore_lifecycle_after_failed_delete(&db, sandbox_id, first).await?;
        let error = restore_lifecycle_after_failed_delete(&db, sandbox_id, second)
            .await
            .err()
            .ok_or("the second undo found the row still deleting")?;
        assert!(error.to_string().contains("lifecycle changed"), "{error:?}");
    } else {
        restore_lifecycle_after_failed_delete(&db, sandbox_id, second).await?;
        assert_eq!(lifecycle_of(&test_db.pool, sandbox_id).await?, "deleting");
        restore_lifecycle_after_failed_delete(&db, sandbox_id, first).await?;
    }

    let after = sandbox_store::get(&test_db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?;
    assert_eq!(after.lifecycle, "paused");
    assert!(after.lifecycle_changed_at > second_marked_at);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_failure_restores_the_previous_lifecycle_with_a_new_stamp() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(&db.pool, sandbox_id, "space", None, None, None).await?;
    let before = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?;

    let previous =
        begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None).await?;
    restore_lifecycle_after_failed_finalize_delete(
        &Db::from(db.pool.clone()),
        sandbox_id,
        previous,
    )
    .await?;

    let after = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?;
    assert_eq!(after.lifecycle, "paused");
    assert!(after.lifecycle_changed_at > before.lifecycle_changed_at);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_failure_accepts_an_already_deleted_row() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;

    restore_lifecycle_after_failed_finalize_delete(
        &Db::from(db.pool.clone()),
        SandboxId::new(),
        Some(PreDelete {
            lifecycle: SandboxLifecycle::Paused,
            mark: None,
        }),
    )
    .await?;

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_fork_guard_allows_observed_only_cleanup_without_a_sandbox_row() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;

    let previous =
        begin_delete_against_active_fork(&Db::from(db.pool.clone()), SandboxId::new(), None)
            .await?;

    assert_eq!(previous, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn persisted_delete_intent_denies_later_fork_admission() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let org_id = SEED_ORG_ID;
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        None,
        Some(ActionStamp::Resume),
    )
    .await?;

    begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None).await?;

    let source_sandbox_id = sandbox_id;
    let request = crate::fork_operations::ForkRequest::from_wire(Some(300), Some(1))?;
    let key = pplx_space_guest_process::IdempotencyKey::parse("fork-after-delete-intent")?;
    let store = crate::public_operations::PublicOperationStore::new(db.pool.clone());
    let admission = crate::fork_operations::begin_fork_operation_admission(
        &store,
        OrgId::from_uuid(org_id),
        source_sandbox_id,
        &request,
        None,
        &key,
        &Default::default(),
    )
    .await?;
    let outcome = crate::fork_operations::admit_locked_fork_operation(
        admission,
        crate::fork_operations::AdmitForkOperation {
            egress_profile_additions: &Default::default(),
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            source_sandbox_id,
            request,
            ecw_host_domain: "e2b.example.test",
            hard_deadline: std::time::Duration::from_secs(240),
            federated_owner: None,
            federated_service_grant: None,
            idempotency_key: &key,
            client_id: &pplx_space_accounts::ClientId::unknown(),
        },
    )
    .await?;
    assert_eq!(
        outcome,
        crate::public_operations::CreatePublicOperationResult::AdmissionDenied
    );
    Ok(())
}

/// Create `sandbox_id` as the row a memory drop seals, and seal it: a
/// Kubernetes sandbox suspended off a node that's gone
/// ([`crate::test_support::seed_suspended_off_a_gone_node`]), the ready full
/// snapshot of its pinned artifact that the suspend's upload registers, then
/// the drop's seal (`memory_drop::seal`), which takes the row's restore lease
/// for a minute and leaves it `suspended`.
async fn seal_for_a_memory_drop(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};

    let artifact_id = LocalArtifactId::new();
    crate::test_support::seed_suspended_off_a_gone_node(
        pool,
        sandbox_id,
        pplx_space_accounts::UserId::from_uuid(SEED_USER_ID),
        OrgId::from_uuid(SEED_ORG_ID),
        artifact_id,
    )
    .await?;
    let snapshot_id = SnapshotId::new();
    crate::test_support::insert_snapshot(
        pool,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(&format!(
                "s3://test-bucket/{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(artifact_id),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    pplx_space_sandbox_store::memory_drop::seal(
        &mut *pool.acquire().await?,
        sandbox_id,
        uuid::Uuid::now_v7(),
        std::time::Duration::from_secs(60),
    )
    .await?
    .ok_or("the drop seals the row")?;
    Ok(())
}

/// Fork admission refuses a source a memory drop holds sealed with a
/// retryable error, and queues nothing, so the drop's commit can't find a
/// fork it would have to give up for.
#[tokio::test(flavor = "current_thread")]
async fn fork_admission_refuses_a_source_a_memory_drop_holds_sealed() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let org_id = SEED_ORG_ID;
    seal_for_a_memory_drop(&db.pool, sandbox_id).await?;

    let request = crate::fork_operations::ForkRequest::from_wire(Some(300), Some(1))?;
    let key = pplx_space_guest_process::IdempotencyKey::parse("fork-of-a-sealed-source")?;
    let store = crate::public_operations::PublicOperationStore::new(db.pool.clone());
    let admission = crate::fork_operations::begin_fork_operation_admission(
        &store,
        OrgId::from_uuid(org_id),
        sandbox_id,
        &request,
        None,
        &key,
        &Default::default(),
    )
    .await?;
    let outcome = crate::fork_operations::admit_locked_fork_operation(
        admission,
        crate::fork_operations::AdmitForkOperation {
            egress_profile_additions: &Default::default(),
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            source_sandbox_id: sandbox_id,
            request,
            ecw_host_domain: "e2b.example.test",
            hard_deadline: std::time::Duration::from_secs(240),
            federated_owner: None,
            federated_service_grant: None,
            idempotency_key: &key,
            client_id: &pplx_space_accounts::ClientId::unknown(),
        },
    )
    .await;
    assert!(
        matches!(
            outcome,
            Err(crate::fork_operations::AdmitForkOperationError::SourceMemoryDropInProgress)
        ),
        "{outcome:?}"
    );
    let queued: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM public_operations WHERE kind = 'fork_sandbox'"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_activation_options_reject_before_admission_and_requested_event() -> TestResult {
    use tracing_subscriber::layer::SubscriberExt as _;

    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_created_sandbox(&db.pool, sandbox_id).await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    // Admission that would reject (empty cluster) — the invalid request must
    // still fail with a 400 before this ever runs.
    // Direct is only a placeholder capacity source: it reports zero eligible nodes,
    // as a synced, empty Kubernetes node cache would.
    let make_substrate = || {
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )
    };
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::test_support::enabled_config(),
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);

    let capture = SandboxEventCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let guard = tracing::subscriber::set_default(subscriber);
    let result = controller
        .action(
            &Db::from(db.pool.clone()),
            sandbox_id,
            Some(&sandbox),
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("start"),
            SandboxAction::Start,
            Some(crate::models::SandboxActivationRequest {
                blocking: None,
                ready_timeout_secs: Some(0),
            }),
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await;
    drop(guard);

    let err = result.expect_err("ready_timeout_secs=0 must be rejected");
    assert_eq!(
        err.status(),
        axum::http::StatusCode::BAD_REQUEST,
        "invalid options must fail validation (400), not admission (429)",
    );
    let emitted = capture.types.lock().unwrap().clone();
    assert!(
        !emitted
            .iter()
            .any(|event_type| event_type == "start_requested"),
        "an invalid request must not emit an orphaned start_requested event; saw {emitted:?}",
    );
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

    let error = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None)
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

/// Exhausting the finalize retry budget is still contention, not a permanent
/// failure.
///
/// The retry loop treats `55P03` as retryable, but the exit *after* four failed
/// attempts converted the error to a flat 500 — so a caller that hit sustained
/// contention (a peer holding the row longer than four bounded waits) was told
/// the delete was unrecoverable, while the identical race resolved on attempt
/// three returned a retryable 503.
///
/// Drives `delete_control_plane` rather than re-deriving the disposition from
/// `db_contention_error`: an earlier version of this test asserted the helper's
/// answer directly, which stayed green when the production `match` arm was
/// reverted to `ControllerError::internal`. Injected via a trigger so all four
/// attempts fail deterministically; a real lock would have to be held across
/// the whole backoff to reproduce it.
#[tokio::test(flavor = "current_thread")]
async fn exhausting_the_finalize_retry_budget_stays_retryable() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        None,
        Some(ActionStamp::Stop),
    )
    .await?;

    fail_finalize_with_contention(&db.pool).await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let make_substrate = || {
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )
    };
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            enabled: false,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);
    let error = controller
        .delete_control_plane(&Db::from(db.pool.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("every finalize attempt must fail");

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "an exhausted retry budget is not a 500"
    );
    assert!(
        error.is_lock_contention(),
        "the exhausted error must keep its contention identity so the public \
         and ECW translators do not re-label it as a fleet condition"
    );
    Ok(())
}

async fn fail_finalize_with_contention(pool: &PgPool) -> TestResult {
    sqlx::query(sql!(
        "CREATE FUNCTION fail_finalize_with_contention_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION USING
                 ERRCODE = '55P03',
                 MESSAGE = 'injected sustained finalize contention';
         END;
         $$"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_finalize_with_contention_for_test
         BEFORE DELETE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_finalize_with_contention_for_test()"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// The delete pre-flight's `55P03` is retryable, not an unrecoverable delete.
///
/// `pplx_space_snapshot_store::upload::in_flight_idle_for` is the first
/// database statement `delete_control_plane` runs, and it is a plain `SELECT`
/// on `snapshots` — so under the role-level `lock_timeout` it aborts with
/// `55P03` whenever DDL holds `ACCESS EXCLUSIVE` on that table. It answered a
/// flat 500, telling the caller the delete had failed for good before
/// anything at all had been written; nothing had, so the identical retry
/// succeeds.
///
/// Drives `delete_control_plane` rather than asserting `db_contention_error`'s
/// answer, for the reason recorded on
/// `exhausting_the_finalize_retry_budget_stays_retryable`: a helper-level
/// assertion stays green when the production arm is reverted to
/// `ControllerError::internal`. The contention is a real held lock rather than
/// an injected `RAISE`, because a `SELECT` has no trigger to hang one on — so
/// the pre-check is handed a pool whose sessions carry the role-level bound.
#[tokio::test(flavor = "current_thread")]
async fn a_contended_delete_precheck_stays_retryable() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "space",
        None,
        None,
        Some(ActionStamp::Stop),
    )
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    // The role-level `lock_timeout`, applied here per session so the
    // pre-check aborts instead of blocking until the lock is released.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "250ms")]),
        )
        .await?;

    // `ACCESS EXCLUSIVE` is what DDL on `snapshots` takes; it conflicts with
    // the pre-check's `ACCESS SHARE`, so the `SELECT` blocks and then aborts.
    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE snapshots IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;

    let controller = SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(bounded.clone()),
    ));
    let error = controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("the pre-check cannot read snapshots while DDL holds the table");

    blocker.rollback().await?;

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a pre-flight that wrote nothing is retryable, not an internal failure"
    );
    assert!(
        error.is_lock_contention(),
        "the error must carry the contention identity: `translate::controller_error` \
         reads it to answer the ECW `DELETE` with `lock_contention` rather than a \
         fleet 503, and the status alone would pass whether the arm classified or \
         just happened to answer 503"
    );

    // The retry the 503 advertises has to actually get somewhere: with the lock
    // released, the identical call must clear the pre-check. Asserted as "not
    // contention" rather than `Ok` because this fixture has no substrate to
    // complete the delete against — what is being proved is that the abort was
    // transient, which a status assertion alone cannot show.
    let retried = controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await;
    if let Err(error) = &retried {
        assert!(
            !error.is_lock_contention(),
            "the pre-check must clear once the lock is released; still contended: {error}"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn resume_uses_resolved_runtime_without_async_observation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    for (generation, supported) in [(Some(1), true), (None, true), (Some(1), false)] {
        let id = SandboxId::new();
        let node = NodeId::new();
        let builder = pplx_space_node_api_sim::SimWorkerHarness::builder(node.to_string())
            .with_internal_api();
        let worker = if supported {
            builder
        } else {
            builder.without_activation_policy_support()
        }
        .start()
        .await?;
        register_node(
            &db.pool,
            node,
            &RegistryNodeWrite {
                address: Some("127.0.0.1"),
                role: NodeRole::Worker,
                managed_by: SubstrateKind::Space,
                state: Some("ready"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        pplx_space_direct_store::nodes::register(
            &db.pool,
            node,
            &pplx_space_direct_store::nodes::NodeDirectWrite {
                name: None,
                node_api_endpoint: worker.endpoint(),
                metadata: &serde_json::json!({}),
            },
        )
        .await?;
        insert_pooled_sandbox(&db.pool, id, "space", Some(node), None, None).await?;
        let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
            id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        );
        record.status = "paused".into();
        record.execution_generation = generation;
        worker.state().insert_new(record).await?;
        let controller =
            SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
                crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
            ));
        let mut client = controller
            .substrate()
            .runtime_client(
                id,
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await?;
        let request = controller
            .lifecycle
            .resume_request_with_current_policy(
                &Db::from(db.pool.clone()),
                id,
                &mut client,
                crate::controllers::substrate::ActivationOptions {
                    blocking: true,
                    ready_timeout: std::time::Duration::from_secs(5),
                },
            )
            .await;
        if !supported {
            assert_eq!(
                request.unwrap_err().status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "paused");
            continue;
        }
        let request = request?;
        assert_eq!(request.expected_execution_generation, generation);
        client.resume_sandbox(request).await?;
        assert_eq!(worker.state().get(&id.to_string()).await?.status, "running");
    }
    Ok(())
}

/// A memory drop seals a `suspended` row with its restore lease while it
/// copies. Deleting the row then would move its lifecycle out from under the
/// copy, so the delete refuses with a retryable 503 and writes nothing; once
/// the seal is gone, the same delete goes through.
#[tokio::test(flavor = "current_thread")]
async fn delete_of_a_row_a_memory_drop_holds_sealed_is_retryable() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    seal_for_a_memory_drop(&db.pool, sandbox_id).await?;

    let error = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None)
        .await
        .expect_err("a sealed row refuses the delete");
    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(lifecycle, "suspended");

    pplx_space_sandbox_test_fixtures::aged::restore_lease_lapsed(&db.pool, sandbox_id).await?;
    let previous =
        begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id, None).await?;
    assert_eq!(
        previous.map(|previous| previous.lifecycle),
        Some(pplx_space_sandbox_model::SandboxLifecycle::Suspended)
    );
    Ok(())
}
