use pplx_space_accounts::NodeId;
use pplx_space_accounts::OrgId;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use pplx_space_node_model::SubstrateKind;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections};

use super::*;

use pplx_space_test_env::TestResult;

#[cfg(feature = "kubernetes")]
mod kubernetes;

/// Insert `sandbox_id` as a warm-pool adoption does, `paused` and `on_node`
/// with `active_node_id` as its active and target node, and then, with
/// `stamp`, end that action on it.
///
/// A copy of this lives in `crates/l40_api/sandbox/lifecycle/src/controller/lifecycle/tests.rs`; change both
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

    begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id).await?;

    let source_sandbox_id = sandbox_id;
    let request = crate::fork_operations::ForkRequest::from_wire(Some(300), Some(1))?;
    let key = pplx_space_guest_process::IdempotencyKey::parse("fork-after-delete-intent")?;
    let store = crate::public_operations::PublicOperationStore::new(db.pool.clone());
    let admission = crate::fork_operations::begin_fork_operation_admission(
        &store,
        OrgId::from_uuid(org_id),
        source_sandbox_id,
        request,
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
        request,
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
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_finalize_with_contention_for_test
         BEFORE DELETE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_finalize_with_contention_for_test()"
    ))
    .execute(&db.pool)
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

    let error = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id)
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
    let previous = begin_delete_against_active_fork(&Db::from(db.pool.clone()), sandbox_id).await?;
    assert_eq!(
        previous,
        Some(pplx_space_sandbox_model::SandboxLifecycle::Suspended)
    );
    Ok(())
}
