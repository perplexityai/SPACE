use super::*;
use crate::node_manager_transport::fake::ServedNodeManager;

#[tokio::test]
async fn dirty_outbox_poison_requests_fatal_service_drain_without_unwinding_callers() {
    let shutdown = CancellationToken::new();
    let tracker = TaskTracker::new();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        SandboxManagerServiceOptions {
            shutdown_token: shutdown.clone(),
            task_tracker: tracker.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let db = service.db.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = db.lock().unwrap();
            panic!("poison the database for the supervision regression");
        })
        .join()
        .is_err()
    );

    service.start_node_state_dirty_syncer(shutdown.child_token(), &tracker);
    // This remains a best-effort helper for already-committed mutations, but
    // poison must request process repair instead of killing the calling task.
    crate::node_state_sync::mark_sandbox_dirty(&service.db, "sandbox");
    tokio::time::timeout(Duration::from_secs(5), shutdown.cancelled())
        .await
        .expect("poison must terminate the supervised outbox worker");
    assert!(service.critical_worker_failed());
    assert!(
        service.db.is_poisoned(),
        "never recover the poisoned connection"
    );
    tracker.close();
    tracker.wait().await;
}

fn insert_due_suspended_sandbox(
    service: &SandboxManagerService,
    storage_id: &str,
    overdue_by_secs: u64,
) {
    insert_due_sandbox(
        service,
        storage_id,
        SandboxState::Suspended,
        AutoLifecycleIdleAction::Stop,
        overdue_by_secs,
    );
}

/// A `state` row whose only idle stage, `action`, is overdue by
/// `overdue_by_secs`.
pub(in crate::service) fn insert_due_sandbox(
    service: &SandboxManagerService,
    storage_id: &str,
    state: SandboxState,
    action: AutoLifecycleIdleAction,
    overdue_by_secs: u64,
) {
    insert_due_sandbox_where(service, storage_id, state, action, overdue_by_secs, false);
}

/// [`insert_due_sandbox`], on an encrypted volume when `volume_encryption`.
fn insert_due_sandbox_where(
    service: &SandboxManagerService,
    storage_id: &str,
    state: SandboxState,
    action: AutoLifecycleIdleAction,
    overdue_by_secs: u64,
    volume_encryption: bool,
) {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleStage,
    };

    let policy = AutoLifecyclePolicy {
        wake: Default::default(),
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 1,
            action,
        }],
    }
    .normalized();
    let mut runtime_state = initial_runtime_state(
        &policy,
        now_secs().saturating_sub(overdue_by_secs.saturating_add(1)),
    );
    recompute_runtime_state(&mut runtime_state, &policy);
    let db = service.db.lock().expect("mutex poisoned");
    insert_created_test_sandbox(
        &db,
        storage_id,
        state,
        &TestCreate {
            volume_encryption,
            // A due suspend can publish a sidecar that must validate on restore.
            template_hash: Some(&"a".repeat(64)),
            auto_lifecycle: Some(&policy),
            ..TestCreate::default()
        },
    );
    crate::db::update_auto_lifecycle_state(&db, storage_id, &runtime_state)
        .expect("make scheduler test sandbox due");
}

/// `insert_test_sandbox`'s row on an encrypted volume, which skips the
/// plaintext-COW probe of the host cache directory.
pub(in crate::service) fn insert_encrypted_test_sandbox(
    conn: &crate::db::Connection,
    id: &str,
    state: impl Into<SandboxStatus>,
) {
    insert_created_test_sandbox(
        conn,
        id,
        state,
        &TestCreate {
            volume_encryption: true,
            ..TestCreate::default()
        },
    );
}

/// The `insert_sandbox` columns a test sets at insert where
/// `insert_test_sandbox` writes its defaults, so the test need not patch
/// them afterwards.
#[derive(Default)]
pub(in crate::service) struct TestCreate<'a> {
    pub(in crate::service) template: Option<&'a str>,
    pub(in crate::service) template_hash: Option<&'a str>,
    pub(in crate::service) pool_template: Option<&'a str>,
    pub(in crate::service) volume_encryption: bool,
    pub(in crate::service) auto_lifecycle: Option<&'a AutoLifecyclePolicy>,
    pub(in crate::service) network_policy_override:
        Option<&'a pplx_space_net_common::NetworkPolicy>,
    pub(in crate::service) network_policy_authority: Option<crate::db::PolicyAuthority>,
}

/// `insert_test_sandbox`'s create with `create`'s columns.
pub(in crate::service) fn insert_created_test_sandbox(
    conn: &crate::db::Connection,
    id: &str,
    state: impl Into<SandboxStatus>,
    create: &TestCreate<'_>,
) {
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(
                id.parse().unwrap(),
            ),
            state: crate::db::InsertedStatus::try_from(state.into()).unwrap(),
            template: create.template.unwrap_or("seed"),
            template_hash: Some(create.template_hash.unwrap_or("hash")),
            user: &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: create.pool_template,
            volume_encryption: create.volume_encryption,
            process_env: &BTreeMap::new(),
            auto_lifecycle: create
                .auto_lifecycle
                .unwrap_or(&AutoLifecyclePolicy::disabled()),
            network_policy_override: create.network_policy_override,
            network_policy_generation: 0,
            network_policy_authority: create
                .network_policy_authority
                .unwrap_or(crate::db::PolicyAuthority::Cluster),
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

// Each held test lock has two owners: this test's `locks` vector and its
// guard. The registry is weak. Admission clones the Arc once more before
// waiting for the guard.
fn scheduler_has_admitted(lock: &Arc<crate::auto_lifecycle::LifecycleMutex>) -> bool {
    Arc::strong_count(lock) >= 3
}

// Each scheduler tick scans for due work on the blocking pool, so admission
// waits on another thread, and no fixed number of yields covers that on a
// loaded runner. The wait is bounded in real time; yielding, unlike sleeping,
// never moves a paused clock.
async fn poll_until(mut ready: impl FnMut() -> bool) -> bool {
    let give_up = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        if ready() {
            return true;
        }
        if std::time::Instant::now() >= give_up {
            return false;
        }
        tokio::task::yield_now().await;
    }
}

async fn wait_for_scheduler_waiters(
    locks: &[Arc<crate::auto_lifecycle::LifecycleMutex>],
    expected: usize,
) {
    let admitted = poll_until(|| {
        locks
            .iter()
            .filter(|lock| scheduler_has_admitted(lock))
            .count()
            >= expected
    })
    .await;
    assert!(admitted, "scheduler did not admit {expected} transitions");
}

async fn wait_for_state(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
    expected: SandboxState,
) {
    let reached = poll_until(|| {
        service
            .lookup_sandbox(&sandbox_id.to_string())
            .expect("scheduler test sandbox exists")
            .state
            .is_unowned(expected)
    })
    .await;
    assert!(reached, "sandbox {sandbox_id} did not reach {expected}");
}

#[tokio::test(start_paused = true)]
async fn auto_lifecycle_scheduler_refreshes_due_work_before_backlog_drains() {
    let conn = crate::db::test_conn();
    let service = SandboxManagerService::for_test(conn);
    let old_ids = (0..12).map(|_| SandboxId::new()).collect::<Vec<_>>();
    for (index, sandbox_id) in old_ids.iter().enumerate() {
        insert_due_suspended_sandbox(&service, &sandbox_id.to_string(), 20 - index as u64);
    }

    let mut held = Vec::new();
    let mut locks = Vec::new();
    for sandbox_id in &old_ids {
        let lock = service.auto_lifecycle.wake_lock(&sandbox_id.to_string());
        held.push(Arc::clone(&lock).lock_owned().await);
        locks.push(lock);
    }

    let shutdown = CancellationToken::new();
    let scheduler = tokio::spawn(
        service
            .clone()
            .run_auto_lifecycle_scheduler(shutdown.clone()),
    );
    wait_for_scheduler_waiters(&locks, AUTO_LIFECYCLE_RECONCILE_CONCURRENCY).await;
    assert_eq!(
        locks
            .iter()
            .filter(|lock| scheduler_has_admitted(lock))
            .count(),
        AUTO_LIFECYCLE_RECONCILE_CONCURRENCY,
        "the scheduler must not admit more than its concurrency cap"
    );

    let newly_due = SandboxId::new();
    insert_due_suspended_sandbox(&service, &newly_due.to_string(), 1);
    let admitted = locks
        .iter()
        .position(scheduler_has_admitted)
        .expect("one old transition is in flight");
    let admitted_id = old_ids
        .get(admitted)
        .copied()
        .expect("admitted lock belongs to an old sandbox");
    drop(held.swap_remove(admitted));
    locks.swap_remove(admitted);
    wait_for_state(&service, admitted_id, SandboxState::Stopped).await;

    tokio::time::advance(AUTO_LIFECYCLE_RECONCILE_INTERVAL).await;
    wait_for_state(&service, newly_due, SandboxState::Stopped).await;
    assert!(
        old_ids.iter().any(|sandbox_id| {
            service
                .lookup_sandbox(&sandbox_id.to_string())
                .expect("old scheduler test sandbox exists")
                .state
                .is_unowned(SandboxState::Suspended)
        }),
        "new work must run before the old backlog drains"
    );

    shutdown.cancel();
    drop(held);
    scheduler.await.expect("scheduler joins after draining");
}

#[tokio::test]
async fn auto_lifecycle_scheduler_preserves_storage_keys_and_drains_admitted_work() {
    let id = SandboxId::new().to_string();
    // Import used to persist the received spelling. Scheduling must read and
    // update that exact row, including when shutdown waits for its transition.
    for storage_id in [
        id.clone(),
        id.to_uppercase(),
        id.replace('-', ""),
        format!("{{{id}}}"),
        format!("urn:uuid:{id}"),
    ] {
        let conn = crate::db::test_conn();
        let service = SandboxManagerService::for_test(conn);
        insert_due_suspended_sandbox(&service, &storage_id, 10);
        let lock = service.auto_lifecycle.wake_lock(&storage_id);
        let held = Arc::clone(&lock).lock_owned().await;
        let shutdown = CancellationToken::new();
        let scheduler = tokio::spawn(
            service
                .clone()
                .run_auto_lifecycle_scheduler(shutdown.clone()),
        );
        wait_for_scheduler_waiters(&[lock], 1).await;
        shutdown.cancel();
        tokio::task::yield_now().await;
        assert!(
            !scheduler.is_finished(),
            "shutdown must drain admitted work"
        );
        drop(held);
        scheduler.await.unwrap();
        let db = service.db.lock().unwrap();
        let row = crate::db::get_sandbox(&db, &storage_id).unwrap().unwrap();
        assert_eq!(
            row.state,
            SandboxStatus::from(SandboxState::Stopped),
            "{storage_id}"
        );
        assert_eq!(row.auto_lifecycle_state.next_auto_event_at, None);
        if storage_id != id {
            assert!(!crate::db::sandbox_exists(&db, &id).unwrap());
        }
    }
}

/// The error handler's read-modify-write must take the wake lock keyed on the
/// STORED id spelling — the same key the transition/activity path uses — so
/// the stale-disarm race stays closed for legacy uppercase/braced ids. Proven
/// by holding the storage-keyed lock and observing the handler block; a
/// handler keyed on the canonical uuid would take a different lock and finish.
#[tokio::test]
async fn auto_lifecycle_error_takes_the_storage_keyed_wake_lock() {
    let id = SandboxId::new();
    let storage_id = id.to_string().to_uppercase();
    let conn = crate::db::test_conn();
    let service = SandboxManagerService::for_test(conn);
    insert_due_suspended_sandbox(&service, &storage_id, 10);

    let lock = service.auto_lifecycle.wake_lock(&storage_id);
    let held = Arc::clone(&lock).lock_owned().await;
    let handler = {
        let service = service.clone();
        let storage_id = storage_id.clone();
        tokio::spawn(async move {
            service
                .handle_auto_lifecycle_error(&storage_id, id, &Status::internal("capture failed"))
                .await;
        })
    };

    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(
        !handler.is_finished(),
        "handler must block on the storage-keyed wake lock"
    );

    drop(held);
    handler.await.unwrap();
    let db = service.db.lock().unwrap();
    let row = crate::db::get_sandbox(&db, &storage_id).unwrap().unwrap();
    assert!(
        row.auto_lifecycle_state.last_auto_error.is_some(),
        "the read-modify-write ran once the lock was free"
    );
}

#[tokio::test]
async fn auto_lifecycle_error_after_row_removal_does_not_scan_inventory() {
    use crate::db::fixture::{TraceEvent, TraceEventCodes};
    use std::sync::atomic::{AtomicUsize, Ordering};
    static STEPS: AtomicUsize = AtomicUsize::new(0);
    fn trace(event: TraceEvent<'_>) {
        if let TraceEvent::Profile(statement, _) = event {
            STEPS.fetch_add(
                usize::try_from(statement.get_status(crate::db::fixture::StatementStatus::VmStep))
                    .unwrap(),
                Ordering::Relaxed,
            );
        }
    }
    let conn = crate::db::test_conn();
    for _ in 0..1_000 {
        crate::service::tests::service_tests::insert_test_sandbox(
            &conn,
            &SandboxId::new().to_string(),
            SandboxState::Suspended,
        );
    }
    let service = SandboxManagerService::for_test(conn);
    let removed_id = SandboxId::new();
    service
        .db
        .lock()
        .unwrap()
        .trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(trace))
        .unwrap();
    service
        .handle_auto_lifecycle_error(
            &removed_id.to_string(),
            removed_id,
            &Status::not_found("sandbox removed after discovery"),
        )
        .await;
    service
        .db
        .lock()
        .unwrap()
        .trace_v2(TraceEventCodes::empty(), None)
        .unwrap();
    assert!(
        STEPS.load(Ordering::Relaxed) < 500,
        "error handling scanned unrelated sandboxes"
    );
}

// A gateway process can outlive its sandbox's serving life: a failed
// teardown (cleanup_failed) or a suspend leak leaves the sidecar running
// with netgtw_pid still set, so gateway liveness alone must not admit a
// sandbox to the reconcile's push path. Without this gate the periodic
// sweep pushed control RPCs (route identity, policy reads/refreshes) at
// such gateways on every tick forever — warn logs and error client spans
// that can never converge.
#[test]
fn reconcile_entry_skips_states_that_cannot_authorize_a_gateway() {
    for state in [
        SandboxStatus::from(SandboxState::Creating),
        SandboxStatus::from(SandboxState::Created),
        SandboxStatus::from(SandboxState::Stopped),
        SandboxStatus::from(SandboxState::Suspended),
        SandboxState::Deleting.into(),
        SandboxStatus::CLEANUP_REQUIRED,
        SandboxStatus::CLEANUP_FAILED,
        SandboxStatus::from(SandboxState::Quarantined),
        SandboxStatus::from(SandboxState::Failed),
    ] {
        assert_eq!(
            network_policy_reconcile_entry_decision(state),
            Some(ApplyDecisionKind::Skip),
            "{state:?} cannot have a serving gateway; the reconcile must \
             skip it without touching the gateway process"
        );
    }
    for state in [
        SandboxState::Starting,
        SandboxState::Started,
        SandboxState::Stopping,
        SandboxState::Pausing,
        SandboxState::Paused,
        SandboxState::Resuming,
        SandboxState::Checkpointing,
        SandboxState::Suspending,
        SandboxState::Restoring,
    ] {
        assert_eq!(
            network_policy_reconcile_entry_decision(state),
            None,
            "{state:?} is in the serving window; the reconcile must \
             proceed to the gateway pushes"
        );
    }
}
#[tokio::test]
async fn activation_reconcile_hydrates_policy_before_runtime_identity_publication() {
    use pplx_space_accounts::NodeId;
    use pplx_space_sandbox_model::{RouteGeneration, SandboxActivationAttemptId};
    use tonic::Code;

    // Full suspend retains execution metadata, but clears the live route.
    let retained_identity = SpaceApiRouteIdentity {
        sandbox_id: Some(SandboxId::new()),
        execution_generation: Some(ExecutionGeneration::new(1).unwrap()),
        pod_uid: Some("019f8000-0000-7000-8000-0000000000cc".parse().unwrap()),
        ..Default::default()
    };
    let published_identity = SpaceApiRouteIdentity {
        route_generation: Some(RouteGeneration::new(2).unwrap()),
        current_node_id: Some(NodeId::new()),
        substrate_kind: Some(NodeManagedBy::Kubernetes),
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        ..retained_identity.clone()
    };
    for (state, identity, expected_operations, expected_error) in [
        (
            SandboxState::Restoring,
            retained_identity.clone(),
            &["policy"][..],
            None,
        ),
        (
            SandboxState::Starting,
            SpaceApiRouteIdentity::default(),
            &["policy"][..],
            None,
        ),
        (
            SandboxState::Starting,
            published_identity.clone(),
            &["route_identity", "policy", "route_keys"][..],
            None,
        ),
        (
            SandboxState::Restoring,
            published_identity.clone(),
            &["route_identity", "policy", "route_keys"][..],
            None,
        ),
        (
            SandboxState::Starting,
            SpaceApiRouteIdentity {
                pod_uid: None,
                ..published_identity.clone()
            },
            &["policy"][..],
            None,
        ),
        (
            SandboxState::Restoring,
            SpaceApiRouteIdentity {
                pod_uid: None,
                ..published_identity.clone()
            },
            &["policy"][..],
            None,
        ),
        (
            SandboxState::Starting,
            SpaceApiRouteIdentity {
                substrate_kind: Some(NodeManagedBy::Space),
                ..published_identity.clone()
            },
            &["policy"][..],
            Some(Code::FailedPrecondition),
        ),
        (
            SandboxState::Restoring,
            SpaceApiRouteIdentity {
                substrate_kind: Some(NodeManagedBy::Space),
                ..published_identity
            },
            &["policy"][..],
            Some(Code::FailedPrecondition),
        ),
        (
            SandboxState::Started,
            retained_identity,
            &["route_identity", "policy"][..],
            Some(Code::InvalidArgument),
        ),
    ] {
        let operations = Mutex::new(Vec::new());
        let result = reconcile_policy_and_route_security(
            state,
            &identity,
            async {
                if identity.is_absent() {
                    return Ok(NetGatewayRouteIdentityPushOutcome::Absent);
                }
                operations.lock().unwrap().push("route_identity");
                if identity.route_generation.is_none() {
                    return Err(Status::invalid_argument(
                        "route identity update requires route_generation",
                    ));
                }
                Ok(NetGatewayRouteIdentityPushOutcome::Applied {
                    identity_profile_version: 1,
                })
            },
            async {
                operations.lock().unwrap().push("policy");
                Ok(ApplyDecisionKind::Apply)
            },
            async |identity_profile_version| {
                assert_eq!(identity_profile_version, Some(1));
                operations.lock().unwrap().push("route_keys");
                Ok(())
            },
        )
        .await;

        let actual_error = result.err().map(|error| match error {
            NetworkPolicyReconcileError::Operation(status) => status.code(),
            other => panic!("unexpected reconciliation error: {other}"),
        });
        assert_eq!(actual_error, expected_error, "{state:?}: {identity:?}");
        assert_eq!(
            *operations.lock().unwrap(),
            expected_operations,
            "{state:?}"
        );
    }
}

#[tokio::test]
async fn route_security_failure_does_not_prevent_policy_reconciliation() {
    let operations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let policy_operations = operations.clone();
    let route_operations = operations.clone();
    let route_key_operations = operations.clone();

    let error = reconcile_policy_and_route_security(
        SandboxState::Started,
        &SpaceApiRouteIdentity::default(),
        async move {
            route_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_identity");
            Ok(NetGatewayRouteIdentityPushOutcome::Applied {
                identity_profile_version: 1,
            })
        },
        async move {
            policy_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("policy");
            Ok(ApplyDecisionKind::Apply)
        },
        move |identity_profile_version| async move {
            assert_eq!(identity_profile_version, Some(1));
            route_key_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_keys");
            Err(Status::unavailable("verification-key push failed"))
        },
    )
    .await
    .expect_err("verification-key failure must keep the reconcile pending");

    assert!(!error.is_terminal());
    assert_eq!(
        *operations.lock().expect("operations mutex poisoned"),
        ["route_identity", "policy", "route_keys"],
        "identity must be pushed once before policy, then reused for verification keys"
    );
}

/// Verification keys don't wait for the policy: a pass whose policy is
/// retried, as when a gateway close couldn't be confirmed, still pushes them,
/// and reports the policy's error.
#[tokio::test]
async fn a_policy_retry_does_not_hold_back_verification_keys() {
    let operations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let route_operations = operations.clone();
    let policy_operations = operations.clone();
    let route_key_operations = operations.clone();

    let error = reconcile_policy_and_route_security(
        SandboxState::Started,
        &SpaceApiRouteIdentity::default(),
        async move {
            route_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_identity");
            Ok(NetGatewayRouteIdentityPushOutcome::Applied {
                identity_profile_version: 1,
            })
        },
        async move {
            policy_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("policy");
            Err(Status::unavailable("could not confirm the net-gateway closed").into())
        },
        move |identity_profile_version| async move {
            assert_eq!(identity_profile_version, Some(1));
            route_key_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_keys");
            Ok(())
        },
    )
    .await
    .expect_err("the policy is retried");

    match error {
        NetworkPolicyReconcileError::Operation(status) => {
            assert_eq!(status.code(), tonic::Code::Unavailable);
        }
        other => panic!("expected the policy's error, got {other}"),
    }
    assert_eq!(
        *operations.lock().expect("operations mutex poisoned"),
        ["route_identity", "policy", "route_keys"]
    );
}

/// A key push that never answers can't hold an attempt open: a failed policy
/// still returns its error, so the queue schedules the retry, and a stalled
/// push on its own is retried as a route-security error.
#[tokio::test(start_paused = true)]
async fn a_stalled_verification_key_push_does_not_hold_the_attempt() {
    let applied = || async {
        Ok(NetGatewayRouteIdentityPushOutcome::Applied {
            identity_profile_version: 1,
        })
    };
    let stalled = |_| std::future::pending::<Result<(), Status>>();
    let bound = ROUTE_VERIFICATION_KEYS_PUSH_TIMEOUT + Duration::from_secs(1);

    let error = tokio::time::timeout(
        bound,
        reconcile_policy_and_route_security(
            SandboxState::Started,
            &SpaceApiRouteIdentity::default(),
            applied(),
            async { Err(Status::unavailable("could not confirm the net-gateway closed").into()) },
            stalled,
        ),
    )
    .await
    .expect("a stalled key push must not hold a failed policy attempt")
    .expect_err("the policy is retried");
    assert!(matches!(
        error,
        NetworkPolicyReconcileError::Operation(status) if status.code() == tonic::Code::Unavailable
    ));

    let error = tokio::time::timeout(
        bound,
        reconcile_policy_and_route_security(
            SandboxState::Started,
            &SpaceApiRouteIdentity::default(),
            applied(),
            async { Ok(ApplyDecisionKind::Apply) },
            stalled,
        ),
    )
    .await
    .expect("a stalled key push must not hold an applied policy's attempt")
    .expect_err("the key push is retried");
    assert!(matches!(
        error,
        NetworkPolicyReconcileError::Operation(status)
            if status.code() == tonic::Code::DeadlineExceeded
    ));
}

#[tokio::test]
async fn transient_route_identity_failure_keeps_reconciliation_pending() {
    let operations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let policy_operations = operations.clone();
    let route_key_operations = operations.clone();

    let error = reconcile_policy_and_route_security(
        SandboxState::Started,
        &SpaceApiRouteIdentity::default(),
        async { Err(Status::unavailable("net-gateway socket unavailable")) },
        async move {
            policy_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("policy");
            Ok(ApplyDecisionKind::Apply)
        },
        move |_| async move {
            route_key_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_keys");
            Ok(())
        },
    )
    .await
    .expect_err("transient identity failure must retry");

    assert!(!error.is_terminal());
    // Policy still converges first; the key push is left for the retry
    // rather than running against an unreachable gateway.
    assert_eq!(
        operations
            .lock()
            .expect("operations mutex poisoned")
            .as_slice(),
        ["policy"]
    );
}

// Divergence arrives as its own outcome, so a FailedPrecondition status
// reaching the reconciler carries no divergence meaning. Reading one as
// convergence would silently report success for an unrelated failure.
#[tokio::test]
async fn unexpected_failed_precondition_is_not_read_as_route_identity_divergence() {
    let operations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let policy_operations = operations.clone();
    let route_key_operations = operations.clone();

    let error = reconcile_policy_and_route_security(
        SandboxState::Started,
        &SpaceApiRouteIdentity::default(),
        async { Err(Status::failed_precondition("net-gateway is not ready")) },
        async move {
            policy_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("policy");
            Ok(ApplyDecisionKind::Apply)
        },
        move |_| async move {
            route_key_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_keys");
            Ok(())
        },
    )
    .await
    .expect_err("an unclassified identity failure must keep the reconcile pending");

    assert!(!error.is_terminal());
    assert_eq!(
        operations
            .lock()
            .expect("operations mutex poisoned")
            .as_slice(),
        ["policy"]
    );
}

#[tokio::test]
async fn persistent_route_identity_divergence_does_not_prevent_verification_key_push() {
    let operations = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let policy_operations = operations.clone();
    let route_key_operations = operations.clone();

    let decision = reconcile_policy_and_route_security(
        SandboxState::Started,
        &SpaceApiRouteIdentity::default(),
        async { Ok(NetGatewayRouteIdentityPushOutcome::Diverged) },
        async move {
            policy_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("policy");
            Ok(ApplyDecisionKind::Apply)
        },
        move |identity_profile_version| async move {
            assert_eq!(identity_profile_version, None);
            route_key_operations
                .lock()
                .expect("operations mutex poisoned")
                .push("route_keys");
            Ok(())
        },
    )
    .await
    .expect("persistent identity divergence must not starve verification-key push");

    assert_eq!(decision, ApplyDecisionKind::Apply);
    assert_eq!(
        operations
            .lock()
            .expect("operations mutex poisoned")
            .as_slice(),
        ["policy", "route_keys"]
    );
}

/// A gateway launched before route identity or verification keys answers
/// their push UNIMPLEMENTED until it is cycled. The policy still converges and
/// the queue row completes rather than retrying a push that cannot succeed;
/// any other push failure keeps the row pending.
#[tokio::test]
async fn a_gateway_older_than_route_security_completes_the_queued_reconcile() {
    for (identity_push, key_push, unsupported, expected_operations) in [
        (
            Err(Status::unimplemented("")),
            Ok(()),
            true,
            &["policy"][..],
        ),
        (
            Ok(NetGatewayRouteIdentityPushOutcome::Applied {
                identity_profile_version: 1,
            }),
            Err(Status::unimplemented("")),
            true,
            &["policy", "route_keys"][..],
        ),
        (
            Err(Status::unavailable("net-gateway restarting")),
            Ok(()),
            false,
            &["policy"][..],
        ),
        (
            Ok(NetGatewayRouteIdentityPushOutcome::Applied {
                identity_profile_version: 1,
            }),
            Err(Status::internal("verification-key push failed")),
            false,
            &["policy", "route_keys"][..],
        ),
    ] {
        let operations = std::sync::Mutex::new(Vec::new());
        let result = reconcile_policy_and_route_security(
            SandboxState::Started,
            &SpaceApiRouteIdentity::default(),
            async { identity_push },
            async {
                operations.lock().unwrap().push("policy");
                Ok(ApplyDecisionKind::Apply)
            },
            async |_| {
                operations.lock().unwrap().push("route_keys");
                key_push
            },
        )
        .await;

        assert_eq!(*operations.lock().unwrap(), expected_operations);
        let error = result.expect_err("every case fails a route-security push");
        assert_eq!(
            matches!(error, NetworkPolicyReconcileError::UnsupportedGateway(_)),
            unsupported,
            "{error}"
        );
        assert_eq!(
            queued_network_policy_result("sandbox-id", Err(error)).is_ok(),
            unsupported
        );
    }
}

#[test]
fn only_abandoned_network_policy_refresh_is_terminal() {
    let abandoned = NetworkPolicyReconcileError::from(NetworkPolicyRefreshError::Abandoned(
        RefreshAbandonReason::SandboxRowGone,
    ));
    assert!(abandoned.is_terminal());

    let retryable_refresh = NetworkPolicyReconcileError::from(
        NetworkPolicyRefreshError::Retryable(NetworkPolicyRefreshAttemptError::Unavailable),
    );
    assert!(!retryable_refresh.is_terminal());

    let unrelated_precondition = NetworkPolicyReconcileError::from(Status::failed_precondition(
        "unrelated operation precondition",
    ));
    assert!(!unrelated_precondition.is_terminal());
}

#[tokio::test(start_paused = true)]
async fn network_policy_queue_admits_pending_work_fairly_while_gateways_are_blocked() {
    let queue = super::super::network_policy::NetworkPolicyReconcileQueue::default();
    let shutdown = CancellationToken::new();
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(64);
    let (applied_tx, mut applied_rx) = tokio::sync::mpsc::channel(64);
    queue.enqueue("blocked");
    let worker = tokio::spawn(run_network_policy_queue(queue.clone(), shutdown.clone(), {
        let blocked = blocked.clone();
        move |id| {
            let started_tx = started_tx.clone();
            let applied_tx = applied_tx.clone();
            let blocked = blocked.clone();
            async move {
                started_tx.send(id.clone()).await.unwrap();
                if id != "healthy" {
                    blocked.acquire().await.unwrap().forget();
                }
                applied_tx.send(id).await.unwrap();
                Ok(())
            }
        }
    }));
    assert_eq!(started_rx.recv().await.unwrap(), "blocked");
    queue.enqueue("blocked");
    queue.enqueue("healthy");
    let applied = tokio::time::timeout(Duration::from_secs(1), applied_rx.recv())
        .await
        .expect("healthy policy waited behind unrelated gateway");
    assert_eq!(applied.unwrap(), "healthy");
    assert_eq!(started_rx.recv().await.unwrap(), "healthy");

    for index in 0..NETWORK_POLICY_RECONCILE_CONCURRENCY {
        queue.enqueue(format!("blocked-{index:02}"));
    }
    for _ in 1..NETWORK_POLICY_RECONCILE_CONCURRENCY {
        assert_ne!(started_rx.recv().await.unwrap(), "blocked");
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
            .await
            .is_err(),
        "concurrency cap or per-sandbox ordering violated"
    );

    // A sweep requeues active jobs behind the sandbox still waiting for a slot.
    for index in 0..NETWORK_POLICY_RECONCILE_CONCURRENCY {
        queue.enqueue(format!("blocked-{index:02}"));
    }
    blocked.add_permits(1);
    assert_eq!(applied_rx.recv().await.unwrap(), "blocked");
    assert_eq!(started_rx.recv().await.unwrap(), "blocked");
    blocked.add_permits(1);
    assert_eq!(applied_rx.recv().await.unwrap(), "blocked-00");
    assert_eq!(
        started_rx.recv().await.unwrap(),
        format!("blocked-{:02}", NETWORK_POLICY_RECONCILE_CONCURRENCY - 1),
        "older pending work must run before a requeued sandbox"
    );
    shutdown.cancel();
    worker.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn network_policy_queue_survives_panics_and_retries_the_failed_sandbox() {
    let queue = super::super::network_policy::NetworkPolicyReconcileQueue::default();
    let shutdown = CancellationToken::new();
    let (started_tx, mut started_rx) = tokio::sync::mpsc::channel(4);
    queue.enqueue("panics");
    let worker = tokio::spawn(run_network_policy_queue(
        queue.clone(),
        shutdown.clone(),
        move |id| {
            let started_tx = started_tx.clone();
            async move {
                started_tx.send(id.clone()).await.unwrap();
                tokio::task::yield_now().await;
                assert_ne!(id, "panics", "injected per-sandbox panic");
                Ok(())
            }
        },
    ));
    assert_eq!(started_rx.recv().await.as_deref(), Some("panics"));
    queue.enqueue("healthy");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("healthy")
    );
    assert_eq!(
        tokio::time::timeout(
            NETWORK_POLICY_RECONCILE_RETRY_DELAY + Duration::from_secs(1),
            started_rx.recv()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("panics"),
        "the failed sandbox must be released and retried"
    );
    shutdown.cancel();
    worker
        .await
        .expect("a sandbox panic must not stop the queue");
}

const STOP_WRITE_WAIT: Duration = Duration::from_secs(30);

/// Run one due auto-lifecycle Stop of the `suspended` row `id`, applying
/// `move_row` between its re-read of the row and its node-local SQLite
/// `sandboxes.state` write. Returns the run's result and the database as
/// `move_row` left it.
async fn stop_suspended_with_concurrent_write(
    service: &SandboxManagerService,
    id: &str,
    move_row: impl FnOnce(&crate::db::Connection),
) -> (
    Result<(), Status>,
    crate::db::test_fixtures::state_write_fixtures::Snapshot,
) {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    *service
        .auto_lifecycle
        .suspended_stop_barrier
        .lock()
        .unwrap() = Some(Arc::clone(&barrier));
    let run = tokio::spawn({
        let service = service.clone();
        let id = id.to_owned();
        async move { service.run_due_auto_lifecycle(&id).await }
    });
    tokio::time::timeout(STOP_WRITE_WAIT, barrier.wait())
        .await
        .expect("auto-lifecycle Stop reaches its state write");
    let before = {
        let db = service.db.lock().unwrap();
        move_row(&db);
        crate::db::test_fixtures::state_write_fixtures::snapshot(&db)
    };
    tokio::time::timeout(STOP_WRITE_WAIT, barrier.wait())
        .await
        .expect("auto-lifecycle Stop resumes");
    let result = tokio::time::timeout(STOP_WRITE_WAIT, run)
        .await
        .expect("auto-lifecycle Stop finishes")
        .expect("auto-lifecycle Stop does not panic");
    (result, before)
}

fn isolated_service(scratch: &std::path::Path) -> SandboxManagerService {
    SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        SandboxManagerServiceOptions::for_test_in(scratch),
    )
}

/// Auto-lifecycle Stop of a `suspended` row holds only the wake lock, which
/// Stop and Delete admission and eviction do not take, so the row can change
/// between the Stop's re-read and its write. The write applies only over a
/// row still `suspended`; a row in any other state keeps it, and the due
/// transition is neither recorded nor reported as an error.
#[tokio::test]
async fn auto_lifecycle_stop_writes_only_over_a_still_suspended_row() {
    for moved_to in SandboxStatus::sweep() {
        // Wildcard-free, so a new lifecycle state does not compile until it
        // is placed.
        let stops = match moved_to.unowned() {
            Some(SandboxState::Suspended) => true,
            Some(
                SandboxState::Creating
                | SandboxState::Created
                | SandboxState::Starting
                | SandboxState::Started
                | SandboxState::Stopping
                | SandboxState::Stopped
                | SandboxState::Deleting
                | SandboxState::Pausing
                | SandboxState::Paused
                | SandboxState::Resuming
                | SandboxState::Checkpointing
                | SandboxState::Suspending
                | SandboxState::Restoring
                | SandboxState::Quarantined
                | SandboxState::Failed,
            )
            | None => false,
        };
        let case = format!("moved to {moved_to}");
        let scratch = tempfile::tempdir().unwrap();
        let service = isolated_service(scratch.path());
        let id = SandboxId::new().to_string();
        insert_due_suspended_sandbox(&service, &id, 10);

        let (result, before) = stop_suspended_with_concurrent_write(&service, &id, |db| {
            crate::db::test_fixtures::state_write_fixtures::force_state(db, &id, moved_to);
        })
        .await;

        assert!(result.is_ok(), "{case}: {result:?}");
        service.activation_seal.assert_quiesced();
        let db = service.db.lock().unwrap();
        if stops {
            let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
            assert_eq!(
                row.state,
                SandboxStatus::from(SandboxState::Stopped),
                "{case}"
            );
            assert_eq!(
                row.auto_lifecycle_state.next_auto_event_at, None,
                "{case}: the Stop stage is recorded as fired"
            );
        } else {
            crate::db::test_fixtures::state_write_fixtures::assert_unchanged(&case, &before, &db);
        }
    }
}

/// A v2 drain doesn't move a stopped sandbox, so a due auto-lifecycle Stop of
/// a `suspended` row waits while the node is sealed: the row stays
/// `suspended`, the stage isn't recorded as fired, and nothing is reported as
/// an error. The first run after the node is unsealed stops it.
#[tokio::test]
async fn auto_lifecycle_stop_of_a_suspended_row_waits_for_an_unseal() {
    let scratch = tempfile::tempdir().unwrap();
    let service = isolated_service(scratch.path());
    let id = SandboxId::new().to_string();
    insert_due_suspended_sandbox(&service, &id, 10);
    service.activation_seal.seal(&service.db, 5).unwrap();

    service.run_due_auto_lifecycle(&id).await.unwrap();
    {
        let db = service.db.lock().unwrap();
        let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
        assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
        assert!(
            row.auto_lifecycle_state.next_auto_event_at.is_some(),
            "the Stop stage is still due"
        );
    }

    service.activation_seal.assert_quiesced();

    service.activation_seal.unseal(&service.db, 5).unwrap();
    service.run_due_auto_lifecycle(&id).await.unwrap();
    service.activation_seal.assert_quiesced();
    let db = service.db.lock().unwrap();
    let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(row.auto_lifecycle_state.next_auto_event_at, None);
}

/// The node-manager calls a test service made, by method.
type NodeCalls = Arc<std::sync::Mutex<Vec<&'static str>>>;

/// A service whose node-manager confirms cleanup, signals, pauses and disk
/// snapshots and records each call, holding the `state` row `id` whose only
/// idle stage, `action`, is due. Its runtime is live (`fc.pid` linked), so
/// Stop selects it, and its volume is encrypted, so Suspend skips the
/// plaintext-COW probe of the host cache directory. The node-manager serves
/// only while the returned handle lives, so a caller binds it for the whole
/// test.
fn service_with_a_live_runtime(
    run_dir: &std::path::Path,
    id: &str,
    state: SandboxState,
    action: AutoLifecycleIdleAction,
) -> (SandboxManagerService, NodeCalls, ServedNodeManager) {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_node_mgr_client::proto::{
        CleanupSandboxRequest, CleanupSandboxResponse, CreateBtrfsSnapshotRequest,
        CreateBtrfsSnapshotResponse, PauseSandboxRequest, PauseSandboxResponse, StopProcessRequest,
        StopProcessResponse,
    };

    let calls = NodeCalls::default();
    let record = |method: &'static str| {
        let calls = Arc::clone(&calls);
        move || calls.lock().unwrap().push(method)
    };
    let node_manager = FakeNodeManager::default()
        .unary("CleanupSandbox", {
            let record = record("CleanupSandbox");
            move |_: CleanupSandboxRequest| {
                record();
                Ok(CleanupSandboxResponse::default())
            }
        })
        .unary("PauseSandbox", {
            let record = record("PauseSandbox");
            move |_: PauseSandboxRequest| {
                record();
                Ok(PauseSandboxResponse {})
            }
        })
        .unary("StopProcess", {
            let record = record("StopProcess");
            move |_: StopProcessRequest| {
                record();
                Ok(StopProcessResponse::default())
            }
        })
        .unary("CreateBtrfsSnapshot", {
            let record = record("CreateBtrfsSnapshot");
            move |_: CreateBtrfsSnapshotRequest| {
                record();
                Ok(CreateBtrfsSnapshotResponse {})
            }
        })
        .serve();
    std::fs::create_dir(run_dir.join(id)).unwrap();
    std::os::unix::fs::symlink(run_dir, run_dir.join(id).join("fc.pid")).unwrap();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        SandboxManagerServiceOptions {
            node_manager: node_manager.connector(),
            ..SandboxManagerServiceOptions::for_test_in(run_dir)
        },
    );
    insert_due_sandbox_where(&service, id, state, action, 10, true);
    (service, calls, node_manager)
}

/// Run the due auto-lifecycle transition of `id` with the guest's snapshot
/// preparation stubbed.
async fn run_due_with_a_prepared_guest(
    service: SandboxManagerService,
    id: String,
) -> Result<(), Status> {
    use crate::service::grpc_lifecycle::{GUEST_PREPARATION, GuestPreparation};

    let prepared: GuestPreparation = Arc::new(|_| Box::pin(async { Ok(()) }));
    GUEST_PREPARATION
        .scope(prepared, service.run_due_auto_lifecycle(&id))
        .await
}

/// Start the due auto-lifecycle transition of `id` and wait for the row to
/// leave `state`: the transition ran rather than being held. The fake
/// node-manager can't finish it (a stop waits for the VM process to exit,
/// and a suspend for the guest's snapshot), so it is then cancelled. The
/// state the row moved to.
async fn state_left_by_the_transition(
    service: &SandboxManagerService,
    id: &str,
    state: SandboxState,
) -> SandboxStatus {
    let run = tokio::spawn(run_due_with_a_prepared_guest(
        service.clone(),
        id.to_owned(),
    ));
    let left = poll_until(|| row_state(service, id).0 != SandboxStatus::from(state)).await;
    run.abort();
    assert!(left, "the transition never left the row {state}");
    row_state(service, id).0
}

/// The row of `id` and whether its idle stage is still due.
fn row_state(service: &SandboxManagerService, id: &str) -> (SandboxStatus, bool) {
    let db = service.db.lock().unwrap();
    let row = crate::db::get_sandbox(&db, id).unwrap().unwrap();
    (
        row.state,
        row.auto_lifecycle_state.next_auto_event_at.is_some(),
    )
}

/// The same hold for a sandbox with a VM: a due auto-lifecycle Stop of a
/// `started` or `paused` row waits while the node is sealed, since the
/// stopped sandbox it would leave isn't moved by a v2 drain. It asks
/// node-manager nothing, the row keeps its state, the stage isn't recorded
/// as fired, and nothing is reported as an error. The first run after the
/// node is unsealed stops it.
#[tokio::test]
async fn auto_lifecycle_stop_of_a_running_or_paused_row_waits_for_an_unseal() {
    for state in [SandboxState::Started, SandboxState::Paused] {
        let run_dir = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let (service, calls, _node_manager) =
            service_with_a_live_runtime(run_dir.path(), &id, state, AutoLifecycleIdleAction::Stop);
        service.activation_seal.seal(&service.db, 5).unwrap();

        tokio::time::timeout(
            Duration::from_secs(30),
            run_due_with_a_prepared_guest(service.clone(), id.clone()),
        )
        .await
        .expect("a held stop returns at once")
        .unwrap();
        assert_eq!(row_state(&service, &id), (state.into(), true), "{state}");
        assert_eq!(*calls.lock().unwrap(), Vec::<&str>::new(), "{state}");
        service.activation_seal.assert_quiesced();

        service.activation_seal.unseal(&service.db, 5).unwrap();
        assert_eq!(
            state_left_by_the_transition(&service, &id, state).await,
            SandboxStatus::from(SandboxState::Stopping),
            "{state}"
        );
    }
}

/// On a node that isn't sealed, which with drain v2 off is every node, a due
/// auto-lifecycle Stop of a `started` or `paused` row runs at once, as
/// before.
#[tokio::test]
async fn auto_lifecycle_stop_of_a_running_or_paused_row_runs_unsealed() {
    for state in [SandboxState::Started, SandboxState::Paused] {
        let run_dir = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let (service, _, _node_manager) =
            service_with_a_live_runtime(run_dir.path(), &id, state, AutoLifecycleIdleAction::Stop);

        assert_eq!(
            state_left_by_the_transition(&service, &id, state).await,
            SandboxStatus::from(SandboxState::Stopping),
            "{state}"
        );
    }
}

/// An admitted auto-lifecycle Stop of a `started` or `paused` row counts as a
/// producer in flight while it runs, until its state write commits: a seal
/// that lands mid-stop finds it, so the drain reports the sandbox pending
/// rather than reading the row as the stop leaves it. The count ends however
/// the stop ends, cancelled included.
#[tokio::test]
async fn auto_lifecycle_stop_of_a_running_or_paused_row_is_in_flight_until_it_ends() {
    for state in [SandboxState::Started, SandboxState::Paused] {
        let run_dir = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let (service, _, _node_manager) =
            service_with_a_live_runtime(run_dir.path(), &id, state, AutoLifecycleIdleAction::Stop);
        let run = tokio::spawn(run_due_with_a_prepared_guest(service.clone(), id.clone()));
        assert!(
            poll_until(|| row_state(&service, &id).0 == SandboxStatus::from(SandboxState::Stopping))
                .await,
            "{state}: the stop runs"
        );

        service.activation_seal.seal(&service.db, 5).unwrap();
        assert_eq!(
            service.activation_seal.status().producers_in_flight,
            std::slice::from_ref(&id),
            "{state}"
        );
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled(), "{state}");
        service.activation_seal.assert_quiesced();
    }
}

/// A due auto-lifecycle Suspend isn't held while the node is sealed: the drain
/// wants the sandbox suspended.
#[tokio::test]
async fn auto_lifecycle_suspend_runs_while_the_node_is_sealed() {
    let run_dir = tempfile::tempdir().unwrap();
    let id = SandboxId::new().to_string();
    let (service, _, _node_manager) = service_with_a_live_runtime(
        run_dir.path(),
        &id,
        SandboxState::Started,
        AutoLifecycleIdleAction::Suspend,
    );
    service.activation_seal.seal(&service.db, 5).unwrap();

    assert_eq!(
        state_left_by_the_transition(&service, &id, SandboxState::Started).await,
        SandboxStatus::from(SandboxState::Pausing),
        "the suspend pauses the VM first"
    );
}

/// Stop admits a `suspended` row only while its runtime is live: in the
/// window between Stop's runtime gate and its cleanup fence, or with a leaked
/// runtime. A Stop admitted between auto-lifecycle Stop's re-read and its
/// write keeps its `stopping` row, so the Stop's own completion settles
/// `stopped` and clears the runtime it stopped.
#[tokio::test]
async fn stop_admitted_during_auto_lifecycle_stop_keeps_its_completion() {
    let scratch = tempfile::tempdir().unwrap();
    let service = isolated_service(scratch.path());
    let id = SandboxId::new().to_string();
    insert_due_suspended_sandbox(&service, &id, 10);
    crate::db::test_fixtures::state_write_fixtures::seed_runtime(&service.db.lock().unwrap(), &id);

    let (result, before) = stop_suspended_with_concurrent_write(&service, &id, |db| {
        // Stop admission's state write. A blocking Stop persists no intent.
        let admission = crate::db::Transaction::immediate(db).unwrap();
        crate::db::update_state_superseding_activation_in_transaction(
            &admission,
            &id,
            SandboxState::Stopping,
        )
        .unwrap();
        admission.commit().unwrap();
    })
    .await;

    assert!(result.is_ok(), "{result:?}");
    let db = service.db.lock().unwrap();
    crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
        "auto-lifecycle Stop after Stop admission",
        &before,
        &db,
    );
    // Without a job id the completion reports `Applied` even for a row it
    // does not own, so the row itself is the evidence.
    crate::db::complete_row_intent_cleanup_for_job(
        &db,
        &id,
        crate::db::CleanupCompletion::MarkStopped,
        None,
        None,
        None,
    )
    .unwrap();
    let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(
        row.pid, None,
        "the Stop's completion clears the runtime it stopped"
    );
}

/// A Delete admitted between auto-lifecycle Stop's re-read and its write
/// leaves a `deleting` row with a current `delete_row` intent, which the
/// cleanup-ownership guard refuses. The Stop skips without recording the
/// transition or reporting an error, and the delete keeps its row and intent.
#[tokio::test]
async fn delete_admitted_during_auto_lifecycle_stop_keeps_its_row() {
    let scratch = tempfile::tempdir().unwrap();
    let service = isolated_service(scratch.path());
    let id = SandboxId::new().to_string();
    insert_due_suspended_sandbox(&service, &id, 10);

    let (result, before) = stop_suspended_with_concurrent_write(&service, &id, |db| {
        // A non-blocking Delete's admission transaction.
        let admission = crate::db::Transaction::immediate(db).unwrap();
        crate::db::update_state_superseding_activation_in_transaction(
            &admission,
            &id,
            SandboxState::Deleting,
        )
        .unwrap();
        assert!(
            crate::db::set_cleanup_intent(
                &admission,
                &id,
                false,
                crate::db::CleanupCompletion::DeleteRow
            )
            .unwrap()
        );
        admission.commit().unwrap();
    })
    .await;

    assert!(result.is_ok(), "{result:?}");
    let db = service.db.lock().unwrap();
    crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
        "auto-lifecycle Stop after Delete admission",
        &before,
        &db,
    );
    let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
    assert_eq!(
        (row.state, row.cleanup_completion),
        (
            SandboxStatus::from(SandboxState::Deleting),
            Some(crate::db::CleanupCompletion::DeleteRow)
        )
    );
}

/// A policy with forward rules is withheld from a gateway that can't take
/// it, and the gateway is asked to drop the policy it holds: for good when
/// it can't enforce them, and also while the check is unanswered, since the
/// running gateway may have refused them while its replacement couldn't be
/// checked or made. The close asks the gateway again before acting, so one
/// that enforces them or doesn't answer is left alone. Only a confirmed
/// Unsupported ends the pass; the rest is retried.
#[tokio::test]
async fn a_withheld_policy_asks_the_gateway_to_drop_what_it_holds() {
    use super::super::grpc_net_gateway::GatewayClose;
    use crate::gateway_capabilities::ForwardRulesGate;
    let closes = std::sync::atomic::AtomicUsize::new(0);
    let close = |answer| {
        let closes = &closes;
        move || {
            closes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(answer)
        }
    };
    let retried = |result: Result<Option<ApplyDecisionKind>, NetworkPolicyReconcileError>| {
        matches!(
            result,
            Err(NetworkPolicyReconcileError::Operation(status))
                if status.code() == tonic::Code::Unavailable
        )
    };

    assert!(matches!(
        withhold_forward_rules(ForwardRulesGate::Deliver, close(GatewayClose::Closed)).await,
        Ok(None)
    ));
    assert!(matches!(
        withhold_forward_rules(ForwardRulesGate::Unsupported, close(GatewayClose::Closed)).await,
        Ok(Some(ApplyDecisionKind::Unsupported))
    ));
    assert!(retried(
        withhold_forward_rules(ForwardRulesGate::Unsupported, close(GatewayClose::Recheck)).await
    ));
    assert!(retried(
        withhold_forward_rules(ForwardRulesGate::Unsupported, close(GatewayClose::Enforces)).await
    ));
    assert!(retried(
        withhold_forward_rules(ForwardRulesGate::Unanswered, close(GatewayClose::Closed)).await
    ));
    assert_eq!(
        closes.load(std::sync::atomic::Ordering::Relaxed),
        4,
        "every withheld policy asks for a close"
    );
}

/// The gateway's state is read before its policy, and the policy counts only
/// if the gateway reports it ready in the same snapshot. Part-way through an
/// install, including a reload of the policy it already holds, the gateway
/// still shows that policy, which isn't in force yet. A gateway that doesn't
/// report its state with its policy can't show that, so it's refreshed.
#[tokio::test]
async fn the_gateway_policy_counts_only_from_a_ready_snapshot() {
    use InstalledPolicy::{Differs, Matches, Pending};
    use NetGatewayInstall::{Installing, Other};
    use pplx_space_net_gateway_client::proto::NetworkState;
    let ready = NetGatewayInstall::Ready;
    let read = std::cell::Cell::new(false);
    let installed = |install: NetGatewayInstall, holds: bool, snapshot: NetworkState| {
        let read = &read;
        async move {
            installed_policy(
                || std::future::ready(install),
                || {
                    read.set(true);
                    std::future::ready(Ok(FetchedNetworkPolicy {
                        policy: pplx_space_net_common::NetworkPolicy::allow_all(),
                        installed_policy_ref: String::new(),
                        state: snapshot,
                        digest: DigestCheck::Unchecked,
                    }))
                },
                |_| holds,
            )
            .await
            .ok()
            .map(|(found, _)| found)
        }
    };
    // Not ready at the first read: the policy isn't read.
    assert_eq!(
        installed(Installing, true, NetworkState::Ready).await,
        Some(Pending)
    );
    assert_eq!(
        installed(Other, true, NetworkState::Ready).await,
        Some(Differs)
    );
    assert!(!read.get());

    assert_eq!(
        installed(ready, true, NetworkState::Ready).await,
        Some(Matches)
    );
    assert_eq!(
        installed(ready, false, NetworkState::Ready).await,
        Some(Differs)
    );
    // A refresh started after the first read: what the gateway shows may not
    // be in force, and a pull would repeat the install, so the reconcile asks
    // for none and retries.
    for holds in [true, false] {
        let found = installed(ready, holds, NetworkState::PendingPolicy)
            .await
            .unwrap();
        assert_eq!(found, Pending);
        for markers_match in [false, true] {
            assert_eq!(
                network_policy_delivery(markers_match, found),
                NetworkPolicyDelivery::Wait
            );
        }
    }
    // A gateway that predates reporting its state with its policy can't show
    // that what it holds is in force. A policy not yet confirmed is pulled
    // again; a confirmed one it still shows stands, as before.
    let older = installed(ready, true, NetworkState::Unspecified)
        .await
        .unwrap();
    assert_eq!(
        network_policy_delivery(false, older),
        NetworkPolicyDelivery::Deliver {
            decision: ApplyDecisionKind::Apply,
            pull: true
        }
    );
    assert_eq!(
        network_policy_delivery(true, older),
        NetworkPolicyDelivery::Skip
    );
    assert_eq!(
        installed(ready, false, NetworkState::Unspecified).await,
        Some(Differs)
    );
    assert_eq!(
        installed(ready, true, NetworkState::PolicyError).await,
        Some(Differs)
    );

    let failed = installed_policy(
        || std::future::ready(ready),
        || std::future::ready(Err(Status::internal("GetNetworkPolicy failed"))),
        |_| true,
    )
    .await;
    assert_eq!(failed.unwrap_err().code(), tonic::Code::Internal);
}

/// A read of the gateway's policy says whether the gateway checks a pulled
/// policy against its digest. A gateway not read is unchecked.
#[tokio::test]
async fn a_policy_read_says_whether_the_gateway_checks_the_policy_digest() {
    use pplx_space_net_gateway_client::proto::NetworkState;
    for digest in [DigestCheck::Verified, DigestCheck::Unchecked] {
        let read = installed_policy(
            || std::future::ready(NetGatewayInstall::Ready),
            || {
                std::future::ready(Ok(FetchedNetworkPolicy {
                    policy: pplx_space_net_common::NetworkPolicy::allow_all(),
                    installed_policy_ref: String::new(),
                    state: NetworkState::Ready,
                    digest,
                }))
            },
            |_| true,
        )
        .await
        .unwrap();
        assert_eq!(read, (InstalledPolicy::Matches, digest));
    }
    let unread = installed_policy(
        || std::future::ready(NetGatewayInstall::Installing),
        || std::future::ready(Err(Status::internal("not read"))),
        |_| true,
    )
    .await
    .unwrap();
    assert_eq!(unread, (InstalledPolicy::Pending, DigestCheck::Unchecked));
}

/// The applied record matches the effective policy only while its recorded
/// reference is empty or names that policy: a recorded reference that names
/// another is recorded again, and one from before references were recorded
/// stands.
#[test]
fn the_applied_record_matches_only_an_unrecorded_or_equal_reference() {
    use crate::service::network_policy::EffectiveNetworkPolicy;
    let conn = crate::db::test_conn();
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &id,
        crate::state::SandboxState::Started,
    );
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&pplx_space_net_common::NetworkPolicy::deny_all()),
        3,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    assert!(
        crate::db::mark_network_policy_applied(
            &conn,
            &id,
            crate::db::NetworkPolicyAppliedSource::Override,
            3,
            crate::db::PolicyAuthority::Cluster,
            None,
            "",
        )
        .unwrap()
    );
    let sandbox = crate::db::read::sandbox(&conn, &id).unwrap().unwrap();
    let effective = EffectiveNetworkPolicy::new(
        pplx_space_net_common::NetworkPolicy::deny_all(),
        3,
        crate::db::PolicyAuthority::Cluster,
        false,
    );
    let effective_ref = effective_network_policy_ref(&sandbox, &effective).unwrap();
    let matches = |recorded: &str| {
        let mut sandbox = sandbox.clone();
        sandbox.applied_network_policy_ref = recorded.to_string();
        network_policy_markers_match(&sandbox, &effective, &effective_ref)
    };

    assert!(matches(""));
    assert!(matches(&effective_ref.to_string()));
    let other = format!(
        "cluster:sandbox:{id}:generation:3:sha256:{}",
        "b".repeat(64)
    );
    assert!(!matches(&other));
    assert_eq!(
        network_policy_delivery(false, InstalledPolicy::Matches),
        NetworkPolicyDelivery::Deliver {
            decision: ApplyDecisionKind::Apply,
            pull: false
        },
        "a gateway already holding the policy is recorded again without a pull"
    );
}

#[test]
fn a_gateway_holding_the_effective_policy_is_confirmed_without_a_pull() {
    use InstalledPolicy::{Differs, Matches, Pending, Shown};
    let deliver = |decision, pull| NetworkPolicyDelivery::Deliver { decision, pull };
    assert_eq!(
        network_policy_delivery(true, Matches),
        NetworkPolicyDelivery::Skip
    );
    assert_eq!(
        network_policy_delivery(false, Matches),
        deliver(ApplyDecisionKind::Apply, false)
    );
    assert_eq!(
        network_policy_delivery(true, Differs),
        deliver(ApplyDecisionKind::Repair, true)
    );
    assert_eq!(
        network_policy_delivery(false, Differs),
        deliver(ApplyDecisionKind::Apply, true)
    );
    // A gateway that shows the policy without its state keeps an applied
    // record and is refreshed to confirm a new one.
    assert_eq!(
        network_policy_delivery(true, Shown),
        NetworkPolicyDelivery::Skip
    );
    assert_eq!(
        network_policy_delivery(false, Shown),
        deliver(ApplyDecisionKind::Apply, true)
    );
    // A gateway still installing a pull is left to finish it.
    assert_eq!(
        network_policy_delivery(false, Pending),
        NetworkPolicyDelivery::Wait
    );
    assert_eq!(
        network_policy_delivery(true, Pending),
        NetworkPolicyDelivery::Wait
    );
}
