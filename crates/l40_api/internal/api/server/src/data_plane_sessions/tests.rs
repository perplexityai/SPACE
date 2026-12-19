use super::*;

#[test]
fn stored_counter_conversion_rejects_negative_values() {
    i64_to_u64(-1, "route_generation").unwrap_err();
    revocation_state(-1, "active", OffsetDateTime::UNIX_EPOCH, None, 0).unwrap_err();
}

#[test]
fn sandbox_runtime_access_marks_terminal_lifecycles_unavailable() {
    assert_eq!(
        sandbox_runtime_access_decision(Some(SandboxLifecycle::Stopped), false),
        SandboxRuntimeAccessDecision::TerminalUnavailable
    );
    assert_eq!(
        sandbox_runtime_access_decision(Some(SandboxLifecycle::Failed), false),
        SandboxRuntimeAccessDecision::TerminalUnavailable
    );
}

#[test]
fn sandbox_runtime_access_marks_wake_paths_retryable() {
    for lifecycle in [
        SandboxLifecycle::Suspended,
        SandboxLifecycle::Suspending,
        SandboxLifecycle::Pausing,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Restoring,
        SandboxLifecycle::Resuming,
        SandboxLifecycle::Starting,
    ] {
        assert_eq!(
            sandbox_runtime_access_decision(Some(lifecycle), false),
            SandboxRuntimeAccessDecision::RetryableConverging
        );
    }
    assert_eq!(
        sandbox_runtime_access_decision(Some(SandboxLifecycle::Started), true),
        SandboxRuntimeAccessDecision::RetryableConverging
    );
}

#[test]
fn sandbox_runtime_access_marks_stable_or_unknown_lifecycles_without_ecw_policy() {
    assert_eq!(
        sandbox_runtime_access_decision(Some(SandboxLifecycle::Started), false),
        SandboxRuntimeAccessDecision::Ready
    );
    assert_eq!(
        sandbox_runtime_access_decision(Some(SandboxLifecycle::Created), false),
        SandboxRuntimeAccessDecision::Ready
    );
    assert_eq!(
        sandbox_runtime_access_decision(None, false),
        SandboxRuntimeAccessDecision::Unknown
    );
}

#[test]
fn command_ready_does_not_expose_internal_permission_denied() {
    let status = sandbox_service_route_command_ready_status(Status::permission_denied(
        "route token is required",
    ));

    assert_eq!(status.code(), Code::Unavailable);
    assert!(status.message().contains("command readiness failed"));
}

#[test]
fn route_backend_endpoint_preserves_registration_and_formats_ip_fallbacks() {
    for (direct, address, expected_authority) in [
        (None, Some("198.51.100.7"), Some("198.51.100.7:9800")),
        (Some(" "), Some("2001:db8::1"), Some("[2001:db8::1]:9800")),
        (None, Some(" ::1 "), Some("[::1]:9800")),
        (None, Some("not-an-ip"), None),
        (None, Some(""), None),
        (None, None, None),
    ] {
        let endpoint = node_api_backend_endpoint(direct, address);
        match expected_authority {
            Some(authority) => {
                let endpoint = tonic::transport::Endpoint::from_shared(endpoint.unwrap()).unwrap();
                assert_eq!(endpoint.uri().authority().unwrap().as_str(), authority);
            }
            None => assert!(endpoint.is_none()),
        }
    }
    for fallback in [None, Some("2001:db8::1"), Some("not-an-ip")] {
        assert_eq!(
            node_api_backend_endpoint(Some("https://registered-worker:9443"), fallback).as_deref(),
            Some("https://registered-worker:9443"),
        );
    }
}
#[test]
fn ingress_wake_requires_live_unrevoked_session_even_for_internal_route_refresh() {
    let now = OffsetDateTime::UNIX_EPOCH;
    for (status, expires, allowed) in [
        ("active", Some(now + time::Duration::seconds(1)), true),
        ("revoked", Some(now + time::Duration::seconds(1)), false),
        ("active", Some(now), false),
        ("active", None, false),
    ] {
        assert_eq!(
            validate_ingress_session_access(status, expires, now).is_ok(),
            allowed
        );
    }
}

#[test]
fn delegated_recovery_only_repairs_ingress_availability() {
    for code in [
        Code::Unavailable,
        Code::FailedPrecondition,
        Code::NotFound,
        Code::Aborted,
        Code::Unauthenticated,
        Code::PermissionDenied,
        Code::InvalidArgument,
        Code::ResourceExhausted,
        Code::Internal,
        Code::DeadlineExceeded,
    ] {
        let error = Status::new(code, "synthetic route failure");
        assert!(
            !activation_may_repair(false, &error),
            "non-ingress {code:?}"
        );
        assert_eq!(
            activation_may_repair(true, &error),
            matches!(
                code,
                Code::Unavailable | Code::FailedPrecondition | Code::NotFound | Code::Aborted
            )
        );
    }
}

#[tokio::test(start_paused = true)]
async fn stalled_current_worker_leaves_time_for_delegated_recovery() {
    for budget in [Duration::from_millis(400), Duration::from_secs(15)] {
        let start = tokio::time::Instant::now();
        let deadline = start + budget;
        let probe = tokio::time::timeout_at(
            deadline,
            prepare_current_ingress_worker(deadline, true, std::future::pending()),
        )
        .await;
        assert_eq!(
            probe
                .expect("probe must finish before caller deadline")
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
        assert!(deadline - tokio::time::Instant::now() >= budget * 3 / 4);
        // Recovery that fits the original deadline remains possible after a
        // stalled probe, rather than losing the entire wait on the old route.
        tokio::time::timeout_at(deadline, tokio::time::sleep(budget / 2))
            .await
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_millis(400);
    let prepare = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(())
    };
    prepare_current_ingress_worker(deadline, false, prepare)
        .await
        .unwrap();
}

/// A session whose stored route is stale is re-pointed by `update_route_row`,
/// which re-reads the sandbox. A suspend and a restore can commit between the
/// resolver's first read, which saw the sandbox `started`, and that update; the
/// refreshed row then names the restoring replacement, and must be refused
/// retryably rather than signed and returned.
#[tokio::test(flavor = "current_thread")]
async fn a_route_refresh_refuses_a_sandbox_that_started_restoring()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.45").await?;
    crate::tests::insert_data_plane_active_sandbox(pool, sandbox_id, node_id).await?;
    crate::tests::insert_active_execution(pool, sandbox_id, "10.80.0.45", 2).await?;
    crate::tests::insert_data_plane_session(pool, &session_id, sandbox_id).await?;
    let first = route_rows::fetch_route_row(&Db::from(pool.clone()), &session_id, None).await?;
    assert_eq!(first.sandbox_lifecycle, SandboxLifecycle::Started);
    // A same-node suspend and restore commit after that read. The `Suspend`
    // stamp (the Direct substrate's commit of a suspend) stands in for the
    // Kubernetes suspend's claim and finalize: the route read looks only at
    // the row's lifecycle and placement.
    sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        sandbox_id,
        sandbox_store::action_stamp::ActionStamp::Suspend,
    )
    .await?
    .then_some(())
    .ok_or("the started sandbox suspends")?;
    claim_restore(pool, sandbox_id).await?;

    let refreshed = route_rows::update_route_row(
        &Db::from(pool.clone()),
        &session_id,
        node_id,
        "10.0.0.45:50051",
        "grpc",
    )
    .await;

    let error = refreshed.expect_err("a restoring sandbox must not be routed to");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error:?}");
    assert!(error.message().contains("restoring"), "{error:?}");
    // The refused refresh changed no route.
    let after = route_rows::fetch_route_row(&Db::from(pool.clone()), &session_id, None).await?;
    assert_eq!(
        (
            after.route_generation,
            after.current_node_id,
            after.backend_endpoint
        ),
        (
            first.route_generation,
            first.current_node_id,
            first.backend_endpoint
        )
    );
    Ok(())
}

/// Insert `sandbox_id` as a pooled sandbox of `managed_by` on `node_id` and
/// resume it to `started`.
async fn insert_started_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    managed_by: pplx_space_node_model::SubstrateKind,
) -> pplx_space_test_env::TestResult {
    use std::collections::BTreeMap;
    let mut conn = pool.acquire().await?;
    sandbox_store::insert_pooled(
        &mut *conn,
        &sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: managed_by.as_str(),
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        Some(node_id),
    )
    .await?;
    sandbox_store::action_stamp::stamp_action_lifecycle(
        &mut *conn,
        sandbox_id,
        sandbox_store::action_stamp::ActionStamp::Resume,
    )
    .await?
    .then_some(())
    .ok_or("the pooled sandbox resumes to started")?;
    Ok(())
}

/// Claim a user restore of the `suspended` `sandbox_id`, moving it to
/// `restoring`.
async fn claim_restore(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> pplx_space_test_env::TestResult {
    sandbox_store::restore_lease::claim_user_restore(pool, sandbox_id, 60, Uuid::now_v7(), 0, None)
        .await?
        .ok_or("the suspended sandbox claims a restore")?;
    Ok(())
}

/// The claim token [`rest_sandbox`] claims a `running` or `succeeded`
/// operation under.
const OPERATION_CLAIM_TOKEN: &str = "synthetic-claim";

/// Rest the `started` `sandbox_id` placed on its node in `lifecycle` with no
/// node, as a pause, stop or suspend whose pod was torn down leaves it, with
/// only an operation of `kind` in `state` for it, if any. Returns that
/// operation.
async fn rest_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
    operation: Option<(&str, &str)>,
) -> pplx_space_test_env::TestResult<Option<pplx_space_public_api::OperationId>> {
    use sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    use sandbox_store::pod_tracking::unplace_after_pod_teardown;
    let mut conn = pool.acquire().await?;
    // A pod teardown unplaces any row but a stopped one, so a dormant row
    // stops or pauses after it and suspends before it. The `Suspend` stamp
    // (the Direct substrate's commit of a suspend) stands in for a Kubernetes
    // suspend's claim and finalize: the route reads look only at the row's
    // lifecycle and placement.
    let (before_unplace, after_unplace) = match lifecycle {
        SandboxLifecycle::Started => (None, None),
        SandboxLifecycle::Suspended | SandboxLifecycle::Restoring => {
            (Some(ActionStamp::Suspend), None)
        }
        SandboxLifecycle::Stopped => (None, Some(ActionStamp::Stop)),
        SandboxLifecycle::Paused => (None, Some(ActionStamp::Pause)),
        other => return Err(format!("no rest chain for {other:?}").into()),
    };
    if let Some(stamp) = before_unplace {
        stamp_action_lifecycle(&mut *conn, sandbox_id, stamp)
            .await?
            .then_some(())
            .ok_or("the sandbox takes its pre-teardown lifecycle")?;
    }
    unplace_after_pod_teardown(&mut *conn, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the sandbox unplaces")?;
    if let Some(stamp) = after_unplace {
        stamp_action_lifecycle(&mut *conn, sandbox_id, stamp)
            .await?
            .then_some(())
            .ok_or("the sandbox takes its resting lifecycle")?;
    }
    if lifecycle == SandboxLifecycle::Restoring {
        claim_restore(pool, sandbox_id).await?;
    }
    let Some((kind, state)) = operation else {
        return Ok(None);
    };
    use pplx_space_public_operation_store::operations;
    let operation_id = pplx_space_public_api::OperationId::new();
    let target_id = pplx_space_public_api::PublicSandboxId::from(sandbox_id).to_string();
    operations::insert(
        pool,
        operations::NewOperation {
            operation_id,
            org_id: OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            actor_user_id: None,
            api_product: "native",
            kind: kind.parse()?,
            target_type: Some(&pplx_space_public_api::OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: serde_json::json!({}),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    if state != "queued" {
        operations::claim_created(&mut *conn, operation_id, OPERATION_CLAIM_TOKEN).await?;
    }
    if state == "succeeded" {
        complete_operation(pool, operation_id).await?;
    } else if state != "queued" && state != "running" {
        return Err(format!("no operation chain to {state}").into());
    }
    Ok(Some(operation_id))
}

/// Record the operation [`rest_sandbox`] claimed succeeded.
async fn complete_operation(
    pool: &sqlx::PgPool,
    operation_id: pplx_space_public_api::OperationId,
) -> pplx_space_test_env::TestResult {
    pplx_space_public_operation_store::operations::complete_claimed(
        pool,
        operation_id,
        OPERATION_CLAIM_TOKEN,
        "synthetic completion",
        serde_json::json!({}),
    )
    .await?
    .then_some(())
    .ok_or("the claimed operation completes")?;
    Ok(())
}

#[tokio::test]
async fn a_route_is_at_rest_only_when_nothing_is_about_to_place_the_sandbox()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use SandboxLifecycle::{Paused, Restoring, Started, Stopped, Suspended};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.46").await?;
    // Each case rests its own sandbox, started on the node until it rests.
    let rested = |lifecycle: SandboxLifecycle, operation: Option<(&'static str, &'static str)>| async move {
        let sandbox_id = SandboxId::new();
        crate::tests::insert_data_plane_active_sandbox(pool, sandbox_id, node_id).await?;
        rest_sandbox(pool, sandbox_id, lifecycle, operation).await?;
        pplx_space_test_env::TestResult::Ok(sandbox_id)
    };

    assert_eq!(
        route_wait(&Db::from(pool.clone()), org_id, SandboxId::new()).await,
        RouteWait::Coming
    );
    for lifecycle in [Restoring, Started] {
        let sandbox_id = rested(lifecycle, None).await?;
        assert_eq!(
            route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
            RouteWait::Coming,
            "{lifecycle:?}"
        );
    }
    let sandbox_id = rested(Suspended, None).await?;
    assert_eq!(
        route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
        RouteWait::AtRest(Suspended)
    );

    for (state, at_rest) in [
        ("queued", RouteWait::Coming),
        ("running", RouteWait::Coming),
        ("succeeded", RouteWait::AtRest(Suspended)),
    ] {
        let sandbox_id = rested(Suspended, Some(("wake_sandbox", state))).await?;
        assert_eq!(
            route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
            at_rest,
            "with a {state} wake"
        );
    }

    // Each action that brings the sandbox back to running, queued before the
    // dispatcher claims it and moves the lifecycle: a client that follows a
    // stopped sandbox's `:start` hint and attaches at once waits for it.
    for (lifecycle, kind) in [
        (Stopped, "start_sandbox"),
        (Suspended, "restore_sandbox"),
        (Suspended, "resume_sandbox"),
        (Paused, "resume_sandbox"),
        (Suspended, "wake_sandbox"),
    ] {
        let sandbox_id = rested(lifecycle, Some((kind, "queued"))).await?;
        assert_eq!(
            route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
            RouteWait::Coming,
            "{lifecycle:?} with a queued {kind}"
        );
    }
    // An operation that leaves it at rest gives it no node.
    let sandbox_id = rested(Stopped, Some(("stop_sandbox", "queued"))).await?;
    assert_eq!(
        route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
        RouteWait::AtRest(Stopped)
    );
    Ok(())
}

/// How a `restoring` sandbox with no node got there, for
/// [`a_restoring_route_stops_waiting_once_nothing_will_restore_it`].
#[derive(Clone, Copy, Debug)]
enum StuckRestore {
    /// Its restore was just claimed.
    Fresh,
    /// Its restore still holds the lease, but it has no source to restore
    /// from and its placement has not moved for an hour.
    NoSourceUnderLiveLease,
    /// As [`Self::NoSourceUnderLiveLease`], but a restore is queued for it,
    /// which the dispatcher still owns.
    NoSourceWithQueuedRestore,
    /// It has an execution to restore, but its restore's lease lapsed an
    /// hour ago and nothing has moved for ten minutes.
    LeaseLapsedAndSettled,
}

impl StuckRestore {
    const ALL: [Self; 4] = [
        Self::Fresh,
        Self::NoSourceUnderLiveLease,
        Self::NoSourceWithQueuedRestore,
        Self::LeaseLapsedAndSettled,
    ];

    fn expected(self) -> RouteWait {
        match self {
            Self::NoSourceUnderLiveLease => RouteWait::Unrestorable,
            Self::Fresh | Self::NoSourceWithQueuedRestore | Self::LeaseLapsedAndSettled => {
                RouteWait::Coming
            }
        }
    }

    /// Rest a new sandbox on `node_id` as `restoring` with no node, in this
    /// case's state.
    async fn rest(
        self,
        pool: &sqlx::PgPool,
        node_id: NodeId,
        session_id: &str,
    ) -> pplx_space_test_env::TestResult<SandboxId> {
        use pplx_space_sandbox_test_fixtures::aged;
        let sandbox_id = SandboxId::new();
        crate::tests::insert_data_plane_active_sandbox(pool, sandbox_id, node_id).await?;
        crate::tests::insert_data_plane_session(pool, session_id, sandbox_id).await?;
        if matches!(self, Self::LeaseLapsedAndSettled) {
            crate::tests::insert_active_execution(pool, sandbox_id, "10.80.0.49", 1).await?;
        }
        let operation = matches!(self, Self::NoSourceWithQueuedRestore)
            .then_some(("restore_sandbox", "queued"));
        rest_sandbox(pool, sandbox_id, SandboxLifecycle::Restoring, operation).await?;
        match self {
            Self::Fresh => {}
            Self::NoSourceUnderLiveLease | Self::NoSourceWithQueuedRestore => {
                aged::placement_changed_ago(pool, sandbox_id, Duration::from_secs(3600)).await?;
            }
            Self::LeaseLapsedAndSettled => {
                aged::settled_with_lease_lapsed_an_hour_ago(
                    pool,
                    sandbox_id,
                    Duration::from_secs(600),
                )
                .await?;
            }
        }
        Ok(sandbox_id)
    }
}

/// A `restoring` sandbox with no node waits for its restore unless no
/// restore can ever succeed for it: one with no source to restore from and
/// nothing queued to settle it is answered as at rest at once, without a
/// wake to offer, and its restore is not waited on. One that has merely
/// stood still is still waited on; the sweeper owns giving it up.
#[tokio::test(flavor = "current_thread")]
async fn a_restoring_route_stops_waiting_once_nothing_will_restore_it()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let authority = crate::tests::test_route_ed25519_authority();
    let node_id = NodeId::new();
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.49").await?;
    for case in StuckRestore::ALL {
        let session_id = format!("term_{}", uuid::Uuid::now_v7());
        let sandbox_id = case.rest(pool, node_id, &session_id).await?;
        assert_eq!(
            route_wait(&Db::from(pool.clone()), org_id, sandbox_id).await,
            case.expected(),
            "{case:?}"
        );

        let owner = PreparingOwner::default();
        let error = Box::pin(resolve_session_route(
            Duration::from_secs(5),
            Some(&owner),
            &Db::from(pool.clone()),
            Some(&authority),
            Some(DataPlaneSessionRefreshAuthority::Granted),
            ResolveDataPlaneSessionRouteRequest {
                session_id,
                protocol_session_id: None,
                token_sha256: None,
                required_scope: None,
                requested_transport: None,
            },
        ))
        .await
        .expect_err("a restoring sandbox must not be routed to");
        let prepared = owner.0.load(std::sync::atomic::Ordering::SeqCst);
        if case.expected() == RouteWait::Coming {
            assert_eq!(error.code(), Code::Unavailable, "{case:?}: {error:?}");
            assert_eq!(
                pplx_space_sandbox_grpc::session_route_not_ready(&error),
                pplx_space_sandbox_grpc::SessionRouteNotReady {
                    sandbox_id: Some(sandbox_id),
                    reason: Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Restoring),
                },
                "{case:?}: the refusal says why it is not ready"
            );
            assert_eq!(
                prepared, 1,
                "{case:?}: a restore that may still finish is waited on"
            );
        } else {
            assert_eq!(
                pplx_space_sandbox_grpc::session_route_at_rest(&error),
                Some(pplx_space_sandbox_grpc::SessionRouteAtRest {
                    sandbox_id: Some(sandbox_id),
                    state: Some(SandboxLifecycle::Restoring),
                    unrestorable: true,
                }),
                "{case:?}: {error:?}"
            );
            assert_eq!(
                prepared, 0,
                "{case:?}: an unrestorable restore is not waited on"
            );
        }
    }
    Ok(())
}

/// Run `judged` while another connection holds `table`, and once `judged`
/// waits on it, run `meanwhile` on a third connection and let the table go:
/// whatever `meanwhile` changes lands between the reads `judged` made before
/// the table and those it makes after.
async fn judged_while_held<T>(
    pool: &sqlx::PgPool,
    table: &'static str,
    judged: impl std::future::Future<Output = T>,
    meanwhile: impl std::future::Future<Output = pplx_space_test_env::TestResult>,
) -> pplx_space_test_env::TestResult<T> {
    let mut holder = pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(pplx_space_sql_locator::sql!(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    ))))
    .execute(&mut *holder)
    .await?;
    let (judged, released) = tokio::join!(judged, async move {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let waiting: bool = sqlx::query_scalar(pplx_space_sql_locator::sql!(
                    "SELECT EXISTS (
                         SELECT 1
                           FROM pg_locks
                          WHERE relation = $1::TEXT::regclass
                            AND NOT granted
                     )"
                ))
                .bind(table)
                .fetch_one(pool)
                .await?;
                if waiting {
                    return pplx_space_test_env::TestResult::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| format!("the judgement never read {table}"))??;
        meanwhile.await?;
        holder.commit().await?;
        pplx_space_test_env::TestResult::Ok(())
    });
    released?;
    Ok(judged)
}

/// A source registered while the route observes ownership is not overruled
/// by the first, sourceless read: the sources are read again before the row
/// is answered as unrestorable.
#[tokio::test(flavor = "current_thread")]
async fn a_source_registered_mid_judgement_keeps_the_route_waiting()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(4).await?
    else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.51").await?;
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    let sandbox_id = StuckRestore::NoSourceUnderLiveLease
        .rest(pool, node_id, &session_id)
        .await?;

    let judged = Db::from(pool.clone());
    // Only the observation touches the operations.
    let wait = judged_while_held(
        pool,
        "public_operations",
        route_wait(&judged, org_id, sandbox_id),
        async {
            // A claimed execution, before any activation attempt: a source
            // the observation shows only as an active execution.
            let pod_name = format!("sandbox-pod-{}-1", sandbox_id.as_uuid().simple());
            sandbox_store::k8s_executions::claim::insert_creating_claim(
                pool, sandbox_id, 1, &pod_name, "space",
            )
            .await?
            .ok_or("the sandbox takes its execution claim")?;
            Ok(())
        },
    )
    .await?;
    assert_eq!(wait, RouteWait::Coming);
    Ok(())
}

/// A restoring refusal whose sandbox comes to rest before the route judges
/// it, with no wake to queue, is answered at rest as a FAILED_PRECONDITION:
/// the data plane reads the at-rest marker on nothing else.
#[tokio::test(flavor = "current_thread")]
async fn a_restoring_refusal_that_comes_to_rest_mid_judgement_is_answered_at_rest()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(4).await?
    else {
        return Ok(());
    };
    let pool = &db.pool;
    let authority = crate::tests::test_route_ed25519_authority();
    let node_id = NodeId::new();
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.52").await?;
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    let sandbox_id = StuckRestore::Fresh.rest(pool, node_id, &session_id).await?;

    let owner = NoWakeOwner;
    let judged = Db::from(pool.clone());
    let error = judged_while_held(
        pool,
        "snapshot_storage_locations",
        Box::pin(resolve_session_route(
            Duration::from_secs(5),
            Some(&owner),
            &judged,
            Some(&authority),
            Some(DataPlaneSessionRefreshAuthority::Granted),
            ResolveDataPlaneSessionRouteRequest {
                session_id,
                protocol_session_id: None,
                token_sha256: None,
                required_scope: None,
                requested_transport: None,
            },
        )),
        async {
            sqlx::query(pplx_space_sql_locator::sql!(
                "UPDATE sandboxes
                    SET lifecycle = 'suspended',
                        restore_lease_token = NULL,
                        restore_lease_expires_at = NULL
                  WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(pool)
            .await?;
            Ok(())
        },
    )
    .await?
    .expect_err("a sandbox at rest must not be routed to");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
    assert_eq!(
        pplx_space_sandbox_grpc::session_route_at_rest(&error),
        Some(pplx_space_sandbox_grpc::SessionRouteAtRest {
            sandbox_id: Some(sandbox_id),
            state: Some(SandboxLifecycle::Suspended),
            unrestorable: false,
        }),
        "{error:?}"
    );
    Ok(())
}

/// An activation owner that queues no wake and finishes no restore.
struct NoWakeOwner;

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for NoWakeOwner {
    async fn prepare(&self, _: SandboxId, _: std::time::Duration) -> Result<(), Status> {
        Err(Status::unavailable(
            "synthetic restore that does not finish",
        ))
    }
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        _: ImplicitWakeActivity,
        _: std::time::Duration,
    ) -> Result<bool, Status> {
        Ok(false)
    }
}

/// An activation owner that counts the restores it is asked to wait on and
/// finishes none.
#[derive(Default)]
struct PreparingOwner(std::sync::atomic::AtomicUsize);

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for PreparingOwner {
    async fn prepare(&self, _: SandboxId, _: std::time::Duration) -> Result<(), Status> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Status::unavailable(
            "synthetic restore that does not finish",
        ))
    }
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        _: ImplicitWakeActivity,
        _: std::time::Duration,
    ) -> Result<bool, Status> {
        Ok(true)
    }
}

/// The resolver reads the route row, then the pending activations. A wake
/// that finishes in between must not leave the row's old lifecycle paired
/// with "nothing is coming": the lifecycle is read again with the operations.
#[tokio::test]
async fn a_wake_finishing_after_the_route_row_was_read_leaves_the_route_retryable()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.47").await?;
    crate::tests::insert_data_plane_active_sandbox(pool, sandbox_id, node_id).await?;
    crate::tests::insert_data_plane_session(pool, &session_id, sandbox_id).await?;
    let wake = rest_sandbox(
        pool,
        sandbox_id,
        SandboxLifecycle::Suspended,
        Some(("wake_sandbox", "running")),
    )
    .await?;
    let row = route_rows::fetch_route_row(&Db::from(pool.clone()), &session_id, None).await?;
    assert_eq!(row.sandbox_lifecycle, SandboxLifecycle::Suspended);

    // The wake restores the sandbox onto the node and succeeds.
    claim_restore(pool, sandbox_id).await?;
    sandbox_store::wake::record_pod_node_placement(
        &mut *pool.acquire().await?,
        sandbox_id,
        node_id,
    )
    .await?;
    sandbox_store::wake::complete_wake(pool, sandbox_id, true)
        .await?
        .then_some(())
        .ok_or("the restoring sandbox completes its wake")?;
    complete_operation(pool, wake.ok_or("the rested sandbox has its wake")?).await?;

    assert_eq!(
        route_wait(&Db::from(pool.clone()), row.org_id, row.sandbox_id).await,
        RouteWait::Coming
    );
    Ok(())
}

#[tokio::test]
async fn only_a_definite_no_from_the_lifecycle_owner_leaves_a_route_at_rest() {
    struct Owner(
        Result<bool, tonic::Code>,
        std::sync::Mutex<Vec<ImplicitWakeActivity>>,
    );
    #[tonic::async_trait]
    impl crate::ingress_activation::IngressActivation for Owner {
        async fn prepare(&self, _: SandboxId, _: std::time::Duration) -> Result<(), Status> {
            Ok(())
        }
        async fn queue_implicit_wake(
            &self,
            _: SandboxId,
            activity: ImplicitWakeActivity,
            _: std::time::Duration,
        ) -> Result<bool, Status> {
            self.1.lock().unwrap().push(activity);
            self.0
                .map_err(|code| Status::new(code, "synthetic owner failure"))
        }
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let sandbox_id = SandboxId::new();
    let access = ImplicitWakeActivity::Access;
    // Unknown is not "nothing can wake it": the attach stays retryable.
    assert!(implicit_wake_queued(None, sandbox_id, access, deadline).await);
    for (answer, queued) in [
        (Ok(true), true),
        (Ok(false), false),
        (Err(tonic::Code::Unavailable), true),
        // An API from before the request.
        (Err(tonic::Code::Unimplemented), true),
    ] {
        let owner = Owner(answer, Default::default());
        assert_eq!(
            implicit_wake_queued(Some(&owner), sandbox_id, access, deadline).await,
            queued,
            "{answer:?}"
        );
        assert_eq!(
            *owner.1.lock().unwrap(),
            vec![access],
            "the activity is asked about"
        );
    }
}

/// The node judges a first terminal or process attach, which starts the
/// process, as a command, and a reconnect to a process that already started,
/// or any file-watch call, as access; the wake the resolver asks for follows.
#[test]
fn a_reattach_asks_for_the_wake_the_node_would_allow() {
    use ImplicitWakeActivity::{Access, Command};
    for (kind, process_id, activity) in [
        ("process", None, Command),
        ("terminal", None, Command),
        ("process", Some("proc-1"), Access),
        ("terminal", Some("proc-1"), Access),
        ("file_watch", None, Access),
        ("not-a-kind", None, Access),
    ] {
        assert_eq!(
            waiting_activity(kind, process_id),
            activity,
            "{kind} {process_id:?}"
        );
    }
}

/// Record the Direct route a node's receipt names for `sandbox_id`: on
/// `node_id`, at `route_generation` and `execution_generation`.
async fn accept_direct_route(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    route_generation: u64,
    execution_generation: i64,
) -> pplx_space_test_env::TestResult {
    let identity = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
        sandbox_id,
        RouteGeneration::new(route_generation)?,
        node_id,
        NodeManagedBy::Space,
        ExecutionGeneration::new(execution_generation)?,
        SandboxActivationAttemptId::new(),
        None,
    )?;
    let accepted = pplx_space_direct_store::route_identities::accept_receipt(
        &mut *pool.acquire().await?,
        &identity,
    )
    .await?;
    if !accepted {
        return Err(format!("sandbox {sandbox_id}: the route receipt was refused").into());
    }
    Ok(())
}

/// Register a ready worker node at `address`, managed by `managed_by`: a
/// Kubernetes node as the node sync registers it, a Direct one through the
/// registry.
async fn register_ready_worker(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    address: &str,
    managed_by: pplx_space_node_model::SubstrateKind,
) -> pplx_space_test_env::TestResult {
    if managed_by == pplx_space_node_model::SubstrateKind::Kubernetes {
        if !pplx_space_node_registration_store::register_k8s_node(
            &mut *pool.acquire().await?,
            pplx_space_node_registration_store::K8sNodeRegistration {
                node_id,
                name: &node_id.to_string(),
                uid: &format!("uid-{node_id}"),
                role: pplx_space_node_model::NodeRole::Worker,
                address: Some(address),
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?
        {
            return Err(format!("node {node_id} did not register").into());
        }
        return Ok(());
    }
    pplx_space_node_registration_store::direct::registry::register_node(
        pool,
        node_id,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some(address),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by,
            state: Some("ready"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// A stale-route reset re-opens the port exposure applied on the sandbox's
/// active node only for the route generation the resolver hands out now: a
/// Kubernetes sandbox's active execution generation, or a Direct sandbox's
/// route identity generation, since a Direct sandbox has no execution row.
#[tokio::test]
async fn a_service_route_reset_is_fenced_by_the_current_route_generation()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use pplx_space_node_model::SubstrateKind;
    const PORT: u16 = 8080;
    const GENERATION: i64 = 3;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    for substrate in [SubstrateKind::Kubernetes, SubstrateKind::Space] {
        for (route_generation, applied_on_active_node, reset) in [
            (GENERATION - 1, true, false),
            (GENERATION, false, false),
            (GENERATION, true, true),
        ] {
            let case = format!(
                "{substrate} sandbox, route generation {route_generation}, \
                 applied on the active node: {applied_on_active_node}"
            );
            let node_id = NodeId::new();
            let sandbox_id = SandboxId::new();
            register_ready_worker(pool, node_id, "10.0.0.48", substrate).await?;
            insert_started_sandbox(pool, sandbox_id, node_id, substrate).await?;
            match substrate {
                SubstrateKind::Kubernetes => {
                    crate::tests::insert_active_execution(
                        pool,
                        sandbox_id,
                        "10.80.0.48",
                        GENERATION,
                    )
                    .await?;
                }
                SubstrateKind::Space => {
                    accept_direct_route(pool, sandbox_id, node_id, 1, GENERATION).await?;
                }
            }
            let applied_node_id = if applied_on_active_node {
                node_id
            } else {
                NodeId::new()
            };
            sandbox_store::port_exposures::upsert_open(
                pool,
                sandbox_id,
                "tcp",
                i32::from(PORT),
                "private",
                "native",
            )
            .await?;
            sandbox_store::port_exposures::mark_applied(
                pool,
                sandbox_id,
                i32::from(PORT),
                applied_node_id,
                sandbox_store::port_exposures::BridgeObservation {
                    bridge_status: "loopback_forwarded",
                    service_generation: None,
                },
            )
            .await?
            .ok_or("the open exposure was not marked applied")?;

            let response = Box::pin(reset_sandbox_service_route(
                &Db::from(pool.clone()),
                UnstableResetSandboxServiceRouteRequest {
                    route: Some(crate::proto::SandboxServiceRouteKey {
                        sandbox_id: sandbox_id.to_string(),
                        port: u32::from(PORT),
                        kind: SandboxServiceRouteKind::ServicePort as i32,
                    }),
                    route_generation: u64::try_from(route_generation)?,
                    diagnostic_message: Some("synthetic stale route".to_string()),
                },
            ))
            .await?;

            let expected = if reset {
                UnstableResetSandboxServiceRouteResult::Reset
            } else {
                UnstableResetSandboxServiceRouteResult::Noop
            };
            assert_eq!(
                (response.result, response.reconcile_enqueued),
                (expected as i32, reset),
                "{case}"
            );
            let exposures = sandbox_store::port_exposures::list(pool, sandbox_id).await?;
            let exposure = exposures
                .first()
                .ok_or("the sandbox has no port exposure")?;
            let (apply_state, last_applied_node_id) =
                (exposure.apply_state.clone(), exposure.last_applied_node_id);
            let expected_exposure = if reset {
                ("pending".to_string(), None)
            } else {
                ("applied".to_string(), Some(applied_node_id))
            };
            assert_eq!(
                (apply_state, last_applied_node_id),
                expected_exposure,
                "{case}"
            );
            // The case's node is new and only the reset queues refs on it, so
            // every ref it holds is live, unclaimed and due: a claim of the
            // node's refs returns them all.
            let element = sandbox_id.to_string();
            let queued = pplx_space_cluster_trigger_queue::ref_claims::claim_node_refs(
                pool,
                node_id,
                i64::MAX,
                i64::from(i32::MAX),
                "synthetic-reconciler",
            )
            .await?
            .into_iter()
            .filter(|queued| queued.element.as_deref() == Some(element.as_str()))
            .count();
            assert_eq!(queued, usize::from(reset), "{case}");
        }
    }
    Ok(())
}

/// An activation owner that queues every wake it is asked for and records it.
#[derive(Default)]
struct QueuingOwner(std::sync::Mutex<Vec<ImplicitWakeActivity>>);

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for QueuingOwner {
    async fn prepare(&self, _: SandboxId, _: std::time::Duration) -> Result<(), Status> {
        Err(Status::internal("a reattach must not be prepared"))
    }
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        activity: ImplicitWakeActivity,
        _: std::time::Duration,
    ) -> Result<bool, Status> {
        self.0.lock().unwrap().push(activity);
        Ok(true)
    }
}

/// A worker that idle-suspends a Direct sandbox clears `active_node_id` but
/// leaves its Direct route identity naming the worker, which no longer holds
/// it. A reattach to that row must queue its wake, as one to the same
/// Kubernetes row does, and not route to the worker; a placed Direct row
/// still routes to its worker.
#[tokio::test(flavor = "current_thread")]
async fn a_reattach_wakes_an_unplaced_sandbox_whatever_its_direct_route_names()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let authority = crate::tests::test_route_ed25519_authority();
    let node_id = NodeId::new();
    let endpoint = "https://direct-worker-a:9802";
    register_ready_worker(
        pool,
        node_id,
        "10.0.0.48",
        pplx_space_node_model::SubstrateKind::Space,
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: endpoint,
            metadata: &serde_json::json!({}),
        },
    )
    .await?;

    #[derive(Debug, Clone, Copy)]
    enum Row {
        DirectSuspended,
        KubernetesSuspended,
        DirectStarted,
    }
    for case in [
        Row::KubernetesSuspended,
        Row::DirectStarted,
        Row::DirectSuspended,
    ] {
        let sandbox_id = SandboxId::new();
        let session_id = format!("term_{}", uuid::Uuid::now_v7());
        let managed_by = match case {
            Row::DirectSuspended | Row::DirectStarted => {
                pplx_space_node_model::SubstrateKind::Space
            }
            Row::KubernetesSuspended => pplx_space_node_model::SubstrateKind::Kubernetes,
        };
        insert_started_sandbox(pool, sandbox_id, node_id, managed_by).await?;
        crate::tests::insert_data_plane_session(pool, &session_id, sandbox_id).await?;
        match case {
            Row::DirectSuspended | Row::DirectStarted => {
                accept_direct_route(pool, sandbox_id, node_id, 3, 3).await?;
            }
            Row::KubernetesSuspended => {
                crate::tests::insert_active_execution(pool, sandbox_id, "10.80.0.48", 3).await?;
            }
        }
        if matches!(case, Row::DirectSuspended | Row::KubernetesSuspended) {
            rest_sandbox(pool, sandbox_id, SandboxLifecycle::Suspended, None).await?;
        }

        let owner = QueuingOwner::default();
        let resolved = Box::pin(resolve_session_route(
            Duration::from_secs(5),
            Some(&owner),
            &Db::from(pool.clone()),
            Some(&authority),
            Some(DataPlaneSessionRefreshAuthority::Granted),
            ResolveDataPlaneSessionRouteRequest {
                session_id,
                protocol_session_id: None,
                token_sha256: None,
                required_scope: None,
                requested_transport: None,
            },
        ))
        .await;
        let queued = owner.0.lock().unwrap().clone();
        match case {
            Row::DirectSuspended | Row::KubernetesSuspended => {
                let error = resolved.expect_err(&format!("{case:?} must not be routed"));
                assert_eq!(
                    error.code(),
                    Code::FailedPrecondition,
                    "{case:?}: {error:?}"
                );
                assert!(
                    error.message().contains("not assigned to a node"),
                    "{case:?}: {error:?}"
                );
                assert_eq!(
                    queued,
                    vec![ImplicitWakeActivity::Command],
                    "{case:?} queues its wake"
                );
            }
            Row::DirectStarted => {
                let response = resolved?;
                let backend = response.backend.expect("a placed row has a backend");
                assert_eq!(backend.node_id, node_id.to_string());
                assert_eq!(backend.endpoint, endpoint);
                assert!(queued.is_empty(), "a placed row queues no wake");
            }
        }
        // The service route reads the same placement.
        let service = fetch_sandbox_service_route_row(&Db::from(pool.clone()), sandbox_id).await?;
        assert_eq!(
            service.active_node_id,
            matches!(case, Row::DirectStarted).then_some(node_id),
            "{case:?}"
        );
    }
    Ok(())
}

/// A route reset coalesces onto a claimed ref without taking its retry
/// progress, and saves the caller's trace context for the pass that applies it.
#[tokio::test(flavor = "current_thread")]
async fn route_reset_enqueue_keeps_a_claimed_refs_progress_and_saves_the_trace()
-> pplx_space_test_env::TestResult {
    use crate::tests::queued_ref::{
        CALLER_TRACEPARENT, QueuedRefProgress, queue_claimed_retrying_ref, queued_ref_progress,
    };

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    pplx_space_node_test_fixtures::insert_ready_worker_node(&db.pool, node_id).await?;
    let reference = ReconcileRef::sandbox_desired_state(sandbox_id);
    let element = sandbox_id.to_string();
    queue_claimed_retrying_ref(&db.pool, node_id, reference.facet_str(), &element).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    pplx_space_observability::test_trace::in_remote_parent_span(
        CALLER_TRACEPARENT,
        enqueue_sandbox_desired_state_reconcile_tx(&mut tx, sandbox_id, node_id),
    )
    .await?;
    tx.commit().await?;

    assert_eq!(
        queued_ref_progress(&db.pool, node_id, reference.facet_str(), &element).await?,
        (
            QueuedRefProgress {
                generation: 4,
                attempts: 2,
                last_error: "synthetic failure".to_string(),
                claim_token: "claimant".to_string(),
                requested_now: false,
                due_now: false,
            },
            true,
        )
    );
    Ok(())
}

/// How a `started` sandbox with no node stands, for
/// [`a_started_route_with_no_node_asks_for_started_recovery_only_when_nothing_will_place_it`].
#[derive(Clone, Copy, Debug)]
enum StartedWithNoNode {
    /// Its pod was torn down an hour ago, and nothing is about to place it.
    Stranded,
    /// As [`Self::Stranded`], but a started recovery claimed it an hour ago
    /// and never wrote again: its lease lapsed, so a new recovery takes over.
    RecoveryLeaseLapsed,
    /// As [`Self::Stranded`], but a wake is queued for it.
    WakeQueued,
    /// As [`Self::Stranded`], but its execution holds a live activation
    /// attempt.
    ActivationAttemptLive,
    /// As [`Self::Stranded`], but a started recovery is running for it.
    RecoveryRunning,
    /// Its pod was just torn down.
    WithinGrace,
    /// It is still on its node, placed an hour ago.
    OnNode,
}

impl StartedWithNoNode {
    /// Whether the route asks the activation owner for started recovery.
    fn recovers(self) -> bool {
        matches!(self, Self::Stranded | Self::RecoveryLeaseLapsed)
    }

    /// Seed a new sandbox started on `node_id` in this case's state, with a
    /// terminal session `session_id` on it.
    async fn seed(
        self,
        pool: &sqlx::PgPool,
        node_id: NodeId,
        session_id: &str,
    ) -> pplx_space_test_env::TestResult<SandboxId> {
        use pplx_space_sandbox_test_fixtures::aged;
        let sandbox_id = SandboxId::new();
        let hour = Duration::from_secs(3600);
        crate::tests::insert_data_plane_active_sandbox(pool, sandbox_id, node_id).await?;
        crate::tests::insert_data_plane_session(pool, session_id, sandbox_id).await?;
        if matches!(self, Self::ActivationAttemptLive) {
            // A claim whose activation attempt has not finished yet.
            sandbox_store::k8s_executions::claim::insert_creating_claim(
                pool,
                sandbox_id,
                1,
                "sandbox-pod-attempt",
                "space",
            )
            .await?
            .ok_or("the sandbox claims its execution")?;
            sandbox_store::k8s_executions::activation_fence::claim_attempt_initializing_route(
                &mut *pool.acquire().await?,
                sandbox_id,
                1,
                pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
                "started",
                300,
            )
            .await?
            .ok_or("the claim takes the activation attempt")?;
        } else {
            crate::tests::insert_active_execution(pool, sandbox_id, "10.80.0.51", 1).await?;
        }
        if matches!(self, Self::OnNode) {
            aged::placement_changed_ago(pool, sandbox_id, hour).await?;
            return Ok(sandbox_id);
        }
        let operation = matches!(self, Self::WakeQueued).then_some(("wake_sandbox", "queued"));
        rest_sandbox(pool, sandbox_id, SandboxLifecycle::Started, operation).await?;
        if !matches!(self, Self::WithinGrace) {
            aged::placement_changed_ago(pool, sandbox_id, hour).await?;
        }
        if matches!(self, Self::RecoveryRunning | Self::RecoveryLeaseLapsed) {
            let lease_secs = i64::try_from(
                pplx_space_rpc_contracts::restore_ownership::NODE_RPC_TIMEOUT.as_secs(),
            )?;
            sandbox_store::k8s_executions::started_recovery::claim(
                pool, sandbox_id, 1, false, lease_secs,
            )
            .await?
            .ok_or("the execution claims its started recovery")?;
        }
        if matches!(self, Self::RecoveryLeaseLapsed) {
            aged::active_execution_idle_for(pool, sandbox_id, hour).await?;
        }
        Ok(sandbox_id)
    }
}

/// An activation owner whose access path stands in for started recovery:
/// each call it is asked to prepare puts the sandbox back on `node_id`, as a
/// recovery that reverts the row and whose restore lands leaves it.
struct RecoveringOwner {
    pool: sqlx::PgPool,
    node_id: NodeId,
    calls: std::sync::atomic::AtomicUsize,
}

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for RecoveringOwner {
    async fn prepare(&self, sandbox_id: SandboxId, _: Duration) -> Result<(), Status> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        sandbox_store::wake::record_pod_node_placement(&mut *conn, sandbox_id, self.node_id)
            .await
            .map_err(|error| Status::internal(error.to_string()))
    }
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        _: ImplicitWakeActivity,
        _: Duration,
    ) -> Result<bool, Status> {
        Ok(true)
    }
}

async fn resolve_terminal_route(
    pool: &sqlx::PgPool,
    owner: &dyn crate::ingress_activation::IngressActivation,
    session_id: &str,
) -> Result<ResolveDataPlaneSessionRouteResponse, Status> {
    let authority = crate::tests::test_route_ed25519_authority();
    Box::pin(resolve_session_route(
        Duration::from_secs(5),
        Some(owner),
        &Db::from(pool.clone()),
        Some(&authority),
        Some(DataPlaneSessionRefreshAuthority::Granted),
        ResolveDataPlaneSessionRouteRequest {
            session_id: session_id.to_string(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        },
    ))
    .await
}

/// A `started` sandbox left with no node (a suspend tore its pod down
/// without moving the lifecycle) has nothing that will place it, so its
/// route asks the activation owner for started recovery once and then routes
/// to where the recovery put it. While anything else may still place it (a
/// queued wake, a live activation attempt, a recovery inside its lease, a
/// teardown that just happened) or it still has a node, the route asks for
/// nothing and keeps its retryable refusal.
#[rstest::rstest]
#[case::stranded(StartedWithNoNode::Stranded)]
#[case::recovery_lease_lapsed(StartedWithNoNode::RecoveryLeaseLapsed)]
#[case::wake_queued(StartedWithNoNode::WakeQueued)]
#[case::activation_attempt_live(StartedWithNoNode::ActivationAttemptLive)]
#[case::recovery_running(StartedWithNoNode::RecoveryRunning)]
#[case::within_grace(StartedWithNoNode::WithinGrace)]
#[case::on_node(StartedWithNoNode::OnNode)]
#[tokio::test(flavor = "current_thread")]
async fn a_started_route_with_no_node_asks_for_started_recovery_only_when_nothing_will_place_it(
    #[case] case: StartedWithNoNode,
) -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.51").await?;
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    let sandbox_id = case.seed(pool, node_id, &session_id).await?;
    let owner = RecoveringOwner {
        pool: pool.clone(),
        node_id,
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let resolved = resolve_terminal_route(pool, &owner, &session_id).await;
    let calls = owner.calls.load(std::sync::atomic::Ordering::SeqCst);
    if case.recovers() || matches!(case, StartedWithNoNode::OnNode) {
        let route = resolved.map_err(|error| format!("{case:?}: {error:?}"))?;
        assert_eq!(route.session_id, session_id);
        assert_eq!(route.current_node_id, node_id.to_string());
        assert_eq!(
            calls,
            usize::from(case.recovers()),
            "started recovery is asked for once, and only when nothing will place the sandbox"
        );
    } else {
        let error = resolved.expect_err("a sandbox with no node must not be routed to");
        assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
        assert_eq!(
            pplx_space_sandbox_grpc::session_route_not_ready(&error),
            pplx_space_sandbox_grpc::SessionRouteNotReady {
                sandbox_id: Some(sandbox_id),
                reason: Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Unplaced),
            },
            "the refusal stays the retryable unplaced one"
        );
        assert_eq!(calls, 0, "something else will place it");
    }
    Ok(())
}

/// A started recovery that does not finish leaves the attach with the
/// retryable unplaced refusal, never the owner's error. Each resolve asks
/// once: a refusal that writes nothing leaves the row stranded, so the data
/// plane's next resolve of the same attach asks again.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_started_recovery_keeps_the_route_retryable() -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.52").await?;
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    let sandbox_id = StartedWithNoNode::Stranded
        .seed(pool, node_id, &session_id)
        .await?;
    let owner = PreparingOwner::default();
    for resolve in 1..=3 {
        let error = resolve_terminal_route(pool, &owner, &session_id)
            .await
            .expect_err("a sandbox with no node must not be routed to");
        assert_eq!(
            owner.0.load(std::sync::atomic::Ordering::SeqCst),
            resolve,
            "each resolve asks for started recovery once"
        );
        assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
        assert!(
            !error.message().contains("synthetic"),
            "the owner's error must not leak: {error:?}"
        );
        assert_eq!(
            pplx_space_sandbox_grpc::session_route_not_ready(&error),
            pplx_space_sandbox_grpc::SessionRouteNotReady {
                sandbox_id: Some(sandbox_id),
                reason: Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Unplaced),
            },
        );
        assert_eq!(
            pplx_space_sandbox_grpc::session_route_at_rest(&error),
            None,
            "a started sandbox is not at rest"
        );
    }
    Ok(())
}

/// An activation owner whose access path claims started recovery, as
/// `claim_or_join_started_recovery` does, and whose recovery has not
/// finished when the resolve gives up.
struct ClaimingOwner {
    pool: sqlx::PgPool,
    calls: std::sync::atomic::AtomicUsize,
    claims: std::sync::atomic::AtomicUsize,
}

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for ClaimingOwner {
    async fn prepare(&self, sandbox_id: SandboxId, _: Duration) -> Result<(), Status> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let lease_secs =
            i64::try_from(pplx_space_rpc_contracts::restore_ownership::NODE_RPC_TIMEOUT.as_secs())
                .map_err(|error| Status::internal(error.to_string()))?;
        let claimed = sandbox_store::k8s_executions::started_recovery::claim(
            &self.pool, sandbox_id, 1, false, lease_secs,
        )
        .await
        .map_err(|error| Status::internal(error.to_string()))?;
        if claimed.is_some() {
            self.claims
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Err(Status::unavailable(
            "synthetic started recovery still running",
        ))
    }
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        _: ImplicitWakeActivity,
        _: Duration,
    ) -> Result<bool, Status> {
        Ok(true)
    }
}

/// Attaches that race to a stranded sandbox claim its started recovery
/// once, and while that claim's lease holds, a later resolve asks for
/// nothing: the row is no longer stranded.
#[tokio::test(flavor = "current_thread")]
async fn concurrent_attaches_claim_started_recovery_once() -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    crate::tests::insert_data_plane_worker_node(pool, node_id, "10.0.0.53").await?;
    let session_id = format!("term_{}", uuid::Uuid::now_v7());
    let sandbox_id = StartedWithNoNode::Stranded
        .seed(pool, node_id, &session_id)
        .await?;
    let owner = ClaimingOwner {
        pool: pool.clone(),
        calls: std::sync::atomic::AtomicUsize::new(0),
        claims: std::sync::atomic::AtomicUsize::new(0),
    };
    let attaches = futures_util::future::join_all(
        (0..4).map(|_| resolve_terminal_route(pool, &owner, &session_id)),
    )
    .await;
    for resolved in attaches {
        let error = resolved.expect_err("the recovery has not placed the sandbox");
        assert_eq!(
            pplx_space_sandbox_grpc::session_route_not_ready(&error).reason,
            Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Unplaced),
            "{error:?}"
        );
    }
    assert_eq!(
        owner.claims.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one started recovery is claimed"
    );
    let asked = owner.calls.load(std::sync::atomic::Ordering::SeqCst);
    let error = resolve_terminal_route(pool, &owner, &session_id)
        .await
        .expect_err("the recovery has not placed the sandbox");
    assert_eq!(
        pplx_space_sandbox_grpc::session_route_not_ready(&error),
        pplx_space_sandbox_grpc::SessionRouteNotReady {
            sandbox_id: Some(sandbox_id),
            reason: Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Unplaced),
        },
    );
    assert_eq!(
        owner.calls.load(std::sync::atomic::Ordering::SeqCst),
        asked,
        "inside the claimed recovery's lease the route asks for nothing"
    );
    Ok(())
}
