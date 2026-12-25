//! The create-executor tests in the parent module whose path differs by
//! substrate, run against the Kubernetes substrate under the same names.

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client;
use crate::public_operations::{
    ClaimLimits, ClaimPublicOperations, CompleteClaimedPublicOperation, CreatePublicOperation,
    CreatePublicOperationResult, PublicOperationClaim, PublicOperationStore,
};
use crate::test_support::kubernetes::{
    RouteIdentity, insert_kubernetes_worker_node, insert_live_execution, kubernetes, pod_creates,
    pod_store_apiserver, unavailable_apiserver,
};

/// Same outcome as on direct, from a different failure. Direct finds no
/// worker, a 503. Kubernetes reaches the apiserver, whose 503 on the pod
/// create the substrate reports as a failed create (`SubstrateError::Failed`),
/// a controller 500. Native create execution retries any controller 5xx
/// other than a known template-snapshot incompatibility
/// (`controller_error_result`), so the operation is queued for retry either
/// way.
#[tokio::test(flavor = "current_thread")]
async fn create_executor_retries_unpinned_transient_substrate_failure() {
    let db = pg_test_db().await.expect("Postgres fixture");
    let operation = seed_unpinned_create_operation(&db.pool).await;
    let (client, log) = unavailable_apiserver();
    let controller = SandboxController::new(kubernetes(substrate_with_store_and_client(
        db.pool.clone(),
        client,
    )));
    let executor = CreateSandboxOperationExecutor::new(db.pool.clone(), controller);

    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued, "{result:?}");
    assert_eq!(result.terminal_error_code, None, "{result:?}");
    assert!(result.retry_after.is_some(), "{result:?}");
    assert!(pod_creates(&log) > 0, "{result:?}");
}

/// Seeds the warm-pool slot an admitted create claimed for `sandbox_id`, as
/// the pool leaves it: warmed, ready, then claimed under `claim_id`. Returns
/// the create's claim.
async fn insert_reserved_pool_slot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    claim_id: Uuid,
) -> TestResult<CreateSandboxPoolClaim> {
    // A `seed` template already registered is kept.
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "seed",
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?;
    let content_hash = pplx_space_content_digest::ContentHash::new(
        pplx_space_content_digest::Digest::sha256([0xad; 32]),
    );
    let release_id =
        crate::test_support::insert_release(pool, "seed", &content_hash.to_string()).await?;
    let mut tx = pool.begin().await?;
    let config_id = pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
        &mut *tx,
        release_id,
        &pplx_space_cluster_pool::ManualPoolConfigSpec {
            vcpu: 4,
            memory_mib: 2048,
            disk_mib: None,
            reset_disk_to_template_default: false,
            target_ready_slots: 1,
            refill_per_tick: 1,
            max_warming_slots: 1,
            namespace: "space",
            enabled: true,
            encryptable: false,
        },
    )
    .await?;
    let store = pplx_space_cluster_pool::WarmPoolStore::new(pplx_space_postgres_pool::Db::from(
        pool.clone(),
    ));
    let vcpu = pplx_space_execution_spec::VcpuCount::try_from_u32(4)?;
    let memory = pplx_space_byte_size::MemorySize::mib(2048)?;
    let slot = pplx_space_cluster_pool::WarmPoolStore::insert_warming_slot_tx(
        &mut *tx,
        pplx_space_cluster_pool::NewPoolSlot {
            config_id,
            template_release_id: release_id,
            reserved_sandbox_id: sandbox_id,
            template_name: &pplx_space_template_model::TemplateName::parse("seed")?,
            content_hash,
            vcpu,
            memory,
            pod_name: "space-sbx-admitted-g1",
            pod_namespace: "space",
        },
    )
    .await?;
    tx.commit().await?;
    store
        .mark_slot_ready(slot.id, "admitted-pod-uid", "192.0.2.1", "worker-1")
        .await?;
    let mut tx = pool.begin().await?;
    let claimed = pplx_space_cluster_pool::WarmPoolStore::claim_ready_slot(
        &mut *tx, release_id, vcpu, memory, "space", claim_id, false,
    )
    .await?
    .ok_or("the ready slot was not claimed")?;
    tx.commit().await?;
    Ok(CreateSandboxPoolClaim {
        claim_id,
        pool_slot_id: claimed.id,
    })
}

/// With the reserved slot still `claimed`, the outcome is the same as on
/// direct: each re-execution reports success and starts no execution. The
/// `Succeeded` check is what catches a re-execution that re-enters create:
/// the fixture tags no template release `latest`, so such a create fails
/// resolving the template before it reaches the substrate, and the
/// `sandbox_k8s_executions` count stays zero either way. Unlike direct, whose
/// `admitted_pool_cleanup_pending` is the trait default `false`, Kubernetes
/// reads the reserved slot: once the failed adoption's slot is
/// `cleanup_pending`, a re-execution waits for that cleanup as workflow
/// progress instead of reporting the row as created.
#[tokio::test]
async fn admitted_create_re_execution_after_success_does_not_create_again() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Started,
            placement: SeedSandboxPlacement::OnNode(NodeId::new()),
        },
    )
    .await?;
    let claim =
        insert_reserved_pool_slot(&db.pool, sandbox_id, admitted_pool_claim().claim_id).await?;
    let executor = CreateSandboxOperationExecutor::new(
        db.pool.clone(),
        SandboxController::new(kubernetes(substrate_with_store(db.pool.clone()))),
    );
    let mut operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let mut payload: CreateSandboxOperationPayload =
        serde_json::from_value(operation.payload.clone())?;
    payload.pool_claim = Some(claim);
    operation.payload = payload.into_json();

    for _ in 0..2 {
        let result = executor.execute(&operation).await;
        assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
    }

    let sandboxes = i64::from(
        pplx_space_sandbox_store::get(&db.pool, sandbox_id)
            .await?
            .is_some(),
    );
    assert_eq!(sandboxes, 1);
    let executions = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .len();
    assert_eq!(
        executions, 0,
        "re-execution must not start another execution"
    );

    let mut tx = db.pool.begin().await?;
    if !pplx_space_cluster_pool::WarmPoolStore::mark_claimed_slot_cleanup_pending(
        &mut *tx,
        claim.claim_id,
        sandbox_id,
    )
    .await?
    {
        return Err("the reserved slot is claimed".into());
    }
    tx.commit().await?;
    let result = executor.execute(&operation).await;
    assert_eq!(result.state, OperationState::Queued, "{result:?}");
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress,
        "{result:?}"
    );
    Ok(())
}

/// A Kubernetes node row for a pin to name, registered under `name`.
async fn insert_pin_node(pool: &PgPool, name: &str) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '192.0.2.10'::INET, 'worker', 'k8s', 'registered')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid)
         VALUES ($1, $2, 'pin-node-uid')"
    ))
    .bind(node_id)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(node_id)
}

/// A native delete of a Kubernetes-managed `suspended` row pinned to node A
/// (`target_node_id`), with no observed state, no usable ready full snapshot
/// (none at all, or a `failed` one: no backup in flight) and a stale active
/// execution on A (`running` or `created`, untouched for a day, well past the
/// restore-ownership window) whose pod is gone: the apiserver answers 404 for
/// it, the authoritative absence. No worker is reachable, and none is needed:
/// the teardown accepts the absent pod with no in-VM request (the execution
/// has no address and the apiserver no pod to give one), retires the
/// execution's tracking, and the delete finalizes. Before it, the row and its
/// execution name A to the guarded delete's reference read (the pin repair
/// proof holds such a row for lack of a ready copy); after the committed
/// delete no sandbox or execution row is left, and that read no longer names
/// it.
#[rstest::rstest]
#[case::running_no_snapshot("running", None)]
#[case::running_failed_snapshot("running", Some("failed"))]
#[case::created_no_snapshot("created", None)]
#[case::created_failed_snapshot("created", Some("failed"))]
#[tokio::test(flavor = "current_thread")]
async fn native_delete_of_a_pinned_suspended_row_whose_stale_execution_has_no_pod(
    #[case] execution_state: &str,
    #[case] snapshot_state: Option<&str>,
) -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let node_name = "worker-pin-a.synthetic.internal";
    let node_a = insert_pin_node(&db.pool, node_name).await?;
    let sandbox_id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, target_node_id,
             network_policy_generation, placement_changed_at
         )
         VALUES ($1, $2, $3, 'k8s', 'suspended', 'unplaced', $4, 1, NOW() - INTERVAL '1 day')"
    ))
    .bind(sandbox_id)
    .bind(user_id)
    .bind(org_id)
    .bind(node_a)
    .execute(&db.pool)
    .await?;
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, pod_uid, k8s_node_name, state,
             active, created_at, updated_at)
         VALUES ($1, 1, $2, 'space', 'pin-pod-uid', $3, $4, TRUE,
                 NOW() - INTERVAL '1 day', NOW() - INTERVAL '1 day')"
    ))
    .bind(sandbox_id)
    .bind(&pod_name)
    .bind(node_name)
    .bind(execution_state)
    .execute(&db.pool)
    .await?;
    if let Some(state) = snapshot_state {
        sqlx::query(sql!(
            "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, org_id)
             VALUES ($1, $2, 'full', $3, NOW() - INTERVAL '1 day', $4)"
        ))
        .bind(SnapshotId::new())
        .bind(sandbox_id)
        .bind(state)
        .bind(org_id)
        .execute(&db.pool)
        .await?;
    }
    let observed: i64 = sqlx::query_scalar(sql!(
        "SELECT count(*) FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(observed, 0, "no observed state");
    let before = pplx_space_sandbox_store::drain_terminate::node_references(
        &db.pool,
        node_a,
        Some(node_name),
        10,
    )
    .await?;
    assert_eq!(
        (before.target, before.executions),
        (vec![sandbox_id], vec![sandbox_id]),
        "before the delete the pin and the active execution name A"
    );

    // Every pod read or delete answers 404. At each request, record whether
    // the execution is still tracked active.
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        kube_status, scripted_kube_client_async,
    };
    let tracked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (client, log) = {
        let pool = db.pool.clone();
        let tracked = std::sync::Arc::clone(&tracked);
        scripted_kube_client_async(move |request| {
            let pool = pool.clone();
            let tracked = std::sync::Arc::clone(&tracked);
            async move {
                let active: Option<bool> = sqlx::query_scalar(sql!(
                    "SELECT active FROM sandbox_k8s_executions WHERE sandbox_id = $1"
                ))
                .bind(sandbox_id)
                .fetch_optional(&pool)
                .await
                .ok()
                .flatten();
                tracked
                    .lock()
                    .unwrap()
                    .push((request.method.clone(), active));
                kube_status(axum::http::StatusCode::NOT_FOUND, "NotFound")
            }
        })
    };
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        SandboxController::new(kubernetes(substrate_with_store_and_client(
            db.pool.clone(),
            client,
        ))),
    );
    let operation = claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native);
    let mut results = Vec::new();
    for _ in 0..3 {
        let result = executor.execute(&operation).await;
        let done = result.state == OperationState::Succeeded;
        results.push(result);
        if done {
            break;
        }
    }
    assert_eq!(
        results.last().map(|result| result.state.clone()),
        Some(OperationState::Succeeded),
        "{results:?}"
    );

    // The teardown read the tracked pod with the execution still active,
    // accepted its absence (404) and retired the execution's tracking, then
    // deleted the pod by name (404, nothing to delete). It never looked for
    // the node's node-api, the only other way to a worker, and the absent pod
    // gave it no address: no worker request was made.
    let requests = log.lock().unwrap().clone();
    let pod_path = format!("/api/v1/namespaces/space/pods/{pod_name}");
    assert!(
        requests.iter().all(|request| request.path == pod_path),
        "{requests:?}"
    );
    let tracked = tracked.lock().unwrap().clone();
    assert_eq!(
        tracked.first(),
        Some(&(axum::http::Method::GET, Some(true))),
        "{tracked:?}"
    );
    assert_eq!(
        tracked.last(),
        Some(&(axum::http::Method::DELETE, Some(false))),
        "{tracked:?}"
    );
    assert!(fetch_sandbox(&db.pool, sandbox_id).await?.is_none());
    let executions = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .len();
    assert_eq!(executions, 0, "no execution row survives the delete");
    let after = pplx_space_sandbox_store::drain_terminate::node_references(
        &db.pool,
        node_a,
        Some(node_name),
        10,
    )
    .await?;
    assert!(after.is_empty(), "{after}");
    Ok(())
}

/// A `stopped` sandbox with a recorded launch, with a start of it queued and
/// then a kill.
async fn queue_start_then_kill(pool: &PgPool) -> TestResult<(PublicOperationStore, SandboxId)> {
    let org_id = seed_org(pool).await?;
    let user_id = seed_user(pool, org_id).await?;
    let node_id = insert_kubernetes_worker_node(pool).await?;
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Stopped,
            placement: SeedSandboxPlacement::OnNode(node_id),
        },
    )
    .await?;
    insert_live_execution(pool, sandbox_id, RouteIdentity::Published).await?;

    let store = PublicOperationStore::new(pool.clone());
    let public_sandbox_id = PublicSandboxId::from(sandbox_id);
    for action in [SandboxLifecycleAction::Start, SandboxLifecycleAction::Kill] {
        let created = store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: Some(user_id),
                api_product: ApiProduct::Native,
                kind: action.operation_kind(),
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&public_sandbox_id.to_string()),
                payload_json: serde_json::to_value(SandboxLifecycleOperationPayload {
                    sandbox_id: public_sandbox_id,
                    action,
                    rollback: None,
                    wake_activity: None,
                    delete_if_idle: None,
                })?,
                idempotency: None,
                traceparent: None,
            })
            .await?;
        assert!(
            matches!(created, CreatePublicOperationResult::Created(_)),
            "{created:?}"
        );
    }
    Ok((store, sandbox_id))
}

/// One pass of the dispatcher's claim, ordered by sandbox as by default.
async fn claim_next(store: &PublicOperationStore) -> TestResult<PublicOperationClaim> {
    Ok(store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(8),
            claim_stale_after: std::time::Duration::from_secs(60),
            claimable_kinds: &[OperationKind::StartSandbox, OperationKind::KillSandbox],
        })
        .await?)
}

fn kinds(claim: &PublicOperationClaim) -> Vec<OperationKind> {
    claim
        .operations
        .iter()
        .map(|operation| operation.kind)
        .collect()
}

async fn complete(
    store: &PublicOperationStore,
    claim: &PublicOperationClaim,
    operation: &ClaimedPublicOperation,
) -> TestResult {
    let completed = store
        .complete_claimed_operation(CompleteClaimedPublicOperation {
            claim_token: claim.claim_token.clone(),
            operation_id: operation.id,
            progress_message: "done".to_owned(),
            result_json: serde_json::json!({}),
        })
        .await?;
    assert!(completed, "the claim was lost");
    Ok(())
}

/// Ends the start `claim` holds, leaving the sandbox `started` with its pod
/// gone. The kill is then claimed, succeeds, and leaves nothing to boot it.
async fn kill_after_the_start(
    pool: &PgPool,
    store: &PublicOperationStore,
    sandbox_id: SandboxId,
    claim: PublicOperationClaim,
) -> TestResult {
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, "started").await?;
    let start = claim.operations.first().ok_or("the start")?;
    complete(store, &claim, start).await?;

    let next = claim_next(store).await?;
    assert_eq!(kinds(&next), [OperationKind::KillSandbox]);
    let kill = next.operations.first().ok_or("the kill")?;
    let (client, log) = pod_store_apiserver(&[])?;
    let controller = SandboxController::new(kubernetes(substrate_with_store_and_client(
        pool.clone(),
        client,
    )));
    let executor = SandboxLifecycleOperationExecutor::new(pool.clone(), controller);
    let result = executor.execute(kill).await;

    assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
    complete(store, &next, kill).await?;
    assert_eq!(kinds(&claim_next(store).await?), []);
    assert_eq!(pod_creates(&log), 0);
    let sandbox = fetch_sandbox(pool, sandbox_id).await?.ok_or("the row")?;
    assert_eq!(sandbox.lifecycle, "stopped");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_kill_waits_for_a_start_held_before_its_claim() -> TestResult {
    let db = pg_test_db().await?;
    let (store, sandbox_id) = queue_start_then_kill(&db.pool).await?;

    let held = claim_next(&store).await?;
    assert_eq!(kinds(&held), [OperationKind::StartSandbox]);
    assert_eq!(kinds(&claim_next(&store).await?), []);

    kill_after_the_start(&db.pool, &store, sandbox_id, held).await
}

/// A start whose claim has gone stale is taken back ahead of the kill queued
/// behind it, and its first claimant can no longer renew. Not covered: a
/// process that stalls past its claim and then wakes can still start a
/// sandbox after a stop or a kill.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_start_is_taken_back_ahead_of_a_kill() -> TestResult {
    let db = pg_test_db().await?;
    let (store, sandbox_id) = queue_start_then_kill(&db.pool).await?;
    let first = claim_next(&store).await?;
    let start = first.operations.first().ok_or("the start")?;
    sqlx::query(sql!(
        "UPDATE public_operations
            SET claimed_at = NOW() - INTERVAL '10 minutes'
          WHERE operation_id = $1"
    ))
    .bind(start.id.as_uuid())
    .execute(&db.pool)
    .await?;

    let again = claim_next(&store).await?;
    assert_eq!(kinds(&again), [OperationKind::StartSandbox]);
    assert_eq!(kinds(&claim_next(&store).await?), []);
    assert!(
        !store
            .renew_claimed_operation(&first.claim_token, start)
            .await?
    );

    kill_after_the_start(&db.pool, &store, sandbox_id, again).await?;
    assert!(
        !store
            .renew_claimed_operation(&first.claim_token, start)
            .await?
    );
    Ok(())
}
