//! The create-executor tests in the parent module whose path differs by
//! substrate, run against the Kubernetes substrate under the same names.

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client;
use crate::test_support::kubernetes::{kubernetes, pod_creates, unavailable_apiserver};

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
