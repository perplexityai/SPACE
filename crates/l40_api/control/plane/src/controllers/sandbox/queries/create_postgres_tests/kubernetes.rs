//! The create test in the parent module whose outcome differs by substrate,
//! run against the Kubernetes substrate.

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

#[tokio::test(flavor = "current_thread")]
async fn kubernetes_create_reports_applied_receipt_from_wait_ready() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        register_test_worker_node, running_pod_kubernetes_client,
        substrate_with_store_client_and_proxy_port,
    };
    use pplx_space_node_api_sim::{start_sim_worker, test_worker_node_id};
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let worker = start_sim_worker().await?;
    register_test_worker_node(&db.pool, test_worker_node_id(), "10.0.0.10", "ready").await?;
    let release = insert_template_release(&db.pool, "seed", "hash-seed").await?;
    insert_template_release_tag(&db.pool, release, "seed", "latest").await?;
    let actor =
        pplx_space_accounts_store::users::get_user(&db.pool, UserId::from_uuid(SEED_USER_ID))
            .await?
            .unwrap();
    let controller =
        SandboxController::new(crate::controllers::substrate::Substrate::from_kubernetes(
            substrate_with_store_client_and_proxy_port(
                db.pool.clone(),
                running_pod_kubernetes_client(Default::default(), "127.0.0.1"),
                worker.port(),
            ),
        ));
    let request = CreateSandboxRequest {
        template: Some("seed:latest".parse()?),
        boot_mode: Some("cold".into()),
        wait_until_ready: true,
        ..pooled_create_request("cold-create", None)
    };
    let (_guard, events) = capture_applied_receipt(worker.state(), "create_completed");
    controller
        .create(
            &Db::from(db.pool.clone()),
            &actor,
            &request,
            SandboxApiMetricIdentity::native("create"),
            crate::controllers::sandbox::FederatedSandboxCreateContext::new(
                None,
                None,
                pplx_space_tenant::Tenant::Unset,
            ),
            ActivationClient::Native,
        )
        .await?;
    assert_applied_receipt(events);
    Ok(())
}

/// Twin of `postgres_failed_pooled_create_finalizes_after_claim_cleanup`,
/// renamed because the outcome differs. On direct the claim cleanup finds no
/// `node_direct`
/// endpoint to roll back through and the create finalizes by deleting the
/// row. The Kubernetes cleanup (`cleanup_failed_pooled_prepare`) marks the
/// claimed warm-pool slot `cleanup_pending` and defers to the reconciler, so
/// the rollback keeps the row for it.
#[tokio::test(flavor = "current_thread")]
async fn postgres_failed_pooled_create_defers_cleanup_to_the_reconciler() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let req = pooled_create_request("pooled-sandbox-cleanup", None);
    let template_network_policy = NetworkPolicyV1::deny_all();
    let requested_template = TemplateReference::latest(TemplateName::parse("seed").unwrap());
    let create_owner = SandboxCreateOwner::local(&actor);
    let pool_db = Db::from(db.pool.clone());
    let input = pooled_create_input(
        &pool_db,
        &req,
        &requested_template,
        &auto_lifecycle,
        &template_network_policy,
        &create_owner,
    );
    let mut claim = pooled_claim(sandbox_id, node_id);
    let release_id = insert_template_release(&db.pool, "seed", &claim.content_hash).await?;
    let pool_config_id = insert_pool_config(&db.pool, release_id).await?;
    claim.pool_slot_id =
        Some(seed_claimed_slot(&db.pool, pool_config_id, release_id, "seed", &claim).await?);
    let mut tx = pool_db.begin().await?;
    insert_pooled_sandbox(&mut tx, &input, &create_owner, &claim, "k8s").await?;
    tx.commit().await?;
    let substrate = substrate_with_store(db.pool.clone());

    let cleanup = SandboxController::rollback_failed_pooled_create_with_substrate(
        &substrate,
        &Db::from(db.pool.clone()),
        &claim,
    )
    .await?;

    let sandbox_exists = sandbox_exists(&db.pool, claim.sandbox_id).await?;

    assert_eq!(cleanup, PooledPrepareFailureCleanup::DeferredToReconciler);
    assert!(sandbox_exists);
    let (slot_state, _) = pooled_slot_and_sandbox_state(&db.pool, sandbox_id).await?;
    assert_eq!(slot_state, "cleanup_pending");
    Ok(())
}

/// A gateway that installed another policy than the adoption's refuses it.
/// The controller doesn't retry the claimed pod, whatever the template's name:
/// it marks the slot `cleanup_pending`, keeps the sandbox row and builds the
/// sandbox cold. It deletes no pod; the warm-pool sweep does.
#[rstest::rstest]
#[case::another_policy(true)]
#[case::malformed(false)]
#[tokio::test(flavor = "current_thread")]
async fn postgres_pooled_create_refused_for_its_policy_reference_marks_the_slot_once(
    #[case] parses: bool,
) -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::pooled_adoption::{
        POOLED_POD_UID, PooledInputs, SET_NETWORK_POLICY, WAKE, emit_policy_refs,
        network_policy_installed, with_reply,
    };
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        kube_status, scripted_kube_client, substrate_with_store_client_and_proxy_port,
    };
    use pplx_space_node_api_sim::{ScriptedWorkerConfig, start_scripted_worker};

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let req = pooled_create_request("pooled-reference-refused", None);
    let mut inputs = PooledInputs::new();
    inputs.create.template = "goaway".parse()?;
    let policy = inputs.create.template_policy.clone();
    let requested_template = TemplateReference::latest(TemplateName::parse("seed")?);
    let create_owner = SandboxCreateOwner::local(&actor);
    let pool_db = Db::from(db.pool.clone());
    let input = pooled_create_input(
        &pool_db,
        &req,
        &requested_template,
        &auto_lifecycle,
        &policy,
        &create_owner,
    );
    let mut claim = pooled_claim(inputs.claim.sandbox_id, NodeId::new());
    claim.pod_ip = "127.0.0.1".to_string();
    claim.pod_uid = Some(PodUid::parse(POOLED_POD_UID)?);
    let release_id = insert_template_release(&db.pool, "seed", &claim.content_hash).await?;
    let pool_config_id = insert_pool_config(&db.pool, release_id).await?;
    claim.pool_slot_id =
        Some(seed_claimed_slot(&db.pool, pool_config_id, release_id, "seed", &claim).await?);
    let mut tx = pool_db.begin().await?;
    insert_pooled_sandbox(&mut tx, &input, &create_owner, &claim, "k8s").await?;
    tx.commit().await?;
    let installed = if parses {
        format!(
            "cluster:template:goaway:generation:8:sha256:{}",
            "0".repeat(64)
        )
    } else {
        "cluster:template:goaway".to_string()
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
        inputs.accepted(),
        SET_NETWORK_POLICY,
        network_policy_installed(&policy, &installed),
    )))
    .await?;
    let (client, kube_requests) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let mut substrate =
        substrate_with_store_client_and_proxy_port(db.pool.clone(), client, worker.port);
    emit_policy_refs(&mut substrate);

    let Err(refused) = SandboxController::prepare_pooled_execution_with_retries(
        &substrate,
        SandboxApiMetricIdentity::native("create"),
        &inputs.request(),
        &claim,
        &pool_db,
        false,
        1,
    )
    .await
    else {
        panic!("the gateway installed another policy");
    };

    assert_eq!(refused.attempts, 1, "{:?}", refused.error);
    assert_eq!(refused.error.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(worker.received(SET_NETWORK_POLICY).len(), 1);
    assert!(worker.received(WAKE).is_empty());
    assert_eq!(
        pooled_prepare_failure_action(CreateBootMode::Fallthrough, &refused.error, 1),
        PooledPrepareFailureAction::FallbackToOnDemand
    );

    let cleanup = SandboxController::rollback_failed_pooled_create_with_substrate(
        &substrate, &pool_db, &claim,
    )
    .await?;

    assert_eq!(cleanup, PooledPrepareFailureCleanup::DeferredToReconciler);
    let (slot_state, lifecycle) = pooled_slot_and_sandbox_state(&db.pool, claim.sandbox_id).await?;
    assert_eq!(
        (slot_state.as_str(), lifecycle.as_str()),
        ("cleanup_pending", "paused")
    );
    let deletes = kube_requests
        .lock()
        .expect("kube log mutex poisoned")
        .iter()
        .filter(|request| request.method == axum::http::Method::DELETE)
        .count();
    assert_eq!(deletes, 0, "the sweep deletes the pod");
    Ok(())
}
