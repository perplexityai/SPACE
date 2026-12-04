use pplx_space_accounts::{NodeId, OrgId};

use pplx_space_cluster_pool::{PoolConfigOwner, PoolSlotState};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db, pg_test_db_with_max_connections};
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
use pplx_space_sql_locator::sql;

use super::*;
use crate::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationResult, PublicOperationStore,
};
use sqlx::PgPool;

use pplx_space_test_env::TestResult;

/// A template delete waits for every node whose inventory lists the
/// template: a Kubernetes node, and a Direct node while its registration is
/// live.
#[tokio::test]
async fn template_delete_inventory_query_returns_kubernetes_and_live_direct_holders() -> TestResult
{
    let db = pg_test_db().await?;
    let template = TemplateName::parse("app-runtime")?;
    insert_template(&db.pool, &template).await?;

    let direct_node = NodeId::new();
    pplx_space_direct_coordinator::create_node(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &pplx_space_direct_coordinator::DirectNodeRegistration {
            node_id: direct_node,
            name: None,
            address: Some("10.0.0.10"),
            node_api_endpoint: "http://10.0.0.10:9802",
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            state: None,
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    let k8s_node = NodeId::new();
    let mut tx = db.pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: k8s_node,
            name: &format!("worker-{k8s_node}"),
            uid: &format!("{k8s_node}-uid"),
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.12"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    for node_id in [direct_node, k8s_node] {
        insert_inventory(&db.pool, node_id, &template).await?;
    }

    let mut nodes = nodes_with_template_inventory(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &template,
    )
    .await?;
    nodes.sort_unstable();
    let mut expected = vec![direct_node, k8s_node];
    expected.sort_unstable();
    assert_eq!(nodes, expected);
    Ok(())
}

/// Disabled pool configs with no slots and disabled policies are the only
/// warm-pool rows left once an operator has followed the refusal's advice.
/// The delete removes them instead of failing on the configs' release keys
/// until its retries run out.
#[tokio::test]
async fn delete_removes_disabled_empty_pool_configs_and_policies() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("retired-pools")?;
    insert_template(&db.pool, &template).await?;
    let manual_release = insert_release(&db.pool, &template, 0x11).await?;
    let autoscaler_release = insert_release(&db.pool, &template, 0x12).await?;
    let manual =
        insert_pool_config(&db.pool, manual_release, PoolConfigOwner::Manual, false).await?;
    // The autoscaler materializes a config from the enabled policy; an
    // operator then disables the config and the policy.
    insert_policy(&db.pool, &template, true).await?;
    let store = pplx_space_cluster_pool::WarmPoolStore::new(pplx_space_postgres_pool::Db::from(
        db.pool.clone(),
    ));
    store.autoscale_configs("space-sandboxes", None).await?;
    let configs = store
        .release_configs_with_counts(&[manual_release, autoscaler_release])
        .await?;
    // The manual config's release already has the shape, so only the other
    // release gets an autoscaler config.
    let [autoscaler] = configs
        .iter()
        .filter(|config| config.managed_by == PoolConfigOwner::Autoscaler)
        .map(|config| (config.template_release_id, config.id))
        .collect::<Vec<_>>()[..]
    else {
        return Err(format!("the autoscaler materialized {configs:?}").into());
    };
    if autoscaler.0 != autoscaler_release {
        return Err("the autoscaler config is on the manual config's release".into());
    }
    let autoscaler = autoscaler.1;
    let mut tx = db.pool.begin().await?;
    pplx_space_cluster_pool::WarmPoolStore::disable_config(&mut *tx, autoscaler)
        .await?
        .ok_or("the autoscaler config exists")?;
    tx.commit().await?;
    set_policy(&db.pool, &template, false).await?;

    let operation = create_delete_operation(&db.pool, &template).await?;
    let result = DeleteTemplateOperationExecutor::new(db.pool.clone())
        .execute(&operation)
        .await;

    assert_eq!(
        result.state,
        OperationState::Succeeded,
        "{}",
        result.progress_message
    );
    assert_eq!(
        fetch_template_desired_state(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            &template
        )
        .await?,
        Some(TemplateDesiredState::Deleted)
    );
    let configs = pool_configs_present(&db.pool, &[manual, autoscaler]).await?;
    assert_eq!(configs, 0);
    // `warm_pool_policies_runtime_check` admits only `fc`, so the read's
    // runtime filter drops no row.
    let policies = pplx_space_cluster_pool::fc_warm_pool_policies(&db.pool)
        .await?
        .into_iter()
        .filter(|policy| policy.template_name == template.as_str())
        .count();
    assert_eq!(policies, 0, "a recreated template must not inherit them");
    Ok(())
}

/// A slot that commits while the delete runs gets past the up-front check
/// and is caught by the release key instead. The delete fails for good with
/// the refusal naming the slot, rather than retrying until its budget runs
/// out, and the slot is not cascaded away with its disabled config.
#[tokio::test]
async fn a_slot_committed_while_the_delete_runs_fails_it_terminally() -> TestResult {
    // The open slot transaction, the delete and the lock-wait probe.
    let db = pg_test_db_with_max_connections(3).await?;
    // The slot is warming, as the pool inserts it, or already ready.
    for (name, hash_byte, ready) in [
        ("racing-slot", 0x21, false),
        ("racing-ready-slot", 0x23, true),
    ] {
        let template = TemplateName::parse(name)?;
        insert_template(&db.pool, &template).await?;
        let release = insert_release(&db.pool, &template, hash_byte).await?;
        let config = insert_pool_config(&db.pool, release, PoolConfigOwner::Manual, false).await?;
        let operation = create_delete_operation(&db.pool, &template).await?;

        let mut slot = db.pool.begin().await?;
        if ready {
            // A slot the pool inserted warming and then marked ready, both
            // committing while the delete waits; no verb marks a slot ready
            // inside the inserting transaction, so it is written ready.
            insert_pool_slot(&mut *slot, config, release, &template, PoolSlotState::Ready).await?;
        } else {
            // The pool inserts every slot warming; any slot but a bound one is open.
            pplx_space_cluster_pool::WarmPoolStore::insert_warming_slot_tx(
                &mut *slot,
                pplx_space_cluster_pool::NewPoolSlot {
                    config_id: config,
                    template_release_id: release,
                    reserved_sandbox_id: pplx_space_sandbox_model::SandboxId::new(),
                    template_name: &template,
                    content_hash: pplx_space_content_digest::ContentHash::new(
                        pplx_space_content_digest::Digest::sha256([hash_byte; 32]),
                    ),
                    vcpu: pplx_space_execution_spec::VcpuCount::try_from_u32(2)?,
                    memory: pplx_space_byte_size::MemorySize::mib(4096)?,
                    pod_name: "warm-slot-racing",
                    pod_namespace: "space-sandboxes",
                },
            )
            .await?;
        }
        let executor = DeleteTemplateOperationExecutor::new(db.pool.clone());
        let delete = tokio::spawn(async move { executor.execute(&operation).await });
        wait_until_a_session_waits_on_a_lock(&db.pool, &delete).await?;
        slot.commit().await?;
        let result = delete.await?;

        assert_eq!(
            result.state,
            OperationState::Failed,
            "{}",
            result.progress_message
        );
        assert_eq!(result.terminal_error_code, Some(PublicErrorCode::Conflict));
        assert!(
            result.progress_message.contains("1 open warm-pool slot"),
            "{}",
            result.progress_message
        );
        assert_eq!(
            fetch_template_desired_state(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                &template
            )
            .await?,
            Some(TemplateDesiredState::Deleting)
        );
        // The refused delete left the config's only slot.
        let slots = pplx_space_cluster_pool::WarmPoolStore::new(
            pplx_space_postgres_pool::Db::from(db.pool.clone()),
        )
        .slot_counts(config)
        .await?;
        assert_eq!(slots.warming + slots.ready, 1);
    }
    Ok(())
}

/// A disabled config written after the delete's cleanup took its lock is not
/// a use the re-read counts, so the release delete's foreign-key error is
/// requeued rather than failing the operation, and the retry's cleanup
/// deletes the config.
#[tokio::test]
async fn a_disabled_config_committed_while_the_delete_runs_is_retried_away() -> TestResult {
    // The open config transaction, the delete and the lock-wait probe.
    let db = pg_test_db_with_max_connections(3).await?;
    let template = TemplateName::parse("racing-config")?;
    insert_template(&db.pool, &template).await?;
    let release = insert_release(&db.pool, &template, 0x22).await?;
    let operation = create_delete_operation(&db.pool, &template).await?;

    let mut config = db.pool.begin().await?;
    let config_id =
        insert_pool_config(&mut *config, release, PoolConfigOwner::Manual, false).await?;
    let executor = DeleteTemplateOperationExecutor::new(db.pool.clone());
    let delete = tokio::spawn({
        let executor = executor.clone();
        let operation = operation.clone();
        async move { executor.execute(&operation).await }
    });
    wait_until_a_session_waits_on_a_lock(&db.pool, &delete).await?;
    config.commit().await?;
    let result = delete.await?;

    assert_eq!(
        (result.state, result.terminal_error_code),
        (OperationState::Queued, None),
        "{}",
        result.progress_message
    );
    assert_eq!(result.retry_after, Some(TEMPLATE_DELETE_RETRY_AFTER));
    let result = executor.execute(&operation).await;
    assert_eq!(
        result.state,
        OperationState::Succeeded,
        "{}",
        result.progress_message
    );
    let configs = pool_configs_present(&db.pool, &[config_id]).await?;
    assert_eq!(configs, 0);
    Ok(())
}

/// An operation that finds its template still `present`, because the route's
/// mark never committed, checks for uses before it marks the template
/// `deleting`. A use found there fails it with the conflict a new delete gets
/// from the route, and leaves the template `present`.
#[tokio::test]
async fn an_unmarked_delete_of_a_template_in_use_leaves_it_present() -> TestResult {
    let db = pg_test_db().await?;
    let template = TemplateName::parse("unmarked-in-use")?;
    insert_template(&db.pool, &template).await?;
    insert_release(&db.pool, &template, 0x23).await?;
    insert_policy(&db.pool, &template, true).await?;
    let operation = create_delete_operation(&db.pool, &template).await?;

    let result = DeleteTemplateOperationExecutor::new(db.pool.clone())
        .execute(&operation)
        .await;

    assert_eq!(
        (result.state, result.terminal_error_code),
        (OperationState::Failed, Some(PublicErrorCode::Conflict)),
        "{}",
        result.progress_message
    );
    assert_eq!(
        fetch_template_desired_state(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            &template
        )
        .await?,
        Some(TemplateDesiredState::Present)
    );
    let error = result.terminal_error_json.ok_or("no terminal error")?;
    assert_eq!(error["reason"], "template_in_use");
    assert_eq!(error["enabled_pool_policies"], "2 vCPU/4096 MiB");
    Ok(())
}

/// How many of `ids` name a pool config. A config's release key is
/// `ON DELETE RESTRICT`, so the read's join to its release drops none.
async fn pool_configs_present(pool: &PgPool, ids: &[Uuid]) -> TestResult<usize> {
    let store = pplx_space_cluster_pool::WarmPoolStore::new(pplx_space_postgres_pool::Db::from(
        pool.clone(),
    ));
    let mut present = 0;
    for id in ids {
        if store.config_with_counts(*id).await?.is_some() {
            present += 1;
        }
    }
    Ok(present)
}

async fn wait_until_a_session_waits_on_a_lock<T>(
    pool: &PgPool,
    task: &tokio::task::JoinHandle<T>,
) -> TestResult {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
             )"
        ))
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(());
        }
        if task.is_finished() || std::time::Instant::now() >= deadline {
            return Err("the delete never waited on the uncommitted slot".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn create_delete_operation(
    pool: &PgPool,
    template: &TemplateName,
) -> TestResult<ClaimedPublicOperation> {
    let target = template.to_string();
    let created = PublicOperationStore::new(pool.clone())
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Admin,
            kind: OperationKind::DeleteTemplate,
            target_type: Some(OperationTargetType::Template),
            target_id: Some(&target),
            payload_json: DeleteTemplateOperationPayload::new(template.clone()).into_json(),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(id) = created else {
        return Err(format!("unexpected create result {created:?}").into());
    };
    Ok(claimed_delete_operation(id, template))
}

/// The claim the dispatcher hands the executor for delete operation `id`.
pub(crate) fn claimed_delete_operation(
    id: OperationId,
    template: &TemplateName,
) -> ClaimedPublicOperation {
    ClaimedPublicOperation {
        id,
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        actor_user_id: None,
        api_product: ApiProduct::Admin,
        kind: OperationKind::DeleteTemplate,
        target_type: Some(OperationTargetType::Template),
        target_id: Some(template.to_string()),
        payload: DeleteTemplateOperationPayload::new(template.clone()).into_json(),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

pub(crate) async fn insert_release(
    pool: &PgPool,
    template: &TemplateName,
    hash_byte: u8,
) -> TestResult<Uuid> {
    crate::test_support::insert_release(
        pool,
        template.as_str(),
        &format!("sha256:{}", format!("{hash_byte:02x}").repeat(32)),
    )
    .await
}

pub(crate) async fn insert_pool_config<'c>(
    executor: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    release_id: Uuid,
    owner: PoolConfigOwner,
    enabled: bool,
) -> TestResult<Uuid> {
    let mut connection = executor.acquire().await?;
    match owner {
        PoolConfigOwner::Manual => Ok(
            pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
                &mut *connection,
                release_id,
                &pplx_space_cluster_pool::ManualPoolConfigSpec {
                    vcpu: 2,
                    memory_mib: 4096,
                    disk_mib: None,
                    reset_disk_to_template_default: false,
                    target_ready_slots: 0,
                    refill_per_tick: 1,
                    max_warming_slots: 1,
                    namespace: "space-sandboxes",
                    enabled,
                    encryptable: false,
                },
            )
            .await?,
        ),
        PoolConfigOwner::Autoscaler => {
            Err("an autoscaler config comes from WarmPoolStore::autoscale_configs".into())
        }
    }
}

/// A slot in `state` on `release_id`, which must belong to `template`.
/// Returns the slot's reserved sandbox id.
pub(crate) async fn insert_pool_slot(
    executor: impl sqlx::PgExecutor<'_>,
    config_id: Uuid,
    release_id: Uuid,
    template: &TemplateName,
    state: PoolSlotState,
) -> TestResult<Uuid> {
    let reserved_sandbox_id = Uuid::now_v7();
    let inserted = sqlx::query(sql!(
        "INSERT INTO kubernetes_pool_slots (
             config_id, template_release_id, reserved_sandbox_id, template_name,
             content_hash, vcpu, memory_mib, pod_name, pod_namespace, state
         )
         SELECT $1, r.id, $3, r.template_name, r.hash, 2, 4096,
                $5, 'space-sandboxes', $6
         FROM template_releases r
         WHERE r.id = $2 AND r.template_name = $4"
    ))
    .bind(config_id)
    .bind(release_id)
    .bind(reserved_sandbox_id)
    .bind(template.as_str())
    .bind(format!("warm-slot-{reserved_sandbox_id}"))
    .bind(state.as_str())
    .execute(executor)
    .await?
    .rows_affected();
    if inserted != 1 {
        return Err(format!("release {release_id} is not a release of {template}").into());
    }
    Ok(reserved_sandbox_id)
}

pub(crate) async fn insert_policy(
    pool: &PgPool,
    template: &TemplateName,
    enabled: bool,
) -> TestResult {
    let policy = set_policy(pool, template, enabled).await?;
    // An insert stamps both columns with one `now()`; an update of an
    // existing policy restamps only `updated_at`.
    if policy.created_at != policy.updated_at {
        return Err(format!("{template} already had a 2 vCPU / 4096 MiB policy").into());
    }
    Ok(())
}

/// Write `template`'s 2 vCPU / 4096 MiB policy, `enabled` or not.
async fn set_policy(
    pool: &PgPool,
    template: &TemplateName,
    enabled: bool,
) -> TestResult<pplx_space_cluster_pool::WarmPoolPolicyRecord> {
    // The table's defaults for the fields the policy doesn't set.
    Ok(pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        pool,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: template.as_str(),
            vcpu: 2,
            memory_mib: 4096,
            disk_mib: None,
            min_ready_slots: 1,
            max_ready_slots: 2,
            refill_per_tick: 5,
            max_warming_slots: 10,
            retain_releases: 2,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            enabled,
            reset_disk_to_template_default: false,
            reset_disk_io_to_default: false,
        },
    )
    .await?)
}

async fn insert_template(pool: &PgPool, template: &TemplateName) -> TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: template.as_str(),
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or_else(|| format!("template {template} is already registered"))?;
    Ok(())
}

async fn insert_inventory(pool: &PgPool, node_id: NodeId, template: &TemplateName) -> TestResult {
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        pool,
        node_id,
        &serde_json::json!([{
            "template_name": template.as_str(),
            "content_hash": "sha256:test",
            "runtime": "fc",
        }]),
    )
    .await?;
    if accepted.len() != 1 {
        return Err(format!("the node's build of {template} was not accepted").into());
    }
    Ok(())
}
