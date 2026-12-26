use super::*;
use crate::ClusterApiService;
use crate::proto::cluster_api_server::ClusterApi;
use crate::sandbox_quarantine_store;
use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{pg_test_db, try_pg_test_db};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateVisibility,
};
use pplx_space_template_store::templates::{self, NewTemplate};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

#[path = "../tests/support/published_state.rs"]
mod support;
use support::*;

#[test]
fn published_fork_artifact_origin_maps_to_the_core_vocabulary() {
    assert_eq!(
        published_artifact_origin(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Fork as i32)
            .unwrap(),
        ArtifactOrigin::Fork
    );
}

async fn register_inventory_template(pool: &PgPool) -> TestResult {
    register_template_named(pool, "code-runtime").await
}

async fn register_template_named(pool: &PgPool, name: &str) -> TestResult {
    ClusterApiService::new(pool.clone())
        .register_template(crate::tests::publisher_request(
            crate::RegisterTemplateRequest {
                system_publication_grant_id: None,
                tenant_publication_grant_id: None,
                name: name.to_string(),
                description: None,
                org_id: None,
            },
        ))
        .await?;
    Ok(())
}

/// The organization the database fixture seeds.
fn seed_org() -> OrgId {
    OrgId::from_uuid(Uuid::from_u128(1))
}

fn code_runtime() -> TestResult<TemplateName> {
    Ok(TemplateName::parse("code-runtime")?)
}

/// Insert the `code-runtime` template row owned by `org_id`, in
/// `desired_state`, as release registration inserts one, with the
/// column's default `generic` visibility.
async fn insert_code_runtime_template(
    pool: &PgPool,
    org_id: Option<OrgId>,
    desired_state: TemplateDesiredState,
) -> TestResult {
    templates::insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name: "code-runtime",
            description: None,
            org_id,
            visibility: TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::deny_all(),
            desired_state,
        },
    )
    .await?
    .ok_or("a code-runtime template row already exists")?;
    Ok(())
}

/// The sandbox row's stored lifecycle, unparsed.
async fn stored_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(
        pplx_space_sandbox_store::debug_reads::record(pool, sandbox_id)
            .await?
            .ok_or("no sandbox row")?
            .lifecycle,
    )
}

/// Open an sbx-manager `pause_failed` quarantine episode for the row, entered
/// from `started` and last observed on `node_id`, as the published-quarantine
/// writer records one.
async fn insert_pause_failed_quarantine(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    pplx_space_sandbox_quarantine_store::published_quarantine::upsert_states(
        pool,
        node_id,
        SandboxQuarantineNextAction::RequiresOperatorAttention,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "from_lifecycle": "started",
            "failure_reason": null,
            "source": SandboxQuarantineSource::SbxManager.as_str(),
            "reason_code": SandboxQuarantineReasonCode::PauseFailed.as_str(),
            "quarantine_id": Uuid::now_v7(),
        }]),
    )
    .await?;
    Ok(())
}

/// Insert a cold create's `k8s` row for `sandbox_id` and record the node its
/// substrate placed it on, as a create does before it finalizes: `creating`,
/// unplaced, active on `node_id` and with no target node.
async fn insert_cold_create_placed(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_create(pool, sandbox_id, None).await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id).await?;
    Ok(())
}

/// Insert a fork's `k8s` create, which restores a disk under `operation_id`'s
/// ten-minute lease, and place it on `node_id` as its pod's schedule does.
async fn insert_fork_create_placed(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    operation_id: Uuid,
) -> TestResult {
    insert_create(pool, sandbox_id, Some((operation_id, 600))).await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(
        &mut *pool.acquire().await?,
        sandbox_id,
        node_id,
    )
    .await?;
    Ok(())
}

/// Insert an unplaced `k8s` create: `creating`, or `restoring` under
/// `restore_lease`'s token for its seconds.
async fn insert_create(
    pool: &PgPool,
    sandbox_id: SandboxId,
    restore_lease: Option<(Uuid, i64)>,
) -> TestResult {
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: OrgId::from_uuid(support::TEST_ORG_ID),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        restore_lease.map(|(token, _)| token),
        restore_lease.map_or(0, |(_, seconds)| seconds),
    )
    .await?;
    Ok(())
}

/// Finish [`insert_cold_create_placed`]'s create as `started` on `node_id`,
/// with `command_ready` saying whether the guest's command API answered
/// before the create stopped waiting. The row keeps no target node: only
/// the substrate's placement wrote one, and a cold create records none.
async fn finalize_cold_create_started(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    command_ready: bool,
) -> TestResult {
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        command_ready,
        None,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the create's finalize was refused").into());
    }
    Ok(())
}

/// Claim the fence of the sandbox's active generation-7 execution, which
/// tracks pod `pod-uid-7` and has no route, for `attempt` toward
/// `target_state`, as a legacy resident's Wake claims it: the attempt holds
/// the fence for five minutes and no route is published yet.
async fn claim_activation_attempt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    attempt: Uuid,
    target_state: &str,
) -> TestResult {
    pplx_space_sandbox_store::k8s_executions::activation_fence::claim_attempt_adopting_legacy_route(
        &mut *pool.acquire().await?,
        sandbox_id,
        7,
        SandboxActivationAttemptId::from_uuid(attempt),
        target_state,
        300,
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}: no routeless active execution to claim"))?;
    Ok(())
}

/// [`claim_activation_attempt`], then publish the attempt as the execution's
/// route, as the Wake does once the node acknowledged it.
async fn set_activation_attempt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    attempt: Uuid,
    target_state: &str,
) -> TestResult {
    claim_activation_attempt(pool, sandbox_id, attempt, target_state).await?;
    pplx_space_sandbox_store::k8s_executions::activation_fence::publish_acknowledged_legacy_route(
        pool,
        sandbox_id,
        7,
        SandboxActivationAttemptId::from_uuid(attempt),
        "pod-uid-7",
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}: the attempt's route was not published"))?;
    Ok(())
}

fn template_state() -> PublishedTemplateState {
    PublishedTemplateState {
        template: "code-runtime".to_string(),
        present: true,
        content_hash: Some("sha256:abc".to_string()),
        runtime: Some("fc".to_string()),
        arch: Some("x86_64".to_string()),
        built_at: Some("2026-05-07T00:00:00Z".to_string()),
        artifact_size_bytes: Some(1234),
        cache_size_bytes: Some(2345),
        has_base_snapshot: true,
        base_snapshot_size_bytes: Some(5678),
        pool_target: Some(3),
        pool_current: 2,
        pool_pending: 1,
        ensure_base_snapshot: Some(true),
        snapshot_vcpu: Some(2),
        snapshot_memory_mib: Some(1024),
        vcpu: Some(4),
        memory_mib: Some(4096),
        disk_size_mb: Some(20480),
        ..PublishedTemplateState::default()
    }
}

#[test]
fn unknown_recovery_owner_and_future_schema_preserve_known_fields() {
    let local_quarantine_id = Uuid::now_v7();
    let state = PublishedSandboxState {
        quarantine_recovery: Some(
            pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
                schema_version: 2,
                local_quarantine_id: local_quarantine_id.to_string(),
                observed_owner: i32::MAX,
                attempt_count: 7,
                next_attempt_at: Some(timestamp(1_786_800_000)),
                degraded: false,
            },
        ),
        ..PublishedSandboxState::default()
    };

    let QuarantineRecoveryProjectionState::Observed(observation) =
        quarantine_recovery_projection(&state).unwrap()
    else {
        panic!("an unknown owner must not degrade otherwise valid evidence");
    };
    assert_eq!(observation.local_quarantine_id, local_quarantine_id);
    assert_eq!(observation.schema_version, 2);
    assert_eq!(
        observation.observed_owner,
        QuarantineRecoveryObservedOwner::Unspecified
    );
    assert_eq!(observation.attempt_count, 7);
    assert_eq!(
        observation.next_attempt_at.as_deref(),
        Some("2026-08-15T13:20:00Z")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn execution_metadata_and_node_capabilities_are_queryable() -> TestResult {
    use pplx_space_execution_common::proto::{
        ArtifactComponentInstallation, NodeExecutionInventory, RuntimeInstallation,
        StateFormatCapability,
    };

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    register_inventory_template(&db.pool).await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    let execution = test_execution();
    let inventory = NodeExecutionInventory {
        policy: None,
        runtimes: vec![RuntimeInstallation {
            runtime: Some(execution.runtime().into()),
            supported_guests: vec![execution.guest().into()],
            state_formats: execution
                .state_format()
                .into_iter()
                .map(|identity| StateFormatCapability {
                    identity: Some(identity.into()),
                    can_create: true,
                    can_load: true,
                })
                .collect(),
            version_sort_key: Vec::new(),
        }],
        components: execution
            .components()
            .iter()
            .map(|component| ArtifactComponentInstallation {
                component: Some(component.into()),
                default_for_new: true,
                legacy_default: true,
            })
            .collect(),
        environments: None,
    };
    let mut template = template_state();
    template.execution = Some((&execution).into());
    let mut sandbox = published_sandbox_state(sandbox_id, "started");
    sandbox.execution = Some((&execution).into());

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let observation =
        crate::execution_observation::prepare(&mut tx, node_id, None, Some(&inventory)).await?;
    crate::execution_observation::publish(&mut tx, observation).await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_template_states(&mut tx, node_id, NodeRole::Builder, &[template]).await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[sandbox]).await?;
    tx.commit().await?;

    let installations = pplx_space_node_execution_inventory_store::list_installations_with_guests(
        &db.pool,
        &[node_id],
    )
    .await?;
    let runtime_version = &installations
        .first()
        .ok_or("the node reports no runtime installation")?
        .runtime_version;
    assert_eq!(runtime_version, "1.15.1");
    let template_component_role: String =
        sqlx::query_scalar("SELECT role_key FROM node_template_components WHERE node_id = $1")
            .bind(node_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(template_component_role, "");
    let sandbox_state_format =
        pplx_space_sandbox_teardown::observed_states::last_published_execution(
            &db.pool, sandbox_id,
        )
        .await?
        .ok_or("the sandbox's node published no execution")?
        .state_format_version;
    assert_eq!(sandbox_state_format.as_deref(), Some("9.0.0"));
    let restore_candidates: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT runtime.node_id)
         FROM node_runtime_installations runtime
         JOIN node_runtime_state_formats state_format
           ON state_format.node_id = runtime.node_id
          AND state_format.runtime = runtime.runtime
          AND state_format.runtime_version = runtime.runtime_version
         WHERE runtime.runtime = 'fc'
           AND state_format.state_format_name = 'firecracker-snapshot'
           AND state_format.can_load IS TRUE",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(restore_candidates, 1);
    Ok(())
}

/// The physical row version (`ctid`) of the `code-runtime` `sha256:abc`
/// component row `node_id` publishes. Any write of the row, even one that
/// leaves its values as they were, gives it a new version.
async fn component_row_version(pool: &PgPool, node_id: NodeId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT ctid::TEXT
         FROM node_template_components
         WHERE node_id = $1
           AND template_name = 'code-runtime'
           AND content_hash = 'sha256:abc'
         ORDER BY kind, role_key"
    ))
    .bind(node_id)
    .fetch_one(pool)
    .await?)
}

/// The physical row version (`ctid`) of `node_id`'s `code-runtime`
/// inventory row, as [`component_row_version`] reads a component's.
async fn inventory_row_version(pool: &PgPool, node_id: NodeId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT ctid::TEXT
         FROM node_template_inventory
         WHERE node_id = $1 AND template_name = 'code-runtime'"
    ))
    .bind(node_id)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_template_publish_does_not_rewrite_node_template_inventory() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    register_inventory_template(&db.pool).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;

    let mut state = template_state();
    state.execution = Some((&test_execution()).into());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_template_states(&mut tx, node_id, NodeRole::Builder, &[state.clone()]).await?;
    tx.commit().await?;
    assert_eq!(accepted, 1);

    let component_ctid = component_row_version(&db.pool, node_id).await?;
    let inventory_ctid = inventory_row_version(&db.pool, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_template_states(&mut tx, node_id, NodeRole::Builder, &[state]).await?;
    tx.commit().await?;
    assert_eq!(accepted, 1);

    assert_eq!(
        inventory_row_version(&db.pool, node_id).await?,
        inventory_ctid,
        "unchanged publish should not rewrite the inventory row"
    );

    let current_component_ctid = component_row_version(&db.pool, node_id).await?;
    assert_eq!(
        current_component_ctid, component_ctid,
        "unchanged publish should not rewrite component rows"
    );
    Ok(())
}

/// A template report whose policy carries a forward rule still publishes the
/// template, but leaves the template's observed policy and apply failure as
/// they were. A later rule-free report records its policy and clears the
/// failure, which shows both writes would otherwise run. A malformed rule is
/// dropped the same way, without failing a sibling template in its report.
#[tokio::test(flavor = "current_thread")]
async fn a_template_policy_with_forward_rules_is_not_recorded_as_observed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    register_inventory_template(&db.pool).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let element = "template:code-runtime";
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
    let report = |template: &str,
                  policy: pplx_space_net_common::proto::NetworkPolicyV1,
                  generation: u64| PublishedTemplateState {
        template: template.to_string(),
        execution: Some((&test_execution()).into()),
        network_policy: Some(policy),
        network_policy_generation: generation,
        ..template_state()
    };
    let publish_states = |states: Vec<PublishedTemplateState>| {
        let pool = db.pool.clone();
        async move {
            let mut tx = Db::from(pool).begin().await?;
            let accepted =
                publish_template_states(&mut tx, node_id, NodeRole::Builder, &states).await?;
            tx.commit().await?;
            TestResult::<u64>::Ok(accepted)
        }
    };
    let publish = |policy: &pplx_space_net_common::NetworkPolicyV1, generation: u64| {
        publish_states(vec![report(
            "code-runtime",
            pplx_space_net_common::proto::NetworkPolicyV1::from(policy),
            generation,
        )])
    };
    let observed_at = |element: &'static str| {
        let pool = db.pool.clone();
        async move {
            let status = pplx_space_sandbox_teardown::test_support::facet_status(
                &pool,
                node_id,
                pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
                element,
            )
            .await?
            .ok_or("no template network-policy observation")?;
            TestResult::<_>::Ok((status.observed_generation, status.observed_payload))
        }
    };
    let observed = || observed_at(element);
    let apply_failed = || {
        let pool = db.pool.clone();
        async move {
            TestResult::<bool>::Ok(
                sqlx::query_scalar(sql!(
                    "SELECT EXISTS (
                     SELECT 1 FROM node_facet_conditions
                     WHERE node_id = $1 AND facet = $2 AND element = $3
                       AND condition_type = 'ApplyFailed'
                 )"
                ))
                .bind(node_id)
                .bind(pplx_space_state_reconciliation::FACET_NETWORK_POLICY)
                .bind(element)
                .fetch_one(&pool)
                .await?,
            )
        }
    };

    let rule_free = pplx_space_net_common::NetworkPolicyV1::deny_all();
    assert_eq!(publish(&rule_free, 1).await?, 1);
    let before = observed().await?;
    assert_eq!(before.0, Some(1));
    assert!(before.1.is_some());
    pplx_space_sandbox_teardown::conditions::record_apply_failed(
        &db.pool,
        node_id,
        pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
        Some(element),
        "synthetic failure",
    )
    .await?;

    assert_eq!(publish(&forwarding, 2).await?, 1);
    assert_eq!(observed().await?, before);
    assert!(apply_failed().await?);

    assert_eq!(publish(&rule_free, 3).await?, 1);
    assert_eq!(observed().await?.0, Some(3));
    assert!(!apply_failed().await?);

    register_template_named(&db.pool, "sibling-runtime").await?;
    let mut malformed = pplx_space_net_common::proto::NetworkPolicyV1::from(&forwarding);
    for rule in &mut malformed.egress_forward_rules {
        rule.target = None;
    }
    let accepted = publish_states(vec![
        report("code-runtime", malformed, 4),
        report(
            "sibling-runtime",
            pplx_space_net_common::proto::NetworkPolicyV1::from(&rule_free),
            1,
        ),
    ])
    .await?;
    assert_eq!(accepted, 2);
    assert_eq!(observed().await?.0, Some(3));
    assert_eq!(observed_at("template:sibling-runtime").await?.0, Some(1));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_publish_does_not_reactivate_deleted_template() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;

    insert_code_runtime_template(&db.pool, Some(seed_org()), TemplateDesiredState::Deleted).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_template_states(&mut tx, node_id, NodeRole::Builder, &[template_state()]).await?;
    tx.commit().await?;
    assert_eq!(accepted, 1);

    let desired_state = templates::desired_state(&db.pool, &code_runtime()?)
        .await?
        .ok_or("no code-runtime template row")?;
    assert_eq!(desired_state, "deleted");

    let inventory_count = pplx_space_node_template_inventory_store::node_template_build_count(
        &db.pool,
        node_id,
        "code-runtime",
    )
    .await?;
    assert_eq!(inventory_count, 1);

    Ok(())
}

/// Node publication must never write `template_releases`: the rows are
/// fleet-shared, and any per-node write to them holds row locks until the
/// whole publish transaction commits, convoying other publishers.
/// `RegisterTemplateRelease` is the only writer of release execution
/// metadata. Covers both row states a publish could have touched: a release
/// with no metadata (the removed backfill would have filled it) and one whose
/// metadata disagrees with the publish (the old projection would have
/// rewritten it). Both must keep their values and their physical rows (ctid).
#[tokio::test(flavor = "current_thread")]
async fn template_publish_never_writes_template_releases() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_code_runtime_template(&db.pool, None, TemplateDesiredState::Present).await?;
    // One release with no metadata, one whose sentinel metadata disagrees
    // with what the node publishes.
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for (hash, execution_metadata) in [
        ("sha256:abc", None),
        (
            "sha256:def",
            Some(serde_json::json!({"guest": {"architecture": "aarch64"}, "sentinel": true})),
        ),
    ] {
        pplx_space_template_release_store::registration::insert_release(
            &mut tx,
            "code-runtime",
            "fc",
            hash,
            None,
            execution_metadata.as_ref(),
        )
        .await?
        .ok_or("the code-runtime release conflicts with one already registered")?;
    }
    tx.commit().await?;
    // The template gets its owner after its releases were registered, so
    // both stay owner-less, as releases registered before a template was
    // assigned to an organization do.
    templates::update_visibility(
        &db.pool,
        "code-runtime",
        TemplateVisibility::Generic,
        Some(seed_org()),
    )
    .await?;
    if templates::owner(&db.pool, &code_runtime()?).await? != Some(Some(seed_org())) {
        return Err("the code-runtime template did not take its owner".into());
    }
    let before: Vec<(String, Option<serde_json::Value>, String)> = sqlx::query_as(sql!(
        "SELECT hash, execution_metadata, ctid::TEXT FROM template_releases
         WHERE template_name = 'code-runtime' ORDER BY hash"
    ))
    .fetch_all(&db.pool)
    .await?;

    let mut state = template_state();
    state.execution = Some((&test_execution()).into());
    let mut second = template_state();
    second.content_hash = Some("sha256:def".to_string());
    second.execution = Some((&test_execution()).into());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_template_states(&mut tx, node_id, NodeRole::Builder, &[state, second]).await?;
    tx.commit().await?;

    let after: Vec<(String, Option<serde_json::Value>, String)> = sqlx::query_as(sql!(
        "SELECT hash, execution_metadata, ctid::TEXT FROM template_releases
         WHERE template_name = 'code-runtime' ORDER BY hash"
    ))
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(
        before, after,
        "publish must leave template_releases untouched, values and physical rows alike"
    );
    assert_eq!(after[0].1, None, "the metadata-less release must stay NULL");
    assert_eq!(
        after[1].1.as_ref().map(|m| m["sentinel"].clone()),
        Some(serde_json::json!(true))
    );
    Ok(())
}

#[test]
fn worker_template_publish_strips_template_metadata() {
    let row = template_state_row(&template_state(), false).unwrap();

    assert_eq!(row["template_name"], "code-runtime");
    assert_eq!(row["content_hash"], "sha256:abc");
    assert_eq!(row["has_base_snapshot"], true);
    assert_eq!(row["base_snapshot_size_bytes"], 5678);
    assert_eq!(row["pool_target"], 3);
    assert_eq!(row["pool_current"], 2);
    assert_eq!(row["pool_pending"], 1);

    assert!(row["runtime"].is_null());
    assert!(row["arch"].is_null());
    assert!(row["built_at"].is_null());
    assert!(row["artifact_size_bytes"].is_null());
    assert_eq!(row["cache_size_bytes"], 2345);
    assert!(row["default_auto_lifecycle_json"].is_null());
    assert!(row["ensure_base_snapshot"].is_null());
    assert!(row["snapshot_vcpu"].is_null());
    assert!(row["snapshot_memory_mib"].is_null());
    assert!(row["vcpu"].is_null());
    assert!(row["memory_mib"].is_null());
    assert!(row["disk_size_mb"].is_null());
}

#[test]
fn builder_template_publish_includes_template_metadata() {
    let row = template_state_row(&template_state(), true).unwrap();

    assert_eq!(row["runtime"], "fc");
    assert_eq!(row["arch"], "x86_64");
    assert_eq!(row["built_at"], "2026-05-07T00:00:00Z");
    assert_eq!(row["artifact_size_bytes"], 1234);
    assert_eq!(row["cache_size_bytes"], 2345);
    assert_eq!(row["ensure_base_snapshot"], true);
    assert_eq!(row["snapshot_vcpu"], 2);
    assert_eq!(row["snapshot_memory_mib"], 1024);
    assert_eq!(row["vcpu"], 4);
    assert_eq!(row["memory_mib"], 4096);
    assert_eq!(row["disk_size_mb"], 20480);
}

#[test]
fn template_first_seen_refs_cover_template_policy_facets() {
    let refs = template_policy_reconcile_refs_for_new_templates(&[
        "code-runtime".to_string(),
        "code-runtime".to_string(),
    ]);

    assert_eq!(
        refs,
        vec![
            (FACET_TEMPLATE_DESIRED_STATE, "code-runtime".to_string()),
            (
                FACET_TEMPLATE_BASE_SNAPSHOT_POLICY,
                "code-runtime".to_string()
            ),
            (FACET_NETWORK_POLICY, "template:code-runtime".to_string()),
        ]
    );
}

#[test]
fn sandbox_first_seen_refs_cover_sandbox_policy_facets() {
    let sandbox_id = Uuid::parse_str("018f6d61-181a-7a40-8f62-6a70a61fb630").unwrap();
    let refs = sandbox_policy_reconcile_refs_for_new_sandboxes(&[
        SandboxId::from_uuid(sandbox_id),
        SandboxId::from_uuid(sandbox_id),
    ]);

    assert_eq!(
        refs,
        vec![
            (
                FACET_SANDBOX_DESIRED_STATE,
                "018f6d61-181a-7a40-8f62-6a70a61fb630".to_string()
            ),
            (
                FACET_NETWORK_POLICY,
                "sandbox:018f6d61-181a-7a40-8f62-6a70a61fb630".to_string()
            ),
        ]
    );
}

/// How many `code-runtime` component rows `node_id` has, and how many
/// observed-status rows it has for element `template:code-runtime`, under
/// any facet.
async fn template_component_and_facet_rows(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<(i64, i64)> {
    use pplx_space_sandbox_teardown::observed_status::{
        ObservedStatusKey, greatest_key, keys_in_window,
    };

    let components = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*) FROM node_template_components
         WHERE node_id = $1 AND template_name = 'code-runtime'"
    ))
    .bind(node_id)
    .fetch_one(pool)
    .await?;
    // Every key of `node_id` with a non-empty element sorts after
    // `(node_id, "", "")`, so the window from there through the table's
    // greatest key holds each of the node's rows, whatever its facet.
    let after = ObservedStatusKey {
        node_id,
        facet: String::new(),
        element: String::new(),
    };
    let facet_rows = match greatest_key(pool).await? {
        Some(through) => keys_in_window(pool, &after, &through, i64::MAX)
            .await?
            .iter()
            .filter(|key| key.node_id == node_id && key.element == "template:code-runtime")
            .count(),
        None => 0,
    };
    Ok((components, i64::try_from(facet_rows)?))
}

#[tokio::test(flavor = "current_thread")]
async fn inventory_cannot_register_unknown_template() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let mut state = template_state();
    state.execution = Some((&test_execution()).into());
    state.network_policy_generation = 1;
    state.network_policy = Some(pplx_space_net_common::proto::NetworkPolicyV1 {
        version: pplx_space_net_common::proto::NetworkPolicyVersion::V1 as i32,
        egress_default_action: pplx_space_net_common::proto::EgressDefaultAction::Deny as i32,
        ..pplx_space_net_common::proto::NetworkPolicyV1::default()
    });

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_template_states(
        &mut tx,
        node_id,
        NodeRole::Builder,
        std::slice::from_ref(&state),
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted, 0);
    let template_rows = i64::from(
        templates::owner(&db.pool, &code_runtime()?)
            .await?
            .is_some(),
    );
    let (components, facet_observations) =
        template_component_and_facet_rows(&db.pool, node_id).await?;
    let before = (
        template_rows,
        pplx_space_node_template_inventory_store::node_template_build_count(
            &db.pool,
            node_id,
            "code-runtime",
        )
        .await?,
        components,
        facet_observations,
    );
    assert_eq!(before, (0, 0, 0, 0));

    register_inventory_template(&db.pool).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_template_states(&mut tx, node_id, NodeRole::Builder, &[state]).await?;
    tx.commit().await?;

    assert_eq!(accepted, 1);
    let org_id = templates::owner(&db.pool, &code_runtime()?)
        .await?
        .ok_or("no code-runtime template row")?
        .map(OrgId::as_uuid);
    let (components, facet_observations) =
        template_component_and_facet_rows(&db.pool, node_id).await?;
    let after = (
        org_id,
        pplx_space_node_template_inventory_store::node_template_build_count(
            &db.pool,
            node_id,
            "code-runtime",
        )
        .await?,
        components,
        facet_observations,
    );
    assert_eq!(after, (None, 1, 1, 1));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_publish_does_not_adopt_unowned_template() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_code_runtime_template(&db.pool, None, TemplateDesiredState::Present).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_template_states(&mut tx, node_id, NodeRole::Builder, &[template_state()]).await?;
    tx.commit().await?;

    assert_eq!(accepted, 1);
    let org_id = templates::owner(&db.pool, &code_runtime()?)
        .await?
        .ok_or("no code-runtime template row")?;
    assert_eq!(org_id, None);
    Ok(())
}

/// Node publication moves a row's lifecycle only out of its convergence
/// sources, swept over every stored lifecycle, both reports and both
/// substrates. A `stopped` report converges `started`, `paused`, `suspended`,
/// `stopping` and `restoring` to `stopped`; a `started` report (without an
/// activation receipt) promotes only `restoring`, so it never moves a
/// `stopped` row. A control-plane write of `started` over a sandbox that is
/// in fact stopped is therefore corrected by the next publication, while a
/// `stopped` row whose sandbox runs is not. Both compare the lifecycle
/// trimmed and lower-cased. `space` rows have no Kubernetes
/// execution to route; `k8s` rows carry a routable one, so routability does
/// not mask the lifecycle filter for either.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn node_publication_converges_only_from_its_source_lifecycles(
    #[values("space", "k8s")] managed_by: &str,
    #[values("started", "stopped")] published: &str,
) -> TestResult {
    use pplx_space_sandbox_model::SandboxLifecycle as L;

    /// What a `started` and a `stopped` report leave in a row stored as `stored`.
    fn after_reports(stored: L) -> (L, L) {
        match stored {
            L::Restoring => (L::Started, L::Stopped),
            L::Started | L::Paused | L::Suspended | L::Stopping => (stored, L::Stopped),
            L::Created
            | L::Creating
            | L::Starting
            | L::Pausing
            | L::Resuming
            | L::Suspending
            | L::Stopped
            | L::Deleting
            | L::Checkpointing
            | L::Quarantined
            | L::Failed => (stored, stored),
        }
    }

    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let cases = StoredSandboxLifecycle::all()
        .iter()
        .map(|&stored| match stored {
            StoredSandboxLifecycle::Live(lifecycle) => {
                let (after_started, after_stopped) = after_reports(lifecycle);
                (
                    stored.as_str(),
                    after_started.as_str(),
                    after_stopped.as_str(),
                )
            }
            // The stored tombstone; no report moves it.
            StoredSandboxLifecycle::Deleted => (stored.as_str(), stored.as_str(), stored.as_str()),
        })
        // Values outside the vocabulary. Both convergences compare
        // `LOWER(TRIM(lifecycle))`, so a padded member of their source sets
        // converges like the canonical one; an unknown value is in neither.
        .chain([
            (" Restoring ", "started", "stopped"),
            (" Suspended ", " Suspended ", "stopped"),
            ("bogus", "bogus", "bogus"),
        ]);
    let mut mismatches = Vec::new();
    for (stored, after_started, after_stopped) in cases {
        let expected = if published == "started" {
            after_started
        } else {
            after_stopped
        };
        let sandbox_id = SandboxId::new();
        insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, stored, managed_by)
            .await?;
        if managed_by == "k8s" {
            insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.1")).await?;
        }

        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let outcome = publish_sandbox_states(
            &mut tx,
            node_id,
            &[published_sandbox_state(sandbox_id, published)],
        )
        .await?;
        tx.commit().await?;

        let lifecycle = stored_lifecycle(&db.pool, sandbox_id).await?;
        if (outcome.accepted, lifecycle.as_str()) != (1, expected) {
            mismatches.push(format!(
                "{managed_by} {stored} published as {published}: expected {expected}, \
                 observed {lifecycle} (accepted {})",
                outcome.accepted
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_finalizes_driver_crashed_suspend() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.30")).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.execution_generation = Some(1);
    published.pod_uid = Some("pod-uid-1".to_string());
    published.current_local_artifact_id = Some(local_artifact_id.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
    published.state_changed_at = Some(timestamp(1_234_567));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let outcome = publish_sandbox_states(&mut tx, node_id, &[published]).await?;
    tx.commit().await?;

    // The driver-crashed suspend must finalize: `suspended`/inactive
    // execution, with the current local artifact pinned to exactly the
    // published one (a run-varying UUID, asserted inline via redaction).
    insta::assert_yaml_snapshot!(
        sandbox_execution_artifact_row(&db.pool, sandbox_id).await?,
        {
            ".current_local_artifact_id" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(local_artifact_id.to_string().as_str()),
                    "finalized suspend must pin the published local artifact"
                );
                "[artifact_id]"
            }),
        }
    );
    assert_eq!(
        outcome.post_commit_state_convergence,
        vec![crate::published_state::StateConvergenceSample {
            state: "suspended".to_string(),
            changed_at: time::OffsetDateTime::from_unix_timestamp(1_234_567)?,
        }]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn post_selection_execution_identity_change_blocks_exact_finalization() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.32")).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("no sandbox row to lock")?;
    // The Kubernetes pod tracker records the pod without its UID, under the
    // execution's row lock alone, not the sandbox row lock the finalization
    // holds.
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &db.pool,
        sandbox_id,
        1,
        None,
        Some("100.64.0.32"),
    )
    .await?
    {
        return Err("no active execution at generation 1 to record a pod on".into());
    }
    let projected = apply_suspended_k8s_finalization(
        &mut tx,
        &[SuspendedCaptureFinalizationCandidate {
            sandbox_id,
            clear_marker: false,
            published_artifact: Some(sandbox_quarantine_store::PublishedSuspendArtifact {
                id: LocalArtifactId::new(),
                kind: ArtifactKind::Full,
                origin: ArtifactOrigin::Suspend,
            }),
            published_execution_identity: Some(
                sandbox_quarantine_store::PublishedExecutionIdentity {
                    generation: ExecutionGeneration::new(1)?,
                    pod_uid: PodUid::parse("pod-uid-1")?,
                    pod_uid_was_missing: false,
                },
            ),
            captured_artifact: None,
        }],
    )
    .await?;
    assert!(projected.is_empty());
    tx.commit().await?;

    // A post-selection identity change must block exact finalization:
    // lifecycle stays `suspending` and the original execution stays
    // `active`/`running`.
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

// This file is loaded through `#[path]`, so a bare `mod` would resolve beside
// it in `src/` rather than under `published_state_tests/`.
#[path = "published_state_tests/first_seen_enqueue.rs"]
mod first_seen_enqueue;
#[path = "published_state_tests/lifecycle_writers.rs"]
mod lifecycle_writers;
#[path = "published_state_tests/published_status.rs"]
mod published_status;
