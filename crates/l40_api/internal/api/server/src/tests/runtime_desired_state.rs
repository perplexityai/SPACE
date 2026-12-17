//! `GetNodeRuntimeDesiredState` serves the stored execution policy while its
//! setting is on, and the unretired catalog, narrowed to what the node reports
//! it knows, as a recipe to nodes in the provisioning cohort, each
//! independently, to registered nodes only. A
//! policy it can't read fails the call; a catalog it can't read only omits
//! the recipe.

use super::*;
use std::net::Ipv4Addr;

use crate::proto::{RuntimeEnvironmentDesiredPolicy, RuntimeProvisioningRecipe};
use crate::runtime_desired_state::RuntimeDesiredState;
use crate::runtime_provisioning_cohort::{RuntimeProvisioningCohort, hash_bucket};
use pplx_space_content_digest::Digest;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_execution_spec::VersionSortKey;
use pplx_space_node_api_client::MAX_RECIPE_ENVIRONMENTS;
use pplx_space_runtime_environment_catalog_store::{
    self as catalog_store, CatalogIdentity, CertificationOutcome, CertifiedEnvironment,
};
use pplx_space_runtime_environment_policy_store::{
    self as policy_store, PolicyChange, PolicyChangeReason, RuntimeEnvironmentState,
};

const NODE_IP: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 0, 0, 40);
/// Where the nodes that publish catalog rows are registered, apart from the
/// nodes under test.
const PUBLISHER_IP: std::net::Ipv4Addr = std::net::Ipv4Addr::new(192, 0, 2, 250);

fn environment(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

fn change() -> PolicyChange {
    PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("runtime desired state test").expect("valid reason"),
    }
}

async fn insert_worker(pool: &sqlx::PgPool) -> TestResult<NodeId> {
    let id = NodeId::new();
    insert_data_plane_worker_node(pool, id, &NODE_IP.to_string()).await?;
    Ok(id)
}

async fn insert_node(pool: &sqlx::PgPool, role: &str) -> TestResult<NodeId> {
    Ok(NodeId::from_uuid(
        insert_k8s_node(pool, NODE_IP, role).await?,
    ))
}

fn request(node_id: NodeId) -> Request<GetNodeRuntimeDesiredStateRequest> {
    request_as(node_id, Some(ProtoNodeRole::Worker))
}

fn request_as(
    node_id: NodeId,
    role: Option<ProtoNodeRole>,
) -> Request<GetNodeRuntimeDesiredStateRequest> {
    request_from_node(
        GetNodeRuntimeDesiredStateRequest {
            node_id: node_id.to_string(),
            role: role.map(|role| role as i32),
        },
        NODE_IP.into(),
    )
}

/// Catalog rows for `environments`, written as a node publish writes them:
/// a node of its own certifies each, in that order.
async fn certify(
    pool: &sqlx::PgPool,
    environments: impl IntoIterator<Item = EnvironmentReference>,
) -> TestResult {
    let publisher = NodeId::new();
    let name = format!("catalog-publisher-{publisher}");
    let mut registration = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *registration,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: publisher,
            name: &name,
            uid: &format!("{name}-uid"),
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some(&PUBLISHER_IP.to_string()),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    registration.commit().await?;
    let version_sort_key = VersionSortKey::new(vec![1, 17, 0])?;
    let certified: Vec<_> = environments
        .into_iter()
        .map(|reference| CertifiedEnvironment {
            reference,
            identity: Some(CatalogIdentity {
                runtime: "firecracker".to_owned(),
                runtime_version: "1.17.0".to_owned(),
                kernel_version: "6.1.155".to_owned(),
                state_format_name: "firecracker-snapshot".to_owned(),
                state_format_version: "12.0.0".to_owned(),
            }),
            version_sort_key: Some(version_sort_key.clone()),
            upgrade_edges: std::collections::BTreeSet::new(),
            memory_edges: std::collections::BTreeSet::new(),
        })
        .collect();
    let mut tx = pool.begin().await?;
    let outcome =
        catalog_store::record_node_certifications(&mut *tx, publisher, &certified).await?;
    tx.commit().await?;
    (outcome == CertificationOutcome::Recorded)
        .then_some(())
        .ok_or("the certification wrote no catalog row")?;
    Ok(())
}

/// Retire `environment` as an operator does, by setting `retired_at` by hand:
/// no release writes it.
async fn retire(pool: &sqlx::PgPool, environment: EnvironmentReference) -> TestResult {
    let retired = sqlx::query(sql!(
        "UPDATE runtime_environments SET retired_at = now() WHERE environment_ref = $1"
    ))
    .bind(environment.to_string())
    .execute(pool)
    .await?
    .rows_affected();
    (retired == 1)
        .then_some(())
        .ok_or("no catalog row to retire")?;
    Ok(())
}

/// e2, e5 and e7 certified, e6 retired, published out of order. `write_policy`
/// blocks e2 and gives e5 and e7 no state; installation ignores both.
async fn write_catalog(pool: &sqlx::PgPool) -> TestResult {
    for byte in [7, 6, 5, 2] {
        certify(pool, [environment(byte)]).await?;
    }
    retire(pool, environment(6)).await
}

fn catalog_recipe() -> Option<RuntimeProvisioningRecipe> {
    Some(RuntimeProvisioningRecipe {
        required_environments: vec![
            environment(2).to_string(),
            environment(5).to_string(),
            environment(7).to_string(),
        ],
    })
}

fn cohort(canary_nodes: &[&str], percent: u8) -> RuntimeProvisioningCohort {
    RuntimeProvisioningCohort::Enabled {
        canary_nodes: canary_nodes.iter().map(|node| (*node).to_owned()).collect(),
        percent,
    }
}

fn admit_every_node() -> RuntimeProvisioningCohort {
    cohort(&[], 100)
}

/// Default e0, deprecated e1, blocked e2, legacy off.
async fn write_policy(pool: &sqlx::PgPool) -> TestResult {
    let mut tx = pool.begin().await?;
    policy_store::set_default(&mut *tx, environment(0), &change()).await?;
    policy_store::set_environment_state(
        &mut *tx,
        environment(1),
        RuntimeEnvironmentState::Deprecated,
        &change(),
    )
    .await?;
    policy_store::set_environment_state(
        &mut *tx,
        environment(2),
        RuntimeEnvironmentState::Blocked,
        &change(),
    )
    .await?;
    policy_store::set_legacy_unbound_allowed(&mut *tx, false, &change()).await?;
    tx.commit().await?;
    Ok(())
}

/// A state this binary doesn't know, as a newer binary could write.
async fn insert_unreadable_state(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO runtime_environment_states (environment_ref, state, reason)
         VALUES ($1, 'retired', 'written by a newer binary')"
    ))
    .bind(environment(3).to_string())
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn both_settings_off_serve_neither_and_never_read_the_policy() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;
    // A policy row the store can't read would fail an enabled call; disabled
    // must not touch the policy at all.
    insert_unreadable_state(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.execution_policy, None);
    assert_eq!(response.recipe, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn enabled_serves_the_stored_policy() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(
        response.execution_policy,
        Some(RuntimeEnvironmentDesiredPolicy {
            generation: 4,
            default_environment_ref: Some(environment(0).to_string()),
            executing_environment_refs: vec![
                environment(0).to_string(),
                environment(1).to_string(),
            ],
            legacy_unbound_allowed: Some(false),
            upgrade_on_restore_enabled: Some(false),
        })
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn enabled_bootstrap_policy_leaves_every_setting_to_the_node() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(
        response.execution_policy,
        Some(RuntimeEnvironmentDesiredPolicy {
            generation: 0,
            default_environment_ref: None,
            executing_environment_refs: Vec::new(),
            legacy_unbound_allowed: None,
            upgrade_on_restore_enabled: Some(false),
        })
    );
    Ok(())
}

async fn set_upgrade_on_restore(pool: &sqlx::PgPool, enabled: bool) -> TestResult<u64> {
    let mut tx = pool.begin().await?;
    let generation =
        policy_store::set_upgrade_on_restore_enabled(&mut *tx, enabled, None, &change()).await?;
    tx.commit().await?;
    Ok(generation)
}

async fn served_policy(
    fixture: &ClusterFixture,
    node_id: NodeId,
) -> TestResult<RuntimeEnvironmentDesiredPolicy> {
    Ok(fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner()
        .execution_policy
        .ok_or("the enabled setting serves a policy")?)
}

#[tokio::test(flavor = "current_thread")]
async fn upgrade_on_restore_is_served_with_the_generation_that_set_it() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;

    let enabled = set_upgrade_on_restore(&fixture.db.pool, true).await?;
    let served = served_policy(&fixture, node_id).await?;
    assert_eq!(
        (served.generation, served.upgrade_on_restore_enabled),
        (enabled, Some(true))
    );
    assert_eq!(
        served.default_environment_ref,
        Some(environment(0).to_string())
    );

    let disabled = set_upgrade_on_restore(&fixture.db.pool, false).await?;
    assert!(disabled > enabled);
    let served = served_policy(&fixture, node_id).await?;
    assert_eq!(
        (served.generation, served.upgrade_on_restore_enabled),
        (disabled, Some(false))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_upgrade_on_restore_is_omitted_and_the_rest_still_served() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;
    set_upgrade_on_restore(&fixture.db.pool, true).await?;
    // A newer binary's shape this one can't read, after it was enabled.
    for unreadable in [r#"{"upgrade_on_restore_enabled": "true"}"#, r#"[true]"#] {
        sqlx::query(sql!(
            "UPDATE runtime_environment_policy SET config = $1::jsonb WHERE singleton"
        ))
        .bind(unreadable)
        .execute(&fixture.db.pool)
        .await?;
        let served = served_policy(&fixture, node_id).await?;
        assert_eq!(served.upgrade_on_restore_enabled, None, "{unreadable}");
        assert_eq!(
            served.default_environment_ref,
            Some(environment(0).to_string()),
            "{unreadable}"
        );
        assert_eq!(served.legacy_unbound_allowed, Some(false), "{unreadable}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unregistered_node_is_refused() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;

    let status = fixture
        .service
        .get_node_runtime_desired_state(request(NodeId::new()))
        .await
        .expect_err("an unregistered node must be refused");
    assert_eq!(status.code(), Code::NotFound);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_policy_fails_the_call() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;
    insert_unreadable_state(&fixture.db.pool).await?;

    let status = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await
        .expect_err("an unknown stored state must fail the call");
    assert_eq!(status.code(), Code::Internal);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_admitted_node_with_an_empty_catalog_gets_an_empty_recipe() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    // Present and empty: a recipe that requires nothing, not an absent one.
    assert_eq!(
        response.recipe,
        Some(RuntimeProvisioningRecipe {
            required_environments: Vec::new(),
        })
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_recipe_lists_every_unretired_environment_whatever_its_policy() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());
    // The recipe doesn't change what executes.
    assert_eq!(
        response
            .execution_policy
            .map(|policy| policy.executing_environment_refs),
        Some(vec![environment(0).to_string(), environment(1).to_string()])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn builders_get_the_worker_recipe() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_node(&fixture.db.pool, "builder").await?;
    write_catalog(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request_as(node_id, Some(ProtoNodeRole::Builder)))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cluster_nodes_get_no_recipe_but_the_policy() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_node(&fixture.db.pool, "cluster").await?;
    write_catalog(&fixture.db.pool).await?;
    // No hint: the registered role decides.
    let response = fixture
        .service
        .get_node_runtime_desired_state(request_as(node_id, None))
        .await?
        .into_inner();
    assert_eq!(response.recipe, None);
    assert!(response.execution_policy.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_catalog_omits_the_recipe_but_serves_the_policy() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_policy(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;
    // The catalog read fails: its pool can't hand out a connection.
    let unreachable_catalog =
        sqlx::PgPool::connect_lazy_with((*fixture.db.pool.connect_options()).clone());
    unreachable_catalog.close().await;
    fixture.service = fixture
        .service
        .clone()
        .with_runtime_catalog_pool(unreachable_catalog);

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, None);
    assert_eq!(
        response
            .execution_policy
            .map(|policy| policy.executing_environment_refs),
        Some(vec![environment(0).to_string(), environment(1).to_string()])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_policy_setting_alone_serves_no_recipe() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, None);
    assert!(response.execution_policy.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_recipe_setting_alone_serves_no_policy_and_never_reads_it() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;
    insert_unreadable_state(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());
    assert_eq!(response.execution_policy, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_outside_the_cohort_gets_no_recipe() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = insert_worker(&fixture.db.pool).await?;
    fixture.service.runtime_provisioning_cohort = cohort(&["another-node"], 0);
    write_catalog(&fixture.db.pool).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_percentage_admits_nodes_by_their_hash() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    write_catalog(&fixture.db.pool).await?;
    // One node in the lower half of the buckets and one in the upper half.
    // Bounded, so a hash that ignores the node ID fails here instead of
    // spinning: 1,000 draws all on one side has odds of 2^-999.
    let ids: Vec<NodeId> = (0..1_000).map(|_| NodeId::new()).collect();
    let low = *ids
        .iter()
        .find(|id| hash_bucket(**id) < 50)
        .expect("a node in the lower half");
    let high = *ids
        .iter()
        .find(|id| hash_bucket(**id) >= 50)
        .expect("a node in the upper half");
    let nodes = [
        (low, Ipv4Addr::new(10, 0, 0, 41)),
        (high, Ipv4Addr::new(10, 0, 0, 42)),
    ];
    for (id, address) in nodes {
        insert_data_plane_worker_node(&fixture.db.pool, id, &address.to_string()).await?;
    }
    let call = |service: &ClusterApiService, (id, address): (NodeId, Ipv4Addr)| {
        let request = request_from_node(
            GetNodeRuntimeDesiredStateRequest {
                node_id: id.to_string(),
                role: Some(ProtoNodeRole::Worker as i32),
            },
            address.into(),
        );
        let service = service.clone();
        async move {
            service
                .get_node_runtime_desired_state(request)
                .await
                .map(|response| response.into_inner().recipe)
        }
    };
    let [low, high] = nodes;

    fixture.service.runtime_provisioning_cohort = cohort(&[], 50);
    for _ in 0..3 {
        assert_eq!(call(&fixture.service, low).await?, catalog_recipe());
        assert_eq!(call(&fixture.service, high).await?, None);
    }
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    assert_eq!(call(&fixture.service, low).await?, catalog_recipe());
    assert_eq!(call(&fixture.service, high).await?, catalog_recipe());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_canary_matches_by_kubernetes_node_name_or_node_id() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = insert_worker(&fixture.db.pool).await?;
    super::substrate_scope::name_k8s_node(
        &fixture.db.pool,
        node_id,
        pplx_space_node_model::NodeRole::Worker,
        "canary-worker-a",
        "canary-worker-a-uid",
        None,
    )
    .await?;
    write_catalog(&fixture.db.pool).await?;
    fixture.service.runtime_provisioning_cohort = cohort(&["canary-worker-a"], 0);

    let by_name = |name: &str| {
        request_from_node(
            GetNodeRuntimeDesiredStateRequest {
                node_id: name.to_owned(),
                role: Some(ProtoNodeRole::Worker as i32),
            },
            NODE_IP.into(),
        )
    };
    let response = fixture
        .service
        .get_node_runtime_desired_state(by_name("canary-worker-a"))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());

    // Listed by node ID, it matches while the node reports its name.
    fixture.service.runtime_provisioning_cohort = cohort(&[&node_id.to_string()], 0);
    let response = fixture
        .service
        .get_node_runtime_desired_state(by_name("canary-worker-a"))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_catalog_over_the_recipe_limit_omits_the_recipe_but_serves_the_policy() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_desired_state = RuntimeDesiredState::Enabled;
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;
    let count = u8::try_from(MAX_RECIPE_ENVIRONMENTS + 1)?;
    certify(&fixture.db.pool, (0..count).map(environment)).await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, None);
    assert!(response.execution_policy.is_some());

    // At the limit the recipe is served.
    retire(&fixture.db.pool, environment(0)).await?;
    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    let recipe = response.recipe.expect("a recipe at the limit is served");
    assert_eq!(recipe.required_environments.len(), MAX_RECIPE_ENVIRONMENTS);
    Ok(())
}

/// The catalog read must use `runtime_catalog_db`, not `db`. Pinned
/// behaviourally: the injected pool points at a database whose catalog has
/// rows while the service's own pool points at one whose catalog is empty, so
/// only a read on the injected pool lists them.
#[tokio::test(flavor = "current_thread")]
async fn the_catalog_read_uses_the_runtime_catalog_pool() -> TestResult {
    let Some(main) = cluster_fixture().await? else {
        return Ok(());
    };
    let Some(sideline) = cluster_fixture().await? else {
        return Ok(());
    };
    write_catalog(&sideline.db.pool).await?;
    let node_id = insert_worker(&main.db.pool).await?;
    let mut service = main
        .service
        .clone()
        .with_runtime_catalog_pool(sideline.db.pool.clone());
    service.runtime_provisioning_cohort = admit_every_node();

    let response = service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(response.recipe, catalog_recipe());
    Ok(())
}

/// The node's last complete inventory, reporting `known` as its build's known
/// environments.
async fn report_known(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    known: &[EnvironmentReference],
) -> TestResult {
    let known: Vec<String> = known.iter().map(ToString::to_string).collect();
    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id,
            reported_window_secs: Some(150.0),
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: Some("complete"),
            execution_policy: None,
            default_window_secs: 150.0,
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Record {
                usable: &[],
                known: &known,
            },
        },
    )
    .await?;
    pplx_space_node_registration_store::direct::admin_node::<serde_json::Value, serde_json::Value>(
        pool, node_id,
    )
    .await?
    .ok_or("no nodes row")?
    .status_observed_at
    .ok_or("the publication wrote no snapshot")?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_that_reports_its_known_environments_installs_only_those() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    let node_id = insert_worker(&fixture.db.pool).await?;
    write_catalog(&fixture.db.pool).await?;
    // e6 is retired and e9 isn't in the catalog: neither is installed.
    report_known(
        &fixture.db.pool,
        node_id,
        &[environment(5), environment(6), environment(9)],
    )
    .await?;

    let response = fixture
        .service
        .get_node_runtime_desired_state(request(node_id))
        .await?
        .into_inner();
    assert_eq!(
        response.recipe,
        Some(RuntimeProvisioningRecipe {
            required_environments: vec![environment(5).to_string()],
        })
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_cluster_catalog_over_the_limit_still_serves_nodes_that_know_fewer() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.runtime_provisioning_cohort = admit_every_node();
    // Two node builds, say two architectures, each certifying its own half.
    let count = u8::try_from(MAX_RECIPE_ENVIRONMENTS + 8)?;
    certify(&fixture.db.pool, (0..count).map(environment)).await?;
    let half: Vec<_> = (0..count)
        .filter(|byte| byte % 2 == 0)
        .map(environment)
        .collect();
    let reporting = insert_worker(&fixture.db.pool).await?;
    report_known(&fixture.db.pool, reporting, &half).await?;

    let recipe = fixture
        .service
        .get_node_runtime_desired_state(request(reporting))
        .await?
        .into_inner()
        .recipe
        .expect("a node knowing fewer than the limit gets its recipe");
    assert_eq!(recipe.required_environments.len(), half.len());
    Ok(())
}
