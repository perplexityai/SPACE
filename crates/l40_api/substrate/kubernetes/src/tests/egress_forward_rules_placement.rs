//! Placement of a Pod whose network policy has egress forward rules: only on
//! nodes that publish the forward-rules label, as the Pod's required affinity,
//! the restore shortlist, the cold-create capacity count and the placement
//! check before a Pod is built each decide it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::{
    EGRESS_FORWARD_RULES_NODE_LABEL, EGRESS_FORWARD_RULES_NODE_LABEL_VALUE, SandboxPodConfigValues,
    build_sandbox_pod, egress_forward_rules_requirement,
};
use pplx_space_sandbox_test_fixtures::aged;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::fetch_sandbox;
use uuid::Uuid;

use super::*;
use crate::adapter::{NetworkSlotCapacityPreflight, network_slot_capacity_preflight};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const URI: &str = "s3://space-test/suspend-snapshots/forward-rules?region=us-east-1";

/// A schedulable sandbox node with `slots` network slots, labeled with the
/// forward-rules label when `publishes`.
fn node(name: &str, publishes: bool, slots: u64) -> Arc<k8s_openapi::api::core::v1::Node> {
    node_in(&SandboxPodConfigValues::default(), name, publishes, slots)
}

fn node_in(
    config: &SandboxPodConfigValues,
    name: &str,
    publishes: bool,
    slots: u64,
) -> Arc<k8s_openapi::api::core::v1::Node> {
    let mut labels = config.base_node_selector().into_labels();
    if publishes {
        labels.insert(
            EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
            EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
        );
    }
    node_with_network_slots(name, labels, Some(slots), None, true, false)
}

/// A substrate whose Node cache holds `nodes`, synced when `nodes_ready`.
fn substrate_with_node_cache(
    nodes: &[Arc<k8s_openapi::api::core::v1::Node>],
    nodes_ready: bool,
) -> KubernetesSubstrate {
    substrate_with_node_cache_and_config(nodes, nodes_ready, SandboxPodConfigValues::default())
}

/// A policy with one egress forward rule.
pub(crate) fn forward_rules_policy() -> Result<pplx_space_net_common::NetworkPolicyV1, BoxError> {
    let mut policy = pplx_space_net_common::NetworkPolicyV1::deny_all();
    policy.tls_interception = pplx_space_net_common::TlsInterception::On;
    policy.egress.allow = vec![
        pplx_space_net_common::EgressDestinationV1::Domain("api.example.test".parse()?).into(),
    ];
    policy.egress.forward_rules = vec![pplx_space_net_common::EgressForwardRuleV1 {
        rule_id: "r1".into(),
        destination: pplx_space_net_common::NetworkCredentialDestinationV1::new(
            "api.example.test".parse()?,
            None,
            None,
        )?,
        target: pplx_space_net_common::EgressForwardTargetV1::new(
            "proxy.example.net".parse()?,
            None,
            None,
        )?,
        credential_header_bindings: vec![pplx_space_net_common::CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "00000000-0000-4000-8000-000000000001".parse()?,
        }],
    }];
    Ok(policy)
}

/// Whether every required node-affinity term of `pod` carries the
/// forward-rules requirement.
fn pod_requires_forward_rules(pod: &k8s_openapi::api::core::v1::Pod) -> bool {
    let requirement = egress_forward_rules_requirement();
    let terms = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .map(|selector| selector.node_selector_terms.clone())
        .unwrap_or_default();
    !terms.is_empty()
        && terms.iter().all(|term| {
            term.match_expressions
                .as_deref()
                .unwrap_or_default()
                .contains(&requirement)
        })
}

/// The same `pod` as JSON, as the API received it.
pub(super) fn created_pod_requires_forward_rules(pod: &serde_json::Value) -> bool {
    serde_json::from_value::<k8s_openapi::api::core::v1::Pod>(pod.clone())
        .is_ok_and(|pod| pod_requires_forward_rules(&pod))
}

#[test]
fn the_capacity_count_counts_only_labeled_nodes_for_forward_rules() {
    let config = SandboxPodConfigValues::default();
    let full_labeled = node("labeled", true, 1);
    let free_unlabeled = node("unlabeled", false, 8);
    let pods = [sandbox_pod_on_node("sandbox-a", "labeled", 1, "Running")];
    let (_, indexes, _) =
        sandbox_pod_view::seeded_sandbox_pod_cache(pods.iter().map(|pod| (**pod).clone()));
    let nodes = vec![full_labeled, free_unlabeled];

    assert_eq!(
        network_slot_capacity_preflight(&nodes, &indexes.network_slots, &config, false),
        NetworkSlotCapacityPreflight::Available,
        "without forward rules the unlabeled node's free slots count"
    );
    assert_eq!(
        network_slot_capacity_preflight(&nodes, &indexes.network_slots, &config, true),
        NetworkSlotCapacityPreflight::Full,
        "with forward rules only the full labeled node counts"
    );
    assert_eq!(
        network_slot_capacity_preflight(
            &[node("unlabeled", false, 8)],
            &NodeNetworkSlots::default(),
            &config,
            true
        ),
        NetworkSlotCapacityPreflight::Unknown,
        "no labeled node leaves nothing to count"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_placement_check_needs_a_labeled_node_once_the_node_cache_is_warm() {
    let sandbox_id = SandboxId::new();
    let unlabeled_only = substrate_with_node_cache(&[node("unlabeled", false, 8)], true);
    let refused = unlabeled_only
        .egress_forward_rules_placement(sandbox_id, None, None, None)
        .expect_err("no node publishes the label");
    assert!(
        matches!(&refused, SubstrateError::Unavailable { message }
            if message.contains(EGRESS_FORWARD_RULES_NODE_LABEL)),
        "{refused:?}"
    );

    let mut unschedulable_labels = SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    unschedulable_labels.insert(
        EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
        EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
    );
    let cordoned = node_with_network_slots(
        "labeled-cordoned",
        unschedulable_labels,
        Some(8),
        None,
        true,
        true,
    );
    substrate_with_node_cache(&[cordoned], true)
        .egress_forward_rules_placement(sandbox_id, None, None, None)
        .expect_err("an unschedulable labeled node doesn't count");

    let mixed = substrate_with_node_cache(
        &[node("unlabeled", false, 8), node("labeled", true, 8)],
        true,
    );
    mixed
        .egress_forward_rules_placement(sandbox_id, None, None, None)
        .expect("a labeled node places it");

    let cold = substrate_with_node_cache(&[node("unlabeled", false, 8)], false);
    cold.egress_forward_rules_placement(sandbox_id, None, None, None)
        .expect("a cold Node cache leaves placement to the Pod's affinity");
}

#[tokio::test(flavor = "current_thread")]
async fn a_pinned_pod_is_refused_on_a_cached_node_without_the_label() {
    let sandbox_id = SandboxId::new();
    let substrate = substrate_with_node_cache(
        &[node("unlabeled", false, 8), node("labeled", true, 8)],
        true,
    );

    let refused = substrate
        .egress_forward_rules_placement(sandbox_id, Some("unlabeled"), None, None)
        .expect_err("the pinned node doesn't publish the label");
    assert!(
        matches!(&refused, SubstrateError::Unavailable { message } if message.contains("node unlabeled")),
        "{refused:?}"
    );
    substrate
        .egress_forward_rules_placement(sandbox_id, Some("labeled"), None, None)
        .expect("a labeled node places it");
    substrate
        .egress_forward_rules_placement(sandbox_id, Some("not-in-the-cache"), None, None)
        .expect("kubelet stays the backstop for a node the cache doesn't have");
    substrate_with_node_cache(&[node("unlabeled", false, 8)], false)
        .egress_forward_rules_placement(sandbox_id, Some("unlabeled"), None, None)
        .expect("a cold Node cache keeps the pin");
}

/// The Pod's required affinity, the restore shortlist and the cold-create
/// capacity count decide on one node set the same way: only labeled nodes,
/// and only for a Pod whose policy has forward rules.
#[tokio::test(flavor = "current_thread")]
async fn the_affinity_shortlist_and_capacity_count_agree_on_one_node_set() {
    let config = SandboxPodConfigValues {
        restore_source_node_hard_pin: true,
        ..SandboxPodConfigValues::default()
    };
    let mut nodes = vec![
        node_in(&config, "labeled-a", true, 8),
        node_in(&config, "labeled-b", true, 8),
    ];
    for idx in 0..20 {
        nodes.push(node_in(&config, &format!("unlabeled-{idx}"), false, 8));
    }
    let substrate = substrate_with_node_cache_and_config(&nodes, true, config.clone());
    let labeled = |name: &str| name.starts_with("labeled-");

    let unrestricted =
        substrate.restore_node_shortlist(SandboxId::new(), "source-node", None, None, false);
    assert!(
        unrestricted
            .iter()
            .any(|name| name.starts_with("unlabeled-")),
        "{unrestricted:?}"
    );

    let shortlist =
        substrate.restore_node_shortlist(SandboxId::new(), "source-node", None, None, true);
    assert_eq!(shortlist[0], "source-node", "the source stays first");
    assert!(
        shortlist.iter().any(|name| name == "labeled-a")
            && shortlist.iter().any(|name| name == "labeled-b"),
        "{shortlist:?}"
    );
    assert!(
        shortlist[1..].iter().all(|name| labeled(name)),
        "unlabeled fallbacks must not occupy shortlist slots: {shortlist:?}"
    );

    let counted: Vec<_> = nodes
        .iter()
        .filter(|node| {
            network_slot_capacity_preflight(
                std::slice::from_ref(*node),
                &NodeNetworkSlots::default(),
                &config,
                true,
            ) == NetworkSlotCapacityPreflight::Available
        })
        .filter_map(|node| node.metadata.name.clone())
        .collect();
    assert_eq!(counted, ["labeled-a", "labeled-b"]);

    let sandbox = test_sandbox_with_lifecycle("suspended");
    let execution = SandboxExecutionRow {
        generation: 2,
        pod_name: "space-sbx-forward-rules-g2".to_string(),
        pod_uid: None,
        pod_materialized: false,
        state: ActiveExecutionState::Creating,
        create_age_expired: false,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
        activation_attempt_id: None,
        route_activation_id: None,
    };
    let owner = pplx_space_accounts::SandboxOwner::platform_user(sandbox.user_id);
    let restore_pod = |egress_forward_rules| {
        let request = substrate.sandbox_pod_request(
            &sandbox,
            &execution,
            crate::pod_ops::SandboxPodRequestInputs {
                sandbox_owner: &owner,
                auto_lifecycle_json: "{}",
                network_policy_json: "{}",
                network_policy_generation: 0,
                expected_network_policy_ref: None,
                egress_forward_rules,
                node_group_placement: None,
                environment: None,
                client_id: None,
            },
            PodCreateContext::Restore(RestoreContext::UserRestore {
                suspend_restore_storage_uri: Some(URI),
                suspend_restore_source_node: Some("source-node"),
                direct_node_name: None,
                preferred_node_name: Some("source-node"),
                runtime_upgrade: None,
            }),
        );
        build_sandbox_pod(&sandbox_pod_config(&substrate.k8s), request)
    };
    let pod = restore_pod(true);
    assert!(pod_requires_forward_rules(&pod), "{pod:?}");
    let names: Vec<String> = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .map(|selector| {
            selector
                .node_selector_terms
                .iter()
                .flat_map(|term| term.match_fields.clone().unwrap_or_default())
                .flat_map(|field| field.values.unwrap_or_default())
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(names.first().map(String::as_str), Some("source-node"));
    let rendered_names: std::collections::BTreeSet<&str> =
        names.iter().map(String::as_str).collect();
    assert_eq!(
        rendered_names,
        std::collections::BTreeSet::from(["source-node", "labeled-a", "labeled-b"]),
        "the Pod's ORed name terms must include source-node and both labeled fallback nodes: {names:?}"
    );
    assert!(!pod_requires_forward_rules(&restore_pod(false)));
}

/// A cold create whose policy has forward rules is refused, retryably, when
/// no node publishes the label, before anything is written.
#[tokio::test(flavor = "current_thread")]
async fn a_cold_create_with_forward_rules_needs_a_labeled_node() -> Result<(), BoxError> {
    let actor = pplx_space_substrate::ActorRef::new(
        pplx_space_accounts::UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
        pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
        pplx_space_accounts::Email::parse("forward-rules-create@example.com")?,
    );
    let template = pplx_space_template_model::TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("sha256:seed"),
        boot_mode: pplx_space_substrate::CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = BTreeMap::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled();
    let template_network_policy = pplx_space_net_common::NetworkPolicyV1::default();
    let forward_rules = forward_rules_policy()?;
    let request = |sandbox_id| CreateExecutionRequest {
        metric_identity: SandboxApiMetricIdentity::native("create"),
        sandbox_id,
        actor: &actor,
        template_ref: &template_ref,
        resources: &resources,
        disk_io_limits: Default::default(),
        env: &env,
        auto_lifecycle: &auto_lifecycle,
        network_policy_override: Some(&forward_rules),
        network_policy_generation: 1,
        template_network_policy: &template_network_policy,
        template_network_policy_generation: 1,
        restore_from: None,
        wait_until_ready: false,
        command_ready_wait: None,
        volume_encryption: false,
        node_pool: None,
        gpu: None,
        client_id: None,
        memory_declared: false,
    };

    let refused = substrate_with_node_cache(&[node("unlabeled", false, 8)], true)
        .create_execution(request(SandboxId::new()))
        .await
        .err()
        .ok_or("a create with no labeled node must be refused")?;
    assert!(
        matches!(&refused, SubstrateError::Unavailable { message }
            if message.contains(EGRESS_FORWARD_RULES_NODE_LABEL)),
        "{refused:?}"
    );

    // With a labeled node the create gets past placement, to the closed test
    // pool (so the store fails immediately without attempting network access).
    let closed_pool =
        sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://unused@localhost/unused")?;
    closed_pool.close().await;
    let mut past_substrate = substrate_with_node_cache(&[node("labeled", true, 8)], true);
    past_substrate.store = crate::store::K8sStore::new(
        closed_pool,
        "space".to_string(),
        pplx_space_substrate::ActivationClientAttribution::default(),
    );
    let past_placement = past_substrate
        .create_execution(request(SandboxId::new()))
        .await
        .err();
    assert!(
        !matches!(&past_placement, Some(SubstrateError::Unavailable { message })
            if message.contains(EGRESS_FORWARD_RULES_NODE_LABEL)),
        "{past_placement:?}"
    );
    Ok(())
}

/// A cold create pinned to node pool `a`, whose only labeled node is in pool
/// `b`, is refused by the check on its rendered Pod: no Pod is created and the
/// sandbox keeps no active execution. With the labeled node in pool `a`, the
/// create sends one Pod.
#[tokio::test(flavor = "current_thread")]
async fn a_cold_create_needs_a_labeled_node_in_its_node_pool() -> Result<(), BoxError> {
    let actor = pplx_space_substrate::ActorRef::new(
        pplx_space_accounts::UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
        pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
        pplx_space_accounts::Email::parse("forward-rules-pool@example.com")?,
    );
    let template = pplx_space_template_model::TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("sha256:seed"),
        boot_mode: pplx_space_substrate::CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = BTreeMap::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled();
    let template_network_policy = pplx_space_net_common::NetworkPolicyV1::default();
    let forward_rules = forward_rules_policy()?;
    let node_pool = pplx_space_node_model::NodePoolName::parse("a")?;
    let request = |sandbox_id| CreateExecutionRequest {
        metric_identity: SandboxApiMetricIdentity::native("create"),
        sandbox_id,
        actor: &actor,
        template_ref: &template_ref,
        resources: &resources,
        disk_io_limits: Default::default(),
        env: &env,
        auto_lifecycle: &auto_lifecycle,
        network_policy_override: Some(&forward_rules),
        network_policy_generation: 1,
        template_network_policy: &template_network_policy,
        template_network_policy_generation: 1,
        restore_from: None,
        wait_until_ready: false,
        command_ready_wait: None,
        volume_encryption: false,
        node_pool: Some(&node_pool),
        gpu: None,
        client_id: None,
        memory_declared: false,
    };

    for (labeled_node_pool, pods_sent) in [("b", 0), ("a", 1)] {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let mut labeled = (*node("labeled", true, 8)).clone();
        labeled.metadata.labels.get_or_insert_default().insert(
            pplx_space_sandbox_pod::SANDBOX_PLACEMENT_POOL_LABEL_KEY.to_string(),
            labeled_node_pool.to_string(),
        );
        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let substrate = crate::test_fixtures::substrate_with_store_client_proxy_port_pods_and_nodes(
            pool.clone(),
            crate::test_fixtures::mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
            pplx_space_sandbox_pod::DEFAULT_SANDBOX_PROXY_PORT,
            Vec::new(),
            vec![labeled],
        );
        let sandbox_id = SandboxId::new();
        insert_unplaced_k8s_sandbox(&pool, sandbox_id, "creating").await?;
        // The Pod carries the sandbox's stored policy, read after the claim.
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET network_policy_override_json = $1,
                    network_policy_generation = 1
              WHERE id = $2"
        ))
        .bind(serde_json::to_value(&forward_rules)?)
        .bind(sandbox_id)
        .execute(&pool)
        .await?;

        // A create that sends its Pod goes on to wait for it; the Pod count
        // is all this case reads.
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            substrate.create_execution(request(sandbox_id)),
        )
        .await;
        let pods = captured_pod_creates.lock().expect("capture mutex").len();
        assert_eq!(pods, pods_sent, "labeled node in pool {labeled_node_pool}");
        if pods_sent == 0 {
            let refused = result
                .map_err(|_| "a refused create returns at once")?
                .err()
                .ok_or("a create with no labeled node in its pool must be refused")?;
            assert!(
                matches!(&refused, SubstrateError::Unavailable { message }
                    if message.contains(EGRESS_FORWARD_RULES_NODE_LABEL)),
                "{refused:?}"
            );
            substrate.task_tracker.close();
            substrate.task_tracker.wait().await;
            let active = crate::test_fixtures::execution_rows(&pool, sandbox_id)
                .await?
                .into_iter()
                .filter(|row| row.active)
                .count();
            assert_eq!(active, 0, "the refused create keeps no active execution");
        }
    }
    Ok(())
}

/// A suspended sandbox with forward rules, a ready checkpoint at [`URI`], and
/// a substrate whose synced Node cache holds `nodes`.
async fn suspended_forward_rules_sandbox(
    pool: &sqlx::PgPool,
    nodes: Vec<k8s_openapi::api::core::v1::Node>,
) -> Result<
    (
        SandboxId,
        KubernetesSubstrate,
        Arc<Mutex<Vec<serde_json::Value>>>,
    ),
    BoxError,
> {
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "suspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1,
                network_policy_generation = 4
          WHERE id = $2"
    ))
    .bind(serde_json::to_value(forward_rules_policy()?)?)
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(pool, sandbox_id, URI, 0, Uuid::now_v7())
        .await?;
    let creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = substrate_with_store_client_proxy_port_pods_and_nodes(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&creates)),
        DEFAULT_SANDBOX_PROXY_PORT,
        Vec::new(),
        nodes,
    );
    Ok((sandbox_id, substrate, creates))
}

async fn wake(
    substrate: &KubernetesSubstrate,
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<Result<(), SubstrateError>, BoxError> {
    wake_within(substrate, pool, sandbox_id, Duration::from_secs(1)).await
}

async fn wake_within(
    substrate: &KubernetesSubstrate,
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    timeout: Duration,
) -> Result<Result<(), SubstrateError>, BoxError> {
    let sandbox = fetch_sandbox(pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    Ok(substrate
        .wake_execution_with_metric_identity(
            &sandbox,
            timeout,
            SandboxApiMetricIdentity::ecw("connect"),
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .map(|_| ()))
}

async fn lease_held(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> Result<bool, BoxError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT restore_lease_token IS NOT NULL AND restore_lease_expires_at > NOW()
           FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

async fn creating_executions(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<usize, BoxError> {
    Ok(execution_rows(pool, sandbox_id)
        .await?
        .iter()
        .filter(|execution| execution.active && execution.state == "creating")
        .count())
}

fn is_placement_refusal(error: &SubstrateError) -> bool {
    matches!(error, SubstrateError::Unavailable { message }
        if message.contains(EGRESS_FORWARD_RULES_NODE_LABEL))
}

/// A fresh restore with no labeled node is refused before its Pod, and goes
/// back to `suspended` with its lease and execution claim given back, so a
/// later retry restores it once a node is labeled.
#[tokio::test(flavor = "current_thread")]
async fn a_fresh_restore_with_no_labeled_node_reverts_to_suspended() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let unlabeled = (*node("unlabeled", false, 8)).clone();
    let (sandbox_id, substrate, creates) =
        suspended_forward_rules_sandbox(&db.pool, vec![unlabeled]).await?;

    let error = wake(&substrate, &db.pool, sandbox_id)
        .await?
        .expect_err("no node publishes the label");

    assert!(is_placement_refusal(&error), "{error:?}");
    assert!(creates.lock().unwrap().is_empty(), "no Pod was created");
    let lifecycle = super::runtime_upgrade_dispatch::read_until_settled(
        || sandbox_lifecycle(&db.pool, sandbox_id),
        |lifecycle| lifecycle == "suspended",
    )
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert!(!lease_held(&db.pool, sandbox_id).await?);
    assert_eq!(creating_executions(&db.pool, sandbox_id).await?, 0);

    let labeled = (*node("labeled", true, 8)).clone();
    let relabeled = substrate_with_store_client_proxy_port_pods_and_nodes(
        db.pool.clone(),
        mock_kubernetes_client(Arc::clone(&creates)),
        DEFAULT_SANDBOX_PROXY_PORT,
        Vec::new(),
        vec![labeled],
    );
    let retried = wake(&relabeled, &db.pool, sandbox_id).await?;
    assert!(
        !retried.as_ref().is_err_and(is_placement_refusal),
        "{retried:?}"
    );
    let creates = creates.lock().unwrap();
    let [pod] = creates.as_slice() else {
        panic!("expected one Pod create, got {}", creates.len());
    };
    assert!(created_pod_requires_forward_rules(pod), "{pod}");
    Ok(())
}

/// A restore that takes over a claim an earlier attempt left `restoring` is
/// refused the same way, stays `restoring` (only a fresh claim goes back to
/// `suspended`), and gives its lease back so the next retry claims at once.
#[tokio::test(flavor = "current_thread")]
async fn a_taken_over_restore_with_no_labeled_node_keeps_restoring_and_frees_its_lease()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let unlabeled = (*node("unlabeled", false, 8)).clone();
    let (sandbox_id, substrate, creates) =
        suspended_forward_rules_sandbox(&db.pool, vec![unlabeled]).await?;
    substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    aged::restore_lease_lapsed(&db.pool, sandbox_id).await?;

    for attempt in 0..2 {
        let error = wake(&substrate, &db.pool, sandbox_id)
            .await?
            .expect_err("no node publishes the label");
        assert!(is_placement_refusal(&error), "attempt {attempt}: {error:?}");
        let held = super::runtime_upgrade_dispatch::read_until_settled(
            || lease_held(&db.pool, sandbox_id),
            |held| !held,
        )
        .await?;
        assert!(!held, "attempt {attempt}: the lease must be given back");
        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
        assert_eq!(creating_executions(&db.pool, sandbox_id).await?, 0);
    }
    assert!(creates.lock().unwrap().is_empty(), "no Pod was created");
    Ok(())
}

/// With the restore dispatch fence on, a restore that takes over an execution
/// an earlier attempt claimed and never sent is refused, and the next retry
/// takes it over at once.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_takeover_of_a_fenced_execution_can_be_retried_at_once() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let unlabeled = (*node("unlabeled", false, 8)).clone();
    let (sandbox_id, mut substrate, creates) =
        suspended_forward_rules_sandbox(&db.pool, vec![unlabeled]).await?;
    substrate.store = substrate
        .store
        .clone()
        .with_restore_dispatch_fence(RestoreDispatchFence::Enabled);
    let token = substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?
        .restore_lease_token()
        .ok_or("a user restore carries a lease token")?;
    substrate
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(token),
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await?;
    aged::active_execution_fence_expiry_lapsed(&db.pool, sandbox_id).await?;

    for attempt in 0..3 {
        let error = wake(&substrate, &db.pool, sandbox_id)
            .await?
            .expect_err("no node publishes the label");
        assert!(is_placement_refusal(&error), "attempt {attempt}: {error:?}");
        substrate.task_tracker.close();
        substrate.task_tracker.wait().await;
        substrate.task_tracker.reopen();
    }
    assert!(creates.lock().unwrap().is_empty(), "no Pod was created");
    Ok(())
}

/// What a cross-node re-drive did to its live predecessor.
struct RedriveRun {
    outcome: Result<crate::pod_ops::RedriveOutcome, SubstrateError>,
    deletes: usize,
    created: Vec<serde_json::Value>,
    creating_executions: usize,
    /// Whether an execution claim made right after the re-drive minted a new
    /// execution.
    next_claim_is_new: bool,
}

/// Re-drives a restore whose source-pinned predecessor on `source` is live and
/// unschedulable, with the Node cache holding `nodes` and the SSD-headroom-tier
/// affinity set to `ssd_headroom_tier_affinity`. The Node cache holds
/// `nodes_after_delete` instead, when given, once the predecessor is deleted.
async fn redrive_live_predecessor(
    pool: &sqlx::PgPool,
    nodes: Vec<k8s_openapi::api::core::v1::Node>,
    source: &'static str,
    ssd_headroom_tier_affinity: bool,
    nodes_after_delete: Option<Vec<k8s_openapi::api::core::v1::Node>>,
) -> Result<RedriveRun, BoxError> {
    use crate::test_fixtures as kube_script;
    use axum::http::{Method, StatusCode};

    let (sandbox_id, mut substrate, _) = suspended_forward_rules_sandbox(pool, Vec::new()).await?;
    let (caches, set_nodes) = changing_node_cache(nodes);
    substrate.k8s.caches = caches;
    let deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen_delete = Arc::clone(&deleted);
    let (client, log) = kube_script::scripted_kube_client(move |request| {
        let pod_name = request
            .path
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        match request.method {
            Method::DELETE => {
                seen_delete.store(true, std::sync::atomic::Ordering::SeqCst);
                if let Some(nodes) = &nodes_after_delete {
                    set_nodes(nodes.clone());
                }
                kube_script::kube_status(StatusCode::OK, "Success")
            }
            Method::POST => {
                let name = request
                    .body
                    .as_ref()
                    .and_then(|body| body.pointer("/metadata/name"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                kube_script::KubeReply::Json(
                    StatusCode::CREATED,
                    serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": { "name": name, "namespace": "space", "uid": "successor-uid", "resourceVersion": "2" },
                        "status": { "phase": "Pending" }
                    }),
                )
            }
            _ if seen_delete.load(std::sync::atomic::Ordering::SeqCst) => {
                kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound")
            }
            _ => predecessor_pod_reply(&pod_name, source),
        }
    });
    substrate.k8s.client = client;
    substrate.k8s.sandbox_pod_config.ssd_headroom_tier_affinity = ssd_headroom_tier_affinity;
    let restore = substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let token = restore
        .restore_lease_token()
        .ok_or("a user restore carries a lease token")?;
    let sandbox = fetch_sandbox(pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    let owner = substrate
        .store
        .prepare_wake_sandbox(&sandbox, sandbox_id, Some(restore))
        .await?;
    let created = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    substrate
        .store
        .assign_activation_attempt(
            sandbox_id,
            created.row.generation,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    let claim = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;

    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        substrate.redrive_unschedulable_restore_cross_node_recorded(
            crate::metrics::sandbox::restore::RedrivePath::Retry,
            &owner.sandbox,
            &claim,
            SandboxLifecycle::Restoring,
            Some(source),
            Some(URI),
            Some(token),
            None,
            None,
        ),
    )
    .await?;
    let creating_executions = creating_executions(pool, sandbox_id).await?;
    let next_claim = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    Ok(RedriveRun {
        outcome,
        deletes: kube_script::requests_matching(&log, &Method::DELETE).len(),
        created: kube_script::requests_matching(&log, &Method::POST)
            .into_iter()
            .filter_map(|request| request.body)
            .collect(),
        creating_executions,
        next_claim_is_new: next_claim.created,
    })
}

/// A re-drive refused by the placement check on its successor: the
/// unschedulable predecessor is deleted, no successor is created, and the
/// claim is retired, so the next attempt mints its own.
fn assert_refused_redrive(run: RedriveRun, why: &str) -> Result<(), BoxError> {
    let error = run.outcome.err().ok_or(why)?;
    assert!(is_placement_refusal(&error), "{error:?}");
    assert_eq!(run.deletes, 1, "the unschedulable predecessor is deleted");
    assert!(run.created.is_empty(), "no successor was created");
    assert_eq!(run.creating_executions, 0, "the claim is retired");
    assert!(
        run.next_claim_is_new,
        "the next attempt mints its own claim"
    );
    Ok(())
}

/// Caches whose synced Node cache holds `nodes`, and a function that replaces
/// them, as the Node watch does.
type NodeSetter = Box<dyn Fn(Vec<k8s_openapi::api::core::v1::Node>) + Send + Sync>;
type PodSetter = Box<dyn Fn(Vec<crate::sandbox_pod_view::SandboxPodView>) + Send + Sync>;

fn changing_node_and_pod_cache(
    nodes: Vec<k8s_openapi::api::core::v1::Node>,
) -> (
    Arc<crate::caches::K8sCaches>,
    kube::runtime::reflector::Store<crate::sandbox_pod_view::SandboxPodView>,
    NodeSetter,
    PodSetter,
) {
    use kube::runtime::{reflector, watcher::Event};

    let (node_api_pods, _) = reflector::store::<k8s_openapi::api::core::v1::Pod>();
    let (sandbox_pods, pod_writer) = reflector::store::<crate::sandbox_pod_view::SandboxPodView>();
    let pod_writer = Mutex::new(pod_writer);
    let set_pods = move |pod_list: Vec<crate::sandbox_pod_view::SandboxPodView>| {
        let mut writer = pod_writer.lock().unwrap();
        writer.apply_watcher_event(&Event::Init);
        for pod in pod_list {
            writer.apply_watcher_event(&Event::InitApply(pod));
        }
        writer.apply_watcher_event(&Event::InitDone);
    };
    set_pods(Vec::new());

    let (store, writer) = reflector::store::<k8s_openapi::api::core::v1::Node>();
    let writer = Mutex::new(writer);
    let set_nodes = move |nodes: Vec<k8s_openapi::api::core::v1::Node>| {
        let mut writer = writer.lock().unwrap();
        writer.apply_watcher_event(&Event::Init);
        for node in nodes {
            writer.apply_watcher_event(&Event::InitApply(node));
        }
        writer.apply_watcher_event(&Event::InitDone);
    };
    set_nodes(nodes);
    (
        Arc::new(crate::caches::K8sCaches::for_test(
            node_api_pods,
            store,
            true,
        )),
        sandbox_pods,
        Box::new(set_nodes),
        Box::new(set_pods),
    )
}

fn changing_node_cache(
    nodes: Vec<k8s_openapi::api::core::v1::Node>,
) -> (Arc<crate::caches::K8sCaches>, NodeSetter) {
    let (caches, _sandbox_pods, set_nodes, _set_pods) = changing_node_and_pod_cache(nodes);
    (caches, set_nodes)
}

/// A live Pod named `pod_name`, bound by node name to `source` and reported
/// unschedulable there.
fn predecessor_pod_json(pod_name: &str, source: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": pod_name, "namespace": "space", "uid": "predecessor-uid", "resourceVersion": "1" },
        "spec": { "affinity": { "nodeAffinity": { "requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [{ "matchFields": [{ "key": "metadata.name", "operator": "In", "values": [source] }] }]
        } } } },
        "status": {
            "phase": "Pending",
            "conditions": [{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable" }]
        }
    })
}

fn predecessor_pod_reply(pod_name: &str, source: &str) -> crate::test_fixtures::KubeReply {
    crate::test_fixtures::KubeReply::Json(
        axum::http::StatusCode::OK,
        predecessor_pod_json(pod_name, source),
    )
}

/// The cross-node re-drive checks placement for the successor it builds. With
/// no labeled node, before the re-drive or only once the predecessor is
/// deleted, it creates none and retires the claim.
#[rstest::rstest]
#[case::before(false)]
#[case::lost_after_the_delete(true)]
#[tokio::test(flavor = "current_thread")]
async fn a_cross_node_redrive_with_no_labeled_node_retires_its_claim(
    #[case] lost_after_the_delete: bool,
) -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let unlabeled = (*node("unlabeled", false, 8)).clone();
    let labeled = (*node("labeled", true, 8)).clone();
    let (nodes, nodes_after_delete) = if lost_after_the_delete {
        (vec![unlabeled.clone(), labeled], Some(vec![unlabeled]))
    } else {
        (vec![unlabeled], None)
    };
    let run =
        redrive_live_predecessor(&db.pool, nodes, "unlabeled", false, nodes_after_delete).await?;
    assert_refused_redrive(run, "no node publishes the label")
}

/// With the SSD-headroom-tier affinity on, the successor's Pod can't land on a
/// node labeled `ssd-placement-blocked=true`, so a re-drive whose only labeled
/// node is blocked is refused. With the affinity off, the same node counts and
/// the re-drive creates one successor, which requires the forward-rules label.
#[tokio::test(flavor = "current_thread")]
async fn a_cross_node_redrive_counts_a_placement_blocked_node_only_without_the_ssd_affinity()
-> Result<(), BoxError> {
    let blocked = || {
        let mut node = (*node("blocked", true, 8)).clone();
        node.metadata.labels.get_or_insert_default().insert(
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_LABEL.to_string(),
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_VALUE.to_string(),
        );
        node
    };

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let run = redrive_live_predecessor(&db.pool, vec![blocked()], "source", true, None).await?;
    assert_refused_redrive(run, "the only labeled node is blocked")?;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let run = redrive_live_predecessor(&db.pool, vec![blocked()], "source", false, None).await?;
    assert!(
        matches!(
            &run.outcome,
            Ok(crate::pod_ops::RedriveOutcome::Redriven(_))
        ),
        "{:?}",
        run.outcome.as_ref().err()
    );
    assert_eq!(run.deletes, 1, "the predecessor was deleted");
    let [successor] = run.created.as_slice() else {
        panic!("expected one successor, got {}", run.created.len());
    };
    assert!(created_pod_requires_forward_rules(successor), "{successor}");
    Ok(())
}

/// Longer than a wake waits for the scheduler's verdict on its pinned Pod.
const SCHEDULING_WAIT: Duration = Duration::from_secs(20);

/// A wake creates its restore's Pod pinned to the labeled source node, the
/// Pod is unschedulable there, and the label is gone by the time the wake
/// re-drives it. The re-drive's successor is refused, so the wake goes back
/// to `suspended` with its lease given back, no active execution and the
/// pinned Pod deleted, whether or not abandoned-restore retirement is on. A
/// retry with a labeled node creates its Pod at once.
#[rstest::rstest]
#[case::retirement_on(pplx_space_substrate::AbandonedRestoreRetirement::Enabled)]
#[case::retirement_off(pplx_space_substrate::AbandonedRestoreRetirement::Disabled)]
#[tokio::test(flavor = "current_thread")]
async fn a_wake_that_loses_the_last_label_before_its_redrive_can_be_retried_at_once(
    #[case] retirement: pplx_space_substrate::AbandonedRestoreRetirement,
) -> Result<(), BoxError> {
    use crate::test_fixtures as kube_script;
    use axum::http::{Method, StatusCode};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, mut substrate, _) =
        suspended_forward_rules_sandbox(&db.pool, Vec::new()).await?;
    let source = pplx_space_accounts::NodeId::new();
    kube_script::register_test_k8s_node(&db.pool, source, "source", "10.0.0.10", "ready").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(source)
    .execute(&db.pool)
    .await?;

    let (caches, pod_store, set_nodes, set_pods) =
        changing_node_and_pod_cache(vec![(*node("source", true, 8)).clone()]);
    substrate.k8s.caches = caches;
    substrate.pod_store = pod_store;
    let set_nodes = Arc::new(set_nodes);
    let lose_label = Arc::clone(&set_nodes);
    let set_pods = Arc::new(set_pods);
    let publish_pods = Arc::clone(&set_pods);
    let live = Arc::new(Mutex::new(None::<String>));
    let live_pod = Arc::clone(&live);
    let (client, log) = kube_script::scripted_kube_client(move |request| {
        let mut live = live_pod.lock().unwrap();
        match request.method {
            Method::POST => {
                let name = request
                    .body
                    .as_ref()
                    .and_then(|body| body.pointer("/metadata/name"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                lose_label(vec![(*node("source", false, 8)).clone()]);
                let pod_json = predecessor_pod_json(&name, "source");
                let pod: k8s_openapi::api::core::v1::Pod =
                    serde_json::from_value(pod_json.clone()).expect("valid pod json");
                publish_pods(vec![crate::sandbox_pod_view::SandboxPodView::from(pod)]);
                *live = Some(name);
                kube_script::KubeReply::Json(StatusCode::OK, pod_json)
            }
            Method::DELETE => {
                *live = None;
                publish_pods(Vec::new());
                kube_script::kube_status(StatusCode::OK, "Success")
            }
            _ => match live.as_deref() {
                Some(name) if request.path.ends_with(name) => predecessor_pod_reply(name, "source"),
                _ => kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound"),
            },
        }
    });
    substrate.k8s.client = client;
    substrate
        .k8s
        .sandbox_pod_config
        .restore_source_node_hard_pin = true;
    substrate.k8s.abandoned_restore_retirement = retirement;

    let error = wake_within(&substrate, &db.pool, sandbox_id, SCHEDULING_WAIT)
        .await?
        .expect_err("the label is gone before the re-drive");

    assert!(is_placement_refusal(&error), "{error:?}");
    assert_eq!(
        kube_script::requests_matching(&log, &Method::POST).len(),
        1,
        "only the pinned Pod was created"
    );
    assert!(live.lock().unwrap().is_none(), "the pinned Pod is deleted");
    substrate.task_tracker.close();
    substrate.task_tracker.wait().await;
    substrate.task_tracker.reopen();
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
    assert!(!lease_held(&db.pool, sandbox_id).await?);
    assert!(
        execution_rows(&db.pool, sandbox_id)
            .await?
            .iter()
            .all(|execution| !execution.active)
    );

    let creates = Arc::new(Mutex::new(Vec::new()));
    substrate.k8s.client = mock_kubernetes_client(Arc::clone(&creates));
    set_nodes(vec![(*node("source", true, 8)).clone()]);
    let retried = wake(&substrate, &db.pool, sandbox_id).await?;
    assert!(
        !retried.as_ref().is_err_and(is_placement_refusal),
        "{retried:?}"
    );
    assert_eq!(
        creates.lock().unwrap().len(),
        1,
        "the retry creates its Pod"
    );
    Ok(())
}

/// `node` labeled with node group `group` and, when given, with the usable
/// label of environment `environment`.
fn labeled_node_in(
    name: &str,
    group: &str,
    environment: Option<&pplx_space_execution_spec::EnvironmentReference>,
) -> Arc<k8s_openapi::api::core::v1::Node> {
    let mut labels = SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    labels.insert(
        EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
        EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
    );
    labels.insert(
        pplx_space_sandbox_pod::SANDBOX_NODE_GROUP_LABEL.to_string(),
        group.to_string(),
    );
    if let Some(environment) = environment {
        labels.insert(
            pplx_space_sandbox_pod::environment_label_key(environment),
            pplx_space_sandbox_pod::ENVIRONMENT_USABLE_LABEL_VALUE.to_string(),
        );
    }
    node_with_network_slots(name, labels, Some(8), None, true, false)
}

/// The `workers` default group's placement for a generic `seed` template.
fn workers_placement() -> pplx_space_sandbox_pod::NodeGroupPlacement {
    let template = pplx_space_node_model::TemplateCompatSpec {
        name: pplx_space_template_model::TemplateName::parse("seed").expect("valid template name"),
        org_id: None,
        visibility: pplx_space_template_model::TemplateVisibility::Generic,
    };
    pplx_space_sandbox_pod::NodeGroupPlacement::for_caller(
        Some(pplx_space_accounts::OrgId::new()),
        &template,
        &[pplx_space_node_model::NodeGroup {
            id: pplx_space_node_model::NodeGroupId::new(),
            name: pplx_space_node_model::NodeGroupName::parse("workers").expect("valid group name"),
            policy: pplx_space_node_model::NodeGroupPolicy::Generic { is_default: true },
            template_allowlist: std::collections::BTreeSet::new(),
        }],
    )
    .expect("a generic group admits a generic template")
}

/// An unpinned Pod may run only in its node group and, when its environment
/// is required, on a node publishing that environment, so only a labeled
/// node there satisfies the check.
#[tokio::test(flavor = "current_thread")]
async fn only_a_labeled_node_in_the_pods_group_and_environment_satisfies_the_check() {
    let sandbox_id = SandboxId::new();
    let environment: pplx_space_execution_spec::EnvironmentReference =
        "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .expect("valid environment reference");
    let required = pplx_space_sandbox_pod::PodEnvironment {
        reference: environment,
        required: true,
    };
    let placement = workers_placement();

    let other_group = substrate_with_node_cache(
        &[labeled_node_in(
            "other-group",
            "org-b-1",
            Some(&environment),
        )],
        true,
    );
    let error = other_group
        .egress_forward_rules_placement(sandbox_id, None, Some(&placement), Some(&required))
        .expect_err("the labeled node is outside the Pod's node group");
    assert!(is_placement_refusal(&error), "{error:?}");

    let other_environment = substrate_with_node_cache(
        &[labeled_node_in("other-environment", "workers", None)],
        true,
    );
    let error = other_environment
        .egress_forward_rules_placement(sandbox_id, None, Some(&placement), Some(&required))
        .expect_err("the labeled node doesn't publish the Pod's environment");
    assert!(is_placement_refusal(&error), "{error:?}");
    let not_required = pplx_space_sandbox_pod::PodEnvironment {
        reference: environment,
        required: false,
    };
    other_environment
        .egress_forward_rules_placement(sandbox_id, None, Some(&placement), Some(&not_required))
        .expect("an environment the Pod doesn't require doesn't narrow the set");

    let in_set = substrate_with_node_cache(
        &[labeled_node_in("in-set", "workers", Some(&environment))],
        true,
    );
    in_set
        .egress_forward_rules_placement(sandbox_id, None, Some(&placement), Some(&required))
        .expect("a labeled node in the Pod's group and environment satisfies the check");
}

/// With node-group placement on, the re-drive's successor may run only in the
/// sandbox's node group. A labeled node outside it doesn't satisfy the check:
/// the re-drive creates no successor and retires its claim.
#[tokio::test(flavor = "current_thread")]
async fn a_redrive_with_the_only_labeled_node_outside_its_group_retires_its_claim()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    pplx_space_template_store::templates::insert_if_absent(
        &db.pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "seed",
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::deny_all(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("the seed template already exists")?;
    if !pplx_space_node_group_store::insert_default_node_group(
        &db.pool,
        pplx_space_node_model::NodeGroupId::new(),
        &pplx_space_node_model::NodeGroupName::parse("workers")?,
    )
    .await?
    {
        return Err("a default node group already exists".into());
    }
    let unlabeled = (*node("unlabeled", false, 8)).clone();
    let outside = (*labeled_node_in("outside", "org-b-1", None)).clone();
    let (sandbox_id, substrate, creates) =
        suspended_forward_rules_sandbox(&db.pool, vec![unlabeled, outside]).await?;
    let substrate = KubernetesSubstrate {
        node_group_placement: NodeGroupPlacementResolver::new(db.pool.clone(), true),
        ..substrate
    };
    let restore = substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let token = restore
        .restore_lease_token()
        .ok_or("a user restore carries a lease token")?;
    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    let owner = substrate
        .store
        .prepare_wake_sandbox(&sandbox, sandbox_id, Some(restore))
        .await?;
    let created = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    substrate
        .store
        .assign_activation_attempt(
            sandbox_id,
            created.row.generation,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    let claim = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;

    let outcome = substrate
        .redrive_unschedulable_restore_cross_node_recorded(
            crate::metrics::sandbox::restore::RedrivePath::Retry,
            &owner.sandbox,
            &claim,
            SandboxLifecycle::Restoring,
            Some("unlabeled"),
            Some(URI),
            Some(token),
            None,
            None,
        )
        .await;

    let error = outcome
        .err()
        .ok_or("no node in the sandbox's group publishes the label")?;
    assert!(is_placement_refusal(&error), "{error:?}");
    assert!(
        creates.lock().unwrap().is_empty(),
        "no successor was created"
    );
    assert_eq!(creating_executions(&db.pool, sandbox_id).await?, 0);
    Ok(())
}

/// When a label-loss redrive carrying a runtime upgrade deletes the
/// unschedulable predecessor, refuses the successor before POST, and retires
/// the execution claim, `ensure_pod_exists` clears the upgrade witness to
/// `UpgradePod::Absent` so the caller settles the restore immediately instead
/// of leaving it stuck in `restoring`.
#[tokio::test(flavor = "current_thread")]
async fn a_label_loss_redrive_with_runtime_upgrade_clears_upgrade_witness() -> Result<(), BoxError>
{
    use crate::pod_ops::{PodMaterializationOwnership, UpgradePod};
    use crate::test_fixtures as kube_script;
    use axum::http::{Method, StatusCode};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, mut substrate, _) =
        suspended_forward_rules_sandbox(&db.pool, Vec::new()).await?;
    let source = pplx_space_accounts::NodeId::new();
    kube_script::register_test_k8s_node(&db.pool, source, "source", "10.0.0.10", "ready").await?;
    let token = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes \
         SET lifecycle = 'restoring', \
             active_node_id = $2, \
             restore_lease_token = $3, \
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes' \
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(source)
    .bind(token)
    .execute(&db.pool)
    .await?;

    let (caches, pod_store, set_nodes, set_pods) =
        changing_node_and_pod_cache(vec![(*node("source", true, 8)).clone()]);
    substrate.k8s.caches = caches;
    substrate.pod_store = pod_store;
    let lose_label = Arc::new(set_nodes);
    let publish_pods = Arc::new(set_pods);
    let live = Arc::new(Mutex::new(None::<String>));
    let live_pod = Arc::clone(&live);
    let (client, log) = kube_script::scripted_kube_client(move |request| {
        let mut live = live_pod.lock().unwrap();
        match request.method {
            Method::POST => {
                let name = request
                    .body
                    .as_ref()
                    .and_then(|body| body.pointer("/metadata/name"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                lose_label(vec![(*node("source", false, 8)).clone()]);
                let pod_json = predecessor_pod_json(&name, "source");
                let pod: k8s_openapi::api::core::v1::Pod =
                    serde_json::from_value(pod_json.clone()).expect("valid pod json");
                publish_pods(vec![crate::sandbox_pod_view::SandboxPodView::from(pod)]);
                *live = Some(name);
                kube_script::KubeReply::Json(StatusCode::OK, pod_json)
            }
            Method::DELETE => {
                *live = None;
                publish_pods(Vec::new());
                kube_script::kube_status(StatusCode::OK, "Success")
            }
            _ => match live.as_deref() {
                Some(name) if request.path.ends_with(name) => predecessor_pod_reply(name, "source"),
                _ => kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound"),
            },
        }
    });
    substrate.k8s.client = client;
    substrate
        .k8s
        .sandbox_pod_config
        .restore_source_node_hard_pin = true;

    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    let upgrade = crate::pod_runtime_upgrade::PodUpgrade {
        operation_id: uuid::Uuid::now_v7(),
        target: "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            .parse()?,
        authorization_id: "test-auth".to_string(),
        authorization_reason: "test".to_string(),
        memory_loss: false,
        target_state: pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };
    let ownership =
        PodMaterializationOwnership::new(None, Some(token), None).upgrading_runtime(Some(upgrade));

    let err = substrate
        .ensure_pod_exists(&sandbox, None, Some("source"), Some(URI), ownership)
        .await
        .expect_err("redrive must fail placement after losing the label");

    assert!(is_placement_refusal(&err.error), "{:?}", err.error);
    assert_eq!(
        err.upgrade_pod,
        UpgradePod::Absent,
        "confirmed pre-POST refusal after predecessor deletion and claim retirement must clear MayRun"
    );
    assert_eq!(
        kube_script::requests_matching(&log, &Method::POST).len(),
        1,
        "only the pinned predecessor Pod was posted"
    );
    assert!(live.lock().unwrap().is_none(), "predecessor was deleted");
    assert!(
        execution_rows(&db.pool, sandbox_id)
            .await?
            .iter()
            .all(|row| !row.active),
        "execution claim was retired"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum UnprovenAbsenceCase {
    PredecessorDisappearsOnDelete404,
    PredecessorDisappearsOnGet404,
    RetryTakeover,
}

/// When the predecessor disappears before redrive (`GET 404` or `DELETE 404`)
/// or on a `Retry` takeover (`!claim.created`), `ensure_pod_exists` must
/// preserve `UpgradePod::MayRun` instead of clearing it to `UpgradePod::Absent`.
#[rstest::rstest]
#[case::delete_404(UnprovenAbsenceCase::PredecessorDisappearsOnDelete404)]
#[case::get_404(UnprovenAbsenceCase::PredecessorDisappearsOnGet404)]
#[case::retry_takeover(UnprovenAbsenceCase::RetryTakeover)]
#[tokio::test(flavor = "current_thread")]
async fn redrive_with_runtime_upgrade_preserves_may_run_when_absence_is_unproven(
    #[case] case: UnprovenAbsenceCase,
) -> Result<(), BoxError> {
    use crate::pod_ops::{PodMaterializationOwnership, UpgradePod};
    use crate::test_fixtures as kube_script;
    use axum::http::{Method, StatusCode};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, mut substrate, _) =
        suspended_forward_rules_sandbox(&db.pool, Vec::new()).await?;
    let source = pplx_space_accounts::NodeId::new();
    kube_script::register_test_k8s_node(&db.pool, source, "source", "10.0.0.10", "ready").await?;
    let token = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes \
         SET lifecycle = 'restoring', \
             active_node_id = $2, \
             restore_lease_token = $3, \
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes' \
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(source)
    .bind(token)
    .execute(&db.pool)
    .await?;

    let initial_nodes = match case {
        UnprovenAbsenceCase::RetryTakeover => vec![(*node("source", false, 8)).clone()],
        UnprovenAbsenceCase::PredecessorDisappearsOnDelete404
        | UnprovenAbsenceCase::PredecessorDisappearsOnGet404 => {
            vec![(*node("source", true, 8)).clone()]
        }
    };
    let (caches, pod_store, set_nodes, set_pods) = changing_node_and_pod_cache(initial_nodes);
    substrate.k8s.caches = caches;
    substrate.pod_store = pod_store;

    let preseeded_pod: Option<(String, serde_json::Value)> = match case {
        UnprovenAbsenceCase::RetryTakeover => {
            let claim = substrate
                .store
                .ensure_active_execution_claim_for_lifecycle(
                    sandbox_id,
                    SandboxLifecycle::Restoring,
                    Some(token),
                    Some((
                        SandboxActivationAttemptId::new(),
                        SandboxTransitionTargetState::Started,
                    )),
                    None,
                    None,
                )
                .await?;
            let mut pod_json = predecessor_pod_json(&claim.row.pod_name, "source");
            pod_json["metadata"]["annotations"] = serde_json::json!({
                pplx_space_sandbox_pod::SANDBOX_ID_ANNOTATION: sandbox_id.to_string(),
                pplx_space_sandbox_pod::SANDBOX_EXECUTION_GENERATION_ANNOTATION: claim.row.generation.to_string(),
            });
            let pod: k8s_openapi::api::core::v1::Pod =
                serde_json::from_value(pod_json.clone()).expect("valid pod json");
            set_pods(vec![crate::sandbox_pod_view::SandboxPodView::from(pod)]);
            Some((claim.row.pod_name, pod_json))
        }
        UnprovenAbsenceCase::PredecessorDisappearsOnDelete404
        | UnprovenAbsenceCase::PredecessorDisappearsOnGet404 => None,
    };

    let lose_label = Arc::new(set_nodes);
    let publish_pods = Arc::new(set_pods);
    let live = Arc::new(Mutex::new(preseeded_pod));
    let live_pod = Arc::clone(&live);
    let (client, log) = kube_script::scripted_kube_client(move |request| {
        let mut live = live_pod.lock().unwrap();
        match request.method {
            Method::POST => {
                let name = request
                    .body
                    .as_ref()
                    .and_then(|body| body.pointer("/metadata/name"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                lose_label(vec![(*node("source", false, 8)).clone()]);
                let pod_json = predecessor_pod_json(&name, "source");
                let pod: k8s_openapi::api::core::v1::Pod =
                    serde_json::from_value(pod_json.clone()).expect("valid pod json");
                publish_pods(vec![crate::sandbox_pod_view::SandboxPodView::from(pod)]);
                *live = Some((name, pod_json.clone()));
                kube_script::KubeReply::Json(StatusCode::OK, pod_json)
            }
            Method::DELETE => {
                *live = None;
                publish_pods(Vec::new());
                match case {
                    UnprovenAbsenceCase::PredecessorDisappearsOnDelete404 => {
                        kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound")
                    }
                    UnprovenAbsenceCase::PredecessorDisappearsOnGet404
                    | UnprovenAbsenceCase::RetryTakeover => {
                        kube_script::kube_status(StatusCode::OK, "Success")
                    }
                }
            }
            _ => match case {
                UnprovenAbsenceCase::PredecessorDisappearsOnGet404 => {
                    kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound")
                }
                UnprovenAbsenceCase::PredecessorDisappearsOnDelete404
                | UnprovenAbsenceCase::RetryTakeover => match live.as_ref() {
                    Some((name, pod_json)) if request.path.ends_with(name.as_str()) => {
                        kube_script::KubeReply::Json(StatusCode::OK, pod_json.clone())
                    }
                    _ => kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound"),
                },
            },
        }
    });
    substrate.k8s.client = client;
    substrate
        .k8s
        .sandbox_pod_config
        .restore_source_node_hard_pin = true;

    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    let upgrade = crate::pod_runtime_upgrade::PodUpgrade {
        operation_id: uuid::Uuid::now_v7(),
        target: "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            .parse()?,
        authorization_id: "test-auth".to_string(),
        authorization_reason: "test".to_string(),
        memory_loss: false,
        target_state: pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };
    let ownership =
        PodMaterializationOwnership::new(None, Some(token), None).upgrading_runtime(Some(upgrade));

    let err = substrate
        .ensure_pod_exists(&sandbox, None, Some("source"), Some(URI), ownership)
        .await
        .expect_err("redrive must fail placement without a labeled node");

    assert!(is_placement_refusal(&err.error), "{:?}", err.error);
    assert_eq!(
        err.upgrade_pod,
        UpgradePod::MayRun,
        "unproven absence or Retry takeover must preserve UpgradePod::MayRun"
    );
    let expected_posts = match case {
        UnprovenAbsenceCase::RetryTakeover => 0,
        UnprovenAbsenceCase::PredecessorDisappearsOnDelete404
        | UnprovenAbsenceCase::PredecessorDisappearsOnGet404 => 1,
    };
    assert_eq!(
        kube_script::requests_matching(&log, &Method::POST).len(),
        expected_posts,
        "no successor Pod should be posted"
    );
    assert!(
        execution_rows(&db.pool, sandbox_id)
            .await?
            .iter()
            .all(|row| !row.active),
        "execution claim was retired"
    );
    Ok(())
}

/// On a placement refusal for an existing execution, fallback adoption must
/// reject a same-name replacement Pod whose UID does not match the execution
/// row's recorded `pod_uid`.
#[tokio::test(flavor = "current_thread")]
async fn fallback_adoption_rejects_same_name_replacement_with_different_uid() -> Result<(), BoxError>
{
    use crate::pod_ops::PodMaterializationOwnership;
    use crate::test_fixtures as kube_script;
    use axum::http::{Method, StatusCode};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, mut substrate, _) =
        suspended_forward_rules_sandbox(&db.pool, vec![(*node("unlabeled", false, 8)).clone()])
            .await?;
    let token = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes \
         SET lifecycle = 'restoring', \
             restore_lease_token = $2, \
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes' \
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(token)
    .execute(&db.pool)
    .await?;

    let claim = substrate
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(token),
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions \
         SET state = 'created', pod_uid = 'recorded-uid' \
         WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(claim.row.generation)
    .execute(&db.pool)
    .await?;

    let pod_name = claim.row.pod_name.clone();
    let generation = claim.row.generation.to_string();
    let sandbox_id_str = sandbox_id.to_string();
    let (client, log) = kube_script::scripted_kube_client(move |request| {
        if request.method == Method::GET && request.path.ends_with(&pod_name) {
            return kube_script::KubeReply::Json(
                StatusCode::OK,
                serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {
                        "name": pod_name,
                        "namespace": "space",
                        "uid": "replacement-uid",
                        "resourceVersion": "2",
                        "annotations": {
                            pplx_space_sandbox_pod::SANDBOX_ID_ANNOTATION: sandbox_id_str,
                            pplx_space_sandbox_pod::SANDBOX_EXECUTION_GENERATION_ANNOTATION: generation,
                        }
                    },
                    "spec": { "nodeName": "unlabeled" },
                    "status": { "phase": "Running", "podIP": "10.0.0.99" }
                }),
            );
        }
        kube_script::kube_status(StatusCode::NOT_FOUND, "NotFound")
    });
    substrate.k8s.client = client;

    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox must be visible")?;
    let ownership = PodMaterializationOwnership::new(None, Some(token), None);

    let err = substrate
        .ensure_pod_exists(&sandbox, None, None, Some(URI), ownership)
        .await
        .expect_err("same-name replacement with a different UID must not be adopted");

    assert!(is_placement_refusal(&err.error), "{:?}", err.error);
    assert!(
        kube_script::requests_matching(&log, &Method::POST).is_empty(),
        "no new Pod should be posted"
    );
    let recorded_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions \
         WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(claim.row.generation)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        recorded_uid.as_deref(),
        Some("recorded-uid"),
        "the recorded pod_uid must remain unchanged"
    );
    Ok(())
}
