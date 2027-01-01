//! Focused tests for `SandboxPodView::requires_node_services_ready`,
//! `budget_incomplete` failure accounting, and `insert_warming_slot_tx`
//! refusal handling in warm-pool slot lifecycle.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use k8s_openapi::api::core::v1::{
    Affinity, Container, Node, NodeAffinity, NodeCondition, NodeSelector, NodeSelectorRequirement,
    NodeSelectorTerm, NodeSpec, NodeStatus, Pod, PodSpec, PodStatus, PreferredSchedulingTerm,
    ResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{
    Api,
    client::{Body as KubeBody, ClientBuilder},
    runtime::{reflector, watcher::Event},
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::{PoolSlot, PoolSlotCounts, PoolSlotState, WarmPoolStore};
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_execution_spec::VcpuCount;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL, SANDBOX_NETWORK_SLOTS_RESOURCE,
    SANDBOX_POOL_CONFIG_ID_KEY, SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM,
    SandboxPodConfigValues,
};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use tonic::codegen::http::Request;
use uuid::Uuid;

use super::super::node_health::{NodeHealthSnapshot, UnboundWarmingSlot};
use super::super::shutdown_tests::default_reconciler;
use super::super::telemetry::ConfigReconcileResult;
use super::super::tests::{seed_pool_config, seeded_pool_config};
use super::super::{ReconcileSummary, WarmPoolError};
use super::{DeferredConfigRefill, collect_unbound_warming_slots, create_warming_slot_result};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn pod_with_node_affinity(node_affinity: Option<NodeAffinity>) -> Pod {
    Pod {
        metadata: ObjectMeta {
            name: Some("warm-pod-1".into()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            affinity: node_affinity.map(|na| Affinity {
                node_affinity: Some(na),
                ..Default::default()
            }),
            containers: vec![Container {
                name: "sandbox".into(),
                resources: Some(ResourceRequirements {
                    requests: Some(BTreeMap::from([(
                        SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
                        Quantity("1".to_string()),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some("Pending".into()),
            ..Default::default()
        }),
    }
}

fn ready_requirement_not_in() -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: NODE_SERVICES_READY_LABEL.to_string(),
        operator: "NotIn".to_string(),
        values: Some(vec![NODE_SERVICES_NOT_READY_VALUE.to_string()]),
    }
}

fn worker_node(name: &str, services_ready: Option<&str>, slots: &str) -> Node {
    let mut labels = BTreeMap::from([("space.pplx.net/role".to_string(), "worker".to_string())]);
    if let Some(value) = services_ready {
        labels.insert(NODE_SERVICES_READY_LABEL.to_string(), value.to_string());
    }
    Node {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(labels),
            ..Default::default()
        },
        spec: Some(NodeSpec::default()),
        status: Some(NodeStatus {
            conditions: Some(vec![NodeCondition {
                type_: "Ready".to_string(),
                status: "True".to_string(),
                ..Default::default()
            }]),
            allocatable: Some(BTreeMap::from([(
                SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
                Quantity(slots.to_string()),
            )])),
            ..Default::default()
        }),
    }
}

#[test]
fn sandbox_pod_view_projects_requires_node_services_ready() {
    let no_affinity = SandboxPodView::from(pod_with_node_affinity(None));
    assert!(!no_affinity.requires_node_services_ready());

    let preferred_only = SandboxPodView::from(pod_with_node_affinity(Some(NodeAffinity {
        preferred_during_scheduling_ignored_during_execution: Some(vec![PreferredSchedulingTerm {
            weight: 100,
            preference: NodeSelectorTerm {
                match_expressions: Some(vec![ready_requirement_not_in()]),
                ..Default::default()
            },
        }]),
        ..Default::default()
    })));
    assert!(!preferred_only.requires_node_services_ready());

    let required_not_in = SandboxPodView::from(pod_with_node_affinity(Some(NodeAffinity {
        required_during_scheduling_ignored_during_execution: Some(NodeSelector {
            node_selector_terms: vec![NodeSelectorTerm {
                match_expressions: Some(vec![ready_requirement_not_in()]),
                ..Default::default()
            }],
        }),
        ..Default::default()
    })));
    assert!(required_not_in.requires_node_services_ready());

    let required_in_true = SandboxPodView::from(pod_with_node_affinity(Some(NodeAffinity {
        required_during_scheduling_ignored_during_execution: Some(NodeSelector {
            node_selector_terms: vec![NodeSelectorTerm {
                match_expressions: Some(vec![NodeSelectorRequirement {
                    key: NODE_SERVICES_READY_LABEL.to_string(),
                    operator: "In".to_string(),
                    values: Some(vec!["true".to_string()]),
                }]),
                ..Default::default()
            }],
        }),
        ..Default::default()
    })));
    assert!(required_in_true.requires_node_services_ready());

    let partial_or_terms = SandboxPodView::from(pod_with_node_affinity(Some(NodeAffinity {
        required_during_scheduling_ignored_during_execution: Some(NodeSelector {
            node_selector_terms: vec![
                NodeSelectorTerm {
                    match_expressions: Some(vec![ready_requirement_not_in()]),
                    ..Default::default()
                },
                NodeSelectorTerm {
                    match_expressions: Some(vec![NodeSelectorRequirement {
                        key: "topology.kubernetes.io/zone".to_string(),
                        operator: "In".to_string(),
                        values: Some(vec!["us-west-2a".to_string()]),
                    }]),
                    ..Default::default()
                },
            ],
        }),
        ..Default::default()
    })));
    assert!(!partial_or_terms.requires_node_services_ready());
}

#[test]
fn surviving_pre_fail_open_unbound_pod_narrows_to_ready_workers_after_fail_open() {
    // 2 of 3 workers are node-services-ready=false (> 50%), so fail-open engages.
    let (node_store, mut node_writer) = reflector::store::<Node>();
    node_writer.apply_watcher_event(&Event::Init);
    for node in [
        worker_node("w-ready", Some("true"), "1"),
        worker_node("w-nr-1", Some(NODE_SERVICES_NOT_READY_VALUE), "5"),
        worker_node("w-nr-2", Some(NODE_SERVICES_NOT_READY_VALUE), "5"),
    ] {
        node_writer.apply_watcher_event(&Event::InitApply(node));
    }
    node_writer.apply_watcher_event(&Event::InitDone);

    let config_id = Uuid::now_v7();
    let mut pre_fail_open_pod = pod_with_node_affinity(Some(NodeAffinity {
        required_during_scheduling_ignored_during_execution: Some(NodeSelector {
            node_selector_terms: vec![NodeSelectorTerm {
                match_expressions: Some(vec![ready_requirement_not_in()]),
                ..Default::default()
            }],
        }),
        ..Default::default()
    }));
    pre_fail_open_pod.metadata.name = Some("pre-fail-open-warming".into());
    pre_fail_open_pod.metadata.labels = Some(BTreeMap::from([
        (
            SANDBOX_POOL_ROLE_KEY.to_string(),
            SANDBOX_POOL_ROLE_WARM.to_string(),
        ),
        (
            SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
            config_id.to_string(),
        ),
    ]));
    let view = SandboxPodView::from(pre_fail_open_pod);
    assert!(view.requires_node_services_ready());

    let (pod_store, mut pod_writer) = reflector::store::<SandboxPodView>();
    pod_writer.apply_watcher_event(&Event::Init);
    pod_writer.apply_watcher_event(&Event::InitApply(view.clone()));
    pod_writer.apply_watcher_event(&Event::InitDone);

    let pod_config = SandboxPodConfigValues {
        sandbox_node_selector_key: "space.pplx.net/role".into(),
        sandbox_node_selector_value: "worker".into(),
        node_services_ready_affinity: true,
        ..SandboxPodConfigValues::default()
    };

    let nh = NodeHealthSnapshot::capture(&node_store, &pod_store, &pod_config);
    // Verify fail-open engaged for new pods.
    assert!(
        !nh.effective_pool_pod_config(&pod_config, None, None, false)
            .node_services_ready_affinity
    );

    // Charge the surviving pre-fail-open pod (requires_node_services_ready = true).
    // Even though w-nr-1/w-nr-2 have more free slots (5 each vs 1 on w-ready),
    // the pre-fail-open pod can only land on w-ready, so it must consume w-ready's
    // single slot and leave all 10 slots on w-nr-1 + w-nr-2 available.
    let unbound = [UnboundWarmingSlot {
        pod_name: "pre-fail-open-warming".into(),
        requested_slots: 1,
        required_environment: None,
        requires_node_services_ready: view.requires_node_services_ready(),
        unscoped: false,
        requires_egress_forward_rules: false,
        required_node_names: None,
    }];
    nh.charge_unbound_warming_pods(&unbound, None);

    // Total across all 3 workers after subtracting 1 slot from w-ready = 0 + 5 + 5 = 10.
    assert_eq!(
        nh.available_network_slots(&pod_config, None, None),
        Some(10)
    );

    // Also verify w-ready specifically dropped to 0 by checking with a config that
    // cannot fail open (simulated via a second unbound pod requiring ready workers):
    // subtracting 1 more from ready workers can't touch w-nr-1/w-nr-2.
    let nh2 = NodeHealthSnapshot::capture(&node_store, &pod_store, &pod_config);
    nh2.charge_unbound_warming_pods(
        &[
            UnboundWarmingSlot {
                pod_name: "pre-fail-open-1".into(),
                requested_slots: 1,
                required_environment: None,
                requires_node_services_ready: true,
                unscoped: false,
                requires_egress_forward_rules: false,
                required_node_names: None,
            },
            UnboundWarmingSlot {
                pod_name: "pre-fail-open-2".into(),
                requested_slots: 1,
                required_environment: None,
                requires_node_services_ready: true,
                unscoped: false,
                requires_egress_forward_rules: false,
                required_node_names: None,
            },
        ],
        None,
    );
    // Both pods can only target w-ready (capacity 1), so w-nr-1 and w-nr-2 keep all 10 slots.
    assert_eq!(
        nh2.available_network_slots(&pod_config, None, None),
        Some(10)
    );

    // Verify collect_unbound_warming_slots propagates requires_node_services_ready
    // for cached ready-affinity pods, cached fail-open pods, and uncached pods.
    let unbound_slot = |pod_name: &str| PoolSlot {
        id: Uuid::now_v7(),
        config_id,
        template_release_id: Uuid::now_v7(),
        reserved_sandbox_id: SandboxId::new(),
        template_name: TemplateName::parse("tpl-unbound").expect("valid template name"),
        content_hash: ContentHash::new(Digest::sha256([0x80; 32])),
        vcpu: VcpuCount::try_from_u32(2).expect("valid vcpu"),
        memory: MemorySize::mib(1024).expect("valid memory"),
        disk_mib: None,
        disk_io_limits: Default::default(),
        pod_name: pod_name.to_string(),
        pod_namespace: "space".to_string(),
        pod_uid: None,
        pod_ip: None,
        k8s_node_name: None,
        state: PoolSlotState::Warming,
        claim_id: None,
        ready_at: None,
        claimed_at: None,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
    };
    let mut fail_open_pod = pod_with_node_affinity(None);
    fail_open_pod.metadata.name = Some("fail-open-warming".into());
    let fail_open_view = SandboxPodView::from(fail_open_pod);
    assert!(!fail_open_view.requires_node_services_ready());
    let pods_by_name = std::collections::HashMap::from([
        ("pre-fail-open-warming".to_string(), Arc::new(view)),
        ("fail-open-warming".to_string(), Arc::new(fail_open_view)),
    ]);
    let collected = collect_unbound_warming_slots(
        vec![
            unbound_slot("pre-fail-open-warming"),
            unbound_slot("fail-open-warming"),
            unbound_slot("uncached-warming"),
        ],
        &pods_by_name,
        false,
    );
    assert_eq!(collected.len(), 3);
    assert!(collected[0].requires_node_services_ready && !collected[0].unscoped);
    assert!(!collected[1].requires_node_services_ready && !collected[1].unscoped);
    assert!(!collected[2].requires_node_services_ready && collected[2].unscoped);
    assert!(
        collected
            .iter()
            .all(|unbound| !unbound.requires_egress_forward_rules)
    );

    // A warming pod built from a template policy with egress forward rules
    // requires the forward-rules label, and its unbound slot says so.
    let forward_rules_policy: pplx_space_net_common::NetworkPolicyV1 =
        serde_json::from_value(serde_json::json!({
            "version": "v1",
            "tls_interception": "on",
            "egress": {
                "default_action": "deny",
                "allow": [{"domain": "api.example.test"}],
                "forward_rules": [{
                    "rule_id": "r1",
                    "destination": {"exact_host": "api.example.test"},
                    "target": {"host": "proxy.example.net", "port": 8443, "path_prefix": "/in"},
                    "credential_header_bindings": [{
                        "header_name": "authorization",
                        "credential_reference_id": "00000000-0000-4000-8000-000000000001"
                    }]
                }]
            }
        }))
        .expect("a valid forward-rule policy");
    let forward_rules_slot = unbound_slot("forward-rules-warming");
    let network_policy = crate::pod::slot_network_policy(
        pplx_space_policy_authority::GuardedClusterPolicyWrites::Emit,
        forward_rules_slot.reserved_sandbox_id,
        "tpl-unbound",
        Some((&forward_rules_policy, 1)),
    )
    .expect("the policy names a reference")
    .expect("the slot carries the template policy");
    assert!(network_policy.egress_forward_rules);
    let forward_rules_pod = crate::pod::build_pool_pod(
        &pod_config,
        &forward_rules_slot,
        None,
        None,
        Some(&network_policy),
    );
    let pods_by_name = std::collections::HashMap::from([(
        "forward-rules-warming".to_string(),
        Arc::new(SandboxPodView::from(forward_rules_pod)),
    )]);
    let collected = collect_unbound_warming_slots(vec![forward_rules_slot], &pods_by_name, false);
    assert_eq!(collected.len(), 1);
    assert!(collected[0].requires_egress_forward_rules);
}

#[tokio::test]
async fn finalize_pass_creates_marks_deferred_configs_failed_when_budget_incomplete() -> TestResult
{
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(db.pool.clone()));
    let (cfg_a, cfg_b, cfg_c) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    seed_pool_config(
        &db.pool,
        &TemplateName::parse("tpl-a")?,
        Uuid::now_v7(),
        cfg_a,
        ContentHash::new(Digest::sha256([0x81; 32])),
    )
    .await?;
    seed_pool_config(
        &db.pool,
        &TemplateName::parse("tpl-b")?,
        Uuid::now_v7(),
        cfg_b,
        ContentHash::new(Digest::sha256([0x82; 32])),
    )
    .await?;
    seed_pool_config(
        &db.pool,
        &TemplateName::parse("tpl-c")?,
        Uuid::now_v7(),
        cfg_c,
        ContentHash::new(Digest::sha256([0x84; 32])),
    )
    .await?;
    let obs_a = seeded_pool_config(&store, cfg_a).await;
    let obs_b = seeded_pool_config(&store, cfg_b).await;
    let obs_c = seeded_pool_config(&store, cfg_c).await;

    let kube =
        ClientBuilder::new(
            tower::service_fn(|req: Request<KubeBody>| async move {
                Err::<
                    tonic::codegen::http::Response<KubeBody>,
                    Box<dyn std::error::Error + Send + Sync>,
                >(
                    format!("unexpected K8s call: {} {}", req.method(), req.uri().path()).into()
                )
            }),
            "space",
        )
        .build();
    let rec = default_reconciler(kube, &db.pool, &store, CancellationToken::new());
    rec.pod_cache.ready.mark_ready();

    let (node_store, mut node_writer) = reflector::store::<Node>();
    node_writer.apply_watcher_event(&Event::Init);
    node_writer.apply_watcher_event(&Event::InitApply(worker_node("w-1", Some("true"), "4")));
    node_writer.apply_watcher_event(&Event::InitDone);

    // Cold pod cache observed earlier in the pass stays a non-failing deferral
    // even if pod_cache.ready flips ready before finalize_pass_creates runs.
    let cold_nh = NodeHealthSnapshot::capture(&node_store, &rec.pod_cache.store, &rec.pod_config);
    cold_nh.mark_pod_cache_cold();
    let mut cold_results = [ConfigReconcileResult {
        rotated_order: 0,
        config: obs_b.clone(),
        result: Ok(ReconcileSummary::default()),
        deferred: Some(DeferredConfigRefill {
            counts_before_create: PoolSlotCounts::default(),
            desired_creates: 1,
            move_creates: 0,
            placement: None,
            environment_read_warned: false,
            override_now: None,
        }),
    }];
    assert_eq!(
        rec.finalize_pass_creates(&mut cold_results, &cold_nh)
            .await?,
        1
    );
    assert!(
        cold_results[0].succeeded(),
        "cold pod-cache deferral must not mark config as failed"
    );

    // Force fallback slot_counts lookup for failed config A to fail, tripping budget_incomplete.
    sqlx::query(sql!("ALTER TABLE kubernetes_pool_slots DROP COLUMN state"))
        .execute(&db.pool)
        .await?;
    let nh = NodeHealthSnapshot::capture(&node_store, &rec.pod_cache.store, &rec.pod_config);
    let mut results = [
        ConfigReconcileResult {
            rotated_order: 0,
            config: obs_a,
            result: Err(WarmPoolError::WorkerPanicked("slot-counts".into())),
            deferred: None,
        },
        ConfigReconcileResult {
            rotated_order: 1,
            config: obs_b,
            result: Ok(ReconcileSummary::default()),
            deferred: Some(DeferredConfigRefill {
                counts_before_create: PoolSlotCounts::default(),
                desired_creates: 1,
                move_creates: 0,
                placement: None,
                environment_read_warned: false,
                override_now: None,
            }),
        },
        ConfigReconcileResult {
            rotated_order: 2,
            config: obs_c,
            result: Ok(ReconcileSummary::default()),
            deferred: None,
        },
    ];

    let deferred = rec.finalize_pass_creates(&mut results, &nh).await?;
    assert!(nh.is_budget_incomplete());
    assert_eq!(deferred, 1);
    assert!(
        !results[1].succeeded(),
        "deferred config skipped by budget_incomplete must not report succeeded"
    );
    let summary = results[1]
        .result
        .as_ref()
        .expect("config B should remain Ok(summary) with failed_required_operations");
    assert_eq!(summary.failed_required_operations, 1);
    assert!(
        results[2].succeeded(),
        "healthy non-deferred config must stay succeeded when budget_incomplete triggers"
    );
    Ok(())
}

#[tokio::test]
async fn create_warming_slot_skips_cleanly_when_config_concurrently_disabled() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(db.pool.clone()));
    let cfg_id = Uuid::now_v7();
    seed_pool_config(
        &db.pool,
        &TemplateName::parse("tpl-disable-race")?,
        Uuid::now_v7(),
        cfg_id,
        ContentHash::new(Digest::sha256([0x83; 32])),
    )
    .await?;
    let config = seeded_pool_config(&store, cfg_id).await;

    let mut tx = db.pool.begin().await?;
    WarmPoolStore::disable_config(&mut *tx, cfg_id).await?;
    tx.commit().await?;

    let k8s_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&k8s_calls);
    let kube = ClientBuilder::new(
        tower::service_fn(move |req: Request<KubeBody>| {
            let calls = Arc::clone(&calls_ref);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<
                    tonic::codegen::http::Response<KubeBody>,
                    Box<dyn std::error::Error + Send + Sync>,
                >(
                    format!("unexpected K8s call: {} {}", req.method(), req.uri().path()).into()
                )
            }
        }),
        "space",
    )
    .build();
    let rec = default_reconciler(kube.clone(), &db.pool, &store, CancellationToken::new());
    let pods: Api<Pod> = Api::namespaced(kube, "space");

    let created = rec
        .create_warming_slot(&config, &pods, &rec.pod_config, None, None)
        .await?;
    assert!(created.is_none());
    assert_eq!(k8s_calls.load(Ordering::SeqCst), 0);
    assert!(store.open_slots(cfg_id).await?.is_empty());

    let summary = create_warming_slot_result(&config, vec![Ok(created)]);
    assert_eq!(summary.created_slots, 0);
    assert_eq!(summary.failed_required_operations, 0);
    Ok(())
}
