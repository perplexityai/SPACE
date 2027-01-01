//! DB-backed tests for the network policy a refill builds a warm slot's Pod
//! with: its template's, named by the template's reference.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use kube::client::{Body as KubeBody, ClientBuilder};
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_net_common::{
    CredentialHeaderBindingV1, EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope,
    EgressForwardRuleV1, EgressForwardTargetV1, NetworkCredentialDestinationV1, NetworkPolicyV1,
    network_policy_hash,
};
use pplx_space_policy_authority::GuardedClusterPolicyWrites;
use pplx_space_sandbox_pod::{
    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION, SANDBOX_NETWORK_POLICY_ANNOTATION,
    SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION, SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
    SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use rstest::rstest;
use tonic::codegen::http::{Method, Request, StatusCode};

use super::node_health::NodeHealthSnapshot;
use super::probe::{SbxManagerWarmSlotReadyProbe, WARM_SLOT_STARTED_PROBE_TIMEOUT};
use super::readiness_tests::{NR, OK, cap, wnode_slots};
use super::tests::{
    TestResult, TestWorkerApi, kubernetes_json_response, pool_pod_config,
    reconcile_test_reconciler, running_ready_pod, seed_pool_config, seeded_pool_config,
};
use super::*;

const TEMPLATE: &str = "app-runtime";

pub(super) fn forward_rule_policy() -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = pplx_space_net_common::TlsInterception::On;
    policy.egress.allow = vec![
        pplx_space_net_common::EgressDestinationV1::Domain("api.example.test".parse().unwrap())
            .into(),
    ];
    policy.egress.forward_rules = vec![EgressForwardRuleV1 {
        rule_id: "r1".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        target: EgressForwardTargetV1::new("proxy.example.net".parse().unwrap(), None, None)
            .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        }],
    }];
    policy
}

fn template_ref(generation: u64, policy: &NetworkPolicyV1) -> EffectiveNetworkPolicyRef {
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        generation,
        network_policy_hash(policy),
    )
    .unwrap()
}

/// A pool config for [`TEMPLATE`], whose template's policy is `policy` at
/// `generation`.
struct TemplatePool {
    store: WarmPoolStore,
    config_id: Uuid,
}

impl TemplatePool {
    async fn new(
        pool: &sqlx::PgPool,
        policy: &NetworkPolicyV1,
        generation: i64,
        seed: u8,
    ) -> TestResult<Self> {
        let template_name = TemplateName::parse(TEMPLATE)?;
        let template_release_id = Uuid::now_v7();
        let config_id = Uuid::now_v7();
        let content_hash = ContentHash::new(Digest::sha256([seed; 32]));
        seed_pool_config(
            pool,
            &template_name,
            template_release_id,
            config_id,
            content_hash,
        )
        .await?;
        set_template_policy(pool, policy, generation).await?;
        Ok(Self {
            store: WarmPoolStore::new(Db::from(pool.clone())),
            config_id,
        })
    }
}

/// Sets the template's policy, as a template policy update does.
async fn set_template_policy(
    pool: &sqlx::PgPool,
    policy: &NetworkPolicyV1,
    generation: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE templates
         SET network_policy_json = $2, network_policy_generation = $3
         WHERE name = $1"
    ))
    .bind(TEMPLATE)
    .bind(serde_json::to_value(policy)?)
    .bind(generation)
    .execute(pool)
    .await?;
    Ok(())
}

/// A Kubernetes client that records the Pods a refill creates.
fn pod_recording_kube() -> (Client, Arc<Mutex<Vec<Pod>>>) {
    let creates: Arc<Mutex<Vec<Pod>>> = Arc::default();
    let captured = Arc::clone(&creates);
    let kube = ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let captured = Arc::clone(&captured);
            async move {
                match (request.method().clone(), request.uri().path()) {
                    (Method::POST, "/api/v1/namespaces/space/pods") => {
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await?
                            .to_bytes();
                        let pod: serde_json::Value = serde_json::from_slice(&body)?;
                        captured
                            .lock()
                            .unwrap()
                            .push(serde_json::from_value(pod.clone())?);
                        kubernetes_json_response(StatusCode::CREATED, &pod)
                    }
                    _ => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "List",
                            "metadata": {},
                            "items": []
                        }),
                    ),
                }
            }
        }),
        "space",
    )
    .build();
    (kube, creates)
}

async fn refill(
    postgres: &sqlx::PgPool,
    pool: &TemplatePool,
    writes: GuardedClusterPolicyWrites,
) -> TestResult<(ReconcileSummary, Vec<Pod>)> {
    refill_with_nodes(postgres, pool, writes, &NodeHealthSnapshot::empty()).await
}

async fn refill_with_nodes(
    postgres: &sqlx::PgPool,
    pool: &TemplatePool,
    writes: GuardedClusterPolicyWrites,
    node_health: &NodeHealthSnapshot,
) -> TestResult<(ReconcileSummary, Vec<Pod>)> {
    let (kube, creates) = pod_recording_kube();
    let reconciler = Reconciler {
        guarded_cluster_policy_writes: writes,
        ..reconcile_test_reconciler(kube, pool.store.clone(), postgres.clone())
    };
    let config = seeded_pool_config(&pool.store, pool.config_id).await;
    let summary = reconciler.reconcile_config(&config, node_health).await?;
    let creates = creates.lock().unwrap().clone();
    Ok((summary, creates))
}

fn policy_annotations(pod: &Pod) -> BTreeMap<&str, &str> {
    const KEYS: [&str; 5] = [
        SANDBOX_NETWORK_POLICY_ANNOTATION,
        SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
        SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION,
        SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
        SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
    ];
    pod.metadata
        .annotations
        .iter()
        .flatten()
        .filter(|(key, _)| KEYS.contains(&key.as_str()))
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect()
}

/// A refill builds a slot's Pod with its template's policy in the dedicated
/// template-policy annotation and the template's reference, omitting the
/// sandbox-policy annotations so an older shim fails closed rather than
/// sending the template body as a generation-0 sandbox override. With
/// emission on, a policy without forward rules is annotated too; with it off,
/// only one with forward rules is.
#[rstest]
#[case::forward_rules_with_emission_off(forward_rule_policy(), GuardedClusterPolicyWrites::Off)]
#[case::forward_rules_with_emission_on(forward_rule_policy(), GuardedClusterPolicyWrites::Emit)]
#[case::no_forward_rules_with_emission_on(
    NetworkPolicyV1::deny_all(),
    GuardedClusterPolicyWrites::Emit
)]
#[tokio::test]
async fn a_refill_builds_slot_pods_with_their_template_policy(
    #[case] policy: NetworkPolicyV1,
    #[case] writes: GuardedClusterPolicyWrites,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &policy, 3, 0x65).await?;

    let (summary, creates) = refill(&db.pool, &pool, writes).await?;

    assert_eq!(summary.created_slots, 1);
    let [pod] = creates.as_slice() else {
        panic!("expected one pool pod create, got {}", creates.len());
    };
    let policy_json = serde_json::to_string(&policy)?;
    let reference = template_ref(3, &policy).to_string();
    assert_eq!(
        policy_annotations(pod),
        BTreeMap::from([
            (
                SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
                policy_json.as_str()
            ),
            (
                SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
                reference.as_str()
            ),
        ])
    );
    Ok(())
}

/// With emission off, a slot for a template whose policy has no forward
/// rules is built without policy annotations, and its first Create inherits
/// the template's policy.
#[tokio::test]
async fn a_refill_without_forward_rules_or_emission_annotates_no_policy() -> TestResult {
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &NetworkPolicyV1::deny_all(), 3, 0x66).await?;

    let (summary, creates) = refill(&db.pool, &pool, GuardedClusterPolicyWrites::Off).await?;

    assert_eq!(summary.created_slots, 1);
    let [pod] = creates.as_slice() else {
        panic!("expected one pool pod create, got {}", creates.len());
    };
    assert_eq!(policy_annotations(pod), BTreeMap::new());
    Ok(())
}

/// Default deny with allow rules past the annotation limit.
fn oversized_policy() -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow = (0..5000)
        .map(|host| {
            pplx_space_net_common::EgressDestinationV1::Domain(
                format!("host-{host}.example.test").parse().unwrap(),
            )
            .into()
        })
        .collect();
    policy
}

/// A template policy a slot's Pod can't carry gets no slot, neither a Pod
/// nor a slot row: one with forward rules that no reference can name (here,
/// at generation 0), or one over the annotation limit.
#[rstest]
#[case::forward_rules_without_a_reference(forward_rule_policy(), 0)]
#[case::over_the_annotation_limit(oversized_policy(), 3)]
#[tokio::test]
async fn a_refill_builds_no_slot_for_a_policy_its_pod_cant_carry(
    #[case] policy: NetworkPolicyV1,
    #[case] generation: i64,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &policy, generation, 0x67).await?;

    let (summary, creates) = refill(&db.pool, &pool, GuardedClusterPolicyWrites::Emit).await?;

    assert_eq!(summary.created_slots, 0);
    assert!(creates.is_empty());
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 0));
    Ok(())
}

/// A worker that publishes the forward-rules label, with `services` as its
/// node-services readiness and four network slots.
fn labeled_worker(name: &str, services: Option<&str>) -> Node {
    let mut worker = wnode_slots(name, false, true, services, Some("4"));
    worker.metadata.labels.get_or_insert_default().insert(
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.into(),
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.into(),
    );
    worker
}

/// Whether `pod` requires a node that publishes the forward-rules label.
fn requires_forward_rules_label(pod: &Pod) -> bool {
    pod.spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node| {
            node.required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .is_some_and(|required| {
            required
                .node_selector_terms
                .iter()
                .flat_map(|term| term.match_expressions.iter().flatten())
                .any(|expr| expr.key == pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL)
        })
}

/// A refill planned with a forward-rules flag that the template's policy no
/// longer matches when the slot row is inserted (rules gained or lost between
/// the two reads) builds nothing: no slot row and no Pod. The next refill
/// plans with the current policy and builds the slot, requiring the label
/// exactly when the policy has forward rules.
#[rstest]
#[case::rules_gained(forward_rule_policy(), false)]
#[case::rules_lost(NetworkPolicyV1::deny_all(), true)]
#[tokio::test]
async fn a_refill_planned_before_a_forward_rules_change_builds_no_slot(
    #[case] policy: NetworkPolicyV1,
    #[case] admitted_forward_rules: bool,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &policy, 3, 0x69).await?;
    let pod_config = pool_pod_config();
    let node_health = cap([labeled_worker("w", OK)], &pod_config);
    let (kube, creates) = pod_recording_kube();
    let reconciler = Reconciler {
        guarded_cluster_policy_writes: GuardedClusterPolicyWrites::Emit,
        ..reconcile_test_reconciler(kube.clone(), pool.store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&pool.store, pool.config_id).await;
    let planned = DeferredConfigRefill {
        counts_before_create: PoolSlotCounts::default(),
        desired_creates: 1,
        move_creates: 0,
        placement: None,
        environment_read_warned: false,
        override_now: None,
    };
    let pods: Api<Pod> = Api::namespaced(kube, "space");

    let stale = reconciler
        .execute_admitted_refill(
            &config,
            &planned,
            None,
            admitted_forward_rules,
            1,
            &super::node_health::MoveBudgetGrant::default(),
            &node_health,
            &pods,
        )
        .await?;

    assert_eq!(stale.created_slots, 0);
    assert!(creates.lock().unwrap().is_empty());
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 0));

    let next_health = cap([labeled_worker("w", OK)], &pod_config);
    let (summary, next_creates) = refill_with_nodes(
        &db.pool,
        &pool,
        GuardedClusterPolicyWrites::Emit,
        &next_health,
    )
    .await?;
    assert_eq!(summary.created_slots, 1);
    let [pod] = next_creates.as_slice() else {
        panic!("expected one pool pod create, got {}", next_creates.len());
    };
    assert_eq!(requires_forward_rules_label(pod), !admitted_forward_rules);
    Ok(())
}

/// A refill for a template whose policy has egress forward rules counts only
/// workers that publish the forward-rules label: with one unlabeled worker it
/// builds no slot, and once that worker publishes the label it builds one.
#[tokio::test]
async fn a_forward_rules_refill_builds_slots_only_with_a_labeled_worker() -> TestResult {
    for labeled in [false, true] {
        let db = pg_test_db().await?;
        let pool = TemplatePool::new(&db.pool, &forward_rule_policy(), 3, 0x68).await?;
        let worker = if labeled {
            labeled_worker("w", OK)
        } else {
            wnode_slots("w", false, true, OK, Some("4"))
        };
        let node_health = cap([worker], &pool_pod_config());

        let (summary, creates) = refill_with_nodes(
            &db.pool,
            &pool,
            GuardedClusterPolicyWrites::Emit,
            &node_health,
        )
        .await?;

        assert_eq!(
            summary.created_slots,
            usize::from(labeled),
            "labeled {labeled}"
        );
        assert_eq!(creates.len(), usize::from(labeled), "labeled {labeled}");
    }
    Ok(())
}

/// A reconciler that sees `pod` and probes `worker`. Any Kubernetes request
/// it makes fails.
fn probing_reconciler(
    pool: &TemplatePool,
    postgres: &sqlx::PgPool,
    pod: Pod,
    worker: &TestWorkerApi,
    pod_config: SandboxPodConfigValues,
) -> Reconciler {
    let kube = ClientBuilder::new(
        tower::service_fn(|_: Request<KubeBody>| async {
            Err::<tonic::codegen::http::Response<KubeBody>, super::tests::BoxError>(
                "the pass made a Kubernetes request".into(),
            )
        }),
        "space",
    )
    .build();
    let (pod_store, mut pod_writer) = reflector::store();
    pod_writer.apply_watcher_event(&Event::Init);
    pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod)));
    pod_writer.apply_watcher_event(&Event::InitDone);
    Reconciler {
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        ready_probe: SbxManagerWarmSlotReadyProbe {
            sandbox_proxy_port: worker.port(),
            probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
        },
        pod_config,
        ..reconcile_test_reconciler(kube, pool.store.clone(), postgres.clone())
    }
}

/// A forward-rules config with one labeled worker whose node services aren't
/// ready, in a fleet that is mostly ready, builds its slot there, promotes it
/// once the worker answers ready and keeps it on the following pass.
#[tokio::test]
async fn a_forward_rules_slot_on_a_not_ready_labeled_worker_is_promoted_and_kept() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("warm-pool-probe-test-token")),
        ),
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
    ]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &forward_rule_policy(), 3, 0x6a).await?;
    let mut pod_config = pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let snapshot = || {
        cap(
            [
                labeled_worker("w-labeled", NR),
                wnode_slots("w-1", false, true, OK, Some("4")),
                wnode_slots("w-2", false, true, OK, Some("4")),
                wnode_slots("w-3", false, true, OK, Some("4")),
            ],
            &pod_config,
        )
    };
    let mut config = seeded_pool_config(&pool.store, pool.config_id).await;
    config.target_ready_slots = 1;
    let (kube, creates) = pod_recording_kube();
    let refilling = Reconciler {
        pod_config: pod_config.clone(),
        ..reconcile_test_reconciler(kube, pool.store.clone(), db.pool.clone())
    };
    let built = refilling.reconcile_config(&config, &snapshot()).await?;
    assert_eq!(built.created_slots, 1);
    let mut pod = creates.lock().unwrap()[0].clone();
    let running = running_ready_pod("pod-uid", "127.0.0.1", "w-labeled");
    pod.metadata.uid = running.metadata.uid;
    pod.spec.get_or_insert_default().node_name = Some("w-labeled".to_string());
    pod.status = running.status;
    let worker = TestWorkerApi::spawn_ready().await;
    let reconciler = probing_reconciler(&pool, &db.pool, pod, &worker, pod_config.clone());

    let promoted = reconciler.reconcile_config(&config, &snapshot()).await?;
    let kept = reconciler.reconcile_config(&config, &snapshot()).await?;

    assert_eq!(promoted.marked_ready_slots, 1);
    for summary in [promoted, kept] {
        assert_eq!(summary.deleted_unhealthy_node_slots, 0);
        assert_eq!(summary.created_slots, 0);
    }
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 1));
    Ok(())
}
