//! DB-backed tests for warm slots whose Pods are built with their template's
//! policy as a seed: the policy annotations a refill renders, and the policy
//! update that moves such a slot onto its template's policy before it's
//! promoted.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use kube::{
    client::{Body as KubeBody, ClientBuilder},
    runtime::{reflector, watcher::Event},
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::{NewPoolSlot, PoolSlot};
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_execution_spec::VcpuCount;
use pplx_space_net_common::{
    CredentialHeaderBindingV1, EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope,
    EgressForwardRuleV1, EgressForwardTargetV1, NetworkCredentialDestinationV1, NetworkPolicyV1,
    network_policy_hash,
};
use pplx_space_policy_authority::{GuardedClusterPolicyWrites, PolicyAuthority};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION, SANDBOX_NETWORK_POLICY_ANNOTATION,
    SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION, SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
    SANDBOX_POOL_CONFIG_ID_KEY, SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM,
};
use pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use rstest::rstest;
use tonic::Code;
use tonic::codegen::http::{Method, Request, StatusCode};

use super::node_health::{NodeEvictionScope, NodeHealthSnapshot};
use super::probe::{SbxManagerWarmSlotReadyProbe, WARM_SLOT_STARTED_PROBE_TIMEOUT};
use super::tests::{
    PolicyAnswer, SET_SANDBOX_NETWORK_POLICY, TestResult, TestWorkerApi, kubernetes_json_response,
    reconcile_test_reconciler, running_ready_pod, seed_pool_config, seeded_pool_config,
};
use super::*;

const TEMPLATE: &str = "app-runtime";

/// The worker probes reach the test worker only with an internal token set.
fn enter_probe_process() -> bool {
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("warm-pool-probe-test-token")),
        ),
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
    ])
}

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
    template_release_id: Uuid,
    content_hash: ContentHash,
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
            template_release_id,
            content_hash,
        })
    }

    async fn warming_slot(&self) -> TestResult<PoolSlot> {
        let template_name = TemplateName::parse(TEMPLATE)?;
        let pod_name = format!("space-sbx-{}-g1", Uuid::now_v7().simple());
        Ok(self
            .store
            .insert_warming_slot(NewPoolSlot {
                config_id: self.config_id,
                template_release_id: self.template_release_id,
                reserved_sandbox_id: SandboxId::new(),
                template_name: &template_name,
                content_hash: self.content_hash,
                vcpu: VcpuCount::try_from_u32(2)?,
                memory: MemorySize::mib(1024)?,
                pod_name: &pod_name,
                pod_namespace: "space",
            })
            .await?)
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

/// `slot`'s Pod, running and ready on 127.0.0.1, where the test worker
/// listens; built with the template reference `seed` when it's a seeded
/// slot.
fn slot_pod(
    slot: &PoolSlot,
    config_id: Uuid,
    seed: Option<&EffectiveNetworkPolicyRef>,
) -> SandboxPodView {
    let mut pod = running_ready_pod("pod-uid", "127.0.0.1", "worker-1");
    pod.metadata.name = Some(slot.pod_name.clone());
    pod.metadata.namespace = Some("space".to_string());
    pod.metadata.labels = Some(BTreeMap::from([
        (
            SANDBOX_POOL_ROLE_KEY.to_string(),
            SANDBOX_POOL_ROLE_WARM.to_string(),
        ),
        (
            SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
            config_id.to_string(),
        ),
    ]));
    pod.metadata.annotations = seed.map(|reference| {
        BTreeMap::from([(
            SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION.to_string(),
            reference.to_string(),
        )])
    });
    SandboxPodView::from(pod)
}

/// A reconciler that sees `pod` and probes the test worker. It makes no
/// Kubernetes request: a slot young enough to keep is left in place.
fn observing_reconciler(
    pool: &TemplatePool,
    postgres: &sqlx::PgPool,
    pod: SandboxPodView,
    worker: &TestWorkerApi,
    writes: GuardedClusterPolicyWrites,
) -> Reconciler {
    let kube = ClientBuilder::new(
        tower::service_fn(|_: Request<KubeBody>| async {
            Err::<tonic::codegen::http::Response<KubeBody>, super::tests::BoxError>(
                "warming observation made a Kubernetes request".into(),
            )
        }),
        "space",
    )
    .build();
    let (pod_store, mut pod_writer) = reflector::store();
    pod_writer.apply_watcher_event(&Event::Init);
    pod_writer.apply_watcher_event(&Event::InitApply(pod));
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
        guarded_cluster_policy_writes: writes,
        ..reconcile_test_reconciler(kube, pool.store.clone(), postgres.clone())
    }
}

async fn observe(reconciler: &Reconciler, pool: &TemplatePool) -> TestResult<ReconcileSummary> {
    let config = seeded_pool_config(&pool.store, pool.config_id).await;
    let empty = NodeHealthSnapshot::empty();
    Ok(reconciler
        .observe_warming_slots(&config, NodeEvictionScope::unobserved(&empty))
        .await?)
}

/// An inheriting confirmation of `policy`, reporting `applied` installed.
fn confirmed(policy: &NetworkPolicyV1, applied: &str) -> PolicyAnswer {
    Ok(SetNetworkPolicyResponse {
        effective_policy: Some(policy.into()),
        inherited: true,
        source_template: TEMPLATE.to_string(),
        applied_policy_ref: applied.to_string(),
        ..Default::default()
    })
}

/// A seeded slot is promoted once the update that moves it onto its
/// template's policy is confirmed: the gateway reports the template's
/// reference installed, or a later generation of the template's policy, or,
/// for a policy without forward rules, no reference.
#[rstest]
#[case::the_template_reference_installed(forward_rule_policy(), Some(2))]
#[case::a_later_generation_of_the_template_policy(forward_rule_policy(), Some(3))]
#[case::no_reference_for_a_policy_without_forward_rules(NetworkPolicyV1::deny_all(), None)]
#[tokio::test]
async fn a_seeded_slot_is_promoted_once_its_template_policy_is_confirmed(
    #[case] policy: NetworkPolicyV1,
    #[case] applied_generation: Option<u64>,
) -> TestResult {
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &policy, 2, 0x61).await?;
    let slot = pool.warming_slot().await?;
    let expected = template_ref(2, &policy);
    let applied = applied_generation.map_or(String::new(), |generation| {
        template_ref(generation, &policy).to_string()
    });
    let worker = TestWorkerApi::spawn_answering_policy(vec![confirmed(&policy, &applied)]).await;
    let pod = slot_pod(&slot, pool.config_id, Some(&expected));
    let reconciler = observing_reconciler(
        &pool,
        &db.pool,
        pod,
        &worker,
        GuardedClusterPolicyWrites::Emit,
    );

    let summary = observe(&reconciler, &pool).await?;

    assert_eq!(summary.marked_ready_slots, 1);
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 1));
    // The update an inheriting warm-pool adoption sends: no override, the
    // template's policy at generation 0 with cluster authority, confirmed by
    // the gateway, and the template's policy and reference as the default
    // it expects.
    let [request] = worker.policy_requests().try_into().unwrap();
    assert_eq!(request.sandbox_id, slot.reserved_sandbox_id.to_string());
    assert_eq!(request.policy, None);
    assert!(request.inherit_template);
    assert_eq!(request.policy_generation, 0);
    assert_eq!(request.authority, PolicyAuthority::Cluster.as_proto_i32());
    assert!(request.sync_to_gateway);
    assert_eq!(request.expected_policy_ref, expected.to_string());
    assert_eq!(request.template_network_policy, Some((&policy).into()));
    assert_eq!(request.template_network_policy_generation, 2);
    assert_eq!(
        request.template_network_policy_authority,
        PolicyAuthority::Cluster.as_proto_i32()
    );
    Ok(())
}

/// A seeded slot whose template's policy isn't confirmed stays warming: the
/// update fails, or confirms no inherited policy, or the gateway reports
/// another policy installed, or no reference for a policy with forward
/// rules. A later pass sends the update again.
#[rstest]
#[case::the_update_fails(Err(Code::Unavailable))]
#[case::no_inherited_policy(Ok(SetNetworkPolicyResponse {
    effective_policy: Some((&forward_rule_policy()).into()),
    inherited: false,
    applied_policy_ref: template_ref(2, &forward_rule_policy()).to_string(),
    ..Default::default()
}))]
#[case::an_earlier_generation_installed(confirmed(
    &forward_rule_policy(),
    &template_ref(1, &forward_rule_policy()).to_string(),
))]
#[case::no_reference_for_forward_rules(confirmed(&forward_rule_policy(), ""))]
#[tokio::test]
async fn a_seeded_slot_stays_warming_until_its_template_policy_is_confirmed(
    #[case] answer: PolicyAnswer,
) -> TestResult {
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let policy = forward_rule_policy();
    let pool = TemplatePool::new(&db.pool, &policy, 2, 0x62).await?;
    let slot = pool.warming_slot().await?;
    let expected = template_ref(2, &policy);
    let worker = TestWorkerApi::spawn_answering_policy(vec![
        answer,
        confirmed(&policy, &expected.to_string()),
    ])
    .await;
    let pod = slot_pod(&slot, pool.config_id, Some(&expected));
    let reconciler = observing_reconciler(
        &pool,
        &db.pool,
        pod,
        &worker,
        GuardedClusterPolicyWrites::Emit,
    );

    let first = observe(&reconciler, &pool).await?;
    let counts = pool.store.slot_counts(pool.config_id).await?;

    assert_eq!(first.marked_ready_slots, 0);
    assert_eq!((counts.warming, counts.ready), (1, 0));
    let second = observe(&reconciler, &pool).await?;
    assert_eq!(second.marked_ready_slots, 1);
    assert_eq!(worker.calls(SET_SANDBOX_NETWORK_POLICY), 2);
    Ok(())
}

/// A seeded slot moves onto the policy its template has when the slot is
/// promoted, not the one its Pod was built with: the update names the
/// template's current policy, generation and reference.
#[tokio::test]
async fn a_seeded_slot_moves_onto_the_policy_its_template_has_now() -> TestResult {
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let built = NetworkPolicyV1::deny_all();
    let pool = TemplatePool::new(&db.pool, &built, 1, 0x63).await?;
    let slot = pool.warming_slot().await?;
    let pod = slot_pod(&slot, pool.config_id, Some(&template_ref(1, &built)));
    let now = forward_rule_policy();
    set_template_policy(&db.pool, &now, 4).await?;
    let expected = template_ref(4, &now);
    let worker =
        TestWorkerApi::spawn_answering_policy(vec![confirmed(&now, &expected.to_string())]).await;
    let reconciler = observing_reconciler(
        &pool,
        &db.pool,
        pod,
        &worker,
        GuardedClusterPolicyWrites::Emit,
    );

    let summary = observe(&reconciler, &pool).await?;

    assert_eq!(summary.marked_ready_slots, 1);
    let [request] = worker.policy_requests().try_into().unwrap();
    assert_eq!(request.expected_policy_ref, expected.to_string());
    assert_eq!(request.template_network_policy, Some((&now).into()));
    assert_eq!(request.template_network_policy_generation, 4);
    Ok(())
}

/// With emission off, a slot seeded with forward rules whose template has
/// since dropped them still sends its update with the template's current
/// reference, and is promoted once that is confirmed.
#[tokio::test]
async fn a_seeded_slot_sends_its_update_with_a_reference_with_emission_off() -> TestResult {
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let built = forward_rule_policy();
    let pool = TemplatePool::new(&db.pool, &built, 2, 0x65).await?;
    let slot = pool.warming_slot().await?;
    let pod = slot_pod(&slot, pool.config_id, Some(&template_ref(2, &built)));
    let now = NetworkPolicyV1::deny_all();
    set_template_policy(&db.pool, &now, 3).await?;
    let expected = template_ref(3, &now);
    let worker =
        TestWorkerApi::spawn_answering_policy(vec![confirmed(&now, &expected.to_string())]).await;
    let reconciler = observing_reconciler(
        &pool,
        &db.pool,
        pod,
        &worker,
        GuardedClusterPolicyWrites::Off,
    );

    let summary = observe(&reconciler, &pool).await?;

    assert_eq!(summary.marked_ready_slots, 1);
    let [request] = worker.policy_requests().try_into().unwrap();
    assert_eq!(request.expected_policy_ref, expected.to_string());
    assert_eq!(request.template_network_policy, Some((&now).into()));
    assert_eq!(request.template_network_policy_generation, 3);
    Ok(())
}

/// A slot whose Pod was built without a seed takes its template's policy
/// from its first Create, and is promoted without a policy update.
#[tokio::test]
async fn a_slot_built_without_a_seed_is_promoted_without_a_policy_update() -> TestResult {
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &forward_rule_policy(), 2, 0x64).await?;
    let slot = pool.warming_slot().await?;
    let worker = TestWorkerApi::spawn_answering_policy(Vec::new()).await;
    let pod = slot_pod(&slot, pool.config_id, None);
    let reconciler = observing_reconciler(
        &pool,
        &db.pool,
        pod,
        &worker,
        GuardedClusterPolicyWrites::Emit,
    );

    let summary = observe(&reconciler, &pool).await?;

    assert_eq!(summary.marked_ready_slots, 1);
    assert_eq!(worker.calls(SET_SANDBOX_NETWORK_POLICY), 0);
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
    const KEYS: [&str; 4] = [
        SANDBOX_NETWORK_POLICY_ANNOTATION,
        SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
        SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION,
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

/// A refill builds a slot's Pod with its template's policy as a seed: the
/// policy at generation 0 with cluster authority, and the template's
/// reference, which marks the slot for the update before promotion. With
/// emission on, a policy without forward rules is seeded too; with it off,
/// only one with forward rules is.
#[rstest]
#[case::forward_rules_with_emission_off(forward_rule_policy(), GuardedClusterPolicyWrites::Off)]
#[case::forward_rules_with_emission_on(forward_rule_policy(), GuardedClusterPolicyWrites::Emit)]
#[case::no_forward_rules_with_emission_on(
    NetworkPolicyV1::deny_all(),
    GuardedClusterPolicyWrites::Emit
)]
#[tokio::test]
async fn a_refill_builds_slot_pods_with_their_template_policy_as_a_seed(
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
            (SANDBOX_NETWORK_POLICY_ANNOTATION, policy_json.as_str()),
            (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION, "0"),
            (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION, "cluster"),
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
async fn a_refill_without_forward_rules_or_emission_builds_slot_pods_without_a_seed() -> TestResult
{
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

/// A template policy with forward rules that no reference can name (here,
/// at generation 0) gets no slot: no Pod and no slot row.
#[tokio::test]
async fn a_refill_builds_no_slot_for_forward_rules_without_a_reference() -> TestResult {
    let db = pg_test_db().await?;
    let pool = TemplatePool::new(&db.pool, &forward_rule_policy(), 0, 0x67).await?;

    let (summary, creates) = refill(&db.pool, &pool, GuardedClusterPolicyWrites::Emit).await?;

    assert_eq!(summary.created_slots, 0);
    assert!(creates.is_empty());
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 0));
    Ok(())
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
    let worker = || {
        let mut worker = super::readiness_tests::wnode_slots(
            "w",
            false,
            true,
            super::readiness_tests::OK,
            Some("4"),
        );
        worker.metadata.labels.get_or_insert_default().insert(
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.into(),
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.into(),
        );
        worker
    };
    let pod_config = super::tests::pool_pod_config();
    let node_health = super::readiness_tests::cap([worker()], &pod_config);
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
            &node_health,
            &pods,
        )
        .await?;

    assert_eq!(stale.created_slots, 0);
    assert!(creates.lock().unwrap().is_empty());
    let counts = pool.store.slot_counts(pool.config_id).await?;
    assert_eq!((counts.warming, counts.ready), (0, 0));

    let next_health = super::readiness_tests::cap([worker()], &pod_config);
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
        let mut worker = super::readiness_tests::wnode_slots(
            "w",
            false,
            true,
            super::readiness_tests::OK,
            Some("4"),
        );
        if labeled {
            worker.metadata.labels.get_or_insert_default().insert(
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.into(),
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.into(),
            );
        }
        let node_health = super::readiness_tests::cap([worker], &super::tests::pool_pod_config());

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

/// A forward-rules config with one labeled worker whose node services aren't
/// ready, in a fleet that is mostly ready, builds its slot there, promotes it
/// and keeps it on the following pass.
#[tokio::test]
async fn a_forward_rules_slot_on_a_not_ready_labeled_worker_is_promoted_and_kept() -> TestResult {
    use super::readiness_tests::{NR, OK, cap, wnode_slots};
    if !enter_probe_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let policy = forward_rule_policy();
    let pool = TemplatePool::new(&db.pool, &policy, 3, 0x6a).await?;
    let mut labeled = wnode_slots("w-labeled", false, true, NR, Some("4"));
    labeled.metadata.labels.get_or_insert_default().insert(
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.into(),
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.into(),
    );
    let mut pod_config = super::tests::pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let snapshot = || {
        cap(
            [
                labeled.clone(),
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
    let worker = TestWorkerApi::spawn_answering_policy(vec![confirmed(
        &policy,
        &template_ref(3, &policy).to_string(),
    )])
    .await;
    let reconciler = Reconciler {
        pod_config: pod_config.clone(),
        ..observing_reconciler(
            &pool,
            &db.pool,
            SandboxPodView::from(pod),
            &worker,
            GuardedClusterPolicyWrites::Emit,
        )
    };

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
