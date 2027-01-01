//! DB-backed tests for the network policy a refill builds a warm slot's Pod
//! with: its template's, named by the template's reference.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use kube::client::{Body as KubeBody, ClientBuilder};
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
use super::tests::{
    TestResult, kubernetes_json_response, reconcile_test_reconciler, seed_pool_config,
    seeded_pool_config,
};
use super::*;

const TEMPLATE: &str = "app-runtime";

fn forward_rule_policy() -> NetworkPolicyV1 {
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
    let (kube, creates) = pod_recording_kube();
    let reconciler = Reconciler {
        guarded_cluster_policy_writes: writes,
        ..reconcile_test_reconciler(kube, pool.store.clone(), postgres.clone())
    };
    let config = seeded_pool_config(&pool.store, pool.config_id).await;
    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await?;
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
