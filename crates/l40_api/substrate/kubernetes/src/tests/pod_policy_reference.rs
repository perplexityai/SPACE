//! The network policy annotations each Pod write sends to Kubernetes: the
//! policy, its generation and the reference that names both, read off the
//! request the apiserver receives.

use std::sync::{Arc, Mutex};

use axum::http::{Method, StatusCode};
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1,
};
use pplx_space_node_api_sim::{ScriptedReply, ScriptedWorkerConfig, start_scripted_worker};
use pplx_space_policy_authority::{
    GuardedClusterPolicyWrites, PolicyAuthority, expected_cluster_policy_ref,
};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::{
    SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
    SANDBOX_NETWORK_POLICY_ANNOTATION, SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION,
    SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION, SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use pplx_space_sbx_mgr_client::proto as sbx;
use pplx_space_sql_locator::sql;

use super::environment_placement::seed_template;
use super::*;
use crate::pod_ops::{ActivationAttemptAssignment, PodMaterializationOwnership};
use crate::test_fixtures::adapter_characterization_tests::*;
use crate::test_fixtures::pooled_adoption::*;

type TestResult<T = ()> = Result<T, BoxError>;

const TEMPLATE: &str = "seed";
const RESTORE_URI: &str = "s3://space-test/suspend-snapshots/policy?region=us-east-1";

/// What a Pod's annotations say about its policy.
#[derive(Debug, PartialEq)]
struct PodPolicy {
    policy: NetworkPolicyV1,
    generation: String,
    reference: Option<String>,
}

impl PodPolicy {
    /// Read off a Pod body or a patch of one.
    fn sent(body: &serde_json::Value) -> Self {
        let annotation = |key: &str| {
            body.pointer("/metadata/annotations")
                .and_then(|annotations| annotations.get(key))
                .and_then(serde_json::Value::as_str)
        };
        Self {
            policy: serde_json::from_str(
                annotation(SANDBOX_NETWORK_POLICY_ANNOTATION).expect("a policy annotation"),
            )
            .expect("the policy decodes"),
            generation: annotation(SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION)
                .expect("a generation annotation")
                .to_string(),
            reference: annotation(SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION)
                .map(str::to_string),
        }
    }

    /// The template's `policy` at the template's `generation`.
    fn inherited(policy: &NetworkPolicyV1, generation: u64) -> Self {
        Self {
            policy: policy.clone(),
            generation: "0".to_string(),
            reference: Some(template_ref(policy, generation).to_string()),
        }
    }

    /// `sandbox_id`'s own `policy` at `generation`.
    fn overriding(sandbox_id: SandboxId, policy: &NetworkPolicyV1, generation: u64) -> Self {
        Self {
            policy: policy.clone(),
            generation: generation.to_string(),
            reference: expected_cluster_policy_ref(
                GuardedClusterPolicyWrites::Emit,
                EffectiveNetworkPolicyRefScope::Sandbox,
                &sandbox_id.to_string(),
                generation,
                policy,
            )
            .map(|reference| reference.to_string()),
        }
    }
}

fn template_ref(policy: &NetworkPolicyV1, generation: u64) -> EffectiveNetworkPolicyRef {
    expected_cluster_policy_ref(
        GuardedClusterPolicyWrites::Emit,
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        generation,
        policy,
    )
    .expect("a template reference")
}

async fn set_template(
    pool: &sqlx::PgPool,
    policy: &NetworkPolicyV1,
    generation: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE templates SET network_policy_json = $1, network_policy_generation = $2
         WHERE name = 'seed'"
    ))
    .bind(serde_json::to_value(policy)?)
    .bind(generation)
    .execute(pool)
    .await?;
    Ok(())
}

/// Record `policy`, or inheritance, as the sandbox's own at `generation`.
async fn set_override(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    policy: Option<&NetworkPolicyV1>,
    generation: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1, network_policy_generation = $2
          WHERE id = $3"
    ))
    .bind(policy.map(serde_json::to_value).transpose()?)
    .bind(generation)
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Update the template to `policy` at `generation` as the next execution
/// row is inserted.
async fn update_template_with_the_next_claim(
    pool: &sqlx::PgPool,
    policy: &NetworkPolicyV1,
    generation: i64,
) -> TestResult {
    let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
    let policy = serde_json::to_string(policy)?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION update_seed_template() RETURNS trigger LANGUAGE plpgsql AS $body$
         BEGIN
             UPDATE templates
                SET network_policy_json = $policy${policy}$policy$::jsonb,
                    network_policy_generation = {generation}
              WHERE name = 'seed';
             RETURN NEW;
         END $body$;
         CREATE TRIGGER update_seed_template AFTER INSERT ON {table}
             FOR EACH ROW EXECUTE FUNCTION update_seed_template();"
    )))
    .execute(pool)
    .await?;
    Ok(())
}

fn emitting(mut substrate: KubernetesSubstrate) -> KubernetesSubstrate {
    substrate.k8s.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Emit;
    substrate
}

/// The one Pod create the apiserver received.
fn sole_create(creates: &Mutex<Vec<serde_json::Value>>) -> serde_json::Value {
    let creates = creates.lock().expect("capture mutex poisoned");
    let [pod] = creates.as_slice() else {
        panic!("expected one pod create, got {}", creates.len());
    };
    pod.clone()
}

/// A cold create's Pod carries the policy the sandbox has once its execution
/// is claimed, whatever the request carried.
#[rstest::rstest]
#[case::inherited(false, false)]
#[case::overriding(true, true)]
#[case::override_cleared_before_the_claim(true, false)]
#[case::override_set_before_the_claim(false, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_cold_create_sends_the_claimed_sandboxs_policy(
    #[case] requested_override: bool,
    #[case] stored_override: bool,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    seed_template(&db.pool).await?;
    let (own, template) = (NetworkPolicyV1::deny_all(), NetworkPolicyV1::allow_all());
    set_template(&db.pool, &template, 4).await?;
    let stored_generation = if requested_override == stored_override {
        1
    } else {
        2
    };
    set_override(
        &db.pool,
        sandbox_id,
        stored_override.then_some(&own),
        stored_generation,
    )
    .await?;
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = emitting(substrate_with_store_and_client(db.pool.clone(), client));
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let request = CreateExecutionRequest {
        network_policy_override: requested_override.then_some(&own),
        template_network_policy: &template,
        template_network_policy_generation: 4,
        ..inputs.create_request(sandbox_id, &template_ref)
    };

    let _ = substrate.create_execution(request).await;

    let posts = requests_matching(&log, &Method::POST);
    let [post] = posts.as_slice() else {
        panic!("expected one pod create, got {posts:?}");
    };
    let expected = if stored_override {
        PodPolicy::overriding(sandbox_id, &own, u64::try_from(stored_generation)?)
    } else {
        PodPolicy::inherited(&template, 4)
    };
    assert_eq!(PodPolicy::sent(post.body.as_ref().unwrap()), expected);
    Ok(())
}

/// The generation 2 Pod a pass finds dead.
const STALE_POD: &str = "space-sbx-stale-g2";
const STALE_UID: &str = "stale-pod-uid";

fn dead_pod() -> Pod {
    let mut pod = Arc::unwrap_or_clone(sandbox_pod_on_node(STALE_POD, "node-a", 1, "Failed"));
    pod.metadata.uid = Some(STALE_UID.to_string());
    pod
}

/// A `started` sandbox whose generation 2 Pod is dead, in the reflector and
/// at the apiserver, which answers its delete with `deleted` and records each
/// Pod it is sent.
async fn substrate_with_dead_pod(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    deleted: StatusCode,
) -> TestResult<(KubernetesSubstrate, KubeLog)> {
    insert_materialized_execution(pool, sandbox_id, 2, STALE_POD, Some(STALE_UID), None).await?;
    let (client, log) = dead_pod_client(deleted);
    let substrate = substrate_with_store_client_proxy_port_and_pod(
        pool.clone(),
        client,
        DEFAULT_SANDBOX_PROXY_PORT,
        Some(dead_pod()),
    );
    Ok((substrate, log))
}

fn dead_pod_client(deleted: StatusCode) -> (Client, KubeLog) {
    scripted_kube_client(move |request| match request.method {
        Method::GET => pod_reply(&dead_pod()),
        Method::DELETE if deleted.is_success() => pod_reply(&dead_pod()),
        Method::DELETE => kube_status(deleted, "Conflict"),
        Method::POST => {
            let mut pod = request.body.clone().expect("a pod create has a body");
            pod["metadata"]["uid"] = "created-pod-uid".into();
            KubeReply::Json(StatusCode::CREATED, pod)
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    })
}

/// A Pod built in a dead Pod's place carries the policy read once its own
/// claim exists: a template update that lands with that claim is the Pod's.
#[rstest::rstest]
#[case::unchanged(false, GuardedClusterPolicyWrites::Emit)]
#[case::updated_with_the_claim(true, GuardedClusterPolicyWrites::Emit)]
#[case::updated_without_references(true, GuardedClusterPolicyWrites::Off)]
#[tokio::test(flavor = "current_thread")]
async fn a_replacement_pod_sends_the_policy_read_after_its_claim(
    #[case] update: bool,
    #[case] writes: GuardedClusterPolicyWrites,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started").await?;
    seed_template(&db.pool).await?;
    let (before, after) = (NetworkPolicyV1::allow_all(), NetworkPolicyV1::deny_all());
    set_template(&db.pool, &before, 4).await?;
    set_override(&db.pool, sandbox_id, None, 2).await?;
    let (mut substrate, log) =
        substrate_with_dead_pod(&db.pool, sandbox_id, StatusCode::OK).await?;
    substrate.k8s.guarded_cluster_policy_writes = writes;
    let sandbox = pplx_space_substrate::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    if update {
        update_template_with_the_next_claim(&db.pool, &after, 5).await?;
    }

    substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::new(
                None,
                None,
                Some(ActivationAttemptAssignment::new(
                    SandboxActivationAttemptId::new(),
                    SandboxTransitionTargetState::Started,
                    pplx_space_substrate::KeyResolution::Unresolved,
                )),
            ),
        )
        .await
        .map_err(|error| error.into_error())?;

    let creates = requests_matching(&log, &Method::POST);
    let [create] = creates.as_slice() else {
        panic!("expected one pod create, got {creates:?}");
    };
    let body = create.body.as_ref().expect("a pod create has a body");
    assert_eq!(
        body["metadata"]["annotations"][SANDBOX_EXECUTION_GENERATION_ANNOTATION],
        "3"
    );
    let mut expected = if update {
        PodPolicy::inherited(&after, 5)
    } else {
        PodPolicy::inherited(&before, 4)
    };
    if writes == GuardedClusterPolicyWrites::Off {
        expected.reference = None;
    }
    assert_eq!(PodPolicy::sent(body), expected);
    Ok(())
}

/// A pass that replaces a stale Pod deletes the Pod it found, by UID: a Pod
/// recreated under that name stays, and the pass is retried.
#[rstest::rstest]
#[case::still_creating(false)]
#[case::materialized(true)]
#[tokio::test(flavor = "current_thread")]
async fn replacing_a_stale_pod_deletes_only_the_pod_it_found(
    #[case] materialized: bool,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let lifecycle = if materialized { "started" } else { "creating" };
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, lifecycle).await?;
    let (substrate, log) = if materialized {
        substrate_with_dead_pod(&db.pool, sandbox_id, StatusCode::CONFLICT).await?
    } else {
        insert_creating_execution(&db.pool, sandbox_id, 2, STALE_POD).await?;
        aged::executions_claimed_and_idle_ten_minutes(&db.pool, sandbox_id).await?;
        let (client, log) = dead_pod_client(StatusCode::CONFLICT);
        (
            substrate_with_store_and_client(db.pool.clone(), client),
            log,
        )
    };
    let sandbox = pplx_space_substrate::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");

    let error = substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::default(),
        )
        .await
        .map_err(|error| error.into_error())
        .expect_err("the pass is retried");

    assert!(
        matches!(
            error,
            pplx_space_substrate::SubstrateError::Unavailable { .. }
        ),
        "{error:?}"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    let [delete] = deletes.as_slice() else {
        panic!("expected one pod delete, got {deletes:?}");
    };
    assert_eq!(
        delete
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/uid")),
        Some(&serde_json::json!(STALE_UID))
    );
    assert!(requests_matching(&log, &Method::POST).is_empty());
    assert_eq!(
        active_execution_row(&db.pool, sandbox_id).await?.generation,
        2
    );
    Ok(())
}

/// The successor a cross-node redrive builds carries the sandbox's policy
/// with its reference.
#[rstest::rstest]
#[case::inherited(false)]
#[case::overriding(true)]
#[tokio::test(flavor = "current_thread")]
async fn a_cross_node_successor_sends_the_sandboxs_policy(#[case] overriding: bool) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "restoring").await?;
    seed_template(&db.pool).await?;
    let (own, template) = (NetworkPolicyV1::deny_all(), NetworkPolicyV1::allow_all());
    set_template(&db.pool, &template, 4).await?;
    set_override(&db.pool, sandbox_id, overriding.then_some(&own), 3).await?;
    let creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = emitting(substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(Arc::clone(&creates)),
    ));
    let sandbox = pplx_space_substrate::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let mut claim = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    claim.row.route_activation_id = Some(SandboxActivationAttemptId::new());

    let _ = substrate
        .redrive_unschedulable_restore_cross_node_recorded(
            crate::metrics::sandbox::restore::RedrivePath::Retry,
            &sandbox,
            &claim,
            SandboxLifecycle::Restoring,
            Some("source-node"),
            Some(RESTORE_URI),
            None,
            None,
            None,
        )
        .await;

    let expected = if overriding {
        PodPolicy::overriding(sandbox_id, &own, 3)
    } else {
        PodPolicy::inherited(&template, 4)
    };
    assert_eq!(PodPolicy::sent(&sole_create(&creates)), expected);
    Ok(())
}

/// A pool Pod the apiserver holds under `uid`, and the patches it was sent.
/// As the apiserver does, it refuses a patch naming another UID.
struct PoolPod {
    uid: &'static str,
    annotations: Mutex<Option<serde_json::Value>>,
    patches: Mutex<Vec<serde_json::Value>>,
}

/// Adopt `inputs`' claim with the worker confirming `confirmed`, against an
/// apiserver holding the claimed Pod's name under `uid` and an empty Pod cache.
async fn adopt(
    inputs: &PooledInputs,
    confirmed: sbx::SetNetworkPolicyResponse,
    uid: &'static str,
) -> TestResult<(Result<(), ControllerError>, Arc<PoolPod>)> {
    let pod = Arc::new(PoolPod {
        uid,
        annotations: Mutex::default(),
        patches: Mutex::default(),
    });
    let held = Arc::clone(&pod);
    let (client, _log) = scripted_kube_client(move |request| {
        let (&Method::PATCH, Some(patch)) = (&request.method, &request.body) else {
            return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
        };
        held.patches.lock().unwrap().push(patch.clone());
        let metadata = &patch["metadata"];
        if metadata.get("uid").is_some_and(|uid| uid != held.uid) {
            return kube_status(StatusCode::UNPROCESSABLE_ENTITY, "Invalid");
        }
        *held.annotations.lock().unwrap() = metadata.get("annotations").cloned();
        pod_reply(&sandbox_pod_on_node(
            POOLED_POD_NAME,
            "node-a",
            1,
            "Running",
        ))
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
        inputs.accepted(),
        SET_NETWORK_POLICY,
        ScriptedReply::message(&confirmed),
    )))
    .await?;
    let mut substrate = emitting(substrate_without_store(worker.port));
    substrate.k8s.client = client;
    substrate.pod_store = crate::sandbox_pod_view::sandbox_pod_cache().0;

    let outcome = prepare(&substrate, inputs, false).await;
    Ok((outcome, pod))
}

/// The answer that confirms `inputs`' template default at the request's
/// template generation, 7.
fn confirms_template(inputs: &PooledInputs) -> sbx::SetNetworkPolicyResponse {
    let policy = &inputs.create.template_policy;
    sbx::SetNetworkPolicyResponse {
        effective_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(policy)),
        inherited: true,
        source_template: TEMPLATE.to_string(),
        effective_generation: 7,
        authority: PolicyAuthority::Cluster.as_proto_i32(),
        applied_policy_ref: template_ref(policy, 7).to_string(),
        ..Default::default()
    }
}

/// An inheriting adoption patches the claimed Pod, by UID, with the
/// template's policy and its reference, whether or not the gateway reports
/// the reference it installed.
#[rstest::rstest]
#[case::reported(true)]
#[case::not_reported(false)]
#[tokio::test(flavor = "current_thread")]
async fn an_inheriting_adoption_patches_the_claimed_pod(#[case] reported: bool) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    let mut confirmed = confirms_template(&inputs);
    if !reported {
        confirmed.applied_policy_ref.clear();
    }

    let (outcome, pod) = adopt(&inputs, confirmed, POOLED_POD_UID).await?;
    outcome?;

    let patches = pod.patches.lock().unwrap();
    let [patch] = patches.as_slice() else {
        panic!("expected one patch, got {patches:?}");
    };
    let policy_json = serde_json::to_string(&inputs.create.template_policy)?;
    assert_eq!(
        *patch,
        serde_json::json!({ "metadata": { "uid": POOLED_POD_UID, "annotations": {
            (SANDBOX_NETWORK_POLICY_ANNOTATION): null,
            (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION): null,
            (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION): null,
            (SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION): policy_json,
            (SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION): template_ref(&inputs.create.template_policy, 7).to_string(),
        } } })
    );
    Ok(())
}

/// An adoption's patch changes only the Pod it claimed: a Pod recreated
/// under the same name keeps its annotations, and the adoption rolls back when
/// the UID-fenced patch cannot be confirmed.
#[tokio::test(flavor = "current_thread")]
async fn an_adoption_leaves_a_recreated_pod_unchanged() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let inputs = PooledInputs::new();

    let (outcome, pod) = adopt(&inputs, confirms_template(&inputs), "a-later-pod-uid").await?;

    assert!(outcome.is_err(), "mismatched UID must roll back adoption");
    assert_eq!(pod.patches.lock().unwrap().len(), 1);
    assert_eq!(*pod.annotations.lock().unwrap(), None);
    Ok(())
}

/// An answer without an installed reference confirms the template default
/// only as the cluster's policy from the requested template.
#[rstest::rstest]
#[case::local_authority(PolicyAuthority::Local, TEMPLATE)]
#[case::another_template(PolicyAuthority::Cluster, "other")]
#[case::no_template(PolicyAuthority::Cluster, "")]
#[tokio::test(flavor = "current_thread")]
async fn an_adoption_records_only_the_requested_templates_cluster_policy(
    #[case] authority: PolicyAuthority,
    #[case] source_template: &str,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    let confirmed = sbx::SetNetworkPolicyResponse {
        authority: authority.as_proto_i32(),
        source_template: source_template.to_string(),
        applied_policy_ref: String::new(),
        ..confirms_template(&inputs)
    };

    // The Pod isn't in the adapter's cache, so the adoption clears the
    // annotations it may have been built with.
    let (outcome, pod) = adopt(&inputs, confirmed, POOLED_POD_UID).await?;
    outcome?;

    assert_eq!(
        *pod.patches.lock().unwrap(),
        [
            serde_json::json!({ "metadata": { "uid": POOLED_POD_UID, "annotations": {
            (SANDBOX_NETWORK_POLICY_ANNOTATION): null,
            (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION): null,
            (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION): null,
            (SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION): null,
            (SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION): null,
        } } })
        ]
    );
    Ok(())
}

/// A delayed policy-read failure from an earlier restore attempt cannot retire
/// a `creating` execution claim after another attempt takes over the restore
/// lease.
#[tokio::test(flavor = "current_thread")]
async fn delayed_policy_read_failure_does_not_retire_taken_over_restore_claim() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let lease_a = uuid::Uuid::now_v7();
    let lease_b = uuid::Uuid::now_v7();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "restoring").await?;
    seed_template(&db.pool).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes \
         SET restore_lease_token = $2, \
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes', \
             network_policy_override_json = NULL, \
             network_policy_generation = 0 \
         WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(lease_a)
    .execute(&db.pool)
    .await?;

    let (client, _requests) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let substrate = emitting(substrate_with_store_and_client(db.pool.clone(), client));

    let claim_a = substrate
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(lease_a),
            None,
            None,
            None,
        )
        .await?;
    assert!(claim_a.created);

    // Attempt B takes over the restore lease before attempt A's policy read fails.
    sqlx::query(sql!(
        "UPDATE sandboxes \
         SET restore_lease_token = $2, \
             network_policy_override_json = '{\"invalid\": true}'::jsonb, \
             network_policy_generation = 1 \
         WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(lease_b)
    .execute(&db.pool)
    .await?;

    let build = crate::pod_policy_ref::PodBuildIdentity {
        execution_generation: claim_a.row.generation,
        has_activation_attempt: false,
        gvisor: false,
        runtime_upgrade: false,
    };
    let err = substrate
        .pod_network_policy_for_build(sandbox_id, build, &claim_a, Some(lease_a))
        .await
        .expect_err("malformed network policy json must fail policy load");
    assert!(
        !err.to_string().is_empty(),
        "policy load failure should return an error"
    );

    let active = pplx_space_sandbox_store::k8s_executions::active_execution(
        &db.pool,
        sandbox_id,
        crate::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?;
    assert_eq!(
        active.as_ref().map(|row| row.generation),
        Some(claim_a.row.generation),
        "delayed failure from stale lease_a must not retire taken-over generation"
    );

    // By contrast, a policy-read failure under the current lease_b does retire
    // the unmaterialized creating claim.
    let err_b = substrate
        .pod_network_policy_for_build(sandbox_id, build, &claim_a, Some(lease_b))
        .await
        .expect_err("malformed network policy json must fail policy load");
    assert!(!err_b.to_string().is_empty());

    let active_after_b = pplx_space_sandbox_store::k8s_executions::active_execution(
        &db.pool,
        sandbox_id,
        crate::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?;
    assert!(
        active_after_b.is_none(),
        "failure under the active lease_b should retire the unmaterialized claim"
    );
    Ok(())
}
