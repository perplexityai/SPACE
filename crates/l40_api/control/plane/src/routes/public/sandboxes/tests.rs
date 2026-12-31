use pplx_space_accounts::NodeId;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage,
};
use pplx_space_public_operation_store::operations;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_state_reconciliation::{
    FACET_SANDBOX_DESIRED_STATE, SANDBOX_FAILURE_ACTIVATION_ATTEMPT_ID_KEY,
    SANDBOX_FAILURE_EPISODE_KEY, SANDBOX_FAILURE_EXECUTION_GENERATION_KEY,
    SANDBOX_FAILURE_POD_UID_KEY,
};
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::controllers::sandbox::list_page::{
    MAX_SANDBOX_LIST_PAGE_BYTES, TEST_SANDBOX_LIST_PAGE_BYTES,
};
use crate::metrics::sandbox::api::{ClientIdTag, scope_request_client_id};
use crate::public_operations::SubjectSandboxQuota;
use crate::routes::mirror::IDEMPOTENCY_KEY_HEADER;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, pg_test_db, pg_test_db_with_max_connections,
};

mod substrate_scope;

const INTERNAL_FAILURE_REASON: &str = "guest health probe timed out: internal socket detail";
const CURRENT_EXECUTION_GENERATION: i64 = 7;
const CURRENT_POD_UID: &str = "pod-attempt-a";
const REPLACEMENT_POD_UID: &str = "pod-attempt-b";

/// The create's stored payload, read without claiming it: no read verb
/// returns a create's payload, and production reads it only through the
/// executors' claims.
async fn create_payload(
    pool: &PgPool,
    operation_id: OperationId,
) -> TestDbResult<serde_json::Value> {
    Ok(
        pplx_space_public_operation_store::test_support::stored_payload(pool, operation_id)
            .await?
            .ok_or("the operation is recorded")?,
    )
}

/// A native API key for `key` in the seed org with no creator, as a key
/// whose creator was deleted is: the key outlives its creator, whose
/// deletion clears `created_by`.
async fn insert_creatorless_api_key(pool: &PgPool, name: &str, key: &str) -> TestDbResult<()> {
    let creator = UserId::new();
    pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id: creator,
            email: format!("{name}-{creator}@example.com"),
            password_hash: "x".to_string(),
            display_name: name.to_string(),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            role: pplx_space_accounts_store::UserRole::Member,
        },
    )
    .await?;
    pplx_space_accounts_store::api_keys::create_api_key(
        pool,
        pplx_space_accounts_store::api_keys::CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            name,
            key_hash: &crate::auth::hash_token(key),
            created_by: creator,
            allowed_surfaces: &[pplx_space_accounts_store::ApiSurface::Native],
        },
    )
    .await?;
    pplx_space_accounts_store::users::delete_user(pool, creator)
        .await?
        .then_some(())
        .ok_or("the key's creator is deleted")?;
    Ok(())
}

/// Register a Direct worker as the Direct node registry does.
async fn register_direct_node(pool: &PgPool) -> TestDbResult<NodeId> {
    let node_id = NodeId::new();
    pplx_space_node_registration_store::direct::registry::register_node(
        pool,
        node_id,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(node_id)
}

/// Register a ready Kubernetes worker as the node sync does, with its
/// `node_k8s` row.
async fn register_kubernetes_node(pool: &PgPool) -> TestDbResult<NodeId> {
    let node_id = NodeId::new();
    let name = format!("node-{}", node_id.as_uuid().simple());
    let uid = Uuid::now_v7().to_string();
    let mut tx = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(node_id)
}

/// What a seeded sandbox is created with, beyond the seed user, org and
/// template.
struct SandboxSeed {
    managed_by: &'static str,
    auto_lifecycle: AutoLifecyclePolicy,
    metadata: pplx_space_sandbox_store::SandboxMetadata,
    env: std::collections::BTreeMap<String, String>,
}

impl SandboxSeed {
    fn new(managed_by: &'static str) -> Self {
        Self {
            managed_by,
            auto_lifecycle: AutoLifecyclePolicy::default(),
            metadata: Default::default(),
            env: Default::default(),
        }
    }

    /// Insert the sandbox as a create inserts it: `creating` and unplaced,
    /// with the default network policy.
    async fn insert(&self, pool: &PgPool) -> TestDbResult<SandboxId> {
        let id = SandboxId::new();
        let network_policy =
            serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
        pplx_space_sandbox_store::insert_unplaced(
            pool,
            &pplx_space_sandbox_store::SandboxCreate {
                id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: self.managed_by,
                template: "seed",
                content_hash: "hash-seed",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: Default::default(),
                env: &self.env,
                metadata: &self.metadata,
                auto_lifecycle: &self.auto_lifecycle,
                network_policy_override_json: Some(&network_policy),
                egress_profiles: &[],
                activating_client_id: None,
            },
            false,
            None,
            0,
        )
        .await?;
        Ok(id)
    }

    /// [`Self::insert`], with the create finalized `started` on `node_id`.
    /// With `command_ready` false the create leaves its readiness pending,
    /// as one the reaper can find wedged does.
    async fn insert_started(
        &self,
        pool: &PgPool,
        node_id: NodeId,
        command_ready: bool,
    ) -> TestDbResult<SandboxId> {
        let id = self.insert(pool).await?;
        pplx_space_sandbox_store::create::finalize_created(
            pool,
            id,
            "started",
            "on_node",
            Some(node_id),
            command_ready,
            None,
        )
        .await?
        .then_some(())
        .ok_or("the create is finalized started")?;
        Ok(id)
    }
}

/// Fail a Direct sandbox as the reaper fails a started create whose command
/// readiness never came. Returns the reap's write token.
async fn reap_wedged_create(pool: &PgPool, id: SandboxId) -> TestDbResult<String> {
    Ok(
        pplx_space_sandbox_store::sweeper::reap_command_ready_pending(pool, id, "space")
            .await?
            .ok_or("the wedged create is reaped")?,
    )
}

/// Tombstone the Direct sandbox `id` on `node_id` as the node's complete
/// census, which omits it, does.
async fn tombstone_census_absent(
    pool: &PgPool,
    node_id: NodeId,
    id: SandboxId,
) -> TestDbResult<()> {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
        &mut *tx,
        node_id,
        &[id],
        pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
    )
    .await?;
    tx.commit().await?;
    let lifecycle = pplx_space_sandbox_store::get(pool, id)
        .await?
        .ok_or("the tombstone is retained")?
        .lifecycle;
    if lifecycle != "deleted" {
        return Err(format!("the census leaves {id} {lifecycle}").into());
    }
    Ok(())
}

/// Fail a Kubernetes sandbox on `node_id` as that node's `failed` report does.
async fn fail_published(pool: &PgPool, node_id: NodeId, id: SandboxId) -> TestDbResult<()> {
    let failed = pplx_space_sandbox_store::ingest::mark_published_failed(
        pool,
        node_id,
        serde_json::json!([{ "sandbox_id": id, "published_lifecycle": "failed" }]),
    )
    .await?;
    if !failed.iter().any(|(failed_id, _)| *failed_id == id) {
        return Err("the node's failure report fails the sandbox".into());
    }
    Ok(())
}

/// `node_id` publishes `status` for `id`, with `failure_reason`.
async fn publish_observed_status(
    pool: &PgPool,
    node_id: NodeId,
    id: SandboxId,
    status: &str,
    failure_reason: Option<&str>,
) -> TestDbResult<()> {
    let accepted =
        pplx_space_sandbox_teardown::direct::observed_publication::write_published_observed_states(
            pool,
            node_id,
            &[
                pplx_space_sandbox_teardown::direct::observed_publication::PublishedObservedState {
                    sandbox_id: id,
                    status: Some(status),
                    state_changed_at: None,
                    template: None,
                    runtime: None,
                    spaced_version: None,
                    runtime_version: None,
                    guest_os: None,
                    guest_arch: None,
                    state_format_name: None,
                    state_format_version: None,
                    execution_metadata: None,
                    pid: None,
                    namespace: None,
                    uptime: None,
                    sandbox_owner: None,
                    sandbox_user: None,
                    image_hash: None,
                    snapshots_enabled: false,
                    pool_template: None,
                    failure_reason,
                    observed_created_at: None,
                    network_tx_bytes: None,
                    network_rx_bytes: None,
                    disk_usage_bytes: None,
                    auto_lifecycle_authority: None,
                    execution_generation: None,
                    pod_uid: None,
                },
            ],
        )
        .await?;
    if !accepted.iter().any(|row| row.sandbox_id == id) {
        return Err("the node's observation is accepted".into());
    }
    Ok(())
}

/// `node_id` reports `id` failed in the given execution, as its publication
/// records the failure episode.
async fn publish_failure_episode(
    pool: &PgPool,
    node_id: NodeId,
    id: SandboxId,
    execution_generation: i64,
    pod_uid: Option<&str>,
    activation_attempt_id: Option<Uuid>,
) -> TestDbResult<()> {
    pplx_space_sandbox_teardown::direct::record_failure_episodes(
        pool,
        node_id,
        &serde_json::json!([{
            "sandbox_id": id,
            "published_lifecycle": "failed",
            "state_degraded": false,
            "execution_generation": execution_generation,
            "pod_uid": pod_uid,
            "activation_attempt_id": activation_attempt_id,
        }]),
        FACET_SANDBOX_DESIRED_STATE,
        pplx_space_sandbox_teardown::direct::FailureEpisodeKeys {
            episode: SANDBOX_FAILURE_EPISODE_KEY,
            execution_generation: SANDBOX_FAILURE_EXECUTION_GENERATION_KEY,
            pod_uid: SANDBOX_FAILURE_POD_UID_KEY,
            activation_attempt_id: SANDBOX_FAILURE_ACTIVATION_ATTEMPT_ID_KEY,
        },
    )
    .await?;
    Ok(())
}

/// Claim `id`'s next Kubernetes execution as an activation does, under the
/// sandbox's row lock, and record its pod `pod_uid`. With
/// `route_activation_id` the activation publishes it as the execution's
/// route before the pod exists and completes, holding no attempt; the
/// sandbox must already be `started`, the attempt's target. Without one the
/// execution has a pod and no route, as a resident claimed before routes
/// were published. Returns the execution's generation.
async fn claim_execution(
    pool: &PgPool,
    id: SandboxId,
    pod_name: &str,
    pod_uid: &str,
    route_activation_id: Option<Uuid>,
) -> TestDbResult<i64> {
    use pplx_space_sandbox_store::k8s_executions::{activation_fence, claim, materialize};
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut *tx, id)
        .await?
        .ok_or("the sandbox exists")?;
    let generation = claim::mint_generation(&mut *tx, id).await?;
    claim::insert_creating_claim(&mut *tx, id, generation, pod_name, "space")
        .await?
        .ok_or("the execution is claimed")?;
    if let Some(route_activation_id) = route_activation_id {
        activation_fence::claim_attempt_initializing_route(
            &mut *tx,
            id,
            generation,
            pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(route_activation_id),
            "started",
            300,
        )
        .await?
        .ok_or("the activation publishes its route")?;
        // The activation finishes: the route stays and its attempt's fence is
        // released, as a completed activation leaves the execution.
        if activation_fence::complete_attempt(
            &mut *tx,
            id,
            generation,
            pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(route_activation_id),
        )
        .await?
            != 1
        {
            return Err("the activation completes".into());
        }
    }
    tx.commit().await?;
    materialize::record_pod_metadata(pool, id, generation, Some(pod_uid), None)
        .await?
        .then_some(())
        .ok_or("the execution records its pod")?;
    Ok(generation)
}

fn create_request_with_auto_lifecycle(
    auto_lifecycle: Option<AutoLifecyclePolicy>,
) -> CreateSandboxRequest {
    CreateSandboxRequest {
        template: "seed:latest".parse().unwrap(),
        runtime: None,
        name: None,
        env: Default::default(),
        metadata: Default::default(),
        resources: None,
        network_policy: None,
        guest_config: None,
        auto_lifecycle,
        idle_timeout: None,
        idle_action: None,
    }
}

#[test]
fn native_create_defaults_to_suspending_after_six_hours_idle() {
    let requests = [
        serde_json::json!({ "template": "seed:latest" }),
        serde_json::json!({ "template": "seed:latest", "auto_lifecycle": null }),
    ];

    for request in requests {
        let request: CreateSandboxRequest = serde_json::from_value(request).unwrap();
        let request = with_native_create_defaults(request);
        let policy = request.auto_lifecycle.unwrap();

        assert_eq!(policy.wake, Default::default());
        assert_eq!(
            policy.condition_sets,
            std::collections::BTreeMap::from([(
                AutoLifecycleConditionSetId::AccessIdle,
                AutoLifecycleConditionSet::access_idle(),
            )])
        );
        assert_eq!(
            policy.stages,
            vec![AutoLifecycleStage {
                condition_set: AutoLifecycleConditionSetId::AccessIdle,
                at: DEFAULT_NATIVE_IDLE_TIMEOUT_SECS,
                action: AutoLifecycleIdleAction::Suspend,
            }]
        );
    }
}

#[test]
fn native_create_preserves_explicit_auto_lifecycle_policy() {
    let explicit_policy = AutoLifecyclePolicy::disabled();
    let (request, _) = prepare_native_create_request(create_request_with_auto_lifecycle(Some(
        explicit_policy.clone(),
    )))
    .unwrap();

    assert_eq!(request.auto_lifecycle, Some(explicit_policy));
}

#[test]
fn native_create_fingerprints_confinement_and_its_minimum_level() {
    let prepare = |grants: serde_json::Value| {
        let mut request = create_request_with_auto_lifecycle(None);
        request.guest_config = Some(
            serde_json::from_value(serde_json::json!({
                "confinement": grants
            }))
            .unwrap(),
        );
        prepare_native_create_request(request).unwrap().1
    };
    let base = prepare(serde_json::json!({"read_only":["/input"]}));
    assert_ne!(base, prepare(serde_json::json!({"read_write":["/input"]})));
    assert_ne!(
        base,
        prepare(serde_json::json!({"read_only":["/input"], "minimum_level":"process_tree"}))
    );
}

#[test]
fn native_create_default_preserves_pre_deploy_idempotency_fingerprint() {
    let request = create_request_with_auto_lifecycle(None);
    let pre_deploy_fingerprint = request_fingerprint(&request).unwrap();
    let legacy_request = serde_json::json!({
        "template": "seed:latest", "runtime": null, "name": null, "env": {},
        "metadata": {}, "resources": null, "network_policy": null, "auto_lifecycle": null
    });
    assert_eq!(serde_json::to_value(&request).unwrap(), legacy_request);

    let (_, post_deploy_fingerprint) = prepare_native_create_request(request).unwrap();

    assert_eq!(post_deploy_fingerprint, pre_deploy_fingerprint);
}

#[tokio::test]
async fn native_create_idle_settings_validate_before_admission_with_typed_errors() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::PublicErrorEnvelope;

    for (timeout, action, policy, accepted) in [
        (None, None, None, true),
        (Some("600s"), None, None, true),
        (Some("1.5m"), Some(SandboxIdleAction::Suspend), None, true),
        (Some("600s"), Some(SandboxIdleAction::Delete), None, true),
        (None, Some(SandboxIdleAction::Suspend), None, false),
        (None, Some(SandboxIdleAction::Delete), None, false),
        (None, None, Some(AutoLifecyclePolicy::disabled()), true),
        (
            Some("600s"),
            None,
            Some(AutoLifecyclePolicy::disabled()),
            false,
        ),
        (
            None,
            Some(SandboxIdleAction::Delete),
            Some(AutoLifecyclePolicy::disabled()),
            false,
        ),
        (
            Some("600s"),
            Some(SandboxIdleAction::Suspend),
            Some(AutoLifecyclePolicy::disabled()),
            false,
        ),
        (
            Some("600s"),
            Some(SandboxIdleAction::Other("hibernate".to_owned())),
            None,
            false,
        ),
        (Some("1.5s"), None, None, false),
        (Some("9223372036854775808s"), None, None, false),
    ] {
        let mut request = create_request_with_auto_lifecycle(policy);
        request.idle_timeout = timeout.map(|value| value.parse().unwrap());
        request.idle_action = action;
        match prepare_native_create_request(request.clone()) {
            Ok(_) => assert!(accepted, "{request:?}"),
            Err(error) => {
                assert!(!accepted, "{request:?}");
                let response = error.into_response();
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                let body = response.into_body().collect().await.unwrap().to_bytes();
                let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
                assert_eq!(envelope.code, PublicErrorCode::InvalidRequest);
            }
        }
    }
}

#[test]
fn native_create_idle_policies_match_compatibility_policies() {
    for (timeout, action, seconds, auto_pause) in [
        ("600s", None, 600, true),
        ("1.5m", Some(SandboxIdleAction::Suspend), 90, true),
        ("600s", Some(SandboxIdleAction::Delete), 600, false),
    ] {
        let mut request = create_request_with_auto_lifecycle(None);
        request.idle_timeout = Some(timeout.parse().unwrap());
        request.idle_action = action;
        let fingerprint = request_fingerprint(&request).unwrap();
        let (prepared, prepared_fingerprint) = prepare_native_create_request(request).unwrap();
        assert_eq!(prepared_fingerprint, fingerprint);
        let expected = crate::e2b::auto_lifecycle_policy(seconds, auto_pause, auto_pause);
        assert_eq!(
            prepared.auto_lifecycle.as_ref().unwrap().wake_on_access(),
            auto_pause
        );
        assert_eq!(prepared.auto_lifecycle, Some(expected));
        assert!(prepared.idle_timeout.is_none());
        assert!(prepared.idle_action.is_none());
    }
}

#[test]
fn native_create_rejects_unsupported_disk_size_before_operation_admission() {
    for (disk_mib, accepted) in [
        (0, false),
        (1, true),
        (128 * 1024, true),
        (128 * 1024 + 1, false),
        (u32::MAX, false),
    ] {
        let mut request = create_request_with_auto_lifecycle(None);
        request.resources = Some(pplx_space_public_api::SandboxResources {
            disk_mib: Some(disk_mib),
            vcpu: None,
            memory_mib: None,
        });
        assert_eq!(
            prepare_native_create_request(request).is_ok(),
            accepted,
            "{disk_mib}"
        );
    }
}

#[test]
fn native_create_rejects_zero_vcpu_before_operation_admission() {
    for (vcpu, accepted) in [(None, true), (Some(0), false), (Some(1), true)] {
        let mut request = create_request_with_auto_lifecycle(None);
        request.resources = Some(SandboxResources {
            vcpu,
            memory_mib: None,
            disk_mib: None,
        });
        assert_eq!(
            prepare_native_create_request(request).is_ok(),
            accepted,
            "{vcpu:?}"
        );
    }
}

/// With `SPACE_NATIVE_CREATE_CLIENT_ATTRIBUTION_ENABLED` unset, a native
/// create from an allowlisted client goes in without `metric_client_id`, so
/// executors older than the field still accept it.
#[tokio::test]
async fn native_create_records_no_client_with_the_attribution_switch_unset() -> TestDbResult<()> {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::public_sandbox_operations::NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV,
        None,
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let response = scope_request_client_id(
        ClientIdTag::allowlisted("admitting-client"),
        create_native_sandbox_operation(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            OrgId::from_uuid(SEED_ORG_ID),
            UserId::from_uuid(SEED_USER_ID),
            &IdempotencyKey::parse("native-create-attribution-switch-unset")?,
            create_request_with_auto_lifecycle(None),
            None,
            pplx_space_tenant::Tenant::Unset,
            None,
            None,
            None,
            pplx_space_public_api::limits::ResourceLimits::default(),
        ),
    )
    .await
    .expect("native create should persist an operation");

    let payload = create_payload(&db.pool, response.operation_id).await?;
    assert!(payload.get("metric_client_id").is_none(), "{payload}");
    Ok(())
}

#[tokio::test]
async fn native_create_persists_default_policy_in_operation_payload() -> TestDbResult<()> {
    // Turn client attribution on, in a spelling only the case-insensitive
    // parser reads as on.
    if !pplx_space_test_env::enter_test_process(&[(
        crate::public_sandbox_operations::NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV,
        Some(std::ffi::OsStr::new("On")),
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let context: crate::fork_operations::ForkFederatedCreateContext =
        serde_json::from_value(serde_json::json!({
            "issuer": "example-issuer", "org_id": "example-org", "subject_id": "example-user"
        }))?;
    let selections = [
        None, // Payloads admitted before profile selection was introduced.
        Some(crate::egress_profiles::EgressProfileSelection::default()),
        Some(serde_json::from_value(serde_json::json!(["sensor"]))?),
        Some(serde_json::from_value(serde_json::json!(["audit"]))?),
    ];
    for (initial, selection) in selections.iter().enumerate() {
        let idempotency_key =
            IdempotencyKey::parse(format!("native-default-policy-persistence-{initial}"))?;
        let mut admitted = context.clone();
        admitted.egress_profiles = selection.clone();
        let response = scope_request_client_id(
            ClientIdTag::allowlisted("admitting-client"),
            create_native_sandbox_operation(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                OrgId::from_uuid(SEED_ORG_ID),
                UserId::from_uuid(SEED_USER_ID),
                &idempotency_key,
                create_request_with_auto_lifecycle(None),
                Some(admitted),
                pplx_space_tenant::Tenant::Unset,
                None,
                None,
                None,
                pplx_space_public_api::limits::ResourceLimits::default(),
            ),
        )
        .await
        .expect("native create should persist an operation");
        for (retry, selection) in selections.iter().enumerate() {
            let mut retried = context.clone();
            retried.egress_profiles = selection.clone();
            let result = scope_request_client_id(
                ClientIdTag::allowlisted("replaying-client"),
                create_native_sandbox_operation(
                    &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                    OrgId::from_uuid(SEED_ORG_ID),
                    UserId::from_uuid(SEED_USER_ID),
                    &idempotency_key,
                    create_request_with_auto_lifecycle(None),
                    Some(retried),
                    pplx_space_tenant::Tenant::Unset,
                    None,
                    None,
                    None,
                    pplx_space_public_api::limits::ResourceLimits::default(),
                ),
            )
            .await;
            if initial == retry || (initial < 2 && retry < 2) {
                assert_eq!(
                    result
                        .expect("equivalent selections must reuse the operation")
                        .operation_id,
                    response.operation_id,
                );
            } else {
                assert_eq!(
                    axum::response::IntoResponse::into_response(
                        result.expect_err("different nonempty selections must conflict")
                    )
                    .status(),
                    axum::http::StatusCode::CONFLICT,
                );
            }
        }

        let payload = create_payload(&db.pool, response.operation_id).await?;
        let payload: CreateSandboxOperationPayload = serde_json::from_value(payload)?;
        assert_eq!(
            payload.metric_client_id.as_deref(),
            Some("admitting-client"),
            "admission persists its client, and replays keep it",
        );
        assert_eq!(
            &payload
                .federated_create
                .expect("federated context is durable")
                .egress_profiles,
            selection,
            "explicitly empty selection must survive serialization and retries",
        );
        let policy = payload
            .request
            .auto_lifecycle
            .expect("native default must be durable in the operation payload");

        assert_eq!(
            policy.stages,
            vec![AutoLifecycleStage {
                condition_set: AutoLifecycleConditionSetId::AccessIdle,
                at: DEFAULT_NATIVE_IDLE_TIMEOUT_SECS,
                action: AutoLifecycleIdleAction::Suspend,
            }]
        );
    }
    Ok(())
}

/// A native create past a limit is refused with a non-retryable 429 naming
/// that limit and records nothing; a replay of an admitted create still
/// answers, and an uncapped caller (the default) is never refused.
#[tokio::test]
async fn native_create_refuses_a_new_create_at_the_org_quota() -> TestDbResult<()> {
    use http_body_util::BodyExt;
    use pplx_space_public_api::PublicErrorEnvelope;

    let db = pg_test_db().await?;
    let (org_id, user_id) = seed_quota_org(&db.pool).await?;
    let create = |key: &'static str, quota: Option<SandboxQuota>| {
        let pool = db.pool.clone();
        async move {
            create_native_sandbox_operation(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                org_id,
                user_id,
                &IdempotencyKey::parse(key).expect("test key parses"),
                create_request_with_auto_lifecycle(None),
                None,
                pplx_space_tenant::Tenant::Unset,
                None,
                quota,
                None,
                pplx_space_public_api::limits::ResourceLimits::default(),
            )
            .await
        }
    };
    let org_limit = |limit| {
        Some(SandboxQuota {
            org_id,
            org_limit: Some(limit),
            subject: None,
        })
    };
    let refusal = |result: Result<SandboxOperationResponse, PublicApiError>| async move {
        let refused = result.expect_err("at the limit").into_response();
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        let body = refused.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice::<PublicErrorEnvelope>(&body).unwrap()
    };
    let create_operations = || async {
        let recorded = operations::list_admin(
            &db.pool,
            operations::AdminOperationFilter {
                org_id: Some(org_id),
                state: None,
                kind: None,
                target_type: None,
                target_ids: None,
                limit: i64::MAX,
            },
        )
        .await?;
        TestDbResult::Ok(i64::try_from(recorded.len())?)
    };

    let first = create("quota-first", org_limit(2))
        .await
        .expect("under the limit");
    create("quota-second", org_limit(2))
        .await
        .expect("reaches the limit");

    let envelope = refusal(create("quota-third", org_limit(2)).await).await;
    assert_eq!(envelope.code, PublicErrorCode::QuotaExceeded);
    assert!(!envelope.retryable, "a delay does not lift the limit");
    assert!(
        envelope
            .message
            .starts_with("organization sandbox limit of 2 reached"),
        "{}",
        envelope.message
    );
    assert_eq!(create_operations().await?, 2, "a refusal records nothing");

    let replay = create("quota-first", org_limit(2))
        .await
        .expect("a replay of an admitted create is not counted again");
    assert_eq!(replay.operation_id, first.operation_id);

    create("quota-uncapped", None)
        .await
        .expect("an uncapped caller is never refused");
    assert_eq!(create_operations().await?, 3);

    let per_user = Some(SandboxQuota {
        org_id,
        org_limit: None,
        subject: Some(SubjectSandboxQuota { user_id, limit: 3 }),
    });
    let envelope = refusal(create("quota-per-user", per_user).await).await;
    assert!(!envelope.retryable);
    assert!(
        envelope
            .message
            .starts_with("sandbox limit of 3 per user reached"),
        "{}",
        envelope.message
    );
    Ok(())
}

/// A create that waits out its quota lock answers the retryable 503 instead
/// of holding its connection until the holder commits.
#[tokio::test]
async fn a_native_create_that_waits_out_its_quota_lock_is_retryable() -> TestDbResult<()> {
    use http_body_util::BodyExt;
    use pplx_space_public_api::PublicErrorEnvelope;

    let db = pg_test_db_with_max_connections(3).await?;
    let (org_id, user_id) = seed_quota_org(&db.pool).await?;
    let holder = hold_org_quota_lock(&db.pool, org_id).await?;
    // The quota lock's bound keeps a shorter `lock_timeout` already in force,
    // so the create waits out this one instead of the full bound.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            db.pool
                .connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "150ms")]),
        )
        .await?;
    let refused = create_native_sandbox_operation(
        &pplx_space_postgres_pool::Db::from(bounded.clone()),
        org_id,
        user_id,
        &IdempotencyKey::parse("quota-contended").expect("test key parses"),
        create_request_with_auto_lifecycle(None),
        None,
        pplx_space_tenant::Tenant::Unset,
        None,
        Some(SandboxQuota {
            org_id,
            org_limit: Some(1),
            subject: None,
        }),
        None,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .await
    .expect_err("the quota lock stays held")
    .into_response();
    drop(holder);

    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        refused
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER)
    );
    let body = refused.into_body().collect().await?.to_bytes();
    let envelope = serde_json::from_slice::<PublicErrorEnvelope>(&body)?;
    assert_eq!(envelope.code, PublicErrorCode::ServiceUnavailable);
    assert!(envelope.retryable);
    Ok(())
}

async fn seed_quota_org(pool: &PgPool) -> TestDbResult<(OrgId, UserId)> {
    let org_id = OrgId::new();
    let user_id = UserId::new();
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id: org_id,
            name: format!("quota-{org_id}"),
            slug: format!("quota-{org_id}"),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id: user_id,
            email: format!("quota-{user_id}@example.com"),
            password_hash: "hash".to_string(),
            display_name: "Quota".to_string(),
            org_id,
            role: pplx_space_accounts_store::UserRole::Member,
        },
    )
    .await?;
    Ok((org_id, user_id))
}

/// Hold `org_id`'s quota lock exclusively, as an admitted create under a
/// limit of one does until its transaction ends. Dropping it rolls back.
async fn hold_org_quota_lock(
    pool: &PgPool,
    org_id: OrgId,
) -> TestDbResult<PublicOperationAdmission> {
    let key = IdempotencyKey::parse("quota-lock-holder").expect("test key parses");
    let fingerprint = RequestFingerprint::parse("e".repeat(64)).expect("valid fingerprint");
    let mut admission = PublicOperationStore::new(pool.clone())
        .begin_operation_admission(
            org_id,
            ApiProduct::Native,
            &CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/sandboxes"),
                key: &key,
                request_fingerprint: &fingerprint,
            },
        )
        .await?;
    let outcome = admission
        .admit_new_create(SandboxQuota {
            org_id,
            org_limit: Some(1),
            subject: None,
        })
        .await?;
    assert_eq!(outcome, SandboxQuotaOutcome::Admit);
    Ok(admission)
}

/// Wait until some backend waits on an advisory lock, as a create queued
/// on a held quota lock does.
#[cfg(feature = "kubernetes")]
async fn wait_for_advisory_lock_waiter(pool: &PgPool) -> TestDbResult<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(pplx_space_sql_locator::sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND wait_event = 'advisory'
             )"
        ))
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err("no create waited on the quota lock".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[test]
fn sandbox_lifecycle_mapping_uses_public_vocabulary() {
    assert_eq!(
        public_lifecycle_state("started").unwrap(),
        SandboxLifecycleState::Running
    );
    assert_eq!(
        public_lifecycle_state("checkpointing").unwrap(),
        SandboxLifecycleState::Suspending
    );
    assert_eq!(
        public_lifecycle_state("paused").unwrap(),
        SandboxLifecycleState::Paused
    );
    public_lifecycle_state("renamed").unwrap_err();
}

#[test]
fn sandbox_idle_deadline_is_nullable_and_serialized_as_rfc3339() {
    for (deadline, expected) in [
        (None, serde_json::Value::Null),
        (Some(0), serde_json::json!("1970-01-01T00:00:00Z")),
        (
            Some(1_700_000_000),
            serde_json::json!("2023-11-14T22:13:20Z"),
        ),
    ] {
        let mut row = public_sandbox_row(OffsetDateTime::UNIX_EPOCH, SandboxId::new());
        row.next_auto_event_at = deadline;
        let sandbox = public_sandbox_from_row(row).unwrap();
        assert_eq!(
            sandbox.expires_at.map(|time| time.unix_timestamp()),
            deadline
        );
        assert_eq!(
            serde_json::to_value(sandbox).unwrap()["expires_at"],
            expected
        );
    }
}

#[test]
fn only_a_resident_sandbox_reports_its_idle_deadline() {
    use pplx_space_sandbox_model::SandboxLifecycle;
    // Only a started or paused sandbox is held by the node that publishes its
    // deadline; every other lifecycle, transitions included, reports none.
    let cases = [
        (SandboxLifecycle::Created, false),
        (SandboxLifecycle::Creating, false),
        (SandboxLifecycle::Starting, false),
        (SandboxLifecycle::Started, true),
        (SandboxLifecycle::Restoring, false),
        (SandboxLifecycle::Pausing, false),
        (SandboxLifecycle::Paused, true),
        (SandboxLifecycle::Resuming, false),
        (SandboxLifecycle::Suspending, false),
        (SandboxLifecycle::Suspended, false),
        (SandboxLifecycle::Stopping, false),
        (SandboxLifecycle::Stopped, false),
        (SandboxLifecycle::Deleting, false),
        (SandboxLifecycle::Checkpointing, false),
        (SandboxLifecycle::Quarantined, false),
        (SandboxLifecycle::Failed, false),
    ];
    assert_eq!(
        cases.map(|(lifecycle, _)| lifecycle).as_slice(),
        SandboxLifecycle::all()
    );
    for (lifecycle, reported) in cases {
        let mut row = public_sandbox_row(OffsetDateTime::UNIX_EPOCH, SandboxId::new());
        row.lifecycle = lifecycle.as_str().to_string();
        row.next_auto_event_at = Some(1_700_000_000);
        let sandbox = public_sandbox_from_row(row).unwrap();
        assert_eq!(
            sandbox.expires_at.map(|time| time.unix_timestamp()),
            reported.then_some(1_700_000_000),
            "{lifecycle}"
        );
    }
}

#[test]
fn sandbox_idle_configuration_requires_one_access_idle_delete_or_suspend_stage() {
    let default_policy = with_native_create_defaults(create_request_with_auto_lifecycle(None))
        .auto_lifecycle
        .unwrap();
    let mut cases = vec![
        (
            default_policy.clone(),
            Some("21600s".to_owned()),
            Some(SandboxIdleAction::Suspend),
        ),
        (AutoLifecyclePolicy::disabled(), None, None),
    ];
    for (action, expected_action) in [
        (AutoLifecycleIdleAction::None, None),
        (AutoLifecycleIdleAction::Pause, None),
        (
            AutoLifecycleIdleAction::Suspend,
            Some(SandboxIdleAction::Suspend),
        ),
        (AutoLifecycleIdleAction::Stop, None),
        (
            AutoLifecycleIdleAction::Delete,
            Some(SandboxIdleAction::Delete),
        ),
    ] {
        let mut policy = default_policy.clone();
        policy.stages[0].at = 600;
        policy.stages[0].action = action;
        cases.push((
            policy,
            expected_action.as_ref().map(|_| "600s".to_owned()),
            expected_action,
        ));
    }
    let mut command_policy = default_policy.clone();
    command_policy.condition_sets = std::collections::BTreeMap::from([(
        AutoLifecycleConditionSetId::CommandIdle,
        AutoLifecycleConditionSet::command_idle(),
    )]);
    command_policy.stages[0].condition_set = AutoLifecycleConditionSetId::CommandIdle;
    cases.push((command_policy.clone(), None, None));
    for second_stage in [
        default_policy.stages[0].clone(),
        command_policy.stages[0].clone(),
    ] {
        let mut policy = default_policy.clone();
        policy
            .condition_sets
            .extend(command_policy.condition_sets.clone());
        policy.stages.push(second_stage);
        cases.push((policy, None, None));
    }
    let mut non_access_policy = default_policy.clone();
    non_access_policy.condition_sets.insert(
        AutoLifecycleConditionSetId::AccessIdle,
        AutoLifecycleConditionSet::command_idle(),
    );
    cases.push((non_access_policy, None, None));
    let mut long_policy = default_policy;
    long_policy.stages[0].at = u64::from(u32::MAX) + 1;
    cases.push((
        long_policy,
        Some("4294967296s".to_owned()),
        Some(SandboxIdleAction::Suspend),
    ));

    for (policy, expected_timeout, expected_action) in cases {
        let mut row = public_sandbox_row(OffsetDateTime::UNIX_EPOCH, SandboxId::new());
        row.auto_lifecycle = policy.clone();
        let sandbox = public_sandbox_from_row(row).unwrap();
        assert_eq!(sandbox.idle_timeout, expected_timeout, "{policy:?}");
        assert_eq!(sandbox.idle_action, expected_action, "{policy:?}");
    }
}

#[test]
fn sandbox_list_limit_defaults_and_caps() {
    assert_eq!(
        ListSandboxesQuery {
            cursor: None,
            limit: None,
        }
        .limit(),
        DEFAULT_SANDBOX_LIST_LIMIT
    );
    assert_eq!(
        ListSandboxesQuery {
            cursor: None,
            limit: Some(MAX_SANDBOX_LIST_LIMIT + 1),
        }
        .limit(),
        MAX_SANDBOX_LIST_LIMIT
    );
}

#[test]
fn sandbox_cursor_round_trips() {
    let created_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let id = SandboxId::new();
    let cursor = sandbox_cursor(created_at, id).unwrap();
    let payload = decode_cursor(CursorKind::Sandbox, cursor.as_str()).unwrap();
    assert_eq!(parse_sandbox_cursor(&payload).unwrap(), (created_at, id));
}

#[test]
fn sandboxes_page_uses_limit_plus_one_sentinel() {
    let first_created_at = OffsetDateTime::from_unix_timestamp(1_700_000_002).unwrap();
    let second_created_at = OffsetDateTime::from_unix_timestamp(1_700_000_001).unwrap();
    let third_created_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let first_id = SandboxId::new();
    let second_id = SandboxId::new();
    let rows = vec![
        public_sandbox_row(first_created_at, first_id),
        public_sandbox_row(second_created_at, second_id),
        public_sandbox_row(third_created_at, SandboxId::new()),
    ];

    let page = sandboxes_page(rows, 2).unwrap();

    assert_eq!(page.data.len(), 2);
    assert_eq!(
        page.next_cursor
            .as_ref()
            .and_then(|cursor| decode_cursor(CursorKind::Sandbox, cursor.as_str()).ok())
            .and_then(|payload| parse_sandbox_cursor(&payload).ok()),
        Some((second_created_at, second_id))
    );

    let exact_page = sandboxes_page(
        vec![
            public_sandbox_row(first_created_at, first_id),
            public_sandbox_row(second_created_at, second_id),
        ],
        2,
    )
    .unwrap();
    assert_eq!(exact_page.data.len(), 2);
    assert!(exact_page.next_cursor.is_none());
}

#[tokio::test]
async fn delete_replay_survives_target_removal_without_crossing_tenant_or_request_scope()
-> TestDbResult<()> {
    use crate::public_operations::{
        CompleteClaimedPublicOperation, CreateClaimedPublicOperationResult,
    };

    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let actor = UserId::from_uuid(SEED_USER_ID);
    let sandbox_id = PublicSandboxId::from(SandboxId::new());
    let key = IdempotencyKey::parse("completed-delete")?;
    let action = SandboxLifecycleAction::Delete;
    let fingerprint = lifecycle_request_fingerprint(sandbox_id, action, None).unwrap();
    let target = sandbox_id.to_string();
    let store = PublicOperationStore::new(db.pool.clone());
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = store
        .create_claimed_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(actor),
            api_product: ApiProduct::Native,
            kind: action.operation_kind(),
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target),
            payload_json: SandboxLifecycleOperationPayload {
                sandbox_id,
                action,
                rollback: None,
                wake_activity: None,
                delete_if_idle: None,
            }
            .into_json(),
            idempotency: Some(CreatePublicOperationIdempotency {
                method: lifecycle_method(action),
                path_template: lifecycle_path_template(action),
                key: &key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: None,
        })
        .await?
    else {
        panic!("fresh operation must be claimed")
    };
    assert!(
        store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token,
                operation_id: operation.id,
                progress_message: "deleted".into(),
                result_json: serde_json::to_value(
                    pplx_space_public_api::PublicOperationResult::Sandbox(
                        pplx_space_public_api::PublicSandboxOperationResult {
                            sandbox_id,
                            state: SandboxLifecycleState::Deleted,
                            action: Some(action),
                            controller_response: None,
                        },
                    )
                )?,
            })
            .await?
    );

    // The operation outlives its target row. Only an exact, tenant-scoped
    // replay can recover it; a new request must still prove target ownership.
    for (org, target, key, expected) in [
        (
            org_id,
            target.clone(),
            "completed-delete",
            StatusCode::ACCEPTED,
        ),
        (org_id, target.clone(), "new-delete", StatusCode::NOT_FOUND),
        (
            OrgId::from_uuid(Uuid::now_v7()),
            target.clone(),
            "completed-delete",
            StatusCode::NOT_FOUND,
        ),
        (
            org_id,
            PublicSandboxId::from(SandboxId::new()).to_string(),
            "completed-delete",
            StatusCode::CONFLICT,
        ),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(IDEMPOTENCY_KEY_HEADER, key.parse()?);
        let result = enqueue_lifecycle_operation(
            &Db::from(db.pool.clone()),
            None,
            org,
            actor,
            headers,
            &target,
            action,
            None,
        )
        .await;
        match result {
            Ok((status, Json(response))) => {
                assert_eq!(status, expected);
                assert_eq!(response.operation_id, operation.id);
                assert_eq!(response.sandbox_id, sandbox_id);
            }
            Err(error) => assert_eq!(error.into_response().status(), expected),
        }
    }
    Ok(())
}

/// Record a native create of a new sandbox in the seed org, queued and
/// without its sandbox row.
async fn queued_native_create(pool: &PgPool) -> TestDbResult<SandboxOperationResponse> {
    Ok(create_native_sandbox_operation(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
        &IdempotencyKey::parse("queued-native-create")?,
        create_request_with_auto_lifecycle(None),
        None,
        pplx_space_tenant::Tenant::Unset,
        None,
        None,
        None,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .await
    .expect("native create should be admitted"))
}

fn delete_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(IDEMPOTENCY_KEY_HEADER, "early-delete".parse().unwrap());
    headers
}

/// The create records its row and finishes after the delete's admission has
/// missed the row but before it looks for the create, so it finds no create
/// in flight either. It reads the row again and admits the delete.
#[tokio::test]
async fn a_delete_admitted_while_its_create_records_the_row_is_not_lost() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let created = queued_native_create(&db.pool).await?;
    let pool = db.pool.clone();
    let result = crate::test_support::finish_create_while_a_request_reads_operations(
        &db.pool,
        created.operation_id,
        created.sandbox_id,
        async move {
            enqueue_lifecycle_operation(
                &Db::from(pool.clone()),
                None,
                OrgId::from_uuid(SEED_ORG_ID),
                UserId::from_uuid(SEED_USER_ID),
                delete_headers(),
                &created.sandbox_id.to_string(),
                SandboxLifecycleAction::Delete,
                None,
            )
            .await
        },
    )
    .await?;
    let (status, Json(deleted)) = result
        .map_err(|error| format!("the delete was refused: {}", error.into_response().status()))?;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(deleted.sandbox_id, created.sandbox_id);
    assert_ne!(deleted.operation_id, created.operation_id);
    Ok(())
}

/// Another organization's create in flight is not a delete target: the
/// delete is the unknown sandbox's 404, and the create stays queued.
#[tokio::test]
async fn a_delete_never_sees_another_orgs_create_in_flight() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let created = queued_native_create(&db.pool).await?;
    let result = enqueue_lifecycle_operation(
        &Db::from(db.pool.clone()),
        None,
        OrgId::from_uuid(Uuid::now_v7()),
        UserId::from_uuid(SEED_USER_ID),
        delete_headers(),
        &created.sandbox_id.to_string(),
        SandboxLifecycleAction::Delete,
        None,
    )
    .await;
    let status = result.map_or_else(|error| error.into_response().status(), |(status, _)| status);
    assert_eq!(status, StatusCode::NOT_FOUND);
    let state = operations::fetch_admin(&db.pool, created.operation_id)
        .await?
        .ok_or("the create is recorded")?
        .operation
        .state;
    assert_eq!(state, "queued");
    Ok(())
}

#[tokio::test]
async fn sandbox_reads_exclude_deleted_tombstones_before_pagination() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let node_id = register_direct_node(&db.pool).await?;
    let mut seed = SandboxSeed::new("space");
    seed.auto_lifecycle = with_native_create_defaults(create_request_with_auto_lifecycle(None))
        .auto_lifecycle
        .unwrap();
    let mut visible = Vec::new();
    for (offset, lifecycle) in ["started", "failed", "quarantined", "deleted", "deleted"]
        .into_iter()
        .enumerate()
    {
        let deadline = (offset % 2 == 0).then_some(1_800_021_600 + offset as i64);
        // Later rows are newer, a second apart, and a failed row is a create
        // the reaper found wedged.
        let created_at = OffsetDateTime::from_unix_timestamp(1_800_000_000 + offset as i64)?;
        let id = seed
            .insert_started(&db.pool, node_id, lifecycle != "failed")
            .await?;
        set_created_at(&db.pool, id, created_at).await?;
        if let Some(deadline) = deadline {
            pplx_space_sandbox_store::ingest::record_published_idle_deadlines(
                &db.pool,
                node_id,
                serde_json::json!([{
                    "sandbox_id": id,
                    "next_auto_event_at": OffsetDateTime::from_unix_timestamp(deadline)?
                        .format(&time::format_description::well_known::Rfc3339)?,
                }]),
            )
            .await?;
        }
        match lifecycle {
            "started" => {}
            "failed" => {
                reap_wedged_create(&db.pool, id).await?;
            }
            "quarantined" => {
                let quarantined = pplx_space_sandbox_store::ingest::mark_published_quarantined(
                    &db.pool,
                    node_id,
                    serde_json::json!([{ "sandbox_id": id, "from_lifecycle": "started" }]),
                )
                .await?;
                if quarantined != vec![id] {
                    return Err("the node's quarantine hold applies".into());
                }
            }
            _ => {
                tombstone_census_absent(&db.pool, node_id, id).await?;
            }
        }
        let stored = pplx_space_sandbox_store::get(&db.pool, id)
            .await?
            .ok_or("the sandbox is recorded")?;
        if stored.lifecycle != lifecycle {
            return Err(format!("{id} is {} rather than {lifecycle}", stored.lifecycle).into());
        }

        let row = fetch_public_sandbox(
            &Db::from(db.pool.clone()),
            OrgId::from_uuid(SEED_ORG_ID),
            PublicSandboxId::from(id),
        )
        .await?;
        if lifecycle == "deleted" {
            // The GET handler maps this absence to NotFound, not a lifecycle
            // decode failure. The durable tombstone itself must remain intact.
            assert!(row.is_none());
            assert!(fetch_sandbox(&db.pool, id).await?.is_some());
        } else {
            let row = row.expect("visible sandbox");
            assert_eq!(row.lifecycle, lifecycle);
            let sandbox = public_sandbox_from_row(row).unwrap();
            // Only a resident sandbox reports its node's idle deadline.
            assert_eq!(
                sandbox.expires_at.map(|time| time.unix_timestamp()),
                deadline.filter(|_| lifecycle == "started")
            );
            assert_eq!(sandbox.idle_timeout.as_deref(), Some("21600s"));
            assert_eq!(sandbox.idle_action, Some(SandboxIdleAction::Suspend));
            visible.push((created_at, id));
        }
    }
    visible.reverse();

    let rows = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        None,
        None,
        1,
        MAX_SANDBOX_LIST_PAGE_BYTES,
    )
    .await?;
    assert_eq!(
        rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![visible[0].1, visible[1].1],
        "deleted rows must not consume the requested page or lookahead"
    );
    let page = sandboxes_page(rows, 1).expect("visible lifecycles project normally");
    assert_eq!(page.data.len(), 1);
    assert_eq!(
        page.data[0].expires_at, None,
        "a quarantined sandbox reports no idle deadline"
    );
    assert_eq!(page.data[0].idle_timeout.as_deref(), Some("21600s"));
    assert_eq!(page.data[0].idle_action, Some(SandboxIdleAction::Suspend));
    assert!(page.next_cursor.is_some());

    let next = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        None,
        Some(visible[0]),
        1,
        MAX_SANDBOX_LIST_PAGE_BYTES,
    )
    .await?;
    assert_eq!(
        next.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![visible[1].1, visible[2].1]
    );
    Ok(())
}

/// The native list and read carry no owner identity, the owner's email
/// included, which only the admin surface shows (`SandboxResponse::user_email`).
#[tokio::test]
async fn native_reads_never_show_the_owners_email() -> TestDbResult<()> {
    Box::pin(async {
        const KEY: &str = "owner-email-read-test-key";
        const EMAIL: &str = "root@local";
        let db = pg_test_db().await?;
        insert_creatorless_api_key(&db.pool, "owner-email-read-test", KEY).await?;
        let owner_email =
            pplx_space_accounts_store::users::get_user(&db.pool, UserId::from_uuid(SEED_USER_ID))
                .await?
                .ok_or("the seed user exists")?
                .email;
        assert_eq!(owner_email, EMAIL);
        let node_id = register_direct_node(&db.pool).await?;
        let id = SandboxSeed::new("space")
            .insert_started(&db.pool, node_id, true)
            .await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let app = axum::Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state);
        for (label, path) in [
            ("list", "/v1/sandboxes".to_string()),
            (
                "get",
                format!("/v1/sandboxes/{}", PublicSandboxId::from(id)),
            ),
        ] {
            let request = axum::http::Request::get(&path)
                .header("authorization", format!("Bearer {KEY}"))
                .body(axum::body::Body::empty())?;
            let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
            let body = String::from_utf8(body.to_vec())?;
            // The messages are static: the body can hold the owner's email.
            assert_eq!(status, StatusCode::OK, "{label}: status");
            assert!(
                body.contains(&PublicSandboxId::from(id).to_string()),
                "{label}: must name the sandbox"
            );
            assert!(
                !body.contains("user_email"),
                "{label}: must not carry user_email"
            );
            assert!(
                !body.contains(EMAIL),
                "{label}: must not carry the owner's email"
            );
        }
        Ok(())
    })
    .await
}

/// A create that asks for `mounts` must never be accepted and dropped, and
/// refusing it must not refuse the empty or extra keys other clients send.
#[tokio::test]
async fn create_refuses_requested_mounts_and_nothing_else() -> TestDbResult<()> {
    Box::pin(async {
        const KEY: &str = "mounts-refusal-test-key";
        let db = pg_test_db().await?;
        insert_creatorless_api_key(&db.pool, "mounts-refusal-test", KEY).await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let app = axum::Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state);

        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        let cases = [
            (
                r#""mounts":[{"path":"/data"}]"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (r#""mounts":{}"#.to_string(), StatusCode::BAD_REQUEST),
            (format!(r#""mounts":{deep}"#), StatusCode::BAD_REQUEST),
            (
                r#""zzz":1e999,"mounts":[{}]"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#""zzz":"\ud800","mounts":[{}]"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#""mounts":[{}],"mounts":[]"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (
                r#""mounts":[{}],"mounts":null"#.to_string(),
                StatusCode::BAD_REQUEST,
            ),
            (r#""moun\u0074s":[{}]"#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":"""#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":0"#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":false"#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":[null]"#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":[[]]"#.to_string(), StatusCode::BAD_REQUEST),
            (r#""mounts":[]"#.to_string(), StatusCode::ACCEPTED),
            (r#""mounts":null"#.to_string(), StatusCode::ACCEPTED),
            (
                r#""volumes":[{"path":"/data"}]"#.to_string(),
                StatusCode::ACCEPTED,
            ),
            (r#""zzz":1e999"#.to_string(), StatusCode::ACCEPTED),
        ]
        .map(|(fields, expected)| {
            (
                format!(r#"{{"template":"seed:latest",{fields}}}"#),
                expected,
            )
        })
        .into_iter()
        // A body that is an array names no field, and is taken as before.
        .chain([(r#"["seed:latest"]"#.to_string(), StatusCode::ACCEPTED)])
        .map(|(body, expected)| (body.into_bytes(), expected))
        .chain([
            // Bytes that are no UTF-8, in a value the create skips.
            (
                b"{\"template\":\"seed:latest\",\"zzz\":\"\xff\",\"mounts\":[{}]}".to_vec(),
                StatusCode::BAD_REQUEST,
            ),
            // White space before the object.
            (
                b" \t\r\n{\"template\":\"seed:latest\",\"mounts\":[{}]}".to_vec(),
                StatusCode::BAD_REQUEST,
            ),
        ]);

        // A wrong content type is answered first, also for a body with mounts.
        for body in [
            vec![b' '; 3 * 1024 * 1024],
            br#"{"template":"seed:latest","mounts":[{}]}"#.to_vec(),
        ] {
            let request = axum::http::Request::post("/v1/sandboxes")
                .header("authorization", format!("Bearer {KEY}"))
                .header(IDEMPOTENCY_KEY_HEADER, "mounts-content-type")
                .header("content-type", "text/plain")
                .body(axum::body::Body::from(body))?;
            let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
            assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }

        for (index, (body, expected)) in cases.enumerate() {
            let request = axum::http::Request::post("/v1/sandboxes")
                .header("authorization", format!("Bearer {KEY}"))
                .header(IDEMPOTENCY_KEY_HEADER, format!("mounts-{index}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.clone()))?;
            let body = String::from_utf8_lossy(&body);
            let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
            let status = response.status();
            let answer = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
            let answer = String::from_utf8(answer.to_vec())?;
            assert_eq!(status, expected, "{body}: {answer}");
            assert_eq!(
                answer.contains("mounts is not supported"),
                expected == StatusCode::BAD_REQUEST,
                "{body}: {answer}"
            );
        }
        Ok(())
    })
    .await
}

/// Creates were accepted with `mounts` dropped before they were refused, and a
/// retry of one must still get the create it was promised.
#[tokio::test]
async fn create_with_mounts_replays_a_recorded_create_and_refuses_a_new_one() -> TestDbResult<()> {
    Box::pin(async {
        const KEY: &str = "mounts-replay-test-key";
        let db = pg_test_db().await?;
        insert_creatorless_api_key(&db.pool, "mounts-replay-test", KEY).await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let app = axum::Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state);
        let create = async |key: &str, body: &str| -> TestDbResult<_> {
            let request = axum::http::Request::post("/v1/sandboxes")
                .header("authorization", format!("Bearer {KEY}"))
                .header(IDEMPOTENCY_KEY_HEADER, key)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))?;
            let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
            let status = response.status();
            let answer = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
            Ok((
                status,
                serde_json::from_slice::<serde_json::Value>(&answer)?,
            ))
        };
        let recorded = async || -> TestDbResult<(i64, i64)> {
            Ok(sqlx::query_as(
                "SELECT (SELECT COUNT(*) FROM public_operations), \
                        (SELECT COUNT(*) FROM sandboxes)",
            )
            .fetch_one(&db.pool)
            .await?)
        };
        let mounts = r#"{"template":"seed:latest","mounts":[{"path":"/data"}]}"#;

        // The dropped field was never part of the request's fingerprint, so
        // this records what an accepted create with mounts recorded.
        let (status, first) = create("replayed", r#"{"template":"seed:latest"}"#).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{first}");
        let before = recorded().await?;

        let (status, replay) = create("replayed", mounts).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
        assert_eq!(replay["operation_id"], first["operation_id"]);
        assert_eq!(replay["sandbox_id"], first["sandbox_id"]);

        let (status, refused) = create("new", mounts).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        assert_eq!(refused["code"], "invalid_request", "{refused}");
        assert_eq!(
            refused["details"],
            serde_json::json!([{"key": "field", "value": "mounts"}]),
            "{refused}"
        );

        let other = r#"{"template":"other:latest","mounts":[{}]}"#;
        let (status, conflict) = create("replayed", other).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
        assert_eq!(recorded().await?, before);
        Ok(())
    })
    .await
}

/// A `deleted` tombstone is gone to the public API: `GET /v1/sandboxes/{id}`
/// answers 404 and `GET /v1/sandboxes` leaves it out.
#[tokio::test]
async fn reads_answer_a_deleted_tombstone_as_not_found() -> TestDbResult<()> {
    Box::pin(async {
        const KEY: &str = "tombstone-read-test-key";
        let db = pg_test_db().await?;
        insert_creatorless_api_key(&db.pool, "tombstone-read-test", KEY).await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let app = axum::Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state);

        let node_id = register_direct_node(&db.pool).await?;
        let id = SandboxSeed::new("space")
            .insert_started(&db.pool, node_id, true)
            .await?;
        tombstone_census_absent(&db.pool, node_id, id).await?;
        let public_id = PublicSandboxId::from(id).to_string();

        let request = axum::http::Request::get(format!("/v1/sandboxes/{public_id}"))
            .header("authorization", format!("Bearer {KEY}"))
            .body(axum::body::Body::empty())?;
        let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
        let body: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.get("request_id").is_some(), "{body}");

        let request = axum::http::Request::get("/v1/sandboxes")
            .header("authorization", format!("Bearer {KEY}"))
            .body(axum::body::Body::empty())?;
        let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
        let body: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listed = body["data"]
            .as_array()
            .unwrap_or_else(|| panic!("list body has no data: {body}"));
        assert!(
            !listed
                .iter()
                .any(|sandbox| sandbox["id"] == public_id.as_str()),
            "tombstone {public_id} must not be listed: {body}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn sandbox_reads_expose_only_the_current_failure_episode() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let node_id = register_kubernetes_node(&db.pool).await?;
    let direct_node_id = register_direct_node(&db.pool).await?;
    let route_activation_id = Uuid::now_v7();
    let sandbox_id = SandboxSeed::new("k8s")
        .insert_started(&db.pool, node_id, true)
        .await?;
    let pod_name = format!("space-sbx-{}", sandbox_id.as_uuid().simple());
    // An earlier execution failed; the current one replaced it.
    let previous_generation = claim_execution(
        &db.pool,
        sandbox_id,
        &format!("{pod_name}-old"),
        "pod-old",
        Some(Uuid::now_v7()),
    )
    .await?;
    pplx_space_sandbox_store::k8s_executions::retire::finish_generation(
        &db.pool,
        sandbox_id,
        previous_generation,
        "failed",
    )
    .await?
    .then_some(())
    .ok_or("the earlier execution is retired")?;
    let generation = claim_execution(
        &db.pool,
        sandbox_id,
        &format!("{pod_name}-current"),
        CURRENT_POD_UID,
        Some(route_activation_id),
    )
    .await?;
    fail_published(&db.pool, node_id, sandbox_id).await?;
    publish_observed_status(
        &db.pool,
        node_id,
        sandbox_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        previous_generation,
        Some(CURRENT_POD_UID),
        Some(route_activation_id),
    )
    .await?;
    let public_id = PublicSandboxId::from(sandbox_id);

    let stale_generation = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        public_id,
    )
    .await?
    .expect("sandbox");
    let stale_generation = public_sandbox_from_row(stale_generation).expect("valid public sandbox");
    assert!(stale_generation.failure_code.is_none());

    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        generation,
        Some(CURRENT_POD_UID),
        Some(route_activation_id),
    )
    .await?;
    let current = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        public_id,
    )
    .await?
    .expect("sandbox");
    let current = public_sandbox_from_row(current).expect("valid public sandbox");
    assert_eq!(
        current.failure_code,
        Some(SandboxFailureCode::RuntimeFailure)
    );

    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        generation,
        Some(CURRENT_POD_UID),
        None,
    )
    .await?;
    let missing_attempt = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        public_id,
    )
    .await?
    .expect("sandbox");
    let missing_attempt = public_sandbox_from_row(missing_attempt).expect("valid public sandbox");
    assert!(missing_attempt.failure_code.is_none());

    // The failure the node reports belongs to another activation than the
    // one the execution routes.
    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        generation,
        Some(CURRENT_POD_UID),
        Some(Uuid::now_v7()),
    )
    .await?;
    let replacement_route = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        public_id,
    )
    .await?
    .expect("sandbox");
    let replacement_route =
        public_sandbox_from_row(replacement_route).expect("valid public sandbox");
    assert!(replacement_route.failure_code.is_none());
    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        generation,
        Some(CURRENT_POD_UID),
        Some(route_activation_id),
    )
    .await?;

    // The execution's pod is replaced after the failure was reported.
    pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &db.pool,
        sandbox_id,
        generation,
        Some(REPLACEMENT_POD_UID),
        None,
    )
    .await?
    .then_some(())
    .ok_or("the execution records its replacement pod")?;
    let replacement_pod = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        public_id,
    )
    .await?
    .expect("sandbox");
    let replacement_pod = public_sandbox_from_row(replacement_pod).expect("valid public sandbox");
    assert!(replacement_pod.failure_code.is_none());
    // Then the node reports the replacement pod's failure.
    publish_failure_episode(
        &db.pool,
        node_id,
        sandbox_id,
        generation,
        Some(REPLACEMENT_POD_UID),
        Some(route_activation_id),
    )
    .await?;
    let listed = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        None,
        None,
        100,
        MAX_SANDBOX_LIST_PAGE_BYTES,
    )
    .await?;
    assert_eq!(listed.len(), 1);
    let cursor = (listed[0].created_at, listed[0].id);
    let listed = sandboxes_page(listed, 100).expect("valid sandbox page");
    assert_eq!(listed.data, vec![current]);
    assert!(
        fetch_sandboxes_page(
            &Db::from(db.pool.clone()),
            OrgId::new(),
            None,
            None,
            100,
            MAX_SANDBOX_LIST_PAGE_BYTES
        )
        .await?
        .is_empty()
    );
    assert!(
        fetch_sandboxes_page(
            &Db::from(db.pool.clone()),
            OrgId::from_uuid(SEED_ORG_ID),
            None,
            Some(cursor),
            100,
            MAX_SANDBOX_LIST_PAGE_BYTES
        )
        .await?
        .is_empty()
    );
    assert!(
        fetch_public_sandbox(&Db::from(db.pool.clone()), OrgId::new(), public_id)
            .await?
            .is_none()
    );

    // An execution with a pod and no route, as one claimed before routes
    // were published, has no current failure.
    let legacy_id = SandboxSeed::new("k8s")
        .insert_started(&db.pool, node_id, true)
        .await?;
    let legacy_generation = claim_execution(
        &db.pool,
        legacy_id,
        &format!("space-sbx-{}-legacy", legacy_id.as_uuid().simple()),
        CURRENT_POD_UID,
        None,
    )
    .await?;
    fail_published(&db.pool, node_id, legacy_id).await?;
    publish_observed_status(
        &db.pool,
        node_id,
        legacy_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    publish_failure_episode(
        &db.pool,
        node_id,
        legacy_id,
        legacy_generation,
        Some(CURRENT_POD_UID),
        Some(route_activation_id),
    )
    .await?;
    let missing_route = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        PublicSandboxId::from(legacy_id),
    )
    .await?
    .expect("sandbox");
    let missing_route = public_sandbox_from_row(missing_route).expect("valid public sandbox");
    assert!(missing_route.failure_code.is_none());

    // A Direct sandbox's failure is matched against its route.
    let direct_id = SandboxSeed::new("space")
        .insert_started(&db.pool, direct_node_id, false)
        .await?;
    let direct_public_id = PublicSandboxId::from(direct_id);
    let direct_attempt_id = Uuid::now_v7();
    let route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
        direct_id,
        pplx_space_sandbox_model::RouteGeneration::new(1)?,
        direct_node_id,
        pplx_space_node_model::NodeManagedBy::Space,
        pplx_space_sandbox_model::ExecutionGeneration::new(CURRENT_EXECUTION_GENERATION)?,
        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(direct_attempt_id),
        None,
    )?;
    pplx_space_direct_store::route_identities::accept_receipt(
        &mut *db.pool.acquire().await?,
        &route,
    )
    .await?
    .then_some(())
    .ok_or("the sandbox's first direct route is accepted")?;
    let reap_token = reap_wedged_create(&db.pool, direct_id).await?;
    publish_observed_status(
        &db.pool,
        direct_node_id,
        direct_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    publish_failure_episode(
        &db.pool,
        direct_node_id,
        direct_id,
        CURRENT_EXECUTION_GENERATION,
        None,
        Some(direct_attempt_id),
    )
    .await?;
    let direct = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let direct = public_sandbox_from_row(direct).expect("valid public sandbox");
    assert_eq!(
        direct.failure_code,
        Some(SandboxFailureCode::RuntimeFailure)
    );

    // The failure the node reports belongs to another activation attempt.
    publish_failure_episode(
        &db.pool,
        direct_node_id,
        direct_id,
        CURRENT_EXECUTION_GENERATION,
        None,
        Some(Uuid::now_v7()),
    )
    .await?;
    let replacement_attempt = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let replacement_attempt =
        public_sandbox_from_row(replacement_attempt).expect("valid public sandbox");
    assert!(replacement_attempt.failure_code.is_none());

    // The failure the node reports belongs to an earlier execution.
    publish_failure_episode(
        &db.pool,
        direct_node_id,
        direct_id,
        CURRENT_EXECUTION_GENERATION - 1,
        None,
        Some(direct_attempt_id),
    )
    .await?;
    let stale_direct = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let stale_direct = public_sandbox_from_row(stale_direct).expect("valid public sandbox");
    assert!(stale_direct.failure_code.is_none());

    publish_failure_episode(
        &db.pool,
        direct_node_id,
        direct_id,
        CURRENT_EXECUTION_GENERATION,
        None,
        Some(direct_attempt_id),
    )
    .await?;
    publish_observed_status(&db.pool, direct_node_id, direct_id, "started", None).await?;
    let mismatched_status = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let mismatched_status =
        public_sandbox_from_row(mismatched_status).expect("valid public sandbox");
    assert!(mismatched_status.failure_code.is_none());

    // The node reports the failure again; only the lifecycle decides once the
    // reap is undone.
    publish_observed_status(
        &db.pool,
        direct_node_id,
        direct_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    let failed_again = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let failed_again = public_sandbox_from_row(failed_again).expect("valid public sandbox");
    assert_eq!(
        failed_again.failure_code,
        Some(SandboxFailureCode::RuntimeFailure)
    );

    // The reap is undone: the sandbox is started again.
    pplx_space_sandbox_store::sweeper::undo_reap_command_ready_pending(
        &db.pool,
        direct_id,
        "space",
        &reap_token,
    )
    .await?
    .then_some(())
    .ok_or("the reap is undone")?;
    let recovered = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        direct_public_id,
    )
    .await?
    .expect("sandbox");
    let recovered = public_sandbox_from_row(recovered).expect("valid public sandbox");
    assert_eq!(recovered.state, SandboxLifecycleState::Running);
    assert!(recovered.failure_code.is_none());

    // A Direct create whose route was stored but whose placement never was,
    // which the transient-lifecycle sweeper then gave up on: the row is
    // failed with no node of its own, so its route's node is the one read.
    let unplaced_id = SandboxSeed::new("space").insert(&db.pool).await?;
    let unplaced_attempt_id = Uuid::now_v7();
    let unplaced_route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
        unplaced_id,
        pplx_space_sandbox_model::RouteGeneration::new(1)?,
        direct_node_id,
        pplx_space_node_model::NodeManagedBy::Space,
        pplx_space_sandbox_model::ExecutionGeneration::new(CURRENT_EXECUTION_GENERATION)?,
        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(unplaced_attempt_id),
        None,
    )?;
    pplx_space_direct_store::route_identities::accept_receipt(
        &mut *db.pool.acquire().await?,
        &unplaced_route,
    )
    .await?
    .then_some(())
    .ok_or("the wedged create's route is accepted")?;
    // An hour passes with the create still wedged.
    pplx_space_sandbox_test_fixtures::aged::lifecycle_changed_an_hour_ago(&db.pool, unplaced_id)
        .await?;
    pplx_space_sandbox_store::sweeper::fail_aged_candidate(
        &db.pool,
        unplaced_id,
        "space",
        SandboxLifecycle::Creating,
        pplx_space_durations::PositiveDuration::new_panic(std::time::Duration::from_secs(600)),
        pplx_space_sandbox_store::sweeper::FailGuard::Aged,
    )
    .await?
    .ok_or("the sweeper fails the wedged create")?;
    publish_observed_status(
        &db.pool,
        direct_node_id,
        unplaced_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    publish_failure_episode(
        &db.pool,
        direct_node_id,
        unplaced_id,
        CURRENT_EXECUTION_GENERATION,
        None,
        Some(unplaced_attempt_id),
    )
    .await?;
    let unplaced = fetch_public_sandbox(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        PublicSandboxId::from(unplaced_id),
    )
    .await?
    .expect("sandbox");
    assert_eq!(unplaced.active_node_id, None);
    let unplaced = public_sandbox_from_row(unplaced).expect("valid public sandbox");
    assert_eq!(
        unplaced.failure_code,
        Some(SandboxFailureCode::RuntimeFailure)
    );
    Ok(())
}

#[test]
fn action_segment_parses_colon_custom_method_suffix() {
    let sandbox_id = PublicSandboxId::new().to_string();
    let segment = format!("{sandbox_id}:pause");
    let (parsed_id, action) = parse_action_segment(&segment, |_| true).unwrap();

    assert_eq!(parsed_id, sandbox_id);
    assert_eq!(action, SandboxLifecycleAction::Pause);
    parse_action_segment(&sandbox_id, |_| true).unwrap_err();
    parse_action_segment(&format!("{sandbox_id}:delete"), |_| true).unwrap_err();
}

#[test]
fn lifecycle_path_template_uses_explicit_custom_methods() {
    assert_eq!(
        lifecycle_path_template(SandboxLifecycleAction::Pause).as_str(),
        "/v1/sandboxes/{sandbox_id}:pause"
    );
    assert_eq!(
        lifecycle_path_template(SandboxLifecycleAction::Checkpoint).as_str(),
        "/v1/sandboxes/{sandbox_id}:checkpoint"
    );
    assert_eq!(
        lifecycle_path_template(SandboxLifecycleAction::Delete).as_str(),
        "/v1/sandboxes/{sandbox_id}"
    );
}

#[test]
fn rollback_request_is_only_required_for_rollback_action() {
    let ignored = rollback_request(SandboxLifecycleAction::Pause, br#"not-json"#).unwrap();
    assert!(ignored.is_none());

    rollback_request(SandboxLifecycleAction::Rollback, b"").unwrap_err();

    let parsed = rollback_request(
        SandboxLifecycleAction::Rollback,
        br#"{"snapshot_name":"snap-a","auto_restart":true}"#,
    )
    .unwrap()
    .unwrap();
    assert_eq!(parsed.snapshot_name, "snap-a");
    assert!(parsed.auto_restart);
}

#[test]
fn public_stats_carry_every_sandbox_manager_value_under_the_public_id() {
    let sandbox_id = PublicSandboxId::new();
    let response = public_stats_response(
        sandbox_id,
        pplx_space_sbx_mgr_client::proto::StatsResponse {
            sandbox_id: "node-local-id".to_string(),
            cpu_max: "200000 100000".to_string(),
            cpu_usage_usec: 42,
            tcp_denied_connections: 3,
            ..Default::default()
        },
    );
    assert_eq!(response.sandbox_id, sandbox_id);
    assert_eq!(response.cpu_max, "200000 100000");
    assert_eq!(response.cpu_usage_usec, 42);
    assert_eq!(response.tcp_denied_connections, 3);
}

#[test]
fn update_request_rejects_requires_restart_disk_resize() {
    let request = UpdateSandboxRequest {
        metadata: None,
        resources: Some(SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: Some(4096),
        }),
        network_policy: None,
        auto_lifecycle: None,
    };

    assert!(validate_update_request(&request).is_err());
}

#[test]
fn update_request_fingerprint_includes_sandbox_id() {
    let first = PublicSandboxId::new();
    let second = PublicSandboxId::new();
    let request = UpdateSandboxRequest {
        metadata: None,
        resources: Some(SandboxResources {
            vcpu: Some(2),
            memory_mib: None,
            disk_mib: None,
        }),
        network_policy: None,
        auto_lifecycle: None,
    };

    assert_ne!(
        update_request_fingerprint(first, &request).unwrap(),
        update_request_fingerprint(second, &request).unwrap()
    );
}

fn public_sandbox_row(created_at: OffsetDateTime, id: SandboxId) -> PublicSandboxRow {
    PublicSandboxRow {
        id,
        name: None,
        lifecycle: "started".to_string(),
        has_current_failure: false,
        placement: "on_node".to_string(),
        active_node_id: Some(NodeId::from_uuid(Uuid::nil())),
        template_id: Some("seed".to_string()),
        content_hash: Some("hash".to_string()),
        vcpu: Some(2),
        memory_mib: Some(1024),
        disk_mib: Some(4096),
        metadata: Default::default(),
        next_auto_event_at: None,
        auto_lifecycle: AutoLifecyclePolicy::disabled(),
        created_at,
        updated_at: created_at,
        has_next: false,
    }
}

/// Rejections from the cluster activation limiter reach clients exactly as
/// the contract promises: `rate_limited`, retryable, with a whole-second
/// `Retry-After`. A substrate 503 is `capacity_unavailable` and retryable,
/// and carries a delay only when the backend supplied one.
#[tokio::test]
async fn admission_rejections_are_retryable_with_a_retry_after_hint() {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};

    let throttled = controller_error(
        ControllerError::rate_limited("cluster activation bucket is empty")
            .with_retry_after_header(std::time::Duration::from_millis(1500)),
    )
    .into_response();
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(throttled.headers().get(header::RETRY_AFTER).unwrap(), "2");
    let envelope: PublicErrorEnvelope =
        serde_json::from_slice(&throttled.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(envelope.code, PublicErrorCode::RateLimited);
    assert!(envelope.retryable);

    let exhausted = controller_error(ControllerError::service_unavailable(
        "no direct worker node-api nodes accepted create",
    ))
    .into_response();
    assert_eq!(exhausted.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(exhausted.headers().get(header::RETRY_AFTER).is_none());
    let envelope: PublicErrorEnvelope =
        serde_json::from_slice(&exhausted.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(envelope.code, PublicErrorCode::CapacityUnavailable);
    assert!(envelope.retryable);
}

/// Admission-time warm-pool claims on `POST /v1/sandboxes`, against the real
/// Kubernetes substrate's pool store and synthetic slots.
#[cfg(feature = "kubernetes")]
mod admission_pool_claim {
    use pplx_space_public_api::PublicSandboxId;

    use super::super::admission_test_fixture::AdmissionPoolFixture;
    use super::*;
    use crate::controllers::sandbox::AdmissionPoolPlan;

    /// The `outcome` tags of every admission-claim counter in `counters`.
    fn admission_outcomes(
        counters: &[pplx_space_metrics_emit::test_capture::CapturedCounter],
    ) -> Vec<String> {
        counters
            .iter()
            .filter(|counter| counter.name == "warm_pool.admission_claim")
            .map(|counter| counter.tags.join(","))
            .collect()
    }

    #[test]
    fn admission_pool_claim_switch_follows_env_var_and_defaults_off() {
        const { assert!(!DEFAULT_NATIVE_CREATE_POOL_CLAIM_ENABLED) };
        assert!(!native_create_pool_claim_enabled_from_env(None));
        assert!(!native_create_pool_claim_enabled_from_env(Some("false")));
        assert!(!native_create_pool_claim_enabled_from_env(Some("0")));
        assert!(native_create_pool_claim_enabled_from_env(Some("true")));
        assert!(native_create_pool_claim_enabled_from_env(Some("1")));
    }

    /// Off is today's path: a fresh ID, no claim in the payload, and the
    /// pool untouched.
    #[tokio::test(flavor = "current_thread")]
    async fn disabled_admission_takes_a_fresh_id_and_leaves_the_pool_alone() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        let controller = fixture.controller();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let response = fixture
            .create_with(
                native_create_pool_claims_for_env(None, &controller, || None),
                "admission-disabled",
                fixture.request(),
            )
            .await
            .expect("create is recorded");
        let counters = capture.finish();

        let slot = &fixture.slots[0];
        assert_ne!(
            response.sandbox_id,
            PublicSandboxId::from(slot.reserved_sandbox_id)
        );
        let payload = fixture.payload(response.operation_id).await?;
        assert_eq!(payload.pool_claim, None);
        assert_eq!(payload.sandbox_id, response.sandbox_id);
        assert_eq!(
            fixture.slot_state(slot.id).await?,
            ("ready".to_string(), None)
        );
        assert_eq!(admission_outcomes(&counters), vec!["outcome:disabled"]);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn eligible_admission_takes_the_ready_slot_and_its_reserved_id() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        let controller = fixture.controller();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let response = fixture
            .create_with(
                native_create_pool_claims_for_env(Some("true"), &controller, || None),
                "admission-hit",
                fixture.request(),
            )
            .await
            .expect("create is recorded");
        let counters = capture.finish();

        let slot = &fixture.slots[0];
        assert_eq!(
            response.sandbox_id,
            PublicSandboxId::from(slot.reserved_sandbox_id)
        );
        // The 202 body's ID is still a valid public sandbox ID.
        let rendered = response.sandbox_id.to_string();
        assert!(rendered.starts_with("sbx_"), "{rendered}");
        assert_eq!(
            rendered.parse::<PublicSandboxId>().unwrap(),
            response.sandbox_id
        );
        assert_eq!(fixture.target_id(response.operation_id).await?, rendered);

        let payload = fixture.payload(response.operation_id).await?;
        assert_eq!(payload.sandbox_id, response.sandbox_id);
        let claim = payload.pool_claim.expect("payload carries the claim");
        assert_eq!(claim.pool_slot_id, slot.id);
        assert_eq!(
            fixture.slot_state(slot.id).await?,
            ("claimed".to_string(), Some(claim.claim_id))
        );
        assert_eq!(admission_outcomes(&counters), vec!["outcome:hit"]);
        Ok(())
    }

    /// The quota check runs before the claim: a create waiting for its quota
    /// lock holds no slot, so another create takes the ready one meanwhile,
    /// and the waiting create is then refused without claiming.
    #[tokio::test(flavor = "current_thread")]
    async fn a_create_waiting_on_the_quota_holds_no_slot() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::with_max_connections(1, 5).await?;
        let controller = fixture.controller();
        let holder = hold_org_quota_lock(&fixture.db.pool, fixture.org_id).await?;
        let capped_key = IdempotencyKey::parse("quota-claim-capped").expect("test key parses");
        let pool_db = pplx_space_postgres_pool::Db::from(fixture.db.pool.clone());
        let capped = create_native_sandbox_operation(
            &pool_db,
            fixture.org_id,
            fixture.user_id,
            &capped_key,
            fixture.request(),
            None,
            pplx_space_tenant::Tenant::Unset,
            Some(NativeCreatePoolClaims {
                controller: &controller,
                inline: None,
            }),
            Some(SandboxQuota {
                org_id: fixture.org_id,
                org_limit: Some(1),
                subject: None,
            }),
            None,
            pplx_space_public_api::limits::ResourceLimits::default(),
        );
        let meanwhile = async {
            wait_for_advisory_lock_waiter(&fixture.db.pool).await?;
            let uncapped = fixture
                .create(Some(&controller), "quota-claim-uncapped", fixture.request())
                .await
                .expect("an uncapped create is recorded");
            assert_eq!(
                uncapped.sandbox_id,
                PublicSandboxId::from(fixture.slots[0].reserved_sandbox_id),
                "the create waiting on the quota must not hold the slot"
            );
            drop(holder);
            TestDbResult::Ok(())
        };
        let (capped, meanwhile) = tokio::join!(capped, meanwhile);
        meanwhile?;
        let refused = capped.expect_err("the uncapped create filled the org's limit");
        assert_eq!(
            refused.into_response().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(fixture.create_operations().await?, 1);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_idempotent_retry_returns_the_claimed_id_without_claiming_again() -> TestDbResult<()>
    {
        let fixture = AdmissionPoolFixture::new(2).await?;
        let controller = fixture.controller();
        let first = fixture
            .create(Some(&controller), "admission-retry", fixture.request())
            .await
            .expect("create is recorded");
        assert_eq!(fixture.slot_count("ready").await?, 1);

        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let retry = fixture
            .create(Some(&controller), "admission-retry", fixture.request())
            .await
            .expect("an identical retry reuses the operation");
        let counters = capture.finish();

        assert_eq!(retry.operation_id, first.operation_id);
        assert_eq!(retry.sandbox_id, first.sandbox_id);
        assert_eq!(fixture.slot_count("ready").await?, 1);
        assert_eq!(fixture.slot_count("claimed").await?, 1);
        assert_eq!(fixture.create_operations().await?, 1);
        assert!(
            admission_outcomes(&counters).is_empty(),
            "a retry records no new create"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_same_key_creates_keep_exactly_one_claim() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(2).await?;
        let controller = fixture.controller();
        let (a, b) = tokio::join!(
            fixture.create(Some(&controller), "admission-race", fixture.request()),
            fixture.create(Some(&controller), "admission-race", fixture.request()),
        );
        let (a, b) = (a.expect("first racer"), b.expect("second racer"));

        assert_eq!(a.operation_id, b.operation_id);
        assert_eq!(a.sandbox_id, b.sandbox_id);
        assert_eq!(fixture.create_operations().await?, 1);
        assert_eq!(fixture.slot_count("claimed").await?, 1);
        assert_eq!(fixture.slot_count("ready").await?, 1);
        let payload = fixture.payload(a.operation_id).await?;
        let claim = payload
            .pool_claim
            .expect("the surviving create carries a claim");
        let claimed = fixture
            .slots
            .iter()
            .find(|slot| slot.id == claim.pool_slot_id)
            .expect("the claim names a fixture slot");
        assert_eq!(
            a.sandbox_id,
            PublicSandboxId::from(claimed.reserved_sandbox_id)
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_idempotency_conflict_leaves_the_slot_ready() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(2).await?;
        let controller = fixture.controller();
        fixture
            .create(Some(&controller), "admission-conflict", fixture.request())
            .await
            .expect("create is recorded");
        let mut different = fixture.request();
        different.name = Some("a-different-body".to_string());

        let error = fixture
            .create(Some(&controller), "admission-conflict", different)
            .await
            .expect_err("same key, different body");

        assert_eq!(
            axum::response::IntoResponse::into_response(error).status(),
            axum::http::StatusCode::CONFLICT
        );
        assert_eq!(fixture.slot_count("ready").await?, 1);
        assert_eq!(fixture.slot_count("claimed").await?, 1);
        assert_eq!(fixture.create_operations().await?, 1);
        Ok(())
    }

    /// Every slot is plaintext, so an org with encryption enabled never gets
    /// one, whatever the cluster's encryption opt-in says.
    #[tokio::test(flavor = "current_thread")]
    async fn an_encrypted_org_never_gets_a_plaintext_slot() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        fixture.enable_org_encryption().await?;
        let controller = fixture.controller();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let response = fixture
            .create(Some(&controller), "admission-encrypted", fixture.request())
            .await
            .expect("create is recorded");
        let counters = capture.finish();

        let slot = &fixture.slots[0];
        assert_ne!(
            response.sandbox_id,
            PublicSandboxId::from(slot.reserved_sandbox_id)
        );
        assert_eq!(
            fixture.payload(response.operation_id).await?.pool_claim,
            None
        );
        assert_eq!(
            fixture.slot_state(slot.id).await?,
            ("ready".to_string(), None)
        );
        assert_eq!(admission_outcomes(&counters), vec!["outcome:ineligible"]);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_custom_shape_is_admitted_cold() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        let controller = fixture.controller();
        for (index, resources) in [
            pplx_space_public_api::SandboxResources {
                vcpu: Some(4),
                memory_mib: None,
                disk_mib: None,
            },
            pplx_space_public_api::SandboxResources {
                vcpu: None,
                memory_mib: Some(4096),
                disk_mib: None,
            },
            pplx_space_public_api::SandboxResources {
                vcpu: None,
                memory_mib: None,
                disk_mib: Some(4096),
            },
        ]
        .into_iter()
        .enumerate()
        {
            let mut request = fixture.request();
            request.resources = Some(resources);
            let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
            let response = fixture
                .create(
                    Some(&controller),
                    &format!("admission-shape-{index}"),
                    request,
                )
                .await
                .expect("create is recorded");
            let counters = capture.finish();
            assert_eq!(
                fixture.payload(response.operation_id).await?.pool_claim,
                None
            );
            assert_eq!(admission_outcomes(&counters), vec!["outcome:ineligible"]);
        }
        assert_eq!(fixture.slot_count("ready").await?, 1);
        Ok(())
    }

    /// The public route never pins, but the shared predicate refuses a pin
    /// for every caller, and an unknown org fails closed.
    #[tokio::test(flavor = "current_thread")]
    async fn the_admission_plan_refuses_a_node_pool_pin_and_an_unknown_org() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        let controller = fixture.controller();
        let request =
            crate::public_sandbox_operations::controller_create_request(fixture.request(), None);
        assert_eq!(
            controller
                .plan_admission_pool_claim(
                    &pplx_space_postgres_pool::Db::from(fixture.db.pool.clone()),
                    fixture.org_id,
                    &request
                )
                .await,
            AdmissionPoolPlan::Eligible {
                template_release_id: fixture.release_id
            },
            "positive control"
        );

        let pinned = crate::public_sandbox_operations::controller_create_request(
            fixture.request(),
            Some(pplx_space_node_model::NodePoolName::parse("isolated-test-pool").unwrap()),
        );
        assert_eq!(
            controller
                .plan_admission_pool_claim(
                    &pplx_space_postgres_pool::Db::from(fixture.db.pool.clone()),
                    fixture.org_id,
                    &pinned
                )
                .await,
            AdmissionPoolPlan::Ineligible
        );
        assert_eq!(
            controller
                .plan_admission_pool_claim(
                    &pplx_space_postgres_pool::Db::from(fixture.db.pool.clone()),
                    OrgId::new(),
                    &request
                )
                .await,
            AdmissionPoolPlan::Ineligible
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pool_miss_is_admitted_cold() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(0).await?;
        let controller = fixture.controller();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let response = fixture
            .create(Some(&controller), "admission-miss", fixture.request())
            .await
            .expect("create is recorded");
        let counters = capture.finish();

        let payload = fixture.payload(response.operation_id).await?;
        assert_eq!(payload.pool_claim, None);
        assert_eq!(payload.sandbox_id, response.sandbox_id);
        assert_eq!(admission_outcomes(&counters), vec!["outcome:miss"]);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_template_miss_is_admitted_cold() -> TestDbResult<()> {
        let fixture = AdmissionPoolFixture::new(1).await?;
        let controller = fixture.controller();
        let mut request = fixture.request();
        request.template = "no-such-template:latest".parse().unwrap();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let response = fixture
            .create(Some(&controller), "admission-template-miss", request)
            .await
            .expect("create is recorded; execution reports the missing template");
        let counters = capture.finish();

        assert_eq!(
            fixture.payload(response.operation_id).await?.pool_claim,
            None
        );
        assert_eq!(fixture.slot_count("ready").await?, 1);
        assert_eq!(admission_outcomes(&counters), vec!["outcome:miss"]);
        Ok(())
    }
}

async fn error_envelope(
    error: PublicApiError,
) -> (
    axum::http::StatusCode,
    pplx_space_public_api::PublicErrorEnvelope,
) {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;

    let response = error.into_response();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

fn field_detail(field: &str) -> Vec<pplx_space_public_api::PublicErrorDetail> {
    vec![pplx_space_public_api::PublicErrorDetail {
        key: pplx_space_public_api::INVALID_REQUEST_FIELD_DETAIL_KEY.to_string(),
        value: field.to_string(),
    }]
}

/// Create and update reject out-of-limit fields with a non-retryable
/// `invalid_request` that names the field, before anything is admitted.
#[tokio::test]
async fn create_and_update_name_the_field_outside_its_limit() {
    use pplx_space_public_api::{PublicErrorCode, PublicSandboxMetadataValue};

    let mut big_metadata = create_request_with_auto_lifecycle(None);
    big_metadata.metadata = (0..65)
        .map(|index| (format!("k{index}"), PublicSandboxMetadataValue::Bool(true)))
        .collect();
    let mut nul_name = create_request_with_auto_lifecycle(None);
    nul_name.name = Some("a\0b".into());
    let mut wrapping_vcpu = create_request_with_auto_lifecycle(None);
    wrapping_vcpu.resources = Some(SandboxResources {
        vcpu: Some(3_000_000_000),
        memory_mib: None,
        disk_mib: None,
    });
    for (request, field) in [
        (big_metadata, "metadata"),
        (nul_name, "name"),
        (wrapping_vcpu, "resources.vcpu"),
    ] {
        let (status, envelope) =
            error_envelope(prepare_native_create_request(request).unwrap_err()).await;
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{field}");
        assert_eq!(envelope.code, PublicErrorCode::InvalidRequest, "{field}");
        assert!(!envelope.retryable, "{field}");
        assert_eq!(envelope.details, field_detail(field));
    }

    let update = UpdateSandboxRequest {
        metadata: None,
        resources: Some(SandboxResources {
            vcpu: None,
            memory_mib: Some(16),
            disk_mib: None,
        }),
        network_policy: None,
        auto_lifecycle: None,
    };
    let (status, envelope) = error_envelope(validate_update_request(&update).unwrap_err()).await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(envelope.details, field_detail("resources.memory_mib"));
}

/// A deployment memory ceiling refuses a new create or update above it with
/// `invalid_request` naming the ceiling, and admits one at it. A retry of a
/// request admitted before the ceiling was lowered still answers with its
/// operation, and another body under that key still conflicts.
#[tokio::test]
async fn a_memory_ceiling_refuses_new_requests_and_answers_replays() -> TestDbResult<()> {
    Box::pin(async {
        use pplx_space_public_api::PublicErrorCode;
        use pplx_space_public_api::limits::{MIN_SANDBOX_MEMORY_MIB, ResourceLimits};

        const CEILING: u32 = 16_384;
        const ABOVE: u32 = 2 * CEILING;
        let db = pg_test_db().await?;
        let mut state = AppState::from_pool(db.pool.clone()).await?;
        // Start from the fixed bounds whatever the process environment sets.
        state.sandbox_resource_limits = ResourceLimits::default();
        let node_id = register_direct_node(&db.pool).await?;
        let sandbox_id = PublicSandboxId::from(
            SandboxSeed::new("space")
                .insert_started(&db.pool, node_id, true)
                .await?,
        );

        let admitted_create = ceiling_create(&state, "create", ABOVE).await.unwrap();
        let admitted_update = ceiling_update(&state, sandbox_id, "update", ABOVE)
            .await
            .unwrap();
        state.sandbox_resource_limits = ResourceLimits::with_max_memory_mib(CEILING)
            .ok_or("the ceiling is above the minimum")?;

        assert_eq!(
            ceiling_create(&state, "create", ABOVE).await.unwrap(),
            admitted_create
        );
        assert_eq!(
            ceiling_update(&state, sandbox_id, "update", ABOVE)
                .await
                .unwrap(),
            admitted_update
        );
        for (label, conflict) in [
            ("create", ceiling_create(&state, "create", ABOVE - 1).await),
            (
                "update",
                ceiling_update(&state, sandbox_id, "update", ABOVE - 1).await,
            ),
        ] {
            let (status, envelope) = error_envelope(conflict.unwrap_err()).await;
            assert_eq!(status, StatusCode::CONFLICT, "{label}");
            assert_eq!(
                envelope.code,
                PublicErrorCode::IdempotencyConflict,
                "{label}"
            );
        }
        for (label, refused) in [
            ("create", ceiling_create(&state, "new-create", ABOVE).await),
            (
                "update",
                ceiling_update(&state, sandbox_id, "new-update", ABOVE).await,
            ),
        ] {
            let (status, envelope) = error_envelope(refused.unwrap_err()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
            assert_eq!(envelope.code, PublicErrorCode::InvalidRequest, "{label}");
            assert!(!envelope.retryable, "{label}");
            assert_eq!(
                envelope.details,
                field_detail("resources.memory_mib"),
                "{label}"
            );
            assert_eq!(
                envelope.message,
                format!(
                    "resources.memory_mib must be between {MIN_SANDBOX_MEMORY_MIB} and {CEILING}"
                ),
                "{label}"
            );
        }
        ceiling_create(&state, "at-ceiling-create", CEILING)
            .await
            .unwrap();
        ceiling_update(&state, sandbox_id, "at-ceiling-update", CEILING)
            .await
            .unwrap();

        let operation_count = || async {
            let recorded = operations::list_admin(
                &db.pool,
                operations::AdminOperationFilter {
                    org_id: Some(OrgId::from_uuid(SEED_ORG_ID)),
                    state: None,
                    kind: None,
                    target_type: None,
                    target_ids: None,
                    limit: i64::MAX,
                },
            )
            .await?;
            TestDbResult::Ok(recorded.len())
        };
        let count_before_expiry = operation_count().await?;
        pplx_space_public_operation_test_fixtures::aged::operation_idempotency_record_expired(
            &db.pool,
            admitted_create,
        )
        .await?;
        pplx_space_public_operation_test_fixtures::aged::operation_idempotency_record_expired(
            &db.pool,
            admitted_update,
        )
        .await?;
        for (label, expired) in [
            (
                "expired create",
                ceiling_create(&state, "create", ABOVE).await,
            ),
            (
                "expired update",
                ceiling_update(&state, sandbox_id, "update", ABOVE).await,
            ),
        ] {
            let (status, envelope) = error_envelope(expired.unwrap_err()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
            assert_eq!(envelope.code, PublicErrorCode::InvalidRequest, "{label}");
            assert!(!envelope.retryable, "{label}");
            assert_eq!(
                envelope.details,
                field_detail("resources.memory_mib"),
                "{label}"
            );
            assert_eq!(
                envelope.message,
                format!(
                    "resources.memory_mib must be between {MIN_SANDBOX_MEMORY_MIB} and {CEILING}"
                ),
                "{label}"
            );
        }
        assert_eq!(
            operation_count().await?,
            count_before_expiry,
            "expired over-ceiling retries record no new operations"
        );
        Ok(())
    })
    .await
}

fn memory_resources(memory_mib: u32) -> SandboxResources {
    SandboxResources {
        vcpu: None,
        memory_mib: Some(memory_mib),
        disk_mib: None,
    }
}

/// A native create for the seed user under `key`, asking for `memory_mib`,
/// with `state`'s resource limits; its operation.
async fn ceiling_create(
    state: &AppState,
    key: &str,
    memory_mib: u32,
) -> Result<OperationId, PublicApiError> {
    let mut request = create_request_with_auto_lifecycle(None);
    request.resources = Some(memory_resources(memory_mib));
    let response = create_native_sandbox_operation(
        &state.pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
        &IdempotencyKey::parse(key).map_err(|_| PublicApiError::internal())?,
        request,
        None,
        pplx_space_tenant::Tenant::Unset,
        None,
        None,
        None,
        state.sandbox_resource_limits,
    )
    .await?;
    Ok(response.operation_id)
}

/// A native update of `sandbox_id`'s memory by the seed user under `key`,
/// through the route; its operation.
async fn ceiling_update(
    state: &AppState,
    sandbox_id: PublicSandboxId,
    key: &str,
    memory_mib: u32,
) -> Result<OperationId, PublicApiError> {
    let org = pplx_space_accounts_store::organizations::get_organization(
        &state.pool,
        OrgId::from_uuid(SEED_ORG_ID),
    )
    .await
    .map_err(database_error)?
    .ok_or_else(PublicApiError::internal)?;
    let actor =
        pplx_space_accounts_store::users::get_user(&state.pool, UserId::from_uuid(SEED_USER_ID))
            .await
            .map_err(database_error)?
            .ok_or_else(PublicApiError::internal)?;
    let mut headers = HeaderMap::new();
    headers.insert(
        IDEMPOTENCY_KEY_HEADER,
        key.parse().map_err(|_| PublicApiError::internal())?,
    );
    let (_, Json(response)) = update_sandbox(
        State(state.clone()),
        Extension(AuthOrg(org)),
        Extension(AuthUser(actor)),
        headers,
        Path(sandbox_id.to_string()),
        pplx_space_public_api_http::PublicJson(UpdateSandboxRequest {
            metadata: None,
            resources: Some(memory_resources(memory_mib)),
            network_policy: None,
            auto_lifecycle: None,
        }),
    )
    .await?;
    Ok(response.operation_id)
}

#[tokio::test]
async fn idempotency_key_distinguishes_missing_from_invalid() {
    use axum::http::HeaderValue;

    let with_key = |value: HeaderValue| {
        let mut headers = HeaderMap::new();
        headers.insert(IDEMPOTENCY_KEY_HEADER, value);
        headers
    };
    let max = "k".repeat(pplx_space_public_api::limits::MAX_IDEMPOTENCY_KEY_BYTES);
    assert_eq!(
        idempotency_key(&with_key(HeaderValue::from_str(&max).unwrap()))
            .unwrap()
            .as_str(),
        max
    );

    for accepted in ["two words", "tab\tseparated"] {
        assert_eq!(
            idempotency_key(&with_key(HeaderValue::from_static(accepted)))
                .unwrap()
                .as_str(),
            accepted
        );
    }

    let cases = [
        (HeaderMap::new(), "Idempotency-Key header is required"),
        (
            with_key(HeaderValue::from_str(&format!("{max}k")).unwrap()),
            "Idempotency-Key exceeds 1024 bytes",
        ),
        (
            with_key(HeaderValue::from_bytes("clé".as_bytes()).unwrap()),
            "Idempotency-Key must contain only printable ASCII characters, spaces and tabs",
        ),
        (
            with_key(HeaderValue::from_static("")),
            "Idempotency-Key must not be empty",
        ),
    ];
    for (headers, message) in cases {
        let (status, envelope) = error_envelope(idempotency_key(&headers).unwrap_err()).await;
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{message}");
        assert_eq!(envelope.message, message);
    }
}

#[test]
fn sandboxes_page_continues_after_a_budget_cut() {
    let created_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let last_id = SandboxId::new();
    let rows = |has_next| {
        vec![
            public_sandbox_row(created_at, SandboxId::new()),
            PublicSandboxRow {
                has_next,
                ..public_sandbox_row(created_at - time::Duration::seconds(1), last_id)
            },
        ]
    };

    let cut = sandboxes_page(rows(true), 100).unwrap();
    assert_eq!(cut.data.len(), 2);
    let cursor = cut.next_cursor.expect("a cut page continues");
    assert_eq!(
        parse_sandbox_cursor(&decode_cursor(CursorKind::Sandbox, cursor.as_str()).unwrap())
            .unwrap(),
        (created_at - time::Duration::seconds(1), last_id)
    );
    assert!(
        sandboxes_page(rows(false), 100)
            .unwrap()
            .next_cursor
            .is_none()
    );
}

/// Inserts a stopped sandbox with a single metadata string of
/// `metadata_bytes` bytes, as one stored before the input limits could be:
/// the create verb stores metadata of any size, and the limits apply before
/// it. The sandbox is created on a Direct node and then stopped, which keeps
/// its node. Its `created_at` is then set to `created_at`, so the list order
/// is the fixture's and not the database clock's.
async fn insert_legacy_sandbox(
    pool: &PgPool,
    created_at: OffsetDateTime,
    metadata_bytes: usize,
    env: std::collections::BTreeMap<String, String>,
) -> TestDbResult<SandboxId> {
    let mut seed = SandboxSeed::new("space");
    seed.metadata = [(
        "legacy".to_string(),
        pplx_space_sandbox_store::SandboxMetadataValue::String("m".repeat(metadata_bytes)),
    )]
    .into();
    seed.env = env;
    let id = seed.insert(pool).await?;
    let node = register_direct_node(pool).await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        id,
        "started",
        "on_node",
        Some(node),
        true,
        None,
    )
    .await?
    {
        return Err(format!("sandbox {id}: the create's finalize was refused").into());
    }
    pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
    )
    .await?
    .then_some(())
    .ok_or("the stop is stamped")?;
    set_created_at(pool, id, created_at).await?;
    Ok(id)
}

/// Set `id`'s `created_at` to the fixture's `created_at`, so a list's order
/// is the fixture's and not the database clock's.
async fn set_created_at(
    pool: &PgPool,
    id: SandboxId,
    created_at: OffsetDateTime,
) -> TestDbResult<()> {
    pplx_space_sandbox_test_fixtures::aged::created_at(pool, id, created_at).await?;
    Ok(())
}

/// Rows stored before the metadata limits still page within the byte
/// budget: Postgres returns no more than the budget (or one oversized row),
/// and following the cursor visits every row once.
#[tokio::test]
async fn sandbox_list_query_bounds_the_bytes_it_returns() -> TestDbResult<()> {
    const BUDGET: i64 = TEST_SANDBOX_LIST_PAGE_BYTES;
    // An eighth of the budget, as 1 MiB is of the production one.
    const UNIT: usize = BUDGET as usize / 8;
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let newest = OffsetDateTime::from_unix_timestamp(1_800_000_000)?;
    // Newest first: one row over the whole budget, twelve one-unit rows, then
    // three small ones, a second apart.
    let sizes = std::iter::once(9 * UNIT)
        .chain(std::iter::repeat_n(UNIT, 12))
        .chain(std::iter::repeat_n(16, 3));
    let mut expected = Vec::new();
    for (offset, size) in sizes.enumerate() {
        let created_at = newest - time::Duration::seconds(offset as i64);
        expected.push(insert_legacy_sandbox(&db.pool, created_at, size, Default::default()).await?);
    }

    let mut pages = Vec::new();
    let mut cursor = None;
    loop {
        let rows = fetch_sandboxes_page(
            &Db::from(db.pool.clone()),
            org_id,
            None,
            cursor,
            MAX_SANDBOX_LIST_LIMIT,
            BUDGET,
        )
        .await?;
        let metadata_bytes = rows
            .iter()
            .map(|row| serde_json::to_vec(&row.metadata).unwrap().len())
            .sum::<usize>();
        if rows.len() > 1 {
            assert!(metadata_bytes <= BUDGET as usize, "{metadata_bytes}");
        }
        let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
        let page = sandboxes_page(rows, MAX_SANDBOX_LIST_LIMIT).unwrap();
        pages.push(ids);
        let Some(next) = page.next_cursor else {
            break;
        };
        cursor = Some(
            parse_sandbox_cursor(&decode_cursor(CursorKind::Sandbox, next.as_str()).unwrap())
                .unwrap(),
        );
    }

    // The oversized row comes back alone; one-unit rows fit seven to a page.
    assert_eq!(
        pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 7, 8]
    );
    assert_eq!(pages.concat(), expected);

    // Within the budget, the walk stops at the limit's lookahead row.
    let after_oversized = Some((newest, expected[0]));
    let rows = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        org_id,
        None,
        after_oversized,
        2,
        BUDGET,
    )
    .await?;
    assert_eq!(
        rows.iter().map(|row| row.id).collect::<Vec<_>>(),
        expected[1..4]
    );
    Ok(())
}

/// The public sandbox has no env, so env bytes do not count toward a native
/// page's budget.
#[tokio::test]
async fn sandbox_list_budget_ignores_env() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let newest = OffsetDateTime::from_unix_timestamp(1_800_000_000)?;
    // Newest first, a second apart.
    let mut expected = Vec::new();
    for offset in 0..3 {
        // Were env counted, the three would pass the budget.
        let env = [(
            "LARGE".to_string(),
            "e".repeat(3 * TEST_SANDBOX_LIST_PAGE_BYTES as usize / 8),
        )]
        .into();
        let created_at = newest - time::Duration::seconds(offset);
        expected.push(insert_legacy_sandbox(&db.pool, created_at, 16, env).await?);
    }

    let rows = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        None,
        None,
        MAX_SANDBOX_LIST_LIMIT,
        TEST_SANDBOX_LIST_PAGE_BYTES,
    )
    .await?;
    assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), expected);
    let page = sandboxes_page(rows, MAX_SANDBOX_LIST_LIMIT).unwrap();
    assert!(page.next_cursor.is_none());
    Ok(())
}

/// A native create is admitted once, for the ID it records.
#[tokio::test]
async fn native_create_is_admitted_for_the_sandbox_it_records() -> TestDbResult<()> {
    use crate::controllers::sandbox::lifecycle::user_admission::{
        UserLifecycleRequest, recorded::admitted,
    };
    let db = pg_test_db().await?;
    let created = create_native_sandbox_operation(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
        &IdempotencyKey::parse("native-create-admission")?,
        create_request_with_auto_lifecycle(None),
        None,
        pplx_space_tenant::Tenant::Unset,
        None,
        None,
        None,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .await
    .expect("native create should be admitted");

    assert_eq!(
        admitted(created.sandbox_id.into()),
        [UserLifecycleRequest::Create]
    );
    Ok(())
}

#[tokio::test]
async fn native_create_rejects_egress_forward_rules() {
    let mut request = create_request_with_auto_lifecycle(None);
    request.network_policy = Some(crate::test_support::policy_with_egress_forward_rule());
    let (status, envelope) =
        error_envelope(prepare_native_create_request(request).unwrap_err()).await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        envelope.message,
        crate::controllers::EGRESS_FORWARD_RULES_NOT_SUPPORTED
    );
}

#[test]
fn native_create_accepts_explicit_empty_forward_rules() {
    let request: CreateSandboxRequest = serde_json::from_value(serde_json::json!({
        "template": "seed:latest",
        "network_policy": {
            "version": "v1",
            "egress": {"default_action": "deny", "forward_rules": []}
        }
    }))
    .unwrap();
    prepare_native_create_request(request).unwrap();
}

#[tokio::test]
async fn native_update_rejects_egress_forward_rules() {
    let request = UpdateSandboxRequest {
        metadata: None,
        resources: None,
        network_policy: Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set {
            policy: crate::test_support::policy_with_egress_forward_rule(),
        }),
        auto_lifecycle: None,
    };
    let (status, envelope) = error_envelope(validate_update_request(&request).unwrap_err()).await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        envelope.message,
        crate::controllers::EGRESS_FORWARD_RULES_NOT_SUPPORTED
    );
}

#[tokio::test]
async fn native_create_and_update_accept_two_label_wildcard_when_flag_is_on() -> TestDbResult<()> {
    Box::pin(async {
        if !pplx_space_test_env::enter_test_process(&[(
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
            Some(std::ffi::OsStr::new("true")),
        )]) {
            return Ok(());
        }
        let db = pg_test_db().await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let node_id = register_direct_node(&db.pool).await?;
        let sandbox_id = PublicSandboxId::from(
            SandboxSeed::new("space")
                .insert_started(&db.pool, node_id, true)
                .await?,
        );
        let org_id = OrgId::from_uuid(SEED_ORG_ID);
        let actor_id = UserId::from_uuid(SEED_USER_ID);
        let policy = crate::test_support::policy_with_two_label_wildcard_domain();

        let mut create = create_request_with_auto_lifecycle(None);
        create.network_policy = Some(policy.clone());
        let create_key = IdempotencyKey::parse("two-label-create-flag-on")?;
        create_native_sandbox_operation(
            &state.pool,
            org_id,
            actor_id,
            &create_key,
            create,
            None,
            pplx_space_tenant::Tenant::Unset,
            None,
            None,
            None,
            state.sandbox_resource_limits,
        )
        .await
        .expect("create should accept *.*. when flag is on");

        let org = pplx_space_accounts_store::organizations::get_organization(&state.pool, org_id)
            .await?
            .expect("seed org");
        let actor = pplx_space_accounts_store::users::get_user(&state.pool, actor_id)
            .await?
            .expect("seed user");
        let mut headers = HeaderMap::new();
        headers.insert(
            IDEMPOTENCY_KEY_HEADER,
            "two-label-update-flag-on".parse().unwrap(),
        );
        let (status, _) = update_sandbox(
            State(state),
            Extension(AuthOrg(org)),
            Extension(AuthUser(actor)),
            headers,
            Path(sandbox_id.to_string()),
            pplx_space_public_api_http::PublicJson(UpdateSandboxRequest {
                metadata: None,
                resources: None,
                network_policy: Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set {
                    policy,
                }),
                auto_lifecycle: None,
            }),
        )
        .await
        .expect("update should accept *.*. when flag is on");
        assert_eq!(status, StatusCode::ACCEPTED);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn native_create_and_update_replay_recorded_two_label_wildcard_when_flag_is_off()
-> TestDbResult<()> {
    Box::pin(async {
        if !pplx_space_test_env::enter_test_process(&[(
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
            None,
        )]) {
            return Ok(());
        }
        use pplx_space_public_api::PublicErrorCode;

        let db = pg_test_db().await?;
        let state = AppState::from_pool(db.pool.clone()).await?;
        let node_id = register_direct_node(&db.pool).await?;
        let sandbox_id = PublicSandboxId::from(
            SandboxSeed::new("space")
                .insert_started(&db.pool, node_id, true)
                .await?,
        );
        let org_id = OrgId::from_uuid(SEED_ORG_ID);
        let actor_id = UserId::from_uuid(SEED_USER_ID);
        let store = PublicOperationStore::new(state.pool.clone());
        let policy = crate::test_support::policy_with_two_label_wildcard_domain();

        let mut create_req = create_request_with_auto_lifecycle(None);
        create_req.network_policy = Some(policy.clone());
        let create_fp = request_fingerprint(&create_req).expect("create fingerprint");
        let create_target = PublicSandboxId::from(SandboxId::new());
        let create_target_str = create_target.to_string();
        let create_key = IdempotencyKey::parse("two-label-create-replay")?;
        let recorded_create = match store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: Some(actor_id),
                api_product: ApiProduct::Native,
                kind: OperationKind::CreateSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&create_target_str),
                payload_json: serde_json::json!({}),
                idempotency: Some(CreatePublicOperationIdempotency {
                    method: HttpOperationMethod::Post,
                    path_template: OperationPathTemplate::new(CREATE_SANDBOX_PATH_TEMPLATE),
                    key: &create_key,
                    request_fingerprint: &create_fp,
                }),
                traceparent: None,
            })
            .await?
        {
            CreatePublicOperationResult::Created(op_id) => op_id,
            other => panic!("expected recorded create op, got {other:?}"),
        };

        let update_req = UpdateSandboxRequest {
            metadata: None,
            resources: None,
            network_policy: Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set {
                policy: policy.clone(),
            }),
            auto_lifecycle: None,
        };
        let update_fp = update_request_fingerprint(sandbox_id, &update_req).expect("update fp");
        let sandbox_id_str = sandbox_id.to_string();
        let update_key = IdempotencyKey::parse("two-label-update-replay")?;
        let recorded_update = match store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: Some(actor_id),
                api_product: ApiProduct::Native,
                kind: OperationKind::UpdateSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&sandbox_id_str),
                payload_json: serde_json::json!({}),
                idempotency: Some(CreatePublicOperationIdempotency {
                    method: HttpOperationMethod::Patch,
                    path_template: OperationPathTemplate::new(UPDATE_SANDBOX_PATH_TEMPLATE),
                    key: &update_key,
                    request_fingerprint: &update_fp,
                }),
                traceparent: None,
            })
            .await?
        {
            CreatePublicOperationResult::Created(op_id) => op_id,
            other => panic!("expected recorded update op, got {other:?}"),
        };

        // Exact retry of recorded create replays the recorded operation even with flag off.
        let create_replay = create_native_sandbox_operation(
            &state.pool,
            org_id,
            actor_id,
            &create_key,
            create_req.clone(),
            None,
            pplx_space_tenant::Tenant::Unset,
            None,
            None,
            None,
            state.sandbox_resource_limits,
        )
        .await
        .expect("recorded create should replay when flag is off");
        assert_eq!(create_replay.operation_id, recorded_create);
        assert_eq!(create_replay.sandbox_id, create_target);

        // Same key with a different body still returns 409 conflict.
        let mut conflicting_create = create_req.clone();
        conflicting_create.resources = Some(memory_resources(1024));
        let (status, envelope) = error_envelope(
            create_native_sandbox_operation(
                &state.pool,
                org_id,
                actor_id,
                &create_key,
                conflicting_create,
                None,
                pplx_space_tenant::Tenant::Unset,
                None,
                None,
                None,
                state.sandbox_resource_limits,
            )
            .await
            .unwrap_err(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(envelope.code, PublicErrorCode::IdempotencyConflict);

        // New create key is refused with 400 and records no operation.
        let new_create_key = IdempotencyKey::parse("two-label-create-new")?;
        let (status, envelope) = error_envelope(
            create_native_sandbox_operation(
                &state.pool,
                org_id,
                actor_id,
                &new_create_key,
                create_req,
                None,
                pplx_space_tenant::Tenant::Unset,
                None,
                None,
                None,
                state.sandbox_resource_limits,
            )
            .await
            .unwrap_err(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            envelope.message,
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
        );

        let org = pplx_space_accounts_store::organizations::get_organization(&state.pool, org_id)
            .await?
            .expect("seed org");
        let actor = pplx_space_accounts_store::users::get_user(&state.pool, actor_id)
            .await?
            .expect("seed user");
        let call_update = |key: &str, req: UpdateSandboxRequest| {
            let state = state.clone();
            let org = org.clone();
            let actor = actor.clone();
            let mut headers = HeaderMap::new();
            headers.insert(IDEMPOTENCY_KEY_HEADER, key.parse().unwrap());
            async move {
                update_sandbox(
                    State(state),
                    Extension(AuthOrg(org)),
                    Extension(AuthUser(actor)),
                    headers,
                    Path(sandbox_id.to_string()),
                    pplx_space_public_api_http::PublicJson(req),
                )
                .await
            }
        };

        // Exact retry of recorded update replays the recorded operation even with flag off.
        let (status, Json(update_replay)) =
            call_update("two-label-update-replay", update_req.clone())
                .await
                .expect("recorded update should replay when flag is off");
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(update_replay.operation_id, recorded_update);
        assert_eq!(update_replay.sandbox_id, sandbox_id);

        // Same key with a different body still returns 409 conflict.
        let conflicting_update = UpdateSandboxRequest {
            resources: Some(memory_resources(1024)),
            ..update_req.clone()
        };
        let (status, envelope) = error_envelope(
            call_update("two-label-update-replay", conflicting_update)
                .await
                .unwrap_err(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(envelope.code, PublicErrorCode::IdempotencyConflict);

        // New update key is refused with 400 and records no operation.
        let (status, envelope) = error_envelope(
            call_update("two-label-update-new", update_req)
                .await
                .unwrap_err(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            envelope.message,
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
        );

        let recorded = operations::list_admin(
            &db.pool,
            operations::AdminOperationFilter {
                org_id: Some(org_id),
                state: None,
                kind: None,
                target_type: None,
                target_ids: None,
                limit: i64::MAX,
            },
        )
        .await?;
        assert_eq!(
            recorded.len(),
            2,
            "refused new requests must not record operations"
        );
        Ok(())
    })
    .await
}
