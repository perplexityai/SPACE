use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    http::{Error as HttpError, HeaderMap, Method, Request, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use base64::Engine;
#[cfg(feature = "kubernetes")]
use k8s_openapi::api::core::v1::{Pod, PodIP, PodStatus};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDb, pg_test_db};
use pplx_space_node_api_sim::{SimWorkerHarness, state::status};
use pplx_space_sandbox_store::{SandboxMetadataValue, StoredSandboxLifecycle};
use pplx_space_sql_locator::sql;
use rstest::{fixture, rstest};
use serde::Deserialize;
use serde_json::json;
use sqlx::{PgPool, postgres::PgPoolOptions};
use time::OffsetDateTime;
#[cfg(feature = "kubernetes")]
use tokio::task::JoinHandle;
use tower::util::ServiceExt;
use tracing_subscriber::{Layer, layer::Context, prelude::*};
use uuid::Uuid;

use pplx_space_accounts::SandboxOwnerSource;
use pplx_space_auto_lifecycle::{
    AutoLifecycleIdleAction, AutoLifecyclePolicy, AutoLifecycleRuntimeState,
};
use pplx_space_ecw_credential::EcwCredentialKeyring;
use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxLifecycle;
#[cfg(feature = "kubernetes")]
use pplx_space_sandbox_pod::{
    SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION, SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION,
};
#[cfg(feature = "kubernetes")]
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_template_model::{DEFAULT_TEMPLATE_TAG, TemplateVisibility};

use super::{
    ConnectTouchRecovery, ECW_DEFAULT_CREATE_TIMEOUT_SECS, ECW_DEFAULT_TEMPLATE_ID,
    ECW_RESPONSE_DEFAULT_TIMEOUT_SECS, ECW_SANDBOX_API_LOG_EVENT, EcwHostConfig,
    LiveKeepaliveTouchOutcome, build_detail_sandbox, build_metadata_filter_jsonb,
    build_sandbox_response, can_retry_unreachable_connect_touch, classify_touch,
    connect_touch_recovery, decode_list_cursor, dedicated_host_router_with_ecw_hosts,
    e2b_api_routes, e2b_auto_lifecycle_policy, e2b_lifecycle_config_from_policy,
    e2b_native_pause_action, e2b_native_resume_action, e2b_policy_for_refresh,
    e2b_policy_for_resume_update, ecw_template_selector_metric_labels, encode_list_cursor,
    file_upload_capability_org, file_upload_signing_secret, mint_file_upload_query,
    parse_metadata_query, parse_state_filter, path_root_router_with_ecw_hosts, request_client_id,
    sandbox_metadata, sandbox_template_id, should_ensure_usable_pod_on_connect,
    should_touch_on_connect, should_wake_on_connect, teardown_lifecycle_connect_error,
    terminal_sandbox_error, translate_create_request, translate_sandbox_state,
    validate_connect_request, validate_list_query, validate_pause_request,
    validate_refresh_request, validate_resume_request,
};
use crate::{
    controllers::sandbox::AutoLifecycleTouchOutcome,
    e2b::{
        E2bJson, E2bQuery,
        schema::{
            ConnectSandboxRequestE2b, CreateSandboxRequestE2b, SandboxListQueryE2b,
            SandboxPauseRequestE2b, SandboxRefreshRequestE2b, SandboxResumeRequestE2b,
            SandboxStateE2b, StringMap,
        },
    },
    middleware::auth::{AuthEcwActor, AuthOrg},
    models::{
        Organization, Sandbox, SandboxNetworkPolicyPatch, SandboxResponse, SandboxStateInput,
    },
    routes::AppState,
};

use crate::metrics::sandbox::api::{TemplateSelectorKind, TemplateTagShape};

const TEST_ECW_API_HOST: &str = "api.e2b.example.test";
const TEST_ECW_HOST: &str = "e2b.example.test";
const TEST_ECW_ALIAS_API_HOST: &str = "api.e2b.staging.example.test";
const TEST_ECW_ALIAS_HOST: &str = "e2b.staging.example.test";
const TEMPLATE_ALIAS_API_KEY: &str = "e2b_0123456789abcdef0123456789abcdef01234567";
const CUSTOM_ALIAS: &str = "custom-runtime__0123456789ab";
const TEST_ECW_CREDENTIAL_KEY: &[u8] = b"space-api-ecw-credential-test-key";
const OTHER_ORG_ID: Uuid = Uuid::from_u128(2);
use pplx_space_test_env::TestResult;

#[cfg(feature = "kubernetes")]
const CONNECT_SUSPEND_RACE_POD_NAME: &str = "space-sbx-connect-suspend-race-g1";

fn test_ecw_credential_keyring() -> EcwCredentialKeyring {
    EcwCredentialKeyring::from_current_key_for_test(TEST_ECW_CREDENTIAL_KEY)
}

#[cfg(feature = "kubernetes")]
const EMPTY_CONNECT: ConnectRouteRequestShape = ConnectRouteRequestShape {
    label: "empty body",
    body: None,
};

fn configure_test_ecw_credential_keyring(state: &mut AppState) {
    state.ecw_credential_keyring = Arc::new(test_ecw_credential_keyring());
}

async fn test_state() -> AppState {
    // Port 1 is closed, so this never reaches a Postgres the host happens to
    // serve. A route that reaches the database should fail at once, not wait
    // out sqlx's 30 s default acquire timeout.
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(100))
        .connect_lazy("postgresql://127.0.0.1:1/unused")
        .unwrap();

    AppState::from_pool(pool).await.unwrap()
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct SdkTemplateAliasResponse {
    #[serde(rename = "templateID")]
    template_id: String,
    public: bool,
}

#[derive(Debug, Clone, Copy)]
enum TemplateAliasOwner {
    Caller,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TemplateAliasRelease {
    Latest,
    Untagged,
    Missing,
}

struct TemplateAliasClient {
    app: Router,
}

impl TemplateAliasClient {
    async fn get(&self, alias: &str) -> TestResult<Response> {
        let request = Request::builder()
            .uri(format!("/templates/aliases/{alias}"))
            .header(header::HOST, TEST_ECW_API_HOST)
            .header("x-api-key", TEMPLATE_ALIAS_API_KEY)
            .body(Body::empty())?;
        Ok(self.app.clone().oneshot(request).await?)
    }
}

struct TemplateAliasFixture {
    client: TemplateAliasClient,
    organization: Organization,
    pool: PgPool,
    _db: TestDb,
}

impl TemplateAliasFixture {
    async fn insert_alias(
        &self,
        alias: &str,
        owner: TemplateAliasOwner,
        visibility: TemplateVisibility,
        desired_state: &str,
        release: TemplateAliasRelease,
    ) -> TestResult {
        self.insert_template(alias, owner, visibility, desired_state)
            .await?;
        if release == TemplateAliasRelease::Missing {
            return Ok(());
        }

        let release_id = insert_release(
            &self.pool,
            alias,
            &format!("sha256:{:064x}", Uuid::now_v7().as_u128()),
            Some(self.owner_org_id(owner)),
        )
        .await?;
        if release == TemplateAliasRelease::Latest {
            insert_tag(&self.pool, release_id, alias, DEFAULT_TEMPLATE_TAG).await?;
        }
        Ok(())
    }

    async fn insert_template(
        &self,
        alias: &str,
        owner: TemplateAliasOwner,
        visibility: TemplateVisibility,
        desired_state: &str,
    ) -> TestResult {
        insert_template(
            &self.pool,
            alias,
            Some(self.owner_org_id(owner)),
            visibility,
            desired_state.parse()?,
        )
        .await
    }

    fn owner_org_id(&self, owner: TemplateAliasOwner) -> OrgId {
        match owner {
            TemplateAliasOwner::Caller => self.organization.id,
            TemplateAliasOwner::Other => OrgId::from_uuid(OTHER_ORG_ID),
        }
    }
}

#[fixture]
async fn template_alias_fixture() -> TestResult<TemplateAliasFixture> {
    let db = pg_test_db().await?;
    let organization = seed_organization(&db.pool).await?;
    create_creatorless_ecw_api_key(&db.pool, organization.id, TEMPLATE_ALIAS_API_KEY).await?;

    let state = AppState::from_pool(db.pool.clone()).await?;
    let app =
        path_root_router_with_ecw_hosts(state.clone(), test_ecw_host_config()).with_state(state);

    Ok(TemplateAliasFixture {
        client: TemplateAliasClient { app },
        organization,
        pool: db.pool.clone(),
        _db: db,
    })
}

/// An ECW key for `key` in `org_id` whose creator is gone: created by a user
/// who was then deleted, which clears the key's creator.
async fn create_creatorless_ecw_api_key(pool: &PgPool, org_id: OrgId, key: &str) -> TestResult {
    use pplx_space_accounts_store::{ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users};

    let creator = UserId::new();
    users::create_user(
        pool,
        NewUser {
            id: creator,
            email: format!("key-creator-{creator}@example.com"),
            password_hash: "x".to_string(),
            display_name: "Key Creator".to_string(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    api_keys::create_api_key(
        pool,
        CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id,
            name: "template-alias-test",
            key_hash: &crate::auth::hash_token(key),
            created_by: creator,
            allowed_surfaces: &[ApiSurface::Ecw],
        },
    )
    .await?;
    users::delete_user(pool, creator)
        .await?
        .then_some(())
        .ok_or("the key's creator is deleted")?;
    Ok(())
}

#[cfg(feature = "kubernetes")]
struct KubernetesAppStateFixture {
    state: AppState,
    substrate: crate::controllers::substrate::Substrate,
    pool: PgPool,
    worker_node_id: NodeId,
    worker: SimWorkerHarness,
    pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    _db: TestDb,
}

#[cfg(feature = "kubernetes")]
struct MissingRecoveryAppStateFixture {
    state: AppState,
    pool: PgPool,
    _pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    _db: TestDb,
}

#[cfg(feature = "kubernetes")]
struct ConnectSuspendRaceFixture {
    app: axum::Router,
    sandbox_id: SandboxId,
    artifact_id: Uuid,
    snapshot_id: SnapshotId,
    storage_uri: &'static str,
    /// The restore source node the redrive's pod create names, if any.
    source_node_name: Option<String>,
    app_state: KubernetesAppStateFixture,
}

#[cfg(feature = "kubernetes")]
struct MissingPodSuspendFixture {
    app: axum::Router,
    sandbox_id: SandboxId,
    current_snapshot_id: SnapshotId,
    current_artifact_id: Uuid,
    storage_uri: &'static str,
    app_state: KubernetesAppStateFixture,
}

#[cfg(feature = "kubernetes")]
#[derive(Clone, Copy, Debug)]
enum MissingPodSuspendMarker {
    BeforeLifecycle,
    Markerless,
    BetweenLifecycleAndActivity,
}

/// Whether the connect/suspend race's pod has its node recorded.
#[cfg(feature = "kubernetes")]
#[derive(Clone, Copy, Debug)]
enum ConnectSuspendRaceNode {
    Resident,
    Lost,
    /// An older capture doesn't fence this execution's recovery claim.
    PriorCapture,
    /// On the execution and on the row, as the pod-placement path records it,
    /// so the redrive restores from that node and the storage URI.
    Recorded,
    /// Nowhere, so the redrive restores from the storage URI alone.
    Unrecorded,
}

#[cfg(feature = "kubernetes")]
struct InFlightConnectSuspendRaceFixture {
    race: ConnectSuspendRaceFixture,
    requests: Vec<JoinHandle<Response>>,
}

/// The address of the pod [`build_kubernetes_app_state_fixture`]'s apiserver
/// already holds at [`CONNECT_SUSPEND_RACE_POD_NAME`], if any.
#[cfg(feature = "kubernetes")]
#[derive(Clone, Copy, Debug)]
enum ExistingPod {
    None,
    /// At an address nothing answers on, so only a pod the substrate creates
    /// is reached.
    Unreachable,
    /// At the simulated worker's address, so its execution is woken in place.
    AtWorker,
}

#[cfg(feature = "kubernetes")]
async fn build_kubernetes_app_state_fixture(
    existing_pod: ExistingPod,
) -> TestResult<KubernetesAppStateFixture> {
    let db = pg_test_db().await?;
    let pool = db.pool.clone();
    let worker_node_id = NodeId::new();
    // The worker answers on the sandbox pod's proxy port.
    let worker = SimWorkerHarness::builder(worker_node_id.to_string())
        .with_internal_api()
        .as_sandbox_pod()
        .start()
        .await?;
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let existing_pod_ip = match existing_pod {
        ExistingPod::None => None,
        ExistingPod::Unreachable => Some("127.0.0.2"),
        ExistingPod::AtWorker => Some("127.0.0.1"),
    };
    let initial_pod = existing_pod_ip.map(|pod_ip| Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(CONNECT_SUSPEND_RACE_POD_NAME.to_string()),
            namespace: Some("space".to_string()),
            uid: Some(format!("{CONNECT_SUSPEND_RACE_POD_NAME}-uid")),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some(pod_ip.to_string()),
            pod_ips: Some(vec![PodIP {
                ip: pod_ip.to_string(),
            }]),
            ..Default::default()
        }),
        ..Default::default()
    });
    let client = match existing_pod {
        ExistingPod::None => {
            crate::controllers::substrate::kubernetes::test_fixtures::running_pod_kubernetes_client(
                Arc::clone(&pod_creates),
                "127.0.0.1",
            )
        }
        ExistingPod::Unreachable => {
            crate::controllers::substrate::kubernetes::test_fixtures::existing_then_created_running_pod_kubernetes_client(
                Arc::clone(&pod_creates),
                CONNECT_SUSPEND_RACE_POD_NAME,
            )
        }
        ExistingPod::AtWorker => {
            crate::controllers::substrate::kubernetes::test_fixtures::running_pod_kubernetes_client_with_create_barrier(
                Arc::clone(&pod_creates),
                "127.0.0.1",
                None,
                false,
                initial_pod.as_ref().map(serde_json::to_value).transpose()?,
            )
        }
    };
    let mut pods: Vec<_> = initial_pod.into_iter().collect();
    if matches!(existing_pod, ExistingPod::AtWorker) {
        let mut api =
            crate::controllers::substrate::kubernetes::test_fixtures::node_api_pod_on_node(
                "worker-api",
                &format!("node-{worker_node_id}"),
            );
        api.metadata.annotations = Some(std::collections::BTreeMap::from([(
            "space.pplx.net/node-api-port".to_owned(),
            worker.port().to_string(),
        )]));
        api.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_owned());
        pods.push(api);
    }
    let kubernetes =
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_client_proxy_port_and_pods(
            pool.clone(),
            client,
            worker.port(),
            pods,
        );
    let substrate = crate::controllers::substrate::Substrate::from_kubernetes(kubernetes);
    let mut state = AppState::from_pool(pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    state.sandbox_controller =
        crate::controllers::sandbox::SandboxController::new(substrate.clone());
    state.template_controller =
        crate::controllers::template::TemplateController::new(substrate.clone(), pool.clone());

    Ok(KubernetesAppStateFixture {
        state,
        substrate,
        pool,
        worker_node_id,
        worker,
        pod_creates,
        _db: db,
    })
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn kubernetes_app_state_fixture() -> TestResult<KubernetesAppStateFixture> {
    build_kubernetes_app_state_fixture(ExistingPod::Unreachable).await
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn missing_pod_kubernetes_app_state_fixture() -> TestResult<KubernetesAppStateFixture> {
    build_kubernetes_app_state_fixture(ExistingPod::None).await
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn missing_recovery_app_state_fixture() -> TestResult<MissingRecoveryAppStateFixture> {
    let db = pg_test_db().await?;
    let pool = db.pool.clone();
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let kubernetes =
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client(
            pool.clone(),
            crate::controllers::substrate::kubernetes::test_fixtures::mock_kubernetes_client(
                Arc::clone(&pod_creates),
            ),
        );
    let substrate = crate::controllers::substrate::Substrate::from_kubernetes(kubernetes);
    let mut state = AppState::from_pool(pool.clone()).await?;
    state.sandbox_controller =
        crate::controllers::sandbox::SandboxController::new(substrate.clone());
    state.template_controller =
        crate::controllers::template::TemplateController::new(substrate, pool.clone());

    Ok(MissingRecoveryAppStateFixture {
        state,
        pool,
        _pod_creates: pod_creates,
        _db: db,
    })
}

#[cfg(feature = "kubernetes")]
struct MissingFailedRecoveryFixture {
    app: axum::Router,
    sandbox_id: SandboxId,
    pool: PgPool,
    _app_state: MissingRecoveryAppStateFixture,
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn missing_failed_recovery_fixture(
    #[future] missing_recovery_app_state_fixture: TestResult<MissingRecoveryAppStateFixture>,
) -> TestResult<MissingFailedRecoveryFixture> {
    let fixture = missing_recovery_app_state_fixture.await?;
    let sandbox_id = SandboxId::new();
    SandboxSeed {
        managed_by: "k8s",
        ..SandboxSeed::new(sandbox_id)
    }
    .adopt_pooled(&fixture.pool, None)
    .await?;
    set_suspend_artifact(&fixture.pool, sandbox_id, Some(Uuid::now_v7())).await?;
    // Generation 1 never got a pod before it was forgotten.
    track_execution(
        &fixture.pool,
        sandbox_id,
        1,
        "space-sbx-missing-g1",
        (None, None),
        None,
    )
    .await?;
    pplx_space_sandbox_store::k8s_executions::retire::finish_active(
        &fixture.pool,
        sandbox_id,
        "forgotten",
    )
    .await?
    .then_some(())
    .ok_or("generation 1 is active")?;
    // Generation 2 ran on a pod whose started recovery then failed.
    track_execution(
        &fixture.pool,
        sandbox_id,
        2,
        "space-sbx-missing-g2",
        (Some("stale-pod-uid"), Some("10.90.0.17")),
        Some("stale-node"),
    )
    .await?;
    pplx_space_sandbox_store::k8s_executions::started_recovery::claim(
        &fixture.pool,
        sandbox_id,
        2,
        false,
        0,
    )
    .await?
    .ok_or("the started recovery claims generation 2")?;
    if pplx_space_sandbox_store::k8s_executions::started_recovery::complete(
        &fixture.pool,
        sandbox_id,
        2,
        "recovery_failed",
        "recovering",
    )
    .await?
        != 1
    {
        return Err("the started recovery of generation 2 did not fail".into());
    }
    let org = seed_organization(&fixture.pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(fixture.state.clone());

    Ok(MissingFailedRecoveryFixture {
        app,
        sandbox_id,
        pool: fixture.pool.clone(),
        _app_state: fixture,
    })
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn missing_pod_suspend_fixture(
    #[default("ready")] snapshot_state: &'static str,
    #[default(None)] creating_client: Option<&'static str>,
    #[future] missing_pod_kubernetes_app_state_fixture: TestResult<KubernetesAppStateFixture>,
) -> TestResult<MissingPodSuspendFixture> {
    use pplx_space_snapshot_model::SnapshotState;

    let app_state = missing_pod_kubernetes_app_state_fixture.await?;
    let pool = &app_state.pool;
    let worker = app_state.worker_node_id;
    let sandbox_id = SandboxId::new();
    let old_artifact_id = Uuid::now_v7();
    let old_snapshot_id = SnapshotId::new();
    let current_artifact_id = Uuid::now_v7();
    let current_snapshot_id = SnapshotId::new();
    let storage_uri = "s3://space-test/suspend-snapshots/missing-pod?region=us-east-1";
    let pod_uid = "space-sbx-missing-suspend-g1-uid";
    insert_connect_route_ready_k8s_worker(pool, worker).await?;
    SandboxSeed {
        managed_by: "k8s",
        activating_client_id: creating_client
            .map(pplx_space_accounts::ClientId::parse)
            .transpose()?,
        ..SandboxSeed::new(sandbox_id)
    }
    .create(pool)
    .await?;
    start_sandbox(pool, sandbox_id, Some(worker)).await?;
    track_execution(
        pool,
        sandbox_id,
        1,
        "space-sbx-missing-suspend-g1",
        (Some(pod_uid), Some("127.0.0.2")),
        Some("stale-node"),
    )
    .await?;
    // An earlier suspend's artifact is still the marker, with its ready
    // snapshot.
    set_suspend_artifact(pool, sandbox_id, Some(old_artifact_id)).await?;
    insert_suspend_snapshot(
        pool,
        sandbox_id,
        old_snapshot_id,
        SnapshotState::Ready,
        (Some(worker), old_artifact_id),
        None,
        "s3://space-test/suspend-snapshots/old?region=us-east-1",
    )
    .await?;
    // This suspend claims the running pod and uploads the current artifact.
    pplx_space_sandbox_store::suspend::claim(
        pool,
        sandbox_id,
        pplx_space_sandbox_model::ExecutionGeneration::new(1)?,
        &pplx_space_k8s_ids::PodUid::parse(pod_uid)?,
        SandboxLifecycle::Started,
    )
    .await?
    .then_some(())
    .ok_or("the suspend claims the running pod")?;
    insert_suspend_snapshot(
        pool,
        sandbox_id,
        current_snapshot_id,
        snapshot_state.parse()?,
        (Some(worker), current_artifact_id),
        None,
        storage_uri,
    )
    .await?;
    // Time has passed since: the earlier snapshot predates the suspend's
    // lifecycle change, and the sandbox was used after it.
    pplx_space_sandbox_test_fixtures::aged::suspend_claimed_a_minute_ago_and_used_since(
        pool, sandbox_id,
    )
    .await?;
    pplx_space_snapshot_test_fixtures::aged::date_snapshot(
        pool,
        old_snapshot_id,
        pplx_space_snapshot_test_fixtures::DbTime::Ago(std::time::Duration::from_secs(2 * 60)),
    )
    .await?;
    let org = seed_organization(pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(app_state.state.clone());

    Ok(MissingPodSuspendFixture {
        app,
        sandbox_id,
        current_snapshot_id,
        current_artifact_id,
        storage_uri,
        app_state,
    })
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn connect_suspend_race_fixture(
    #[default(ConnectSuspendRaceNode::Recorded)] node: ConnectSuspendRaceNode,
) -> TestResult<ConnectSuspendRaceFixture> {
    let app_state = match node {
        ConnectSuspendRaceNode::Resident => {
            build_kubernetes_app_state_fixture(ExistingPod::AtWorker).await?
        }
        ConnectSuspendRaceNode::Lost => missing_pod_kubernetes_app_state_fixture().await?,
        _ => kubernetes_app_state_fixture().await?,
    };
    let pool = &app_state.pool;
    let worker = app_state.worker_node_id;
    let sandbox_id = SandboxId::new();
    let artifact_id = Uuid::now_v7();
    let snapshot_id = SnapshotId::new();
    let storage_uri = "s3://space-test/suspend-snapshots/connect-race?region=us-east-1";
    insert_connect_route_ready_k8s_worker(pool, worker).await?;
    SandboxSeed {
        managed_by: "k8s",
        ..SandboxSeed::new(sandbox_id)
    }
    .create(pool)
    .await?;
    let pod = (
        Some(format!("{CONNECT_SUSPEND_RACE_POD_NAME}-uid")),
        Some(if matches!(node, ConnectSuspendRaceNode::Resident) {
            "127.0.0.1"
        } else {
            "127.0.0.2"
        }),
    );
    if !matches!(node, ConnectSuspendRaceNode::Unrecorded) {
        track_execution(
            pool,
            sandbox_id,
            1,
            CONNECT_SUSPEND_RACE_POD_NAME,
            (pod.0.as_deref(), pod.1),
            Some(&format!("node-{worker}")),
        )
        .await?;
        // Kubernetes scheduled the pod on the worker. As the pod-placement
        // path does, the node is recorded on the execution (above) and then
        // on the row, as its active and target node; the target is what a
        // suspend's finalize keeps for the restore. The pod is placed before
        // the suspend upload below begins.
        pplx_space_sandbox_store::wake::record_pod_node_placement(
            &mut *pool.acquire().await?,
            sandbox_id,
            worker,
        )
        .await?;
    }
    if !matches!(node, ConnectSuspendRaceNode::PriorCapture) {
        start_sandbox(pool, sandbox_id, Some(worker)).await?;
    }
    if let ConnectSuspendRaceNode::Unrecorded = node {
        // The running pod's execution names no node, and the row's only node
        // is the active one the create's finalization set, which the suspend
        // finalize clears. So the redrive's restore has no source node and
        // goes on with the storage URI alone: the arm of
        // `KubernetesSubstrate::suspend_restore_plan` that refuses only when
        // both are missing (`crates/l40_api/substrate/kubernetes/src/pod_ops/restore.rs:260`).
        // No release leaves this row: every one records a pod's node on its
        // execution and row in one transaction (`persist_pod_node_placement`)
        // before it records the pod's IP. No other test of this race
        // restores without a source node.
        track_execution(
            pool,
            sandbox_id,
            1,
            CONNECT_SUSPEND_RACE_POD_NAME,
            (pod.0.as_deref(), pod.1),
            None,
        )
        .await?;
    }
    use ConnectSuspendRaceNode::{Lost, Recorded};
    let source =
        matches!(node, Recorded | Lost | ConnectSuspendRaceNode::Resident).then_some(worker);
    insert_suspend_snapshot(
        pool,
        sandbox_id,
        snapshot_id,
        pplx_space_snapshot_model::SnapshotState::Creating,
        (source, artifact_id),
        matches!(node, ConnectSuspendRaceNode::Resident)
            .then_some(pplx_space_sandbox_model::ExecutionGeneration::new(1)?),
        storage_uri,
    )
    .await?;
    if matches!(node, ConnectSuspendRaceNode::PriorCapture) {
        start_sandbox(pool, sandbox_id, Some(worker)).await?;
    }
    if !matches!(node, ConnectSuspendRaceNode::Resident) {
        set_suspend_artifact(pool, sandbox_id, Some(artifact_id)).await?;
    }
    insert_connect_route_observed_state(pool, sandbox_id, worker, "paused").await?;
    let org = seed_organization(&app_state.pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(app_state.state.clone());

    Ok(ConnectSuspendRaceFixture {
        app,
        sandbox_id,
        artifact_id,
        snapshot_id,
        storage_uri,
        source_node_name: match node {
            ConnectSuspendRaceNode::Unrecorded => None,
            _ => Some(format!("node-{worker}")),
        },
        app_state,
    })
}

#[cfg(feature = "kubernetes")]
async fn spawn_connect_request(
    fixture: &ConnectSuspendRaceFixture,
    prior_capture: bool,
) -> TestResult<JoinHandle<Response>> {
    let request = connect_route_request(
        fixture.sandbox_id,
        ConnectRouteRequestShape {
            label: "empty body",
            body: None,
        },
    )?;
    let app = fixture.app.clone();
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let request = tokio::spawn(super::FENCE_ENTERED.scope(entered.clone(), async move {
        app.oneshot(request)
            .await
            .expect("ECW test router is infallible")
    }));
    if !prior_capture {
        tokio::time::timeout(Duration::from_secs(3), entered.notified()).await?;
    }
    Ok(request)
}

#[cfg(feature = "kubernetes")]
#[fixture]
async fn in_flight_connect_suspend_race_fixture(
    #[default(1)] connection_count: usize,
    #[default(ConnectSuspendRaceNode::Recorded)] _node: ConnectSuspendRaceNode,
    #[future]
    #[with(_node)]
    connect_suspend_race_fixture: TestResult<ConnectSuspendRaceFixture>,
) -> TestResult<InFlightConnectSuspendRaceFixture> {
    let race = connect_suspend_race_fixture.await?;
    let prior_capture = matches!(_node, ConnectSuspendRaceNode::PriorCapture);
    let mut requests = Vec::with_capacity(connection_count);
    for _ in 0..connection_count {
        requests.push(spawn_connect_request(&race, prior_capture).await?);
    }
    if !prior_capture {
        let carrier = execution_generation(&race.app_state.pool, race.sandbox_id, 1).await?;
        assert!(carrier.active && carrier.state == "running");
        assert!(requests.iter().all(|request| !request.is_finished()));
        return Ok(InFlightConnectSuspendRaceFixture { race, requests });
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let state = execution_generation(&race.app_state.pool, race.sandbox_id, 1)
                .await?
                .state;
            if state == "recovering" {
                return TestResult::Ok(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;

    Ok(InFlightConnectSuspendRaceFixture { race, requests })
}

/// All-fields-unset `CreateSandboxRequestE2b` for tests to mutate. The type
/// deliberately has no `Default` derive (every field must be considered at
/// the wire boundary), so this is the one exhaustive literal call sites build
/// on via field assignment rather than struct-update syntax.
fn base_create_request() -> CreateSandboxRequestE2b {
    CreateSandboxRequestE2b {
        template_id: None,
        timeout: None,
        auto_pause: None,
        auto_resume: None,
        secure: None,
        allow_internet_access: None,
        network: None,
        metadata: StringMap::new(),
        env_vars: StringMap::new(),
        mcp: None,
        volume_mounts: Vec::new(),
        auto_pause_memory: None,
        iam: None,
    }
}

fn native_sandbox_response(id: SandboxId) -> SandboxResponse {
    let mut response = SandboxResponse {
        id,
        template: Some("seed".to_string()),
        ..Default::default()
    };
    response.set_state(SandboxStateInput::stored("started"));
    response
}

fn test_sandbox() -> Sandbox {
    Sandbox {
        id: SandboxId::new(),
        name: Some("session-123".to_string()),
        user_id: UserId::new(),
        user_email: None,
        org_id: OrgId::new(),
        owner_source: SandboxOwnerSource::Local,
        upstream_issuer: None,
        upstream_org_id: None,
        upstream_subject_id: None,
        managed_by: "space".to_string(),
        lifecycle: "creating".to_string(),
        placement: "unplaced".to_string(),
        active_node_id: None,
        active_node_name: None,
        active_node_role: None,
        active_node_address: None,
        active_node_managed_by: None,
        active_execution_generation: None,
        active_pod_uid: None,
        active_activation_attempt_id: None,
        ecw_credential_epoch: pplx_space_sandbox_model::EcwCredentialEpoch::new(1)
            .expect("credential epoch is valid"),
        target_node_id: None,
        placement_changed_at: None,
        template_id: None,
        content_hash: None,
        release_tags: Vec::new(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_max_operations_per_sec: 1_000,
        disk_io_max_bandwidth_mib_per_sec: 100,
        env: std::collections::BTreeMap::new(),
        metadata: std::collections::BTreeMap::new(),
        auto_lifecycle: AutoLifecyclePolicy::disabled(),
        auto_lifecycle_state: AutoLifecycleRuntimeState::default(),
        network_policy: Some(pplx_space_net_common::NetworkPolicyV1::default()),
        network_policy_generation: 1,
        template_network_policy: None,
        template_network_policy_generation: None,
        snapshots_enabled_desired: false,
        volume_encryption: false,
        command_ready_pending: false,
        next_auto_event_at: None,
        last_used_at: None,
        last_access_at: None,
        last_command_at: None,
        created_at: time::OffsetDateTime::now_utc(),
        updated_at: time::OffsetDateTime::now_utc(),
        activating_client_id: None,
    }
}

async fn assert_e2b_error_response(
    response: Response,
    status: StatusCode,
    code: i32,
    message: &str,
    label: &str,
) {
    assert_eq!(response.status(), status, "{label}");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(
        value,
        json!({
            "code": code,
            "message": message
        }),
        "{label}",
    );
}

async fn insert_failed_terminal_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Organization> {
    insert_connect_route_sandbox(pool, sandbox_id, "failed", "unplaced", None).await?;
    seed_organization(pool).await
}

/// The seed organization, read back as the auth layer reads it.
async fn seed_organization(pool: &PgPool) -> TestResult<Organization> {
    Ok(pplx_space_accounts_store::organizations::get_organization(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
    )
    .await?
    .ok_or("the seed organization exists")?)
}

/// The seed user.
async fn seed_user(pool: &PgPool) -> TestResult<crate::models::User> {
    user(pool, UserId::from_uuid(SEED_USER_ID)).await
}

async fn user(pool: &PgPool, user_id: UserId) -> TestResult<crate::models::User> {
    Ok(pplx_space_accounts_store::users::get_user(pool, user_id)
        .await?
        .ok_or("the user exists")?)
}

/// Insert a template row through `templates::insert_if_absent`, the verb
/// release registration uses, with registration's `deny_all()` policy; the
/// caller picks the owner, visibility and desired state.
async fn insert_template(
    pool: &PgPool,
    name: &str,
    org_id: Option<OrgId>,
    visibility: TemplateVisibility,
    desired_state: pplx_space_template_model::TemplateDesiredState,
) -> TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name,
            description: None,
            org_id,
            visibility,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::deny_all(),
            desired_state,
        },
    )
    .await?
    .ok_or("the template is new")?;
    Ok(())
}

/// Register a `fc` release of `template_name` with `hash`; its id.
async fn insert_release(
    pool: &PgPool,
    template_name: &str,
    hash: &str,
    org_id: Option<OrgId>,
) -> TestResult<Uuid> {
    Ok(
        pplx_space_template_release_store::registration::insert_release(
            &mut *pool.acquire().await?,
            template_name,
            "fc",
            hash,
            org_id,
            None,
        )
        .await?
        .ok_or("the release is new")?
        .id,
    )
}

async fn insert_tag(pool: &PgPool, release_id: Uuid, template_name: &str, tag: &str) -> TestResult {
    pplx_space_template_store::release_tags::insert_if_absent(
        pool,
        release_id,
        template_name,
        &tag.parse()?,
    )
    .await?
    .then_some(())
    .ok_or("the tag is new")?;
    Ok(())
}

/// The generic `seed` template with one `fc` release of `hash`, tagged
/// `latest`.
async fn seed_template(pool: &PgPool, hash: &str) -> TestResult {
    insert_template(
        pool,
        "seed",
        None,
        TemplateVisibility::Generic,
        pplx_space_template_model::TemplateDesiredState::Present,
    )
    .await?;
    let release_id = insert_release(pool, "seed", hash, None).await?;
    insert_tag(pool, release_id, "seed", "latest").await
}

/// `sandbox_id`'s execution of `generation`.
#[cfg(feature = "kubernetes")]
async fn execution_generation(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<pplx_space_sandbox_store::debug_reads::ExecutionRow> {
    Ok(
        pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.generation == generation)
            .ok_or("the execution is recorded")?,
    )
}

/// `sandbox_id`'s executions by generation: generation, active, state.
#[cfg(feature = "kubernetes")]
async fn execution_states(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Vec<(i64, bool, String)>> {
    let mut executions: Vec<_> =
        pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
            .await?
            .into_iter()
            .map(|execution| (execution.generation, execution.active, execution.state))
            .collect();
    executions.sort_by_key(|(generation, _, _)| *generation);
    Ok(executions)
}

/// `sandbox_id`'s row as the admin debug view reads it.
async fn sandbox_record(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::debug_reads::SandboxDebugRecord> {
    Ok(
        pplx_space_sandbox_store::debug_reads::record(pool, sandbox_id)
            .await?
            .ok_or("the sandbox is recorded")?,
    )
}

/// `sandbox_id`'s stored auto-lifecycle policy.
async fn stored_auto_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<AutoLifecyclePolicy> {
    Ok(
        pplx_space_sandbox_store::auto_lifecycle_policy(pool, sandbox_id)
            .await?
            .ok_or("the sandbox is recorded")?,
    )
}

/// Register `node_id` as a `space` worker at `127.0.0.1`.
async fn register_worker(pool: &PgPool, node_id: NodeId) -> TestResult {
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
    Ok(())
}

/// [`register_worker`], reachable as a Direct node at `endpoint`.
async fn register_direct_worker(pool: &PgPool, node_id: NodeId, endpoint: &str) -> TestResult {
    register_worker(pool, node_id).await?;
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: endpoint,
            metadata: &json!({}),
        },
    )
    .await?;
    Ok(())
}

/// Accept a node's receipt of `sandbox_id`'s Direct route on `node_id`.
async fn accept_direct_route(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    route_generation: u64,
    execution_generation: i64,
    activation_attempt_id: Uuid,
) -> TestResult {
    let route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
        sandbox_id,
        pplx_space_sandbox_model::RouteGeneration::new(route_generation)?,
        node_id,
        pplx_space_node_model::NodeManagedBy::Space,
        pplx_space_sandbox_model::ExecutionGeneration::new(execution_generation)?,
        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(activation_attempt_id),
        None,
    )?;
    pplx_space_direct_store::route_identities::accept_receipt(&mut *pool.acquire().await?, &route)
        .await?
        .then_some(())
        .ok_or("the sandbox's direct route receipt is accepted")?;
    Ok(())
}

/// Create `sandbox_id`'s Direct route provenance at generation 1.
async fn initialize_route_provenance(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_direct_store::route_provenance::initialize(pool, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the sandbox has no provenance yet")?;
    Ok(())
}

#[derive(Clone)]
struct EventFieldCapture {
    events: CapturedEvents,
}

type CapturedEvent = Vec<(String, String)>;
type CapturedEvents = Arc<Mutex<Vec<CapturedEvent>>>;

impl<S> Layer<S> for EventFieldCapture
where
    S: tracing::Subscriber,
{
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = pplx_space_observability::test_capture::RecordingVisitor::default();
        event.record(&mut visitor);
        self.events.lock().unwrap().push(visitor.into_fields());
    }
}

fn assert_event_field(fields: &[(String, String)], name: &str, value: &str) {
    assert!(
        fields
            .iter()
            .any(|(field_name, field_value)| field_name == name && field_value == value),
        "missing event field {name}={value:?}; fields={fields:?}",
    );
}

fn assert_missing_event_field(fields: &[(String, String)], name: &str) {
    assert!(
        fields.iter().all(|(field_name, _)| field_name != name),
        "unexpected event field {name}; fields={fields:?}",
    );
}

#[tokio::test]
async fn e2b_root_requires_api_key() {
    e2b_path_requires_api_key("/sandboxes", Some(TEST_ECW_API_HOST)).await;
}

#[rstest]
#[case::owned_release(
    TemplateAliasOwner::Caller,
    TemplateVisibility::OrgSpecific,
    "present",
    TemplateAliasRelease::Latest,
    Some(false)
)]
#[case::shared_release(
    TemplateAliasOwner::Other,
    TemplateVisibility::Generic,
    "present",
    TemplateAliasRelease::Latest,
    Some(true)
)]
#[case::other_org_private(
    TemplateAliasOwner::Other,
    TemplateVisibility::OrgSpecific,
    "present",
    TemplateAliasRelease::Latest,
    None
)]
#[case::deleting(
    TemplateAliasOwner::Caller,
    TemplateVisibility::OrgSpecific,
    "deleting",
    TemplateAliasRelease::Latest,
    None
)]
#[case::release_without_latest_tag(
    TemplateAliasOwner::Caller,
    TemplateVisibility::OrgSpecific,
    "present",
    TemplateAliasRelease::Untagged,
    None
)]
#[case::release_registration_failed(
    TemplateAliasOwner::Caller,
    TemplateVisibility::OrgSpecific,
    "present",
    TemplateAliasRelease::Missing,
    None
)]
#[tokio::test]
async fn template_alias_lookup_uses_authenticated_sdk_route_contract(
    #[future] template_alias_fixture: TestResult<TemplateAliasFixture>,
    #[case] owner: TemplateAliasOwner,
    #[case] visibility: TemplateVisibility,
    #[case] desired_state: &'static str,
    #[case] release: TemplateAliasRelease,
    #[case] expected_public: Option<bool>,
) -> TestResult {
    let fixture = template_alias_fixture.await?;
    fixture
        .insert_alias(CUSTOM_ALIAS, owner, visibility, desired_state, release)
        .await?;

    let response = fixture.client.get(CUSTOM_ALIAS).await?;
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;

    let Some(public) = expected_public else {
        assert_eq!(status, StatusCode::NOT_FOUND);
        return Ok(());
    };
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<SdkTemplateAliasResponse>(&body)?,
        SdkTemplateAliasResponse {
            template_id: CUSTOM_ALIAS.to_string(),
            public,
        }
    );
    Ok(())
}

/// A correctly signed copy of the retired `e2bu1_` upload token. It named
/// only the path, so any holder could upload build inputs for any template;
/// the server must treat it like any other anonymous request.
fn retired_legacy_upload_query(path: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    let expires_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    let secret = file_upload_signing_secret().unwrap();
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(b"e2b-template-file-upload-v1\0");
    mac.update(path.as_bytes());
    mac.update(b"\0");
    mac.update(&expires_at.to_be_bytes());
    format!(
        "upload_token=e2bu1_{expires_at}_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    )
}

#[rstest]
#[case::owner_capability("owner", StatusCode::BAD_REQUEST)]
#[case::retired_legacy_token("legacy", StatusCode::UNAUTHORIZED)]
#[case::garbage("garbage", StatusCode::UNAUTHORIZED)]
#[tokio::test]
async fn template_file_upload_without_api_key_admits_only_an_owner_capability(
    #[case] query: &str,
    #[case] expected: StatusCode,
) {
    let state = test_state().await;
    let path = "/e2b/api/v1/internal/e2b-files/code-runtime/abc123";
    let query = match query {
        "owner" => mint_file_upload_query(OrgId::from_uuid(SEED_ORG_ID), path).unwrap(),
        "legacy" => retired_legacy_upload_query(path),
        _ => "upload_owner=invalid".to_string(),
    };
    let app = axum::Router::new()
        .nest(
            crate::routes::E2B_API_PATH_ROOT,
            crate::routes::e2b_path_router(state.clone()),
        )
        .with_state(state);

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("{path}?{query}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), expected);
    if expected == StatusCode::BAD_REQUEST {
        // Reaching body validation proves the capability passed the auth layer.
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("upload body is empty"));
    }
}

#[rstest]
#[tokio::test]
async fn template_file_upload_link_is_absolute_and_capability_authenticated(
    #[future] template_alias_fixture: TestResult<TemplateAliasFixture>,
) -> TestResult {
    let fixture = template_alias_fixture.await?;
    let app = fixture.client.app;

    let response = app
        .oneshot(
            Request::builder()
                .uri("/templates/code-runtime/files/abc123")
                .header("x-api-key", TEMPLATE_ALIAS_API_KEY)
                .header(header::HOST, TEST_ECW_API_HOST)
                .header("x-forwarded-proto", "https")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::CREATED);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let upload_url = value["url"].as_str().unwrap();
    assert!(upload_url.starts_with(&format!("https://{TEST_ECW_API_HOST}/")));
    assert_eq!(
        file_upload_capability_org(&upload_url.parse::<Uri>()?),
        Some(fixture.organization.id)
    );
    Ok(())
}

#[rstest]
#[tokio::test]
async fn template_build_create_persists_authenticated_org(
    #[future] template_alias_fixture: TestResult<TemplateAliasFixture>,
) -> TestResult {
    let fixture = template_alias_fixture.await?;

    let response = fixture
        .client
        .app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v3/templates")
                .header("x-api-key", TEMPLATE_ALIAS_API_KEY)
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"name":"tenant-inputs","cpuCount":2,"memoryMB":1024}"#,
                ))?,
        )
        .await?;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    // The build is recorded under its template, readable by the caller's
    // organization and not by another, so it is the caller's and not
    // unowned.
    let build_id = body["buildID"].as_str().unwrap();
    let template = pplx_space_template_model::TemplateName::parse("tenant-inputs")?;
    let spec = |org_id| {
        pplx_space_template_store::build_jobs::spec(&fixture.pool, &template, build_id, org_id)
    };
    assert!(spec(fixture.organization.id).await?.is_some());
    assert!(spec(OrgId::from_uuid(OTHER_ORG_ID)).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn e2b_root_auth_reject_emits_ecw_request_log() {
    let sandbox_id = SandboxId::new();
    let (response, events) = e2b_path_response_with_logs(
        &format!("/sandboxes/{sandbox_id}?metadata=%7B%22team%22%3A%22secret%22%7D&username=alice"),
        Some(TEST_ECW_API_HOST),
    )
    .await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let event = only_ecw_request_log(&events);
    assert_event_field(event, "event_type", ECW_SANDBOX_API_LOG_EVENT);
    assert_event_field(event, "http.response.status_code", "401");
    assert_event_field(event, "url.path", &format!("/sandboxes/{sandbox_id}"));
    assert_event_field(event, "sandbox_id", &sandbox_id.to_string());
    assert_missing_event_field(event, "org_id");
    assert_missing_event_field(event, "ecw_surface");
    assert_missing_event_field(event, "http.request.method");
    assert_missing_event_field(event, "http.route");
    assert_missing_event_field(event, "url.query");
    assert_missing_event_field(event, "url.query_present");
}

mod client_source_ip {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use axum::http::{HeaderMap, HeaderValue};

    use super::super::router::client_source_ip;

    const PEER: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9));

    fn headers_with_xff(value: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_static(value));
        headers
    }

    #[test]
    fn missing_header_falls_back_to_peer() {
        assert_eq!(client_source_ip(&HeaderMap::new(), Some(PEER)), Some(PEER));
    }

    #[test]
    fn missing_header_and_peer_yields_none() {
        assert_eq!(client_source_ip(&HeaderMap::new(), None), None);
    }

    #[test]
    fn single_hop_wins_over_peer() {
        assert_eq!(
            client_source_ip(&headers_with_xff("203.0.113.7"), Some(PEER)),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7))),
        );
    }

    #[test]
    fn first_of_multiple_hops_wins() {
        assert_eq!(
            client_source_ip(
                &headers_with_xff("203.0.113.7, 198.51.100.4, 10.0.0.1"),
                Some(PEER),
            ),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7))),
        );
    }

    #[test]
    fn hop_with_port_parses_to_ip() {
        assert_eq!(
            client_source_ip(&headers_with_xff("203.0.113.7:4711, 10.0.0.1"), Some(PEER)),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7))),
        );
    }

    #[test]
    fn ipv6_hop_parses() {
        assert_eq!(
            client_source_ip(&headers_with_xff("2001:db8::7"), Some(PEER)),
            Some(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 7))),
        );
    }

    #[test]
    fn garbage_hop_falls_back_to_peer() {
        assert_eq!(
            client_source_ip(&headers_with_xff("unknown, 203.0.113.7"), Some(PEER)),
            Some(PEER),
        );
    }

    #[test]
    fn garbage_hop_without_peer_yields_none() {
        assert_eq!(client_source_ip(&headers_with_xff("<garbage>"), None), None);
    }

    #[test]
    fn non_utf8_compatible_header_falls_back_to_peer() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_bytes(b"\xfe\xff203.0.113.7").unwrap(),
        );

        assert_eq!(client_source_ip(&headers, Some(PEER)), Some(PEER));
    }

    /// `SocketAddr` parsing requires brackets for IPv6-with-port, so a
    /// bracketed hop must still resolve to the bare IPv6 address.
    #[test]
    fn bracketed_ipv6_hop_with_port_parses_to_ip() {
        assert_eq!(
            client_source_ip(&headers_with_xff("[2001:db8::7]:443"), Some(PEER)),
            Some(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 7))),
        );
    }

    #[test]
    fn empty_header_falls_back_to_peer() {
        assert_eq!(
            client_source_ip(&headers_with_xff(""), Some(PEER)),
            Some(PEER)
        );
    }
}

#[tokio::test]
async fn e2b_request_log_carries_client_address_and_user_agent() {
    // Caller attribution must land even on auth rejections so rejected
    // lifecycle calls retain source-IP and user-agent evidence.
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let state = test_state().await;
    let app =
        path_root_router_with_ecw_hosts(state.clone(), test_ecw_host_config()).with_state(state);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/sandboxes")
                .header(header::HOST, TEST_ECW_API_HOST)
                .header("x-forwarded-for", "203.0.113.7, 10.0.0.1")
                .header(header::USER_AGENT, "incident-hunter/1.0")
                // Padded value exercises the trim in `request_client_id`.
                .header("x-client-id", "  example-client  ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    drop(guard);
    let events = events.lock().unwrap().clone();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let event = only_ecw_request_log(&events);
    assert_event_field(event, "client.address", "203.0.113.7");
    assert_event_field(event, "client.id", "example-client");
    assert_event_field(event, "user_agent.original", "incident-hunter/1.0");
    // No authenticated principal on an auth rejection.
    assert_missing_event_field(event, "api_key_id");
    assert_missing_event_field(event, "org_id");
}

async fn send_unauthenticated(app: &Router, method: Method, uri: String) -> TestResult<Response> {
    Ok(app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())?,
        )
        .await?)
}

/// Send `credential` the way the route's auth reads it: as the bearer token
/// on a native route, the `x-api-key` on an ECW one.
async fn send_with_credential(
    app: &Router,
    method: Method,
    uri: String,
    credential: &str,
) -> TestResult<Response> {
    let native = uri.starts_with("/v1/") || uri.starts_with("/api/v1/") || uri == "/v1";
    let builder = Request::builder().method(method).uri(uri);
    let builder = if native {
        builder.header(header::AUTHORIZATION, format!("Bearer {credential}"))
    } else {
        builder.header("x-api-key", credential)
    };
    Ok(app.clone().oneshot(builder.body(Body::empty())?).await?)
}

/// The API key the rate-limit tests send. The test state has no accounts
/// store, so a request the limiter admits goes on to fail auth: anything but
/// a 429 is admitted.
const RATE_LIMIT_TEST_KEY: &str = "e2b_rl_test";

/// A limiter giving each listed route one cluster-wide token that won't
/// refill during the test, and every other route a default too high to
/// spend. Its buckets are fresh per run, so a shared store left none spent.
async fn one_token_limiter(
    mode: pplx_space_request_rate_limits::RateLimitMode,
    routes: &[&str],
) -> TestResult<
    Option<(
        Option<testcontainers::ContainerAsync<testcontainers_modules::redis::Redis>>,
        crate::routes::rate_limit::ApiRateLimiter,
    )>,
> {
    use crate::routes::rate_limit::ApiRateLimiter;
    use pplx_space_request_rate_limits::RequestRateLimits;
    use pplx_space_sandbox_admission_store::RequestRateBucket;

    let Some((redis, url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(None);
    };
    let limits = RequestRateLimits::new(
        1_000_000.0,
        routes
            .iter()
            .map(|route| ((*route).to_string(), 0.001))
            .collect(),
    )?;
    Ok(Some((
        redis,
        ApiRateLimiter::new(mode, RequestRateBucket::from_url(&url)?, limits)
            .with_key_prefix(&format!("test:{}", uuid::Uuid::now_v7())),
    )))
}

fn rate_limited_test_router(state: AppState) -> axum::Router {
    crate::routes::service_router()
        .merge(crate::routes::shared_host_public_router(&state))
        .with_state(state)
}

/// Exercise Axum's actual matched paths without running auth or a backing
/// store. The limiter uses the original URI as well as the matched path to
/// distinguish actions on the same resource.
#[tokio::test]
async fn editor_keys_match_the_rate_limiter_on_the_shared_router() -> TestResult {
    use crate::routes::rate_limit::{request_route, route_catalog};
    use axum::{extract::MatchedPath, middleware};

    async fn key(matched: MatchedPath, request: Request<Body>, _: middleware::Next) -> String {
        request_route(
            request.method(),
            request.uri().path(),
            Some(matched.as_str()),
        )
        .unwrap()
    }

    let state = test_state().await;
    let app = crate::routes::shared_host_public_router(&state)
        .route_layer(middleware::from_fn(key))
        .with_state(state);
    let routes = route_catalog();
    let keys: std::collections::HashSet<_> = routes.iter().map(String::as_str).collect();
    assert_eq!(keys.len(), routes.len(), "duplicate route keys");
    for expected in [
        "GET /v1/sandboxes/{sandbox_id}",
        "POST /api/v1/sandboxes/{sandbox_id}:wake",
        "GET /sandboxes/{sandboxID}",
        "POST /e2b/api/v2/sandboxes/{sandboxID}/connect",
        "PUT /v1/internal/e2b-files/{templateID}/{filesHash}",
        "GET /auth/v1/config",
        "DELETE /auth/v1/session",
        "GET /api/openapi.json",
        "GET /openapi-full.json",
    ] {
        assert!(keys.contains(expected), "missing {expected}");
    }
    assert!(!keys.contains("POST /v1/volumes"));
    assert!(!keys.contains("POST /api/v1/sandboxes/{sandbox_id}:checkpoint"));
    assert!(!keys.iter().any(|key| key.contains("/v1/sessions/")));
    for expected in keys {
        let (method, template) = expected.split_once(' ').unwrap();
        let uri = template.replace(['{', '}'], "");
        let response = send_unauthenticated(&app, method.parse()?, uri).await?;
        let actual = to_bytes(response.into_body(), 1024).await?;
        assert_eq!(actual, expected, "wrong rate-limit key for {expected}");
    }
    Ok(())
}

/// An enforced, spent limit refuses its route before auth runs: the answer
/// is the limit's 429, not auth's. Limits
/// are configured by the span's `http.route`, so this also proves the
/// middleware keys by axum's matched route template, exactly as spelled.
/// The bucket is the route's, whoever calls: another credential is refused
/// too, and so is a request without one. Routes not listed still reach auth.
#[tokio::test]
async fn an_enforced_spent_rate_limit_refuses_its_routes_before_auth() -> TestResult {
    use pplx_space_request_rate_limits::RateLimitMode;

    let Some((_redis, limiter)) = one_token_limiter(
        RateLimitMode::Enforce,
        &[
            "POST /e2b/api/v2/sandboxes/{sandboxID}/connect",
            "POST /e2b/api/sandboxes/{sandboxID}/connect",
            "POST /e2b/api/sandboxes/{sandboxID}/resume",
            "POST /v1/sandboxes",
            "POST /api/v1/sandboxes",
        ],
    )
    .await?
    else {
        return Ok(());
    };
    let mut state = test_state().await;
    state.request_rate_limiter = limiter;
    let app = rate_limited_test_router(state);
    let sandbox_id = SandboxId::new();
    let caller = RATE_LIMIT_TEST_KEY;

    for uri in [
        format!("/e2b/api/v2/sandboxes/{sandbox_id}/connect"),
        format!("/e2b/api/sandboxes/{sandbox_id}/connect"),
        format!("/e2b/api/sandboxes/{sandbox_id}/resume"),
        "/v1/sandboxes".to_string(),
        "/api/v1/sandboxes".to_string(),
    ] {
        // Each route has its own cluster bucket: the first request takes its
        // only token and goes on to auth, the second is refused.
        let first = send_with_credential(&app, Method::POST, uri.clone(), caller).await?;
        assert_ne!(first.status(), StatusCode::TOO_MANY_REQUESTS, "{uri}");
        let response = send_with_credential(&app, Method::POST, uri.clone(), caller).await?;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS, "{uri}");
        assert!(
            response.headers().contains_key(header::RETRY_AFTER),
            "{uri}"
        );
        // Another caller shares the route's bucket, and so does a request
        // with no credential.
        let other = send_with_credential(&app, Method::POST, uri.clone(), "e2b_rl_other").await?;
        assert_eq!(other.status(), StatusCode::TOO_MANY_REQUESTS, "{uri}");
        let anonymous = send_unauthenticated(&app, Method::POST, uri.clone()).await?;
        assert_eq!(anonymous.status(), StatusCode::TOO_MANY_REQUESTS, "{uri}");
    }
    for (method, uri) in [
        (Method::GET, format!("/e2b/api/sandboxes/{sandbox_id}")),
        (
            Method::POST,
            format!("/e2b/api/sandboxes/{sandbox_id}/pause"),
        ),
        (Method::POST, "/e2b/api/v2/sandboxes".to_string()),
        (Method::GET, "/v1/sandboxes".to_string()),
    ] {
        let response = send_with_credential(&app, method, uri.clone(), caller).await?;
        assert_ne!(response.status(), StatusCode::TOO_MANY_REQUESTS, "{uri}");
    }
    // Health checks are never limited.
    let health = send_unauthenticated(&app, Method::GET, "/healthz".to_string()).await?;
    assert_eq!(health.status(), StatusCode::OK);
    Ok(())
}

/// In observe mode a spent limit still admits: every request reaches auth.
#[tokio::test]
async fn an_observed_spent_rate_limit_admits() -> TestResult {
    use pplx_space_request_rate_limits::RateLimitMode;

    let Some((_redis, limiter)) = one_token_limiter(
        RateLimitMode::Observe,
        &["POST /e2b/api/v2/sandboxes/{sandboxID}/connect"],
    )
    .await?
    else {
        return Ok(());
    };
    let mut state = test_state().await;
    state.request_rate_limiter = limiter;
    let app = rate_limited_test_router(state);
    let sandbox_id = SandboxId::new();

    for _ in 0..3 {
        let response = send_with_credential(
            &app,
            Method::POST,
            format!("/e2b/api/v2/sandboxes/{sandbox_id}/connect"),
            RATE_LIMIT_TEST_KEY,
        )
        .await?;
        assert_ne!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    }
    Ok(())
}

#[tokio::test]
async fn e2b_fork_request_log_omits_raw_caller_metadata() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let state = test_state().await;
    let app =
        path_root_router_with_ecw_hosts(state.clone(), test_ecw_host_config()).with_state(state);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/sandboxes/sbx_019fb7b3a70c7922bd11cd5fe233f199/fork")
                .header(header::HOST, TEST_ECW_API_HOST)
                .header("x-forwarded-for", "203.0.113.7")
                .header(header::USER_AGENT, "fork-client/1.0")
                .header("x-client-id", "untrusted-caller-value")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    drop(guard);
    let events = events.lock().unwrap().clone();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let event = only_ecw_request_log(&events);
    assert_missing_event_field(event, "client.address");
    assert_missing_event_field(event, "client.id");
    assert_missing_event_field(event, "user_agent.original");
}

#[tokio::test]
async fn e2b_request_log_falls_back_to_peer_address_without_forwarded_header() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let state = test_state().await;
    let app =
        path_root_router_with_ecw_hosts(state.clone(), test_ecw_host_config()).with_state(state);
    let peer: std::net::SocketAddr = "192.0.2.33:50123".parse().unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/sandboxes")
                .header(header::HOST, TEST_ECW_API_HOST)
                .extension(axum::extract::ConnectInfo(peer))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    drop(guard);
    let events = events.lock().unwrap().clone();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let event = only_ecw_request_log(&events);
    assert_event_field(event, "client.address", "192.0.2.33");
    // Raw-SDK callers send no X-Client-ID; the log still carries the field so
    // the 429-sources triplet stays fully populated under one bucket.
    assert_event_field(event, "client.id", "unspecified");
    assert_missing_event_field(event, "user_agent.original");
}

#[tokio::test]
async fn e2b_error_request_log_carries_authenticated_caller_identity() {
    // `require_e2b_api_key` inserts `EcwCallerIdentity` into response
    // extensions after successful key auth; exercising real auth needs a live
    // Postgres, so this drives the log middleware with a stub route that
    // attaches the same extension.
    let api_key_id = Uuid::now_v7();
    let org_id = OrgId::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let app = axum::Router::new()
        .route(
            "/stub",
            axum::routing::get(move || async move {
                (
                    StatusCode::BAD_REQUEST,
                    Extension(crate::middleware::auth::EcwCallerIdentity { api_key_id, org_id }),
                )
            }),
        )
        .layer(axum::middleware::from_fn_with_state(
            test_ecw_host_config(),
            super::router::log_ecw_request,
        ));
    let response = app
        .oneshot(Request::builder().uri("/stub").body(Body::empty()).unwrap())
        .await
        .unwrap();
    drop(guard);
    let events = events.lock().unwrap().clone();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let event = only_ecw_request_log(&events);
    assert_event_field(event, "api_key_id", &api_key_id.to_string());
    assert_event_field(event, "org_id", &org_id.to_string());
}

#[tokio::test]
async fn e2b_success_request_log_is_suppressed() {
    let api_key_id = Uuid::now_v7();
    let org_id = OrgId::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let app = axum::Router::new()
        .route(
            "/stub",
            axum::routing::get(move || async move {
                (
                    StatusCode::NO_CONTENT,
                    Extension(crate::middleware::auth::EcwCallerIdentity { api_key_id, org_id }),
                )
            }),
        )
        .layer(axum::middleware::from_fn_with_state(
            test_ecw_host_config(),
            super::router::log_ecw_request,
        ));
    let response = app
        .oneshot(Request::builder().uri("/stub").body(Body::empty()).unwrap())
        .await
        .unwrap();
    drop(guard);
    let events = events.lock().unwrap().clone();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_no_ecw_request_log(&events);
}

#[tokio::test]
async fn ecw_control_plane_request_log_keeps_path() {
    // Control-plane API requests carry only the sandbox-id route segment (not
    // customer PII), so their path stays in the log for observability.
    let sandbox_id = SandboxId::new();
    let (response, events) =
        e2b_path_response_with_logs(&format!("/sandboxes/{sandbox_id}"), Some(TEST_ECW_API_HOST))
            .await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let event = only_ecw_request_log(&events);
    assert_event_field(event, "url.path", &format!("/sandboxes/{sandbox_id}"));
}

#[tokio::test]
async fn e2b_root_requires_api_key_without_host() {
    let response = e2b_path_response("/sandboxes", None).await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn e2b_root_allows_shared_api_host() {
    e2b_path_requires_api_key("/sandboxes", Some("api.testing.example.com")).await;
}

#[tokio::test]
async fn e2b_root_allows_ecw_api_host_with_port() {
    e2b_path_requires_api_key("/sandboxes", Some(&format!("{TEST_ECW_API_HOST}:443"))).await;
}

#[tokio::test]
async fn dedicated_host_root_rejects_non_e2b_api_host() {
    let state = test_state().await;
    let app = dedicated_host_router_with_ecw_hosts(state.clone(), test_ecw_host_config())
        .with_state(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/sandboxes")
                .header(header::HOST, "api.testing.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn dedicated_host_root_allows_e2b_api_host() {
    let state = test_state().await;
    let app = dedicated_host_router_with_ecw_hosts(state.clone(), test_ecw_host_config())
        .with_state(state);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/sandboxes")
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn unsupported_e2b_endpoint_returns_e2b_error() {
    let state = test_state().await;
    let app = e2b_api_routes().with_state(state);
    for path in ["/sandboxes/metrics", "/snapshots"] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED, "{path}");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            json!({
                "code": 501,
                "message": "This E2B API endpoint is not supported by SPACE ECW"
            }),
            "{path}",
        );
    }
}

#[tokio::test]
async fn unsupported_e2b_method_returns_e2b_error() {
    let state = test_state().await;
    let response = e2b_api_routes()
        .with_state(state)
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/sandboxes/example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        json!({
            "code": 405,
            "message": "This HTTP method is not supported for the requested E2B API endpoint"
        })
    );
}

#[tokio::test]
async fn sdk_v2_create_and_connect_routes_are_mounted() {
    let state = test_state().await;
    let now = OffsetDateTime::now_utc();
    let app = e2b_api_routes()
        .layer(Extension(AuthEcwActor(None)))
        .layer(Extension(AuthOrg(Organization {
            id: OrgId::new(),
            name: "ECW route test".to_string(),
            slug: "ecw-route-test".to_string(),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
            byok_enabled: false,
            snapshot_base_object_storage_uri: None,
            created_at: now,
            updated_at: now,
        })))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);
    for (path, body, status, message) in [
        (
            "/v2/sandboxes",
            r#"{"secure":false}"#,
            StatusCode::UNAUTHORIZED,
            "Invalid or missing API key",
        ),
        (
            "/v2/sandboxes/example/connect",
            r#"{"memory":false}"#,
            StatusCode::BAD_REQUEST,
            "unsupported sandbox connect parameter: memory=false",
        ),
        (
            "/v2/sandboxes/example/connect",
            r#"{"timeout":0}"#,
            StatusCode::BAD_REQUEST,
            "Timeout must be greater than 0",
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), status, "{path}");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["message"],
            message,
            "{path}",
        );
    }
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[tokio::test(flavor = "current_thread")]
async fn egress_profile_header_applies_only_to_federated_creates(
    #[future] kubernetes_app_state_fixture: TestResult<KubernetesAppStateFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    use crate::federated_identity::{
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, FEDERATED_SERVICE_GRANT_HEADER,
    };
    let mut fixture = kubernetes_app_state_fixture.await?;
    seed_template(&fixture.pool, "sha256:egress-profile-test").await?;
    fixture.state.sandbox_controller = fixture
        .state
        .sandbox_controller
        .clone()
        .with_egress_profiles(crate::egress_profiles::EgressProfiles::from_config(
            r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#,
        )?);
    use pplx_space_accounts::{UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId};
    let owner = crate::federated_identity::FederatedOwner {
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("example-org")?,
        subject_id: UpstreamSubjectId::parse("example-user")?,
    };
    let materialized = crate::federated_identity::materialize_owner(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        &owner,
    )
    .await?;
    for federated in [false, true] {
        let user_id = if federated {
            materialized.user_id
        } else {
            UserId::from_uuid(SEED_USER_ID)
        };
        let actor = user(&fixture.pool, user_id).await?;
        let mut app = e2b_api_routes()
            .layer(Extension(AuthEcwActor(Some(actor))))
            .layer(Extension(test_ecw_host_config()));
        if federated {
            app = app.layer(Extension(crate::middleware::auth::AuthFederatedOwner(
                owner.clone(),
            )));
        }
        let response = app
            .with_state(fixture.state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/sandboxes")
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("X-Space-Egress-Profiles", "+sensor")
                    .header(FEDERATED_SERVICE_GRANT_HEADER, "test-profile-grant")
                    .header(
                        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
                        (OffsetDateTime::now_utc() + time::Duration::hours(1))
                            .unix_timestamp()
                            .to_string(),
                    )
                    .body(Body::from(
                        r#"{"templateID":"seed","allowInternetAccess":false}"#,
                    ))?,
            )
            .await?;
        let status = response.status();
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let sandbox_id = body["sandboxID"].as_str().unwrap().parse()?;
        let sandbox = crate::controllers::sandbox::fetch_sandbox(&fixture.pool, sandbox_id)
            .await?
            .expect("created sandbox");
        let policy = sandbox.network_policy.expect("resolved policy");
        assert_eq!(policy.allows_domain("sensor.example.test"), federated);
        assert!(!policy.allows_domain("unlisted.example.test"));
        assert_eq!(
            crate::egress_profiles::load(
                &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
                sandbox_id
            )
            .await?
            .is_empty(),
            !federated
        );
    }
    Ok(())
}

#[tokio::test]
async fn unknown_e2b_create_parameter_is_forward_compatible() {
    let response = Router::new()
        .route(
            "/sandboxes",
            axum::routing::post(
                |E2bJson(_request): E2bJson<CreateSandboxRequestE2b>| async {
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/sandboxes")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"templateID":"seed","mystery":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn build_status_accepts_the_sdk_log_query_parameters() {
    let response = Router::new()
        .route(
            "/probe",
            axum::routing::get(
                |E2bQuery(_query): E2bQuery<super::template_build::BuildStatusQuery>| async {
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .oneshot(
            Request::builder()
                .uri("/probe?logsOffset=4&limit=100&level=info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn optional_e2b_body_distinguishes_empty_from_untyped_nonempty() {
    let app = Router::new().route(
        "/probe",
        axum::routing::post(
            |body: Option<E2bJson<crate::e2b::EmptyE2bBody>>| async move {
                if body.is_some() {
                    StatusCode::CREATED
                } else {
                    StatusCode::NO_CONTENT
                }
            },
        ),
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/probe")
                .body(Body::from(r#"{"secret":"do-not-record"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(!String::from_utf8_lossy(&body).contains("do-not-record"));

    for content_type in [None, Some("application/json")] {
        let mut request = Request::builder().method(Method::POST).uri("/probe");
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }
}

#[test]
fn create_translation_applies_resource_overrides() {
    for (raw, cpu, memory, disk) in [
        (
            r#"{"vcpu":4,"memory_mib":8192,"disk_mib":20480}"#,
            Some(4),
            Some(8192),
            Some(20480),
        ),
        (r#"{"vcpu":4}"#, Some(4), None, None),
        (r#"{"memory_mib":8192}"#, None, Some(8192), None),
        // Above a node's default guest maximum, which the node clamps to;
        // the API still admits it.
        (r#"{"memory_mib":16896}"#, None, Some(16896), None),
        (
            r#"{"vcpu":16,"memory_mib":33280}"#,
            Some(16),
            Some(33280),
            None,
        ),
        (
            r#"{"vcpu":32,"memory_mib":65536,"disk_mib":131072}"#,
            Some(32),
            Some(65536),
            Some(131072),
        ),
        (r#"{"disk_mib":20480}"#, None, None, Some(20480)),
        ("{}", None, None, None),
    ] {
        let mut request = base_create_request();
        request
            .metadata
            .insert("space.resources".into(), raw.into());
        request.metadata.insert("purpose".into(), "example".into());
        let translated = translate_create_request(
            request,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
        .unwrap();
        assert_eq!(translated.native.vcpu, cpu);
        assert_eq!(translated.native.memory_mib, memory);
        assert_eq!(translated.native.disk_mib, disk);
        assert!(!translated.native.metadata.contains_key("space.resources"));
        assert!(translated.native.metadata.contains_key("purpose"));
    }
    let translated = translate_create_request(
        base_create_request(),
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();
    assert_eq!(translated.native.vcpu, None);
    assert_eq!(translated.native.memory_mib, None);
}

#[test]
fn create_translation_rejects_invalid_resource_overrides() {
    for raw in [
        "not json",
        "null",
        r#"{"vcpu":0}"#,
        r#"{"memory_mib":-1}"#,
        r#"{"memory_mib":0}"#,
        r#"{"vcpu":1.5}"#,
        r#"{"vcpu":"4"}"#,
        r#"{"vcpu":2147483648}"#,
        r#"{"vcpu":33}"#,
        r#"{"memory_mib":2147483648}"#,
        r#"{"memory_mib":65537}"#,
        r#"{"memory_mib":511}"#,
        r#"{"disk_mib":0}"#,
        r#"{"disk_mib":131073}"#,
        r#"{"memory_mb":8192}"#,
    ] {
        let mut request = base_create_request();
        request
            .metadata
            .insert("space.resources".into(), raw.into());
        assert_eq!(
            translate_create_request(
                request,
                pplx_space_public_api::limits::ResourceLimits::default()
            )
            .unwrap_err()
            .status,
            StatusCode::BAD_REQUEST,
            "{raw}"
        );
    }
}

#[test]
fn create_translation_appends_delete_window() {
    let create = |delete_after: &str, auto_pause: bool| {
        let mut request = base_create_request();
        request.timeout = Some(900);
        request.auto_pause = Some(auto_pause);
        request
            .metadata
            .insert("space.delete_after".into(), delete_after.into());
        translate_create_request(
            request,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
    };
    let translated = create("30d", true).unwrap();
    assert_eq!(
        translated.native.auto_lifecycle,
        Some(crate::e2b::access_idle_policy_with_delete(
            900,
            true,
            false,
            Some(30 * 86_400)
        ))
    );
    assert!(
        !translated
            .native
            .metadata
            .contains_key("space.delete_after")
    );
    for (delete_after, auto_pause) in [("30d", false), ("15m", true), ("soon", true)] {
        assert_eq!(
            create(delete_after, auto_pause).unwrap_err().status,
            StatusCode::BAD_REQUEST,
            "{delete_after}"
        );
    }
}

#[test]
fn create_translation_maps_supported_fields() {
    let mut request = base_create_request();
    request.template_id = Some("tmpl-123".to_string());
    request.timeout = Some(120);
    request.auto_pause = Some(false);
    request.secure = Some(true);
    request.allow_internet_access = Some(true);
    request.metadata = StringMap::from([(String::from("name"), String::from("session-123"))]);
    request.env_vars = StringMap::from([(String::from("FOO"), String::from("bar"))]);
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, "tmpl-123");
    assert_eq!(
        translation
            .native
            .template
            .as_ref()
            .map(|template| template.name().as_str()),
        Some("tmpl-123")
    );
    assert_eq!(translation.native.name, None);
    assert_eq!(
        translation.native.metadata.get("name"),
        Some(&SandboxMetadataValue::String("session-123".to_string()))
    );
    assert_eq!(
        translation.native.env.get("FOO").map(String::as_str),
        Some("bar")
    );
    let lifecycle = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(e2b_lifecycle_config_from_policy)
        .expect("translated auto lifecycle");
    assert_eq!(lifecycle.timeout_secs, 120);
    assert!(!lifecycle.auto_pause);
    assert!(!lifecycle.auto_resume);
    assert!(translation.native.wait_until_ready);
    assert_eq!(
        translation
            .native
            .network_policy
            .as_ref()
            .map(|policy| policy.default_action()),
        Some(pplx_space_net_common::EgressDefaultAction::Allow)
    );
}

#[test]
fn create_translation_parses_template_reference_digest() {
    let template_id =
        "seed@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let mut request = base_create_request();
    request.template_id = Some(template_id.to_string());
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, template_id);
    assert_eq!(
        translation
            .native
            .template
            .as_ref()
            .map(|template| template.name().as_str()),
        Some("seed")
    );
    assert_eq!(
        translation
            .native
            .template
            .as_ref()
            .map(ToString::to_string),
        Some(template_id.to_string())
    );
}

#[test]
fn create_translation_treats_hash_looking_suffix_as_tag() {
    let template_id = "seed:66c258cefa258e64704c18490fee0c7e2ef4da15";
    let mut request = base_create_request();
    request.template_id = Some(template_id.to_string());
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let template = translation
        .native
        .template
        .as_ref()
        .expect("template reference");
    assert_eq!(translation.template_id, template_id);
    assert_eq!(template.name().as_str(), "seed");
    assert_eq!(
        template.tag().map(|tag| tag.as_str()),
        Some("66c258cefa258e64704c18490fee0c7e2ef4da15")
    );
    assert_eq!(template.artifact_digest(), None);
}

#[test]
fn ecw_template_selector_metric_labels_identify_git_sha_tag() {
    let template = "seed:66c258cefa258e64704c18490fee0c7e2ef4da15"
        .parse()
        .unwrap();

    let (selector_kind, tag_shape, requested_tag) = ecw_template_selector_metric_labels(&template);

    assert_eq!(selector_kind, TemplateSelectorKind::Tag);
    assert_eq!(tag_shape, TemplateTagShape::GitSha40);
    assert_eq!(requested_tag, "66c258cefa258e64704c18490fee0c7e2ef4da15");
}

#[test]
fn ecw_template_selector_metric_labels_distinguish_latest_other_and_digest() {
    let latest = "seed".parse().unwrap();
    assert_eq!(
        ecw_template_selector_metric_labels(&latest),
        (
            TemplateSelectorKind::Latest,
            TemplateTagShape::Latest,
            "latest"
        )
    );

    let other = "seed:release-2026.05".parse().unwrap();
    assert_eq!(
        ecw_template_selector_metric_labels(&other),
        (
            TemplateSelectorKind::Tag,
            TemplateTagShape::Other,
            "release-2026.05"
        )
    );

    let digest = "seed@sha256:1111111111111111111111111111111111111111111111111111111111111111"
        .parse()
        .unwrap();
    assert_eq!(
        ecw_template_selector_metric_labels(&digest),
        (
            TemplateSelectorKind::Digest,
            TemplateTagShape::NotTag,
            "<none>"
        )
    );
}

#[test]
fn create_translation_preserves_app_runtime_tag() {
    let template_id = "app-runtime:62f56c72e6af1173d3e6445c778be4a392d9e442";
    let mut request = base_create_request();
    request.template_id = Some(template_id.to_string());
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, template_id);
    let template = translation
        .native
        .template
        .as_ref()
        .expect("template reference");
    assert_eq!(template.name().as_str(), "app-runtime");
    assert_eq!(
        template.tag().map(|tag| tag.as_str()),
        Some("62f56c72e6af1173d3e6445c778be4a392d9e442")
    );
    assert!(!template.uses_default_selector());
}

#[test]
fn create_translation_preserves_app_runtime_digest() {
    let template_id =
        "app-runtime@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let mut request = base_create_request();
    request.template_id = Some(template_id.to_string());
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, template_id);
    let template = translation
        .native
        .template
        .as_ref()
        .expect("template reference");
    assert_eq!(template.name().as_str(), "app-runtime");
    assert_eq!(
        template.artifact_digest().map(|digest| digest.to_string()),
        Some("sha256:1111111111111111111111111111111111111111111111111111111111111111".to_string())
    );
    assert!(!template.uses_default_selector());
}

#[test]
fn create_translation_keeps_app_runtime_latest_unchanged() {
    let mut request = base_create_request();
    request.template_id = Some("app-runtime".to_string());
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let template = translation
        .native
        .template
        .as_ref()
        .expect("template reference");
    assert_eq!(template.name().as_str(), "app-runtime");
    assert!(template.uses_default_selector());
}

#[test]
fn create_translation_uses_native_metadata_scalar_types() {
    let mut request = base_create_request();
    request.metadata = StringMap::from([
        (String::from("debug"), String::from("true")),
        (String::from("priority"), String::from("3")),
        (String::from("session_id"), String::from("00123")),
    ]);
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(
        translation.native.metadata.get("debug"),
        Some(&SandboxMetadataValue::Bool(true))
    );
    assert_eq!(
        translation.native.metadata.get("priority"),
        Some(&SandboxMetadataValue::Number(3))
    );
    assert_eq!(
        translation.native.metadata.get("session_id"),
        Some(&SandboxMetadataValue::String("00123".to_string()))
    );
}

#[test]
fn create_translation_defaults_template() {
    let translation = translate_create_request(
        base_create_request(),
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, ECW_DEFAULT_TEMPLATE_ID);
    assert_eq!(
        translation
            .native
            .template
            .as_ref()
            .map(|template| template.name().as_str()),
        Some(ECW_DEFAULT_TEMPLATE_ID)
    );
}

#[test]
fn create_translation_uses_e2b_create_timeout_default() {
    let translation = translate_create_request(
        base_create_request(),
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let lifecycle = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(e2b_lifecycle_config_from_policy)
        .expect("translated auto lifecycle");
    assert_eq!(lifecycle.timeout_secs, ECW_DEFAULT_CREATE_TIMEOUT_SECS);
}

#[test]
fn create_translation_ignores_legacy_secure_field() {
    for secure in [false, true] {
        let mut request = base_create_request();
        request.secure = Some(secure);
        let translation = translate_create_request(
            request,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
        .expect("E2B's newer contract ignores the legacy secure field");
        assert!(translation.native.network_policy.is_none());
    }
}

#[test]
fn create_translation_rejects_public_network_traffic_config() {
    let mut request = base_create_request();
    request.network = Some(serde_json::json!({"allowPublicTraffic": true}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        "network.allowPublicTraffic=true is not supported; ECW sandbox service traffic is token-authenticated"
    );
}

#[test]
fn create_translation_maps_network_policy_permutations() {
    use pplx_space_net_common::EgressDefaultAction;
    use std::collections::BTreeSet;

    struct ExpectedNetworkPolicy {
        default_action: EgressDefaultAction,
        allow: &'static [&'static str],
        deny: &'static [&'static str],
    }

    struct Case {
        name: &'static str,
        allow_internet_access: Option<bool>,
        network: Option<serde_json::Value>,
        expected: Option<ExpectedNetworkPolicy>,
    }

    fn string_set(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    fn destination_set(values: &[pplx_space_net_common::EgressDestinationV1]) -> BTreeSet<String> {
        values.iter().map(ToString::to_string).collect()
    }

    let cases = [
        Case {
            name: "no network config leaves template policy alone",
            allow_internet_access: None,
            network: None,
            expected: None,
        },
        Case {
            name: "allow_internet_access=false creates default deny",
            allow_internet_access: Some(false),
            network: None,
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &[],
                deny: &[],
            }),
        },
        Case {
            name: "allowPublicTraffic=false does not block allow_internet_access=true",
            allow_internet_access: Some(true),
            network: Some(json!({"allowPublicTraffic": false})),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Allow,
                allow: &[],
                deny: &[],
            }),
        },
        Case {
            name: "allowOut IP and CIDR entries create an allowlist",
            allow_internet_access: None,
            network: Some(json!({"allowOut": ["1.2.3.4/32", "10.0.0.0/8", "203.0.113.5"]})),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &["1.2.3.4/32", "10.0.0.0/8", "203.0.113.5"],
                deny: &[],
            }),
        },
        Case {
            name: "allowOut domain entries include DNS resolver allows",
            allow_internet_access: None,
            network: Some(json!({"allowOut": ["example.com", "*.example.org"]})),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &["example.com", "*.example.org", "8.8.8.8/32", "1.1.1.1/32"],
                deny: &[],
            }),
        },
        Case {
            name: "denyOut CIDR creates a blocklist",
            allow_internet_access: None,
            network: Some(json!({"denyOut": ["198.51.100.0/24"]})),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Allow,
                allow: &[],
                deny: &["198.51.100.0/24"],
            }),
        },
        Case {
            name: "allow_internet_access=true preserves real denyOut CIDRs",
            allow_internet_access: Some(true),
            network: Some(json!({"denyOut": ["198.51.100.0/24"]})),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Allow,
                allow: &[],
                deny: &["198.51.100.0/24"],
            }),
        },
        Case {
            name: "allow_internet_access=false strips E2B deny-all markers",
            allow_internet_access: Some(false),
            network: Some(json!({
                "allowOut": ["egress-proxy.example.test"],
                "denyOut": ["0.0.0.0/0", "::/0"]
            })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &["egress-proxy.example.test", "8.8.8.8/32", "1.1.1.1/32"],
                deny: &[],
            }),
        },
        Case {
            name: "implicit E2B deny-all markers create a default-deny allowlist",
            allow_internet_access: None,
            network: Some(json!({
                "allowOut": [
                    "egress-proxy.example.test",
                    "example-user-uploads.s3.amazonaws.com"
                ],
                "denyOut": ["0.0.0.0/0", "::/0"]
            })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &[
                    "egress-proxy.example.test",
                    "example-user-uploads.s3.amazonaws.com",
                    "8.8.8.8/32",
                    "1.1.1.1/32",
                ],
                deny: &[],
            }),
        },
        Case {
            name: "Explicit allow_internet_access=true still treats deny-all as an E2B marker",
            allow_internet_access: Some(true),
            network: Some(json!({
                "allowOut": [
                    "ism.bible",
                    "example-interpreter-files.s3.amazonaws.com",
                    "egress-proxy.example.test",
                    "git-proxy.example.test",
                    "example-user-uploads.s3.amazonaws.com",
                    "example-runtime-assets.s3.us-east-1.amazonaws.com"
                ],
                "denyOut": ["0.0.0.0/0"]
            })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &[
                    "ism.bible",
                    "example-interpreter-files.s3.amazonaws.com",
                    "egress-proxy.example.test",
                    "git-proxy.example.test",
                    "example-user-uploads.s3.amazonaws.com",
                    "example-runtime-assets.s3.us-east-1.amazonaws.com",
                    "8.8.8.8/32",
                    "1.1.1.1/32",
                ],
                deny: &[],
            }),
        },
        Case {
            name: "allow_internet_access=false preserves real denyOut CIDRs",
            allow_internet_access: Some(false),
            network: Some(json!({
                "allowOut": ["egress-proxy.example.test"],
                "denyOut": ["198.51.100.0/24"]
            })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &["egress-proxy.example.test", "8.8.8.8/32", "1.1.1.1/32"],
                deny: &["198.51.100.0/24"],
            }),
        },
        // Pins the two V1 corners the shared `ecw_egress_default` must preserve
        // (both were previously unpinned and silently changed once):
        // (1) a marker-only denyOut with no allowOut is a block-list →
        //     default-Allow, and the marker stays in `deny` (strip only runs
        //     under default-Deny). It must NOT flip to default-Deny.
        Case {
            name: "marker-only denyOut without allowOut stays a block-list (default-allow)",
            allow_internet_access: None,
            network: Some(json!({ "denyOut": ["0.0.0.0/0"] })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Allow,
                allow: &[],
                deny: &["0.0.0.0/0"],
            }),
        },
        // (2) a marker mixed with a real deny under an explicit internet-off is
        //     accepted (NOT rejected): default-Deny, markers stripped, the real
        //     deny kept. V1 tolerates the mixed form; only V2 rejects it.
        Case {
            name: "marker mixed with real deny under allow_internet_access=false is accepted",
            allow_internet_access: Some(false),
            network: Some(json!({
                "allowOut": ["egress-proxy.example.test"],
                "denyOut": ["0.0.0.0/0", "198.51.100.0/24"]
            })),
            expected: Some(ExpectedNetworkPolicy {
                default_action: EgressDefaultAction::Deny,
                allow: &["egress-proxy.example.test", "8.8.8.8/32", "1.1.1.1/32"],
                deny: &["198.51.100.0/24"],
            }),
        },
    ];

    for case in cases {
        let mut request = base_create_request();
        request.allow_internet_access = case.allow_internet_access;
        request.network = case.network;
        let translation = translate_create_request(
            request,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
        .unwrap_or_else(|error| panic!("{}: {error:?}", case.name));

        match (
            translation.native.network_policy.as_ref(),
            case.expected.as_ref(),
        ) {
            (None, None) => {}
            (Some(policy), Some(expected)) => {
                assert_eq!(
                    policy.default_action(),
                    expected.default_action,
                    "{}",
                    case.name
                );
                assert_eq!(
                    destination_set(
                        &policy
                            .egress
                            .allow
                            .iter()
                            .map(|allow| allow.destination().clone())
                            .collect::<Vec<_>>()
                    ),
                    string_set(expected.allow),
                    "{} allow",
                    case.name
                );
                assert_eq!(
                    destination_set(&policy.egress.deny),
                    string_set(expected.deny),
                    "{} deny",
                    case.name
                );
            }
            (None, Some(_)) => panic!("{}: missing network policy", case.name),
            (Some(policy), None) => panic!("{}: unexpected network policy {policy:?}", case.name),
        }
    }
}

#[test]
fn create_translation_maps_tls_interception_metadata() {
    use pplx_space_net_common::TlsInterception;

    struct Case {
        name: &'static str,
        marker: Option<&'static str>,
        resolved_policy: bool,
        expected: Result<Option<TlsInterception>, StatusCode>,
    }

    let cases = [
        Case {
            name: "missing marker defaults a resolved policy off",
            marker: None,
            resolved_policy: true,
            expected: Ok(Some(TlsInterception::Off)),
        },
        Case {
            name: "explicit off keeps a resolved policy off",
            marker: Some("off"),
            resolved_policy: true,
            expected: Ok(Some(TlsInterception::Off)),
        },
        Case {
            name: "on enables a resolved policy",
            marker: Some("on"),
            resolved_policy: true,
            expected: Ok(Some(TlsInterception::On)),
        },
        Case {
            name: "invalid value is a client error",
            marker: Some("enforce"),
            resolved_policy: true,
            expected: Err(StatusCode::BAD_REQUEST),
        },
        Case {
            name: "on without a resolved policy is a client error",
            marker: Some("on"),
            resolved_policy: false,
            expected: Err(StatusCode::BAD_REQUEST),
        },
        Case {
            name: "missing marker preserves no policy",
            marker: None,
            resolved_policy: false,
            expected: Ok(None),
        },
        Case {
            name: "explicit off preserves no policy",
            marker: Some("off"),
            resolved_policy: false,
            expected: Ok(None),
        },
    ];

    for case in cases {
        let mut request = base_create_request();
        if case.resolved_policy {
            request.allow_internet_access = Some(true);
        }
        if let Some(marker) = case.marker {
            request
                .metadata
                .insert("network.tls_interception".to_string(), marker.to_string());
        }

        match case.expected {
            Ok(expected) => {
                let translation = translate_create_request(
                    request,
                    pplx_space_public_api::limits::ResourceLimits::default(),
                )
                .unwrap_or_else(|error| panic!("{}: {error:?}", case.name));
                assert_eq!(
                    translation
                        .native
                        .network_policy
                        .as_ref()
                        .map(|policy| policy.tls_interception),
                    expected,
                    "{}",
                    case.name
                );
                if let Some(marker) = case.marker {
                    assert_eq!(
                        translation.native.metadata.get("network.tls_interception"),
                        Some(&SandboxMetadataValue::String(marker.to_string())),
                        "{} metadata",
                        case.name
                    );
                }
            }
            Err(status) => {
                let error = translate_create_request(
                    request,
                    pplx_space_public_api::limits::ResourceLimits::default(),
                )
                .unwrap_err();
                assert_eq!(error.status, status, "{}", case.name);
            }
        }
    }
}

#[test]
fn e2b_full_network_policy_translation() {
    use pplx_space_net_common::NetworkPolicyV1;
    let raw = serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": "sensor.example.com"}],
                   "deny": [{"ip": "192.0.2.1"}]},
        "tls_interception": "on",
        "tls_interception_exemptions": [{"domain": "sensor.example.com"}],
        "network_credential_rules": [{
            "rule_id": "api", "destination": {"exact_host": "api.example.com", "path_prefix": "/"},
            "credential_header_bindings": [{"header_name": "Authorization",
                "credential_reference_id": "018f1e9d-7b7a-7d3a-8000-000000000001"}],
            "supported_http_methods": ["GET"]
        }]
    })
    .to_string();
    let expected: NetworkPolicyV1 = serde_json::from_str(&raw).unwrap();
    let mut request = base_create_request();
    request
        .metadata
        .insert("network.policy".into(), raw.clone());
    request.metadata.insert("name".into(), "sample".into());
    let translated = translate_create_request(
        request.clone(),
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();
    assert_eq!(translated.native.network_policy, Some(expected));
    assert!(!translated.native.metadata.contains_key("network.policy"));
    assert_eq!(
        translated.native.metadata.get("name"),
        Some(&SandboxMetadataValue::String("sample".into()))
    );

    for conflict in [
        "network",
        "allow_internet_access",
        "network.tls_interception",
    ] {
        let mut conflicting = request.clone();
        match conflict {
            "network" => conflicting.network = Some(serde_json::json!({})),
            "allow_internet_access" => conflicting.allow_internet_access = Some(false),
            _ => {
                conflicting.metadata.insert(conflict.into(), "off".into());
            }
        }
        assert_eq!(
            translate_create_request(
                conflicting,
                pplx_space_public_api::limits::ResourceLimits::default()
            )
            .unwrap_err()
            .status,
            StatusCode::BAD_REQUEST
        );
    }
    for malformed in [
        "null",
        "[]",
        "{",
        r#"{"egress":{"default_action":"invalid"}}"#,
    ] {
        let mut invalid = request.clone();
        invalid
            .metadata
            .insert("network.policy".into(), malformed.into());
        assert_eq!(
            translate_create_request(
                invalid,
                pplx_space_public_api::limits::ResourceLimits::default()
            )
            .unwrap_err()
            .status,
            StatusCode::BAD_REQUEST
        );
    }
}

/// ECW refuses a forward rule while translating, before the create looks up
/// the template or materializes its owner.
#[test]
fn e2b_network_policy_with_forward_rules_is_refused_at_translation() {
    let mut request = base_create_request();
    request.metadata.insert(
        "network.policy".into(),
        serde_json::to_string(&crate::test_support::policy_with_egress_forward_rule()).unwrap(),
    );
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        crate::controllers::EGRESS_FORWARD_RULES_NOT_SUPPORTED
    );
}

#[tokio::test(flavor = "current_thread")]
async fn e2b_tls_interception_on_persists_and_reads_through_policy_api() -> TestResult {
    use pplx_space_net_common::{NetworkPolicyV1, TlsInterception};

    let mut request = base_create_request();
    request.allow_internet_access = Some(true);
    request
        .metadata
        .insert("network.tls_interception".to_string(), "on".to_string());
    let translated = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )?;
    let policy = translated
        .native
        .network_policy
        .expect("on must resolve to a concrete policy");
    assert_eq!(policy.tls_interception, TlsInterception::On);

    let db = pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    SandboxSeed::new(sandbox_id).create(&db.pool).await?;

    let state = AppState::from_pool(db.pool.clone()).await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox");
    state
        .sandbox_controller
        .set_network_policy(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            &sandbox,
            SandboxNetworkPolicyPatch::Set { policy },
            Some(1),
        )
        .await?;

    let response = crate::routes::public::network_policy::get_sandbox_network_policy(
        axum::extract::State(state),
        Extension(AuthOrg(seed_organization(&db.pool).await?)),
        axum::extract::Path(pplx_space_public_api::PublicSandboxId::from(sandbox_id).to_string()),
    )
    .await
    .expect("policy read");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    let persisted: NetworkPolicyV1 = serde_json::from_slice(&body)?;
    assert_eq!(persisted.tls_interception, TlsInterception::On);
    Ok(())
}

#[test]
fn create_translation_rejects_deny_out_domain_entries() {
    let mut request = base_create_request();
    request.network = Some(serde_json::json!({"denyOut": ["example.com"]}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn create_translation_requires_default_action_when_both_lists_set() {
    let mut request = base_create_request();
    request.network =
        Some(serde_json::json!({"allowOut": ["1.2.3.4/32"], "denyOut": ["5.6.7.8/32"]}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn create_translation_requires_default_action_when_deny_all_is_mixed_with_real_denies() {
    let mut request = base_create_request();
    request.network = Some(serde_json::json!({
        "allowOut": ["egress-proxy.example.test"],
        "denyOut": ["0.0.0.0/0", "198.51.100.0/24"]
    }));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn create_translation_rejects_invalid_egress_entry() {
    let mut request = base_create_request();
    request.network = Some(serde_json::json!({"allowOut": ["not a host"]}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn create_translation_rejects_unknown_network_field() {
    let mut request = base_create_request();
    request.network = Some(serde_json::json!({"allowIn": ["1.2.3.4/32"]}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        "unsupported network fields: allowIn; supported fields are allowPublicTraffic, allowOut, denyOut"
    );
}

#[test]
fn create_translation_rejects_unsupported_fields() {
    let mut request = base_create_request();
    request.secure = Some(true);
    request.allow_internet_access = Some(false);
    request.mcp = Some(serde_json::json!({"servers": []}));
    request.volume_mounts = vec![crate::e2b::schema::SandboxVolumeMountE2b {
        name: "vol".to_string(),
        path: "/workspace".to_string(),
    }];
    request.auto_pause_memory = Some(false);
    request.iam = Some(serde_json::json!({"role": "example"}));
    let error = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        "unsupported sandbox create parameters: mcp, volumeMounts, autoPauseMemory=false, iam"
    );

    let mut compatible = base_create_request();
    compatible.auto_pause_memory = Some(true);
    translate_create_request(
        compatible,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .expect("memory snapshots are the supported default");
}

/// An ECW list page stops at the list byte budget, returning at least one
/// sandbox, and still sets `x-next-token`, which following visits every
/// sandbox once. ECW create stores metadata without size limits.
#[tokio::test]
async fn sandbox_list_pages_stop_at_the_byte_budget() -> TestResult {
    use crate::controllers::sandbox::list_page::TEST_SANDBOX_LIST_PAGE_BYTES;
    // An eighth of the budget, as 1 MiB is of the production one.
    const UNIT: usize = TEST_SANDBOX_LIST_PAGE_BYTES as usize / 8;
    let db = pg_test_db().await?;
    let org = seed_organization(&db.pool).await?;
    // Newest first: one row over the whole budget, four three-unit rows, then
    // two small ones. They are suspended, which ECW lists as paused.
    let sizes = std::iter::once(9 * UNIT)
        .chain(std::iter::repeat_n(3 * UNIT, 4))
        .chain(std::iter::repeat_n(16, 2));
    let rows: Vec<_> = sizes.map(|size| (SandboxId::new(), size)).collect();
    // Created oldest first, so the list's newest-first order is `rows`'.
    for (sandbox_id, size) in rows.iter().rev() {
        SandboxSeed {
            metadata: [(
                "legacy".to_string(),
                SandboxMetadataValue::String("m".repeat(*size)),
            )]
            .into(),
            network_policy_override: Some(serde_json::to_value(
                pplx_space_net_common::NetworkPolicyV1::default(),
            )?),
            ..SandboxSeed::new(*sandbox_id)
        }
        .create(&db.pool)
        .await?;
        drive_sandbox_to(&db.pool, *sandbox_id, "suspended", None).await?;
    }
    // Time passing: each row created a second before the one listed ahead of
    // it, so the order is the fixture's and not the database clock's.
    let newest = OffsetDateTime::from_unix_timestamp(1_800_000_000)?;
    for (offset, (sandbox_id, _)) in rows.iter().enumerate() {
        pplx_space_sandbox_test_fixtures::aged::created_at(
            &db.pool,
            *sandbox_id,
            newest - time::Duration::seconds(offset as i64),
        )
        .await?;
    }
    let expected: Vec<_> = rows.iter().map(|(id, _)| id.to_string()).collect();
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.sandbox_controller.list_page_max_bytes = TEST_SANDBOX_LIST_PAGE_BYTES;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let mut pages = Vec::new();
    let mut next_token: Option<String> = None;
    loop {
        let uri = match &next_token {
            Some(token) => format!("/sandboxes?limit=1000&nextToken={token}"),
            None => "/sandboxes?limit=1000".to_string(),
        };
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        next_token = response
            .headers()
            .get(super::lifecycle::NEXT_TOKEN_HEADER)
            .map(|value| value.to_str().map(str::to_owned))
            .transpose()?;
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
        let ids = body
            .as_array()
            .ok_or("list body is an array")?
            .iter()
            .map(|item| item["sandboxID"].as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .ok_or("listed sandboxes carry an ID")?;
        pages.push(ids);
        assert!(pages.len() <= 8, "the cursor stopped advancing");
        if next_token.is_none() {
            break;
        }
    }

    // The oversized row comes back alone; three-unit rows fit two to a page,
    // and the small rows fit beside the last two.
    assert_eq!(
        pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    assert_eq!(pages.concat(), expected);
    Ok(())
}

#[test]
fn create_translation_rejects_nul_in_metadata_and_env() {
    let entry = |key: &str, value: &str| StringMap::from([(key.to_string(), value.to_string())]);
    for (metadata, env_vars, message) in [
        (
            entry("a\0b", "v"),
            StringMap::new(),
            "metadata must not contain NUL",
        ),
        (
            entry("k", "a\0b"),
            StringMap::new(),
            "metadata must not contain NUL",
        ),
        (
            StringMap::new(),
            entry("A\0B", "v"),
            "envVars must not contain NUL",
        ),
        (
            StringMap::new(),
            entry("K", "a\0b"),
            "envVars must not contain NUL",
        ),
    ] {
        let mut request = base_create_request();
        request.metadata = metadata;
        request.env_vars = env_vars;
        let error = translate_create_request(
            request,
            pplx_space_public_api::limits::ResourceLimits::default(),
        )
        .unwrap_err();

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.message, message);
    }
}

#[test]
fn lifecycle_requests_reject_only_unsupported_parameter_values() {
    let pause_error = validate_pause_request(Some(SandboxPauseRequestE2b {
        memory: Some(false),
    }))
    .unwrap_err();
    assert_eq!(pause_error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        pause_error.message,
        "unsupported sandbox pause parameter: memory=false"
    );

    validate_connect_request(Some(ConnectSandboxRequestE2b {
        timeout: Some(300),
        memory: Some(true),
    }))
    .expect("memory restore is supported");
    let connect_error = validate_connect_request(Some(ConnectSandboxRequestE2b {
        timeout: Some(300),
        memory: Some(false),
    }))
    .unwrap_err();
    assert_eq!(
        connect_error.message,
        "unsupported sandbox connect parameter: memory=false"
    );

    let resume_error = validate_resume_request(Some(SandboxResumeRequestE2b {
        timeout: Some(300),
        auto_pause: Some(true),
        memory: Some(false),
    }))
    .unwrap_err();
    assert_eq!(
        resume_error.message,
        "unsupported sandbox resume parameter: memory=false"
    );

    let refresh_error =
        validate_refresh_request(Some(SandboxRefreshRequestE2b { duration: Some(60) }))
            .unwrap_err();
    assert_eq!(refresh_error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refresh_error.message,
        "unsupported sandbox refresh parameter: duration"
    );
}

#[test]
fn list_reports_spec_fields_that_space_cannot_honor() {
    let error = validate_list_query(&SandboxListQueryE2b {
        limit: None,
        next_token: None,
        state: None,
        metadata: None,
        order: Some("asc".to_string()),
        started_after: Some("2026-01-01T00:00:00Z".to_string()),
        template: Some("seed".to_string()),
    })
    .unwrap_err();
    assert_eq!(
        error.message,
        "unsupported sandbox list parameters: order, startedAfter, template"
    );
}

#[test]
fn create_translation_maps_pause_and_resume_policy() {
    let mut request = base_create_request();
    request.timeout = Some(45);
    request.auto_pause = Some(true);
    request.auto_resume = Some(serde_json::json!({"enabled": true}));
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let lifecycle = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(e2b_lifecycle_config_from_policy)
        .expect("translated auto lifecycle");
    let stage = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(|policy| policy.stages.first())
        .expect("access idle stage");
    assert_eq!(lifecycle.timeout_secs, 45);
    assert!(lifecycle.auto_pause);
    assert!(lifecycle.auto_resume);
    assert!(translation.native.wait_until_ready);
    assert_eq!(
        stage.action,
        pplx_space_auto_lifecycle::AutoLifecycleIdleAction::Suspend
    );
}

#[test]
fn create_translation_treats_empty_auto_resume_object_as_disabled() {
    let mut request = base_create_request();
    request.timeout = Some(45);
    request.auto_pause = Some(true);
    request.auto_resume = Some(serde_json::json!({}));
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let lifecycle = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(e2b_lifecycle_config_from_policy)
        .expect("translated auto lifecycle");
    assert_eq!(lifecycle.timeout_secs, 45);
    assert!(lifecycle.auto_pause);
    assert!(!lifecycle.auto_resume);
    assert!(translation.native.wait_until_ready);
}

#[test]
fn create_translation_treats_null_auto_resume_as_disabled() {
    let mut request = base_create_request();
    request.timeout = Some(45);
    request.auto_pause = Some(true);
    request.auto_resume = Some(serde_json::Value::Null);
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    let lifecycle = translation
        .native
        .auto_lifecycle
        .as_ref()
        .and_then(e2b_lifecycle_config_from_policy)
        .expect("translated auto lifecycle");
    assert_eq!(lifecycle.timeout_secs, 45);
    assert!(lifecycle.auto_pause);
    assert!(!lifecycle.auto_resume);
    assert!(translation.native.wait_until_ready);
}

#[test]
fn e2b_policy_can_disable_auto_resume_while_still_auto_pausing() {
    let policy = e2b_auto_lifecycle_policy(ECW_RESPONSE_DEFAULT_TIMEOUT_SECS, true, false);
    let lifecycle = e2b_lifecycle_config_from_policy(&policy).expect("e2b lifecycle");

    assert_eq!(lifecycle.timeout_secs, ECW_RESPONSE_DEFAULT_TIMEOUT_SECS);
    assert!(lifecycle.auto_pause);
    assert!(!lifecycle.auto_resume);
    assert!(policy.wake.on.is_empty());
}

#[test]
fn e2b_refresh_preserves_non_e2b_policy() {
    assert!(e2b_policy_for_refresh(&AutoLifecyclePolicy::disabled()).is_none());
}

#[test]
fn e2b_refresh_treats_stop_action_as_non_e2b_policy() {
    let mut policy = e2b_auto_lifecycle_policy(45, false, false);
    policy.stages[0].action = AutoLifecycleIdleAction::Stop;

    assert!(e2b_lifecycle_config_from_policy(&policy).is_none());
    assert!(e2b_policy_for_refresh(&policy).is_none());
}

#[test]
fn e2b_resume_honors_timeout_and_auto_pause() {
    let current = e2b_auto_lifecycle_policy(45, false, false);
    let updated = e2b_policy_for_resume_update(&current, Some(120), Some(true))
        .expect("resume fields should update policy");
    let lifecycle = e2b_lifecycle_config_from_policy(&updated).expect("e2b lifecycle");

    assert_eq!(lifecycle.timeout_secs, 120);
    assert!(lifecycle.auto_pause);
    assert!(!lifecycle.auto_resume);
}

#[test]
fn e2b_resume_and_refresh_keep_trailing_delete_stage() {
    let current = crate::e2b::access_idle_policy_with_delete(45, true, true, Some(3_600));
    let resumed = e2b_policy_for_resume_update(&current, Some(120), None)
        .expect("timeout should update policy");
    assert_eq!(
        resumed,
        crate::e2b::access_idle_policy_with_delete(120, true, true, Some(3_600))
    );
    assert_eq!(e2b_policy_for_refresh(&current), Some(current));
}

#[test]
fn e2b_timeout_update_preserves_e2b_pause_resume_flags() {
    let policy = e2b_auto_lifecycle_policy(45, true, true);
    let updated = crate::e2b::policy_for_timeout_update(&policy, 120);
    let lifecycle = e2b_lifecycle_config_from_policy(&updated).expect("e2b lifecycle");

    assert_eq!(lifecycle.timeout_secs, 120);
    assert!(lifecycle.auto_pause);
    assert!(lifecycle.auto_resume);
}

#[test]
fn e2b_runtime_unreachable_touch_is_not_a_delivery() {
    assert_eq!(
        classify_touch(Some(AutoLifecycleTouchOutcome::RuntimeUnreachable)),
        LiveKeepaliveTouchOutcome::RuntimeUnreachable
    );
}

#[test]
fn e2b_transport_unavailable_touch_is_not_a_delivery() {
    assert_eq!(
        classify_touch(Some(AutoLifecycleTouchOutcome::TransportUnavailable)),
        LiveKeepaliveTouchOutcome::TransportUnavailable
    );
}

#[test]
fn e2b_not_started_touch_is_not_a_delivery() {
    assert_eq!(
        classify_touch(Some(AutoLifecycleTouchOutcome::NotStarted)),
        LiveKeepaliveTouchOutcome::NotStarted
    );
}

#[test]
fn e2b_applied_touch_is_delivered() {
    assert_eq!(
        classify_touch(Some(AutoLifecycleTouchOutcome::Applied)),
        LiveKeepaliveTouchOutcome::Delivered
    );
}

#[test]
fn e2b_already_current_touch_is_delivered() {
    assert_eq!(
        classify_touch(Some(AutoLifecycleTouchOutcome::AlreadyCurrent)),
        LiveKeepaliveTouchOutcome::Delivered
    );
}

#[test]
fn e2b_touch_on_not_running_sandbox_is_delivered() {
    // Not Running: no touch was attempted; the deadline applies on the next restore.
    assert_eq!(classify_touch(None), LiveKeepaliveTouchOutcome::Delivered);
}

#[test]
fn e2b_pause_and_resume_actions_use_suspend_and_restore() {
    use crate::controllers::sandbox::lifecycle::SandboxAction;
    assert_eq!(e2b_native_pause_action(), SandboxAction::Suspend);
    assert_eq!(e2b_native_resume_action(), SandboxAction::Restore);
}

#[test]
fn request_client_id_reads_header_case_insensitively() {
    let mut headers = HeaderMap::new();
    headers.insert("X-Client-ID", "scheduled-client".parse().unwrap());
    assert_eq!(
        request_client_id(&headers),
        Some("scheduled-client".to_string())
    );

    // HTTP header names are case-insensitive, so any casing resolves.
    let mut lower = HeaderMap::new();
    lower.insert("x-client-id", "cleanup".parse().unwrap());
    assert_eq!(request_client_id(&lower), Some("cleanup".to_string()));
}

#[test]
fn request_client_id_trims_and_treats_blank_as_absent() {
    let mut padded = HeaderMap::new();
    padded.insert("x-client-id", "  example-client  ".parse().unwrap());
    assert_eq!(
        request_client_id(&padded),
        Some("example-client".to_string())
    );

    let mut blank = HeaderMap::new();
    blank.insert("x-client-id", "   ".parse().unwrap());
    assert_eq!(request_client_id(&blank), None);

    assert_eq!(request_client_id(&HeaderMap::new()), None);
}

#[test]
fn connect_wakes_when_persisted_lifecycle_requires_restore() {
    let mut sandbox = test_sandbox();
    let mut native = native_sandbox_response(sandbox.id);

    for lifecycle in ["suspended", "restoring"] {
        sandbox.lifecycle = lifecycle.to_string();
        native.set_state(SandboxStateInput::new(
            Some(lifecycle.to_string()),
            Some("started".to_string()),
        ));
        assert!(should_wake_on_connect(&sandbox, &native), "{lifecycle}");
    }
}

#[test]
fn connect_wake_decision_keeps_running_sandbox_running() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "started".to_string();
    let native = native_sandbox_response(sandbox.id);

    assert!(!should_wake_on_connect(&sandbox, &native));
}

#[test]
fn connect_ensures_usable_pod_for_every_running_shape() {
    let mut native = native_sandbox_response(SandboxId::new());

    assert!(should_ensure_usable_pod_on_connect(&native));

    native.set_state(SandboxStateInput::stored("restoring"));
    assert!(should_ensure_usable_pod_on_connect(&native));

    native.set_state(SandboxStateInput::stored("paused"));
    assert!(!should_ensure_usable_pod_on_connect(&native));

    native.set_state(SandboxStateInput::stored("failed"));
    assert!(!should_ensure_usable_pod_on_connect(&native));
}

#[test]
fn connect_touch_preserves_legacy_paths() {
    let native = native_sandbox_response(SandboxId::new());
    let disabled = AutoLifecyclePolicy::disabled();
    let e2b_policy = e2b_auto_lifecycle_policy(90, true, false);

    assert!(should_touch_on_connect(&disabled, Some(90), &native));
    assert!(should_touch_on_connect(&e2b_policy, None, &native));
    assert!(should_touch_on_connect(&disabled, None, &native));
}

#[test]
fn connect_touch_recovery_wakes_paused_state_without_retrying() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "suspended".to_string();
    let mut native = native_sandbox_response(sandbox.id);
    native.set_state(SandboxStateInput::new(
        Some("suspended".to_string()),
        Some("started".to_string()),
    ));

    assert_eq!(
        connect_touch_recovery(
            LiveKeepaliveTouchOutcome::RuntimeUnreachable,
            &sandbox,
            &native,
            2
        ),
        ConnectTouchRecovery::Wake
    );
    assert_eq!(
        connect_touch_recovery(LiveKeepaliveTouchOutcome::Delivered, &sandbox, &native, 2),
        ConnectTouchRecovery::Continue
    );

    sandbox.lifecycle = "started".to_string();
    native.set_state(SandboxStateInput::new(
        Some("started".to_string()),
        Some("started".to_string()),
    ));
    assert_eq!(
        connect_touch_recovery(
            LiveKeepaliveTouchOutcome::RuntimeUnreachable,
            &sandbox,
            &native,
            2
        ),
        ConnectTouchRecovery::Retry
    );
}

#[test]
fn unreachable_connect_touch_retries_only_running_state_with_budget() {
    let mut native = native_sandbox_response(SandboxId::new());

    assert!(can_retry_unreachable_connect_touch(&native, 1));
    assert!(!can_retry_unreachable_connect_touch(&native, 0));

    native.set_state(SandboxStateInput::stored("paused"));
    assert!(!can_retry_unreachable_connect_touch(&native, 1));
}

#[test]
fn connect_touch_recovery_wakes_running_state_after_unreachable_retries_are_spent() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "started".to_string();
    let native = native_sandbox_response(sandbox.id);

    let recovery = connect_touch_recovery(
        LiveKeepaliveTouchOutcome::RuntimeUnreachable,
        &sandbox,
        &native,
        0,
    );

    assert_eq!(recovery, ConnectTouchRecovery::Wake);
}

#[test]
fn connect_touch_transport_outage_fails_fast_instead_of_waking() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "started".to_string();
    let native = native_sandbox_response(sandbox.id);

    let recovery = connect_touch_recovery(
        LiveKeepaliveTouchOutcome::TransportUnavailable,
        &sandbox,
        &native,
        2,
    );

    assert_eq!(recovery, ConnectTouchRecovery::Timeout);
}

#[test]
fn connect_touch_recovery_wakes_running_state_after_not_started_touch() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "started".to_string();
    let native = native_sandbox_response(sandbox.id);

    let recovery =
        connect_touch_recovery(LiveKeepaliveTouchOutcome::NotStarted, &sandbox, &native, 2);

    assert_eq!(recovery, ConnectTouchRecovery::Wake);
}

#[test]
fn connect_touch_recovery_joins_active_recovery_after_not_started_touch() {
    for lifecycle in [SandboxLifecycle::Started, SandboxLifecycle::Restoring] {
        let mut sandbox = test_sandbox();
        sandbox.lifecycle = lifecycle.to_string();
        let mut native = native_sandbox_response(sandbox.id);
        native.set_state(SandboxStateInput::new(
            Some(lifecycle.to_string()),
            Some("stopped".to_string()),
        ));

        let recovery =
            connect_touch_recovery(LiveKeepaliveTouchOutcome::NotStarted, &sandbox, &native, 2);

        assert_eq!(
            recovery,
            ConnectTouchRecovery::Wake,
            "{lifecycle} recovery should be joined"
        );
    }
}

#[test]
fn connect_touch_recovery_does_not_wake_teardown_state() {
    let mut native = native_sandbox_response(SandboxId::new());
    native.set_state(SandboxStateInput::stored("deleting"));
    let mut paused_native = native_sandbox_response(SandboxId::new());
    paused_native.set_state(SandboxStateInput::stored("paused"));

    for lifecycle in ["stopping", "deleting", "deleted"] {
        let mut sandbox = test_sandbox();
        sandbox.lifecycle = lifecycle.to_string();

        assert_eq!(
            connect_touch_recovery(LiveKeepaliveTouchOutcome::NotStarted, &sandbox, &native, 0),
            ConnectTouchRecovery::Timeout,
            "{lifecycle} should not be woken by connect recovery"
        );
        assert_eq!(
            connect_touch_recovery(
                LiveKeepaliveTouchOutcome::RuntimeUnreachable,
                &sandbox,
                &native,
                0
            ),
            ConnectTouchRecovery::Timeout,
            "{lifecycle} should not be woken by connect recovery"
        );
        assert_eq!(
            connect_touch_recovery(
                LiveKeepaliveTouchOutcome::RuntimeUnreachable,
                &sandbox,
                &paused_native,
                0
            ),
            ConnectTouchRecovery::Timeout,
            "{lifecycle} should not be woken by paused-state connect recovery"
        );
    }
}

/// Connect re-reads the row before a retried touch: a delete tombstone is
/// gone there too, while a teardown still in flight is not ready yet.
#[test]
fn connect_teardown_check_answers_tombstones_not_found() {
    for (lifecycle, expected_status, expected_message, expected_kind) in [
        (
            "deleted",
            StatusCode::NOT_FOUND,
            "Sandbox not found",
            ResponseKind::Validation,
        ),
        (
            "stopped",
            StatusCode::NOT_FOUND,
            "Sandbox not found",
            ResponseKind::Validation,
        ),
        (
            "stopping",
            StatusCode::CONFLICT,
            "Sandbox is not running",
            ResponseKind::RouteNotReady,
        ),
        (
            "deleting",
            StatusCode::CONFLICT,
            "Sandbox is not running",
            ResponseKind::RouteNotReady,
        ),
        (
            "failed",
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to place sandbox",
            ResponseKind::Admission,
        ),
        (
            "quarantined",
            StatusCode::CONFLICT,
            "Sandbox is unavailable",
            ResponseKind::RouteUnavailable,
        ),
    ] {
        let mut sandbox = test_sandbox();
        sandbox.lifecycle = lifecycle.to_string();

        let error = teardown_lifecycle_connect_error(&sandbox)
            .unwrap_or_else(|| panic!("{lifecycle} must refuse connect"));
        assert_eq!(error.status, expected_status, "{lifecycle}");
        assert_eq!(error.message, expected_message, "{lifecycle}");
        assert_eq!(error.kind, expected_kind, "{lifecycle}");
        assert_eq!(error.retry_after(), None, "{lifecycle}");
    }
}

#[test]
fn not_started_connect_touch_can_wake_refetched_paused_state() {
    let mut sandbox = test_sandbox();
    sandbox.lifecycle = "suspended".to_string();
    let native = native_sandbox_response(sandbox.id);

    assert_eq!(
        connect_touch_recovery(LiveKeepaliveTouchOutcome::NotStarted, &sandbox, &native, 2),
        ConnectTouchRecovery::Wake
    );
}

#[test]
fn create_translation_allows_session_metadata() {
    let mut request = base_create_request();
    request.template_id = Some("app-runtime".to_string());
    request.metadata = StringMap::from([(String::from("session_id"), String::from("session-123"))]);
    let translation = translate_create_request(
        request,
        pplx_space_public_api::limits::ResourceLimits::default(),
    )
    .unwrap();

    assert_eq!(translation.template_id, "app-runtime");
    assert_eq!(
        translation
            .native
            .template
            .as_ref()
            .map(|template| template.name().as_str()),
        Some("app-runtime")
    );
    assert_eq!(translation.native.name, None);
}

#[test]
fn sandbox_response_uses_ecw_host_domain() {
    let native = native_sandbox_response(SandboxId::new());
    let response = build_sandbox_response(
        &test_ecw_credential_keyring(),
        &native,
        "seed".to_string(),
        Some(TEST_ECW_HOST.to_string()),
        pplx_space_sandbox_model::EcwCredentialEpoch::new(1).unwrap(),
    );

    assert_eq!(response.domain.as_deref(), Some(TEST_ECW_HOST));
}

#[test]
fn ecw_host_alias_selects_alias_response_domain() {
    let config = test_ecw_host_config();
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, TEST_ECW_ALIAS_API_HOST.parse().unwrap());

    let pair = config
        .api_pair_for_headers(&headers)
        .expect("alias API host should match");
    let native = native_sandbox_response(SandboxId::new());
    let response = build_sandbox_response(
        &test_ecw_credential_keyring(),
        &native,
        "seed".to_string(),
        Some(pair.host),
        pplx_space_sandbox_model::EcwCredentialEpoch::new(1).unwrap(),
    );
    assert_eq!(response.domain.as_deref(), Some(TEST_ECW_ALIAS_HOST));
}

#[tokio::test]
async fn metadata_query_supports_sdk_encoded_strings() {
    use axum::extract::FromRequestParts;

    // SDK wire queries include the HTTP query layer around two component
    // encoding layers. Expected strings are the caller's original metadata.
    for (query, key, value) in [
        ("metadata=image%3Dpython%25253A3.11", "image", "python:3.11"),
        (
            "metadata=user%3Dalice%252540example.com",
            "user",
            "alice@example.com",
        ),
        ("metadata=path%3D%252Ftmp%252Fa%252520b", "path", "/tmp/a b"),
        (
            "metadata=key%252526%25253D%25252B%3Dvalue%252526%25253D%25252B",
            "key&=+",
            "value&=+",
        ),
        ("metadata=unicode%3Dcaf%2525C3%2525A9", "unicode", "café"),
        ("metadata=literal%3D%2525253A", "literal", "%3A"),
        ("metadata=literal%3D%252525253A", "literal", "%253A"),
        ("metadata=empty%3D", "empty", ""),
        ("metadata=value%3D%252525", "value", "%"),
        ("metadata=value%3D%2525252G", "value", "%2G"),
        // Direct clients can use unescaped or singly encoded values too.
        ("metadata=image%3Dpython%3A3.11", "image", "python:3.11"),
        ("metadata=value%3Da%2526b%253Dc%252Bd", "value", "a&b=c+d"),
    ] {
        let (mut parts, _) = Request::builder()
            .uri(format!("/v2/sandboxes?{query}"))
            .body(())
            .unwrap()
            .into_parts();
        let E2bQuery(query) = E2bQuery::<SandboxListQueryE2b>::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        assert_eq!(
            parse_metadata_query(query.metadata.as_deref()).unwrap(),
            vec![(key.to_owned(), value.to_owned())],
        );
    }
    assert_eq!(
        parse_metadata_query(Some("name=session-123&user=abc")).unwrap(),
        vec![
            ("name".into(), "session-123".into()),
            ("user".into(), "abc".into())
        ],
    );
    for metadata in [None, Some("")] {
        assert!(parse_metadata_query(metadata).unwrap().is_empty());
    }
    for invalid in ["invalid", "value=%FF", "value=%25FF", "%FF=value"] {
        let err = parse_metadata_query(Some(invalid)).unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }
}

#[test]
fn metadata_query_rejects_duplicate_keys() {
    // JSONB containment is single-value per key. Silently collapsing
    // `env=prod&env=staging` to the last entry would drop a caller-supplied
    // predicate before the SQL `@>` runs, so we reject it explicitly at the
    // boundary.
    for metadata in [
        "env=prod&env=staging",
        "env=prod&%65nv=staging",
        "env=prod&%2565nv=staging",
    ] {
        let err = parse_metadata_query(Some(metadata))
            .expect_err("duplicate decoded keys must be rejected");
        assert!(err.message.contains("duplicate metadata key"), "{err:?}");
    }
}

#[test]
fn state_filter_accepts_running_and_paused() {
    let states = parse_state_filter(Some("running,paused")).unwrap();

    assert_eq!(
        states,
        vec![SandboxStateE2b::Running, SandboxStateE2b::Paused]
    );
    parse_state_filter(Some("stopped")).unwrap_err();
}

#[test]
fn metadata_filter_jsonb_round_trips_typed_values() {
    // No filter -> None.
    assert!(build_metadata_filter_jsonb(&[]).is_none());

    // String, integer, and boolean values must serialize to the same shape
    // that `e2b_metadata_value_to_native` produced when the row was created,
    // otherwise `metadata @> $1::jsonb` won't match. The conversion follows
    // the same rules: "true"/"false" -> bool, parseable i64 -> number,
    // everything else -> string.
    let filters = vec![
        ("name".to_string(), "session-123".to_string()),
        ("count".to_string(), "3".to_string()),
        ("active".to_string(), "true".to_string()),
    ];
    let value = build_metadata_filter_jsonb(&filters).expect("non-empty filter");
    let object = value.as_object().expect("object");
    assert_eq!(object.get("name"), Some(&json!("session-123")));
    assert_eq!(object.get("count"), Some(&json!(3)));
    assert_eq!(object.get("active"), Some(&json!(true)));
}

#[test]
fn list_cursor_round_trip_preserves_keyset() {
    let sandbox = test_sandbox();
    let token = encode_list_cursor(&sandbox);
    let decoded = decode_list_cursor(&token).unwrap();
    assert_eq!(decoded.id, sandbox.id);
    assert_eq!(decoded.created_at, sandbox.created_at);
}

#[test]
fn list_cursor_rejects_invalid_tokens() {
    // Not base64.
    decode_list_cursor("not a token").unwrap_err();
    // Base64 of a string that isn't `<rfc3339>:<uuid>`.
    let garbage = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"garbage");
    decode_list_cursor(&garbage).unwrap_err();
    // Valid timestamp with a non-UUID id.
    let bad_id =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"2026-04-29T12:00:00Z:not-a-uuid");
    decode_list_cursor(&bad_id).unwrap_err();
}

#[test]
fn native_state_translation_hides_terminal_sandboxes() {
    for lifecycle in ["stopped", "failed", "quarantined"] {
        let mut sandbox = native_sandbox_response(SandboxId::new());
        sandbox.set_state(SandboxStateInput::stored(lifecycle));

        assert_eq!(translate_sandbox_state(&sandbox), None);
    }
}

#[tokio::test]
async fn failed_terminal_state_detail_serializes_failed_and_recover_mapper_fails_to_place() {
    let detail_sandbox = test_sandbox();
    let mut sandbox = native_sandbox_response(detail_sandbox.id);
    sandbox.set_state(SandboxStateInput::stored("failed"));

    let detail = build_detail_sandbox(
        &test_ecw_credential_keyring(),
        &detail_sandbox,
        &sandbox,
        Some(TEST_ECW_HOST.to_string()),
    )
    .expect("failed detail sandbox should serialize");
    assert_eq!(detail.state, SandboxStateE2b::Failed);

    let response = terminal_sandbox_error(&sandbox).into_response();

    assert_e2b_error_response(
        response,
        StatusCode::INTERNAL_SERVER_ERROR,
        500,
        "Failed to place sandbox",
        "failed terminal read",
    )
    .await;

    let mut quarantined = native_sandbox_response(detail_sandbox.id);
    quarantined.set_state(SandboxStateInput::new(
        Some("quarantined".to_string()),
        Some("started".to_string()),
    ));
    let detail = build_detail_sandbox(
        &test_ecw_credential_keyring(),
        &detail_sandbox,
        &quarantined,
        Some(TEST_ECW_HOST.to_string()),
    )
    .expect("quarantined detail sandbox should serialize");
    assert_eq!(detail.state, SandboxStateE2b::Failed);

    let err = terminal_sandbox_error(&quarantined);
    assert_eq!(
        err.classification_for_test(),
        (ResponseOrigin::Cluster, ResponseKind::RouteUnavailable)
    );
    assert_eq!(err.retry_after(), None);
    let response = err.into_response();
    assert!(
        response.headers().get(header::RETRY_AFTER).is_none(),
        "quarantined terminal read must not send Retry-After"
    );
    assert_e2b_error_response(
        response,
        StatusCode::CONFLICT,
        409,
        "Sandbox is unavailable",
        "quarantined terminal read with resident observed started status",
    )
    .await;
}

#[tokio::test]
async fn stopped_terminal_state_stays_not_found() {
    let mut sandbox = native_sandbox_response(SandboxId::new());
    sandbox.set_state(SandboxStateInput::stored("stopped"));

    let response = terminal_sandbox_error(&sandbox).into_response();

    assert_e2b_error_response(
        response,
        StatusCode::NOT_FOUND,
        404,
        "Sandbox not found",
        "stopped terminal read",
    )
    .await;
}

#[tokio::test]
async fn unknown_terminal_state_defaults_to_not_found() {
    let mut sandbox = native_sandbox_response(SandboxId::new());
    sandbox.set_state(SandboxStateInput::stored("lost"));

    let response = terminal_sandbox_error(&sandbox).into_response();

    assert_e2b_error_response(
        response,
        StatusCode::NOT_FOUND,
        404,
        "Sandbox not found",
        "unknown terminal read",
    )
    .await;
}

#[derive(Clone, Copy)]
enum ConnectRouteActiveNode {
    None,
    ReadyWorker,
    MissingWorker,
}

#[derive(Clone, Copy)]
enum ConnectRouteExpectation {
    Success(StatusCode),
    Error(StatusCode),
}

#[derive(Clone, Copy)]
struct ConnectRouteDbShape {
    label: &'static str,
    lifecycle: &'static str,
    placement: &'static str,
    active_node: ConnectRouteActiveNode,
    observed_status: Option<&'static str>,
    preload_runtime: bool,
    expectation: ConnectRouteExpectation,
}

impl ConnectRouteDbShape {
    fn ok(
        label: &'static str,
        lifecycle: &'static str,
        placement: &'static str,
        active_node: ConnectRouteActiveNode,
    ) -> Self {
        Self::new(
            label,
            lifecycle,
            placement,
            active_node,
            ConnectRouteExpectation::Success(StatusCode::OK),
        )
    }

    fn error(
        label: &'static str,
        lifecycle: &'static str,
        placement: &'static str,
        active_node: ConnectRouteActiveNode,
        status: StatusCode,
    ) -> Self {
        Self::new(
            label,
            lifecycle,
            placement,
            active_node,
            ConnectRouteExpectation::Error(status),
        )
    }

    fn service_unavailable(
        label: &'static str,
        lifecycle: &'static str,
        placement: &'static str,
        active_node: ConnectRouteActiveNode,
    ) -> Self {
        Self::new(
            label,
            lifecycle,
            placement,
            active_node,
            ConnectRouteExpectation::Error(StatusCode::SERVICE_UNAVAILABLE),
        )
    }

    fn with_observed_status(mut self, observed_status: &'static str) -> Self {
        self.observed_status = Some(observed_status);
        self
    }

    fn with_preloaded_runtime(mut self) -> Self {
        self.preload_runtime = true;
        self
    }

    fn new(
        label: &'static str,
        lifecycle: &'static str,
        placement: &'static str,
        active_node: ConnectRouteActiveNode,
        expectation: ConnectRouteExpectation,
    ) -> Self {
        Self {
            label,
            lifecycle,
            placement,
            active_node,
            observed_status: None,
            preload_runtime: false,
            expectation,
        }
    }
}

#[derive(Clone, Copy)]
struct ConnectRouteRequestShape {
    label: &'static str,
    body: Option<&'static str>,
}

/// A connect request's shape, and the deadline extension it asks for.
#[derive(Debug)]
struct ConnectDeadlineCase {
    label: &'static str,
    path_prefix: &'static str,
    body: Option<&'static str>,
    requested_timeout_secs: Option<u32>,
}

#[rstest::rstest]
#[case::legacy_empty_body(ConnectDeadlineCase {
    label: "legacy empty body",
    path_prefix: "",
    body: None,
    requested_timeout_secs: None,
})]
#[case::legacy_empty_object(ConnectDeadlineCase {
    label: "legacy empty object",
    path_prefix: "",
    body: Some("{}"),
    requested_timeout_secs: None,
})]
#[case::v2_empty_body(ConnectDeadlineCase {
    label: "v2 empty body",
    path_prefix: "/v2",
    body: None,
    requested_timeout_secs: Some(300),
})]
#[case::v2_empty_object(ConnectDeadlineCase {
    label: "v2 empty object",
    path_prefix: "/v2",
    body: Some("{}"),
    requested_timeout_secs: Some(300),
})]
#[case::v2_explicit_default(ConnectDeadlineCase {
    label: "v2 explicit default",
    path_prefix: "/v2",
    body: Some(r#"{"timeout":300}"#),
    requested_timeout_secs: Some(300),
})]
#[case::v2_explicit_shorter_timeout(ConnectDeadlineCase {
    label: "v2 explicit shorter timeout",
    path_prefix: "/v2",
    body: Some(r#"{"timeout":60}"#),
    requested_timeout_secs: Some(60),
})]
#[case::legacy_explicit_default(ConnectDeadlineCase {
    label: "legacy explicit default",
    path_prefix: "",
    body: Some(r#"{"timeout":300}"#),
    requested_timeout_secs: Some(300),
})]
#[case::legacy_explicit_longer_timeout(ConnectDeadlineCase {
    label: "legacy explicit longer timeout",
    path_prefix: "",
    body: Some(r#"{"timeout":900}"#),
    requested_timeout_secs: Some(900),
})]
#[case::v2_explicit_longer_timeout(ConnectDeadlineCase {
    label: "v2 explicit longer timeout",
    path_prefix: "/v2",
    body: Some(r#"{"timeout":1200}"#),
    requested_timeout_secs: Some(1_200),
})]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_extends_deadline_without_replacing_policy(
    #[case] case: ConnectDeadlineCase,
    #[values("started", "suspended")] lifecycle: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    let db = pg_test_db().await?;
    let worker_node_id = NodeId::new();
    let worker = start_connect_route_sim_worker(worker_node_id).await?;
    insert_connect_route_ready_worker(&db.pool, worker_node_id, worker.endpoint()).await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    for policy_timeout in [120, 300, 900] {
        let sandbox_id = SandboxId::new();
        insert_connect_route_sandbox(
            &db.pool,
            sandbox_id,
            lifecycle,
            "on_node",
            Some(worker_node_id),
        )
        .await?;
        let policy = e2b_auto_lifecycle_policy(policy_timeout, true, false);
        // The row is new, so the verb's reset of the published lifecycle
        // state and deadline leaves the column defaults it already holds.
        pplx_space_sandbox_store::set_auto_lifecycle_policy(&db.pool, sandbox_id, &policy)
            .await?
            .then_some(())
            .ok_or("the sandbox is recorded")?;
        if lifecycle == "suspended" {
            initialize_route_provenance(&db.pool, sandbox_id).await?;
        } else {
            // Deadline mutations require the resident execution's published identity.
            accept_direct_route(&db.pool, sandbox_id, worker_node_id, 1, 1, Uuid::now_v7()).await?;
            worker
                .state()
                .ensure_default_running(&sandbox_id.to_string())
                .await?;
        }

        let accepted_at = jiff::Timestamp::now().as_second();
        // A pre-existing extension must also survive a shorter reconnect request.
        let previous_floor =
            (lifecycle == "started" && policy_timeout == 900).then_some(accepted_at + 1_800);
        if previous_floor.is_some() {
            worker
                .state()
                .apply_access_deadline(&sandbox_id.to_string(), previous_floor, None)
                .await?;
        }
        let mut request = connect_route_request(
            sandbox_id,
            ConnectRouteRequestShape {
                label: case.label,
                body: case.body,
            },
        )?;
        *request.uri_mut() =
            format!("{}/sandboxes/{sandbox_id}/connect", case.path_prefix).parse()?;
        let response = app.clone().oneshot(request).await?;
        let completed_at = jiff::Timestamp::now().as_second();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await?;
        assert_eq!(
            status,
            StatusCode::OK,
            "{lifecycle} / {policy_timeout}s / {}: {}",
            case.label,
            String::from_utf8_lossy(&body)
        );

        let stored_policy = stored_auto_lifecycle(&db.pool, sandbox_id).await?;
        let config = e2b_lifecycle_config_from_policy(&stored_policy)
            .expect("connect must leave an E2B-compatible policy");
        assert_eq!(
            config.timeout_secs, policy_timeout,
            "{lifecycle} / {policy_timeout}s / {}",
            case.label
        );
        let record = worker.state().get(&sandbox_id.to_string()).await?;
        if let Some(timeout) = case.requested_timeout_secs {
            assert!(
                record.access_extended_until.is_some_and(|deadline| {
                    let earliest =
                        (accepted_at + i64::from(timeout)).max(previous_floor.unwrap_or(0));
                    let latest =
                        (completed_at + i64::from(timeout)).max(previous_floor.unwrap_or(0));
                    (earliest..=latest).contains(&deadline)
                }),
                "{lifecycle} / {policy_timeout}s / {}",
                case.label
            );
        } else {
            assert_eq!(
                record.access_extended_until, previous_floor,
                "{lifecycle} / {policy_timeout}s / {} must retain legacy omission semantics",
                case.label
            );
        }
        assert!(config.auto_pause, "{lifecycle} / {}", case.label);
        assert!(!config.auto_resume, "{lifecycle} / {}", case.label);
    }

    Ok(())
}

#[rstest::rstest]
#[case::started_active_worker_runtime_already_present(
    ConnectRouteDbShape::ok(
        "started active worker, runtime already present",
        "started",
        "on_node",
        ConnectRouteActiveNode::ReadyWorker,
    )
    .with_preloaded_runtime()
)]
#[case::started_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "started active worker, runtime missing",
    "started",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::creating_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "creating active worker, runtime missing",
    "creating",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::starting_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "starting active worker, runtime missing",
    "starting",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::restoring_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "restoring active worker, runtime missing",
    "restoring",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::paused_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "paused active worker, runtime missing",
    "paused",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::suspended_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "suspended active worker, runtime missing",
    "suspended",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::pausing_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "pausing active worker, runtime missing",
    "pausing",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::resuming_active_worker_runtime_missing(ConnectRouteDbShape::ok(
    "resuming active worker, runtime missing",
    "resuming",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
))]
#[case::started_on_node_without_active_worker(ConnectRouteDbShape::service_unavailable(
    "started on_node without active worker",
    "started",
    "on_node",
    ConnectRouteActiveNode::None,
))]
#[case::started_active_worker_id_missing(ConnectRouteDbShape::service_unavailable(
    "started active worker id missing",
    "started",
    "on_node",
    ConnectRouteActiveNode::MissingWorker,
))]
#[case::creating_unplaced_without_active_worker(ConnectRouteDbShape::service_unavailable(
    "creating unplaced without active worker",
    "creating",
    "unplaced",
    ConnectRouteActiveNode::None,
))]
#[case::stopping_teardown_row(ConnectRouteDbShape::error(
    "stopping teardown row",
    "stopping",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
    StatusCode::CONFLICT,
))]
#[case::deleting_teardown_row(ConnectRouteDbShape::error(
    "deleting teardown row",
    "deleting",
    "on_node",
    ConnectRouteActiveNode::ReadyWorker,
    StatusCode::CONFLICT,
))]
#[case::deleted_teardown_row(ConnectRouteDbShape::error(
    "deleted teardown row",
    "deleted",
    "unplaced",
    ConnectRouteActiveNode::None,
    StatusCode::NOT_FOUND,
))]
#[case::failed_terminal_row(ConnectRouteDbShape::error(
    "failed terminal row",
    "failed",
    "unplaced",
    ConnectRouteActiveNode::None,
    StatusCode::INTERNAL_SERVER_ERROR,
))]
#[case::stopped_terminal_row(ConnectRouteDbShape::error(
    "stopped terminal row",
    "stopped",
    "unplaced",
    ConnectRouteActiveNode::None,
    StatusCode::NOT_FOUND,
))]
#[case::started_row_with_failed_observation(
    ConnectRouteDbShape::error(
        "started row with failed observation",
        "started",
        "on_node",
        ConnectRouteActiveNode::ReadyWorker,
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .with_observed_status("failed")
)]
#[case::started_row_with_stopped_observation(
    ConnectRouteDbShape::error(
        "started row with stopped observation",
        "started",
        "on_node",
        ConnectRouteActiveNode::ReadyWorker,
        StatusCode::NOT_FOUND,
    )
    .with_observed_status("stopped")
)]
#[case::started_row_with_paused_observation(
    ConnectRouteDbShape::ok(
        "started row with paused observation",
        "started",
        "on_node",
        ConnectRouteActiveNode::ReadyWorker,
    )
    .with_observed_status("paused")
)]
#[case::failed_row_with_running_observation(
    ConnectRouteDbShape::error(
        "failed row with running observation",
        "failed",
        "on_node",
        ConnectRouteActiveNode::ReadyWorker,
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .with_observed_status("running")
)]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_never_bad_gateways_for_db_state_shapes(
    #[case] db_shape: ConnectRouteDbShape,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    let db = pg_test_db().await?;
    let worker_node_id = NodeId::new();
    let worker = start_connect_route_sim_worker(worker_node_id).await?;
    insert_connect_route_ready_worker(&db.pool, worker_node_id, worker.endpoint()).await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let request_shapes = [
        ConnectRouteRequestShape {
            label: "empty body",
            body: None,
        },
        ConnectRouteRequestShape {
            label: "timeout body",
            body: Some(r#"{"timeout":120}"#),
        },
    ];
    for request_shape in request_shapes {
        let sandbox_id = SandboxId::new();
        let active_node_id = match db_shape.active_node {
            ConnectRouteActiveNode::None => None,
            ConnectRouteActiveNode::ReadyWorker => Some(worker_node_id),
            ConnectRouteActiveNode::MissingWorker => Some(NodeId::new()),
        };
        insert_connect_route_sandbox(
            &db.pool,
            sandbox_id,
            db_shape.lifecycle,
            db_shape.placement,
            active_node_id,
        )
        .await?;
        if db_shape.lifecycle == "suspended" {
            initialize_route_provenance(&db.pool, sandbox_id).await?;
        }
        if let Some(observed_status) = db_shape.observed_status {
            insert_connect_route_observed_state(
                &db.pool,
                sandbox_id,
                worker_node_id,
                observed_status,
            )
            .await?;
        }
        if db_shape.preload_runtime {
            // A resident runtime has a published execution identity. Deadline
            // mutations are fenced by that generation, not just active_node_id.
            accept_direct_route(&db.pool, sandbox_id, worker_node_id, 1, 1, Uuid::now_v7()).await?;
            worker
                .state()
                .ensure_default_running(&sandbox_id.to_string())
                .await?;
        }

        let response = app
            .clone()
            .oneshot(connect_route_request(sandbox_id, request_shape)?)
            .await?;
        let response_status = response.status();
        assert_ne!(
            response_status,
            StatusCode::BAD_GATEWAY,
            "{} / {} returned 502",
            request_shape.label,
            db_shape.label
        );

        match db_shape.expectation {
            ConnectRouteExpectation::Success(expected) => {
                assert_connect_success_response(
                    response,
                    expected,
                    sandbox_id,
                    request_shape.label,
                    db_shape.label,
                )
                .await?;
                let record = worker.state().get(&sandbox_id.to_string()).await?;
                assert_eq!(
                    record.status,
                    status::RUNNING,
                    "{} / {} did not leave a running local runtime",
                    request_shape.label,
                    db_shape.label
                );
            }
            ConnectRouteExpectation::Error(expected) => {
                assert_eq!(
                    response_status, expected,
                    "{} / {} returned an unexpected status",
                    request_shape.label, db_shape.label
                );
            }
        }
    }

    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_recovers_interrupted_source_pin_after_flag_rollback() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        running_pod_kubernetes_client_with_create_barrier,
        substrate_with_store_client_proxy_port_and_pod,
    };
    use crate::test_support::kubernetes::insert_ready_full_snapshot_relative_to_lifecycle;

    let fixture = build_kubernetes_app_state_fixture(ExistingPod::None).await?;
    let sandbox_id = SandboxId::new();
    let pod_name = format!("space-sbx-{}-g2", sandbox_id.to_string().replace('-', ""));
    let storage_uri = "s3://space-test/suspend-snapshots/interrupted?region=us-east-1";
    insert_connect_route_ready_k8s_worker(&fixture.pool, fixture.worker_node_id).await?;
    // A restoring create whose restore lease has run out.
    SandboxSeed {
        managed_by: "k8s",
        ..SandboxSeed::new(sandbox_id)
    }
    .create_restoring(&fixture.pool, -1)
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        storage_uri,
        -60,
        Uuid::now_v7(),
    )
    .await?;
    // The interrupted restore's pod was created but never scheduled.
    track_execution(
        &fixture.pool,
        sandbox_id,
        2,
        &pod_name,
        (Some("pinned-predecessor"), None),
        None,
    )
    .await?;
    // Time passing: the restore was interrupted ten minutes ago.
    pplx_space_sandbox_test_fixtures::aged::restore_execution_interrupted_ten_minutes_ago(
        &fixture.pool,
        sandbox_id,
    )
    .await?;
    let pinned = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {
            "name": pod_name, "namespace": "space",
            "uid": "pinned-predecessor", "resourceVersion": "1",
            "annotations": {
                "space.pplx.net/sandbox-id": sandbox_id.to_string(),
                "space.pplx.net/execution-generation": "2",
                "space.pplx.net/suspend-restore-source-node": "unavailable-source",
                "space.pplx.net/suspend-restore-storage-uri": storage_uri
            }
        },
        "spec": {
            "containers": [],
            "affinity": {"nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{
                    "matchFields": [{"key": "metadata.name", "operator": "In", "values": ["unavailable-source"]}]
                }]}
            }}
        },
        "status": {"phase": "Pending", "conditions": [{
            "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
            "message": "source node unavailable"
        }]}
    });
    // The default flag is off. A persisted pin must recover through the public
    // route even when a different replica handles the retry after rollback.
    let kubernetes = substrate_with_store_client_proxy_port_and_pod(
        fixture.pool.clone(),
        running_pod_kubernetes_client_with_create_barrier(
            Arc::clone(&fixture.pod_creates),
            "127.0.0.1",
            None,
            false,
            Some(pinned),
        ),
        fixture.worker.port(),
        None,
    );
    let mut state = fixture.state.clone();
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(kubernetes),
    );
    let org = seed_organization(&fixture.pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);
    let response = app
        .oneshot(connect_route_request(
            sandbox_id,
            ConnectRouteRequestShape {
                label: "empty body",
                body: None,
            },
        )?)
        .await?;
    assert_connect_success_response(
        response,
        StatusCode::OK,
        sandbox_id,
        "empty body",
        "interrupted pinned restore with expired ownership",
    )
    .await?;
    let executions = execution_states(&fixture.pool, sandbox_id).await?;
    assert_eq!(executions, vec![(2, true, "running".to_string())]);
    let creates = fixture.pod_creates.lock().expect("capture mutex poisoned");
    assert_eq!(
        creates.len(),
        1,
        "recover the existing generation exactly once"
    );
    let successor = &creates[0];
    assert_eq!(
        successor.pointer("/metadata/annotations/space.pplx.net~1suspend-restore-storage-uri"),
        Some(&json!(storage_uri))
    );
    assert_eq!(
        successor.pointer("/metadata/annotations/space.pplx.net~1suspend-restore-source-node"),
        Some(&json!("unavailable-source"))
    );
    let successor: Pod = serde_json::from_value(successor.clone())?;
    let spec = successor.spec.expect("successor spec");
    assert!(spec.node_name.is_none());
    let terms = spec
        .affinity
        .and_then(|affinity| affinity.node_affinity)
        .and_then(|affinity| affinity.required_during_scheduling_ignored_during_execution)
        .map(|selector| selector.node_selector_terms)
        .unwrap_or_default();
    assert!(
        !terms
            .iter()
            .flat_map(|term| term.match_fields.iter().flatten())
            .any(|field| field.key == "metadata.name"),
        "fallback must escape the unavailable source; other placement boundaries remain"
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_rejects_missing_restore_context_and_preserves_recovery_state(
    #[future] missing_failed_recovery_fixture: TestResult<MissingFailedRecoveryFixture>,
) -> TestResult {
    // Arrange.
    let fixture = missing_failed_recovery_fixture.await?;
    let request_shape = ConnectRouteRequestShape {
        label: "empty body",
        body: None,
    };

    // Act.
    for _ in 0..2 {
        let response = fixture
            .app
            .clone()
            .oneshot(connect_route_request(fixture.sandbox_id, request_shape)?)
            .await?;
        assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        assert!(!response.headers().contains_key(header::RETRY_AFTER));
    }

    // Assert.
    let mut executions: Vec<_> =
        pplx_space_sandbox_store::debug_reads::executions(&fixture.pool, fixture.sandbox_id)
            .await?
            .into_iter()
            .map(|execution| {
                (
                    execution.generation,
                    execution.active,
                    execution.state,
                    execution.pod_uid.map(String::from),
                    execution.pod_ip,
                    execution.k8s_node_name,
                )
            })
            .collect();
    executions.sort_by_key(|execution| execution.0);
    assert_eq!(
        executions,
        vec![
            (1, false, "forgotten".to_string(), None, None, None),
            (2, true, "recovery_failed".to_string(), None, None, None),
        ]
    );

    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_recovers_missing_pod_after_current_suspend_snapshot(
    #[future] missing_pod_suspend_fixture: TestResult<MissingPodSuspendFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange.
    let fixture = missing_pod_suspend_fixture.await?;

    // Act.
    let response = fixture
        .app
        .clone()
        .oneshot(connect_route_request(
            fixture.sandbox_id,
            ConnectRouteRequestShape {
                label: "empty body",
                body: None,
            },
        )?)
        .await?;

    // Assert.
    assert_connect_success_response(
        response,
        StatusCode::OK,
        fixture.sandbox_id,
        "empty body",
        "missing pod after a current durable suspend snapshot",
    )
    .await?;
    let executions = execution_states(&fixture.app_state.pool, fixture.sandbox_id).await?;
    assert_eq!(
        executions,
        vec![
            (1, false, "suspended".to_string()),
            (2, true, "running".to_string()),
        ]
    );
    let pod_creates = fixture
        .app_state
        .pod_creates
        .lock()
        .expect("capture mutex poisoned");
    assert_eq!(pod_creates.len(), 1);
    assert_eq!(
        pod_creates[0]
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .and_then(|annotations| {
                annotations
                    .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
                    .and_then(serde_json::Value::as_str)
            }),
        Some(fixture.storage_uri)
    );

    Ok(())
}

/// A connect whose wake loses the race to publish a live execution's route on
/// every try, after the node acknowledged its Wake, answers the retryable 503
/// with the one-second `Retry-After` a lost lock race carries. The connect
/// that retries it joins the same activation and succeeds.
#[cfg(feature = "kubernetes")]
#[rstest]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_answers_a_lost_route_publication_race_with_a_paced_503() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange: a paused sandbox whose live execution was recorded before
    // route identities, so its wake publishes the route once the node
    // acknowledged the Wake, and every publication tried by the first
    // connect loses a lock race.
    let app_state = build_kubernetes_app_state_fixture(ExistingPod::AtWorker).await?;
    let pool = &app_state.pool;
    // The node the simulated worker reports in the Wake's acknowledgement, as
    // a Kubernetes worker's node-api derives it from its Node.
    let worker =
        pplx_space_k8s_node_id::space_k8s_node_id(&app_state.worker_node_id.to_string(), "worker");
    let sandbox_id = SandboxId::new();
    insert_connect_route_ready_k8s_worker(pool, worker).await?;
    SandboxSeed {
        managed_by: "k8s",
        ..SandboxSeed::new(sandbox_id)
    }
    .create(pool)
    .await?;
    track_execution(
        pool,
        sandbox_id,
        1,
        CONNECT_SUSPEND_RACE_POD_NAME,
        (
            Some(&format!("{CONNECT_SUSPEND_RACE_POD_NAME}-uid")),
            Some("127.0.0.1"),
        ),
        Some(&format!("node-{worker}")),
    )
    .await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(
        &mut *pool.acquire().await?,
        sandbox_id,
        worker,
    )
    .await?;
    drive_sandbox_to(pool, sandbox_id, "paused", Some(worker)).await?;
    insert_connect_route_observed_state(pool, sandbox_id, worker, "paused").await?;
    let tries =
        crate::controllers::substrate::kubernetes::test_fixtures::ACKNOWLEDGED_ROUTE_PUBLISH_TRIES;
    let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(format!(
        "CREATE SEQUENCE test_route_publications;
         CREATE FUNCTION test_route_publication_refusal() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             -- A sequence keeps its count when the refused update rolls back.
             IF nextval('test_route_publications') <= {tries} THEN
                 RAISE EXCEPTION USING ERRCODE = '55P03',
                     MESSAGE = 'injected lost lock race';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER test_route_publication_refusal
         BEFORE UPDATE OF route_activation_id ON {table}
         FOR EACH ROW
         WHEN (OLD.route_activation_id IS NULL AND NEW.route_activation_id IS NOT NULL)
         EXECUTE FUNCTION test_route_publication_refusal();"
    ))))
    .execute(pool)
    .await?;
    let org = seed_organization(pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(app_state.state.clone());
    let connect = || {
        connect_route_request(
            sandbox_id,
            ConnectRouteRequestShape {
                label: "empty body",
                body: None,
            },
        )
    };

    // Act.
    let response = app.clone().oneshot(connect()?).await?;

    // Assert: the paced, retryable 503 of a lost lock race.
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    assert_eq!(
        body,
        json!({
            "code": 503,
            "message": "Operation conflicted with a concurrent change; retry the request",
        })
    );

    // Act: the client retries the connect.
    let response = app.oneshot(connect()?).await?;

    // Assert: it joins the activation and succeeds.
    assert_connect_success_response(
        response,
        StatusCode::OK,
        sandbox_id,
        "empty body",
        "retry after a lost route publication race",
    )
    .await?;
    let route_activation_id =
        pplx_space_sandbox_store::k8s_executions::active_execution(pool, sandbox_id, 0)
            .await?
            .ok_or("the sandbox has no active execution")?
            .route_activation_id;
    assert!(
        route_activation_id.is_some(),
        "the retry publishes the route"
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[case::same_artifact_retry(true)]
#[case::distinct_newer_capture(false)]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_recovers_missing_pod_despite_newer_failed_snapshot_attempt(
    #[case] same_artifact: bool,
    #[future] missing_pod_suspend_fixture: TestResult<MissingPodSuspendFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    use pplx_space_snapshot_test_fixtures::{DbTime, aged::date_snapshot};

    // Arrange.
    let fixture = missing_pod_suspend_fixture.await?;
    let t = DbTime::Ago(Duration::from_secs(5));
    date_snapshot(&fixture.app_state.pool, fixture.current_snapshot_id, t).await?;
    // A failed retry of the suspend's own capture is ignored, whereas a newer
    // distinct failed capture blocks remote fallback in the pre-claim window.
    let failed_attempt = SnapshotId::new();
    let failed_artifact = if same_artifact {
        fixture.current_artifact_id
    } else {
        Uuid::now_v7()
    };
    insert_suspend_snapshot(
        &fixture.app_state.pool,
        fixture.sandbox_id,
        failed_attempt,
        pplx_space_snapshot_model::SnapshotState::Creating,
        (Some(fixture.app_state.worker_node_id), failed_artifact),
        None,
        "s3://space-test/suspend-snapshots/failed-attempt?region=us-east-1",
    )
    .await?;
    pplx_space_snapshot_store::upload::finalize_attempt(
        &fixture.app_state.pool,
        failed_attempt,
        pplx_space_snapshot_model::SnapshotState::Failed,
        None,
        None,
    )
    .await?
    .ok_or("the upload attempt is open")?;

    // Act.
    let response = fixture
        .app
        .clone()
        .oneshot(connect_route_request(
            fixture.sandbox_id,
            ConnectRouteRequestShape {
                label: "empty body",
                body: None,
            },
        )?)
        .await?;

    // Assert.
    assert_connect_success_response(
        response,
        StatusCode::OK,
        fixture.sandbox_id,
        "empty body",
        "missing pod after a newer failed snapshot attempt",
    )
    .await?;
    let pod_creates = fixture
        .app_state
        .pod_creates
        .lock()
        .expect("capture mutex poisoned");
    assert_eq!(pod_creates.len(), 1);
    assert_eq!(
        pod_creates[0]
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .and_then(|annotations| {
                annotations
                    .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
                    .and_then(serde_json::Value::as_str)
            }),
        same_artifact.then_some(fixture.storage_uri)
    );
    let src_key = pplx_space_sandbox_pod::SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION;
    assert!(pod_creates[0]["metadata"]["annotations"][src_key].is_string());

    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[case::marker_before_lifecycle(MissingPodSuspendMarker::BeforeLifecycle)]
#[case::markerless_snapshot(MissingPodSuspendMarker::Markerless)]
#[case::marker_between_lifecycle_and_activity(MissingPodSuspendMarker::BetweenLifecycleAndActivity)]
#[tokio::test(flavor = "current_thread")]
async fn runtime_client_recovers_missing_suspending_pod(
    #[case] marker: MissingPodSuspendMarker,
    #[future] missing_pod_suspend_fixture: TestResult<MissingPodSuspendFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    use crate::controllers::substrate::{RecoveryCharge, SubstrateAdapter};

    // Arrange.
    let fixture = missing_pod_suspend_fixture.await?;
    match marker {
        MissingPodSuspendMarker::BeforeLifecycle => {}
        MissingPodSuspendMarker::Markerless => {
            set_suspend_artifact(&fixture.app_state.pool, fixture.sandbox_id, None).await?;
        }
        MissingPodSuspendMarker::BetweenLifecycleAndActivity => {
            // Time passing: the marker's snapshot was taken after the
            // lifecycle changed.
            let dated = pplx_space_snapshot_test_fixtures::aged::date_marked_snapshot_a_second_after_lifecycle_change(
                &fixture.app_state.pool,
                fixture.sandbox_id,
            )
            .await?;
            if dated == 0 {
                return Err("the marker's snapshot was not dated".into());
            }
        }
    }

    // Act.
    fixture
        .app_state
        .substrate
        .runtime_client(fixture.sandbox_id, RecoveryCharge::exempt_for_tests())
        .await?;

    // Assert.
    let executions = execution_states(&fixture.app_state.pool, fixture.sandbox_id).await?;
    assert_eq!(
        executions,
        vec![
            (1, false, "suspended".to_string()),
            (2, true, "running".to_string()),
        ]
    );
    let pod_creates = fixture
        .app_state
        .pod_creates
        .lock()
        .expect("capture mutex poisoned");
    assert_eq!(pod_creates.len(), 1);
    assert_eq!(
        pod_creates[0]
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .and_then(|annotations| {
                annotations
                    .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
                    .and_then(serde_json::Value::as_str)
            }),
        Some(fixture.storage_uri)
    );

    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[tokio::test]
async fn connect_resumes_paused_carrier_after_a_later_capture_failed_before_registration(
    #[future]
    #[with(ConnectSuspendRaceNode::Resident)]
    connect_suspend_race_fixture: TestResult<ConnectSuspendRaceFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let race = connect_suspend_race_fixture.await?;
    let pool = &race.app_state.pool;
    let id = race.sandbox_id;
    let key = id.to_string();
    let worker = race.app_state.worker.state();
    pplx_space_snapshot_store::upload::finalize_attempt(
        &mut *pool.acquire().await?,
        race.snapshot_id,
        pplx_space_snapshot_model::SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the previous upload was registered")?;
    let uid = format!("{CONNECT_SUSPEND_RACE_POD_NAME}-uid");
    let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
        key.clone(),
        "seed".into(),
        "fc".into(),
        "root".into(),
        None,
        false,
    )
    .with_allocation(1, &uid, "127.0.0.1");
    record.status = status::PAUSED.to_owned();
    worker.insert_new(record).await?;
    // A later suspend replaced the local pin but failed before registering a backup.
    worker
        .stall_promotion_on_paused_vm(key.clone(), Uuid::now_v7().to_string())
        .await;
    let request = spawn_connect_request(&race, false).await?;
    let response = request.await?;
    let hint = worker
        .take_suspend_promotion(&key)
        .await
        .ok_or("connect reached the source worker")?;
    assert_eq!(hint.local_artifact_id, race.artifact_id.to_string());
    let code = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    assert_eq!(code, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(worker.get(&key).await?.status, status::RUNNING);
    let carrier = execution_generation(pool, id, 1).await?;
    assert!(carrier.active && carrier.state == "running");
    assert!(race.app_state.pod_creates.lock().unwrap().is_empty());
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[case::ready_during_connect(true)]
#[case::still_pending(false)]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_preserves_missing_pod_while_suspend_snapshot_is_not_ready(
    #[case] completes: bool,
    #[future]
    #[with("creating")]
    missing_pod_suspend_fixture: TestResult<MissingPodSuspendFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange.
    let fixture = missing_pod_suspend_fixture.await?;

    // Act.
    let request = connect_route_request(fixture.sandbox_id, EMPTY_CONNECT)?;
    let connect = fixture.app.clone().oneshot(request);
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let pending = tokio::spawn(super::FENCE_ENTERED.scope(entered.clone(), connect));
    tokio::time::timeout(Duration::from_secs(3), entered.notified()).await?;
    if completes {
        use pplx_space_snapshot_model::SnapshotState::Ready;
        use pplx_space_snapshot_store::upload::finalize_attempt;
        let pool = &fixture.app_state.pool;
        finalize_attempt(pool, fixture.current_snapshot_id, Ready, None, None)
            .await?
            .ok_or("the upload is open")?;
        let response = tokio::time::timeout(Duration::from_secs(6), pending).await???;
        assert_eq!(response.status(), StatusCode::OK);
        return Ok(());
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let response = pending.await??;

    // Assert.
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["retry-after"], "1");
    let sandbox = pplx_space_sandbox_store::get(&fixture.app_state.pool, fixture.sandbox_id)
        .await?
        .ok_or("the sandbox is recorded")?;
    assert_eq!(sandbox.lifecycle, "suspending");
    assert!(sandbox.current_local_artifact_id.is_some());
    let execution = execution_generation(&fixture.app_state.pool, fixture.sandbox_id, 1).await?;
    assert_eq!(
        (execution.active, execution.state),
        (true, "running".to_string())
    );
    assert!(
        fixture
            .app_state
            .pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty()
    );

    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[case::single_connect(1, ConnectSuspendRaceNode::Recorded, true)]
#[case::lost_worker_without_finalizer(2, ConnectSuspendRaceNode::Lost, true)]
#[case::claimed_recovery_redrive(1, ConnectSuspendRaceNode::PriorCapture, true)]
#[case::concurrent_connects(2, ConnectSuspendRaceNode::Recorded, true)]
#[case::local_commit_before_replication(1, ConnectSuspendRaceNode::Recorded, false)]
#[case::single_connect_without_source_node(1, ConnectSuspendRaceNode::Unrecorded, true)]
#[case::concurrent_connects_without_source_node(2, ConnectSuspendRaceNode::Unrecorded, true)]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_redrives_when_suspend_finalization_retires_started_execution(
    #[case] _connection_count: usize,
    #[case] _node: ConnectSuspendRaceNode,
    #[case] replicated: bool,
    #[future]
    #[with(_connection_count, _node)]
    in_flight_connect_suspend_race_fixture: TestResult<InFlightConnectSuspendRaceFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange.
    let InFlightConnectSuspendRaceFixture { race, mut requests } =
        in_flight_connect_suspend_race_fixture.await?;

    // Act.
    let mut finalization = race.app_state.pool.begin().await?;
    if replicated {
        pplx_space_snapshot_store::upload::finalize_attempt(
            &mut *finalization,
            race.snapshot_id,
            pplx_space_snapshot_model::SnapshotState::Ready,
            None,
            None,
        )
        .await?
        .ok_or("the upload attempt is open")?;
        if _connection_count == 2 {
            finalization.commit().await?;
            let lost = matches!(_node, ConnectSuspendRaceNode::Lost);
            requests.push(spawn_connect_request(&race, lost).await?);
            if lost {
                return assert_single_replacement(race, requests, replicated).await;
            }
            let carrier = execution_generation(&race.app_state.pool, race.sandbox_id, 1).await?;
            assert!(carrier.active && carrier.state == "running");
            assert!(requests.iter().all(|request| !request.is_finished()));
            finalization = race.app_state.pool.begin().await?;
        }
    }
    pplx_space_sandbox_store::row_locks::lock_id(&mut *finalization, race.sandbox_id)
        .await?
        .ok_or("the sandbox row exists")?;
    // Retire the carrier and publish the artifact in the same commit.
    // The prior-capture case injects retirement after a claim to test redrive,
    // not to model the production finalizer accepting a recovering carrier.
    pplx_space_sandbox_store::suspend::finalize_with_committed_artifact(
        &mut *finalization,
        race.sandbox_id,
        pplx_space_snapshot_model::LocalArtifactId::from_uuid(race.artifact_id),
        pplx_space_snapshot_model::ArtifactKind::Full,
    )
    .await?;
    finalization.commit().await?;

    // Assert.
    assert_single_replacement(race, requests, replicated).await
}

#[cfg(feature = "kubernetes")]
async fn assert_single_replacement(
    race: ConnectSuspendRaceFixture,
    requests: Vec<JoinHandle<Response>>,
    replicated: bool,
) -> TestResult {
    for request in requests {
        let response = tokio::time::timeout(Duration::from_secs(5), request).await??;
        assert_connect_success_response(
            response,
            StatusCode::OK,
            race.sandbox_id,
            "empty body",
            "observed paused while suspend finalization retires the started execution",
        )
        .await?;
    }
    let active_generation =
        pplx_space_sandbox_store::debug_reads::executions(&race.app_state.pool, race.sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.active)
            .ok_or("the sandbox has an active execution")?
            .generation;
    assert_eq!(active_generation, 2);
    let pod_creates = race
        .app_state
        .pod_creates
        .lock()
        .expect("capture mutex poisoned");
    assert_eq!(pod_creates.len(), 1);
    assert_eq!(
        pod_creates[0]
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .and_then(|annotations| {
                annotations
                    .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
                    .and_then(serde_json::Value::as_str)
            }),
        replicated.then_some(race.storage_uri)
    );
    assert_eq!(
        pod_creates[0]
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .and_then(|annotations| {
                annotations
                    .get(SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION)
                    .and_then(serde_json::Value::as_str)
            }),
        race.source_node_name.as_deref()
    );

    Ok(())
}

/// A sandbox a test creates, as cold create inserts it: the seed user's in
/// the seed organization, on the `space` substrate, unless the test says
/// otherwise.
struct SandboxSeed {
    id: SandboxId,
    user_id: UserId,
    org_id: OrgId,
    managed_by: &'static str,
    metadata: pplx_space_sandbox_store::SandboxMetadata,
    auto_lifecycle: AutoLifecyclePolicy,
    network_policy_override: Option<serde_json::Value>,
    activating_client_id: Option<pplx_space_accounts::ClientId>,
}

impl SandboxSeed {
    fn new(id: SandboxId) -> Self {
        Self {
            id,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            metadata: std::collections::BTreeMap::new(),
            auto_lifecycle: AutoLifecyclePolicy::default(),
            network_policy_override: None,
            activating_client_id: None,
        }
    }

    /// Insert the row `creating` and unplaced, as cold create does.
    async fn create(&self, pool: &PgPool) -> TestResult {
        self.insert(pool, None, 0).await
    }

    /// Insert the row `restoring` and unplaced under a restore lease ending
    /// `lease_secs` from the database clock, as a create that restores a
    /// snapshot does; a negative `lease_secs` is a lease that has run out.
    /// Returns the lease token.
    #[cfg(feature = "kubernetes")]
    async fn create_restoring(&self, pool: &PgPool, lease_secs: i64) -> TestResult<Uuid> {
        let token = Uuid::now_v7();
        self.insert(pool, Some(token), lease_secs).await?;
        Ok(token)
    }

    /// Insert the row `paused` on `active_node_id`, as a warm-pool claim
    /// adopts it, and stamp the claim's completed wake: `started` on that
    /// node, or on none when the claim knows no node for the pod yet.
    #[cfg(feature = "kubernetes")]
    async fn adopt_pooled(&self, pool: &PgPool, active_node_id: Option<NodeId>) -> TestResult {
        let env = std::collections::BTreeMap::new();
        pplx_space_sandbox_store::insert_pooled(
            &mut *pool.acquire().await?,
            &self.input(&env),
            active_node_id,
        )
        .await?;
        if !pplx_space_sandbox_store::action_stamp::stamp_pooled_post_wake(
            pool,
            self.id,
            active_node_id,
        )
        .await?
        {
            return Err(format!("sandbox {}: the pooled wake stamp was refused", self.id).into());
        }
        Ok(())
    }

    async fn insert(
        &self,
        pool: &PgPool,
        restore_lease_token: Option<Uuid>,
        lease_secs: i64,
    ) -> TestResult {
        let env = std::collections::BTreeMap::new();
        pplx_space_sandbox_store::insert_unplaced(
            pool,
            &self.input(&env),
            false,
            restore_lease_token,
            lease_secs,
        )
        .await?;
        Ok(())
    }

    fn input<'a>(
        &'a self,
        env: &'a std::collections::BTreeMap<String, String>,
    ) -> pplx_space_sandbox_store::SandboxCreate<'a> {
        pplx_space_sandbox_store::SandboxCreate {
            id: self.id,
            name: None,
            user_id: self.user_id,
            org_id: self.org_id,
            managed_by: self.managed_by,
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env,
            metadata: &self.metadata,
            auto_lifecycle: &self.auto_lifecycle,
            network_policy_override_json: self.network_policy_override.as_ref(),
            egress_profiles: &[],
            activating_client_id: self.activating_client_id.as_ref(),
        }
    }
}

/// Moves `sandbox_id`, a Direct (`space`) row [`SandboxSeed::create`]
/// inserted `creating`, to `lifecycle` through writes Direct production
/// makes. A lifecycle that production reaches on a node is reached on
/// `node`, which the row keeps unless the lifecycle's writer releases it
/// (`deleted`); without a node the row is unplaced where a Direct writer
/// leaves it so: a `creating` row before its create lands, a `suspended` one
/// its node reported suspended, a `restoring` one a create that restores a
/// snapshot (the suspend stamp over the `creating` row and the restore claim
/// stand in for it), and a `deleting` one whose delete began during its
/// create. A Direct `stopped` row keeps the node it stopped on, except one
/// whose stop raced a restore claim after its node reported it suspended:
/// that row has no active node and keeps the node as its target. No Direct
/// writer stores `suspending` (only a Kubernetes suspend or drain evacuation
/// claims it) or `created` (only a Kubernetes activation rollback converges
/// to it); no writer stores the [`LEGACY_LIFECYCLES`], see
/// [`insert_legacy_sandbox`].
async fn drive_sandbox_to(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    node: Option<NodeId>,
) -> TestResult {
    use pplx_space_sandbox_store::action_stamp::ActionStamp;

    let on_node =
        |lifecycle: &str| node.ok_or_else(|| format!("{lifecycle} is reached only on a node"));
    match (lifecycle, node) {
        ("creating", None) => {}
        ("creating", Some(node)) => {
            pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node)
                .await?;
        }
        ("started", _) => start_sandbox(pool, sandbox_id, Some(on_node(lifecycle)?)).await?,
        ("paused", _) => {
            start_sandbox(pool, sandbox_id, Some(on_node(lifecycle)?)).await?;
            stamp_sandbox(pool, sandbox_id, ActionStamp::Pause).await?;
        }
        ("stopped", Some(node)) => {
            // A Direct stopped row keeps its node: its rootfs stays there.
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            stamp_sandbox(pool, sandbox_id, ActionStamp::Stop).await?;
        }
        ("stopped", None) => {
            // A stop that raced a restore claim: its node's suspend report
            // released the row and kept the node as its target, a wake claimed
            // the restore lease, and the stop's stamp wrote over `restoring`.
            let node = NodeId::new();
            register_worker(pool, node).await?;
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            finalize_node_suspend(pool, sandbox_id).await?;
            pplx_space_sandbox_store::direct::claim_restore_lease(
                pool,
                sandbox_id,
                0,
                Uuid::now_v7(),
            )
            .await?
            .ok_or("the restore lease is claimed")?;
            stamp_sandbox(pool, sandbox_id, ActionStamp::Stop).await?;
        }
        ("suspended", Some(node)) => {
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            stamp_sandbox(pool, sandbox_id, ActionStamp::Suspend).await?;
        }
        ("suspended", None) => {
            // Its node reported it suspended, which unplaces it.
            let node = NodeId::new();
            register_worker(pool, node).await?;
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            finalize_node_suspend(pool, sandbox_id).await?;
        }
        ("restoring", node) => {
            // Without a node, the suspend stamp over the `creating` row and
            // the claim stand in for a create that restores a snapshot.
            match node {
                Some(node) => {
                    start_sandbox(pool, sandbox_id, Some(node)).await?;
                    stamp_sandbox(pool, sandbox_id, ActionStamp::Suspend).await?;
                }
                None => stamp_sandbox(pool, sandbox_id, ActionStamp::Suspend).await?,
            }
            // A lease that ends now: the row holds no live restore owner.
            pplx_space_sandbox_store::direct::claim_restore_lease(
                pool,
                sandbox_id,
                0,
                Uuid::now_v7(),
            )
            .await?
            .ok_or("the restore lease is claimed")?;
        }
        ("deleting", node) => {
            if node.is_some() {
                start_sandbox(pool, sandbox_id, node).await?;
            }
            pplx_space_sandbox_store::delete::mark_deleting(
                &mut *pool.acquire().await?,
                sandbox_id,
            )
            .await?;
        }
        ("failed", _) => {
            // A create that never confirmed its guest ready, which the
            // transient-lifecycle sweeper's command-ready reaper failed.
            let node = on_node(lifecycle)?;
            if !pplx_space_sandbox_store::create::finalize_created(
                pool,
                sandbox_id,
                "started",
                "on_node",
                Some(node),
                false,
                None,
            )
            .await?
            {
                return Err(
                    format!("sandbox {sandbox_id}: the create's finalization was refused").into(),
                );
            }
            pplx_space_sandbox_store::sweeper::reap_command_ready_pending(
                pool, sandbox_id, "space",
            )
            .await?
            .ok_or("the command-ready reaper fails the sandbox")?;
        }
        ("quarantined", _) => {
            let node = on_node(lifecycle)?;
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            if pplx_space_sandbox_store::ingest::mark_published_quarantined(
                pool,
                node,
                json!([{ "sandbox_id": sandbox_id, "from_lifecycle": "started" }]),
            )
            .await?
            .is_empty()
            {
                return Err(format!("sandbox {sandbox_id}: the quarantine was refused").into());
            }
        }
        ("deleted", _) => {
            // The tombstone a node's complete census leaves for a Direct
            // sandbox it no longer reports.
            let node = on_node(lifecycle)?;
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
                &mut *pool.acquire().await?,
                node,
                &[sandbox_id],
                "network-policies",
            )
            .await?;
            let stored = pplx_space_sandbox_store::get(pool, sandbox_id)
                .await?
                .ok_or("the tombstone is kept")?;
            if stored.lifecycle != "deleted" {
                return Err(format!(
                    "sandbox {sandbox_id}: the census left it {}",
                    stored.lifecycle
                )
                .into());
            }
        }
        (other, _) => {
            return Err(format!("no production write leaves a sandbox {other}").into());
        }
    }
    Ok(())
}

/// A create's finalization: `started` on `active_node_id`.
async fn start_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    active_node_id: Option<NodeId>,
) -> TestResult {
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        active_node_id,
        true,
        None,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the create's finalization was refused").into());
    }
    Ok(())
}

async fn stamp_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    stamp: pplx_space_sandbox_store::action_stamp::ActionStamp,
) -> TestResult {
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(pool, sandbox_id, stamp)
        .await?
    {
        return Err(format!("sandbox {sandbox_id}: the {stamp:?} stamp was refused").into());
    }
    Ok(())
}

/// Release the sandbox's node as a torn-down pod does, leaving it unplaced
/// in its lifecycle.
async fn unplace_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(
        &mut *pool.acquire().await?,
        sandbox_id,
    )
    .await?
    .then_some(())
    .ok_or("the pod teardown unplaces the sandbox")?;
    Ok(())
}

/// A Direct node's report that it suspended the sandbox, which unplaces the
/// row and keeps the node as its target. The projection's candidate
/// selection, which needs a suspend snapshot at or after the lifecycle
/// change, is skipped; these rows have none.
async fn finalize_node_suspend(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(
        &mut *tx,
        &[
            pplx_space_sandbox_store::ingest::SuspendedFinalizationCandidate {
                sandbox_id,
                clear_marker: false,
                published_artifact: None,
                published_execution_identity: None,
            },
        ],
    )
    .await?;
    tx.commit().await?;
    if finalized.len() != 1 {
        return Err(format!("sandbox {sandbox_id}: the suspend projection was refused").into());
    }
    Ok(())
}

/// [`drive_sandbox_to`] for a Direct row left unplaced with no active node,
/// in the shape a Direct writer leaves it: the census tombstone releases a
/// `deleted` one's node; a `failed` one is a create the transient-lifecycle
/// sweeper aged out before it landed anywhere; a `stopped` one is a stop
/// that raced a restore claim after its node reported it suspended, which
/// keeps that node as its target. No Direct writer leaves a `started` row
/// unplaced with no node. The suspend stamp over the `creating` row and
/// the restore claim stand in for the restoring create.
async fn drive_unplaced_sandbox_to(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    node: NodeId,
) -> TestResult {
    use pplx_space_durations::PositiveDuration;

    let age = PositiveDuration::new_panic(std::time::Duration::from_secs(60));
    match lifecycle {
        "creating" | "stopped" | "suspended" | "restoring" | "deleting" => {
            drive_sandbox_to(pool, sandbox_id, lifecycle, None).await
        }
        "deleted" => {
            register_worker(pool, node).await?;
            drive_sandbox_to(pool, sandbox_id, lifecycle, Some(node)).await
        }
        "failed" => {
            // Time passing: the create's last lifecycle change an hour ago,
            // past the sweeper's age, which compares it.
            pplx_space_sandbox_test_fixtures::aged::lifecycle_changed_an_hour_ago(pool, sandbox_id)
                .await?;
            pplx_space_sandbox_store::sweeper::fail_aged_candidate(
                pool,
                sandbox_id,
                "space",
                SandboxLifecycle::Creating,
                age,
                pplx_space_sandbox_store::sweeper::FailGuard::Aged,
            )
            .await?
            .ok_or("the sweeper fails the aged create")?;
            Ok(())
        }
        other => Err(format!("no Direct writer leaves a {other} sandbox unplaced").into()),
    }
}

/// Stored lifecycles no writer in this repository's history stores, which
/// production still handles as rows a release before it left: the
/// transient-lifecycle sweeper ages them out and every post-action stamp
/// admits them.
const LEGACY_LIFECYCLES: &[&str] = &[
    "starting",
    "pausing",
    "resuming",
    "checkpointing",
    "stopping",
];

/// A sandbox in one of the [`LEGACY_LIFECYCLES`], in the shape `seed` and
/// `active_node_id` give it, written directly as an older release left it.
async fn insert_legacy_sandbox(
    pool: &PgPool,
    seed: &SandboxSeed,
    lifecycle: &str,
    active_node_id: Option<NodeId>,
) -> TestResult {
    use pplx_space_sandbox_test_fixtures::other_release::{
        LegacyLifecycle, LegacyRow, legacy_row_with_seed_template,
    };

    if !LEGACY_LIFECYCLES.contains(&lifecycle) {
        return Err(format!("production writes {lifecycle}; seed it through its writer").into());
    }
    let lifecycle = LegacyLifecycle::from_stored(lifecycle)
        .ok_or_else(|| format!("{lifecycle} is no older release's lifecycle"))?;
    legacy_row_with_seed_template(
        pool,
        LegacyRow {
            id: seed.id,
            user_id: seed.user_id,
            org_id: seed.org_id,
            lifecycle,
            active_node_id,
        },
        pplx_space_node_model::SubstrateKind::parse(seed.managed_by)?,
    )
    .await?;
    Ok(())
}

/// A sandbox of the seed user on the `space` substrate, in `lifecycle`,
/// `placement` and on `active_node_id` as Direct production leaves it. A
/// `creating` row that landed on a node is recorded on it but stays unplaced
/// until its create finishes; a `started` row placed on no node is a wake
/// that raced its node's suspend.
async fn insert_connect_route_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    placement: &str,
    active_node_id: Option<NodeId>,
) -> TestResult {
    let seed = SandboxSeed::new(sandbox_id);
    match (lifecycle, placement, active_node_id) {
        (legacy, _, node) if LEGACY_LIFECYCLES.contains(&legacy) => {
            insert_legacy_sandbox(pool, &seed, legacy, node).await
        }
        ("started", "on_node", None) => {
            // A wake that raced its node's suspend: the node's suspend
            // projection cleared the active node while the wake ran, and the
            // wake's completion then stamped `started`, as
            // `DirectSubstrate::adopt_live_source_record` describes.
            let node = NodeId::new();
            register_worker(pool, node).await?;
            seed.create(pool).await?;
            start_sandbox(pool, sandbox_id, Some(node)).await?;
            finalize_node_suspend(pool, sandbox_id).await?;
            pplx_space_sandbox_store::wake::complete_wake(pool, sandbox_id, false)
                .await?
                .then_some(())
                .ok_or("the wake completes")?;
            Ok(())
        }
        (_, "unplaced", None) => {
            seed.create(pool).await?;
            drive_unplaced_sandbox_to(pool, sandbox_id, lifecycle, NodeId::new()).await
        }
        (_, "on_node", Some(node)) => {
            seed.create(pool).await?;
            drive_sandbox_to(pool, sandbox_id, lifecycle, Some(node)).await
        }
        _ => Err(
            format!("no seed for a {lifecycle} sandbox {placement} on {active_node_id:?}").into(),
        ),
    }
}

/// `node_id`'s publication of `observed_status` for `sandbox_id`, which must
/// be placed on it, with the runtime and template every ready worker here
/// reports.
async fn insert_connect_route_observed_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    observed_status: &str,
) -> TestResult {
    let accepted =
        pplx_space_sandbox_teardown::direct::observed_publication::write_published_observed_states(
            pool,
            node_id,
            &[
                pplx_space_sandbox_teardown::direct::observed_publication::PublishedObservedState {
                    sandbox_id,
                    status: Some(observed_status),
                    state_changed_at: None,
                    template: Some("seed"),
                    runtime: Some("fc"),
                    spaced_version: None,
                    runtime_version: Some("1.15.1"),
                    guest_os: Some("linux"),
                    guest_arch: Some("aarch64"),
                    state_format_name: Some("firecracker-snapshot"),
                    state_format_version: Some("9.0.0"),
                    execution_metadata: None,
                    pid: None,
                    namespace: None,
                    uptime: None,
                    sandbox_owner: None,
                    sandbox_user: None,
                    image_hash: None,
                    snapshots_enabled: true,
                    pool_template: None,
                    failure_reason: None,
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
    if accepted.len() != 1 {
        return Err(format!("sandbox {sandbox_id}: {node_id}'s publication was refused").into());
    }
    Ok(())
}

/// Register `node_id` as a Direct worker at `endpoint` and publish it ready
/// and healthy for an hour, running the `fc` runtime the seeded sandboxes
/// report.
async fn insert_connect_route_ready_worker(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
) -> TestResult {
    register_direct_worker(pool, node_id, endpoint).await?;
    publish_connect_route_worker_ready(pool, node_id).await
}

/// Register `node_id` as a Kubernetes worker Node, as the Node sync does, and
/// publish it ready as [`insert_connect_route_ready_worker`] does. Its
/// sandboxes are reached through their pods, not a node endpoint.
#[cfg(feature = "kubernetes")]
async fn insert_connect_route_ready_k8s_worker(pool: &PgPool, node_id: NodeId) -> TestResult {
    register_k8s_worker(pool, node_id).await?;
    publish_connect_route_worker_ready(pool, node_id).await
}

/// Register `node_id` as a Kubernetes worker Node, as the Node sync does.
async fn register_k8s_worker(pool: &PgPool, node_id: NodeId) -> TestResult {
    pplx_space_node_registration_store::register_k8s_node(
        &mut *pool.acquire().await?,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &format!("node-{node_id}"),
            uid: &format!("uid-{node_id}"),
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?
    .then_some(())
    .ok_or("the Kubernetes node is registered")?;
    Ok(())
}

/// Publish `node_id` ready and healthy for an hour, running the `fc` runtime
/// the seeded sandboxes report.
async fn publish_connect_route_worker_ready(pool: &PgPool, node_id: NodeId) -> TestResult {
    use pplx_space_node_execution_inventory_store::{
        RuntimeGuest, RuntimeInstallation, RuntimeStateFormat,
    };

    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id,
            reported_window_secs: Some(3600.0),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            // A node-ctl status is what makes the snapshot healthy.
            node_ctl: Some(&json!({})),
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: 3600.0,
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    let installations = [RuntimeInstallation {
        runtime: "fc".to_owned(),
        runtime_version: "1.15.1".to_owned(),
        guests: vec![RuntimeGuest {
            guest_os: "linux".to_owned(),
            guest_arch: "aarch64".to_owned(),
        }],
        state_formats: vec![RuntimeStateFormat {
            state_format_name: "firecracker-snapshot".to_owned(),
            state_format_version: "9.0.0".to_owned(),
            can_create: true,
            can_load: true,
        }],
    }];
    let mut tx = pool.begin().await?;
    pplx_space_node_execution_inventory_store::insert_runtime_installations(
        &mut *tx,
        node_id,
        &installations,
    )
    .await?;
    pplx_space_node_execution_inventory_store::insert_runtime_guests(
        &mut *tx,
        node_id,
        &installations,
    )
    .await?;
    pplx_space_node_execution_inventory_store::upsert_runtime_state_formats(
        &mut *tx,
        node_id,
        &installations,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Insert `sandbox_id`'s execution at `generation` as a create claims it,
/// then record what Kubernetes reports about its pod: its UID and IP (`None`
/// for none yet) and its node.
#[cfg(feature = "kubernetes")]
async fn track_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    pod: (Option<&str>, Option<&str>),
    k8s_node_name: Option<&str>,
) -> TestResult {
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        pool, sandbox_id, generation, pod_name, "space",
    )
    .await?
    .ok_or("the sandbox has no active execution")?;
    if let (None, None) = pod {
        return Ok(());
    }
    pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        pool, sandbox_id, generation, pod.0, pod.1,
    )
    .await?
    .then_some(())
    .ok_or("the pod is recorded")?;
    if let Some(k8s_node_name) = k8s_node_name {
        pplx_space_sandbox_store::k8s_executions::materialize::record_node_name(
            pool,
            sandbox_id,
            k8s_node_name,
        )
        .await?
        .then_some(())
        .ok_or("the execution is active")?;
    }
    Ok(())
}

/// Record `artifact_id`, a `full` artifact a suspend published, as the
/// sandbox's current local artifact; `None` clears the marker.
#[cfg(feature = "kubernetes")]
async fn set_suspend_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: Option<Uuid>,
) -> TestResult {
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        artifact_id.map(|id| {
            (
                pplx_space_snapshot_model::LocalArtifactId::from_uuid(id),
                pplx_space_snapshot_model::ArtifactKind::Full,
            )
        }),
        pplx_space_snapshot_model::ArtifactOrigin::Suspend,
    )
    .await?;
    Ok(())
}

/// Register a `full` suspend snapshot of `artifact_id` in the seed
/// organization, stored at `storage_uri`, as its upload attempt does; its
/// timestamp is the database clock's.
#[cfg(feature = "kubernetes")]
async fn insert_suspend_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    state: pplx_space_snapshot_model::SnapshotState,
    (source_node_id, artifact_id): (Option<NodeId>, Uuid),
    generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    storage_uri: &str,
) -> TestResult {
    pplx_space_snapshot_store::insert(
        &mut *pool.acquire().await?,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            state,
            OrgId::from_uuid(SEED_ORG_ID),
            storage_uri.parse()?,
        )
        .with_source_node_id(source_node_id)
        .with_generation(generation)
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(pplx_space_snapshot_model::LocalArtifactId::from_uuid(
                artifact_id,
            )),
            pplx_space_snapshot_model::ArtifactKind::Full,
            pplx_space_snapshot_model::ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    Ok(())
}

fn connect_route_request(
    sandbox_id: SandboxId,
    shape: ConnectRouteRequestShape,
) -> Result<Request<Body>, HttpError> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("/sandboxes/{sandbox_id}/connect"))
        .header(header::HOST, TEST_ECW_API_HOST);
    if shape.body.is_some() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(match shape.body {
        Some(body) => Body::from(body),
        None => Body::empty(),
    })
}

async fn assert_connect_success_response(
    response: Response,
    expected_status: StatusCode,
    sandbox_id: SandboxId,
    request_label: &str,
    db_shape_label: &str,
) -> TestResult {
    let response_status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    assert_eq!(
        response_status,
        expected_status,
        "{request_label} / {db_shape_label}: {}",
        String::from_utf8_lossy(&body)
    );
    let value: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(
        value.get("sandboxID"),
        Some(&json!(sandbox_id.to_string())),
        "{request_label} / {db_shape_label}"
    );
    assert_eq!(
        value.get("clientID"),
        Some(&json!(sandbox_id.to_string())),
        "{request_label} / {db_shape_label}"
    );
    assert_eq!(
        value.get("templateID"),
        Some(&json!("seed")),
        "{request_label} / {db_shape_label}"
    );
    assert_eq!(
        value.get("domain"),
        Some(&json!(TEST_ECW_HOST)),
        "{request_label} / {db_shape_label}"
    );
    assert!(value.get("envdVersion").is_some());
    assert!(value.get("envdAccessToken").is_some());
    assert!(value.get("trafficAccessToken").is_some());
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[rstest]
#[case::committed("suspended")]
#[case::stalled_promotion_with_live_pause("paused")]
#[tokio::test(flavor = "current_thread")]
async fn suspend_promotes_on_delete_and_connect_without_waiting_for_replication(
    #[case] lifecycle: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = start_connect_route_sim_worker(node).await?;
    insert_connect_route_ready_worker(&db.pool, node, worker.endpoint()).await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let id = SandboxId::new();
    insert_connect_route_sandbox(&db.pool, id, lifecycle, "on_node", Some(node)).await?;
    initialize_route_provenance(&db.pool, id).await?;
    let artifact = Uuid::now_v7();
    let snapshot = SnapshotId::new();
    set_suspend_artifact(&db.pool, id, Some(artifact)).await?;
    insert_suspend_snapshot(
        &db.pool,
        id,
        snapshot,
        pplx_space_snapshot_model::SnapshotState::Creating,
        (Some(node), artifact),
        None,
        "s3://space-test/suspend-snapshots/local?region=us-east-1",
    )
    .await?;
    let expected = pplx_space_sbx_mgr_client::proto::PromoteSuspendUpload {
        local_artifact_id: artifact.to_string(),
        backup_attempt_id: snapshot.to_string(),
    };
    let conflict = state
        .sandbox_controller
        .delete_control_plane(&state.pool, id, None)
        .await
        .unwrap_err();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let key = id.to_string();
    assert_eq!(
        worker.state().take_suspend_promotion(&key).await,
        Some(expected.clone())
    );
    if lifecycle == "paused" {
        worker.state().ensure_default_running(&key).await?;
        worker.state().set_status(&key, "paused").await?;
        worker
            .state()
            .stall_promotion_on_paused_vm(key.clone(), artifact.to_string())
            .await;
    }
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);
    let request = connect_route_request(id, EMPTY_CONNECT)?;
    let response = tokio::time::timeout(Duration::from_secs(2), app.oneshot(request)).await??;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(worker.state().wakes(&key).await.len(), 1);
    assert_eq!(
        worker.state().take_suspend_promotion(&key).await,
        Some(expected)
    );
    Ok(())
}

async fn start_connect_route_sim_worker(node_id: NodeId) -> TestResult<SimWorkerHarness> {
    Ok(SimWorkerHarness::builder(node_id.to_string())
        .with_internal_api()
        .start()
        .await?)
}

#[test]
fn metadata_uses_sandbox_metadata() {
    let mut sandbox = test_sandbox();
    sandbox.metadata = std::collections::BTreeMap::from([
        (
            "name".to_string(),
            SandboxMetadataValue::String("session-123".to_string()),
        ),
        ("priority".to_string(), SandboxMetadataValue::Number(3)),
        ("debug".to_string(), SandboxMetadataValue::Bool(true)),
    ]);
    let response = SandboxResponse {
        name: sandbox.name.clone(),
        user_id: Some(sandbox.user_id),
        org_id: Some(sandbox.org_id),
        lifecycle: Some(sandbox.lifecycle.clone()),
        placement: Some(sandbox.placement.clone()),
        active_node_id: sandbox.active_node_id,
        metadata: sandbox.metadata.clone(),
        status: Some("started".to_string()),
        ..native_sandbox_response(sandbox.id)
    };

    let metadata = sandbox_metadata(&sandbox, &response);
    assert_eq!(
        metadata.get("name").map(String::as_str),
        Some("session-123")
    );
    assert_eq!(metadata.get("priority").map(String::as_str), Some("3"));
    assert_eq!(metadata.get("debug").map(String::as_str), Some("true"));
}

/// A connect's wake labels the restore pod with the connecting client's
/// `X-Client-ID`, not the creating client's, and tracking that pod records the
/// connecting client. A connect without a valid id activates as `unknown`.
#[cfg(feature = "kubernetes")]
#[rstest]
#[case::named(Some("connecting-client"), "connecting-client")]
#[case::without_an_id(None, "unknown")]
#[tokio::test(flavor = "current_thread")]
async fn connect_route_labels_the_restore_pod_with_the_connecting_client(
    #[case] header: Option<&'static str>,
    #[case] expected: &str,
    #[future]
    #[with("ready", Some("creating-client"))]
    missing_pod_suspend_fixture: TestResult<MissingPodSuspendFixture>,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange.
    let fixture = missing_pod_suspend_fixture.await?;
    let mut request = connect_route_request(
        fixture.sandbox_id,
        ConnectRouteRequestShape {
            label: "empty body",
            body: None,
        },
    )?;
    if let Some(header) = header {
        request
            .headers_mut()
            .insert("x-client-id", header::HeaderValue::from_static(header));
    }

    // Act.
    let response = fixture.app.clone().oneshot(request).await?;

    // Assert.
    assert_connect_success_response(
        response,
        StatusCode::OK,
        fixture.sandbox_id,
        "empty body",
        "missing pod after a current durable suspend snapshot",
    )
    .await?;
    let label = {
        let pod_creates = fixture
            .app_state
            .pod_creates
            .lock()
            .expect("capture mutex poisoned");
        let [pod] = pod_creates.as_slice() else {
            panic!("expected one restore pod, got {}", pod_creates.len());
        };
        pod.pointer("/metadata/labels")
            .and_then(|labels| labels.get(pplx_space_sandbox_pod::SANDBOX_CLIENT_ID_LABEL))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    };
    assert_eq!(label.as_deref(), Some(expected));
    let record = pplx_space_sandbox_store::row_reads::activation_record(
        &fixture.app_state.pool,
        fixture.sandbox_id,
    )
    .await?
    .ok_or("the sandbox is recorded")?
    .activating_client_id;
    assert_eq!(
        record.as_ref().map(|client| client.as_str()),
        Some(expected)
    );
    Ok(())
}

/// A resume restores the sandbox, so with attribution on it takes the client's
/// concurrency slot like create and connect: with the client's one slot held,
/// its resume is refused with the per-client 429 before the sandbox is even
/// read. With attribution off it takes no slot, so the same resume reaches the
/// failed sandbox and gets its usual answer.
#[rstest]
#[case::attribution_on(crate::controllers::substrate::ActivationClientAttribution::Enabled)]
#[case::attribution_off(crate::controllers::substrate::ActivationClientAttribution::Disabled)]
#[tokio::test(flavor = "current_thread")]
async fn resume_route_takes_a_client_concurrency_slot(
    #[case] attribution: crate::controllers::substrate::ActivationClientAttribution,
) -> TestResult {
    use crate::client_concurrency::ClientConcurrencyDecision;
    use crate::client_concurrency::test_support::{redis_limiter, tight_enforce};
    use crate::metrics::sandbox::api::client_limit::Operation;
    use pplx_space_db_test_fixtures::try_redis_url;

    let Some((_redis, redis_url)) = try_redis_url().await? else {
        return Ok(());
    };
    let db = pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let org = insert_failed_terminal_sandbox(&db.pool, sandbox_id).await?;
    let client = format!("resumer-{}", Uuid::now_v7());
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone())
                .with_activation_client_attribution(attribution),
        ),
    );
    // One slot per client: the one held below fills it.
    state.client_concurrency = redis_limiter(&redis_url, tight_enforce(&client));
    let ClientConcurrencyDecision::Admitted(_held) = state
        .client_concurrency
        .try_acquire(Operation::Create, Some(&client))
        .await
    else {
        panic!("the client's first slot is free");
    };
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{sandbox_id}/resume"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header("x-client-id", &client)
                .body(Body::empty())?,
        )
        .await?;

    let expected =
        if attribution == crate::controllers::substrate::ActivationClientAttribution::Enabled {
            StatusCode::TOO_MANY_REQUESTS
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
    assert_eq!(response.status(), expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_terminal_state_control_plane_routes_return_failed_to_place() -> TestResult {
    let db = pg_test_db().await?;
    let get_sandbox_id = SandboxId::new();
    let connect_sandbox_id = SandboxId::new();
    let resume_sandbox_id = SandboxId::new();
    let timeout_sandbox_id = SandboxId::new();
    let refresh_sandbox_id = SandboxId::new();
    let org = insert_failed_terminal_sandbox(&db.pool, get_sandbox_id).await?;
    insert_failed_terminal_sandbox(&db.pool, connect_sandbox_id).await?;
    insert_failed_terminal_sandbox(&db.pool, resume_sandbox_id).await?;
    insert_failed_terminal_sandbox(&db.pool, timeout_sandbox_id).await?;
    insert_failed_terminal_sandbox(&db.pool, refresh_sandbox_id).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let get_response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/sandboxes/{get_sandbox_id}"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(get_response.status(), StatusCode::OK);
    let body = to_bytes(get_response.into_body(), usize::MAX).await?;
    let value: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(
        value.get("sandboxID"),
        Some(&json!(get_sandbox_id.to_string()))
    );
    assert_eq!(value.get("state"), Some(&json!("failed")));

    for (label, request) in [
        (
            "failed connect sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{connect_sandbox_id}/connect"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
        (
            "failed resume sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{resume_sandbox_id}/resume"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
        (
            "failed timeout sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{timeout_sandbox_id}/timeout"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"timeout":120}"#))?,
        ),
        (
            "failed refresh sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{refresh_sandbox_id}/refreshes"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
    ] {
        let response = app.clone().oneshot(request).await?;
        assert_e2b_error_response(
            response,
            StatusCode::INTERNAL_SERVER_ERROR,
            500,
            "Failed to place sandbox",
            label,
        )
        .await;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantined_terminal_state_control_plane_routes_return_sandbox_quarantined() -> TestResult
{
    let db = pg_test_db().await?;
    let get_sandbox_id = SandboxId::new();
    let connect_sandbox_id = SandboxId::new();
    let connect_v2_sandbox_id = SandboxId::new();
    let resume_sandbox_id = SandboxId::new();
    let resume_policy_sandbox_id = SandboxId::new();
    let timeout_sandbox_id = SandboxId::new();
    let refresh_sandbox_id = SandboxId::new();
    let worker_node = NodeId::new();
    register_worker(&db.pool, worker_node).await?;
    for id in [
        get_sandbox_id,
        connect_sandbox_id,
        connect_v2_sandbox_id,
        resume_sandbox_id,
        resume_policy_sandbox_id,
        timeout_sandbox_id,
        refresh_sandbox_id,
    ] {
        insert_connect_route_sandbox(&db.pool, id, "quarantined", "on_node", Some(worker_node))
            .await?;
        insert_connect_route_observed_state(&db.pool, id, worker_node, "started").await?;
    }
    set_sandbox_lifecycle(&db.pool, resume_policy_sandbox_id, " Quarantined ").await?;
    let resume_policy_before =
        pplx_space_sandbox_store::auto_lifecycle_policy(&db.pool, resume_policy_sandbox_id)
            .await?
            .ok_or("seeded sandbox has an auto_lifecycle policy")?;
    let org = seed_organization(&db.pool).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let get_response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/sandboxes/{get_sandbox_id}"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(get_response.status(), StatusCode::OK);
    let body = to_bytes(get_response.into_body(), usize::MAX).await?;
    let value: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(
        value.get("sandboxID"),
        Some(&json!(get_sandbox_id.to_string()))
    );
    assert_eq!(value.get("state"), Some(&json!("failed")));

    for (label, request) in [
        (
            "quarantined connect sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{connect_sandbox_id}/connect"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
        (
            "quarantined connect v2 sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/v2/sandboxes/{connect_v2_sandbox_id}/connect"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
        (
            "quarantined resume sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{resume_sandbox_id}/resume"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
        (
            "quarantined resume sandbox with timeout policy update",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{resume_policy_sandbox_id}/resume"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"timeout":120}"#))?,
        ),
        (
            "quarantined timeout sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{timeout_sandbox_id}/timeout"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"timeout":120}"#))?,
        ),
        (
            "quarantined refresh sandbox",
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{refresh_sandbox_id}/refreshes"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        ),
    ] {
        let response = app.clone().oneshot(request).await?;
        assert!(
            response.headers().get(header::RETRY_AFTER).is_none(),
            "{label}: quarantined response must not carry Retry-After"
        );
        assert_e2b_error_response(
            response,
            StatusCode::CONFLICT,
            409,
            "Sandbox is unavailable",
            label,
        )
        .await;
    }
    let resume_policy_after =
        pplx_space_sandbox_store::auto_lifecycle_policy(&db.pool, resume_policy_sandbox_id)
            .await?
            .ok_or("seeded sandbox still has an auto_lifecycle policy")?;
    assert_eq!(
        resume_policy_after, resume_policy_before,
        "rejected resume on a quarantined sandbox must not persist a timeout policy update"
    );
    Ok(())
}

/// The ECW sandbox detail carries no owner email, which only the admin
/// surface shows (`SandboxResponse::user_email`), although the row and the
/// native response it translates both hold one.
#[test]
fn detail_sandbox_never_shows_the_owners_email() {
    const EMAIL: &str = "owner@example.test";
    let mut sandbox = test_sandbox();
    sandbox.user_email = Some(EMAIL.to_string());
    let response = SandboxResponse {
        user_email: Some(EMAIL.to_string()),
        ..native_sandbox_response(sandbox.id)
    };

    let detail =
        build_detail_sandbox(&test_ecw_credential_keyring(), &sandbox, &response, None).unwrap();

    let body = serde_json::to_string(&detail).unwrap();
    // The messages are static: the body can hold the owner's email.
    assert!(
        !body.contains("user_email"),
        "detail must not carry user_email"
    );
    assert!(
        !body.contains(EMAIL),
        "detail must not carry the owner's email"
    );
}

#[test]
fn detail_sandbox_uses_cached_runtime_spec() {
    let mut sandbox = test_sandbox();
    sandbox.template_id = Some("cached-template".to_string());
    sandbox.vcpu = Some(4);
    sandbox.memory_mib = Some(8192);
    sandbox.disk_mib = Some(32768);
    let response = SandboxResponse {
        template: None,
        disk_usage_bytes: None,
        ..native_sandbox_response(sandbox.id)
    };

    let detail = build_detail_sandbox(
        &test_ecw_credential_keyring(),
        &sandbox,
        &response,
        Some(TEST_ECW_HOST.to_string()),
    )
    .unwrap();

    assert_eq!(detail.template_id, "cached-template");
    assert_eq!(detail.cpu_count, 4);
    assert_eq!(detail.memory_mb, 8192);
    assert_eq!(detail.disk_size_mb, 32768);
    assert_eq!(detail.domain.as_deref(), Some(TEST_ECW_HOST));
}

#[test]
fn detail_reports_authoritative_federated_ownership_not_metadata() {
    let mut sandbox = test_sandbox();
    sandbox.metadata.insert(
        "space.owner".into(),
        SandboxMetadataValue::String(
            r#"{"source":"federated_identity","orgID":"forged-org"}"#.into(),
        ),
    );
    let response = native_sandbox_response(sandbox.id);
    let mut ownerships = Vec::new();
    for (source, issuer, org, expected) in [
        (
            SandboxOwnerSource::Local,
            None,
            None,
            serde_json::json!({"source": "local"}),
        ),
        (
            SandboxOwnerSource::FederatedIdentity,
            Some("example-issuer"),
            Some("tenant-org"),
            serde_json::json!({"source": "federated_identity", "issuer": "example-issuer", "orgID": "tenant-org"}),
        ),
    ] {
        sandbox.owner_source = source;
        sandbox.upstream_issuer = issuer.map(str::to_owned);
        sandbox.upstream_org_id = org.map(str::to_owned);
        let detail =
            build_detail_sandbox(&test_ecw_credential_keyring(), &sandbox, &response, None)
                .unwrap();
        // Compared as parsed values, so the order serde_json keeps an
        // object's keys in, which a feature can change, does not matter.
        assert_eq!(
            serde_json::to_value(&detail).unwrap()["ownership"],
            expected
        );
        // The snapshot takes the typed ownership, which serializes its keys in
        // the order it declares them, whatever the features.
        ownerships.push(detail.ownership);
    }
    insta::assert_json_snapshot!(ownerships, @r#"
    [
      {
        "source": "local"
      },
      {
        "source": "federated_identity",
        "issuer": "example-issuer",
        "orgID": "tenant-org"
      }
    ]
    "#);

    sandbox.upstream_org_id = None;
    build_detail_sandbox(&test_ecw_credential_keyring(), &sandbox, &response, None)
        .expect_err("incomplete federated ownership must be rejected");
}

#[test]
fn sandbox_template_id_does_not_append_content_hash() {
    let mut sandbox = test_sandbox();
    sandbox.template_id = Some("app-runtime".to_string());
    sandbox.content_hash = Some("66c258cefa258e64704c18490fee0c7e2ef4da15".to_string());
    let response = SandboxResponse {
        template: Some("app-runtime".to_string()),
        ..native_sandbox_response(sandbox.id)
    };

    assert_eq!(
        sandbox_template_id(&sandbox, &response, &super::E2bRuntimeSpec::default()),
        "app-runtime"
    );
}

#[test]
fn sandbox_template_id_preserves_unpinned_template_id() {
    let mut sandbox = test_sandbox();
    sandbox.template_id = Some("app-runtime".to_string());
    let response = SandboxResponse {
        template: Some("app-runtime".to_string()),
        ..native_sandbox_response(sandbox.id)
    };

    assert_eq!(
        sandbox_template_id(&sandbox, &response, &super::E2bRuntimeSpec::default()),
        "app-runtime"
    );
}

async fn e2b_path_requires_api_key(path: &str, host: Option<&str>) {
    let response = e2b_path_response(path, host).await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(
        value,
        json!({
            "code": 401,
            "message": "Invalid or missing API key"
        })
    );
}

async fn e2b_path_response(path: &str, host: Option<&str>) -> axum::response::Response {
    let state = test_state().await;
    let app =
        path_root_router_with_ecw_hosts(state.clone(), test_ecw_host_config()).with_state(state);
    let mut request = Request::builder().uri(path);

    if let Some(host) = host {
        request = request.header(header::HOST, host);
    }

    app.oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn e2b_path_response_with_logs(
    path: &str,
    host: Option<&str>,
) -> (axum::response::Response, Vec<CapturedEvent>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(EventFieldCapture {
        events: Arc::clone(&events),
    });
    let guard = tracing::subscriber::set_default(subscriber);
    let response = e2b_path_response(path, host).await;
    drop(guard);

    let events = events.lock().unwrap().clone();
    (response, events)
}

fn only_ecw_request_log(events: &[CapturedEvent]) -> &[(String, String)] {
    let matching = ecw_request_logs(events);
    assert_eq!(matching.len(), 1, "events={events:?}");
    matching[0]
}

fn assert_no_ecw_request_log(events: &[CapturedEvent]) {
    let matching = ecw_request_logs(events);
    assert!(matching.is_empty(), "events={events:?}");
}

fn ecw_request_logs(events: &[CapturedEvent]) -> Vec<&[(String, String)]> {
    events
        .iter()
        .filter(|event| {
            event.iter().any(|(field_name, field_value)| {
                field_name == "event_type" && field_value == ECW_SANDBOX_API_LOG_EVENT
            })
        })
        .map(Vec::as_slice)
        .collect()
}

fn test_ecw_host_config() -> EcwHostConfig {
    EcwHostConfig::from_env_value(Some(
        r#"[
            {"apiHost":"api.e2b.example.test","host":"e2b.example.test"},
            {"apiHost":"api.e2b.staging.example.test","host":"e2b.staging.example.test"}
        ]"#,
    ))
}

/// The ECW half of the contention attribution, which the public-surface table
/// in `routes/public/tests.rs` does not reach.
///
/// Both entry points matter and neither was covered: `translate::controller_error`
/// is the path for every controller error on this surface, and
/// `fork::fork_store_error` is the fork-admission path, whose advisory-lock
/// race is the case the ECW comments single out. A refactor dropping either
/// early return would leave every ECW contention 503 re-labelled
/// `Cluster`/`BackendStatus` with the suite green.
#[tokio::test(flavor = "current_thread")]
async fn ecw_contention_keeps_its_own_attribution() -> pplx_space_test_env::TestResult {
    use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};

    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };

    // Controller path.
    let mut contended = crate::controllers::ControllerError::service_unavailable("contended");
    contended.mark_lock_contention_for_test();
    let mapped = super::translate::controller_error(contended);
    assert_eq!(
        mapped.status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        mapped.classification_for_test(),
        (ResponseOrigin::Api, ResponseKind::Internal),
        "a Postgres lock race is this service's, not the fleet's"
    );

    // A non-contention 503 keeps the fleet attribution, so the branch is doing
    // the discriminating rather than the status code.
    let fleet = crate::controllers::ControllerError::service_unavailable("node is gone");
    assert_eq!(
        super::translate::controller_error(fleet).classification_for_test(),
        (ResponseOrigin::Cluster, ResponseKind::BackendStatus)
    );

    // Fork-admission path.
    let contended = crate::public_operations::PublicOperationStoreError::Sql(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03")
            .await
            .into(),
    );
    let mapped = super::fork::fork_store_error_for_test("admit fork", contended);
    assert_eq!(
        mapped.status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );

    // A real conflict on the same path stays a 500.
    let conflict = crate::public_operations::PublicOperationStoreError::Sql(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "23505")
            .await
            .into(),
    );
    assert_eq!(
        super::fork::fork_store_error_for_test("admit fork", conflict).status_for_test(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );

    // The replay probe, which runs *before* admission. A 500 here is worse than
    // a 500 after it: the callers who reach the probe are exactly the ones
    // holding an idempotency key, whose retry would find the committed record
    // and get the deduped answer instead of forking twice.
    let contended = crate::fork_operations::AdmitForkOperationError::Store(
        crate::public_operations::PublicOperationStoreError::Sql(
            pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03")
                .await
                .into(),
        ),
    );
    assert_eq!(
        super::fork::fork_admission_error_for_test("observe fork replay", contended)
            .status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a lock race on the replay probe must be retryable"
    );

    // A non-store admission failure on the same path is a real 500: a bad
    // fingerprint or an incomplete federated context does not get better on
    // retry.
    assert_eq!(
        super::fork::fork_admission_error_for_test(
            "observe fork replay",
            crate::fork_operations::AdmitForkOperationError::IncompleteFederatedContext,
        )
        .status_for_test(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );

    // A memory drop holding the source sealed ends when the drop commits or
    // its seal lapses, so the fork is retryable.
    assert_eq!(
        super::fork::fork_admission_error_for_test(
            "admit fork",
            crate::fork_operations::AdmitForkOperationError::SourceMemoryDropInProgress,
        )
        .status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );

    // The federated-owner materialization. Its contention case has to reach
    // the translator (so it lands `Api`/`Internal` rather than a fleet fault),
    // but *only* its contention case: the translator's fallthrough stamps
    // `Cluster`/`BackendStatus`, so routing every outcome through it would
    // blame the sandbox fleet for a decode failure in this service's own
    // upsert. Both directions asserted, because fixing one by inverting it is
    // exactly how this regressed once.
    let contended = crate::federated_identity::MaterializeOwnerError::Organization(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03")
            .await
            .into(),
    );
    let mapped = super::fork::fork_owner_error_for_test(contended);
    assert_eq!(
        mapped.classification_for_test(),
        (ResponseOrigin::Api, ResponseKind::Internal),
        "a lock race on the owner upsert is this service's database"
    );
    assert_eq!(
        mapped.status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );

    let internal = crate::federated_identity::MaterializeOwnerError::Organization(
        sqlx::Error::RowNotFound.into(),
    );
    let mapped = super::fork::fork_owner_error_for_test(internal);
    assert_eq!(
        mapped.status_for_test(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        mapped.classification_for_test(),
        (ResponseOrigin::Api, ResponseKind::Internal),
        "a non-contention failure in our own upsert is not the fleet's"
    );

    // The fork path's bare reads — the replay-owner `organizations` lookup and
    // the persisted deadline. They are ordinary reads with no locking clause,
    // which is exactly why they were left on the 500: nothing in the SQL says
    // they can block, and under the role bound they can.
    let contended = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03").await,
    );
    assert_eq!(
        super::fork::fork_sql_error_for_test("resolve fork replay owner", &contended)
            .status_for_test(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    let real = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "23505").await,
    );
    assert_eq!(
        super::fork::fork_sql_error_for_test("resolve fork replay owner", &real).status_for_test(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    Ok(())
}

/// Route-level regression for grant renewal on reconnect: drives the real
/// `/connect` handler and proves a carried grant advances the persisted
/// row's blob and expiry — deleting the handler's persistence block fails
/// this test. Renewal ordering (issued-at monotone, expiry fallback, stale
/// skips) is the store's contract, owned by the `schema_tests` suite.
#[tokio::test(flavor = "current_thread")]
async fn connect_renews_the_persisted_federated_grant() -> TestResult {
    use crate::federated_identity::{
        DEFAULT_FEDERATED_GRANT_AUDIENCE, FEDERATED_OWNER_GRANT_PURPOSE,
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, FEDERATED_SERVICE_GRANT_HEADER,
        FederatedServiceGrant, upsert_sandbox_federated_service_grant,
    };

    let db = pg_test_db().await?;
    let fixture = federated_connect_fixture(&db).await?;
    let now_unix = time::OffsetDateTime::now_utc().unix_timestamp();
    let initial_expiry = now_unix + 3 * 24 * 3600;
    let fresher_expiry = now_unix + 7 * 24 * 3600;
    upsert_sandbox_federated_service_grant(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        fixture.sandbox_id,
        &fixture.owner,
        &FederatedServiceGrant::from_unix_expiry(b"initial-grant".to_vec(), initial_expiry)?,
        DEFAULT_FEDERATED_GRANT_AUDIENCE,
        FEDERATED_OWNER_GRANT_PURPOSE,
    )
    .await?;

    let response = fixture
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/sandboxes/{}/connect", fixture.sandbox_id))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(FEDERATED_SERVICE_GRANT_HEADER, "renewed-grant")
                .header(
                    FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
                    fresher_expiry.to_string(),
                )
                .body(Body::empty())?,
        )
        .await?;
    assert_ne!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "a valid grant must never be rejected"
    );
    // The organization's only sandbox is the fixture's, so its live grant is
    // that sandbox's.
    let grant = pplx_space_federated_grant_store::live_federated_grant_prefer_sandbox(
        &db.pool,
        fixture.org_id,
        DEFAULT_FEDERATED_GRANT_AUDIENCE,
        FEDERATED_OWNER_GRANT_PURPOSE,
        fixture.sandbox_id,
    )
    .await?
    .ok_or("the sandbox has a live grant")?;
    assert_eq!(
        (grant.sandbox_id, grant.grant_blob),
        (fixture.sandbox_id, b"renewed-grant".to_vec())
    );
    assert_eq!(grant.expires_at_unix, fresher_expiry);

    Ok(())
}

/// Refresh and connect renew the federated grant only once their lifecycle
/// checks pass, on every stored lifecycle. A row refused by either check
/// answers its status and gets no grant, even when its stored grant has
/// expired and the offer is older, which on a renewing refresh is the store's
/// retryable stale-renewal 503. The terminal check refuses `stopped`, `failed`,
/// `quarantined` and the tombstones on both routes, and connect's teardown
/// check refuses `stopping` and `deleting`. Refresh has no teardown check, so
/// it still renews `stopping` and `deleting`; every other row (`paused` and
/// `suspended` read as Paused) renews on both routes.
#[tokio::test(flavor = "current_thread")]
async fn grant_renewal_follows_the_lifecycle_checks() -> TestResult {
    let db = pg_test_db().await?;
    let fixture = federated_connect_fixture(&db).await?;
    let now_unix = time::OffsetDateTime::now_utc().unix_timestamp();
    for &stored in StoredSandboxLifecycle::all() {
        let lifecycle = stored.as_str();
        for route in ["connect", "refreshes"] {
            let label = format!("{route} on a {lifecycle} sandbox");
            let expected = grant_offer_outcome(stored, route);
            let refused_status = match expected {
                GrantOfferOutcome::Refused(status) => Some(status),
                GrantOfferOutcome::Renewed { .. } => None,
            };

            // No stored grant and a fresh offer: renewal stores it. A connect's
            // wake or touch may rewrite the row, so each request sets it.
            sqlx::query(sql!(
                "DELETE FROM sandbox_federated_service_grants WHERE sandbox_id = $1"
            ))
            .bind(fixture.sandbox_id)
            .execute(&db.pool)
            .await?;
            set_sandbox_lifecycle(&db.pool, fixture.sandbox_id, lifecycle).await?;
            let response =
                offer_federated_grant(&fixture, route, b"offered-grant", now_unix, None).await?;
            if let Some(status) = refused_status {
                assert_eq!(response.status(), status, "{label}");
            }
            assert_eq!(
                stored_federated_grant_blob(&db.pool, fixture.sandbox_id).await?,
                refused_status.is_none().then(|| b"offered-grant".to_vec()),
                "{label}"
            );

            // An expired stored grant and an older offer.
            store_expired_federated_grant(&db.pool, &fixture, now_unix).await?;
            set_sandbox_lifecycle(&db.pool, fixture.sandbox_id, lifecycle).await?;
            let response = offer_federated_grant(
                &fixture,
                route,
                b"older-grant",
                now_unix,
                Some(now_unix - 2 * 3600),
            )
            .await?;
            let stale_status = match expected {
                GrantOfferOutcome::Refused(status) => Some(status),
                GrantOfferOutcome::Renewed { stale_status } => stale_status,
            };
            if let Some(status) = stale_status {
                assert_eq!(response.status(), status, "{label}, stale renewal");
            }
            assert_eq!(
                stored_federated_grant_blob(&db.pool, fixture.sandbox_id).await?,
                Some(b"stored-grant".to_vec()),
                "{label}, stale renewal"
            );
        }
    }
    Ok(())
}

/// What an ECW route does with a federated grant offered on a row.
#[derive(Clone, Copy)]
enum GrantOfferOutcome {
    /// A lifecycle check answers this status before any grant is stored.
    Refused(StatusCode),
    /// The route stores a fresh offer. An older offer over an expired stored
    /// grant answers `stale_status` when it is set.
    Renewed { stale_status: Option<StatusCode> },
}

/// The outcome of offering a grant to `route` on a `stored` row. Matches
/// every lifecycle without a wildcard, so a new one fails to build here until
/// it is classified.
fn grant_offer_outcome(stored: StoredSandboxLifecycle, route: &str) -> GrantOfferOutcome {
    let refresh = route == "refreshes";
    let renewed = GrantOfferOutcome::Renewed {
        stale_status: refresh.then_some(StatusCode::SERVICE_UNAVAILABLE),
    };
    let lifecycle = match stored {
        StoredSandboxLifecycle::Live(lifecycle) => lifecycle,
        StoredSandboxLifecycle::Deleted => {
            return GrantOfferOutcome::Refused(StatusCode::NOT_FOUND);
        }
    };
    match lifecycle {
        SandboxLifecycle::Failed => GrantOfferOutcome::Refused(StatusCode::INTERNAL_SERVER_ERROR),
        SandboxLifecycle::Quarantined => GrantOfferOutcome::Refused(StatusCode::CONFLICT),
        SandboxLifecycle::Stopped => GrantOfferOutcome::Refused(StatusCode::NOT_FOUND),
        // Connect's teardown check refuses these; refresh has none.
        SandboxLifecycle::Stopping | SandboxLifecycle::Deleting => {
            if refresh {
                renewed
            } else {
                GrantOfferOutcome::Refused(StatusCode::CONFLICT)
            }
        }
        SandboxLifecycle::Created
        | SandboxLifecycle::Creating
        | SandboxLifecycle::Starting
        | SandboxLifecycle::Started
        | SandboxLifecycle::Restoring
        | SandboxLifecycle::Pausing
        | SandboxLifecycle::Paused
        | SandboxLifecycle::Resuming
        | SandboxLifecycle::Suspending
        | SandboxLifecycle::Suspended
        | SandboxLifecycle::Checkpointing => renewed,
    }
}

/// Posts to the sandbox's ECW `route` offering `grant`, which expires a week
/// after `now_unix`.
async fn offer_federated_grant(
    fixture: &FederatedConnectFixture,
    route: &str,
    grant: &[u8],
    now_unix: i64,
    issued_at_unix: Option<i64>,
) -> TestResult<Response> {
    use crate::federated_identity::{
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, FEDERATED_SERVICE_GRANT_HEADER,
        FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER,
    };

    let mut request = Request::builder()
        .method("POST")
        .uri(format!("/sandboxes/{}/{route}", fixture.sandbox_id))
        .header(header::HOST, TEST_ECW_API_HOST)
        .header(FEDERATED_SERVICE_GRANT_HEADER, grant)
        .header(
            FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
            (now_unix + 7 * 24 * 3600).to_string(),
        );
    if let Some(issued_at_unix) = issued_at_unix {
        request = request.header(
            FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER,
            issued_at_unix.to_string(),
        );
    }
    Ok(fixture
        .app
        .clone()
        .oneshot(request.body(Body::empty())?)
        .await?)
}

/// Replaces the sandbox's grant with `stored-grant`, issued an hour before
/// `now_unix` and since expired.
async fn store_expired_federated_grant(
    pool: &sqlx::PgPool,
    fixture: &FederatedConnectFixture,
    now_unix: i64,
) -> TestResult {
    use crate::federated_identity::{
        DEFAULT_FEDERATED_GRANT_AUDIENCE, FEDERATED_OWNER_GRANT_PURPOSE, FederatedServiceGrant,
        upsert_sandbox_federated_service_grant,
    };

    sqlx::query(sql!(
        "DELETE FROM sandbox_federated_service_grants WHERE sandbox_id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(pool)
    .await?;
    upsert_sandbox_federated_service_grant(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        fixture.sandbox_id,
        &fixture.owner,
        &FederatedServiceGrant::from_unix_expiry(b"stored-grant".to_vec(), now_unix + 24 * 3600)?
            .with_issued_at_unix(now_unix - 3600)?,
        DEFAULT_FEDERATED_GRANT_AUDIENCE,
        FEDERATED_OWNER_GRANT_PURPOSE,
    )
    .await?;
    // Age the stored grant into expiry. The BEFORE UPDATE trigger would stamp
    // updated_at past the new expiry and trip the row's CHECK.
    sqlx::query(sql!(
        "ALTER TABLE sandbox_federated_service_grants DISABLE TRIGGER USER"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_federated_service_grants
         SET grant_expires_at = NOW() - INTERVAL '1 minute',
             updated_at = NOW() - INTERVAL '2 hours'
         WHERE sandbox_id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "ALTER TABLE sandbox_federated_service_grants ENABLE TRIGGER USER"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn set_sandbox_lifecycle(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
) -> TestResult {
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, lifecycle).await?;
    Ok(())
}

async fn stored_federated_grant_blob(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<Vec<u8>>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT grant_blob FROM sandbox_federated_service_grants WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(pool)
    .await?)
}

struct FederatedConnectFixture {
    app: Router,
    sandbox_id: SandboxId,
    owner: crate::federated_identity::FederatedOwner,
    org_id: OrgId,
}

/// A federated-owned sandbox behind the real e2b router, with the federated
/// owner injected as the auth extension the middleware would attach.
async fn federated_connect_fixture(db: &TestDb) -> TestResult<FederatedConnectFixture> {
    use pplx_space_accounts::{UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId};

    let sandbox_id = SandboxId::new();
    let proposed_org_id = OrgId::new();
    let org_id = pplx_space_accounts_store::organizations::upsert_federated_organization(
        &db.pool,
        pplx_space_accounts_store::FederatedOrganization {
            proposed_id: proposed_org_id,
            name: "Federated Connect Org",
            slug: &format!("federated-connect-{proposed_org_id}"),
            upstream_issuer: "example-issuer",
            upstream_org_id: "example-org-1",
        },
    )
    .await?;
    let proposed_user_id = UserId::new();
    let user_id = pplx_space_accounts_store::users::upsert_federated_user(
        &db.pool,
        pplx_space_accounts_store::FederatedUser {
            proposed_id: proposed_user_id,
            proposed_email: &format!("federated-connect-{proposed_user_id}@space.invalid"),
            display_name: "Federated Connect User",
            org_id,
            upstream_issuer: "example-issuer",
            upstream_subject_id: "123",
        },
    )
    .await?
    .id;
    SandboxSeed {
        user_id,
        org_id,
        ..SandboxSeed::new(sandbox_id)
    }
    .create(&db.pool)
    .await?;

    let owner = crate::federated_identity::FederatedOwner {
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("example-org-1")?,
        subject_id: UpstreamSubjectId::parse("123")?,
    };
    let org = pplx_space_accounts_store::organizations::get_organization(&db.pool, org_id)
        .await?
        .ok_or("the federated organization exists")?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(crate::middleware::auth::AuthFederatedOwner(
            owner.clone(),
        )))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);
    Ok(FederatedConnectFixture {
        app,
        sandbox_id,
        owner,
        org_id,
    })
}

/// While the federated grant leg ramps, a bare connect (no grant pair) is not
/// rejected for the missing grant; it proceeds and fails later for the unknown
/// sandbox.
#[tokio::test]
async fn connect_without_a_grant_is_not_rejected_during_the_ramp() {
    let db = pg_test_db().await.expect("test db");
    let fixture = federated_connect_fixture(&db).await.expect("fixture");
    let bare_connect = Request::builder()
        .method("POST")
        .uri(format!("/sandboxes/{}/connect", Uuid::now_v7()))
        .header(header::HOST, TEST_ECW_API_HOST)
        .body(Body::empty())
        .expect("request");

    let response = fixture
        .app
        .clone()
        .oneshot(bare_connect)
        .await
        .expect("router");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[rstest]
#[case::status(Method::GET, "/templates/tenant-inputs/builds/foreign/status", "")]
#[case::start(Method::POST, "/v2/templates/tenant-inputs/builds/foreign", "{}")]
#[tokio::test]
async fn template_build_rejects_another_orgs_inputs(
    #[future] template_alias_fixture: TestResult<TemplateAliasFixture>,
    #[case] method: Method,
    #[case] path: &str,
    #[case] body: &str,
) -> TestResult {
    let fixture = template_alias_fixture.await?;
    pplx_space_template_store::build_jobs::record_accepted(
        &fixture.pool,
        pplx_space_template_store::build_jobs::AcceptedBuild {
            template: &"tenant-inputs".parse()?,
            build_id: "foreign",
            daemon_job_id: pplx_space_template_model::BuildRunId::new(),
            builder_node_id: None,
            org_id: OrgId::from_uuid(Uuid::from_u128(2)),
        },
    )
    .await?
    .then_some(())
    .ok_or("the foreign build is new")?;

    let response = fixture
        .client
        .app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("x-api-key", TEMPLATE_ALIAS_API_KEY)
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_owned()))?,
        )
        .await?;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn unsupported_connect_policy_and_local_reset_remain_terminal_preconditions() {
    for message in [
        "connect requires an AccessIdle stage, optionally followed by Delete",
        "local lifecycle policy overrides cluster timeout",
    ] {
        let response = super::controller_error(crate::controllers::ControllerError::from(
            tonic::Status::failed_precondition(message),
        ))
        .into_response();
        assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        assert!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .is_none()
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn connect_applies_deadline_after_slow_activation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = start_connect_route_sim_worker(node).await?;
    insert_connect_route_ready_worker(&db.pool, node, worker.endpoint()).await?;
    let sandbox = SandboxId::new();
    insert_connect_route_sandbox(&db.pool, sandbox, "suspended", "on_node", Some(node)).await?;
    initialize_route_provenance(&db.pool, sandbox).await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    // Supply the original activity timestamp, as retained across a slow wake.
    // No wall-clock sleep: freshness must be independent of its age.
    let accepted = jiff::Timestamp::now().as_second() - 90;
    let response = super::lifecycle::connect_sandbox_inner(
        axum::extract::State(state),
        super::hosts::MatchedEcwHost(super::hosts::EcwHostPair {
            api_host: "api.e2b.example.test".into(),
            host: "e2b.example.test".into(),
        }),
        Extension(AuthOrg(org)),
        None,
        axum::extract::Path(sandbox.to_string()),
        HeaderMap::new(),
        Some(crate::e2b::E2bJson(super::ConnectSandboxRequestE2b {
            timeout: Some(900),
            memory: None,
        })),
        prost_types::Timestamp {
            seconds: accepted,
            nanos: 0,
        },
    )
    .await
    .map_err(|error| format!("connect failed: {:?}", error.into_response().status()))?;
    assert_eq!(response.0.sandbox_id, sandbox.to_string());
    let record = worker.state().get(&sandbox.to_string()).await?;
    assert_eq!(record.status, status::RUNNING);
    assert_eq!(record.access_extended_until, Some(accepted + 900));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deadline_routes_resolve_unpublished_execution_identity() -> TestResult {
    use prost::Message;

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = start_connect_route_sim_worker(node).await?;
    insert_connect_route_ready_worker(&db.pool, node, worker.endpoint()).await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    for (label, route, requested, generation, published_generation, expected_status) in [
        (
            "changed reset",
            "timeout",
            120,
            Some(7),
            None,
            StatusCode::NO_CONTENT,
        ),
        (
            "same-value reset",
            "timeout",
            300,
            Some(7),
            None,
            StatusCode::NO_CONTENT,
        ),
        ("extension", "connect", 1200, Some(7), None, StatusCode::OK),
        (
            "unidentified reset",
            "timeout",
            300,
            None,
            None,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            "unidentified extension",
            "connect",
            1200,
            None,
            None,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            "published identity with omitted State generation",
            "timeout",
            300,
            None,
            Some(7_i64),
            StatusCode::NO_CONTENT,
        ),
        (
            "superseded execution",
            "timeout",
            300,
            Some(7),
            Some(6_i64),
            StatusCode::PRECONDITION_FAILED,
        ),
    ] {
        let sandbox = SandboxId::new();
        let key = sandbox.to_string();
        // The worker has a resident execution, but its receipt has not reached
        // the API. A missing receipt cannot turn a timeout reset into a no-op.
        insert_connect_route_sandbox(&db.pool, sandbox, "started", "on_node", Some(node)).await?;
        let policy = e2b_auto_lifecycle_policy(300, true, false);
        // The row is new, so the verb's reset of the published lifecycle
        // state and deadline leaves the column defaults it already holds.
        pplx_space_sandbox_store::set_auto_lifecycle_policy(&db.pool, sandbox, &policy)
            .await?
            .then_some(())
            .ok_or("the sandbox is recorded")?;
        if let Some(published_generation) = published_generation {
            accept_direct_route(
                &db.pool,
                sandbox,
                node,
                7,
                published_generation,
                Uuid::now_v7(),
            )
            .await?;
        }
        worker.state().ensure_default_running(&key).await?;
        worker
            .state()
            .set_route_identity_provenance(&key, Some(7), generation, None)
            .await?;
        let floor = jiff::Timestamp::now().as_second() + 900;
        worker
            .state()
            .apply_access_deadline(
                &key,
                Some(floor),
                Some(crate::controllers::auto_lifecycle::policy_to_proto(&policy).encode_to_vec()),
            )
            .await?;

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/sandboxes/{sandbox}/{route}"))
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(r#"{{"timeout":{requested}}}"#)))?,
            )
            .await?;
        assert_eq!(response.status(), expected_status, "{label}");
        let runtime = worker.state().get(&key).await?;
        assert_eq!(
            runtime.status,
            status::RUNNING,
            "{label}: must not recreate execution"
        );
        assert_eq!(runtime.execution_generation, generation, "{label}");
        if !expected_status.is_success() {
            assert_eq!(runtime.access_extended_until, Some(floor), "{label}");
        } else if route == "timeout" {
            assert_eq!(
                runtime.access_extended_until, None,
                "{label}: reset must reach worker"
            );
            assert_eq!(
                runtime.access_idle_policy,
                crate::controllers::auto_lifecycle::policy_to_proto(&e2b_auto_lifecycle_policy(
                    requested, true, false
                ))
                .encode_to_vec(),
                "{label}"
            );
        } else {
            assert!(
                runtime
                    .access_extended_until
                    .is_some_and(|deadline| deadline >= floor + 300),
                "{label}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn timeout_route_distinguishes_dormant_intent_from_unreachable_execution() -> TestResult {
    let db = pg_test_db().await?;
    let org = seed_organization(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    for (label, lifecycle, managed_by, assigned, requested, expected_status, duplicate_wake) in [
        (
            "suspended changed",
            "suspended",
            "space",
            false,
            120_u32,
            StatusCode::NO_CONTENT,
            false,
        ),
        (
            "suspended unchanged",
            "suspended",
            "space",
            false,
            300,
            StatusCode::NO_CONTENT,
            false,
        ),
        (
            "unplaced started changed",
            "started",
            "k8s",
            false,
            120,
            StatusCode::NO_CONTENT,
            false,
        ),
        (
            "unplaced started unchanged",
            "started",
            "k8s",
            false,
            300,
            StatusCode::NO_CONTENT,
            false,
        ),
        (
            "assigned unreachable changed",
            "started",
            "space",
            true,
            120,
            StatusCode::SERVICE_UNAVAILABLE,
            false,
        ),
        (
            "assigned unreachable unchanged",
            "started",
            "space",
            true,
            300,
            StatusCode::SERVICE_UNAVAILABLE,
            false,
        ),
        (
            "direct row its suspend released remains uncertain",
            "started",
            "space",
            false,
            120,
            StatusCode::SERVICE_UNAVAILABLE,
            false,
        ),
        (
            "equivalent noncanonical policy unchanged",
            "started",
            "k8s",
            false,
            300,
            StatusCode::NO_CONTENT,
            true,
        ),
        (
            "noncanonical policy changed",
            "started",
            "k8s",
            false,
            120,
            StatusCode::NO_CONTENT,
            true,
        ),
    ] {
        let sandbox_id = SandboxId::new();
        // An assigned worker without a published endpoint is not evidence of
        // absence. Kubernetes has durable activation ownership; its unplaced
        // intent needs no RPC, while direct launch has no equivalent proof.
        let node = NodeId::new();
        if managed_by == "k8s" {
            register_k8s_worker(&db.pool, node).await?;
        } else {
            register_worker(&db.pool, node).await?;
        }
        let mut initial_policy = e2b_auto_lifecycle_policy(300, true, duplicate_wake);
        if duplicate_wake {
            initial_policy.wake.on.push(initial_policy.wake.on[0]);
        }
        SandboxSeed {
            managed_by,
            auto_lifecycle: initial_policy.clone(),
            ..SandboxSeed::new(sandbox_id)
        }
        .create(&db.pool)
        .await?;
        drive_sandbox_to(&db.pool, sandbox_id, lifecycle, Some(node)).await?;
        // The node it ran on scheduled its next automatic transition, and an
        // unassigned sandbox has since been released.
        pplx_space_sandbox_store::ingest::record_published_idle_deadlines(
            &db.pool,
            node,
            json!([{
                "sandbox_id": sandbox_id,
                "next_auto_event_at": (OffsetDateTime::now_utc() + time::Duration::seconds(300))
                    .format(&time::format_description::well_known::Rfc3339)?,
            }]),
        )
        .await?;
        if !assigned {
            match (managed_by, lifecycle) {
                // Its pod was torn down.
                ("k8s", _) => unplace_sandbox(&db.pool, sandbox_id).await?,
                // The node reported it suspended.
                (_, "suspended") => finalize_node_suspend(&db.pool, sandbox_id).await?,
                // A wake raced its node's suspend: the suspend projection
                // released the node and kept it as the target, and the wake's
                // completion stamped `started`, as
                // `DirectSubstrate::adopt_live_source_record` describes.
                _ => {
                    finalize_node_suspend(&db.pool, sandbox_id).await?;
                    pplx_space_sandbox_store::wake::complete_wake(&db.pool, sandbox_id, false)
                        .await?
                        .then_some(())
                        .ok_or("the wake completes")?;
                }
            }
        }

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/sandboxes/{sandbox_id}/timeout"))
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(format!(r#"{{"timeout":{requested}}}"#)))?,
            )
            .await?;
        assert_eq!(response.status(), expected_status, "{label}");

        let stored = stored_auto_lifecycle(&db.pool, sandbox_id).await?;
        let config = e2b_lifecycle_config_from_policy(&stored).expect("e2b lifecycle");
        assert_eq!(config.timeout_secs, requested, "{label}");
        assert!(config.auto_pause, "{label}");
        assert_eq!(config.auto_resume, duplicate_wake, "{label}");
        let scheduling_preserved = sandbox_record(&db.pool, sandbox_id)
            .await?
            .next_auto_event_at
            .is_some();
        assert_eq!(scheduling_preserved, requested == 300, "{label}");
        if requested == 300 {
            assert_eq!(
                stored, initial_policy,
                "equivalent policy must not be rewritten: {label}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn timeout_observes_existing_activation_without_retargeting_or_restarting() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = start_connect_route_sim_worker(node).await?;
    insert_connect_route_ready_worker(&db.pool, node, worker.endpoint()).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;

    for outcome in ["ready", "superseded", "expired"] {
        let id = SandboxId::new();
        let key = id.to_string();
        insert_connect_route_sandbox(&db.pool, id, "started", "on_node", Some(node)).await?;
        accept_direct_route(&db.pool, id, node, 7, 7, Uuid::now_v7()).await?;
        worker.state().ensure_default_running(&key).await?;
        worker
            .state()
            .set_route_identity_provenance(&key, Some(7), Some(7), None)
            .await?;
        worker.state().set_status(&key, status::CREATING).await?;
        let floor = jiff::Timestamp::now().as_second() + 900;
        worker
            .state()
            .apply_access_deadline(&key, Some(floor), None)
            .await?;
        let mut sandbox = test_sandbox();
        sandbox.id = id;
        sandbox.lifecycle = "started".into();
        sandbox.active_execution_generation = Some(7);
        let deadline = tokio::time::Instant::now()
            + if outcome == "expired" {
                Duration::from_millis(350)
            } else {
                Duration::from_secs(5)
            };
        let observed_at = prost_types::Timestamp {
            seconds: jiff::Timestamp::now().as_second(),
            nanos: 0,
        };
        let pool_db = pplx_space_postgres_pool::Db::from(db.pool.clone());
        let operation = state.sandbox_controller.set_access_idle_timeout(
            &pool_db,
            &sandbox,
            120,
            observed_at,
            deadline,
            None,
        );
        tokio::pin!(operation);
        // Observe the transaction's real commit before changing activation
        // evidence. The request must remain pending while the worker is creating.
        let committed = async {
            loop {
                let policy = stored_auto_lifecycle(&db.pool, id).await?;
                if e2b_lifecycle_config_from_policy(&policy).is_some_and(|p| p.timeout_secs == 120)
                {
                    return TestResult::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            result = &mut operation => panic!("{outcome}: completed before activation: {result:?}"),
            result = committed => result?,
        }
        // This short real-time bound exercises the network observation loop;
        // simulated time cannot reliably drive the live HTTP/2 connection.
        assert!(
            tokio::time::timeout(Duration::from_millis(120), &mut operation)
                .await
                .is_err(),
            "{outcome}: timeout must not reset a creating execution"
        );
        assert_eq!(
            worker.state().get(&key).await?.access_extended_until,
            Some(floor)
        );
        match outcome {
            "ready" => {
                worker.state().set_status(&key, status::RUNNING).await?;
            }
            "superseded" => {
                // A newer execution's receipt reached the API.
                accept_direct_route(&db.pool, id, node, 7, 8, Uuid::now_v7()).await?;
            }
            "expired" => {}
            _ => unreachable!(),
        }
        let result = operation.await;
        if outcome == "ready" {
            assert!(result.is_ok(), "{result:?}");
        } else {
            assert_eq!(
                result.expect_err("activation cannot accept reset").status(),
                if outcome == "superseded" {
                    StatusCode::PRECONDITION_FAILED
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            );
        }
        let runtime = worker.state().get(&key).await?;
        assert_eq!(
            runtime.execution_generation,
            Some(7),
            "{outcome}: never replace execution"
        );
        assert_eq!(
            runtime.status,
            if outcome == "ready" {
                status::RUNNING
            } else {
                status::CREATING
            }
        );
        assert_eq!(
            runtime.access_extended_until,
            if outcome == "ready" {
                None
            } else {
                Some(floor)
            }
        );
    }
    Ok(())
}

/// The seeded organization and its user, as the ECW auth layers present them.
async fn seed_ecw_caller(pool: &PgPool) -> TestResult<(Organization, crate::models::User)> {
    Ok((seed_organization(pool).await?, seed_user(pool).await?))
}

/// The ids of every recorded fork operation.
async fn fork_operations(pool: &PgPool) -> TestResult<Vec<Uuid>> {
    Ok(pplx_space_public_operation_store::operations::list_admin(
        pool,
        pplx_space_public_operation_store::operations::AdminOperationFilter {
            org_id: None,
            state: None,
            kind: Some(pplx_space_public_api::OperationKind::ForkSandbox),
            target_type: None,
            target_ids: None,
            limit: i64::MAX,
        },
    )
    .await?
    .into_iter()
    .map(|row| row.operation.operation_id)
    .collect())
}

/// Seeds the `seed` template with a `latest` release an ECW create resolves.
async fn seed_ecw_create_template(pool: &PgPool) -> TestResult {
    seed_template(pool, "sha256:ecw-create-seed").await
}

/// A create whose `space.resources` the native API refuses is a 400 naming the
/// bounds this deployment admits, the memory ceiling it configures included,
/// answered before the create reaches the substrate: no sandbox row is
/// written and no pod is requested.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn ecw_create_refuses_out_of_bounds_resources_up_front() -> TestResult {
    use pplx_space_public_api::limits::{
        MAX_SANDBOX_VCPU, MIN_SANDBOX_MEMORY_MIB, MIN_SANDBOX_VCPU, ResourceLimits,
    };
    const MEMORY_CEILING_MIB: u32 = 16_384;
    let db = pg_test_db().await?;
    seed_ecw_create_template(&db.pool).await?;
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let kubernetes =
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client(
            db.pool.clone(),
            crate::controllers::substrate::kubernetes::test_fixtures::mock_kubernetes_client(
                Arc::clone(&pod_creates),
            ),
        );
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(kubernetes),
    );
    state.sandbox_resource_limits = ResourceLimits::with_max_memory_mib(MEMORY_CEILING_MIB)
        .expect("the ceiling admits some memory size");
    let (_, actor) = seed_ecw_caller(&db.pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthEcwActor(Some(actor))))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    for (resources, field, min, max) in [
        (
            json!({ "vcpu": MAX_SANDBOX_VCPU + 1 }),
            "vcpu",
            MIN_SANDBOX_VCPU,
            MAX_SANDBOX_VCPU,
        ),
        (
            json!({ "memory_mib": MEMORY_CEILING_MIB + 1 }),
            "memory_mib",
            MIN_SANDBOX_MEMORY_MIB,
            MEMORY_CEILING_MIB,
        ),
        (
            json!({ "memory_mib": MIN_SANDBOX_MEMORY_MIB - 1 }),
            "memory_mib",
            MIN_SANDBOX_MEMORY_MIB,
            MEMORY_CEILING_MIB,
        ),
    ] {
        let body = json!({
            "templateID": "seed",
            "metadata": { "space.resources": resources.to_string() },
        });
        // Bounds a create that reaches the substrate, whose readiness wait
        // the mock apiserver may not end.
        let response = tokio::time::timeout(
            Duration::from_secs(20),
            app.clone().oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/sandboxes")
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))?,
            ),
        )
        .await
        .map_err(|_| format!("{resources}: the create was not refused up front"))??;

        let status = response.status();
        let error: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{resources}: {error}");
        assert_eq!(
            error["message"],
            format!("space.resources.{field} must be between {min} and {max}"),
            "{resources}"
        );
    }
    assert!(
        pod_creates.lock().unwrap().is_empty(),
        "a refused create requested a pod"
    );
    // Every row is on one of the two substrates.
    let newest = |managed_by| {
        pplx_space_sandbox_store::sandbox_id_bounds::newest_managed_by(&db.pool, managed_by)
    };
    assert!(
        newest(pplx_space_node_model::SubstrateKind::Space)
            .await?
            .or(newest(pplx_space_node_model::SubstrateKind::Kubernetes).await?)
            .is_none(),
        "a refused create wrote a sandbox row"
    );
    Ok(())
}

/// A Direct create the only worker refuses as full fails, and marks the
/// worker's status snapshot `full`, with no ready network slots, for a short
/// window in place of the hour its last publication gave it. A full worker
/// is still reachable and healthy. The next create passes the worker over
/// instead of asking it again, though it would take that one.
#[tokio::test(flavor = "current_thread")]
async fn a_create_a_direct_worker_refuses_as_full_marks_the_worker_full() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    seed_ecw_create_template(&db.pool).await?;
    let node_id = NodeId::new();
    let worker = start_connect_route_sim_worker(node_id).await?;
    worker
        .state()
        .refuse_next_create(tonic::Code::ResourceExhausted)
        .await;
    // Published ready for an hour.
    insert_connect_route_ready_worker(&db.pool, node_id, worker.endpoint()).await?;
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        &db.pool,
        node_id,
        &json!([{
            "template_name": "seed",
            "content_hash": "sha256:ecw-create-seed",
            "runtime": "fc",
            "arch": "aarch64",
            "has_base_snapshot": true,
            "vcpu": 1,
            "memory_mib": 512,
            "guest_os": "linux",
            "state_format_name": "firecracker-snapshot",
            "state_format_version": "9.0.0",
        }]),
    )
    .await?;
    if accepted.len() != 1 {
        return Err("the worker's template build is not in its inventory".into());
    }
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
        crate::test_support::direct_substrate(&db.pool),
    );
    let (_, actor) = seed_ecw_caller(&db.pool).await?;
    let app = e2b_api_routes()
        .layer(Extension(AuthEcwActor(Some(actor))))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);
    let create = || async {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/sandboxes")
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"templateID":"seed"}"#))?,
            )
            .await?;
        let status = response.status();
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
        TestResult::Ok((
            status,
            body["message"].as_str().unwrap_or_default().to_owned(),
        ))
    };

    let (status, message) = create().await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{message}");
    assert!(message.contains("create refused"), "{message}");
    #[derive(Debug, PartialEq, Eq)]
    struct Snapshot {
        reachable: bool,
        error: Option<String>,
        scheduling_status: String,
        scheduling_reason: Option<String>,
        health_healthy: Option<bool>,
        network_slots_ready: Option<i32>,
        short_window: bool,
    }
    let node = pplx_space_node_registration_store::direct::admin_node::<
        serde_json::Value,
        serde_json::Value,
    >(&db.pool, node_id)
    .await?
    .ok_or("the worker is registered")?;
    let (stale_after, observed_at) = node
        .status_stale_after
        .zip(node.status_observed_at)
        .ok_or("the worker has a status snapshot")?;
    let snapshot = Snapshot {
        reachable: node
            .status_reachable
            .ok_or("the snapshot records reachability")?,
        error: node.status_error,
        scheduling_status: node
            .scheduling_status
            .ok_or("the snapshot records a scheduling status")?,
        scheduling_reason: node.scheduling_reason,
        health_healthy: node.status_health_healthy,
        network_slots_ready: node.network_slots_ready,
        short_window: stale_after > observed_at
            && stale_after < observed_at + time::Duration::hours(1),
    };
    let reason = snapshot.scheduling_reason.clone().unwrap_or_default();
    assert!(reason.starts_with("node-api create error: "), "{reason}");
    assert_eq!(
        snapshot,
        Snapshot {
            reachable: true,
            error: None,
            scheduling_status: "full".to_string(),
            scheduling_reason: Some(reason),
            health_healthy: Some(true),
            network_slots_ready: Some(0),
            short_window: true,
        }
    );

    let (status, message) = create().await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{message}");
    assert!(
        message.starts_with("no cached-ready worker"),
        "the next create asked the worker again: {message}"
    );
    Ok(())
}

/// A cold ECW create is admitted once, for the ID it answers with.
#[cfg(feature = "kubernetes")]
#[rstest]
#[case::untagged(None)]
#[case::named(Some(Uuid::now_v7()))]
#[tokio::test(flavor = "current_thread")]
async fn ecw_create_is_admitted_for_the_sandbox_it_creates(
    #[case] tenant_id: Option<Uuid>,
    #[future] kubernetes_app_state_fixture: TestResult<KubernetesAppStateFixture>,
) -> TestResult {
    use crate::controllers::sandbox::lifecycle::user_admission::{
        UserLifecycleRequest, recorded::admitted,
    };
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = kubernetes_app_state_fixture.await?;
    seed_ecw_create_template(&fixture.pool).await?;
    let (_, actor) = seed_ecw_caller(&fixture.pool).await?;
    let mut request = Request::builder().method(Method::POST).uri("/sandboxes");
    if let Some(id) = tenant_id {
        request = request.header("x-tenant-id", id.to_string());
    }

    let response = e2b_api_routes()
        .layer(Extension(AuthEcwActor(Some(actor))))
        .layer(Extension(test_ecw_host_config()))
        .with_state(fixture.state.clone())
        .oneshot(
            request
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"templateID":"seed"}"#))?,
        )
        .await?;

    let status = response.status();
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let sandbox_id: SandboxId = body["sandboxID"].as_str().ok_or("sandboxID")?.parse()?;
    assert_eq!(admitted(sandbox_id), [UserLifecycleRequest::Create]);
    assert_eq!(
        pplx_space_sandbox_store::test_support::reads::stored_tenant_id(&fixture.pool, sandbox_id)
            .await?,
        tenant_id
    );
    Ok(())
}

/// An ECW fork is admitted once, for its source, before it is recorded. The
/// route then waits for an outcome no executor here produces, so the test
/// stops it once the fork is recorded.
#[tokio::test(flavor = "current_thread")]
async fn ecw_fork_is_admitted_for_its_source_before_it_is_recorded() -> TestResult {
    use crate::controllers::sandbox::lifecycle::user_admission::{
        UserLifecycleRequest, recorded::admitted,
    };
    let db = pg_test_db().await?;
    let (org, actor) = seed_ecw_caller(&db.pool).await?;
    let source = SandboxId::new();
    let node = NodeId::new();
    register_worker(&db.pool, node).await?;
    insert_connect_route_sandbox(&db.pool, source, "started", "on_node", Some(node)).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let fork = e2b_api_routes()
        .layer(Extension(AuthEcwActor(Some(actor))))
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/sandboxes/{source}/fork"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .header("idempotency-key", "ecw-fork-admission")
                .body(Body::from("{}"))?,
        );
    let recorded = async {
        loop {
            let operations = fork_operations(&db.pool).await?.len();
            if operations > 0 {
                return TestResult::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    tokio::select! {
        answered = fork => panic!("the fork answered before an outcome exists: {:?}", answered?.status()),
        recorded = tokio::time::timeout(Duration::from_secs(30), recorded) => recorded??,
    }
    assert_eq!(admitted(source), [UserLifecycleRequest::Fork]);
    Ok(())
}

/// A fork's `space.delete_after` is refused as create refuses it, with the
/// source's suspend standing in for `autoPause`, and an accepted one is
/// recorded for the executor while the source keeps its policy.
#[tokio::test(flavor = "current_thread")]
async fn ecw_fork_checks_and_records_its_delete_window() -> TestResult {
    let db = pg_test_db().await?;
    let (org, actor) = seed_ecw_caller(&db.pool).await?;
    let node = NodeId::new();
    register_worker(&db.pool, node).await?;
    let (suspending, deleting) = (SandboxId::new(), SandboxId::new());
    let policy = e2b_auto_lifecycle_policy(60, true, false);
    for (source, policy) in [
        (suspending, policy.clone()),
        (deleting, e2b_auto_lifecycle_policy(60, false, false)),
    ] {
        insert_connect_route_sandbox(&db.pool, source, "started", "on_node", Some(node)).await?;
        pplx_space_sandbox_store::set_auto_lifecycle_policy(&db.pool, source, &policy)
            .await?
            .then_some(())
            .ok_or("the sandbox is recorded")?;
    }
    let state = AppState::from_pool(db.pool.clone()).await?;
    let fork = |source: SandboxId, delete_after: &str| {
        e2b_api_routes()
            .layer(Extension(AuthEcwActor(Some(actor.clone()))))
            .layer(Extension(AuthOrg(org.clone())))
            .layer(Extension(test_ecw_host_config()))
            .with_state(state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/sandboxes/{source}/fork"))
                    .header(header::HOST, TEST_ECW_API_HOST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("idempotency-key", format!("ecw-fork-window-{delete_after}"))
                    .body(Body::from(
                        json!({"timeout": 60, "space.delete_after": delete_after}).to_string(),
                    ))
                    .unwrap(),
            )
    };

    for (source, delete_after, message) in [
        (suspending, "soon", "invalid space.delete_after"),
        (
            suspending,
            "60s",
            "space.delete_after must be longer than timeout",
        ),
        (deleting, "1h", "space.delete_after requires autoPause"),
    ] {
        // An admitted fork would wait for an outcome instead of answering.
        let response =
            tokio::time::timeout(Duration::from_secs(30), fork(source, delete_after)).await??;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{delete_after}");
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
        let text = body["message"].as_str().ok_or("message")?;
        assert!(text.starts_with(message), "{delete_after}: {text}");
    }
    assert!(fork_operations(&db.pool).await?.is_empty());

    // The route then waits for an outcome no executor here produces.
    let recorded = async {
        loop {
            if let Some(operation) = fork_operations(&db.pool).await?.into_iter().next() {
                return TestResult::Ok(operation);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let operation = tokio::select! {
        answered = fork(suspending, "1h") => panic!("the fork answered before an outcome exists: {:?}", answered?.status()),
        recorded = tokio::time::timeout(Duration::from_secs(30), recorded) => recorded??,
    };
    let row = pplx_space_public_operation_store::operations::fork_state(
        &db.pool,
        org.id,
        pplx_space_public_api::OperationId::from_uuid(operation),
    )
    .await?
    .ok_or("the fork is recorded")?;
    let payload = crate::fork_operations::decode_fork_payload(row.payload_json)?;
    assert_eq!(payload.requested_delete_after_seconds(), Some(3600));
    assert_eq!(stored_auto_lifecycle(&db.pool, suspending).await?, policy);
    Ok(())
}

/// An exact retry of a federated fork that added a profile replays the
/// recorded outcome even after an operator removed that profile: added names
/// are checked against configuration only when a fork is admitted.
#[tokio::test(flavor = "current_thread")]
async fn ecw_fork_replay_survives_a_removed_egress_profile() -> TestResult {
    use crate::federated_identity::{
        FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, FEDERATED_SERVICE_GRANT_HEADER,
    };
    use pplx_space_accounts::{UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId};
    let db = pg_test_db().await?;
    let (org, _) = seed_ecw_caller(&db.pool).await?;
    let owner = crate::federated_identity::FederatedOwner {
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("fork-profile-org")?,
        subject_id: UpstreamSubjectId::parse("fork-profile-user")?,
    };
    let materialized = crate::federated_identity::materialize_owner(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &owner,
    )
    .await?;
    let actor = user(&db.pool, materialized.user_id).await?;
    let source = SandboxId::new();
    SandboxSeed {
        user_id: materialized.user_id,
        org_id: materialized.org_id,
        ..SandboxSeed::new(source)
    }
    .create(&db.pool)
    .await?;
    let node = NodeId::new();
    register_worker(&db.pool, node).await?;
    drive_sandbox_to(&db.pool, source, "started", Some(node)).await?;
    let fork = |profiles: &'static str, key: &'static str| {
        let pool = db.pool.clone();
        let (org, actor, owner) = (org.clone(), actor.clone(), owner.clone());
        async move {
            let mut state = AppState::from_pool(pool).await?;
            state.sandbox_controller = state
                .sandbox_controller
                .clone()
                .with_egress_profiles(crate::egress_profiles::EgressProfiles::from_config(
                    profiles,
                )?)
                .with_fork_egress_profile_additions(true);
            let expires_at = (OffsetDateTime::now_utc() + time::Duration::hours(1))
                .unix_timestamp()
                .to_string();
            TestResult::Ok(
                e2b_api_routes()
                    .layer(Extension(AuthEcwActor(Some(actor))))
                    .layer(Extension(AuthOrg(org)))
                    .layer(Extension(crate::middleware::auth::AuthFederatedOwner(
                        owner,
                    )))
                    .layer(Extension(test_ecw_host_config()))
                    .with_state(state)
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(format!("/sandboxes/{source}/fork"))
                            .header(header::HOST, TEST_ECW_API_HOST)
                            .header(header::CONTENT_TYPE, "application/json")
                            .header("idempotency-key", key)
                            .header("X-Space-Egress-Profiles", "+sensor")
                            .header(FEDERATED_SERVICE_GRANT_HEADER, "test-fork-grant")
                            .header(FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER, expires_at)
                            .body(Body::from("{}"))?,
                    )
                    .await?,
            )
        }
    };
    let configured = r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#;
    let recorded = async {
        loop {
            let operation = fork_operations(&db.pool).await?.into_iter().next();
            if let Some(operation) = operation {
                return TestResult::Ok(operation);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let operation = tokio::select! {
        answered = fork(configured, "ecw-fork-added-profile") => panic!("the fork answered before an outcome exists: {:?}", answered?.status()),
        recorded = tokio::time::timeout(Duration::from_secs(30), recorded) => recorded??,
    };
    // An executor claims the fork and records its failure.
    let operation = pplx_space_public_api::OperationId::from_uuid(operation);
    pplx_space_public_operation_store::operations::claim_created(
        &mut *db.pool.acquire().await?,
        operation,
        "test-claim",
    )
    .await?;
    pplx_space_public_operation_store::operations::fail_claimed(
        &db.pool,
        operation,
        "test-claim",
        pplx_space_public_operation_store::operations::TerminalError {
            progress_message: "operation failed",
            code: "failed_precondition",
            error: json!({"message": "recorded outcome"}),
        },
    )
    .await?
    .then_some(())
    .ok_or("the claim is held")?;

    let replay = fork("{}", "ecw-fork-added-profile").await?;
    assert_eq!(
        replay.status(),
        StatusCode::PRECONDITION_FAILED,
        "the retry must replay the recorded outcome, not reject the removed profile"
    );
    let admission = fork("{}", "ecw-fork-removed-profile").await?;
    assert_eq!(admission.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

/// A create whose client disconnects while the create waits for its pod still
/// runs its failure arm when the wait fails: the pod is deleted, its
/// execution retired and the sandbox row removed, so the sandbox does not sit
/// `creating` until a sweep finds it.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn ecw_create_cleans_up_a_failed_create_after_its_client_disconnects() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        KubeReply, kube_status, pod_reply, scripted_kube_client_async,
    };
    const PODS_PATH: &str = "/api/v1/namespaces/space/pods";
    const EVENTS_PATH: &str = "/api/v1/namespaces/space/events";
    // How a node words a sandbox it refuses as invalid.
    const REFUSAL: &str = "Failed to create pod sandbox: sbx-manager Wake \
        [space-err=InvalidArgument]: prepare sandbox failed";

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    seed_template(&db.pool, "sha256:ecw-create-disconnect").await?;
    let (org, actor) = seed_ecw_caller(&db.pool).await?;

    let pod_name: Arc<Mutex<Option<String>>> = Arc::default();
    // Signalled when the create queries its pod during readiness; the refusal
    // is answered only once the test has disconnected the client.
    let waiting = Arc::new(tokio::sync::Notify::new());
    let refuse = Arc::new(tokio::sync::Notify::new());
    let (client, log) = {
        let pod_name = Arc::clone(&pod_name);
        let waiting = Arc::clone(&waiting);
        let refuse = Arc::clone(&refuse);
        scripted_kube_client_async(move |request| {
            let pod_name = Arc::clone(&pod_name);
            let waiting = Arc::clone(&waiting);
            let refuse = Arc::clone(&refuse);
            async move {
                let pending = |name: &str| {
                    pod_reply(&Pod {
                        metadata: kube::api::ObjectMeta {
                            name: Some(name.to_string()),
                            namespace: Some("space".to_string()),
                            uid: Some(format!("{name}-uid")),
                            ..Default::default()
                        },
                        status: Some(PodStatus {
                            phase: Some("Pending".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                };
                let name = pod_name.lock().unwrap().clone();
                let at_pod = name.as_deref().map(|name| format!("{PODS_PATH}/{name}"));
                match request.method {
                    Method::POST if request.path == PODS_PATH => {
                        let name = request
                            .body
                            .as_ref()
                            .and_then(|pod| pod.pointer("/metadata/name"))
                            .and_then(serde_json::Value::as_str)
                            .expect("a pod create names its pod")
                            .to_string();
                        *pod_name.lock().unwrap() = Some(name.clone());
                        pending(&name)
                    }
                    // The pod never reports an IP.
                    Method::GET if request.path == PODS_PATH => KubeReply::Hang,
                    Method::GET if Some(&request.path) == at_pod.as_ref() => {
                        waiting.notify_one();
                        pending(name.as_deref().expect("the pod was created"))
                    }
                    Method::GET
                        if request.path == EVENTS_PATH
                            && !request
                                .query
                                .as_deref()
                                .is_some_and(|query| query.contains("watch=true")) =>
                    {
                        KubeReply::Json(
                            StatusCode::OK,
                            json!({
                                "apiVersion": "v1",
                                "kind": "EventList",
                                "metadata": { "resourceVersion": "1" },
                                "items": [],
                            }),
                        )
                    }
                    Method::GET if request.path == EVENTS_PATH => {
                        refuse.notified().await;
                        let name = pod_name
                            .lock()
                            .unwrap()
                            .clone()
                            .expect("the refusal follows the pod create");
                        KubeReply::WatchEvents(vec![json!({
                            "type": "ADDED",
                            "object": {
                                "apiVersion": "v1",
                                "kind": "Event",
                                "metadata": {
                                    "name": format!("{name}.1"),
                                    "namespace": "space",
                                    "resourceVersion": "2",
                                },
                                "involvedObject": {
                                    "kind": "Pod",
                                    "name": name,
                                    "uid": format!("{name}-uid"),
                                },
                                "reason": "FailedCreatePodSandBox",
                                "message": REFUSAL,
                                "type": "Warning",
                            },
                        })])
                    }
                    Method::DELETE if Some(&request.path) == at_pod.as_ref() => {
                        kube_status(StatusCode::OK, "Success")
                    }
                    _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
                }
            }
        })
    };
    let kubernetes =
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client(
            db.pool.clone(),
            client,
        )
        .with_pod_sandbox_rejection_watch();
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(kubernetes),
    );
    let app = e2b_api_routes()
        .layer(Extension(AuthEcwActor(Some(actor))))
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let create = app.clone().oneshot(
        Request::builder()
            .method(Method::POST)
            .uri("/sandboxes")
            .header(header::HOST, TEST_ECW_API_HOST)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"templateID":"seed"}"#))?,
    );
    tokio::select! {
        answered = create => {
            return Err(format!("the create answered before it waited: {:?}", answered?.status()).into());
        }
        waited = tokio::time::timeout(Duration::from_secs(30), waiting.notified()) => waited?,
    }
    // The create future is dropped above, as the server drops a handler whose
    // client disconnected.
    let sandbox_id = pplx_space_sandbox_store::sandbox_id_bounds::newest_managed_by(
        &db.pool,
        pplx_space_node_model::SubstrateKind::Kubernetes,
    )
    .await?
    .ok_or("the create recorded its sandbox")?;
    refuse.notify_one();

    let removed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let row = pplx_space_sandbox_store::debug_reads::record(&db.pool, sandbox_id).await?;
            if row.is_none() {
                return TestResult::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let lifecycle = pplx_space_sandbox_store::debug_reads::record(&db.pool, sandbox_id)
        .await?
        .map(|row| row.lifecycle);
    assert!(
        removed.is_ok(),
        "the failed create's sandbox row survived its client, as {lifecycle:?}"
    );
    removed??;

    let pod_name = pod_name
        .lock()
        .unwrap()
        .clone()
        .ok_or("the pod was created")?;
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .any(|request| request.method == Method::DELETE
                && request.path == format!("{PODS_PATH}/{pod_name}")),
        "the failed create deleted its pod"
    );
    let active_executions = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .filter(|execution| execution.active)
        .count();
    assert_eq!(
        active_executions, 0,
        "the failed create retired its execution"
    );
    let get = app
        .oneshot(
            Request::builder()
                .uri(format!("/sandboxes/{sandbox_id}"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(get.status(), StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn e2b_connect_wake_and_resume_stamp_activated_while_pause_leaves_stopped_null() -> TestResult
{
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = start_connect_route_sim_worker(node).await?;
    insert_connect_route_ready_worker(&db.pool, node, worker.endpoint()).await?;
    let sandbox = SandboxId::new();
    insert_connect_route_sandbox(&db.pool, sandbox, "suspended", "on_node", Some(node)).await?;
    initialize_route_provenance(&db.pool, sandbox).await?;
    let org = seed_organization(&db.pool).await?;
    let org_id = org.id;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    configure_test_ecw_credential_keyring(&mut state);
    let app = e2b_api_routes()
        .layer(Extension(AuthOrg(org)))
        .layer(Extension(test_ecw_host_config()))
        .with_state(state);

    let initial = pplx_space_sandbox_store::get(&db.pool, sandbox)
        .await?
        .expect("seeded sandbox exists");
    assert_eq!(initial.last_external_stopped_at, None);
    assert_eq!(initial.last_external_activated_at, None);

    // 1. E2B connect waking a suspended sandbox stamps last_external_activated_at.
    let connect_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/sandboxes/{sandbox}/connect"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"timeout":300}"#))?,
        )
        .await?;
    assert_eq!(connect_res.status(), StatusCode::OK);
    let after_connect = pplx_space_sandbox_store::get(&db.pool, sandbox)
        .await?
        .expect("sandbox exists");
    let connect_ts = after_connect
        .last_external_activated_at
        .expect("e2b connect wake stamps last_external_activated_at");
    assert_eq!(after_connect.last_external_stopped_at, None);

    // 2. E2B pause maps to SPACE suspend (NOT stop), so it must leave
    // last_external_stopped_at NULL and last_external_activated_at unchanged.
    let pause_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/sandboxes/{sandbox}/pause"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(pause_res.status(), StatusCode::OK);
    let after_pause = pplx_space_sandbox_store::get(&db.pool, sandbox)
        .await?
        .expect("sandbox exists");
    assert_eq!(after_pause.last_external_stopped_at, None);
    assert_eq!(after_pause.last_external_activated_at, Some(connect_ts));

    // 3. E2B resume maps to SPACE restore, so it advances
    // last_external_activated_at and keeps last_external_stopped_at NULL.
    insert_connect_route_observed_state(&db.pool, sandbox, node, "suspended").await?;
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let execution = serde_json::from_value(json!({
        "runtime": { "kind": "fc", "version": "1.15.1" },
        "guest": { "os": "linux", "architecture": "aarch64" },
        "state_format": {
            "format": "firecracker-snapshot",
            "version": "9.0.0",
        },
        "components": [],
    }))?;
    pplx_space_snapshot_store::insert(
        &mut *db.pool.acquire().await?,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            org_id,
            "s3://test-bucket/snapshots/e2b-resume?region=us-east-1".parse()?,
        )
        .with_source_node_id(Some(node))
        .with_execution_metadata(execution),
    )
    .await?;
    let older_activated_at = connect_ts - time::Duration::hours(1);
    sqlx::query(sql!(
        "UPDATE sandboxes SET last_external_activated_at = $2 WHERE id = $1"
    ))
    .bind(sandbox)
    .bind(older_activated_at)
    .execute(&db.pool)
    .await?;
    let resume_res = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/sandboxes/{sandbox}/resume"))
                .header(header::HOST, TEST_ECW_API_HOST)
                .body(Body::empty())?,
        )
        .await?;
    let resume_status = resume_res.status();
    let resume_body = axum::body::to_bytes(resume_res.into_body(), 1024 * 1024).await?;
    assert_eq!(
        resume_status,
        StatusCode::OK,
        "resume body: {}",
        String::from_utf8_lossy(&resume_body)
    );
    let after_resume = pplx_space_sandbox_store::get(&db.pool, sandbox)
        .await?
        .expect("sandbox exists");
    let resume_ts = after_resume
        .last_external_activated_at
        .expect("e2b resume stamps last_external_activated_at");
    assert!(
        resume_ts > older_activated_at,
        "resume must advance last_external_activated_at past {older_activated_at}, got {resume_ts}"
    );
    assert_eq!(after_resume.last_external_stopped_at, None);

    // 4. Connect activation guard: a transient DB failure fails closed for
    // cold wakes (Suspended) but is best-effort when joining an already-
    // Restoring sandbox.
    sqlx::raw_sql(
        r#"
        CREATE OR REPLACE FUNCTION fail_e2b_activated_ts_update() RETURNS trigger AS $$
        BEGIN
            IF NEW.last_external_activated_at IS DISTINCT FROM OLD.last_external_activated_at THEN
                RAISE EXCEPTION 'injected e2b activation timestamp failure';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_fail_e2b_activated_ts
        BEFORE UPDATE ON sandboxes
        FOR EACH ROW EXECUTE FUNCTION fail_e2b_activated_ts_update();
        "#,
    )
    .execute(&db.pool)
    .await?;

    let suspended_err = super::lifecycle::record_e2b_connect_activation(
        &db.pool.clone().into(),
        sandbox,
        "suspended",
    )
    .await;
    assert!(
        suspended_err.is_err(),
        "cold connect wake on suspended sandbox must fail closed on timestamp DB error"
    );

    let restoring_res = super::lifecycle::record_e2b_connect_activation(
        &db.pool.clone().into(),
        sandbox,
        "restoring",
    )
    .await;
    assert!(
        restoring_res.is_ok(),
        "connect joining an already-restoring sandbox must tolerate transient timestamp DB error"
    );

    sqlx::raw_sql("DROP TRIGGER trg_fail_e2b_activated_ts ON sandboxes;")
        .execute(&db.pool)
        .await?;
    Ok(())
}

#[test]
fn fork_network_policy_parsing_matches_create_semantics() {
    use super::parse_fork_network_policy;
    use crate::e2b::schema::SandboxForkRequestE2b;
    use pplx_space_net_common::{EgressDefaultAction, TlsInterception};

    let omitted: SandboxForkRequestE2b = serde_json::from_value(json!({})).unwrap();
    assert_eq!(parse_fork_network_policy(&omitted).unwrap(), None);

    let obj_policy: SandboxForkRequestE2b = serde_json::from_value(json!({
        "network.policy": {
            "version": "v1",
            "egress": {
                "default_action": "deny",
                "allow": [{"domain": "api.example.test"}]
            }
        }
    }))
    .unwrap();
    let parsed_obj = parse_fork_network_policy(&obj_policy).unwrap().unwrap();
    assert_eq!(parsed_obj.egress.default_action, EgressDefaultAction::Deny);

    let str_policy: SandboxForkRequestE2b = serde_json::from_value(json!({
        "network.policy": serde_json::to_string(&parsed_obj).unwrap()
    }))
    .unwrap();
    assert_eq!(
        parse_fork_network_policy(&str_policy).unwrap(),
        Some(parsed_obj)
    );

    let e2b_policy: SandboxForkRequestE2b = serde_json::from_value(json!({
        "allow_internet_access": false,
        "network": {"allowOut": ["api.example.test"]},
        "network.tls_interception": "on"
    }))
    .unwrap();
    let parsed_e2b = parse_fork_network_policy(&e2b_policy).unwrap().unwrap();
    assert_eq!(parsed_e2b.egress.default_action, EgressDefaultAction::Deny);
    assert_eq!(parsed_e2b.tls_interception, TlsInterception::On);

    for invalid in [
        json!({
            "network.policy": {"version": "v1", "egress": {"default_action": "deny"}},
            "allow_internet_access": false
        }),
        json!({
            "network.policy": {"version": "v1", "egress": {"default_action": "deny"}},
            "network.tls_interception": "on"
        }),
        json!({"network.tls_interception": "on"}),
        json!({"network.policy": 42}),
        json!({
            "network.policy": {
                "version": "v1",
                "egress": {
                    "default_action": "deny",
                    "allow": [{"domain": "api.example.test"}],
                    "forward_rules": [{
                        "match_destination": {"domain": "api.example.test"},
                        "forward_target": {"host": "proxy.example.test", "port": 8443}
                    }]
                },
                "tls_interception": "on"
            }
        }),
    ] {
        let req: SandboxForkRequestE2b = serde_json::from_value(invalid.clone()).unwrap();
        assert_eq!(
            parse_fork_network_policy(&req).unwrap_err().status,
            StatusCode::BAD_REQUEST,
            "{invalid}"
        );
    }
}
