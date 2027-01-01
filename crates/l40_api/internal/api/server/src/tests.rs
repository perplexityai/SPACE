mod digest_original;
mod policy_refs;
mod prefetch_catalog;
pub(crate) mod queued_ref;
mod reconcile_claim_origins;
mod reconcile_completion;
mod release_twins;
mod runtime_desired_state;
mod substrate_scope;
#[cfg(feature = "kubernetes")]
mod template_node_identity;
use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_postgres_pool::Db;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use super::metadata::*;
use super::*;

use crate::proto::{
    DataPlaneReconnectReason, DataPlaneRevocationStatus, PublishedSandboxState,
    SandboxServiceRouteCredentialKind, SandboxServiceRouteCredentialProof, SandboxServiceRouteKind,
    SandboxServiceRouteTransport,
};

use pplx_space_api_route::SpaceApiRoutePurpose;
use pplx_space_api_route::{
    ed25519::SPACE_API_ROUTE_ED25519_ISSUER_ENV,
    ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
    ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV, ed25519::SpaceApiRouteEd25519Authority,
    ed25519::SpaceApiRouteEd25519Claims, ed25519::SpaceApiRouteEd25519Token,
    ed25519::decode_unverified_space_api_route_ed25519_claims,
};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID as SEEDED_ORG_ID, SEED_USER_ID as SEEDED_USER_ID, TestDb,
    try_pg_test_db_with_max_connections,
};
use pplx_space_ecw_credential::{EcwCredentialKeyring, EcwCredentialKind};
use pplx_space_network_roles::GuestPort;
use pplx_space_node_api_sim::SimWorkerHarness;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::tombstone::record_admin_terminate_tombstone;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_rpc_status_protocol::SandboxServiceRouteNotReady;
use pplx_space_sandbox_model::{EcwCredentialEpoch, ExecutionGeneration, SandboxId};
use pplx_space_sql_locator::sql;
use sha2::{Digest, Sha256};
use tonic::Code;
use uuid::Uuid;

use pplx_space_test_env::TestResult;

const TEST_ECW_CREDENTIAL_KEY: &[u8] = b"internal-api-ecw-credential-test-key";

fn test_ecw_credential_keyring() -> EcwCredentialKeyring {
    EcwCredentialKeyring::from_current_key_for_test(TEST_ECW_CREDENTIAL_KEY)
}

pub(crate) fn test_route_ed25519_authority() -> std::sync::Arc<SpaceApiRouteEd25519Authority> {
    {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("SPACE_CLUSTER_ID", "testing");
        env.set(
            SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV,
            pplx_space_api_route::ed25519::test_signing_key_path()
                .to_str()
                .unwrap(),
        );
        env.set(
            SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
            "internal-api-test-key",
        );
        env.set(SPACE_API_ROUTE_ED25519_ISSUER_ENV, "cluster-api");
        std::sync::Arc::new(
            SpaceApiRouteEd25519Authority::load_required_from_environment(&env).unwrap(),
        )
    }
}

fn verify_proto_route_token(
    token: &pplx_space_node_api_client::proto::SpaceApiRouteToken,
) -> TestResult<SpaceApiRouteEd25519Claims> {
    Ok(decode_unverified_space_api_route_ed25519_claims(
        &SpaceApiRouteEd25519Token::parse(token.token.clone())?,
    )?)
}

struct ClusterFixture {
    service: ClusterApiService,
    db: TestDb,
}

#[cfg(feature = "kubernetes")]
use crate::test_support::REVIEWED_STATIC_TOKEN;

/// ClusterApi served behind the real node-api auth layer.
#[cfg(feature = "kubernetes")]
struct ReviewedClusterApi {
    client: crate::proto::cluster_api_client::ClusterApiClient<tonic::transport::Channel>,
    _server: crate::test_support::ReviewedServer,
}

/// Serve `service` with TokenReview answered by `review`, admitting the
/// `allowed` service accounts (comma-separated). With `firewall_rules_fetch`
/// or `firewall_rules_report`, that account holds the fetch or report
/// authority production withholds.
#[cfg(feature = "kubernetes")]
async fn serve_reviewed(
    service: ClusterApiService,
    allowed: &str,
    firewall_rules_fetch: Option<&str>,
    firewall_rules_report: Option<&str>,
    review: impl crate::test_support::Review,
) -> TestResult<ReviewedClusterApi> {
    let server = crate::test_support::serve_reviewed(
        service,
        allowed,
        firewall_rules_fetch,
        firewall_rules_report,
        review,
    )
    .await;
    let endpoint = server.endpoint.clone();
    Ok(ReviewedClusterApi {
        client: crate::proto::cluster_api_client::ClusterApiClient::connect(endpoint).await?,
        _server: server,
    })
}

#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn dispatch_recovery_requires_a_reviewed_worker_and_its_own_grant() -> TestResult {
    use pplx_space_rpc_auth::test_support::{
        pod_bound_service_account_status, projected_token, service_account_status,
    };
    let fixture = cluster_fixture().await?.expect("Postgres required");
    let pool = &fixture.db.pool;
    let node = insert_k8s_node(pool, "127.0.0.1".parse()?, "worker").await?;
    let uid = Uuid::now_v7().to_string();
    substrate_scope::name_k8s_node(
        pool,
        NodeId::from_uuid(node),
        pplx_space_node_model::NodeRole::Worker,
        "dispatch-node",
        &uid,
        None,
    )
    .await?;
    let tokens = ["worker", "stale", "missing", "other"].map(projected_token);
    let reviewed = tokens.clone();
    let mut server = serve_reviewed(
        fixture.service,
        "dispatch-worker,other",
        None,
        None,
        move |spec| {
            let index = reviewed
                .iter()
                .position(|token| Some(token) == spec.token.as_ref())
                .unwrap();
            let account = if index == 3 {
                "system:serviceaccount:space:other"
            } else {
                "system:serviceaccount:space:dispatch-worker"
            };
            if index == 2 {
                return service_account_status("space-cluster-api", account);
            }
            pod_bound_service_account_status(
                "space-cluster-api",
                account,
                "dispatch-node",
                if index == 1 { "stale" } else { &uid },
            )
        },
    )
    .await?;
    for (index, token) in tokens
        .iter()
        .map(String::as_str)
        .chain([REVIEWED_STATIC_TOKEN])
        .enumerate()
    {
        let mut request = Request::new(crate::proto::GetNodeSandboxDesiredStateRequest {
            dispatch_cursor: Some(Default::default()),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse()?);
        let result = server.client.get_node_sandbox_desired_state(request).await;
        if index == 0 {
            assert!(result?.into_inner().pending_dispatches.is_empty());
        } else {
            assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
        }
    }
    Ok(())
}

#[tokio::test]
async fn transfer_registry_covers_kubernetes_sources() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    for (managed_by, role, address, expected_endpoint) in [
        (
            "space",
            ProtoNodeRole::Worker,
            Some("192.0.2.10"),
            "https://direct-worker:9802",
        ),
        (
            "space",
            ProtoNodeRole::Builder,
            Some("192.0.2.11"),
            "direct-builder:9801",
        ),
        (
            "k8s",
            ProtoNodeRole::Worker,
            Some("192.0.2.12"),
            "https://192.0.2.12:9800",
        ),
        (
            "k8s",
            ProtoNodeRole::Builder,
            Some("2001:db8::13"),
            "https://[2001:db8::13]:9800",
        ),
        ("k8s", ProtoNodeRole::Worker, None, ""),
    ] {
        let id = NodeId::new();
        let role_label = if role == ProtoNodeRole::Worker {
            "worker"
        } else {
            "builder"
        };
        let node_role = SpaceNodeRole::parse(role_label)?;
        if managed_by == "space" {
            seed_node(pool, id, address, node_role, SubstrateKind::Space, "ready").await?;
            insert_data_plane_direct_node_endpoint(pool, id, expected_endpoint).await?;
        } else {
            register_k8s_node(
                &mut *pool.acquire().await?,
                K8sNodeRegistration {
                    node_id: id,
                    name: &id.to_string(),
                    uid: &format!("uid-{id}"),
                    role: node_role,
                    address,
                    state: "ready",
                    manage_state: true,
                    instance_id: None,
                },
                |_| {},
            )
            .await?;
        }
        let list = |role, include_deleted| {
            fixture.service.list_nodes(Request::new(ListNodesRequest {
                role,
                include_deleted,
            }))
        };
        let response = list(None, false).await?.into_inner();
        let node = response
            .nodes
            .iter()
            .find(|node| node.id == id.to_string())
            .expect("registered source must be discoverable for transfer admission");
        assert_eq!(node.node_api_endpoint, expected_endpoint);
        assert_eq!(node.role, role as i32);
        assert_eq!(node.managed_by, managed_by);
        assert!(node.deleted_at.is_none());
        let opposite = if role == ProtoNodeRole::Worker {
            ProtoNodeRole::Builder
        } else {
            ProtoNodeRole::Worker
        };
        assert!(
            list(Some(opposite as i32), false)
                .await?
                .into_inner()
                .nodes
                .iter()
                .all(|node| node.id != id.to_string())
        );

        // The direct-node lookup stays direct-only; Kubernetes inventory is
        // merged in by ListNodes, not by this helper.
        let direct = fixture.service.fetch_nodes(None, false).await?;
        assert_eq!(
            direct.iter().any(|node| node.id == id.to_string()),
            managed_by == "space"
        );
        // Only a Kubernetes node leaves the registry: no writer sets
        // `node_direct.deleted_at`, so a Direct node stays listed.
        if managed_by == "space" {
            continue;
        }
        record_admin_terminate_tombstone(
            &mut *pool.acquire().await?,
            id,
            &id.to_string(),
            role_label,
        )
        .await?;
        assert!(
            list(None, false)
                .await?
                .into_inner()
                .nodes
                .iter()
                .all(|node| node.id != id.to_string())
        );
        let deleted = list(Some(role as i32), true)
            .await?
            .into_inner()
            .nodes
            .into_iter()
            .find(|node| node.id == id.to_string())
            .expect("include_deleted retains evidence");
        assert!(deleted.deleted_at.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn runtime_recipe_authenticates_empty_nodes_without_inventing_policy() -> TestResult {
    use pplx_space_node_api_client::proto::GetNodeRuntimeDesiredStateRequest;
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    insert_data_plane_worker_node(&fixture.db.pool, node, "192.0.2.20").await?;
    let message = GetNodeRuntimeDesiredStateRequest {
        node_id: node.to_string(),
        role: Some(ProtoNodeRole::Worker as i32),
    };
    let error = fixture
        .service
        .get_node_runtime_desired_state(Request::new(message.clone()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    let error = fixture
        .service
        .get_node_runtime_desired_state(request_from_node(message.clone(), "192.0.2.21".parse()?))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    let response = fixture
        .service
        .get_node_runtime_desired_state(request_from_node(message, "192.0.2.20".parse()?))
        .await?
        .into_inner();
    assert!(response.recipe.is_none());
    Ok(())
}

async fn cluster_fixture() -> TestResult<Option<ClusterFixture>> {
    cluster_fixture_with_max_connections(2).await
}

async fn cluster_fixture_with_max_connections(
    max_connections: u32,
) -> TestResult<Option<ClusterFixture>> {
    let Some(db) = try_pg_test_db_with_max_connections(max_connections).await? else {
        return Ok(None);
    };
    let service = ClusterApiService::with_security_state(
        Db::from(db.pool.clone()),
        Some(test_route_ed25519_authority()),
        std::sync::Arc::new(test_ecw_credential_keyring()),
    )
    // Disabled by default, because `with_security_state` builds the cache from
    // `from_env()` and a test that inherits it inherits the developer's shell.
    // `SPACE_INTERNAL_API_VISIBILITY_CACHE_TTL_SECS` is a real variable now — it
    // is set in the `testing` and `experimental` overlays — so exporting it while
    // debugging one thing would silently change the behavior of every RPC test
    // that takes a successful visibility read before injecting a break. Tests
    // that want a live cache ask for one with `with_visibility_cache`.
    .with_template_visibility_cache(disabled_visibility_cache());

    Ok(Some(ClusterFixture { service, db }))
}

/// Rebuild a fixture around a different visibility cache. Purely so its call
/// sites read as one line each.
///
/// `cluster_fixture` already installs a disabled cache, so passing
/// `disabled_visibility_cache()` here is emphasis at the call site, not a
/// requirement — worth knowing before concluding from one of those call sites
/// that the default is something else.
fn with_visibility_cache(
    fixture: ClusterFixture,
    cache: crate::template_visibility_cache::TemplateVisibilityCache,
) -> ClusterFixture {
    ClusterFixture {
        service: fixture.service.with_template_visibility_cache(cache),
        db: fixture.db,
    }
}

/// A visibility cache with both windows shut, i.e. pre-cache behavior: every
/// lookup queries, and every failed query degrades immediately.
fn disabled_visibility_cache() -> crate::template_visibility_cache::TemplateVisibilityCache {
    visibility_cache(0, 0)
}

/// A visibility cache with the two windows set independently, in seconds. Each
/// test opens exactly one of them, which is what lets an answer be attributed to
/// a specific path from outside the module: with `ttl = 0` a cached answer can
/// only have come from the stale fallback, and with `stale_ceiling = 0` it can
/// only have come from the fresh window.
fn visibility_cache(
    ttl_secs: u64,
    stale_ceiling_secs: u64,
) -> crate::template_visibility_cache::TemplateVisibilityCache {
    crate::template_visibility_cache::TemplateVisibilityCache::new(
        crate::template_visibility_cache::CacheConfig {
            ttl: std::time::Duration::from_secs(ttl_secs),
            stale_ceiling: std::time::Duration::from_secs(stale_ceiling_secs),
            max_entries: std::num::NonZeroUsize::new(1024).expect("1024 is non-zero"),
        },
    )
}

async fn sim_worker_node_api(node_id: NodeId) -> TestResult<SimWorkerHarness> {
    Ok(SimWorkerHarness::builder(node_id.to_string())
        .start()
        .await?)
}

pub(super) fn publisher_request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .extensions_mut()
        .insert(pplx_space_rpc_auth::build::BuildAuthenticatedCaller::trusted_by_configuration());
    request
}

/// A request as the data-plane edge sends it: the auth layer has attached the
/// guest-bridge caller's authorities.
fn data_plane_request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::data_plane_edge_for_test());
    request
}

async fn register_template_with_org(
    service: &ClusterApiService,
    name: &str,
    org_id: Option<OrgId>,
) -> Result<(), tonic::Status> {
    service
        .register_template(publisher_request(RegisterTemplateRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            name: name.to_string(),
            description: None,
            org_id: org_id.map(|org_id| org_id.to_string()),
        }))
        .await?;
    Ok(())
}

async fn register_template(service: &ClusterApiService, name: &str) -> Result<(), tonic::Status> {
    register_template_with_org(service, name, None).await
}

async fn template_org_id(pool: &sqlx::PgPool, name: &str) -> Result<Option<Uuid>, sqlx::Error> {
    pplx_space_template_store::templates::access(pool, name)
        .await?
        .map(|access| access.org_id)
        .ok_or(sqlx::Error::RowNotFound)
}

/// Request the delete of template `name` as the template delete does, under
/// a queued delete operation, and finish it when `desired_state` is
/// `deleted`. Returns the operation id.
async fn request_template_delete(
    pool: &sqlx::PgPool,
    name: &str,
    desired_state: &str,
) -> TestResult<Uuid> {
    let operation_id = Uuid::now_v7();
    pplx_space_public_operation_store::operations::insert(
        pool,
        pplx_space_public_operation_store::operations::NewOperation {
            operation_id: pplx_space_public_api::OperationId::from_uuid(operation_id),
            org_id: OrgId::from_uuid(SEEDED_ORG_ID),
            actor_user_id: None,
            api_product: "native",
            kind: pplx_space_public_api::OperationKind::DeleteTemplate,
            target_type: Some(&pplx_space_public_api::OperationTargetType::Template),
            target_id: Some(name),
            payload_json: serde_json::json!({}),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    let template = pplx_space_template_model::TemplateName::parse(name)?;
    pplx_space_template_store::templates::mark_deleting(pool, &template, None, operation_id)
        .await?;
    match desired_state {
        "deleting" => {}
        "deleted" => {
            pplx_space_template_store::templates::mark_deleted(pool, &template, operation_id)
                .await?;
        }
        other => return Err(format!("no template delete leaves `{other}`").into()),
    }
    Ok(operation_id)
}

/// The old `(template_name, hash)` unique index, recreated as the baseline
/// schema defines it (`20261002070625_baseline.up.sql`), for a test of the
/// schema in which it still stands, whether or not the test database has
/// had a later migration drop it.
pub(super) async fn ensure_old_index(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(sql!(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_template_releases_template_name_hash_unique
             ON public.template_releases USING btree (template_name, hash)"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn register_release(
    service: &ClusterApiService,
    hash: &str,
    tags: &[&str],
    storage_connection_strings: &[&str],
) -> Result<RegisterTemplateReleaseResponse, tonic::Status> {
    Ok(service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            immutable_tags: Vec::new(),
            bind_latest_if_absent: false,
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "fc".to_string(),
            hash: hash.to_string(),
            tags: tags.iter().map(|tag| (*tag).to_string()).collect(),
            storage_connection_strings: storage_connection_strings
                .iter()
                .map(|uri| (*uri).to_string())
                .collect(),
            org_id: None,
            execution: None,
        }))
        .await?
        .into_inner())
}

async fn register_release_with_execution(
    service: &ClusterApiService,
    hash: &str,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> Result<RegisterTemplateReleaseResponse, tonic::Status> {
    Ok(service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            immutable_tags: Vec::new(),
            bind_latest_if_absent: false,
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "fc".to_string(),
            hash: hash.to_string(),
            tags: vec![hash.to_string()],
            storage_connection_strings: Vec::new(),
            org_id: None,
            execution: Some(execution.into()),
        }))
        .await?
        .into_inner())
}

/// The releases of `template`, which must be present and unowned, newest
/// first.
async fn unowned_releases(
    pool: &sqlx::PgPool,
    template: &str,
) -> TestResult<Vec<pplx_space_template_release_store::lookup::VisibleRelease>> {
    Ok(
        pplx_space_template_release_store::lookup::releases_unowned_or_owned_by(pool, &[])
            .await?
            .into_iter()
            .filter(|release| release.template_name == template)
            .collect(),
    )
}

/// The one release of unowned `template` stored under exactly `hash`.
async fn unowned_release(
    pool: &sqlx::PgPool,
    template: &str,
    hash: &str,
) -> TestResult<pplx_space_template_release_store::lookup::VisibleRelease> {
    let mut releases = unowned_releases(pool, template)
        .await?
        .into_iter()
        .filter(|release| release.content_hash == hash);
    match (releases.next(), releases.next()) {
        (Some(release), None) => Ok(release),
        (release, _) => Err(format!(
            "expected one release of {template} at {hash}, found {}",
            if release.is_some() { "several" } else { "none" }
        )
        .into()),
    }
}

/// Records release `hash` of `template` as registration inserts it, under
/// the stored spelling as given. Returns the release id.
async fn seed_release(pool: &sqlx::PgPool, template: &str, hash: &str) -> TestResult<Uuid> {
    Ok(
        pplx_space_template_release_store::registration::insert_release(
            &mut *pool.acquire().await?,
            template,
            "fc",
            hash,
            None,
            None,
        )
        .await?
        .expect("the template exists")
        .id,
    )
}

/// Inserts template `name` as the template registry does, with the default
/// network policy.
async fn seed_template(
    pool: &sqlx::PgPool,
    name: &str,
    org_id: Option<OrgId>,
    visibility: pplx_space_template_model::TemplateVisibility,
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
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state,
        },
    )
    .await?
    .ok_or_else(|| format!("template {name} already exists"))?;
    Ok(())
}

/// Attaches storage location `connection_string` to release `release_id`.
async fn seed_storage_location(
    pool: &sqlx::PgPool,
    release_id: Uuid,
    connection_string: &str,
) -> TestResult {
    pplx_space_template_release_store::registration::insert_storage_location(
        pool,
        release_id,
        None,
        connection_string,
    )
    .await?
    .expect("the release exists");
    Ok(())
}

struct PrivateBaseFixture {
    cluster: ClusterFixture,
    owner: Uuid,
    hash: String,
}

#[rstest::fixture]
async fn private_base_fixture() -> TestResult<PrivateBaseFixture> {
    let fixture = with_visibility_cache(
        cluster_fixture().await?.expect("Postgres required"),
        visibility_cache(60, 60),
    );
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let hash = format!("sha256:{}", "a".repeat(64));
    register_template_with_org(
        &fixture.service,
        "private-base",
        Some(OrgId::from_uuid(owner)),
    )
    .await?;
    seed_owned_release(&fixture.db.pool, "private-base", &hash, owner, "stable").await?;

    Ok(PrivateBaseFixture {
        cluster: fixture,
        owner,
        hash,
    })
}

#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn scoped_release_lookup_hides_private_bases(
    #[future] private_base_fixture: TestResult<PrivateBaseFixture>,
) -> TestResult {
    let PrivateBaseFixture {
        cluster: fixture,
        owner,
        hash,
    } = private_base_fixture.await?;
    let stranger = SEEDED_ORG_ID.to_string();

    for by_hash in [false, true] {
        let lookup = |name: &str, org: Option<String>| {
            let service = fixture.service.clone();
            let name = name.to_string();
            let hash = hash.clone();
            async move {
                if by_hash {
                    service
                        .find_template_release_by_hash(Request::new(
                            FindTemplateReleaseByHashRequest {
                                environment: None,
                                generic_only: false,
                                template_name: name,
                                hash,
                                caller_org_id: org,
                            },
                        ))
                        .await
                } else {
                    service
                        .find_template_release(Request::new(FindTemplateReleaseRequest {
                            environment: None,
                            generic_only: false,
                            template_name: name,
                            runtime: "firecracker".into(),
                            tag: "stable".into(),
                            caller_org_id: org,
                        }))
                        .await
                }
            }
        };
        pplx_space_template_store::templates::update_visibility(
            &fixture.db.pool,
            "private-base",
            pplx_space_template_model::TemplateVisibility::Generic,
            None,
        )
        .await?;
        let shared = lookup("private-base", Some(stranger.clone()))
            .await?
            .into_inner();
        assert_eq!(shared.authorized_org_id, Some(stranger.clone()));
        assert_eq!(shared.template_visibility(), TemplateVisibility::Generic);
        pplx_space_template_store::templates::update_visibility(
            &fixture.db.pool,
            "private-base",
            pplx_space_template_model::TemplateVisibility::OrgSpecific,
            None,
        )
        .await?;
        let denied = lookup("private-base", Some(stranger.clone()))
            .await
            .expect_err("private base must be hidden");
        let absent = lookup("nonexistent", Some(stranger.clone()))
            .await
            .expect_err("missing base");
        assert_eq!(denied.code(), Code::NotFound);
        assert_eq!(
            (denied.code(), denied.message()),
            (absent.code(), absent.message())
        );
        let allowed = lookup("private-base", Some(owner.to_string()))
            .await?
            .into_inner();
        assert_eq!(allowed.authorized_org_id, Some(owner.to_string()));
        assert_eq!(allowed.release.expect("authorized release").hash, hash);

        let legacy = lookup("private-base", None).await?.into_inner();
        assert_eq!(legacy.authorized_org_id, None);
        assert_eq!(legacy.release.expect("legacy release").hash, hash);
    }
    Ok(())
}

fn port_state(
    sandbox_id: &str,
    protocol: &str,
    guest_port: u32,
    apply_state: &str,
    error: Option<&str>,
) -> crate::proto::SandboxPortExposureApplyState {
    crate::proto::SandboxPortExposureApplyState {
        sandbox_id: sandbox_id.to_string(),
        protocol: port_protocol_to_proto(protocol.trim()) as i32,
        guest_port,
        apply_state: port_apply_state_to_proto(apply_state.trim()) as i32,
        error: error.map(str::to_string),
        bridge_status: None,
        service_generation: None,
    }
}

#[test]
fn parse_port_exposure_apply_states_accepts_valid_batch() {
    let sandbox_id =
        SandboxId::from_uuid(Uuid::parse_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap());

    let parsed = parse_port_exposure_apply_states(vec![
        port_state(&sandbox_id.to_string(), "tcp", 8080, "applied", None),
        port_state(
            "019d84bd-280d-7331-99c6-b63377f3a3a3",
            " tcp ",
            8081,
            " failed ",
            Some(" apply failed "),
        ),
        port_state(
            "019d84bd-280d-7331-99c6-b63377f3a3a4",
            "tcp",
            8082,
            "failed",
            Some("  "),
        ),
    ])
    .unwrap();

    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].sandbox_id, sandbox_id);
    assert_eq!(parsed[0].protocol, "tcp");
    assert_eq!(parsed[0].guest_port, 8080);
    assert_eq!(parsed[0].apply_state, "applied");
    assert_eq!(parsed[0].error, None);
    assert_eq!(parsed[1].protocol, "tcp");
    assert_eq!(parsed[1].apply_state, "failed");
    assert_eq!(parsed[1].error.as_deref(), Some("apply failed"));
    assert_eq!(parsed[2].error, None);
}

#[test]
fn parse_port_exposure_apply_states_rejects_duplicates() {
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    let err = parse_port_exposure_apply_states(vec![
        port_state(sandbox_id, "tcp", 8080, "applied", None),
        port_state(sandbox_id, "tcp", 8080, "failed", Some("later")),
    ])
    .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("duplicate sandbox port exposure"));
}

#[test]
fn parse_port_exposure_apply_states_rejects_invalid_values() {
    for state in [
        port_state("not-a-sandbox-id", "tcp", 8080, "applied", None),
        port_state(
            "019d84bd-280d-7331-99c6-b63377f3a3a2",
            "udp",
            8080,
            "applied",
            None,
        ),
        port_state(
            "019d84bd-280d-7331-99c6-b63377f3a3a2",
            "tcp",
            0,
            "applied",
            None,
        ),
        port_state(
            "019d84bd-280d-7331-99c6-b63377f3a3a2",
            "tcp",
            8080,
            "open",
            None,
        ),
    ] {
        let err = parse_port_exposure_apply_states(vec![state]).unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_without_org_keeps_system_template_unowned() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let template_name = format!("system-template-{}", Uuid::now_v7());

    register_template(&fixture.service, &template_name).await?;
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        None
    );

    register_template(&fixture.service, &template_name).await?;
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        None
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_register_template_is_idempotent() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(8).await? else {
        return Ok(());
    };
    let template_name = format!("concurrent-template-{}", Uuid::now_v7());
    let org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;

    let mut handles = Vec::new();
    for _ in 0..8 {
        let service = fixture.service.clone();
        let template_name = template_name.clone();
        handles.push(tokio::spawn(async move {
            register_template_with_org(&service, &template_name, Some(OrgId::from_uuid(org_id)))
                .await
        }));
    }

    for handle in handles {
        handle.await??;
    }
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        Some(org_id)
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_with_org_cannot_adopt_unowned_template() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let template_name = format!("adopt-template-{}", Uuid::now_v7());
    let tenant_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;

    register_template(&fixture.service, &template_name).await?;
    let error = register_template_with_org(
        &fixture.service,
        &template_name,
        Some(OrgId::from_uuid(tenant_org_id)),
    )
    .await
    .expect_err("tenant cannot adopt an unowned template");
    assert_eq!(error.code(), Code::PermissionDenied);
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        None
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_without_org_preserves_existing_owner() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let template_name = format!("owned-template-{}", Uuid::now_v7());
    let tenant_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;

    register_template_with_org(
        &fixture.service,
        &template_name,
        Some(OrgId::from_uuid(tenant_org_id)),
    )
    .await?;
    let error = register_template(&fixture.service, &template_name)
        .await
        .expect_err("omitting the org cannot bypass existing ownership");
    assert_eq!(error.code(), Code::PermissionDenied);
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        Some(tenant_org_id)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_does_not_reactivate_deleting_or_deleted_template() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;

    for desired_state in ["deleting", "deleted"] {
        let template_name = format!("{desired_state}-template-{}", Uuid::now_v7());
        register_template(&fixture.service, &template_name).await?;
        let delete_operation =
            request_template_delete(&fixture.db.pool, &template_name, desired_state).await?;
        let requested_at = template_delete_requested_at(&fixture.db.pool, &template_name)
            .await?
            .ok_or("the delete request records its time")?;

        let error = register_template_with_org(
            &fixture.service,
            &template_name,
            Some(OrgId::from_uuid(org_id)),
        )
        .await
        .expect_err("registration must not reactivate a template being deleted");
        assert_eq!(error.code(), Code::PermissionDenied);

        let delete_state = pplx_space_template_store::templates::delete_state(
            &fixture.db.pool,
            &pplx_space_template_model::TemplateName::parse(&template_name)?,
        )
        .await?
        .ok_or("template row")?;
        assert_eq!(delete_state.desired_state, desired_state);
        assert_eq!(delete_state.delete_operation_id, Some(delete_operation));
        assert_eq!(
            template_delete_requested_at(&fixture.db.pool, &template_name).await?,
            Some(requested_at),
            "the refused registration keeps the original delete request time"
        );
    }
    Ok(())
}

/// `template_name`'s recorded delete request time. No read verb returns it:
/// production reads it only inside the template store's predicates.
async fn template_delete_requested_at(
    pool: &sqlx::PgPool,
    template_name: &str,
) -> TestResult<Option<time::OffsetDateTime>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT delete_requested_at FROM templates WHERE name = $1"
    ))
    .bind(template_name)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_with_different_org_rejects_existing_owner() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let template_name = format!("foreign-template-{}", Uuid::now_v7());
    let original_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000002")?;
    let tenant_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;

    register_template_with_org(
        &fixture.service,
        &template_name,
        Some(OrgId::from_uuid(original_org_id)),
    )
    .await?;
    let error = register_template_with_org(
        &fixture.service,
        &template_name,
        Some(OrgId::from_uuid(tenant_org_id)),
    )
    .await
    .expect_err("different explicit org must be rejected");

    assert_eq!(error.code(), Code::PermissionDenied);
    assert_eq!(
        template_org_id(&fixture.db.pool, &template_name).await?,
        Some(original_org_id)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn build_release_keeps_the_submitting_org_and_rejects_another_owner() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000002")?;
    let other = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let name = format!("owned-build-{}", Uuid::now_v7());
    register_template_with_org(&fixture.service, &name, Some(OrgId::from_uuid(owner))).await?;
    let request = RegisterTemplateReleaseRequest {
        immutable_tags: Vec::new(),
        bind_latest_if_absent: false,
        system_publication_grant_id: None,
        tenant_publication_grant_id: None,
        template_name: name.clone(),
        runtime: "fc".into(),
        hash: format!("sha256:{}", "a".repeat(64)),
        tags: vec!["latest".into()],
        storage_connection_strings: vec![],
        org_id: Some(owner.to_string()),
        execution: None,
    };

    fixture
        .service
        .register_template_release(publisher_request(request.clone()))
        .await?;
    let rejected = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            org_id: Some(other.to_string()),
            ..request
        }))
        .await;

    assert_eq!(rejected.unwrap_err().code(), Code::PermissionDenied);
    let template_org = template_org_id(&fixture.db.pool, &name).await?;
    let release_org = pplx_space_template_release_store::registration::original_release(
        &fixture.db.pool,
        &name,
        &format!("sha256:{}", "a".repeat(64)),
        &"a".repeat(64),
    )
    .await?
    .ok_or("the registered release")?
    .org_id
    .map(|org| org.as_uuid());
    assert_eq!((template_org, release_org), (Some(owner), Some(owner)));
    Ok(())
}

/// A release registered before the `sha256:` prefix was required is stored
/// bare. Registering the same digest in canonical form, as build-manager does
/// when it republishes tags for an already published release, must attach the
/// tags to that row rather than create a second, artifact-less release beside
/// it and move the tags there.
#[tokio::test(flavor = "current_thread")]
async fn register_template_release_reuses_a_bare_hash_release() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    register_template(&fixture.service, "code-runtime").await?;
    let bare = "c".repeat(64);
    let canonical = format!("sha256:{bare}");
    let storage = format!("s3://bucket/templates/code-runtime/{canonical}?region=us-east-1");
    let legacy_id = seed_release(pool, "code-runtime", &bare).await?;
    if !pplx_space_template_store::release_tags::insert_if_absent(
        pool,
        legacy_id,
        "code-runtime",
        &pplx_space_template_model::TemplateTag::parse("stable")?,
    )
    .await?
    {
        return Err("code-runtime already has tag stable".into());
    }
    seed_storage_location(pool, legacy_id, &storage).await?;

    // A tags-only republication of the canonical spelling.
    let republished = register_release(&fixture.service, &canonical, &["latest"], &[]).await?;
    assert_eq!(
        republished.release.expect("release").id,
        legacy_id.to_string()
    );
    let releases = unowned_releases(pool, "code-runtime").await?.len();
    assert_eq!(
        releases, 1,
        "no second release may appear beside the bare row"
    );

    let latest = fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(latest.release.expect("latest").id, legacy_id.to_string());
    assert_eq!(latest.storage_locations.len(), 1);
    assert_eq!(latest.storage_locations[0].connection_string, storage);
    Ok(())
}

/// When a digest already exists under both spellings, registration must land
/// on the row that owns the recorded artifacts, whichever spelling and
/// whichever age that is. Tags attached to the artifact-less duplicate would
/// resolve to a release nothing can pull.
#[tokio::test(flavor = "current_thread")]
async fn register_template_release_prefers_the_duplicate_that_owns_a_location() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    register_template(&fixture.service, "code-runtime").await?;

    // The older row is always the bare one; the location sits on the older
    // row in one arrangement and on the newer canonical row in the other.
    for (digit, location_on_older) in [('d', false), ('e', true)] {
        let bare = digit.to_string().repeat(64);
        let canonical = format!("sha256:{bare}");
        let storage = format!("s3://bucket/templates/code-runtime/{canonical}?region=us-east-1");
        // Registered in this order, the bare row is older by id and by
        // `created_at`.
        let older = seed_release(pool, "code-runtime", &bare).await?;
        let newer = seed_release(pool, "code-runtime", &canonical).await?;
        let owner = if location_on_older { older } else { newer };
        seed_storage_location(pool, owner, &storage).await?;

        let tag = format!("release-{digit}");
        let republished =
            register_release(&fixture.service, &canonical, &[tag.as_str()], &[]).await?;
        assert_eq!(
            republished.release.expect("release").id,
            owner.to_string(),
            "registration must pick the duplicate that owns the artifacts"
        );
        let resolved = fixture
            .service
            .find_template_release(Request::new(FindTemplateReleaseRequest {
                environment: None,
                generic_only: false,
                caller_org_id: None,
                template_name: "code-runtime".to_string(),
                runtime: "firecracker".to_string(),
                tag,
            }))
            .await?
            .into_inner();
        assert_eq!(resolved.release.expect("tagged").id, owner.to_string());
        assert_eq!(resolved.storage_locations.len(), 1);
        assert_eq!(resolved.storage_locations[0].connection_string, storage);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_release_is_idempotent_by_hash() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    let digest_a = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let digest_b = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let storage_a = "s3://bucket/templates/code-runtime/sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa?region=us-east-1";
    let storage_a_replica = "s3://replica-bucket/templates/code-runtime/sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa?region=us-west-2";
    let storage_b = "s3://bucket/templates/code-runtime/sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb?region=us-east-1";

    let first = register_release(&fixture.service, digest_a, &[digest_a], &[storage_a]).await?;
    let second = register_release(
        &fixture.service,
        digest_a,
        &[digest_a, digest_a],
        &[storage_a, storage_a_replica, storage_a_replica],
    )
    .await?;

    let first_release = first.release.expect("first release");
    let second_release = second.release.expect("second release");
    assert_eq!(first_release.id, second_release.id);
    assert_eq!(second.tags.len(), 1);
    assert_eq!(second.tags[0].tag, digest_a);
    let second_storage_locations = second
        .storage_locations
        .iter()
        .map(|location| location.connection_string.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(second_storage_locations.len(), 2);
    assert!(second_storage_locations.contains(storage_a));
    assert!(second_storage_locations.contains(storage_a_replica));

    let by_hash = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: digest_a.to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        by_hash.release.expect("release by hash").id,
        first_release.id
    );
    let by_hash_storage_locations = by_hash
        .storage_locations
        .iter()
        .map(|location| location.connection_string.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(by_hash_storage_locations.len(), 2);
    assert!(by_hash_storage_locations.contains(storage_a));
    assert!(by_hash_storage_locations.contains(storage_a_replica));

    let by_tag = fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: digest_a.to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(by_tag.release.expect("release by tag").id, first_release.id);

    let release_b = register_release(
        &fixture.service,
        digest_b,
        &[digest_b, "latest"],
        &[storage_b],
    )
    .await?;
    assert_eq!(release_b.tags.len(), 2);

    let retagged = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            immutable_tags: Vec::new(),
            bind_latest_if_absent: false,
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "fc".to_string(),
            hash: digest_a.to_string(),
            tags: vec!["latest".to_string()],
            storage_connection_strings: vec![storage_a.to_string()],
            org_id: None,
            execution: None,
        }))
        .await
        .expect("retag should succeed")
        .into_inner();
    assert_eq!(
        retagged.release.expect("retagged release").id,
        first_release.id
    );
    assert_eq!(retagged.tags.len(), 1);
    assert_eq!(retagged.tags[0].tag, "latest");

    let latest = fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        latest.release.expect("release by latest").id,
        first_release.id
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn storage_policy_rejects_registration_without_changing_release_or_tags() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.trusted_template_storage =
        trusted_storage::TrustedTemplateStorageBuckets::from_buckets(["trusted-templates"]);
    register_template(&fixture.service, "code-runtime").await?;
    let original_hash = format!("sha256:{}", "a".repeat(64));
    let rejected_hash = format!("sha256:{}", "b".repeat(64));
    let trusted = "s3://trusted-templates/templates/original/?region=us-east-1&path_style=false";
    let original =
        register_release(&fixture.service, &original_hash, &["latest"], &[trusted]).await?;
    let original_id = original.release.unwrap().id;

    for storage in [
        "s3://attacker-bucket/templates/x?region=us-east-1",
        "s3://trusted-templates-evil/templates/x?region=us-east-1",
        "s3://trusted-templates/templates/x?region=us-east-1&endpoint=https://user-secret:password-secret@attacker.invalid/path?token=token-secret",
        "s3://trusted-templates/templates/x?region=us-east-1&endpoint=",
        "s3://trusted-templates/templates/x?region=us-east-1&invalid=token-secret",
    ] {
        let rejected = register_release(
            &fixture.service,
            &rejected_hash,
            &["latest"],
            &[trusted, storage],
        )
        .await
        .expect_err("untrusted storage must reject the entire registration");

        assert_eq!(rejected.code(), Code::InvalidArgument);
        for private_value in [
            storage,
            "attacker-bucket",
            "user-secret",
            "password-secret",
            "token-secret",
        ] {
            assert!(!rejected.message().contains(private_value));
        }
        let hashes: Vec<String> = unowned_releases(&fixture.db.pool, "code-runtime")
            .await?
            .into_iter()
            .map(|release| release.content_hash)
            .collect();
        assert_eq!(hashes, std::slice::from_ref(&original_hash));
        let latest = fixture
            .service
            .find_template_release(Request::new(FindTemplateReleaseRequest {
                environment: None,
                generic_only: false,
                template_name: "code-runtime".into(),
                runtime: "fc".into(),
                tag: "latest".into(),
                caller_org_id: None,
            }))
            .await?
            .into_inner();
        assert_eq!(latest.release.unwrap().id, original_id);
        assert_eq!(latest.storage_locations.len(), 1);
        assert_eq!(latest.storage_locations[0].connection_string, trusted);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn register_template_release_allows_no_storage_locations() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    let digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let release = register_release(&fixture.service, digest, &[digest, "latest"], &[]).await?;

    assert!(release.release.is_some());
    assert_eq!(
        release
            .tags
            .iter()
            .map(|tag| tag.tag.as_str())
            .collect::<Vec<_>>(),
        vec![digest, "latest"]
    );
    assert!(release.storage_locations.is_empty());

    let by_hash = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: digest.to_string(),
        }))
        .await?
        .into_inner();
    assert!(by_hash.release.is_some());
    assert!(by_hash.storage_locations.is_empty());

    Ok(())
}

/// Registration is the canonical writer of `template_releases.execution_metadata`,
/// with write-once semantics: the first registration that carries execution
/// metadata wins, later registrations never overwrite it (releases are
/// immutable per `(template_name, hash)`), and a release registered without
/// metadata is backfilled by a later registration that has it.
#[tokio::test(flavor = "current_thread")]
async fn register_template_release_persists_execution_metadata_write_once() -> TestResult {
    use pplx_space_content_digest::Digest;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    // Releases are write-once per `(template_name, hash)` here: the schema in
    // which the old index stands.
    ensure_old_index(&fixture.db.pool).await?;
    register_template(&fixture.service, "code-runtime").await?;

    let digest_a = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let digest_b = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let x86 = ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![])
        .with_environment(EnvironmentReference::new(Digest::sha256([1; 32])));
    let arm = ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]);

    let stored_execution = |hash: &str| {
        let pool = fixture.db.pool.clone();
        let hash = hash.to_string();
        async move {
            let release = unowned_release(&pool, "code-runtime", &hash).await?;
            TestResult::<Option<serde_json::Value>>::Ok(
                pplx_space_template_release_store::release_subject(&pool, release.id)
                    .await?
                    .ok_or("release disappeared")?
                    .execution_metadata,
            )
        }
    };

    // First registration with metadata populates the row.
    register_release_with_execution(&fixture.service, digest_a, &x86).await?;
    assert_eq!(
        stored_execution(digest_a).await?,
        Some(serde_json::to_value(&x86)?)
    );

    // Identical retries succeed; conflicting evidence must not be acknowledged.
    register_release_with_execution(&fixture.service, digest_a, &x86).await?;
    let error = register_release_with_execution(&fixture.service, digest_a, &arm)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists);
    assert_eq!(
        stored_execution(digest_a).await?,
        Some(serde_json::to_value(&x86)?),
        "release execution metadata is write-once"
    );

    // Removing or replacing a binding cannot publish a new tag as a side effect.
    for changed in [
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]),
        x86.clone()
            .with_environment(EnvironmentReference::new(Digest::sha256([2; 32]))),
    ] {
        let error = fixture
            .service
            .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
                immutable_tags: Vec::new(),
                bind_latest_if_absent: false,
                system_publication_grant_id: None,
                tenant_publication_grant_id: None,
                template_name: "code-runtime".into(),
                runtime: "fc".into(),
                hash: digest_a.into(),
                tags: vec!["conflicting".into()],
                storage_connection_strings: vec![],
                org_id: None,
                execution: Some((&changed).into()),
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::AlreadyExists);
        let tagged = pplx_space_template_store::release_tags::current_release_locked(
            &mut *fixture.db.pool.acquire().await?,
            "code-runtime",
            "conflicting",
        )
        .await?;
        assert_eq!(tagged, None);
    }

    // A release registered without metadata stays NULL...
    register_release(&fixture.service, digest_b, &[digest_b], &[]).await?;
    assert_eq!(stored_execution(digest_b).await?, None);

    // ...and a later registration that carries metadata backfills it.
    register_release_with_execution(&fixture.service, digest_b, &arm).await?;
    assert_eq!(
        stored_execution(digest_b).await?,
        Some(serde_json::to_value(&arm)?)
    );

    let error = register_release_with_execution(&fixture.service, digest_b, &x86)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists);

    Ok(())
}

/// A tags-only republication, which build-manager issues when the release is
/// already published or when Credential Manager refused the write for that
/// reason, carries no storage location and no execution metadata, so it adds
/// its tag and leaves the published release's locations and metadata exactly
/// as they were, including a `NULL` metadata column.
#[tokio::test(flavor = "current_thread")]
async fn tags_only_republication_leaves_locations_and_metadata_unchanged() -> TestResult {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::ExecutionMetadata;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;
    let digest_a = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let digest_b = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let storage_a = "s3://bucket/templates/code-runtime/sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa?region=us-east-1";
    let storage_b = "s3://bucket/templates/code-runtime/sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb?region=us-east-1";
    let stored = |hash: &str| {
        let pool = fixture.db.pool.clone();
        let hash = hash.to_string();
        async move {
            let release = unowned_release(&pool, "code-runtime", &hash).await?;
            let architecture =
                pplx_space_template_release_store::release_subject(&pool, release.id)
                    .await?
                    .ok_or("release disappeared")?
                    .execution_metadata
                    .and_then(|metadata| {
                        metadata["guest"]["architecture"]
                            .as_str()
                            .map(str::to_string)
                    });
            let locations =
                pplx_space_template_release_store::storage_locations(&pool, release.id).await?;
            TestResult::<(Option<String>, i64)>::Ok((architecture, i64::try_from(locations.len())?))
        }
    };

    // A published release with metadata and one location...
    let x86 = ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]);
    register_release_with_execution(&fixture.service, digest_a, &x86).await?;
    register_release(&fixture.service, digest_a, &["latest"], &[storage_a]).await?;
    // ...and one published before metadata was recorded.
    register_release(&fixture.service, digest_b, &["latest"], &[storage_b]).await?;
    assert_eq!(stored(digest_a).await?, (Some("x86_64".to_string()), 1));
    assert_eq!(stored(digest_b).await?, (None, 1));

    for digest in [digest_a, digest_b] {
        let republished = register_release(&fixture.service, digest, &["stable"], &[]).await?;
        // The response lists what this call registered: the tag, no location.
        assert!(republished.storage_locations.is_empty());
        assert_eq!(
            republished
                .tags
                .iter()
                .map(|tag| tag.tag.as_str())
                .collect::<Vec<_>>(),
            vec!["stable"]
        );
    }
    assert_eq!(stored(digest_a).await?, (Some("x86_64".to_string()), 1));
    assert_eq!(stored(digest_b).await?, (None, 1));
    Ok(())
}

#[tokio::test]
async fn register_template_release_immutable_tags_reject_conflicting_digest_atomically()
-> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "seed").await?;

    let digest_a = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let digest_b = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

    // First registration binds `immutable_tags` + `bind_latest_if_absent` (with
    // empty `tags`) to digest_a.
    let first = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_a.into(),
            tags: vec![],
            immutable_tags: vec![digest_a.into(), "r1".into()],
            bind_latest_if_absent: true,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await?
        .into_inner();
    assert!(first.tags.iter().any(|t| t.tag == "r1"));
    assert!(first.tags.iter().any(|t| t.tag == "latest"));

    // Repeating with the same digest is idempotent.
    fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_a.into(),
            tags: vec![],
            immutable_tags: vec![digest_a.into(), "r1".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await?;

    // Different digest with a new immutable tag + `bind_latest_if_absent: true`
    // binds the new tag but leaves existing `latest` pointing at digest_a.
    let second = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_b.into(),
            tags: vec![],
            immutable_tags: vec![digest_b.into(), "r2".into()],
            bind_latest_if_absent: true,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await?
        .into_inner();
    assert!(second.tags.iter().any(|t| t.tag == "r2"));
    assert!(
        !second.tags.iter().any(|t| t.tag == "latest"),
        "bind_latest_if_absent must not overwrite an existing latest tag"
    );

    // Original registration with both nonempty mutable `tags` and nonempty
    // `immutable_tags` succeeds and returns both tags.
    let mixed = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_b.into(),
            tags: vec!["m1".into()],
            immutable_tags: vec!["r3".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await?
        .into_inner();
    assert!(mixed.tags.iter().any(|t| t.tag == "m1"));
    assert!(mixed.tags.iter().any(|t| t.tag == "r3"));

    // Invalid ordinary tag in `immutable_tags` is rejected with INVALID_ARGUMENT.
    let invalid_tag_err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_b.into(),
            tags: vec![],
            immutable_tags: vec!["bad/tag".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("invalid immutable_tag must fail with INVALID_ARGUMENT");
    assert_eq!(invalid_tag_err.code(), tonic::Code::InvalidArgument);

    let double_prefixed_err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_b.into(),
            tags: vec![],
            immutable_tags: vec![format!("sha256:{digest_b}")],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("double-prefixed digest in immutable_tags must fail with INVALID_ARGUMENT");
    assert_eq!(double_prefixed_err.code(), tonic::Code::InvalidArgument);

    // Conflicting digest targeting `r1` + `latest` fails with ALREADY_EXISTS and
    // rolls back the entire transaction so `latest` still points to digest_a.
    let err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_b.into(),
            tags: vec![digest_b.into(), "latest".into()],
            immutable_tags: vec!["r1".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("conflicting immutable tag must be rejected");
    assert_eq!(err.code(), tonic::Code::AlreadyExists);

    let resolved_latest = fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            tag: "latest".into(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        resolved_latest.release.expect("latest").hash,
        digest_a,
        "rolled-back transaction and bind_latest_if_absent must not move `latest`"
    );

    // Validation rejects `latest` in immutable_tags, overlap with `tags`, and
    // `bind_latest_if_absent` combined with `latest` in `tags`.
    let latest_err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_a.into(),
            tags: vec![digest_a.into()],
            immutable_tags: vec!["latest".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("latest in immutable_tags must fail");
    assert_eq!(latest_err.code(), tonic::Code::InvalidArgument);

    let overlap_err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_a.into(),
            tags: vec![digest_a.into(), "r1".into()],
            immutable_tags: vec!["r1".into()],
            bind_latest_if_absent: false,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("overlapping tag must fail");
    assert_eq!(overlap_err.code(), tonic::Code::InvalidArgument);

    let bind_latest_overlap_err = fixture
        .service
        .register_template_release(publisher_request(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: "seed".into(),
            runtime: "fc".into(),
            hash: digest_a.into(),
            tags: vec![digest_a.into(), "latest".into()],
            immutable_tags: vec![],
            bind_latest_if_absent: true,
            storage_connection_strings: vec![],
            org_id: None,
            execution: None,
        }))
        .await
        .expect_err("bind_latest_if_absent + latest in tags must fail");
    assert_eq!(bind_latest_overlap_err.code(), tonic::Code::InvalidArgument);

    Ok(())
}

/// The hash validator canonicalizes both a bare 64-hex digest and
/// a `sha256:`-prefixed digest to the same prefixed form, and still
/// rejects non-digest input. No DB required.
#[test]
fn validated_release_hash_tolerates_bare_and_prefixed() {
    let bare = "47c10b6843ac47c10b6843ac47c10b6843ac47c10b6843ac47c10b6843ac47c1";
    let prefixed = format!("sha256:{bare}");

    assert_eq!(validated_release_hash(bare).unwrap(), prefixed);
    assert_eq!(validated_release_hash(&prefixed).unwrap(), prefixed);

    assert_eq!(
        validated_release_hash("not-a-hash").unwrap_err().code(),
        Code::InvalidArgument
    );
    // Wrong length is rejected, not blindly prefixed.
    assert_eq!(
        validated_release_hash("abc123").unwrap_err().code(),
        Code::InvalidArgument
    );
}

/// A digest stored **bare** (no `sha256:` prefix) in
/// `template_releases.hash` must still resolve through
/// `FindTemplateReleaseByHash`. Before tolerant matching, the
/// hash validator rejected a bare digest with `InvalidArgument`
/// before the query ran, so prefetch — which dispatches a pull by
/// the resolved digest — could never warm a bare-hashed release.
#[tokio::test(flavor = "current_thread")]
async fn find_template_release_by_hash_resolves_bare_hash() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    let bare = "47c10b6843ac47c10b6843ac47c10b6843ac47c10b6843ac47c10b6843ac47c1";
    let prefixed = format!("sha256:{bare}");
    let storage = format!("s3://bucket/templates/code-runtime/{prefixed}?region=us-east-1");

    // Bypass the register path's canonicalizing validator to exercise legacy
    // release rows containing a bare hash.
    let release_id = seed_release(&fixture.db.pool, "code-runtime", bare).await?;
    seed_storage_location(&fixture.db.pool, release_id, &storage).await?;

    // Querying by the bare digest resolves the row (today this
    // returned InvalidArgument before reaching SQL).
    let by_bare = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: bare.to_string(),
        }))
        .await?
        .into_inner();
    let by_bare_release = by_bare.release.expect("release by bare hash");
    assert_eq!(by_bare_release.id, release_id.to_string());
    assert_eq!(by_bare.storage_locations.len(), 1);
    assert_eq!(by_bare.storage_locations[0].connection_string, storage);

    // The canonical `sha256:`-prefixed form resolves the same
    // bare-stored row (tolerant matching in both directions).
    let by_prefixed = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: prefixed.clone(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        by_prefixed.release.expect("release by prefixed hash").id,
        release_id.to_string()
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn list_latest_template_releases_orders_and_limits() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    // Register four releases in known insertion order; rely on
    // template_releases.created_at DESC to order them.
    let digests = [
        "sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "sha256:2222222222222222222222222222222222222222222222222222222222222222",
        "sha256:3333333333333333333333333333333333333333333333333333333333333333",
        "sha256:4444444444444444444444444444444444444444444444444444444444444444",
    ];
    let storage_uri = "s3://bucket/templates/code-runtime/?region=us-east-1".to_string();
    for digest in digests {
        register_release(
            &fixture.service,
            digest,
            &[digest],
            std::slice::from_ref(&storage_uri.as_str()),
        )
        .await?;
    }

    // limit=3 → 3 most-recent (digests[3], digests[2], digests[1]).
    let latest = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 3,
        }))
        .await?
        .into_inner();
    assert_eq!(latest.entries.len(), 3);
    assert_eq!(
        latest.entries[0]
            .release
            .as_ref()
            .expect("entry 0 release")
            .hash,
        digests[3]
    );
    assert_eq!(
        latest.entries[1]
            .release
            .as_ref()
            .expect("entry 1 release")
            .hash,
        digests[2]
    );
    assert_eq!(
        latest.entries[2]
            .release
            .as_ref()
            .expect("entry 2 release")
            .hash,
        digests[1]
    );
    for entry in &latest.entries {
        assert_eq!(entry.storage_locations.len(), 1);
        assert_eq!(entry.storage_locations[0].connection_string, storage_uri);
    }

    // Unknown template → empty entries (NOT NotFound). Treating
    // this as a normal resting state keeps the prefetcher quiet
    // for templates that exist cluster-side but have no releases.
    register_template(&fixture.service, "no-releases").await?;
    let empty = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "no-releases".to_string(),
            runtime: "firecracker".to_string(),
            limit: 5,
        }))
        .await?
        .into_inner();
    assert!(empty.entries.is_empty());

    // limit=0 → InvalidArgument.
    let zero = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 0,
        }))
        .await
        .expect_err("limit=0 must be rejected");
    assert_eq!(zero.code(), Code::InvalidArgument);

    // limit > 50 → InvalidArgument.
    let too_big = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 51,
        }))
        .await
        .expect_err("limit=51 must be rejected");
    assert_eq!(too_big.code(), Code::InvalidArgument);

    Ok(())
}

/// Characterization of ClusterApi `FindTemplateRelease`,
/// `FindTemplateReleaseByHash` and `ListLatestTemplateReleases`. Each row is
/// asked twice, with one expected answer per scope: by an unscoped caller (no
/// auth layer, or the static token when Kubernetes authentication is disabled)
/// and by a node-scoped caller at an address that is no registered node, as
/// every caller is scoped once Kubernetes authentication is configured.
/// Visibility granted by placement is pinned by
/// `placed_sandbox_unlocks_private_release_for_its_node_only` and its
/// siblings. The deploy-time publisher's request (`latest`, `fc`, no caller
/// org) is the first by-tag row.
///
/// Releases: `bare` (`aa…`, created 5d, tag `legacy`), `prefixed`
/// (`sha256:bb…`, 4d), `blake3` (`blake3:cc…`, 3d), `latest_holder`
/// (`sha256:dd…`, 6d, `latest` moved onto it from `newest_created`),
/// `newest_created` (`sha256:ee…`, 1h), and two digests stored twice with
/// one storage location each, laid out opposite ways: `dual_prefixed`
/// (`sha256:99…`, 8d, inserted first) and the owner `dual_bare` (`99…`, 7d);
/// the owner `older_owner` (`sha256:88…`, 10d, inserted second) and `88…` (9d,
/// inserted last). The owner is the newer, later, bare row in one pair and
/// the older, earlier, prefixed row in the other, so ordering by age, id,
/// insertion, hash or requested form misses it in one pair. `private`
/// (`sha256:ff…`, `latest`) is org-specific to the seeded org. The untagged
/// template has, in insertion order, `untagged_older` (`sha256:11…`, 2d),
/// `untagged_newest` (`sha256:22…`, 1d) and `untagged_oldest` (`sha256:33…`,
/// 3d), so its newest-first listing follows neither insertion, id nor hash
/// order. The generic template being deleted has
/// `deleting` (`sha256:77…`, `latest`).
#[tokio::test(flavor = "current_thread")]
async fn template_release_resolution_characterization() -> TestResult {
    use std::net::Ipv4Addr;
    /// `None` asks without the auth extension; `Some` asks as a node-scoped
    /// caller from that address.
    fn request<T>(message: T, node: Option<Ipv4Addr>) -> Request<T> {
        match node {
            Some(address) => node_scoped_request(message, address),
            None => Request::new(message),
        }
    }
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (generic, private_name) = ("resolver-fixture", "resolver-fixture-private");
    let (untagged, deleting_name) = ("resolver-fixture-untagged", "resolver-fixture-deleting");
    let (owner, other) = (SEEDED_ORG_ID, Uuid::from_u128(0x5e50_1e00));
    let unregistered = Some(Ipv4Addr::new(10, 0, 0, 99));
    let hex = |c: char| c.to_string().repeat(64);
    let sha = |c| format!("sha256:{}", hex(c));
    let blake = |c| format!("blake3:{}", hex(c));
    {
        use pplx_space_template_model::{TemplateDesiredState, TemplateVisibility};
        for (name, org, visibility, desired_state) in [
            (
                generic,
                None,
                TemplateVisibility::Generic,
                TemplateDesiredState::Present,
            ),
            (
                private_name,
                Some(OrgId::from_uuid(owner)),
                TemplateVisibility::OrgSpecific,
                TemplateDesiredState::Present,
            ),
            (
                untagged,
                None,
                TemplateVisibility::Generic,
                TemplateDesiredState::Present,
            ),
            (
                deleting_name,
                None,
                TemplateVisibility::Generic,
                TemplateDesiredState::Deleting,
            ),
        ] {
            seed_template(pool, name, org, visibility, desired_state).await?;
        }
    }
    const HOUR: std::time::Duration = std::time::Duration::from_secs(60 * 60);
    const DAY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);
    let release = |template: &'static str,
                   hash: String,
                   age: std::time::Duration,
                   org: Option<Uuid>| async move {
        pplx_space_template_test_fixtures::aged::release_registered(
            pool,
            template,
            &hash,
            org.map(OrgId::from_uuid),
            pplx_space_template_test_fixtures::DbTime::Ago(age),
        )
        .await
    };
    // `dual_prefixed`: never the answer, since `dual_bare` owns the storage.
    release(generic, sha('9'), 8 * DAY, None).await?;
    let older_owner = release(generic, sha('8'), 10 * DAY, None).await?;
    let bare = release(generic, hex('a'), 5 * DAY, None).await?;
    let prefixed = release(generic, sha('b'), 4 * DAY, None).await?;
    let blake3 = release(generic, blake('c'), 3 * DAY, None).await?;
    let latest_holder = release(generic, sha('d'), 6 * DAY, None).await?;
    let newest_created = release(generic, sha('e'), HOUR, None).await?;
    let dual_bare = release(generic, hex('9'), 7 * DAY, None).await?;
    let private = release(private_name, sha('f'), DAY, Some(owner)).await?;
    let untagged_older = release(untagged, sha('1'), 2 * DAY, None).await?;
    let untagged_newest = release(untagged, sha('2'), DAY, None).await?;
    let untagged_oldest = release(untagged, sha('3'), 3 * DAY, None).await?;
    let deleting = release(deleting_name, sha('7'), DAY, None).await?;
    release(generic, hex('8'), 9 * DAY, None).await?;
    for (template, release, tag) in [
        (generic, bare, "legacy"),
        (generic, newest_created, "latest"),
        (generic, latest_holder, "latest"),
        (private_name, private, "latest"),
        (deleting_name, deleting, "latest"),
    ] {
        pplx_space_template_store::release_tags::upsert(pool, release, template, tag).await?;
    }
    seed_storage_location(
        pool,
        dual_bare,
        "s3://bucket/templates/resolver-fixture/dual?region=us-east-1",
    )
    .await?;
    seed_storage_location(
        pool,
        older_owner,
        "s3://bucket/templates/resolver-fixture/older?region=us-east-1",
    )
    .await?;
    let release_id = |response: Result<Response<FindTemplateReleaseResponse>, Status>| {
        response.map(|response| response.into_inner().release.expect("release").id)
    };
    let nf = Err(Code::NotFound);

    // (template, tag, runtime, caller org, unscoped, node-scoped)
    let by_tag = [
        (
            generic,
            "latest",
            "fc",
            None,
            Ok(latest_holder),
            Ok(latest_holder),
        ),
        (generic, "legacy", "firecracker", None, Ok(bare), Ok(bare)),
        // No fallback; sandbox create answers `latest` here.
        (generic, "missing", "fc", None, nf, nf),
        // Rejected up front; sandbox create answers not found for Cloud
        // Hypervisor.
        (
            generic,
            "latest",
            "ch",
            None,
            Err(Code::InvalidArgument),
            Err(Code::InvalidArgument),
        ),
        (
            generic,
            "latest",
            "fc",
            Some(other),
            Ok(latest_holder),
            Ok(latest_holder),
        ),
        // No `latest`; the pool config upsert picks the newest by created_at.
        (untagged, "latest", "fc", None, nf, nf),
        // Unscoped with no caller org: unfiltered by org (sandbox create always
        // has a caller org). Node-scoped: hidden until the control plane ties
        // the template to the caller's node, whatever org it asserts.
        (private_name, "latest", "fc", None, Ok(private), nf),
        (private_name, "latest", "fc", Some(owner), Ok(private), nf),
        (private_name, "latest", "fc", Some(other), nf, nf),
        // A caller org requires `present`. Without one, an unscoped caller
        // never reads it, and a node-scoped caller requires it only for a
        // template not tied to its nodes; the placed case follows the tables.
        (deleting_name, "latest", "fc", None, Ok(deleting), nf),
        (deleting_name, "latest", "fc", Some(other), nf, nf),
    ];
    for (template, tag, runtime, caller, unscoped, node_scoped) in by_tag {
        for (node, expected) in [(None, unscoped), (unregistered, node_scoped)] {
            let response = fixture
                .service
                .find_template_release(request(
                    FindTemplateReleaseRequest {
                        environment: None,
                        generic_only: false,
                        caller_org_id: caller.map(|org: Uuid| org.to_string()),
                        template_name: template.to_string(),
                        runtime: runtime.to_string(),
                        tag: tag.to_string(),
                    },
                    node,
                ))
                .await;
            assert_eq!(
                release_id(response).map_err(|status| status.code()),
                expected.map(|id: Uuid| id.to_string()),
                "{template}:{tag} runtime={runtime} caller={caller:?} node={node:?}"
            );
        }
    }

    // The request carries no runtime; the digest alone selects the row.
    // (template, hash, caller org, unscoped, node-scoped)
    let by_hash = [
        (generic, hex('a'), None, Ok(bare), Ok(bare)),
        (generic, sha('a'), None, Ok(bare), Ok(bare)),
        (generic, blake('a'), None, nf, nf),
        (generic, sha('b'), None, Ok(prefixed), Ok(prefixed)),
        // The pool config upsert answers not found for this bare request.
        (generic, hex('b'), None, Ok(prefixed), Ok(prefixed)),
        (generic, blake('c'), None, Ok(blake3), Ok(blake3)),
        // A bare request is read as sha256, so it misses the blake3 row.
        (generic, hex('c'), None, nf, nf),
        // Both forms stored: the row with a storage location wins whichever
        // form is asked; sandbox create, the pool config upsert and
        // observed-demand matching answer the row stored in the requested form.
        (generic, hex('9'), None, Ok(dual_bare), Ok(dual_bare)),
        (generic, sha('9'), None, Ok(dual_bare), Ok(dual_bare)),
        (generic, hex('8'), None, Ok(older_owner), Ok(older_owner)),
        (generic, sha('8'), None, Ok(older_owner), Ok(older_owner)),
        (private_name, sha('f'), None, Ok(private), nf),
        (private_name, sha('f'), Some(owner), Ok(private), nf),
        (private_name, sha('f'), Some(other), nf, nf),
        (deleting_name, sha('7'), None, Ok(deleting), nf),
        (deleting_name, sha('7'), Some(other), nf, nf),
    ];
    for (template, hash, caller, unscoped, node_scoped) in by_hash {
        for (node, expected) in [(None, unscoped), (unregistered, node_scoped)] {
            let response = fixture
                .service
                .find_template_release_by_hash(request(
                    FindTemplateReleaseByHashRequest {
                        environment: None,
                        generic_only: false,
                        caller_org_id: caller.map(|org: Uuid| org.to_string()),
                        template_name: template.to_string(),
                        hash: hash.clone(),
                    },
                    node,
                ))
                .await;
            assert_eq!(
                release_id(response).map_err(|status| status.code()),
                expected.map(|id: Uuid| id.to_string()),
                "{template}@{hash} caller={caller:?} node={node:?}"
            );
        }
    }

    // Newest by created_at, ignoring tags. Pool retention ranks `latest_holder`
    // first because its tag was modified most recently.
    // (template, runtime, limit, unscoped, node-scoped)
    let newest_three = vec![newest_created, blake3, prefixed];
    let listed = [
        (generic, "fc", 3, Ok(newest_three.clone()), Ok(newest_three)),
        (
            generic,
            "ch",
            3,
            Err(Code::InvalidArgument),
            Err(Code::InvalidArgument),
        ),
        // FindTemplateRelease answers not found for this template.
        (
            untagged,
            "fc",
            5,
            Ok(vec![untagged_newest, untagged_older, untagged_oldest]),
            Ok(vec![untagged_newest, untagged_older, untagged_oldest]),
        ),
        (private_name, "fc", 5, Ok(vec![private]), Ok(vec![])),
        (deleting_name, "fc", 5, Ok(vec![deleting]), Ok(vec![])),
    ];
    for (template, runtime, limit, unscoped, node_scoped) in listed {
        for (node, expected) in [(None, unscoped), (unregistered, node_scoped)] {
            let response = fixture
                .service
                .list_latest_template_releases(request(
                    ListLatestTemplateReleasesRequest {
                        environment: None,
                        template_name: template.to_string(),
                        runtime: runtime.to_string(),
                        limit,
                    },
                    node,
                ))
                .await;
            let actual = response
                .map(|response| {
                    let entries = response.into_inner().entries;
                    entries
                        .into_iter()
                        .map(|entry| entry.release.expect("release").id)
                        .collect::<Vec<_>>()
                })
                .map_err(|status| status.code());
            assert_eq!(
                actual,
                expected.map(|ids: Vec<Uuid>| ids.iter().map(Uuid::to_string).collect()),
                "{template} runtime={runtime} limit={limit} node={node:?}"
            );
        }
    }

    // A node-scoped caller with no caller org skips `desired_state` for a
    // template the control plane has tied to its node: a sandbox placed on
    // a registered worker still resolves the template being deleted, by tag,
    // by hash and in the listing. The enabled warm pool and build-base grant
    // paths skip it too and are not pinned here.
    let placed = Ipv4Addr::new(10, 0, 0, 98);
    let placed_node = insert_k8s_node(pool, placed, "worker").await?;
    seed_started_sandbox(
        pool,
        SandboxId::new(),
        (UserId::from_uuid(SEEDED_USER_ID), OrgId::from_uuid(owner)),
        deleting_name,
        NodeId::from_uuid(placed_node),
        false,
    )
    .await?;
    assert!(release_visible_from(&fixture, deleting_name, &sha('7'), placed, None).await?);
    Ok(())
}

/// `list_warm_pool_template_releases` protects the on-node template GC
/// from evicting builds a warm pool still targets. A pool config whose
/// `enabled = FALSE` (a drained pool for a superseded release) targets
/// nothing, so its release must NOT appear in the protected set —
/// otherwise every drained release pins its build forever and the GC
/// can never reclaim disk from disabled, zero-slot pool configs.
#[tokio::test(flavor = "current_thread")]
async fn list_warm_pool_template_releases_excludes_disabled_pool_configs() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    let enabled_hash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let disabled_hash = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let storage_uri = "s3://bucket/templates/code-runtime/?region=us-east-1".to_string();

    let enabled_id: Uuid = register_release(
        &fixture.service,
        enabled_hash,
        &["enabled-release"],
        std::slice::from_ref(&storage_uri.as_str()),
    )
    .await?
    .release
    .expect("enabled release")
    .id
    .parse()?;
    let disabled_id: Uuid = register_release(
        &fixture.service,
        disabled_hash,
        &["disabled-release"],
        std::slice::from_ref(&storage_uri.as_str()),
    )
    .await?
    .release
    .expect("disabled release")
    .id
    .parse()?;

    // One enabled pool wants slots; one disabled pool has zero target slots
    // but retains its configuration row.
    for (release_id, enabled, target_ready_slots) in
        [(enabled_id, true, 5), (disabled_id, false, 0)]
    {
        upsert_pool_config(&fixture.db.pool, release_id, target_ready_slots, enabled).await?;
    }

    let releases = fixture
        .service
        .list_warm_pool_template_releases(Request::new(ListWarmPoolTemplateReleasesRequest {}))
        .await?
        .into_inner()
        .releases;
    let hashes: std::collections::HashSet<String> = releases.into_iter().map(|r| r.hash).collect();

    assert!(
        hashes.contains(enabled_hash),
        "enabled pool config's release must stay protected: {hashes:?}",
    );
    assert!(
        !hashes.contains(disabled_hash),
        "disabled pool config's release must NOT be protected (else its build is never GC'd): {hashes:?}",
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn list_warm_pool_template_releases_protects_republished_retained_release() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "code-runtime").await?;

    let republished_hash =
        "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    let current_hash = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    let storage_uri = "s3://bucket/templates/code-runtime/?region=us-east-1";
    let republished_id: Uuid = register_release(
        &fixture.service,
        republished_hash,
        &[republished_hash],
        &[storage_uri],
    )
    .await?
    .release
    .expect("republished release")
    .id
    .parse()?;
    register_release(
        &fixture.service,
        current_hash,
        &[current_hash],
        &[storage_uri],
    )
    .await?
    .release
    .expect("current release");
    // Republishing the older release moves its tag last: it was created
    // first, and its tag is now the newest.
    pplx_space_template_store::release_tags::upsert(
        &fixture.db.pool,
        republished_id,
        "code-runtime",
        republished_hash,
    )
    .await?;
    pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        &fixture.db.pool,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: "code-runtime",
            vcpu: 2,
            memory_mib: 4096,
            disk_mib: None,
            min_ready_slots: 1,
            max_ready_slots: 10,
            refill_per_tick: 5,
            max_warming_slots: 10,
            retain_releases: 1,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            enabled: true,
            reset_disk_to_template_default: false,
            reset_disk_io_to_default: false,
        },
    )
    .await?;

    let releases = fixture
        .service
        .list_warm_pool_template_releases(Request::new(ListWarmPoolTemplateReleasesRequest {}))
        .await?
        .into_inner()
        .releases;
    let hashes = releases
        .into_iter()
        .map(|release| release.hash)
        .collect::<std::collections::HashSet<_>>();

    assert_eq!(
        hashes,
        std::collections::HashSet::from([republished_hash.to_string()])
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn base_snapshot_policy_state_prefers_requesting_node_inventory() -> TestResult {
    use std::net::{Ipv4Addr, SocketAddr};
    use tonic::transport::server::TcpConnectInfo;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "app-runtime").await?;
    let worker_id = Uuid::now_v7();
    let other_worker_id = Uuid::now_v7();
    let worker_addr = Ipv4Addr::new(10, 0, 0, 20);

    for (node_id, address) in [
        (worker_id, worker_addr.to_string()),
        (other_worker_id, "10.0.0.21".to_string()),
    ] {
        seed_node(
            &fixture.db.pool,
            NodeId::from_uuid(node_id),
            Some(&address),
            SpaceNodeRole::Worker,
            SubstrateKind::Space,
            "ready",
        )
        .await?;
    }
    pplx_space_template_store::base_snapshot_policies::upsert_if_present(
        &fixture.db.pool,
        &pplx_space_template_model::TemplateName::parse("app-runtime")?,
        true,
        2,
        1024,
    )
    .await?
    .expect("app-runtime is present");
    // Published in this order, so each build is observed after the last:
    // the other worker's build is the newest of all.
    for (node_id, content_hash, vcpu, memory_mib, built_at) in [
        (worker_id, "local-old", 4, 2048, "2026-05-01T00:00:00Z"),
        (worker_id, "local-new", 8, 4096, "2026-05-02T00:00:00Z"),
        (
            other_worker_id,
            "other-newer",
            16,
            8192,
            "2026-05-03T00:00:00Z",
        ),
    ] {
        let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
            &fixture.db.pool,
            NodeId::from_uuid(node_id),
            &serde_json::json!([{
                "template_name": "app-runtime",
                "content_hash": content_hash,
                "runtime": "fc",
                "vcpu": vcpu,
                "memory_mib": memory_mib,
                "built_at": built_at,
            }]),
        )
        .await?;
        if accepted.is_empty() {
            return Err(format!("the inventory refused build {content_hash}").into());
        }
    }

    let mut request = Request::new(GetNodeTemplateBaseSnapshotPolicyStateRequest {
        node_id: worker_id.to_string(),
        templates: vec!["app-runtime".to_string()],
        role: Some(ProtoNodeRole::Worker as i32),
    });
    request.extensions_mut().insert(TcpConnectInfo {
        local_addr: None,
        remote_addr: Some(SocketAddr::from((worker_addr, 49000))),
    });

    let response = fixture
        .service
        .get_node_template_base_snapshot_policy_state(request)
        .await?
        .into_inner();

    assert_eq!(response.templates.len(), 1);
    let state = &response.templates[0];
    assert_eq!(state.template, "app-runtime");
    assert!(state.ensure_base_snapshot);
    assert_eq!(state.snapshot_vcpu, 8);
    assert_eq!(state.snapshot_memory_mib, 4096);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_desired_state_omits_pool_policy() -> TestResult {
    use std::net::{Ipv4Addr, SocketAddr};
    use tonic::transport::server::TcpConnectInfo;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    register_template(&fixture.service, "seed").await?;
    let worker_id = Uuid::now_v7();
    let worker_addr = Ipv4Addr::new(10, 0, 0, 22);

    seed_node(
        &fixture.db.pool,
        NodeId::from_uuid(worker_id),
        Some(&worker_addr.to_string()),
        SpaceNodeRole::Worker,
        SubstrateKind::Space,
        "ready",
    )
    .await?;
    let seed = pplx_space_template_model::TemplateName::parse("seed")?;
    if !pplx_space_template_store::pool_policies::upsert_if_present(
        &fixture.db.pool,
        &seed,
        3,
        "cold",
    )
    .await?
    {
        return Err("seed is not present".into());
    }

    let mut request = Request::new(GetNodeTemplateDesiredStateRequest {
        node_id: worker_id.to_string(),
        templates: vec!["seed".to_string()],
        role: Some(ProtoNodeRole::Worker as i32),
    });
    request.extensions_mut().insert(TcpConnectInfo {
        local_addr: None,
        remote_addr: Some(SocketAddr::from((worker_addr, 49000))),
    });

    let response = fixture
        .service
        .get_node_template_desired_state(request)
        .await?
        .into_inner();

    assert_eq!(response.templates.len(), 1);
    let state = &response.templates[0];
    assert_eq!(state.template, "seed");
    assert_eq!(state.present, Some(true));
    assert_eq!(state.pool, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_desired_state_uses_active_node_ownership_for_port_exposures() -> TestResult {
    use std::net::{Ipv4Addr, SocketAddr};
    use tonic::transport::server::TcpConnectInfo;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let node_addr = Ipv4Addr::new(10, 0, 0, 9);
    let other_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let missing_sandbox_id = SandboxId::new();
    let other_node_sandbox_id = SandboxId::new();
    let pool_reserved_sandbox_id = SandboxId::new();

    for (node_id, address) in [
        (node_id, node_addr.to_string()),
        (other_node_id, "10.0.0.10".to_string()),
    ] {
        seed_node(
            &fixture.db.pool,
            node_id,
            Some(&address),
            SpaceNodeRole::Worker,
            SubstrateKind::Kubernetes,
            "registered",
        )
        .await?;
    }
    create_sandbox(
        &fixture.db.pool,
        other_node_sandbox_id,
        seeded_owner(),
        "k8s",
        "base",
        None,
    )
    .await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        &fixture.db.pool,
        other_node_sandbox_id,
        "started",
        "on_node",
        Some(other_node_id),
        true,
        None,
    )
    .await?
    {
        return Err("the other node's sandbox refused its create's finalize".into());
    }

    // An unclaimed warm-pool slot reserves its sandbox id before any
    // sandboxes row exists; it must never be reported deleted.
    let template_name = format!("pool-tmpl-{}", Uuid::now_v7());
    seed_template(
        &fixture.db.pool,
        &template_name,
        None,
        pplx_space_template_model::TemplateVisibility::Generic,
        pplx_space_template_model::TemplateDesiredState::Present,
    )
    .await?;
    let content_hash = format!("sha256:{}", "f".repeat(64));
    let template_release_id = seed_release(&fixture.db.pool, &template_name, &content_hash).await?;
    let pool_config_id = pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
        &mut *fixture.db.pool.acquire().await?,
        template_release_id,
        &pplx_space_cluster_pool::ManualPoolConfigSpec {
            vcpu: 1,
            memory_mib: 512,
            disk_mib: None,
            reset_disk_to_template_default: false,
            target_ready_slots: 1,
            refill_per_tick: 1,
            max_warming_slots: 1,
            namespace: "sandboxes",
            enabled: true,
            encryptable: false,
        },
    )
    .await?;
    let warm_pool = pplx_space_cluster_pool::WarmPoolStore::new(Db::from(fixture.db.pool.clone()));
    let pod_name = format!("pool-pod-{pool_reserved_sandbox_id}");
    let slot = warm_pool
        .insert_warming_slot(pplx_space_cluster_pool::NewPoolSlot {
            config_id: pool_config_id,
            template_release_id,
            reserved_sandbox_id: pool_reserved_sandbox_id,
            template_name: &pplx_space_template_model::TemplateName::parse(&template_name)?,
            content_hash: content_hash.parse()?,
            vcpu: pplx_space_execution_spec::VcpuCount::try_from_u32(1)?,
            memory: pplx_space_byte_size::MemorySize::mib(512)?,
            pod_name: &pod_name,
            pod_namespace: "sandboxes",
        })
        .await?;
    warm_pool
        .mark_slot_ready(slot.id, "pool-pod-uid", "10.0.0.9", "pool-node")
        .await?;
    pplx_space_cluster_pool::WarmPoolStore::disable_config(
        &mut *fixture.db.pool.acquire().await?,
        pool_config_id,
    )
    .await?
    .ok_or("the pool config row is missing")?;

    // Suspended after it started on `node_id`, which stays its target.
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    create_sandbox(
        &fixture.db.pool,
        sandbox_id,
        seeded_owner(),
        "k8s",
        "base",
        Some(&network_policy),
    )
    .await?;
    start_created_sandbox_on(&fixture.db.pool, sandbox_id, node_id, true).await?;
    suspend_sandbox(&fixture.db.pool, sandbox_id).await?;

    for (guest_port, source) in [(9012, "api"), (9013, "ecw")] {
        pplx_space_sandbox_store::port_exposures::upsert_open(
            &fixture.db.pool,
            sandbox_id,
            "tcp",
            guest_port,
            "private",
            source,
        )
        .await?;
    }

    let mut request = Request::new(GetNodeSandboxDesiredStateRequest {
        dispatch_cursor: None,
        node_id: node_id.to_string(),
        sandbox_ids: vec![
            sandbox_id.to_string(),
            missing_sandbox_id.to_string(),
            other_node_sandbox_id.to_string(),
            pool_reserved_sandbox_id.to_string(),
        ],
        role: Some(ProtoNodeRole::Worker as i32),
    });
    request.extensions_mut().insert(TcpConnectInfo {
        local_addr: None,
        remote_addr: Some(SocketAddr::from((node_addr, 49000))),
    });

    let response = fixture
        .service
        .get_node_sandbox_desired_state(request)
        .await?
        .into_inner();
    assert!(
        response.sandboxes.is_empty(),
        "sandbox without active_node_id must not produce node-local desired state"
    );
    assert_eq!(
        response.deleted_sandbox_ids,
        vec![missing_sandbox_id.to_string()],
        "only ids with no sandboxes row at all are deleted; unplaced rows, \
         other-node rows, and unclaimed pool-slot reservations must never \
         be reported deleted"
    );

    restart_sandbox_on(&fixture.db.pool, sandbox_id, node_id).await?;
    pplx_space_sandbox_store::intent::set_snapshots_enabled_desired(
        &fixture.db.pool,
        sandbox_id,
        true,
    )
    .await?;

    let mut request = Request::new(GetNodeSandboxDesiredStateRequest {
        dispatch_cursor: None,
        node_id: node_id.to_string(),
        sandbox_ids: vec![
            sandbox_id.to_string(),
            missing_sandbox_id.to_string(),
            other_node_sandbox_id.to_string(),
            pool_reserved_sandbox_id.to_string(),
        ],
        role: Some(ProtoNodeRole::Worker as i32),
    });
    request.extensions_mut().insert(TcpConnectInfo {
        local_addr: None,
        remote_addr: Some(SocketAddr::from((node_addr, 49000))),
    });

    let response = fixture
        .service
        .get_node_sandbox_desired_state(request)
        .await?
        .into_inner();
    assert_eq!(response.sandboxes.len(), 1);
    assert_eq!(response.sandboxes[0].port_exposures.len(), 1);
    assert_eq!(response.sandboxes[0].port_exposures[0].guest_port, 9012);
    // The payload columns are conditionally projected; assigned-here rows
    // must still carry their real values, not the NULL arm of the CASE.
    assert!(response.sandboxes[0].snapshots_enabled_desired);
    assert!(response.sandboxes[0].auto_lifecycle.is_some());
    assert_eq!(
        response.deleted_sandbox_ids,
        vec![missing_sandbox_id.to_string()],
    );
    Ok(())
}

/// A tokenless `ResolveDataPlaneSessionRoute` is the data-plane edge's route
/// refresh for a session it already attached. Every other admitted workload
/// must present the session's attach token; otherwise a live session ID alone
/// would mint a route token for another tenant's session.
#[tokio::test(flavor = "current_thread")]
async fn data_plane_route_resolve_without_attach_token_requires_the_edge_identity() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());
    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.11").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.80.0.42", 42).await?;
    insert_data_plane_session(&fixture.db.pool, &session_id, sandbox_id).await?;
    let tokenless = || ResolveDataPlaneSessionRouteRequest {
        guarded_subject: None,
        session_id: session_id.clone(),
        protocol_session_id: None,
        token_sha256: None,
        required_scope: None,
        requested_transport: None,
    };

    for (label, caller) in [
        ("no authenticated caller", None),
        (
            "admitted workload without the edge authority",
            Some(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test()),
        ),
    ] {
        let mut request = Request::new(tokenless());
        if let Some(caller) = caller {
            request.extensions_mut().insert(caller);
        }
        let err = fixture
            .service
            .resolve_data_plane_session_route(request)
            .await
            .expect_err(label);
        assert_eq!(err.code(), Code::Unauthenticated, "{label}");
    }

    let response = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(tokenless()))
        .await?
        .into_inner();
    assert_eq!(response.session_id, session_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_route_resolve_hydrates_backend_and_bumps_generation() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let first_node = NodeId::new();
    let second_node = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, first_node, "10.0.0.11").await?;
    insert_data_plane_worker_node(&fixture.db.pool, second_node, "10.0.0.12").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, first_node).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.80.0.42", 42).await?;
    insert_data_plane_session(&fixture.db.pool, &session_id, sandbox_id).await?;

    let response = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.clone(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await?
        .into_inner();

    assert_eq!(response.session_id, session_id);
    assert_eq!(response.current_node_id, first_node.to_string());
    assert_eq!(response.route_generation, 2);
    let backend = response.backend.expect("backend route");
    assert_eq!(backend.node_id, first_node.to_string());
    assert_eq!(backend.endpoint, "https://10.0.0.11:9800");
    assert_eq!(backend.transport.as_deref(), Some("grpc"));
    let revocation = response.revocation.expect("revocation state");
    assert_eq!(revocation.status, DataPlaneRevocationStatus::Active as i32);
    let claims = verify_proto_route_token(
        response
            .space_api_route_token
            .as_ref()
            .expect("route token minted"),
    )?;
    assert_eq!(claims.route_identity.route_generation().get(), 42);
    assert_eq!(
        claims.route_identity.execution_generation(),
        ExecutionGeneration::new(42).unwrap()
    );

    // A pending migration: the second node is the target while the sandbox
    // is still active on the first, so the route stays where it is.
    target_sandbox_at(&fixture.db.pool, sandbox_id, first_node, second_node).await?;
    let pending_row = pplx_space_sandbox_store::get(&fixture.db.pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?;
    if (pending_row.active_node_id, pending_row.target_node_id)
        != (Some(first_node), Some(second_node))
    {
        return Err(format!("the pending migration left {pending_row:?}").into());
    }
    let pending = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.clone(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await?
        .into_inner();
    assert_eq!(pending.current_node_id, first_node.to_string());
    assert_eq!(pending.route_generation, 2);

    move_sandbox_to(&fixture.db.pool, sandbox_id, second_node).await?;

    let migrated = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id,
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await?
        .into_inner();

    assert_eq!(migrated.current_node_id, second_node.to_string());
    assert_eq!(migrated.route_generation, 3);
    assert_eq!(
        migrated.backend.expect("migrated backend").endpoint,
        "https://10.0.0.12:9800",
    );
    Ok(())
}

struct UnavailableIngressActivation(std::sync::atomic::AtomicUsize);
#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for UnavailableIngressActivation {
    async fn prepare(&self, _: SandboxId, _: std::time::Duration) -> Result<(), Status> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Status::unavailable(
            "synthetic activation owner unavailable",
        ))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_route_resolve_mints_service_port_route_token_for_port_session() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("data-plane-port-internal-token")),
        ),
    ]) {
        return Ok(());
    }

    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let activation = std::sync::Arc::new(UnavailableIngressActivation(
        std::sync::atomic::AtomicUsize::new(0),
    ));
    fixture.service.ingress_activation = Some(activation.clone());
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("port_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.13").await?;
    let node_api = sim_worker_node_api(node_id).await?;
    insert_data_plane_direct_node_endpoint(&fixture.db.pool, node_id, node_api.endpoint()).await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.80.0.13", 13).await?;
    seed_data_plane_session(
        &fixture.db.pool,
        &session_id,
        sandbox_id,
        SessionSeed {
            target_port: Some(8080),
            target_protocol: Some("tcp"),
            ..SessionSeed::open("port")
        },
    )
    .await?;

    let response = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.clone(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: Some(SandboxServiceRouteTransport::ServicePortIngress as i32),
        }))
        .await?
        .into_inner();

    assert_eq!(response.kind, "port");
    assert_eq!(response.target_port, Some(8080));
    let claims = verify_proto_route_token(
        response
            .space_api_route_token
            .as_ref()
            .expect("ServicePort ingress token minted"),
    )?;
    assert_eq!(claims.purpose, SpaceApiRoutePurpose::ServicePortIngress);
    assert_eq!(claims.service_port, GuestPort::try_from_u16(8080).ok());
    assert_eq!(
        claims.route_identity.execution_generation(),
        ExecutionGeneration::new(13).unwrap()
    );

    assert_eq!(
        activation.0.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "healthy ingress must serve while the activation owner is unavailable"
    );
    suspend_sandbox(&fixture.db.pool, sandbox_id).await?;
    let error = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id,
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: Some(SandboxServiceRouteTransport::ServicePortIngress as i32),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.message(), "synthetic activation owner unavailable");
    assert_eq!(activation.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_route_resolve_reports_missing_k8s_backend_endpoint() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_k8s_worker_node_without_address(
        &fixture.db.pool,
        node_id,
        "ip-192-0-2-178.ec2.internal",
    )
    .await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_data_plane_session(&fixture.db.pool, &session_id, sandbox_id).await?;

    let err = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id,
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await
        .expect_err("missing K8s node address should fail route resolution");

    assert_eq!(err.code(), Code::FailedPrecondition);
    let message = err.message();
    assert!(message.contains("data-plane session has no backend endpoint"));
    assert!(message.contains("ip-192-0-2-178.ec2.internal"));
    assert!(message.contains("nodes.address"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_revocation_state_reports_persisted_epoch_and_reason() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.21").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_data_plane_session(
        &fixture.db.pool,
        &session_id,
        sandbox_id,
        SessionSeed::open("terminal"),
    )
    .await?;

    // space-api owns session revocation; the cluster API only serves the
    // read side. A repeat revocation leaves the epoch where the first put it.
    for _ in 0..2 {
        revoke_data_plane_session(&fixture.db.pool, &session_id, sandbox_id, "user_requested")
            .await?;
    }
    // Revoking another session of the organization advances its epoch again,
    // so the session's epoch and the organization's differ.
    let other_session_id = format!("term_{}", Uuid::now_v7());
    seed_data_plane_session(
        &fixture.db.pool,
        &other_session_id,
        sandbox_id,
        SessionSeed::open("terminal"),
    )
    .await?;
    revoke_data_plane_session(
        &fixture.db.pool,
        &other_session_id,
        sandbox_id,
        "user_requested",
    )
    .await?;

    let state = fixture
        .service
        .get_data_plane_session_revocation_state(Request::new(
            GetDataPlaneSessionRevocationStateRequest {
                session_id,
                protocol_session_id: None,
            },
        ))
        .await?
        .into_inner()
        .revocation
        .expect("revocation state");

    assert_eq!(state.epoch, 1);
    assert_eq!(state.org_epoch, 2);
    assert_eq!(state.status, DataPlaneRevocationStatus::Revoked as i32);
    assert_eq!(state.reason.as_deref(), Some("user_requested"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_process_binding_is_idempotent_and_conflict_checked() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.41").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.80.0.41", 41).await?;
    insert_data_plane_session(&fixture.db.pool, &session_id, sandbox_id).await?;

    let first = fixture
        .service
        .bind_data_plane_session_process(Request::new(BindDataPlaneSessionProcessRequest {
            session_id: session_id.clone(),
            protocol_session_id: None,
            process_id: "proc_1".to_string(),
            records_exit: false,
        }))
        .await?
        .into_inner();
    assert_eq!(first.process_id, "proc_1");
    assert!(first.newly_bound);

    let replay = fixture
        .service
        .bind_data_plane_session_process(Request::new(BindDataPlaneSessionProcessRequest {
            session_id: session_id.clone(),
            protocol_session_id: None,
            process_id: "proc_1".to_string(),
            records_exit: false,
        }))
        .await?
        .into_inner();
    assert_eq!(replay.process_id, "proc_1");
    assert!(!replay.newly_bound);

    let route = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.clone(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await?
        .into_inner();
    assert_eq!(route.backend_process_id.as_deref(), Some("proc_1"));

    let conflict = fixture
        .service
        .bind_data_plane_session_process(Request::new(BindDataPlaneSessionProcessRequest {
            session_id,
            protocol_session_id: None,
            process_id: "proc_2".to_string(),
            records_exit: false,
        }))
        .await
        .expect_err("second process id should be rejected");
    assert_eq!(conflict.code(), Code::AlreadyExists);
    Ok(())
}

#[tokio::test]
async fn guarded_claim_requires_an_authenticated_worker_not_an_edge() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let peer = std::net::Ipv4Addr::new(192, 0, 2, 43);
    insert_data_plane_worker_node(&fixture.db.pool, NodeId::new(), &peer.to_string()).await?;
    assert_eq!(
        pplx_space_node_registration_store::lookup::live_nodes_at_address(
            &fixture.db.pool,
            peer.into()
        )
        .await?
        .len(),
        1
    );
    for caller in [
        None,
        Some(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::data_plane_edge_for_test()),
    ] {
        let mut request = request_from_node(
            crate::proto::ClaimProcessDispatchRequest::default(),
            peer.into(),
        );
        if let Some(caller) = caller {
            request.extensions_mut().insert(caller);
        }
        let error = fixture
            .service
            .claim_process_dispatch(request)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::PermissionDenied);
    }
    Ok(())
}

/// A session's public state follows its process: `pending` until a stream
/// binds the process it started, `open` while it runs, and `closed` once a
/// stream reports its exit. A bind from a caller that does not report exits
/// leaves the session `pending`. A report about another process, a repeated
/// one, and one for a revoked session leave the state as it is, and so does
/// a repeated bind of a closed or revoked session.
#[tokio::test(flavor = "current_thread")]
async fn data_plane_session_state_follows_its_process() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.43").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    let state = |session_id: String| {
        let pool = fixture.db.pool.clone();
        async move {
            TestResult::<String>::Ok(
                pplx_space_data_plane_session_store::live_session(
                    &pool,
                    OrgId::from_uuid(SEEDED_ORG_ID),
                    sandbox_id,
                    &session_id,
                )
                .await?
                .ok_or("session row")?
                .state,
            )
        }
    };
    let bind = |session_id: &str, records_exit: bool| {
        Request::new(BindDataPlaneSessionProcessRequest {
            session_id: session_id.to_string(),
            protocol_session_id: None,
            process_id: "proc_1".to_string(),
            records_exit,
        })
    };
    let exited = |session_id: &str, process_id: &str| {
        Request::new(RecordDataPlaneSessionProcessExitedRequest {
            session_id: session_id.to_string(),
            protocol_session_id: None,
            process_id: process_id.to_string(),
        })
    };

    let session_id = format!("proc_{}", Uuid::now_v7());
    let revoked_id = format!("proc_{}", Uuid::now_v7());
    let untracked_id = format!("proc_{}", Uuid::now_v7());
    for (session_id, records_exit) in [
        (&session_id, true),
        (&revoked_id, true),
        (&untracked_id, false),
    ] {
        // As the public API creates a session.
        seed_data_plane_session(
            &fixture.db.pool,
            session_id,
            sandbox_id,
            SessionSeed {
                state: "pending",
                ..SessionSeed::open("process")
            },
        )
        .await?;
        fixture
            .service
            .bind_data_plane_session_process(bind(session_id, records_exit))
            .await?;
    }
    assert_eq!(state(session_id.clone()).await?, "open");
    assert_eq!(state(untracked_id).await?, "pending");

    let other = fixture
        .service
        .record_data_plane_session_process_exited(exited(&session_id, "proc_2"))
        .await?
        .into_inner();
    assert!(!other.closed);
    assert_eq!(state(session_id.clone()).await?, "open");

    let first = fixture
        .service
        .record_data_plane_session_process_exited(exited(&session_id, "proc_1"))
        .await?
        .into_inner();
    assert!(first.closed);
    assert_eq!(state(session_id.clone()).await?, "closed");
    let again = fixture
        .service
        .record_data_plane_session_process_exited(exited(&session_id, "proc_1"))
        .await?
        .into_inner();
    assert!(!again.closed);
    assert_eq!(state(session_id.clone()).await?, "closed");
    fixture
        .service
        .bind_data_plane_session_process(bind(&session_id, true))
        .await?;
    assert_eq!(state(session_id.clone()).await?, "closed");

    revoke_data_plane_session(&fixture.db.pool, &revoked_id, sandbox_id, "user_requested").await?;
    let revoked = fixture
        .service
        .record_data_plane_session_process_exited(exited(&revoked_id, "proc_1"))
        .await?
        .into_inner();
    assert!(!revoked.closed);
    assert_eq!(state(revoked_id.clone()).await?, "revoked");
    fixture
        .service
        .bind_data_plane_session_process(bind(&revoked_id, true))
        .await?;
    assert_eq!(state(revoked_id).await?, "revoked");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_reconnect_record_updates_public_diagnostics() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.42").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_data_plane_session(&fixture.db.pool, &session_id, sandbox_id).await?;

    let first = fixture
        .service
        .record_data_plane_session_reconnect(Request::new(RecordDataPlaneSessionReconnectRequest {
            session_id: session_id.clone(),
            protocol_session_id: None,
            reason: DataPlaneReconnectReason::WorkerUnavailable as i32,
            observed_route_generation: 1,
        }))
        .await?
        .into_inner();
    assert_eq!(first.reconnect_count, 1);
    assert_eq!(
        first.last_reconnect_reason,
        DataPlaneReconnectReason::WorkerUnavailable as i32
    );

    let second = fixture
        .service
        .record_data_plane_session_reconnect(Request::new(RecordDataPlaneSessionReconnectRequest {
            session_id,
            protocol_session_id: None,
            reason: DataPlaneReconnectReason::RouteGenerationChanged as i32,
            observed_route_generation: 2,
        }))
        .await?
        .into_inner();
    assert_eq!(second.reconnect_count, 2);
    assert_eq!(
        second.last_reconnect_reason,
        DataPlaneReconnectReason::RouteGenerationChanged as i32
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn data_plane_route_resolve_validates_token_and_scope() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.31").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.80.0.31", 31).await?;
    seed_data_plane_session(
        &fixture.db.pool,
        &session_id,
        sandbox_id,
        SessionSeed {
            token_hash: "tokenhash",
            token_ttl: time::Duration::minutes(5),
            scopes: &["terminal:connect".to_string()],
            ..SessionSeed::open("terminal")
        },
    )
    .await?;

    // Valid attach credentials work without tokenless refresh authority.
    let mut request = Request::new(ResolveDataPlaneSessionRouteRequest {
        guarded_subject: None,
        session_id: session_id.clone(),
        protocol_session_id: None,
        token_sha256: Some("tokenhash".to_string()),
        required_scope: Some("terminal:connect".to_string()),
        requested_transport: None,
    });
    request
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let route = fixture
        .service
        .resolve_data_plane_session_route(request)
        .await?
        .into_inner();

    assert_eq!(route.sandbox_id, sandbox_id.to_string());
    assert_eq!(route.kind, "terminal");
    assert_eq!(route.adapter_state_json, "{}");

    let invalid_token = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.clone(),
            protocol_session_id: None,
            token_sha256: Some("wrong".to_string()),
            required_scope: Some("terminal:connect".to_string()),
            requested_transport: None,
        }))
        .await
        .expect_err("wrong token should fail");
    assert_eq!(invalid_token.code(), Code::Unauthenticated);

    let invalid_scope = fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id,
            protocol_session_id: None,
            token_sha256: Some("tokenhash".to_string()),
            required_scope: Some("port:connect".to_string()),
            requested_transport: None,
        }))
        .await
        .expect_err("wrong scope should fail");
    assert_eq!(invalid_scope.code(), Code::PermissionDenied);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_allows_envd_with_api_key() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("ecw-route-test-secret")),
        ),
    ]) {
        return Ok(());
    }

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let api_key = "ecw-api-key";
    let api_key_hash = sha256_hex(api_key);

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.41").await?;
    let node_api = sim_worker_node_api(node_id).await?;
    insert_data_plane_direct_node_endpoint(&fixture.db.pool, node_id, node_api.endpoint()).await?;
    seed_data_plane_sandbox(&fixture.db.pool, sandbox_id, node_id, false).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.90.0.41", 1).await?;
    insert_e2b_api_key(&fixture.db.pool, api_key_hash.as_str()).await?;

    let route = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::OrgApiKey,
                    api_key_hash,
                )],
            },
        ))
        .await?
        .into_inner();

    assert_eq!(route.sandbox_id, sandbox_id.to_string());
    assert_eq!(route.port, 49_983);
    assert_eq!(route.current_node_id, node_id.to_string());
    assert_eq!(route.lifecycle, "started");
    assert_eq!(route.route_generation, 1);
    assert_eq!(
        route.backend.expect("backend").endpoint,
        node_api.endpoint()
    );
    assert!(route.space_api_route_token.is_some());
    assert!(
        node_api
            .state()
            .last_wait_ready_route_token()
            .await
            .is_some(),
        "command-ready probe must forward the SPACE API route token"
    );
    let command_ready_pending = pplx_space_sandbox_store::direct::route_reads::service_route_row(
        &fixture.db.pool,
        sandbox_id,
    )
    .await?
    .expect("sandbox row")
    .command_ready_pending;
    assert!(!command_ready_pending);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_reports_missing_k8s_backend_endpoint() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let api_key = "ecw-missing-backend-key";
    let api_key_hash = sha256_hex(api_key);

    insert_data_plane_k8s_worker_node_without_address(
        &fixture.db.pool,
        node_id,
        "ip-192-0-2-178.ec2.internal",
    )
    .await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_e2b_api_key(&fixture.db.pool, api_key_hash.as_str()).await?;

    let err = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::OrgApiKey,
                    api_key_hash,
                )],
            },
        ))
        .await
        .expect_err("missing K8s node address should fail ECW route resolution");

    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(
        SandboxServiceRouteNotReady::from_metadata(err.metadata()),
        Some(SandboxServiceRouteNotReady)
    );
    assert_eq!(
        SandboxServiceRouteNotReady::from_status(&err),
        Some(SandboxServiceRouteNotReady)
    );
    let message = err.message();
    assert!(message.contains("sandbox service route has no backend endpoint"));
    assert!(message.contains("ip-192-0-2-178.ec2.internal"));
    assert!(message.contains("nodes.address"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_allows_envd_with_envd_token() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_INTERNAL_TOKEN",
        Some(std::ffi::OsStr::new("ecw-route-test-secret")),
    )]) {
        return Ok(());
    }

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.43").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.90.0.43", 43).await?;
    let token = ecw_test_token(sandbox_id, EcwTestTokenKind::Envd);

    let route = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    sha256_hex(&token),
                )],
            },
        ))
        .await?
        .into_inner();

    assert_eq!(route.sandbox_id, sandbox_id.to_string());
    assert_eq!(route.port, 49_983);
    assert_eq!(route.current_node_id, node_id.to_string());
    let invalid = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    sha256_hex("wrong"),
                )],
            },
        ))
        .await
        .expect_err("wrong envd token should fail");
    assert_eq!(invalid.code(), Code::Unauthenticated);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_rejects_traffic_token_for_envd() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_INTERNAL_TOKEN",
        Some(std::ffi::OsStr::new("ecw-route-test-secret")),
    )]) {
        return Ok(());
    }

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.44").await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.90.0.44", 44).await?;
    let traffic_token = ecw_test_token(sandbox_id, EcwTestTokenKind::Traffic);

    // The traffic token is handed to consumers of exposed service ports. It
    // must not authorize the envd route, which grants guest file and process
    // control; only the envd token or the owning org's API key may.
    let rejected = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxTrafficToken,
                    sha256_hex(&traffic_token),
                )],
            },
        ))
        .await
        .expect_err("a valid traffic token must not authorize the envd route");
    assert_eq!(rejected.code(), Code::Unauthenticated);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_allows_service_with_traffic_token() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("ecw-route-test-secret")),
        ),
    ]) {
        return Ok(());
    }

    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let activation = std::sync::Arc::new(UnavailableIngressActivation(
        std::sync::atomic::AtomicUsize::new(0),
    ));
    fixture.service.ingress_activation = Some(activation.clone());
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_data_plane_worker_node(&fixture.db.pool, node_id, "10.0.0.42").await?;
    let node_api = sim_worker_node_api(node_id).await?;
    insert_data_plane_direct_node_endpoint(&fixture.db.pool, node_id, node_api.endpoint()).await?;
    seed_data_plane_sandbox(&fixture.db.pool, sandbox_id, node_id, false).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "10.90.0.42", 17).await?;
    let token = ecw_test_token(sandbox_id, EcwTestTokenKind::Traffic);

    let ingress_route = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 8080,
                route_kind: SandboxServiceRouteKind::ServicePort as i32,
                transport: SandboxServiceRouteTransport::ServicePortIngress as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxTrafficToken,
                    sha256_hex(&token),
                )],
            },
        ))
        .await?
        .into_inner();

    assert_eq!(ingress_route.sandbox_id, sandbox_id.to_string());
    assert_eq!(ingress_route.port, 8080);
    assert_eq!(ingress_route.route_generation, 17);
    assert!(ingress_route.space_api_route_token.is_none());
    let ingress_claims = verify_proto_route_token(
        ingress_route
            .service_port_ingress_token
            .as_ref()
            .expect("service port ingress route token minted"),
    )?;
    assert_eq!(
        ingress_claims.purpose,
        SpaceApiRoutePurpose::ServicePortIngress
    );
    assert_eq!(ingress_claims.route_identity.route_generation().get(), 17);
    assert_eq!(
        ingress_claims.route_identity.execution_generation(),
        ExecutionGeneration::new(17).unwrap()
    );
    assert_eq!(
        ingress_claims.service_port,
        Some(GuestPort::try_from_u16(8080)?)
    );
    let ingress_wait_ready_claims =
        decode_unverified_space_api_route_ed25519_claims(&SpaceApiRouteEd25519Token::parse(
            node_api
                .state()
                .last_wait_ready_route_token()
                .await
                .expect("ingress route must preserve the command-ready probe"),
        )?)?;
    assert_eq!(
        ingress_wait_ready_claims.purpose,
        SpaceApiRoutePurpose::SpaceApiBridge
    );
    assert_eq!(ingress_wait_ready_claims.service_port, None);
    let command_ready_pending = pplx_space_sandbox_store::direct::route_reads::service_route_row(
        &fixture.db.pool,
        sandbox_id,
    )
    .await?
    .expect("sandbox row")
    .command_ready_pending;
    assert!(!command_ready_pending);
    let exposure =
        pplx_space_sandbox_store::port_exposures::get_tcp(&fixture.db.pool, sandbox_id, 8080)
            .await?;
    assert_eq!(exposure.map(|exposure| exposure.guest_port), None);

    let direct = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 8080,
                route_kind: SandboxServiceRouteKind::ServicePort as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxTrafficToken,
                    sha256_hex(&token),
                )],
            },
        ))
        .await
        .expect_err("direct public service routing is retired");
    assert_eq!(direct.code(), Code::InvalidArgument);

    let invalid = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 8080,
                route_kind: SandboxServiceRouteKind::ServicePort as i32,
                transport: SandboxServiceRouteTransport::ServicePortIngress as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxTrafficToken,
                    sha256_hex("wrong"),
                )],
            },
        ))
        .await
        .expect_err("wrong traffic token should fail");
    assert_eq!(invalid.code(), Code::PermissionDenied);

    assert_eq!(
        activation.0.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "healthy ingress must serve while the activation owner is unavailable"
    );
    suspend_sandbox(&fixture.db.pool, sandbox_id).await?;
    for (proof, expected, calls) in [
        (
            sha256_hex("invalid-traffic-token"),
            Code::PermissionDenied,
            0,
        ),
        (sha256_hex(&token), Code::Unavailable, 1),
    ] {
        let error = fixture
            .service
            .unstable_resolve_sandbox_service_route(Request::new(
                UnstableResolveSandboxServiceRouteRequest {
                    sandbox_id: sandbox_id.to_string(),
                    port: 8080,
                    route_kind: SandboxServiceRouteKind::ServicePort as i32,
                    transport: SandboxServiceRouteTransport::ServicePortIngress as i32,
                    credential_proofs: vec![route_credential_proof(
                        SandboxServiceRouteCredentialKind::SandboxTrafficToken,
                        proof,
                    )],
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected);
        assert_eq!(
            activation.0.load(std::sync::atomic::Ordering::SeqCst),
            calls
        );
    }
    Ok(())
}

fn route_credential_proof(
    kind: SandboxServiceRouteCredentialKind,
    sha256: String,
) -> SandboxServiceRouteCredentialProof {
    SandboxServiceRouteCredentialProof {
        kind: kind as i32,
        sha256,
    }
}

/// Registers `node_id`'s `nodes` row in `state`, without a heartbeat: a
/// Kubernetes node as the node sync registers it (with its `node_k8s` row),
/// any other through the registry.
async fn seed_node(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    address: Option<&str>,
    role: SpaceNodeRole,
    managed_by: SubstrateKind,
    state: &str,
) -> TestResult {
    if managed_by == SubstrateKind::Kubernetes {
        if !register_k8s_node(
            &mut *pool.acquire().await?,
            K8sNodeRegistration {
                node_id,
                name: &node_id.to_string(),
                uid: &format!("uid-{node_id}"),
                role,
                address,
                state,
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?
        {
            return Err(format!("node {node_id} did not register").into());
        }
        return Ok(());
    }
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address,
            role,
            managed_by,
            state: Some(state),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

pub(crate) async fn insert_data_plane_worker_node(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    address: &str,
) -> TestResult {
    seed_node(
        pool,
        node_id,
        Some(address),
        SpaceNodeRole::Worker,
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    Ok(())
}

async fn insert_data_plane_direct_node_endpoint(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    endpoint: &str,
) -> Result<(), sqlx::Error> {
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: endpoint,
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    Ok(())
}

async fn insert_data_plane_k8s_worker_node_without_address(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    k8s_node_name: &str,
) -> TestResult {
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: k8s_node_name,
            uid: "missing-backend-test-uid",
            role: SpaceNodeRole::Worker,
            address: None,
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(())
}

pub(crate) async fn insert_data_plane_active_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    seed_data_plane_sandbox(pool, sandbox_id, node_id, true).await
}

/// A Kubernetes sandbox the seeded user created that started on `node_id`,
/// with `command_ready_pending` set unless `command_ready`.
async fn seed_data_plane_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    command_ready: bool,
) -> TestResult {
    seed_started_sandbox(
        pool,
        sandbox_id,
        seeded_owner(),
        "base",
        node_id,
        command_ready,
    )
    .await
}

/// Record started `sandbox_id`'s active execution at `generation`, running
/// at `pod_ip`, as an activation records it: the generation's `creating`
/// claim, the attempt that claims it and publishes its route, the pod's UID
/// and IP, and the attempt's completion.
pub(crate) async fn insert_active_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    pod_ip: &str,
    generation: i64,
) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{activation_fence, claim, materialize};
    let pod_name = format!("sandbox-pod-{}-{generation}", sandbox_id.as_uuid().simple());
    claim::insert_creating_claim(pool, sandbox_id, generation, &pod_name, "space")
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} already has an active execution"))?;
    let attempt = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    activation_fence::claim_attempt_initializing_route(
        &mut *pool.acquire().await?,
        sandbox_id,
        generation,
        attempt,
        "started",
        300,
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}'s claim refused the activation"))?;
    if !materialize::record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some(&format!("pod-uid-{generation}")),
        Some(pod_ip),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}'s execution refused its pod").into());
    }
    if activation_fence::complete_attempt(pool, sandbox_id, generation, attempt).await? != 1 {
        return Err(format!("sandbox {sandbox_id}'s activation did not complete").into());
    }
    Ok(())
}

async fn insert_e2b_api_key(pool: &sqlx::PgPool, key_hash: &str) -> Result<(), sqlx::Error> {
    pplx_space_accounts_store::api_keys::create_api_key(
        pool,
        pplx_space_accounts_store::CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id: OrgId::from_uuid(SEEDED_ORG_ID),
            name: "ecw test key",
            key_hash,
            created_by: UserId::from_uuid(SEEDED_USER_ID),
            allowed_surfaces: &[pplx_space_accounts_store::ApiSurface::Ecw],
        },
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum EcwTestTokenKind {
    Envd,
    Traffic,
}

impl EcwTestTokenKind {
    const fn credential_kind(self) -> EcwCredentialKind {
        match self {
            Self::Envd => EcwCredentialKind::Envd,
            Self::Traffic => EcwCredentialKind::Traffic,
        }
    }
}

fn ecw_test_token(sandbox_id: SandboxId, kind: EcwTestTokenKind) -> String {
    test_ecw_credential_keyring()
        .mint(
            sandbox_id,
            EcwCredentialEpoch::new(1).expect("test credential epoch is valid"),
            kind.credential_kind(),
        )
        .expect("test ECW credential mints")
        .expect("test keyring has a current key")
        .secret()
        .to_string()
}

fn sha256_hex(value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) async fn insert_data_plane_session(
    pool: &sqlx::PgPool,
    session_id: &str,
    sandbox_id: SandboxId,
) -> TestResult {
    seed_data_plane_session(pool, session_id, sandbox_id, SessionSeed::open("terminal")).await
}

/// What a seeded session is created with; the rest is what the public API
/// creates a session with.
struct SessionSeed<'a> {
    kind: &'a str,
    state: &'a str,
    token_hash: &'a str,
    token_ttl: time::Duration,
    scopes: &'a [String],
    target_port: Option<i32>,
    target_protocol: Option<&'a str>,
}

impl SessionSeed<'_> {
    /// An `open` session of `kind`, with an attach token no test presents.
    fn open(kind: &str) -> SessionSeed<'_> {
        SessionSeed {
            kind,
            state: "open",
            token_hash: "seeded-attach-token-hash",
            token_ttl: time::Duration::hours(1),
            scopes: &[],
            target_port: None,
            target_protocol: None,
        }
    }
}

/// Create session `session_id` of `sandbox_id` in the seeded organization,
/// as the public API inserts one.
async fn seed_data_plane_session(
    pool: &sqlx::PgPool,
    session_id: &str,
    sandbox_id: SandboxId,
    seed: SessionSeed<'_>,
) -> TestResult {
    let now = time::OffsetDateTime::now_utc();
    pplx_space_data_plane_session_store::insert_session(
        pool,
        &pplx_space_data_plane_session_store::NewSession {
            session_id,
            org_id: OrgId::from_uuid(SEEDED_ORG_ID),
            actor_user_id: None,
            sandbox_id,
            kind: seed.kind,
            state: seed.state,
            scopes: seed.scopes,
            token_hash: seed.token_hash,
            token_expires_at: now + seed.token_ttl,
            attach_deadline_at: now + seed.token_ttl,
            target_port: seed.target_port,
            target_protocol: seed.target_protocol,
            target_path: None,
            adapter_state: &serde_json::json!({}),
            expires_at: now + time::Duration::days(1),
        },
    )
    .await?;
    Ok(())
}

/// Revoke session `session_id` of `sandbox_id` for `reason`, as space-api's
/// `revoke_session` does: under the session's row lock, advancing the
/// session's and the organization's revocation epochs only on its first
/// revocation.
pub(crate) async fn revoke_data_plane_session(
    pool: &sqlx::PgPool,
    session_id: &str,
    sandbox_id: SandboxId,
    reason: &str,
) -> TestResult {
    let org_id = OrgId::from_uuid(SEEDED_ORG_ID);
    let mut tx = pool.begin().await?;
    let prior = pplx_space_data_plane_session_store::lock_live_revocation_status(
        &mut *tx, org_id, sandbox_id, session_id,
    )
    .await?
    .ok_or_else(|| format!("session {session_id} is not live"))?;
    let first = prior != "revoked";
    pplx_space_data_plane_session_store::revoke_live_session(
        &mut *tx, org_id, sandbox_id, session_id, reason, first,
    )
    .await?
    .ok_or_else(|| format!("session {session_id} did not take the revocation"))?;
    if first {
        pplx_space_data_plane_session_store::advance_org_revocation_epoch(&mut *tx, org_id).await?;
    }
    tx.commit().await?;
    Ok(())
}

// ── Sandbox rows, through the verbs that write them ──────────────────────

/// The seeded organization's seeded user.
fn seeded_owner() -> (UserId, OrgId) {
    (
        UserId::from_uuid(SEEDED_USER_ID),
        OrgId::from_uuid(SEEDED_ORG_ID),
    )
}

/// Insert `sandbox_id` as a cold create does: `creating` and unplaced, of
/// `template`, owned by `owner`'s user in its organization.
async fn create_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    (user_id, org_id): (UserId, OrgId),
    managed_by: &str,
    template: &str,
    network_policy_override: Option<&serde_json::Value>,
) -> TestResult {
    pplx_space_sandbox_store::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id,
            org_id,
            managed_by,
            template,
            content_hash: "sha256:seeded",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
            network_policy_override_json: network_policy_override,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(())
}

/// Finish created `sandbox_id`'s create on `node_id`, as a Kubernetes create
/// does: its pod's node becomes its active and target node, then the create
/// lands `started`, leaving `command_ready_pending` set unless
/// `command_ready`.
async fn start_created_sandbox_on(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    command_ready: bool,
) -> TestResult {
    move_sandbox_to(pool, sandbox_id, node_id).await?;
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

/// A Kubernetes sandbox of `template` that `owner` created and that started
/// on `node_id`.
async fn seed_started_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    owner: (UserId, OrgId),
    template: &str,
    node_id: NodeId,
    command_ready: bool,
) -> TestResult {
    create_sandbox(pool, sandbox_id, owner, "k8s", template, None).await?;
    start_created_sandbox_on(pool, sandbox_id, node_id, command_ready).await
}

/// Record `sandbox_id`'s pod on `node_id`, as pod placement does: `on_node`
/// there, as its active and target node.
async fn move_sandbox_to(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    pplx_space_sandbox_store::wake::record_pod_node_placement(
        &mut *pool.acquire().await?,
        sandbox_id,
        node_id,
    )
    .await?;
    Ok(())
}

/// Leave started `sandbox_id` active on `active` with `target` as its target
/// node: a pod recorded on `target`, then a wake stamped onto `active`.
async fn target_sandbox_at(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    active: NodeId,
    target: NodeId,
) -> TestResult {
    move_sandbox_to(pool, sandbox_id, target).await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_pooled_post_wake(
        pool,
        sandbox_id,
        Some(active),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the wake stamp was refused").into());
    }
    Ok(())
}

/// Finalize `sandbox_id` suspended as a node's suspended report does:
/// unplaced, its active execution retired, its last node kept as its target.
async fn suspend_sandbox(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult {
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(
        &mut *pool.acquire().await?,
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
    if finalized.is_empty() {
        return Err(format!("sandbox {sandbox_id} was not finalized suspended").into());
    }
    Ok(())
}

/// Start suspended or stopped `sandbox_id` on `node_id`: its pod recorded
/// there, then the start's `started` stamp.
async fn restart_sandbox_on(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    move_sandbox_to(pool, sandbox_id, node_id).await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Start(
            pplx_space_sandbox_store::action_stamp::StartSubstrate::LeavesSuspended,
        ),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the start stamp was refused").into());
    }
    Ok(())
}

// ── Immutable suspend-snapshot invariants ──────────────────────────────

/// Insert a minimal `sandboxes` row so the suspend-snapshot RPCs can
/// satisfy their FK lookups. Returns the sandbox UUID for reuse.
/// A sandbox placed on a worker node registered at [`TEST_WORKER_IP`].
async fn seed_sandbox(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    // Still `creating`, as a create leaves it once the node it landed on is
    // recorded and before the create finishes.
    create_sandbox(pool, sandbox_id, seeded_owner(), "space", "base", None).await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id).await?;
    Ok(sandbox_id)
}

/// A sandbox with no node placement.
async fn seed_unplaced_sandbox(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    create_sandbox(pool, sandbox_id, seeded_owner(), "space", "base", None).await?;
    Ok(sandbox_id)
}

/// The address `insert_ready_worker_node` registers nodes at.
pub(crate) const TEST_WORKER_IP: std::net::IpAddr =
    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);

/// A request that arrived over TCP from `node_ip`.
pub(crate) fn request_from_node<T>(message: T, node_ip: std::net::IpAddr) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from((node_ip, 49000))),
        });
    request
}

/// A node-scoped request from `node_ip`: the TCP origin plus the narrow
/// authority every TokenReview identity carries.
fn node_scoped_request<T>(message: T, node_ip: std::net::Ipv4Addr) -> Request<T> {
    let mut request = request_from_node(message, std::net::IpAddr::V4(node_ip));
    request
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    request
}

/// Registers an org-specific template owned by `owner` with one release that
/// is tagged `latest` and has a storage location. Returns the release id and
/// its hash.
async fn seed_private_release(
    fixture: &ClusterFixture,
    template: &str,
    owner: Uuid,
) -> TestResult<(Uuid, String)> {
    let pool = &fixture.db.pool;
    let hash = format!("sha256:{}", "b".repeat(64));
    register_template_with_org(&fixture.service, template, Some(OrgId::from_uuid(owner))).await?;
    pplx_space_template_store::templates::update_visibility(
        pool,
        template,
        pplx_space_template_model::TemplateVisibility::OrgSpecific,
        None,
    )
    .await?;
    let release_id = seed_owned_release(pool, template, &hash, owner, "latest").await?;
    Ok((release_id, hash))
}

/// Records release `hash` of `template` for `owner`, tagged `tag`, with one
/// storage location `owner` owns. Returns the release id.
async fn seed_owned_release(
    pool: &sqlx::PgPool,
    template: &str,
    hash: &str,
    owner: Uuid,
    tag: &str,
) -> TestResult<Uuid> {
    let owner = OrgId::from_uuid(owner);
    let release_id = pplx_space_template_release_store::registration::insert_release(
        &mut *pool.acquire().await?,
        template,
        "fc",
        hash,
        Some(owner),
        None,
    )
    .await?
    .expect("the template exists")
    .id;
    if !pplx_space_template_store::release_tags::insert_if_absent(
        pool,
        release_id,
        template,
        &pplx_space_template_model::TemplateTag::parse(tag)?,
    )
    .await?
    {
        return Err(format!("{template} already has tag {tag}").into());
    }
    pplx_space_template_release_store::registration::insert_storage_location(
        pool,
        release_id,
        Some(owner),
        "s3://private/rootfs?region=us-east-2",
    )
    .await?
    .expect("the release exists");
    Ok(release_id)
}

/// Registers a ready Kubernetes-managed node of `role` at `address`.
async fn insert_k8s_node(
    pool: &sqlx::PgPool,
    address: std::net::Ipv4Addr,
    role: &str,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    seed_node(
        pool,
        NodeId::from_uuid(id),
        Some(&address.to_string()),
        SpaceNodeRole::parse(role)?,
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    Ok(id)
}

/// Create or update the operator's 2 vCPU, 4 GiB pool config of
/// `template_release_id`, wanting `target_ready_slots`, enabled or not.
/// Returns the config id.
async fn upsert_pool_config(
    pool: &sqlx::PgPool,
    template_release_id: Uuid,
    target_ready_slots: i32,
    enabled: bool,
) -> TestResult<Uuid> {
    Ok(
        pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
            &mut *pool.acquire().await?,
            template_release_id,
            &pplx_space_cluster_pool::ManualPoolConfigSpec {
                vcpu: 2,
                memory_mib: 4096,
                disk_mib: None,
                reset_disk_to_template_default: false,
                target_ready_slots,
                refill_per_tick: 1,
                max_warming_slots: 1,
                namespace: "space",
                enabled,
                encryptable: false,
            },
        )
        .await?,
    )
}

/// Whether a node at `node_ip` can resolve `template`'s `latest` release. All
/// three node-facing reads are issued and must agree; `NotFound` and an empty
/// listing read as not visible, any other error fails the test.
async fn release_visible_from(
    fixture: &ClusterFixture,
    template: &str,
    hash: &str,
    node_ip: std::net::Ipv4Addr,
    caller_org_id: Option<Uuid>,
) -> TestResult<bool> {
    fn visible(
        result: Result<tonic::Response<FindTemplateReleaseResponse>, tonic::Status>,
    ) -> TestResult<bool> {
        match result {
            Ok(_) => Ok(true),
            Err(status) if status.code() == Code::NotFound => Ok(false),
            Err(status) => Err(status.into()),
        }
    }
    let caller_org_id = caller_org_id.map(|org| org.to_string());
    let by_tag = visible(
        fixture
            .service
            .find_template_release(node_scoped_request(
                FindTemplateReleaseRequest {
                    environment: None,
                    generic_only: false,
                    caller_org_id: caller_org_id.clone(),
                    template_name: template.to_string(),
                    runtime: "firecracker".to_string(),
                    tag: "latest".to_string(),
                },
                node_ip,
            ))
            .await,
    )?;
    let by_hash = visible(
        fixture
            .service
            .find_template_release_by_hash(node_scoped_request(
                FindTemplateReleaseByHashRequest {
                    environment: None,
                    generic_only: false,
                    caller_org_id,
                    template_name: template.to_string(),
                    hash: hash.to_string(),
                },
                node_ip,
            ))
            .await,
    )?;
    let listed = !fixture
        .service
        .list_latest_template_releases(node_scoped_request(
            ListLatestTemplateReleasesRequest {
                environment: None,
                template_name: template.to_string(),
                runtime: "firecracker".to_string(),
                limit: 5,
            },
            node_ip,
        ))
        .await?
        .into_inner()
        .entries
        .is_empty();
    assert_eq!(
        by_tag, by_hash,
        "tag and hash lookups must agree for {template}"
    );
    assert_eq!(
        by_tag, listed,
        "ListLatest must agree with the lookups for {template}"
    );
    Ok(by_tag)
}

/// Node-scoped callers (every TokenReview identity, and the static token once
/// TokenReview is configured) do not see an org-specific release the control
/// plane has not tied to their node, whether they are a registered worker or
/// an address that is not a node at all, and asserting the owner's
/// `caller_org_id` grants nothing. Generic templates stay resolvable, and a
/// caller without the auth extension keeps the control-plane view.
#[tokio::test(flavor = "current_thread")]
async fn node_scoped_lookups_hide_unplaced_private_releases() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let (_, hash) = seed_private_release(&fixture, "private-base", owner).await?;
    register_template(&fixture.service, "code-runtime").await?;
    let generic_hash = format!("sha256:{}", "c".repeat(64));
    register_release(
        &fixture.service,
        &generic_hash,
        &[&generic_hash, "latest"],
        &["s3://bucket/templates/code-runtime/generic?region=us-east-1"],
    )
    .await?;
    let worker_ip = std::net::Ipv4Addr::new(10, 0, 0, 30);
    insert_k8s_node(&fixture.db.pool, worker_ip, "worker").await?;
    let unregistered_ip = std::net::Ipv4Addr::new(10, 0, 0, 99);

    for node_ip in [worker_ip, unregistered_ip] {
        for caller_org_id in [None, Some(owner)] {
            assert!(
                !release_visible_from(&fixture, "private-base", &hash, node_ip, caller_org_id)
                    .await?,
                "{node_ip} must not see an unplaced private release (asserted org {caller_org_id:?})"
            );
        }
        assert!(
            release_visible_from(&fixture, "code-runtime", &generic_hash, node_ip, None).await?,
            "{node_ip} must still resolve generic templates"
        );
    }
    fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "private-base".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?;
    Ok(())
}

/// A sandbox of the template placed on a node, by active or target
/// placement, lets that node and only that node resolve the release.
#[tokio::test(flavor = "current_thread")]
async fn placed_sandbox_unlocks_private_release_for_its_node_only() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let (release_id, hash) = seed_private_release(&fixture, "private-base", owner).await?;
    let worker_a_ip = std::net::Ipv4Addr::new(10, 0, 0, 30);
    let worker_b_ip = std::net::Ipv4Addr::new(10, 0, 0, 31);
    let worker_a = NodeId::from_uuid(insert_k8s_node(pool, worker_a_ip, "worker").await?);
    let worker_b = NodeId::from_uuid(insert_k8s_node(pool, worker_b_ip, "worker").await?);

    let sandbox_id = SandboxId::new();
    seed_started_sandbox(
        pool,
        sandbox_id,
        (UserId::from_uuid(SEEDED_USER_ID), OrgId::from_uuid(owner)),
        "private-base",
        worker_a,
        false,
    )
    .await?;
    assert!(release_visible_from(&fixture, "private-base", &hash, worker_a_ip, None).await?);
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_b_ip, None).await?);
    let found = fixture
        .service
        .find_template_release(node_scoped_request(
            FindTemplateReleaseRequest {
                environment: None,
                generic_only: false,
                caller_org_id: None,
                template_name: "private-base".to_string(),
                runtime: "firecracker".to_string(),
                tag: "latest".to_string(),
            },
            worker_a_ip,
        ))
        .await?
        .into_inner();
    assert_eq!(
        found.release.expect("placed release").id,
        release_id.to_string()
    );
    assert_eq!(found.authorized_org_id, None);

    // A pending migration is a target placement; the destination may pull
    // before it becomes active, and the source keeps access while it still
    // hosts the sandbox.
    target_sandbox_at(pool, sandbox_id, worker_a, worker_b).await?;
    assert!(release_visible_from(&fixture, "private-base", &hash, worker_a_ip, None).await?);
    assert!(release_visible_from(&fixture, "private-base", &hash, worker_b_ip, None).await?);
    move_sandbox_to(pool, sandbox_id, worker_b).await?;
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_a_ip, None).await?);
    Ok(())
}

/// A node reads a sandbox's suspend snapshot location, exact artifact backup
/// location and organization snapshot storage only while the sandbox is
/// placed on it: active there, or as the target of a pending migration or
/// restore. Another node reads `NotFound`, and a request with no remote
/// address is refused. A former host can still ask whether an identity it
/// holds is backed up, and learns only that.
#[tokio::test(flavor = "current_thread")]
async fn placed_sandbox_locations_resolve_for_its_node_only() -> TestResult {
    use crate::proto::{
        BackupReadinessQuery, LocalArtifactBackupIdentity, backup_readiness_query::Artifact,
    };
    use prost::Message as _;
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let worker_a_ip = std::net::Ipv4Addr::new(10, 0, 0, 40);
    let worker_b_ip = std::net::Ipv4Addr::new(10, 0, 0, 41);
    let worker_a = NodeId::from_uuid(insert_k8s_node(pool, worker_a_ip, "worker").await?);
    let worker_b = NodeId::from_uuid(insert_k8s_node(pool, worker_b_ip, "worker").await?);

    let sandbox_id = SandboxId::new();
    seed_started_sandbox(pool, sandbox_id, seeded_owner(), "base", worker_a, false).await?;
    pplx_space_accounts_store::organizations::update_organization(
        pool,
        OrgId::from_uuid(SEEDED_ORG_ID),
        pplx_space_accounts_store::organizations::OrganizationPatch {
            name: None,
            slug: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
            snapshot_base_object_storage_uri: Some(Some("s3://org-snapshots/base".to_string())),
            byok_enabled: None,
        },
    )
    .await?
    .expect("seeded organization");

    // The hosting node registers a ready suspend snapshot and a ready backup
    // of a stopped rootfs, the two artifacts a restore looks up.
    let suspend_attempt = SnapshotId::new();
    let suspend_artifact = LocalArtifactId::new();
    begin_artifact_backup_from_node(
        &fixture.service,
        std::net::IpAddr::V4(worker_a_ip),
        sandbox_id,
        suspend_artifact,
        suspend_attempt,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_ready_from_node(&fixture.service, worker_a_ip, suspend_attempt).await?;
    let disk_artifact = LocalArtifactId::new();
    let disk_attempt = SnapshotId::new();
    begin_artifact_backup_from_node(
        &fixture.service,
        std::net::IpAddr::V4(worker_a_ip),
        sandbox_id,
        disk_artifact,
        disk_attempt,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;
    finalize_ready_from_node(&fixture.service, worker_a_ip, disk_attempt).await?;
    // Finalizing the suspend snapshot projects the sandbox as suspended and
    // releases its active placement. Start it again on the hosting node so
    // the placement under test is the one written below, not that
    // projection.
    restart_sandbox_on(pool, sandbox_id, worker_a).await?;

    let reads = |node_ip: Option<std::net::Ipv4Addr>| {
        let service = &fixture.service;
        async move {
            let suspend = service
                .get_suspend_snapshot_location(maybe_from_node(
                    GetSuspendSnapshotLocationRequest {
                        sandbox_id: sandbox_id.to_string(),
                    },
                    node_ip,
                ))
                .await
                .map(|response| response.into_inner().snapshot_id);
            let backup = service
                .get_artifact_backup_location(maybe_from_node(
                    GetArtifactBackupLocationRequest {
                        sandbox_id: sandbox_id.to_string(),
                        local_artifact_id: disk_artifact.to_string(),
                        artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32,
                        readiness: None,
                    },
                    node_ip,
                ))
                .await
                .map(|response| {
                    let response = response.into_inner();
                    assert_eq!(
                        response.ready, None,
                        "a location reply is not a readiness reply"
                    );
                    response.backup_attempt_id
                });
            let storage = service
                .get_sandbox_snapshot_storage_uri(maybe_from_node(
                    GetSandboxSnapshotStorageUriRequest {
                        sandbox_id: sandbox_id.to_string(),
                    },
                    node_ip,
                ))
                .await
                .map(|response| response.into_inner().storage_uri);
            (suspend, backup, storage)
        }
    };
    /// The suspend snapshot id, the backup attempt id and the organization
    /// storage URI, as one node read them.
    type LocationReads = (
        Result<String, tonic::Status>,
        Result<String, tonic::Status>,
        Result<Option<String>, tonic::Status>,
    );
    let codes = |results: &LocationReads| {
        [
            results.0.as_ref().err().map(tonic::Status::code),
            results.1.as_ref().err().map(tonic::Status::code),
            results.2.as_ref().err().map(tonic::Status::code),
        ]
    };

    let (suspend, backup, storage) = reads(Some(worker_a_ip)).await;
    assert_eq!(suspend?, suspend_attempt.to_string());
    assert_eq!(backup?, disk_attempt.to_string());
    assert_eq!(storage?.as_deref(), Some("s3://org-snapshots/base"));
    assert_eq!(
        codes(&reads(Some(worker_b_ip)).await),
        [Some(tonic::Code::NotFound); 3]
    );
    assert_eq!(
        codes(&reads(None).await),
        [Some(tonic::Code::PermissionDenied); 3]
    );

    // A pending migration or restore is a target placement: the destination
    // reads before it becomes active, and the source keeps access while it
    // still hosts the sandbox.
    target_sandbox_at(pool, sandbox_id, worker_a, worker_b).await?;
    assert_eq!(codes(&reads(Some(worker_a_ip)).await), [None; 3]);
    assert_eq!(codes(&reads(Some(worker_b_ip)).await), [None; 3]);
    move_sandbox_to(pool, sandbox_id, worker_b).await?;
    assert_eq!(
        codes(&reads(Some(worker_a_ip)).await),
        [Some(tonic::Code::NotFound); 3]
    );

    // The former host still needs to evict its retained cache. Exact backup
    // proofs remain available after relocation without reopening URI reads.
    let exact = |id: LocalArtifactId, kind| {
        Artifact::LocalArtifact(LocalArtifactBackupIdentity {
            local_artifact_id: id.to_string(),
            artifact_kind: kind,
        })
    };
    let full = pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32;
    let disk = pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32;
    let readiness =
        |sandbox: SandboxId, artifact: Option<Artifact>| GetArtifactBackupLocationRequest {
            sandbox_id: sandbox.to_string(),
            readiness: Some(BackupReadinessQuery { artifact }),
            ..Default::default()
        };
    let check = |sandbox: SandboxId, artifact: Artifact, node_ip| {
        let service = &fixture.service;
        let request = readiness(sandbox, Some(artifact));
        async move {
            let response = service
                .get_artifact_backup_location(maybe_from_node(request, node_ip))
                .await?
                .into_inner();
            // A readiness reply carries no identity, location or digests,
            // whatever its answer.
            assert_eq!(
                response,
                GetArtifactBackupLocationResponse {
                    ready: response.ready,
                    ..Default::default()
                }
            );
            Ok::<_, tonic::Status>(response.ready.expect("a readiness reply sets ready"))
        }
    };
    for artifact in [
        exact(suspend_artifact, full),
        exact(disk_artifact, disk),
        Artifact::LatestReadySuspendSnapshotId(suspend_attempt.to_string()),
    ] {
        assert!(check(sandbox_id, artifact.clone(), Some(worker_a_ip)).await?);
        assert!(!check(SandboxId::new(), artifact.clone(), Some(worker_a_ip)).await?);
        for remote in [None, Some(std::net::Ipv4Addr::new(10, 0, 0, 42))] {
            assert_eq!(
                check(sandbox_id, artifact.clone(), remote)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied,
            );
        }
    }
    for artifact in [
        exact(LocalArtifactId::new(), full),
        exact(suspend_artifact, disk),
        exact(disk_artifact, full),
        Artifact::LatestReadySuspendSnapshotId(disk_attempt.to_string()),
        Artifact::LatestReadySuspendSnapshotId(SnapshotId::new().to_string()),
    ] {
        assert!(!check(sandbox_id, artifact, Some(worker_a_ip)).await?);
    }
    // A readiness query names its identity only inside `readiness`; mixing it
    // with the location fields is refused, as are empty or invalid identities.
    let mixed_id = GetArtifactBackupLocationRequest {
        local_artifact_id: disk_artifact.to_string(),
        ..readiness(sandbox_id, Some(exact(disk_artifact, disk)))
    };
    let mixed_kind = GetArtifactBackupLocationRequest {
        artifact_kind: disk,
        ..readiness(sandbox_id, Some(exact(disk_artifact, disk)))
    };
    for request in [
        mixed_id,
        mixed_kind,
        readiness(sandbox_id, None),
        readiness(sandbox_id, Some(exact(suspend_artifact, 0))),
        readiness(
            sandbox_id,
            Some(Artifact::LatestReadySuspendSnapshotId(
                "invalid".to_string(),
            )),
        ),
        readiness(sandbox_id, Some(Artifact::DurablyRestorable(false))),
        readiness(
            sandbox_id,
            Some(Artifact::LocalArtifact(LocalArtifactBackupIdentity {
                local_artifact_id: "invalid".to_string(),
                artifact_kind: full,
            })),
        ),
    ] {
        let status = fixture
            .service
            .get_artifact_backup_location(maybe_from_node(request, Some(worker_a_ip)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    // Rolling upgrade: a server that predates `readiness` decodes only
    // fields 1-3. A location request keeps identical bytes, and a readiness
    // query reaches it with an empty artifact id, which its location path
    // (the validation kept here) rejects before any lookup.
    let location = GetArtifactBackupLocationRequest {
        sandbox_id: sandbox_id.to_string(),
        local_artifact_id: disk_artifact.to_string(),
        artifact_kind: disk,
        readiness: None,
    };
    assert_eq!(
        location.encode_to_vec(),
        LocationOnlyRequest {
            sandbox_id: location.sandbox_id.clone(),
            local_artifact_id: location.local_artifact_id.clone(),
            artifact_kind: disk,
        }
        .encode_to_vec()
    );
    for artifact in [
        exact(disk_artifact, disk),
        Artifact::LatestReadySuspendSnapshotId(suspend_attempt.to_string()),
    ] {
        let wire = readiness(sandbox_id, Some(artifact)).encode_to_vec();
        let seen_by_old_server = LocationOnlyRequest::decode(wire.as_slice())?;
        assert_eq!(
            seen_by_old_server,
            LocationOnlyRequest {
                sandbox_id: sandbox_id.to_string(),
                ..Default::default()
            }
        );
        let request = GetArtifactBackupLocationRequest::decode(
            seen_by_old_server.encode_to_vec().as_slice(),
        )?;
        let status = fixture
            .service
            .get_artifact_backup_location(maybe_from_node(request, Some(worker_a_ip)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    // An unpinned cache's proof must reject an older ready attempt, while an
    // immutable pinned artifact can still use that same durable backup.
    let newer_attempt = SnapshotId::new();
    let newer_artifact = LocalArtifactId::new();
    begin_artifact_backup_from_node(
        &fixture.service,
        std::net::IpAddr::V4(worker_b_ip),
        sandbox_id,
        newer_artifact,
        newer_attempt,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_ready_from_node(&fixture.service, worker_b_ip, newer_attempt).await?;
    assert!(
        !check(
            sandbox_id,
            Artifact::LatestReadySuspendSnapshotId(suspend_attempt.to_string()),
            Some(worker_a_ip)
        )
        .await?
    );
    assert!(check(sandbox_id, exact(suspend_artifact, full), Some(worker_a_ip)).await?);
    assert!(
        check(
            sandbox_id,
            Artifact::LatestReadySuspendSnapshotId(newer_attempt.to_string()),
            Some(worker_a_ip)
        )
        .await?
    );
    // A former host may ask whether the relocated sandbox is durably
    // restorable: the suspend backup its new host finalized after the move
    // is fresher than the move, and no newer full attempt exists yet.
    let durable = Artifact::DurablyRestorable(true);
    assert!(check(sandbox_id, durable.clone(), Some(worker_a_ip)).await?);
    assert!(!check(SandboxId::new(), durable.clone(), Some(worker_a_ip)).await?);
    for remote in [None, Some(std::net::Ipv4Addr::new(10, 0, 0, 42))] {
        assert_eq!(
            check(sandbox_id, durable.clone(), remote)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied,
        );
    }
    // An attempt still uploading or that failed proves nothing, and neither
    // does the latest suspend attempt once retention claims it. The claim runs
    // first, while that attempt is still the newest suspend row.
    for state in ["deleting", "creating", "failed"] {
        let (artifact, attempt) = if state == "deleting" {
            // A fork's full backup, newer than the latest suspend attempt,
            // gives retention its keep-N floor without outranking that
            // attempt as the latest ready suspend backup.
            let fork_attempt = SnapshotId::new();
            begin_artifact_backup_from_node(
                &fixture.service,
                std::net::IpAddr::V4(worker_b_ip),
                sandbox_id,
                LocalArtifactId::new(),
                fork_attempt,
                pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
                pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Fork,
            )
            .await?;
            finalize_ready_from_node(&fixture.service, worker_b_ip, fork_attempt).await?;
            if !pplx_space_snapshot_store::retention::claim(
                &mut *pool.acquire().await?,
                newer_attempt,
            )
            .await?
            {
                return Err("retention could not claim the latest suspend attempt".into());
            }
            (newer_artifact, newer_attempt)
        } else {
            let (artifact, attempt) = (LocalArtifactId::new(), SnapshotId::new());
            begin_artifact_backup_from_node(
                &fixture.service,
                std::net::IpAddr::V4(worker_b_ip),
                sandbox_id,
                artifact,
                attempt,
                pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
                pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            )
            .await?;
            if state == "failed" {
                fixture
                    .service
                    .finalize_artifact_backup(request_from_node(
                        FinalizeArtifactBackupRequest {
                            backup_attempt_id: attempt.to_string(),
                            target_state: SuspendSnapshotTerminalState::Failed as i32,
                            bytes_uploaded: 0,
                            failure_reason: Some("synthetic upload failure".to_string()),
                            artifact_digests: Vec::new(),
                            suspend_uncommitted: false,
                        },
                        std::net::IpAddr::V4(worker_b_ip),
                    ))
                    .await?;
            }
            (artifact, attempt)
        };
        if snapshot_state(pool, attempt).await? != state {
            return Err(format!("attempt {attempt} is not {state}").into());
        }
        assert!(!check(sandbox_id, exact(artifact, full), Some(worker_a_ip)).await?);
        assert!(
            !check(
                sandbox_id,
                Artifact::LatestReadySuspendSnapshotId(attempt.to_string()),
                Some(worker_a_ip)
            )
            .await?
        );
    }
    // A location orphaned but still attached proves nothing, and doesn't hand
    // the latest-attempt proof back to an older attempt. Every writer that
    // orphans a location also detaches it in the same statement, so no
    // writer leaves one; both readiness reads still refuse it, and only this
    // step tests that.
    let (latest_artifact, latest) = (LocalArtifactId::new(), SnapshotId::new());
    begin_artifact_backup_from_node(
        &fixture.service,
        std::net::IpAddr::V4(worker_b_ip),
        sandbox_id,
        latest_artifact,
        latest,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_ready_from_node(&fixture.service, worker_b_ip, latest).await?;
    let latest_proof = Artifact::LatestReadySuspendSnapshotId(latest.to_string());
    if !check(sandbox_id, latest_proof.clone(), Some(worker_a_ip)).await? {
        return Err(format!("attempt {latest} is not the latest ready suspend attempt").into());
    }
    if !check(sandbox_id, exact(latest_artifact, full), Some(worker_a_ip)).await? {
        return Err(format!("artifact {latest_artifact} has no ready backup").into());
    }
    pplx_space_snapshot_test_fixtures::corrupt::orphan_attached_location(pool, latest).await?;
    assert!(!check(sandbox_id, exact(latest_artifact, full), Some(worker_a_ip)).await?);
    assert!(
        !check(
            sandbox_id,
            Artifact::LatestReadySuspendSnapshotId(suspend_attempt.to_string()),
            Some(worker_a_ip)
        )
        .await?
    );
    assert!(!check(sandbox_id, latest_proof, Some(worker_a_ip)).await?);
    Ok(())
}

/// `GetArtifactBackupLocationRequest` as decoded by a server that predates
/// its readiness query.
#[derive(Clone, PartialEq, prost::Message)]
struct LocationOnlyRequest {
    #[prost(string, tag = "1")]
    sandbox_id: String,
    #[prost(string, tag = "2")]
    local_artifact_id: String,
    #[prost(int32, tag = "3")]
    artifact_kind: i32,
}

/// A request from `node_ip` when given, otherwise one with no remote address.
fn maybe_from_node<T>(message: T, node_ip: Option<std::net::Ipv4Addr>) -> Request<T> {
    match node_ip {
        Some(node_ip) => request_from_node(message, std::net::IpAddr::V4(node_ip)),
        None => Request::new(message),
    }
}

/// Finalize `snapshot_id` as `ready` from the node at `node_ip`.
async fn finalize_ready_from_node(
    service: &ClusterApiService,
    node_ip: std::net::Ipv4Addr,
    snapshot_id: SnapshotId,
) -> Result<(), tonic::Status> {
    service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: snapshot_id.to_string(),
                target_state: SuspendSnapshotTerminalState::Ready as i32,
                bytes_uploaded: 4096,
                failure_reason: None,
                artifact_digests: Vec::new(),
                suspend_uncommitted: false,
            },
            std::net::IpAddr::V4(node_ip),
        ))
        .await
        .map(|_| ())
}

/// A pre-dispatch build grant lets registered builder nodes resolve the base
/// it names while it is fresh, with no `template_build_jobs` row at all: the
/// API writes the grant before `StartBuild`, and the builder that takes the
/// job may pull the base before the API learns which builder that was. Once
/// pinned to the accepting builder, the grant keeps covering that builder
/// alone well past the unpinned window, so a job queued behind long builds
/// still resolves its base when it runs, and a second build of the same
/// target accepted on another builder has a grant of its own, so both keep
/// access. Workers gain nothing from it, build history alone grants nothing,
/// stale grants of either phase have expired, and another organization's
/// grant does not cover this base.
#[tokio::test(flavor = "current_thread")]
async fn fresh_build_grant_unlocks_private_base_for_builders_only() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let stranger = Uuid::parse_str("00000000-0000-0000-0000-000000000002")?;
    let (_, hash) = seed_private_release(&fixture, "private-base", owner).await?;
    let builder_ip = std::net::Ipv4Addr::new(10, 0, 0, 40);
    let worker_ip = std::net::Ipv4Addr::new(10, 0, 0, 30);
    let builder = insert_k8s_node(pool, builder_ip, "builder").await?;
    insert_k8s_node(pool, worker_ip, "worker").await?;

    let child = pplx_space_template_model::TemplateName::parse("private-child")?;
    let base = pplx_space_template_model::TemplateName::parse("private-base")?;
    let grant = |org: Uuid| {
        pplx_space_template_store::build_base_grants::insert(
            pool,
            Uuid::now_v7(),
            &child,
            &base,
            OrgId::from_uuid(org),
        )
    };
    grant(owner).await?;
    assert!(
        release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?,
        "a fresh grant must cover the builder before any job row exists"
    );
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_ip, None).await?);

    // Build history is not authorization: a recorded job for the owning
    // organization on this builder grants nothing once the grant is gone:
    // aged past every validity, retention removes it.
    pplx_space_template_test_fixtures::aged::every_base_grant_granted_eight_days_ago(pool).await?;
    pplx_space_template_store::build_base_grants::delete_expired(pool).await?;
    if !pplx_space_template_store::build_jobs::record_accepted(
        pool,
        pplx_space_template_store::build_jobs::AcceptedBuild {
            template: &child,
            build_id: "build-1",
            daemon_job_id: pplx_space_template_model::BuildRunId::new(),
            builder_node_id: Some(NodeId::from_uuid(builder)),
            org_id: OrgId::from_uuid(owner),
        },
    )
    .await?
    {
        return Err("another organization recorded build-1".into());
    }
    assert!(!release_visible_from(&fixture, "private-base", &hash, builder_ip, Some(owner)).await?);

    // An unpinned grant ages out after the window the pin should have closed.
    let aged_grant = Uuid::now_v7();
    pplx_space_template_test_fixtures::aged::base_grant_issued_two_hours_ago(
        pool,
        aged_grant,
        "private-child",
        "private-base",
        OrgId::from_uuid(owner),
    )
    .await?;
    assert!(!release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?);

    // Pinned to the builder that accepted the job, the same aged grant keeps
    // covering that builder and only that builder: a build that waited in its
    // queue behind long jobs still resolves its base when it finally runs.
    let other_builder_ip = std::net::Ipv4Addr::new(10, 0, 0, 41);
    let other_builder = insert_k8s_node(pool, other_builder_ip, "builder").await?;
    pplx_space_template_store::build_base_grants::pin_to_builder(
        pool,
        aged_grant,
        NodeId::from_uuid(builder),
    )
    .await?;
    assert!(
        release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?,
        "a pinned grant must outlive the unpinned window for its builder"
    );
    assert!(!release_visible_from(&fixture, "private-base", &hash, other_builder_ip, None).await?);
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_ip, None).await?);

    // A second build of the same target accepted on the other builder has a
    // grant of its own; accepting it takes nothing from the first builder.
    let second_grant = Uuid::now_v7();
    pplx_space_template_store::build_base_grants::insert(
        pool,
        second_grant,
        &child,
        &base,
        OrgId::from_uuid(owner),
    )
    .await?;
    pplx_space_template_store::build_base_grants::pin_to_builder(
        pool,
        second_grant,
        NodeId::from_uuid(other_builder),
    )
    .await?;
    assert!(release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?);
    assert!(release_visible_from(&fixture, "private-base", &hash, other_builder_ip, None).await?);
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_ip, None).await?);

    // A pinned grant does not last forever either.
    pplx_space_template_test_fixtures::aged::base_grants_of_template_granted_eight_days_ago(
        pool,
        "private-child",
    )
    .await?;
    assert!(!release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?);

    // Another organization's grant for the same base name does not apply.
    pplx_space_template_store::build_base_grants::insert(
        pool,
        Uuid::now_v7(),
        &pplx_space_template_model::TemplateName::parse("stranger-child")?,
        &base,
        OrgId::from_uuid(stranger),
    )
    .await?;
    assert!(!release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?);
    Ok(())
}

/// An enabled warm pool lets registered workers resolve the pooled template,
/// because warm slots are scheduled onto any worker before the control plane
/// records where they landed. Builders and addresses that are not registered
/// nodes gain nothing, and a disabled pool grants nothing.
#[tokio::test(flavor = "current_thread")]
async fn enabled_warm_pool_unlocks_private_release_for_registered_workers_only() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let (release_id, hash) = seed_private_release(&fixture, "private-base", owner).await?;
    let worker_ip = std::net::Ipv4Addr::new(10, 0, 0, 30);
    let builder_ip = std::net::Ipv4Addr::new(10, 0, 0, 40);
    let unregistered_ip = std::net::Ipv4Addr::new(10, 0, 0, 99);
    insert_k8s_node(pool, worker_ip, "worker").await?;
    insert_k8s_node(pool, builder_ip, "builder").await?;

    upsert_pool_config(pool, release_id, 1, false).await?;
    assert!(!release_visible_from(&fixture, "private-base", &hash, worker_ip, None).await?);

    upsert_pool_config(pool, release_id, 1, true).await?;
    assert!(release_visible_from(&fixture, "private-base", &hash, worker_ip, None).await?);
    assert!(!release_visible_from(&fixture, "private-base", &hash, builder_ip, None).await?);
    assert!(!release_visible_from(&fixture, "private-base", &hash, unregistered_ip, None).await?);
    Ok(())
}

async fn seed_active_k8s_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    seed_started_sandbox(pool, sandbox_id, seeded_owner(), "base", node_id, false).await
}

/// Record started `sandbox_id`'s active execution at `generation`, running a
/// pod at `pod_ip`: the generation's claim, then its pod's UID and IP.
async fn seed_active_k8s_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_ip: &str,
) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize};
    let pod_name = format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple());
    claim::insert_creating_claim(pool, sandbox_id, generation, &pod_name, "space")
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} already has an active execution"))?;
    if !materialize::record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some(&format!("pod-uid-{generation}")),
        Some(pod_ip),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}'s execution refused its pod").into());
    }
    Ok(())
}

/// Open TCP port 9013 of `sandbox_id`, applied on `node_id` with a working
/// bridge, then reported failing there: every observation column holds a
/// value.
async fn seed_failed_port_exposure(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    use pplx_space_sandbox_store::port_exposures;
    port_exposures::upsert_open(pool, sandbox_id, "tcp", 9013, "private", "api").await?;
    port_exposures::mark_applied(
        pool,
        sandbox_id,
        9013,
        node_id,
        port_exposures::BridgeObservation {
            bridge_status: "loopback_forwarded",
            service_generation: Some("bridge-generation-1"),
        },
    )
    .await?
    .ok_or("the exposure is not open")?;
    if !port_exposures::mark_failed(pool, sandbox_id, 9013, node_id, "stale error", None, 0).await?
    {
        return Err("the exposure refused its failure".into());
    }
    Ok(())
}

fn published_sandbox_state(sandbox_id: SandboxId, status: &str) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some(status.to_string()),
        template: Some("app-runtime".to_string()),
        content_hash: Some("sha256:test".to_string()),
        runtime: Some("fc".to_string()),
        snapshots_enabled: true,
        ..PublishedSandboxState::default()
    }
}

async fn seed_federated_sandbox(pool: &sqlx::PgPool) -> TestResult<(SandboxId, OrgId)> {
    let proposed_org_id = OrgId::new();
    let proposed_user_id = UserId::new();
    let sandbox_id = SandboxId::new();
    let org_id = pplx_space_accounts_store::organizations::upsert_federated_organization(
        pool,
        pplx_space_accounts_store::organizations::FederatedOrganization {
            proposed_id: proposed_org_id,
            name: "Federated Example Org",
            slug: &format!("federated-{proposed_org_id}"),
            upstream_issuer: "example-issuer",
            upstream_org_id: "example-upstream-org",
        },
    )
    .await?;
    let user_id = pplx_space_accounts_store::users::upsert_federated_user(
        pool,
        pplx_space_accounts_store::users::FederatedUser {
            proposed_id: proposed_user_id,
            proposed_email: &format!("federated-{proposed_user_id}@space.invalid"),
            display_name: "Federated Example User",
            org_id,
            upstream_issuer: "example-issuer",
            upstream_subject_id: "123",
        },
    )
    .await?
    .id;
    create_sandbox(pool, sandbox_id, (user_id, org_id), "space", "base", None).await?;
    Ok((sandbox_id, org_id))
}

/// Build a per-attempt storage URI for the test bucket. The exact shape
/// is opaque to the cluster API (it's stored verbatim and round-tripped
/// to the restore client) so the test just needs distinct strings per
/// snapshot_id to mirror real upload behavior.
fn test_storage_uri(sandbox_id: SandboxId, snapshot_id: SnapshotId) -> String {
    format!("s3://test-bucket/suspend_snapshots/{sandbox_id}/{snapshot_id}?region=us-east-1")
}

fn test_snapshot_execution_for_arch(
    arch: pplx_space_cpu_arch::Arch,
) -> pplx_space_execution_common::proto::ExecutionMetadata {
    let execution = pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
        arch,
        vec![pplx_space_execution_spec::ArtifactComponentMetadata {
            kind: pplx_space_execution_spec::ArtifactComponentKind::Kernel,
            role: Some(pplx_space_execution_spec::ArtifactComponentRole::parse("boot").unwrap()),
            version: Some(pplx_space_execution_spec::ArtifactVersion::parse("6.10.14").unwrap()),
            digest: Some(
                format!("sha256:{}", "c".repeat(64))
                    .parse::<pplx_space_content_digest::Digest>()
                    .unwrap(),
            ),
            format: Some(pplx_space_execution_spec::ArtifactFormat::parse("vmlinux").unwrap()),
        }],
    );
    (&execution).into()
}

fn test_snapshot_execution() -> pplx_space_execution_common::proto::ExecutionMetadata {
    test_snapshot_execution_for_arch(pplx_space_cpu_arch::Arch::Aarch64)
}

/// Seed a `creating` suspend snapshot without artifact identity: the row
/// shape the retired single-snapshot upload flow wrote, which
/// `GetSuspendSnapshotLocation` still serves.
async fn seed_suspend_snapshot(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> Result<(), tonic::Status> {
    seed_suspend_snapshot_with_storage_uri(
        service,
        sandbox_id,
        snapshot_id,
        test_storage_uri(sandbox_id, snapshot_id),
    )
    .await
}

async fn seed_suspend_snapshot_with_storage_uri(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    storage_uri: String,
) -> Result<(), tonic::Status> {
    seed_suspend_snapshot_with_identity(
        service,
        sandbox_id,
        snapshot_id,
        storage_uri,
        test_snapshot_execution(),
    )
    .await
}

async fn seed_suspend_snapshot_with_identity(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    storage_uri: String,
    execution: pplx_space_execution_common::proto::ExecutionMetadata,
) -> Result<(), tonic::Status> {
    let storage_uri = ExactStorageUri::parse(&storage_uri)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid storage_uri: {e}")))?;
    let execution_metadata = snapshot_execution_metadata(Some(&execution))?;
    let sandbox = crate::lookup_snapshot_sandbox(&service.db, sandbox_id).await?;
    let snapshot = new_snapshot_from_sandbox(
        &sandbox,
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Creating,
        storage_uri,
    )?
    .with_execution_metadata(execution_metadata);
    let mut tx = service
        .db
        .begin()
        .await
        .map_err(|e| tonic::Status::internal(format!("begin tx: {e}")))?;
    snapshot_store::insert(&mut tx, &snapshot)
        .await
        .map_err(snapshot_insert_status)?;
    tx.commit()
        .await
        .map_err(|e| tonic::Status::internal(format!("commit tx: {e}")))
}

#[tokio::test]
async fn suspend_snapshot_preserves_federated_sandbox_space_org() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let (sandbox_id, org_id) = seed_federated_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;

    let snapshot = stored_snapshot(&fixture.db.pool, snapshot_id).await?;
    let snapshot_org_id = snapshot.org_id().ok_or("snapshot org")?;
    let storage_org_id = snapshot
        .storage_location()
        .ok_or("storage location")?
        .org_id()
        .ok_or("storage location org")?;

    assert_eq!(snapshot_org_id, org_id);
    assert_eq!(storage_org_id, org_id);
    Ok(())
}

#[tokio::test]
async fn suspend_snapshot_rejects_reused_id_with_different_storage_uri() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();
    let original_storage_uri = test_storage_uri(sandbox_id, snapshot_id);

    seed_suspend_snapshot_with_storage_uri(
        &fixture.service,
        sandbox_id,
        snapshot_id,
        original_storage_uri.clone(),
    )
    .await?;

    let error = seed_suspend_snapshot_with_storage_uri(
        &fixture.service,
        sandbox_id,
        snapshot_id,
        format!("s3://test-bucket/alternate/{snapshot_id}?region=us-east-1"),
    )
    .await
    .expect_err("a snapshot ID must identify exactly one storage URI");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);

    let storage_uris = snapshot_storage_uris(&fixture.db.pool, snapshot_id).await?;
    assert_eq!(storage_uris, vec![original_storage_uri]);
    Ok(())
}

#[tokio::test]
async fn suspend_snapshot_rejects_reused_id_with_different_identity() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let other_sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();
    let storage_uri = test_storage_uri(sandbox_id, snapshot_id);

    seed_suspend_snapshot_with_identity(
        &fixture.service,
        sandbox_id,
        snapshot_id,
        storage_uri.clone(),
        test_snapshot_execution(),
    )
    .await?;

    for (case, retry_sandbox_id, retry_execution) in [
        (
            "different sandbox",
            other_sandbox_id,
            test_snapshot_execution(),
        ),
        (
            "different execution",
            sandbox_id,
            test_snapshot_execution_for_arch(pplx_space_cpu_arch::Arch::X86_64),
        ),
    ] {
        let error = seed_suspend_snapshot_with_identity(
            &fixture.service,
            retry_sandbox_id,
            snapshot_id,
            storage_uri.clone(),
            retry_execution,
        )
        .await
        .expect_err(case);
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
    }

    let artifact_attempt_id = SnapshotId::new();
    let artifact_storage_uri = test_storage_uri(sandbox_id, artifact_attempt_id);
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        LocalArtifactId::new(),
        artifact_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;
    let error = seed_suspend_snapshot_with_identity(
        &fixture.service,
        sandbox_id,
        artifact_attempt_id,
        artifact_storage_uri,
        test_snapshot_execution(),
    )
    .await
    .expect_err("an artifact-backup ID must not be reused for a suspend snapshot");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    Ok(())
}

/// Helper to finalize a backup attempt through `FinalizeArtifactBackup`.
async fn finalize(
    service: &ClusterApiService,
    snapshot_id: SnapshotId,
    target: SuspendSnapshotTerminalState,
    bytes: i64,
) -> Result<(), tonic::Status> {
    service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: snapshot_id.to_string(),
                target_state: target as i32,
                bytes_uploaded: bytes,
                failure_reason: None,
                artifact_digests: Vec::new(),
                suspend_uncommitted: false,
            },
            TEST_WORKER_IP,
        ))
        .await
        .map(|_| ())
}

/// Helper to call `GetSuspendSnapshotLocation` for assertions, from the node
/// the seeded sandboxes are placed on.
async fn get_location(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
) -> Result<GetSuspendSnapshotLocationResponse, tonic::Status> {
    service
        .get_suspend_snapshot_location(request_from_node(
            GetSuspendSnapshotLocationRequest {
                sandbox_id: sandbox_id.to_string(),
            },
            TEST_WORKER_IP,
        ))
        .await
        .map(|r| r.into_inner())
}

async fn begin_artifact_backup(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    backup_attempt_id: SnapshotId,
    artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
    artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin,
) -> Result<(), tonic::Status> {
    begin_artifact_backup_from_node(
        service,
        TEST_WORKER_IP,
        sandbox_id,
        local_artifact_id,
        backup_attempt_id,
        artifact_kind,
        artifact_origin,
    )
    .await
}

async fn begin_artifact_backup_from_node(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    backup_attempt_id: SnapshotId,
    artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
    artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin,
) -> Result<(), tonic::Status> {
    service
        .begin_artifact_backup(request_from_node(
            BeginArtifactBackupRequest {
                sandbox_id: sandbox_id.to_string(),
                local_artifact_id: local_artifact_id.to_string(),
                artifact_kind: artifact_kind as i32,
                backup_attempt_id: backup_attempt_id.to_string(),
                storage_uri: test_storage_uri(sandbox_id, backup_attempt_id),
                artifact_origin: artifact_origin as i32,
                snapshot_name: None,
                execution: Some(test_snapshot_execution()),
                capture_host_cpu: None,
                execution_generation: None,
                execution_generation_names_capture: false,
                fence_verdict_only: false,
            },
            node_ip,
        ))
        .await
        .map(|_| ())
}

struct BeginArtifactBackupWithStorageUriInput {
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    backup_attempt_id: SnapshotId,
    storage_uri: String,
    artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
    artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin,
    snapshot_name: Option<String>,
}

async fn begin_artifact_backup_with_storage_uri(
    service: &ClusterApiService,
    input: BeginArtifactBackupWithStorageUriInput,
) -> Result<(), tonic::Status> {
    service
        .begin_artifact_backup(request_from_node(
            BeginArtifactBackupRequest {
                sandbox_id: input.sandbox_id.to_string(),
                local_artifact_id: input.local_artifact_id.to_string(),
                artifact_kind: input.artifact_kind as i32,
                backup_attempt_id: input.backup_attempt_id.to_string(),
                storage_uri: input.storage_uri,
                artifact_origin: input.artifact_origin as i32,
                snapshot_name: input.snapshot_name,
                execution: Some(test_snapshot_execution()),
                capture_host_cpu: None,
                execution_generation: None,
                execution_generation_names_capture: false,
                fence_verdict_only: false,
            },
            TEST_WORKER_IP,
        ))
        .await
        .map(|_| ())
}

async fn finalize_artifact_backup(
    service: &ClusterApiService,
    backup_attempt_id: SnapshotId,
) -> Result<(), tonic::Status> {
    finalize_artifact_backup_from_node(service, TEST_WORKER_IP, backup_attempt_id).await
}

async fn finalize_artifact_backup_from_node(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    backup_attempt_id: SnapshotId,
) -> Result<(), tonic::Status> {
    finalize_artifact_backup_reporting_suspend(service, node_ip, backup_attempt_id, false).await
}

/// Finalize `backup_attempt_id` as `ready` from the node at `node_ip`, which
/// reports whether it committed the suspend that captured it.
async fn finalize_artifact_backup_reporting_suspend(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    backup_attempt_id: SnapshotId,
    suspend_uncommitted: bool,
) -> Result<(), tonic::Status> {
    service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: backup_attempt_id.to_string(),
                target_state: SuspendSnapshotTerminalState::Ready as i32,
                bytes_uploaded: 42,
                failure_reason: None,
                artifact_digests: Vec::new(),
                suspend_uncommitted,
            },
            node_ip,
        ))
        .await
        .map(|_| ())
}

/// Two worker nodes at distinct addresses; the sandbox is placed on the first.
/// The nodes have no `node_k8s` row: `tests/execution_currency.rs` registers
/// them itself, and `tests/backup_generation_fence.rs` shares the helper.
async fn seed_sandbox_on_source_node(
    pool: &sqlx::PgPool,
) -> TestResult<(SandboxId, std::net::IpAddr, std::net::IpAddr)> {
    let (sandbox_id, source_ip, other_ip, _) = seed_sandbox_on_two_nodes(pool, false).await?;
    Ok((sandbox_id, source_ip, other_ip))
}

/// [`seed_sandbox_on_source_node`] with nodes registered as the node sync
/// registers them, also returning the second node.
async fn seed_sandbox_on_source_of_two_nodes(
    pool: &sqlx::PgPool,
) -> TestResult<(SandboxId, std::net::IpAddr, std::net::IpAddr, NodeId)> {
    seed_sandbox_on_two_nodes(pool, true).await
}

async fn seed_sandbox_on_two_nodes(
    pool: &sqlx::PgPool,
    with_k8s_rows: bool,
) -> TestResult<(SandboxId, std::net::IpAddr, std::net::IpAddr, NodeId)> {
    let source_node = NodeId::new();
    let other_node = NodeId::new();
    let source_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 40));
    let other_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 41));
    for (node_id, address) in [(source_node, source_ip), (other_node, other_ip)] {
        let address = address.to_string();
        if with_k8s_rows {
            seed_node(
                pool,
                node_id,
                Some(&address),
                SpaceNodeRole::Worker,
                SubstrateKind::Kubernetes,
                "ready",
            )
            .await?;
        } else {
            register_node(
                pool,
                node_id,
                &RegistryNodeWrite {
                    address: Some(&address),
                    role: SpaceNodeRole::Worker,
                    managed_by: SubstrateKind::Kubernetes,
                    state: Some("ready"),
                    stamp_heartbeat: false,
                },
            )
            .await?;
        }
    }
    let sandbox_id = SandboxId::new();
    seed_active_k8s_sandbox(pool, sandbox_id, source_node).await?;
    Ok((sandbox_id, source_ip, other_ip, other_node))
}

/// Start the sandbox again on `node_id`, as a start that lands on another
/// node does.
async fn place_sandbox_on_node(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    restart_sandbox_on(pool, sandbox_id, node_id).await
}

/// `retention` holds an uncommitted delete of the attempt row, which makes the
/// replay's insert wait; commit once it is waiting.
async fn commit_retention_once_replay_blocks(
    pool: &sqlx::PgPool,
    retention: sqlx::Transaction<'static, sqlx::Postgres>,
) -> TestResult {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity
              WHERE wait_event_type = 'Lock'
                AND query LIKE '%INSERT INTO snapshots%'",
        )
        .fetch_one(pool)
        .await?;
        if waiting > 0 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            return Err("the replay never blocked on the held attempt row".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    retention.commit().await?;
    Ok(())
}

async fn snapshot_row_count(pool: &sqlx::PgPool, snapshot_id: SnapshotId) -> TestResult<i64> {
    Ok(i64::from(
        pplx_space_snapshot_store::get(pool, snapshot_id)
            .await?
            .is_some(),
    ))
}

async fn snapshot_state(pool: &sqlx::PgPool, snapshot_id: SnapshotId) -> TestResult<String> {
    Ok(stored_snapshot(pool, snapshot_id)
        .await?
        .state()
        .as_str()
        .to_string())
}

/// The storage connection strings of `snapshot_id`'s location: none when it
/// has no row or no location, else its one location
/// (`idx_snapshot_storage_locations_snapshot_id_unique`).
async fn snapshot_storage_uris(
    pool: &sqlx::PgPool,
    snapshot_id: SnapshotId,
) -> TestResult<Vec<String>> {
    Ok(pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .and_then(|snapshot| {
            snapshot
                .storage_location()
                .map(|location| location.storage_connection_string().to_string())
        })
        .into_iter()
        .collect())
}

/// The sandbox row as the admin debug view reads it, which must exist.
async fn sandbox_row(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::debug_reads::SandboxDebugRecord> {
    Ok(
        pplx_space_sandbox_store::debug_reads::record(pool, sandbox_id)
            .await?
            .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?,
    )
}

/// The newest execution of `sandbox_id`, which must have one.
async fn newest_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::debug_reads::ExecutionRow> {
    Ok(
        pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| format!("sandbox {sandbox_id} has no execution"))?,
    )
}

/// Claims the suspend of `sandbox_id`'s running execution at `generation`,
/// which [`seed_active_k8s_execution`] seeded, from `started`.
async fn claim_suspend(pool: &sqlx::PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult {
    let claimed = pplx_space_sandbox_store::suspend::claim(
        pool,
        sandbox_id,
        ExecutionGeneration::new(generation)?,
        &pplx_space_k8s_ids::PodUid::parse(format!("pod-uid-{generation}"))?,
        pplx_space_sandbox_model::SandboxLifecycle::Started,
    )
    .await?;
    if !claimed {
        return Err(format!("sandbox {sandbox_id} refused the suspend claim").into());
    }
    Ok(())
}

/// The catalog row of `snapshot_id`, which must exist.
async fn stored_snapshot(
    pool: &sqlx::PgPool,
    snapshot_id: SnapshotId,
) -> TestResult<pplx_space_snapshot_store::SnapshotRecord> {
    Ok(pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or_else(|| format!("snapshot {snapshot_id} has no row"))?)
}

/// Only the sandbox's source node may open a backup; a refusal inserts nothing.
#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_admits_only_the_sandboxes_source_node() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, other_ip, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = SnapshotId::new();
    let unknown_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 42));

    for caller in [other_ip, unknown_ip] {
        let err = begin_artifact_backup_from_node(
            &fixture.service,
            caller,
            sandbox_id,
            local_artifact_id,
            backup_attempt_id,
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
        )
        .await
        .expect_err("a node that does not hold the sandbox must not open its backup");
        assert_eq!(err.code(), Code::PermissionDenied, "{err}");
        assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    }

    begin_artifact_backup_from_node(
        &fixture.service,
        source_ip,
        sandbox_id,
        local_artifact_id,
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");

    let unplaced = seed_unplaced_sandbox(pool).await?;
    let err = begin_artifact_backup_from_node(
        &fixture.service,
        source_ip,
        unplaced,
        LocalArtifactId::new(),
        SnapshotId::new(),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await
    .expect_err("a sandbox with no node has no node that may publish for it");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    Ok(())
}

/// A registered attempt stays bound to its source node across retirement and
/// relocation.
#[tokio::test(flavor = "current_thread")]
async fn begin_replay_for_a_registered_attempt_stays_bound_to_its_source_node() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, other_ip, other_node) =
        seed_sandbox_on_source_of_two_nodes(pool).await?;
    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = SnapshotId::new();
    let begin_from = |node_ip| {
        begin_artifact_backup_from_node(
            &fixture.service,
            node_ip,
            sandbox_id,
            local_artifact_id,
            backup_attempt_id,
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
        )
    };
    begin_from(source_ip).await?;

    // Retirement unplaces the sandbox, and the stop lands.
    if !pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(
        &mut *pool.acquire().await?,
        sandbox_id,
    )
    .await?
        || !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
            pool,
            sandbox_id,
            pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
        )
        .await?
    {
        return Err("the sandbox refused its retirement".into());
    }
    begin_from(source_ip).await?;
    let err = begin_from(other_ip)
        .await
        .expect_err("an unplaced sandbox's attempt still belongs to the node that opened it");
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");

    // Relocation to the other node.
    place_sandbox_on_node(pool, sandbox_id, other_node).await?;
    begin_from(source_ip).await?;
    let err = begin_from(other_ip)
        .await
        .expect_err("the replacement node did not open this attempt");
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");

    finalize_artifact_backup_from_node(&fixture.service, source_ip, backup_attempt_id).await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "ready");
    Ok(())
}

/// Retention can delete the attempt between a pre-transaction read and the
/// insert; the stale replay must still be refused with nothing committed.
#[tokio::test(flavor = "current_thread")]
async fn begin_replay_racing_retention_cannot_register_a_row_for_another_node() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _, other_node) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let backup_attempt_id = SnapshotId::new();
    begin_artifact_backup_from_node(
        &fixture.service,
        source_ip,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;
    place_sandbox_on_node(pool, sandbox_id, other_node).await?;

    // Retention's delete is in flight.
    let mut retention = pool.begin().await?;
    assert!(snapshot_store::delete_snapshot_catalog(&mut *retention, backup_attempt_id).await?);

    let replay = begin_artifact_backup_from_node(
        &fixture.service,
        source_ip,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    );
    let (replay, retention) =
        tokio::join!(replay, commit_retention_once_replay_blocks(pool, retention));
    retention?;

    let err = replay.expect_err("a replay whose attempt row vanished must not register a new one");
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    Ok(())
}

/// Only the node that opened the attempt may finalize it; the row stays
/// `creating` otherwise.
#[tokio::test(flavor = "current_thread")]
async fn finalize_artifact_backup_admits_only_the_attempts_source_node() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, other_ip, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let backup_attempt_id = SnapshotId::new();
    begin_artifact_backup_from_node(
        &fixture.service,
        source_ip,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;

    let err = finalize_artifact_backup_from_node(&fixture.service, other_ip, backup_attempt_id)
        .await
        .expect_err("a node that did not open the attempt must not finalize it");
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");

    finalize_artifact_backup_from_node(&fixture.service, source_ip, backup_attempt_id).await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "ready");
    Ok(())
}

/// The URI must end with `<sandbox_id>/<backup_attempt_id>`; anything above
/// that suffix is free.
#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_rejects_a_storage_uri_outside_the_attempts_prefix() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let sandbox_id = seed_sandbox(pool).await?;
    let victim_sandbox_id = SandboxId::new();
    let backup_attempt_id = SnapshotId::new();
    let other_attempt_id = SnapshotId::new();

    for foreign_uri in [
        format!(
            "s3://test-bucket/suspend_snapshots/{victim_sandbox_id}/{backup_attempt_id}?region=us-east-1"
        ),
        format!(
            "s3://test-bucket/suspend_snapshots/{sandbox_id}/{other_attempt_id}?region=us-east-1"
        ),
        format!("s3://test-bucket/suspend_snapshots/{sandbox_id}?region=us-east-1"),
    ] {
        let err = begin_artifact_backup_with_storage_uri(
            &fixture.service,
            BeginArtifactBackupWithStorageUriInput {
                sandbox_id,
                local_artifact_id: LocalArtifactId::new(),
                backup_attempt_id,
                storage_uri: foreign_uri.clone(),
                artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
                artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
                snapshot_name: None,
            },
        )
        .await
        .expect_err("a URI outside this attempt's prefix must be refused");
        assert_eq!(err.code(), Code::InvalidArgument, "{foreign_uri}: {err}");
        assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    }

    begin_artifact_backup_with_storage_uri(
        &fixture.service,
        BeginArtifactBackupWithStorageUriInput {
            sandbox_id,
            local_artifact_id: LocalArtifactId::new(),
            backup_attempt_id,
            storage_uri: format!(
                "s3://other-bucket/clusters/abc/suspend_snapshots/7f/{sandbox_id}/{backup_attempt_id}/?region=us-east-1"
            ),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            snapshot_name: None,
        },
    )
    .await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_suspend_artifact_projects_stale_started_after_early_node_publish() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&fixture.db.pool, node_id).await?;
    seed_active_k8s_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_active_k8s_execution(&fixture.db.pool, sandbox_id, 2, "100.64.0.2").await?;
    seed_failed_port_exposure(&fixture.db.pool, sandbox_id, node_id).await?;

    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;

    let mut tx = Db::from(fixture.db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    let before_finalize = sandbox_row(&fixture.db.pool, sandbox_id).await?.lifecycle;
    assert_eq!(before_finalize, "started");

    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(backup_attempt_id)).await?;

    let row = sandbox_row(&fixture.db.pool, sandbox_id).await?;
    let (lifecycle, placement, active_node_id, target_node_id) = (
        row.lifecycle,
        row.placement,
        row.active_node_id,
        row.target_node_id,
    );
    let command_ready_pending = pplx_space_sandbox_store::direct::route_reads::service_route_row(
        &fixture.db.pool,
        sandbox_id,
    )
    .await?
    .expect("sandbox row")
    .command_ready_pending;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, Some(node_id));
    assert!(!command_ready_pending);

    let execution = newest_execution(&fixture.db.pool, sandbox_id).await?;
    let (execution_active, execution_state, execution_pod_ip) =
        (execution.active, execution.state, execution.pod_ip);
    assert!(!execution_active);
    assert_eq!(execution_state, "suspended");
    assert_eq!(execution_pod_ip, None);

    let (
        apply_state,
        last_applied_node_id,
        last_error,
        last_bridge_status,
        last_applied_bridge_generation,
        has_last_observed_at,
    ) = {
        let exposure = pplx_space_sandbox_store::port_exposures::list(&fixture.db.pool, sandbox_id)
            .await?
            .into_iter()
            .next()
            .ok_or("port exposure row")?;
        (
            exposure.apply_state,
            exposure.last_applied_node_id,
            exposure.last_error,
            exposure.last_bridge_status,
            exposure.last_applied_bridge_generation,
            exposure.last_observed_at.is_some(),
        )
    };
    assert_eq!(apply_state, "pending");
    assert_eq!(last_applied_node_id, None);
    assert_eq!(last_error, None);
    assert_eq!(last_bridge_status, None);
    assert_eq!(last_applied_bridge_generation, None);
    assert!(!has_last_observed_at);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_suspend_artifact_does_not_retire_api_owned_suspend() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&fixture.db.pool, node_id).await?;
    seed_active_k8s_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_active_k8s_execution(&fixture.db.pool, sandbox_id, 3, "100.64.0.3").await?;

    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    claim_suspend(&fixture.db.pool, sandbox_id, 3).await?;

    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(backup_attempt_id)).await?;

    let execution = newest_execution(&fixture.db.pool, sandbox_id).await?;
    let (lifecycle, active, execution_state) = (
        sandbox_row(&fixture.db.pool, sandbox_id).await?.lifecycle,
        execution.active,
        execution.state,
    );
    assert_eq!(lifecycle, "suspending");
    assert!(active);
    assert_eq!(execution_state, "running");
    Ok(())
}

/// A node that rolled a suspend back to `paused` keeps the runtime while its
/// upload of the capture goes on. When that upload finalizes reporting the
/// suspend uncommitted, the backup is ready, and the control-plane row stays
/// `paused` and active on that node with its execution running, as the
/// runtime is. The same finalize without the report projects the row
/// `suspended`.
#[tokio::test(flavor = "current_thread")]
async fn finalize_suspend_artifact_keeps_a_paused_row_whose_node_reports_it_uncommitted()
-> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    for (suspend_uncommitted, expected) in [
        (true, ("paused", Some(node_id), true, "running")),
        (false, ("suspended", None, false, "suspended")),
    ] {
        let sandbox_id = SandboxId::new();
        seed_active_k8s_sandbox(pool, sandbox_id, node_id).await?;
        seed_active_k8s_execution(pool, sandbox_id, 4, "100.64.0.4").await?;
        if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
            pool,
            sandbox_id,
            pplx_space_sandbox_store::action_stamp::ActionStamp::Pause,
        )
        .await?
        {
            return Err("the started row refused the pause stamp".into());
        }
        let backup_attempt_id = SnapshotId::new();
        begin_artifact_backup(
            &fixture.service,
            sandbox_id,
            LocalArtifactId::new(),
            backup_attempt_id,
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
        )
        .await?;

        finalize_artifact_backup_reporting_suspend(
            &fixture.service,
            TEST_WORKER_IP,
            backup_attempt_id,
            suspend_uncommitted,
        )
        .await?;

        assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "ready");
        let sandbox = sandbox_row(pool, sandbox_id).await?;
        let execution = newest_execution(pool, sandbox_id).await?;
        let row = (
            sandbox.lifecycle,
            sandbox.active_node_id,
            execution.active,
            execution.state,
        );
        let (lifecycle, active_node_id, active, execution_state) = expected;
        assert_eq!(
            row,
            (
                lifecycle.to_owned(),
                active_node_id,
                active,
                execution_state.to_owned()
            ),
            "suspend_uncommitted={suspend_uncommitted}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_suspend_artifact_projects_committed_suspend() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&fixture.db.pool, node_id).await?;
    seed_active_k8s_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_active_k8s_execution(&fixture.db.pool, sandbox_id, 4, "100.64.0.4").await?;
    claim_suspend(&fixture.db.pool, sandbox_id, 4).await?;

    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    if pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
        &fixture.db.pool,
        sandbox_id,
        newest_execution(&fixture.db.pool, sandbox_id)
            .await?
            .generation,
        "suspended",
        "running",
    )
    .await?
    .is_none()
    {
        return Err("the running execution refused the suspended state".into());
    }
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *fixture.db.pool.acquire().await?,
        sandbox_id,
        Some((
            local_artifact_id,
            pplx_space_snapshot_model::ArtifactKind::Full,
        )),
        pplx_space_snapshot_model::ArtifactOrigin::Suspend,
    )
    .await?;

    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(backup_attempt_id)).await?;

    let sandbox = sandbox_row(&fixture.db.pool, sandbox_id).await?;
    let execution = newest_execution(&fixture.db.pool, sandbox_id).await?;
    let (lifecycle, placement, active_node_id, execution_active, execution_state) = (
        sandbox.lifecycle,
        sandbox.placement,
        sandbox.active_node_id,
        execution.active,
        execution.state,
    );
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert!(!execution_active);
    assert_eq!(execution_state, "suspended");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_suspend_artifact_without_committed_marker_preserves_suspend() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&fixture.db.pool, node_id).await?;
    seed_active_k8s_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_active_k8s_execution(&fixture.db.pool, sandbox_id, 5, "100.64.0.5").await?;
    claim_suspend(&fixture.db.pool, sandbox_id, 5).await?;

    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    if pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
        &fixture.db.pool,
        sandbox_id,
        newest_execution(&fixture.db.pool, sandbox_id)
            .await?
            .generation,
        "suspended",
        "running",
    )
    .await?
    .is_none()
    {
        return Err("the running execution refused the suspended state".into());
    }

    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(backup_attempt_id)).await?;

    let (lifecycle, execution_active) = (
        sandbox_row(&fixture.db.pool, sandbox_id).await?.lifecycle,
        newest_execution(&fixture.db.pool, sandbox_id).await?.active,
    );
    assert_eq!(lifecycle, "suspending");
    assert!(execution_active);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_stop_artifact_does_not_project_started_sandbox_suspended() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_ready_worker_node(&fixture.db.pool, node_id).await?;
    seed_active_k8s_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    seed_active_k8s_execution(&fixture.db.pool, sandbox_id, 1, "100.64.0.3").await?;

    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;

    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(backup_attempt_id)).await?;

    let row = sandbox_row(&fixture.db.pool, sandbox_id).await?;
    let (lifecycle, placement, active_node_id) = (row.lifecycle, row.placement, row.active_node_id);
    assert_eq!(lifecycle, "started");
    assert_eq!(placement, "on_node");
    assert_eq!(active_node_id, Some(node_id));

    let active_execution_exists =
        pplx_space_sandbox_store::debug_reads::executions(&fixture.db.pool, sandbox_id)
            .await?
            .iter()
            .any(|execution| {
                execution.active && execution.state == "running" && execution.pod_ip.is_some()
            });
    assert!(active_execution_exists);
    Ok(())
}

async fn get_artifact_location(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
) -> Result<GetArtifactBackupLocationResponse, tonic::Status> {
    service
        .get_artifact_backup_location(request_from_node(
            GetArtifactBackupLocationRequest {
                sandbox_id: sandbox_id.to_string(),
                local_artifact_id: local_artifact_id.to_string(),
                artifact_kind: artifact_kind as i32,
                readiness: None,
            },
            TEST_WORKER_IP,
        ))
        .await
        .map(|response| response.into_inner())
}

#[tokio::test(flavor = "current_thread")]
async fn suspend_snapshot_projects_execution_metadata() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;

    let checkpoint = pplx_space_snapshot_store::checkpoint::restore_execution(
        &fixture.db.pool,
        sandbox_id,
        Some(&test_storage_uri(sandbox_id, snapshot_id)),
    )
    .await?
    .ok_or("the suspend snapshot's checkpoint")?;
    if checkpoint.subject != snapshot_id.to_string() {
        return Err(format!(
            "the checkpoint is {}, not {snapshot_id}",
            checkpoint.subject
        )
        .into());
    }
    // No store read returns `guest_os`; the restore-candidate query compares
    // it in SQL.
    let guest_os: Option<String> =
        sqlx::query_scalar(sql!("SELECT guest_os FROM snapshots WHERE id = $1"))
            .bind(snapshot_id)
            .fetch_one(&fixture.db.pool)
            .await?;
    let projected = (
        checkpoint.runtime_version.unwrap_or_default(),
        guest_os.unwrap_or_default(),
        checkpoint.state_format_name.unwrap_or_default(),
        checkpoint.state_format_version.unwrap_or_default(),
        checkpoint.execution_metadata.unwrap_or_default(),
    );
    assert_eq!(projected.0, "1.15.1");
    assert_eq!(projected.1, "linux");
    assert_eq!(projected.2, "firecracker-snapshot");
    assert_eq!(projected.3, "9.0.0");
    assert_eq!(projected.4["runtime"]["kind"], "firecracker");
    // The direct-substrate restore-candidate query reads component
    // compatibility from this array, so its shape (a `role` key that is
    // omitted when absent, scalar strings for version/format) is load-bearing.
    let components = projected.4["components"]
        .as_array()
        .expect("execution_metadata carries the components array");
    let kernel = components
        .iter()
        .find(|component| component["kind"] == "kernel")
        .expect("kernel component projected into execution_metadata");
    assert_eq!(kernel["role"], "boot");
    assert_eq!(kernel["version"], "6.10.14");
    assert_eq!(kernel["format"], "vmlinux");
    Ok(())
}

/// The mixed-version backfill is gone: a backup begin without execution
/// metadata must be rejected loudly (INVALID_ARGUMENT) and must not insert
/// a `snapshots` row a finalize could later flip to `ready`.
#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_rejects_missing_execution_metadata() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = SnapshotId::new();

    let err = fixture
        .service
        .begin_artifact_backup(Request::new(BeginArtifactBackupRequest {
            sandbox_id: sandbox_id.to_string(),
            local_artifact_id: local_artifact_id.to_string(),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32,
            backup_attempt_id: backup_attempt_id.to_string(),
            storage_uri: test_storage_uri(sandbox_id, backup_attempt_id),
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop as i32,
            snapshot_name: None,
            execution: None,
            capture_host_cpu: None,
            execution_generation: None,
            execution_generation_names_capture: false,
            fence_verdict_only: false,
        }))
        .await
        .expect_err("begin without execution metadata must be rejected");
    assert_eq!(err.code(), Code::InvalidArgument);

    let inserted = snapshot_row_count(&fixture.db.pool, backup_attempt_id).await?;
    assert_eq!(inserted, 0, "rejected begin must not insert a snapshot row");
    Ok(())
}

/// The begin handler carries the request's capture host CPU into the
/// persisted `execution_metadata`, where restore placement is meant to read
/// it. A value that couldn't be a node label is recorded as unknown, and the
/// backup itself still succeeds.
#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_persists_capture_host_cpu() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let begin_kind = |backup_attempt_id: SnapshotId,
                      artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
                      artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin,
                      capture_host_cpu: Option<&str>| {
        fixture.service.begin_artifact_backup(request_from_node(
            BeginArtifactBackupRequest {
                sandbox_id: sandbox_id.to_string(),
                local_artifact_id: LocalArtifactId::new().to_string(),
                artifact_kind: artifact_kind as i32,
                backup_attempt_id: backup_attempt_id.to_string(),
                storage_uri: test_storage_uri(sandbox_id, backup_attempt_id),
                artifact_origin: artifact_origin as i32,
                snapshot_name: None,
                execution: Some(test_snapshot_execution()),
                capture_host_cpu: capture_host_cpu.map(str::to_owned),
                execution_generation: None,
                execution_generation_names_capture: false,
                fence_verdict_only: false,
            },
            TEST_WORKER_IP,
        ))
    };
    let begin = |backup_attempt_id: SnapshotId, capture_host_cpu: Option<&str>| {
        begin_kind(
            backup_attempt_id,
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            capture_host_cpu,
        )
    };
    let recorded_host_cpu = |backup_attempt_id: SnapshotId| {
        sqlx::query_scalar::<_, Option<String>>(sql!(
            "SELECT execution_metadata->>'host_cpu' FROM snapshots WHERE id = $1"
        ))
        .bind(backup_attempt_id)
        .fetch_optional(&fixture.db.pool)
    };

    let recorded = SnapshotId::new();
    begin(recorded, Some("genuineintel-6-85-7")).await?;
    assert_eq!(
        recorded_host_cpu(recorded).await?,
        Some(Some("genuineintel-6-85-7".to_string()))
    );

    let padded = SnapshotId::new();
    begin(padded, Some(" GenuineIntel-6-85-7\n")).await?;
    assert_eq!(
        recorded_host_cpu(padded).await?,
        Some(Some("genuineintel-6-85-7".to_string()))
    );

    let unknown = SnapshotId::new();
    begin(unknown, None).await?;
    assert_eq!(recorded_host_cpu(unknown).await?, Some(None));

    let empty = SnapshotId::new();
    begin(empty, Some("  ")).await?;
    assert_eq!(recorded_host_cpu(empty).await?, Some(None));

    let invalid = SnapshotId::new();
    begin(invalid, Some("Intel(R) Xeon(R) Platinum 8259CL")).await?;
    assert_eq!(recorded_host_cpu(invalid).await?, Some(None));

    // A disk artifact holds no vCPU state, so a sender's CPU isn't recorded.
    let disk = SnapshotId::new();
    begin_kind(
        disk,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
        Some("genuineintel-6-85-7"),
    )
    .await?;
    assert_eq!(recorded_host_cpu(disk).await?, Some(None));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn generic_artifact_backup_lookup_requires_exact_identity_and_supports_disk() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let older_full_artifact = LocalArtifactId::new();
    let older_full_attempt = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        older_full_artifact,
        SnapshotId::from_uuid(older_full_attempt),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(older_full_attempt)).await?;

    let later_full_artifact = LocalArtifactId::new();
    let error = get_artifact_location(
        &fixture.service,
        sandbox_id,
        later_full_artifact,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
    )
    .await
    .expect_err("a prior full backup must not satisfy a later artifact identity");
    assert_eq!(error.code(), Code::NotFound);

    let disk_artifact = LocalArtifactId::new();
    let disk_attempt = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        disk_artifact,
        SnapshotId::from_uuid(disk_attempt),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;
    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(disk_attempt)).await?;
    let disk_location = get_artifact_location(
        &fixture.service,
        sandbox_id,
        disk_artifact,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
    )
    .await?;
    assert_eq!(disk_location.local_artifact_id, disk_artifact.to_string());
    assert_eq!(disk_location.backup_attempt_id, disk_attempt.to_string());
    assert_eq!(
        disk_location.artifact_kind,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_rejects_reused_attempt_with_different_identity_or_uri() -> TestResult
{
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let backup_attempt_id = Uuid::now_v7();
    let original_artifact = LocalArtifactId::new();
    let conflicting_artifact = LocalArtifactId::new();

    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        original_artifact,
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;

    let err = begin_artifact_backup_with_storage_uri(
        &fixture.service,
        BeginArtifactBackupWithStorageUriInput {
            sandbox_id,
            local_artifact_id: original_artifact,
            backup_attempt_id: SnapshotId::from_uuid(backup_attempt_id),
            storage_uri: format!(
                "s3://test-bucket/alternate/{sandbox_id}/{backup_attempt_id}?region=us-east-1"
            ),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            snapshot_name: None,
        },
    )
    .await
    .expect_err("reusing a backup_attempt_id for a different URI must fail");
    assert_eq!(err.code(), Code::FailedPrecondition);

    let err = begin_artifact_backup_with_storage_uri(
        &fixture.service,
        BeginArtifactBackupWithStorageUriInput {
            sandbox_id,
            local_artifact_id: conflicting_artifact,
            backup_attempt_id: SnapshotId::from_uuid(backup_attempt_id),
            storage_uri: format!(
                "s3://test-bucket/conflicting/{sandbox_id}/{backup_attempt_id}?region=us-east-1"
            ),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            snapshot_name: None,
        },
    )
    .await
    .expect_err("reusing a backup_attempt_id for different bytes must fail");
    assert_eq!(err.code(), Code::FailedPrecondition);

    let storage_locations =
        snapshot_storage_uris(&fixture.db.pool, SnapshotId::from_uuid(backup_attempt_id))
            .await?
            .len();
    assert_eq!(
        storage_locations, 1,
        "conflicting retry must not attach a second storage URI"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_begin_artifact_backup_is_idempotent() -> TestResult {
    const CONCURRENT_CALLS: usize = 32;

    let Some(fixture) = cluster_fixture_with_max_connections(CONCURRENT_CALLS as u32).await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = Uuid::now_v7();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(CONCURRENT_CALLS));

    let mut handles = Vec::new();
    for _ in 0..CONCURRENT_CALLS {
        let service = fixture.service.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            begin_artifact_backup(
                &service,
                sandbox_id,
                local_artifact_id,
                SnapshotId::from_uuid(backup_attempt_id),
                pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
                pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
            )
            .await
        }));
    }

    for handle in handles {
        handle.await??;
    }
    let snapshot_count =
        snapshot_row_count(&fixture.db.pool, SnapshotId::from_uuid(backup_attempt_id)).await?;
    assert_eq!(snapshot_count, 1);
    let storage_location_count =
        snapshot_storage_uris(&fixture.db.pool, SnapshotId::from_uuid(backup_attempt_id))
            .await?
            .len();
    assert_eq!(storage_location_count, 1);
    Ok(())
}

/// A service over a one-connection pool that counts checkouts, so a test can
/// assert how many times one call queued for a connection: under pool
/// pressure, each is a separate wait. The pool is warmed and never retires
/// its connection, so every checkout reuses it through `before_acquire`,
/// which counts before the checkout returns.
async fn service_counting_pool_checkouts(
    fixture: &ClusterFixture,
) -> TestResult<(
    ClusterApiService,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
)> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let checkouts = Arc::new(AtomicUsize::new(0));
    let pool = {
        let checkouts = Arc::clone(&checkouts);
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .before_acquire(move |_, _| {
                checkouts.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            })
            .connect_lazy_with((*fixture.db.pool.connect_options()).clone())
    };
    sqlx::query(sql!("SELECT 1")).execute(&pool).await?;
    checkouts.store(0, Ordering::SeqCst);
    let service = ClusterApiService::with_security_state(
        Db::from(pool),
        Some(test_route_ed25519_authority()),
        std::sync::Arc::new(test_ecw_credential_keyring()),
    )
    .with_template_visibility_cache(disabled_visibility_cache());
    Ok((service, checkouts))
}

// Beginning a backup takes one pooled connection: the sandbox read, the
// insert and the source-node authorization all run in its transaction, so a
// caller queues for the pool once.
#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_checks_out_one_pooled_connection() -> TestResult {
    use std::sync::atomic::Ordering;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let (service, checkouts) = service_counting_pool_checkouts(&fixture).await?;
    begin_artifact_backup(
        &service,
        sandbox_id,
        LocalArtifactId::new(),
        SnapshotId::from_uuid(Uuid::now_v7()),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    assert_eq!(checkouts.load(Ordering::SeqCst), 1);
    Ok(())
}

// Finalizing a backup `ready` takes one pooled connection, cohort-restore
// `NOTIFY` included, and the listener still hears it only once the row it
// announces is visible.
#[tokio::test(flavor = "current_thread")]
async fn finalize_artifact_backup_checks_out_one_pooled_connection() -> TestResult {
    use pplx_space_rpc_contracts::node_drain_signals::EVACUATION_RESTORE_READY_CHANNEL;
    use std::sync::atomic::Ordering;

    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let backup_attempt_id = SnapshotId::from_uuid(Uuid::now_v7());
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    let mut listener = sqlx::postgres::PgListener::connect_with(&fixture.db.pool).await?;
    listener.listen(EVACUATION_RESTORE_READY_CHANNEL).await?;

    let (service, checkouts) = service_counting_pool_checkouts(&fixture).await?;
    finalize_artifact_backup(&service, backup_attempt_id).await?;
    assert_eq!(checkouts.load(Ordering::SeqCst), 1);

    let notification =
        tokio::time::timeout(std::time::Duration::from_secs(10), listener.recv()).await??;
    assert_eq!(notification.payload(), sandbox_id.to_string());
    assert_eq!(
        snapshot_state(&fixture.db.pool, backup_attempt_id).await?,
        "ready"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_artifact_backup_keeps_ready_when_notify_fails() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(1).await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let sandbox_id = seed_sandbox(pool).await?;
    let attempt = SnapshotId::new();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        LocalArtifactId::new(),
        attempt,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;

    // Shadow pg_notify only on this fixture's single connection. Sequence
    // advances survive rollback, so we can prove the failing call ran.
    sqlx::query(sql!("CREATE SEQUENCE notify_attempts"))
        .execute(pool)
        .await?;
    sqlx::query(sql!(
        "CREATE FUNCTION public.pg_notify(text, text) RETURNS void LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM nextval('notify_attempts');
             RAISE EXCEPTION 'notification unavailable';
         END $$"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!("SET search_path = public, pg_catalog"))
        .execute(pool)
        .await?;

    finalize_artifact_backup(&fixture.service, attempt).await?;
    assert!(
        sqlx::query_scalar::<_, bool>(sql!("SELECT is_called FROM notify_attempts"))
            .fetch_one(pool)
            .await?
    );
    assert_eq!(snapshot_state(pool, attempt).await?, "ready");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_rejects_missing_or_invalid_snapshot_name() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let backup_attempt_id = SnapshotId::new();
    let local_artifact_id = LocalArtifactId::new();

    let err = begin_artifact_backup_with_storage_uri(
        &fixture.service,
        BeginArtifactBackupWithStorageUriInput {
            sandbox_id,
            local_artifact_id,
            backup_attempt_id,
            storage_uri: test_storage_uri(sandbox_id, backup_attempt_id),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Snapshot,
            snapshot_name: Some(" \t ".to_string()),
        },
    )
    .await
    .expect_err("blank snapshot_name must not satisfy SNAPSHOT origin");
    assert_eq!(err.code(), Code::InvalidArgument);

    let invalid_backup_attempt_id = SnapshotId::new();
    let err = begin_artifact_backup_with_storage_uri(
        &fixture.service,
        BeginArtifactBackupWithStorageUriInput {
            sandbox_id,
            local_artifact_id,
            backup_attempt_id: invalid_backup_attempt_id,
            storage_uri: test_storage_uri(sandbox_id, invalid_backup_attempt_id),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Snapshot,
            snapshot_name: Some("../checkpoint".to_string()),
        },
    )
    .await
    .expect_err("path-unsafe snapshot_name must be rejected");
    assert_eq!(err.code(), Code::InvalidArgument);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn begin_artifact_backup_accepts_unnamed_fork_disk_artifacts() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let backup_attempt_id = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        LocalArtifactId::new(),
        SnapshotId::from_uuid(backup_attempt_id),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Fork,
    )
    .await?;

    let snapshot =
        stored_snapshot(&fixture.db.pool, SnapshotId::from_uuid(backup_attempt_id)).await?;
    let artifact = snapshot.artifact().ok_or("artifact identity")?;
    let (origin, snapshot_name) = (
        artifact.origin().as_str(),
        artifact.snapshot_name().map(ToString::to_string),
    );
    assert_eq!(origin, "fork");
    assert_eq!(snapshot_name, None);
    Ok(())
}

/// A node's suspend lookup returns the capture the control plane restores: both
/// when unpinned (ignoring a newer stop-origin full artifact) and when pinned
/// to the suspend artifact.
#[tokio::test(flavor = "current_thread")]
async fn suspend_lookup_returns_the_pinned_capture_over_newer_full_artifacts() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let suspend_artifact = LocalArtifactId::new();
    let suspend_attempt = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        suspend_artifact,
        SnapshotId::from_uuid(suspend_attempt),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(suspend_attempt)).await?;

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let stop_full_artifact = LocalArtifactId::new();
    let stop_full_attempt = Uuid::now_v7();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        stop_full_artifact,
        SnapshotId::from_uuid(stop_full_attempt),
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
    )
    .await?;
    finalize_artifact_backup(&fixture.service, SnapshotId::from_uuid(stop_full_attempt)).await?;

    let unpinned_location = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(
        unpinned_location.snapshot_id,
        suspend_attempt.to_string(),
        "an unpinned lookup must ignore a newer stop-origin full artifact"
    );

    sqlx::query(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1",
    )
    .bind(sandbox_id)
    .bind(suspend_artifact.as_uuid())
    .execute(&fixture.db.pool)
    .await?;

    let pinned_location = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(
        pinned_location.snapshot_id,
        suspend_attempt.to_string(),
        "a pinned lookup must return the pinned capture"
    );
    Ok(())
}

/// A node's lookup for an unpinned sandbox whose history is unordered (a
/// capture without a generation registered after one with a generation) is
/// refused with `FAILED_PRECONDITION`, which sbx-mgr treats as terminal, never
/// as a missing snapshot or a retryable failure. A pin restores its capture.
#[tokio::test(flavor = "current_thread")]
async fn get_location_refuses_an_unordered_history_unless_pinned() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let sandbox_id = seed_sandbox(pool).await?;
    let with_generation = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, with_generation).await?;
    finalize(
        &fixture.service,
        with_generation,
        SuspendSnapshotTerminalState::Ready,
        1,
    )
    .await?;
    sqlx::query(
        "UPDATE snapshots
            SET generation = 5, local_artifact_id = $2, artifact_kind = 'full',
                artifact_origin = 'suspend'
          WHERE id = $1",
    )
    .bind(with_generation)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let without_generation = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, without_generation).await?;
    finalize(
        &fixture.service,
        without_generation,
        SuspendSnapshotTerminalState::Ready,
        1,
    )
    .await?;

    let error = get_location(&fixture.service, sandbox_id)
        .await
        .expect_err("an unordered history has no restore source");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
    assert!(
        error.message().contains("can't be ordered"),
        "{}",
        error.message()
    );

    sqlx::query(
        "UPDATE sandboxes s
            SET current_local_artifact_id = sn.local_artifact_id,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
           FROM snapshots sn
          WHERE s.id = $1 AND sn.id = $2",
    )
    .bind(sandbox_id)
    .bind(with_generation)
    .execute(pool)
    .await?;
    let location = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(location.snapshot_id, with_generation.to_string());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn begin_inserts_creating_row_invisible_to_get_location() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;

    // Row exists in DB ...
    let state = snapshot_state(&fixture.db.pool, snapshot_id).await?;
    assert_eq!(state, "creating");

    // ... but is invisible to restore-side readers until finalize.
    let err = get_location(&fixture.service, sandbox_id)
        .await
        .expect_err("creating row must not be visible to GetSuspendSnapshotLocation");
    assert_eq!(err.code(), Code::NotFound);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn begin_is_idempotent_on_snapshot_id() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    // Second begin with the same snapshot_id is a no-op (sbx-mgr retry).
    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;

    let count =
        pplx_space_snapshot_store::listing::stored_for_sandbox(&fixture.db.pool, sandbox_id)
            .await?
            .len();
    assert_eq!(count, 1, "Begin retry must not duplicate the row");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_suspend_snapshot_inserts_preserve_one_storage_uri() -> TestResult {
    const CONCURRENT_CALLS: usize = 32;

    let Some(fixture) = cluster_fixture_with_max_connections(CONCURRENT_CALLS as u32).await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();
    let storage_uris = [
        test_storage_uri(sandbox_id, snapshot_id),
        format!("s3://test-bucket/alternate/{snapshot_id}?region=us-east-1"),
    ];
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(CONCURRENT_CALLS));

    let mut handles = Vec::new();
    for index in 0..CONCURRENT_CALLS {
        let service = fixture.service.clone();
        let barrier = barrier.clone();
        let storage_uri = storage_uris[index % storage_uris.len()].clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            seed_suspend_snapshot_with_storage_uri(&service, sandbox_id, snapshot_id, storage_uri)
                .await
        }));
    }

    let mut successes = 0;
    let mut mismatches = 0;
    for handle in handles {
        match handle.await? {
            Ok(()) => successes += 1,
            Err(error) => {
                assert_eq!(error.code(), Code::FailedPrecondition);
                mismatches += 1;
            }
        }
    }
    assert_eq!(successes, CONCURRENT_CALLS / storage_uris.len());
    assert_eq!(mismatches, CONCURRENT_CALLS / storage_uris.len());

    let snapshot_count = snapshot_row_count(&fixture.db.pool, snapshot_id).await?;
    assert_eq!(snapshot_count, 1);

    let persisted_storage_uris = snapshot_storage_uris(&fixture.db.pool, snapshot_id).await?;
    assert_eq!(persisted_storage_uris.len(), 1);
    assert!(storage_uris.contains(&persisted_storage_uris[0]));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_to_ready_makes_row_visible_to_get_location() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Ready,
        12345,
    )
    .await?;

    let loc = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(loc.snapshot_id, snapshot_id.to_string());
    assert_eq!(loc.bytes_uploaded, 12345);
    assert!(loc.storage_uri.contains(&snapshot_id.to_string()));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_to_failed_keeps_row_invisible_to_get_location() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Failed,
        0,
    )
    .await?;

    let err = get_location(&fixture.service, sandbox_id)
        .await
        .expect_err("failed row must not be visible to GetSuspendSnapshotLocation");
    assert_eq!(err.code(), Code::NotFound);
    Ok(())
}

/// `FinalizeArtifactBackup` with `target_state=FAILED` persists the
/// caller-supplied `failure_reason` to the row so operators can read
/// the cause off a failed attempt later without correlating logs.
#[tokio::test(flavor = "current_thread")]
async fn finalize_failed_persists_failure_reason() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;

    let reason = "vol-mgr submit_push_file failed for 2 of 3 artifacts";
    fixture
        .service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: snapshot_id.to_string(),
                target_state: SuspendSnapshotTerminalState::Failed as i32,
                bytes_uploaded: 0,
                failure_reason: Some(reason.to_string()),
                artifact_digests: Vec::new(),
                suspend_uncommitted: false,
            },
            TEST_WORKER_IP,
        ))
        .await?;

    let persisted = stored_snapshot(&fixture.db.pool, snapshot_id)
        .await?
        .failure_reason()
        .map(str::to_string);
    assert_eq!(persisted.as_deref(), Some(reason));
    Ok(())
}

/// When the caller omits `failure_reason`, the column stays NULL —
/// no spurious empty-string or "unknown" placeholder. Operators
/// reading the column can distinguish "no reason was reported" from
/// "the reason was empty".
#[tokio::test(flavor = "current_thread")]
async fn finalize_failed_without_reason_leaves_column_null() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Failed,
        0,
    )
    .await?;

    let persisted = stored_snapshot(&fixture.db.pool, snapshot_id)
        .await?
        .failure_reason()
        .map(str::to_string);
    assert!(
        persisted.is_none(),
        "expected NULL failure_reason when caller omits it; got {persisted:?}"
    );
    Ok(())
}

/// A whitespace-only `failure_reason` is treated as absent (NULL),
/// not stored verbatim — matches the typical pattern at SPACE's
/// proto boundaries where empty / whitespace strings are
/// indistinguishable from missing.
#[tokio::test(flavor = "current_thread")]
async fn finalize_failed_blank_reason_is_treated_as_absent() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    fixture
        .service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: snapshot_id.to_string(),
                target_state: SuspendSnapshotTerminalState::Failed as i32,
                bytes_uploaded: 0,
                failure_reason: Some("   \t  ".to_string()),
                artifact_digests: Vec::new(),
                suspend_uncommitted: false,
            },
            TEST_WORKER_IP,
        ))
        .await?;

    let persisted = stored_snapshot(&fixture.db.pool, snapshot_id)
        .await?
        .failure_reason()
        .map(str::to_string);
    assert!(persisted.is_none(), "blank reason must persist as NULL");
    Ok(())
}

/// Regression: finalizing must leave `timestamp` alone. The portability
/// gate's `timestamp >= placement_changed_at` predicate breaks if a state
/// transition rewrites it.
#[tokio::test(flavor = "current_thread")]
async fn finalize_does_not_update_timestamp() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    let original_timestamp = stored_snapshot(&fixture.db.pool, snapshot_id)
        .await?
        .timestamp();

    // Force a meaningful clock delta between begin and finalize.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Ready,
        42,
    )
    .await?;

    let finalized_timestamp = stored_snapshot(&fixture.db.pool, snapshot_id)
        .await?
        .timestamp();

    assert_eq!(
        finalized_timestamp, original_timestamp,
        "Finalize must not overwrite the immutable creation timestamp"
    );
    Ok(())
}

/// Two completed suspends on the same sandbox produce two distinct rows
/// (not an overwrite) and the latest-by-creation-time wins for restore.
#[tokio::test(flavor = "current_thread")]
async fn two_suspends_produce_distinct_rows_latest_wins() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_a = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_a).await?;
    finalize(
        &fixture.service,
        snapshot_a,
        SuspendSnapshotTerminalState::Ready,
        100,
    )
    .await?;

    // Sleep so the second UUIDv7 (and `timestamp DEFAULT NOW()`) is
    // strictly after the first.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let snapshot_b = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_b).await?;
    finalize(
        &fixture.service,
        snapshot_b,
        SuspendSnapshotTerminalState::Ready,
        200,
    )
    .await?;

    let count =
        pplx_space_snapshot_store::listing::stored_for_sandbox(&fixture.db.pool, sandbox_id)
            .await?
            .iter()
            .filter(|snapshot| snapshot.state == "ready")
            .count();
    assert_eq!(count, 2, "both attempts must coexist as distinct rows");

    let loc = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(loc.snapshot_id, snapshot_b.to_string());
    assert_eq!(loc.bytes_uploaded, 200);
    Ok(())
}

/// Core regression for the read-during-upload race: a second suspend
/// that starts but is still uploading must never displace an already-
/// ready snapshot. Under the old per-sandbox-prefix overwrite model the
/// second upload's bytes could be observed mid-flight by readers that
/// pulled from S3 using the registered URI; under immutability the
/// `creating` row is invisible until finalize.
#[tokio::test(flavor = "current_thread")]
async fn mid_flight_attempt_does_not_displace_existing_ready() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;

    // Older attempt finalized successfully.
    let ready_id = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, ready_id).await?;
    finalize(
        &fixture.service,
        ready_id,
        SuspendSnapshotTerminalState::Ready,
        100,
    )
    .await?;

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Newer attempt begins (still uploading; never finalized).
    let in_flight_id = SnapshotId::new();
    seed_suspend_snapshot(&fixture.service, sandbox_id, in_flight_id).await?;

    // Restore-side read must return the ready row, not the in-flight
    // creating row, even though the creating row is newer.
    let loc = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(
        loc.snapshot_id,
        ready_id.to_string(),
        "in-flight (creating) row must be invisible to restore",
    );
    assert_eq!(loc.bytes_uploaded, 100);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn crossing_terminal_states_rejected_as_failed_precondition() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Ready,
        10,
    )
    .await?;

    let err = finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Failed,
        0,
    )
    .await
    .expect_err("ready → failed must be refused");
    assert_eq!(err.code(), Code::FailedPrecondition);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_to_same_terminal_state_is_idempotent() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Ready,
        50,
    )
    .await?;
    finalize(
        &fixture.service,
        snapshot_id,
        SuspendSnapshotTerminalState::Ready,
        50,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_unknown_snapshot_returns_not_found() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let _ = seed_sandbox(&fixture.db.pool).await?;
    let unknown_id = SnapshotId::new();
    let err = finalize(
        &fixture.service,
        unknown_id,
        SuspendSnapshotTerminalState::Ready,
        1,
    )
    .await
    .expect_err("finalize of unknown snapshot_id must be NotFound");
    assert_eq!(err.code(), Code::NotFound);
    Ok(())
}

/// Helper to heartbeat a backup attempt through `TouchArtifactBackup`.
async fn touch(service: &ClusterApiService, snapshot_id: SnapshotId) -> Result<(), tonic::Status> {
    service
        .touch_artifact_backup(Request::new(TouchArtifactBackupRequest {
            backup_attempt_id: snapshot_id.to_string(),
        }))
        .await
        .map(|_| ())
}

/// Read the (nullable) `last_attempt_at` heartbeat column.
async fn last_attempt_at(
    pool: &sqlx::PgPool,
    snapshot_id: SnapshotId,
) -> TestResult<Option<OffsetDateTime>> {
    stored_snapshot(pool, snapshot_id)
        .await?
        .last_attempt_at()
        .map(|at| {
            Ok(OffsetDateTime::from_unix_timestamp_nanos(
                at.as_nanosecond(),
            )?)
        })
        .transpose()
}

/// `TouchArtifactBackup` bumps `last_attempt_at` on a `creating` row.
/// A new row leaves it NULL (the reaper falls back to
/// `timestamp`), and the heartbeat is the first thing to populate it.
#[tokio::test(flavor = "current_thread")]
async fn touch_bumps_last_attempt_at_for_creating_row() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let snapshot_id = SnapshotId::new();

    seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
    assert!(
        last_attempt_at(&fixture.db.pool, snapshot_id)
            .await?
            .is_none(),
        "begin must leave last_attempt_at NULL"
    );

    touch(&fixture.service, snapshot_id).await?;
    let after = last_attempt_at(&fixture.db.pool, snapshot_id).await?;
    assert!(
        after.is_some(),
        "touch must populate last_attempt_at for a creating row"
    );

    // A second heartbeat advances it (monotonic non-decreasing).
    let first = after.unwrap();
    touch(&fixture.service, snapshot_id).await?;
    let second = last_attempt_at(&fixture.db.pool, snapshot_id)
        .await?
        .expect("last_attempt_at must remain set after a second touch");
    assert!(
        second >= first,
        "repeated touch must not move last_attempt_at backwards"
    );
    Ok(())
}

/// A heartbeat against a terminal (`ready`/`failed`) row is a silent
/// no-op: no error, no state change, and `last_attempt_at` is not
/// resurrected. The reaper only ages `creating` rows, so a beat that
/// races a finalize must not rewrite the finalized row.
#[tokio::test(flavor = "current_thread")]
async fn touch_is_noop_on_terminal_rows() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };

    for (target, expected_state) in [
        (SuspendSnapshotTerminalState::Ready, "ready"),
        (SuspendSnapshotTerminalState::Failed, "failed"),
    ] {
        let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
        let snapshot_id = SnapshotId::new();

        seed_suspend_snapshot(&fixture.service, sandbox_id, snapshot_id).await?;
        finalize(&fixture.service, snapshot_id, target, 0).await?;

        // Terminalizing does not touch the heartbeat column, so it is
        // still NULL going into the touch.
        assert!(
            last_attempt_at(&fixture.db.pool, snapshot_id)
                .await?
                .is_none(),
            "{target:?} row should have NULL last_attempt_at before touch"
        );

        // Touch succeeds (no error) but must not write the column.
        touch(&fixture.service, snapshot_id).await?;
        assert!(
            last_attempt_at(&fixture.db.pool, snapshot_id)
                .await?
                .is_none(),
            "touch must not bump last_attempt_at on a {target:?} row"
        );

        let state = snapshot_state(&fixture.db.pool, snapshot_id).await?;
        assert_eq!(
            state, expected_state,
            "touch must not change the terminal state"
        );
    }
    Ok(())
}

/// A heartbeat for a snapshot_id that doesn't exist is a silent no-op,
/// not a `NOT_FOUND`. The heartbeat is advisory; the worker fires it
/// best-effort and swallows the result, so there's nothing to gain from
/// surfacing an error it would only discard.
#[tokio::test(flavor = "current_thread")]
async fn touch_unknown_snapshot_is_noop() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let unknown_id = SnapshotId::new();
    touch(&fixture.service, unknown_id)
        .await
        .expect("touch of unknown snapshot_id must be a no-op, not an error");
    Ok(())
}

/// A malformed `snapshot_id` is still rejected at the wire boundary —
/// the no-op-on-missing leniency is for well-formed-but-absent ids, not
/// garbage input.
#[tokio::test(flavor = "current_thread")]
async fn touch_invalid_snapshot_id_is_invalid_argument() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let err = fixture
        .service
        .touch_artifact_backup(Request::new(TouchArtifactBackupRequest {
            backup_attempt_id: "not-a-uuid".to_string(),
        }))
        .await
        .expect_err("malformed snapshot_id must be rejected");
    assert_eq!(err.code(), Code::InvalidArgument);
    Ok(())
}

const VISIBILITY_TEST_DIGEST: &str =
    "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const VISIBILITY_TEST_STORAGE: &str =
    "s3://bucket/templates/code-runtime/sha256:cccc?region=us-east-1";

/// If the control-plane schema lacks the `templates.visibility` column
/// — this binary, which queries the column, running against a database
/// that predates the `086_templates_visibility` migration (new server,
/// old schema; the reverse pairing can't arise, since a server old
/// enough to predate the migration never queries the column) — the
/// lookup must degrade to UNSPECIFIED and, critically, must not take
/// down release resolution itself, because the same RPCs serve
/// on-demand sandbox-create pulls. The migration now always adds the
/// column in the test chain, so we recreate the old-schema shape by
/// dropping it (CASCADE also removes the `org_specific_requires_owner`
/// CHECK that references it).
///
/// Covers all three call sites, including `find_template_release_by_hash`:
/// each is a separate `template_visibility` call and a separate response
/// field, so a miss on any one of them is a distinct bug.
#[tokio::test(flavor = "current_thread")]
async fn template_visibility_degrades_to_unspecified_without_column() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    // Registration records the template's launch scope, so it needs the
    // column; the degradation under test is release resolution reading a
    // schema that lost it afterwards.
    register_template(&fixture.service, "code-runtime").await?;
    register_release(
        &fixture.service,
        VISIBILITY_TEST_DIGEST,
        &["latest"],
        &[VISIBILITY_TEST_STORAGE],
    )
    .await?;
    sqlx::query("ALTER TABLE templates DROP COLUMN visibility CASCADE")
        .execute(&fixture.db.pool)
        .await?;

    let by_tag = fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?
        .into_inner();
    assert!(by_tag.release.is_some(), "resolution must still succeed");
    assert_eq!(
        by_tag.template_visibility(),
        TemplateVisibility::Unspecified
    );

    let by_hash = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: VISIBILITY_TEST_DIGEST.to_string(),
        }))
        .await?
        .into_inner();
    assert!(by_hash.release.is_some(), "resolution must still succeed");
    assert_eq!(
        by_hash.template_visibility(),
        TemplateVisibility::Unspecified
    );

    let latest = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 5,
        }))
        .await?
        .into_inner();
    assert_eq!(latest.entries.len(), 1);
    assert_eq!(
        latest.entries[0].template_visibility(),
        TemplateVisibility::Unspecified
    );
    assert_eq!(
        latest.template_visibility(),
        TemplateVisibility::Unspecified,
        "response-level field degrades too, not just the per-entry one"
    );
    Ok(())
}

/// The visibility lookup must read from `visibility_db`, not `db`.
///
/// This is the whole point of the separate pool: the release queries never
/// touch `templates`, so DDL on that table can only reach release resolution
/// by way of the visibility lookup draining the shared pool. Wiring the lookup
/// back to `self.db` would restore that path silently — every other test
/// here passes either way, because with one pool the two are the same object.
///
/// Pinned behaviourally rather than by inspecting a field: the injected pool
/// points at a database where `templates.visibility` still exists while the
/// service's main pool points at one where it has been dropped. Only a lookup
/// that really uses the injected pool can report GENERIC here.
#[tokio::test(flavor = "current_thread")]
async fn visibility_lookup_reads_from_the_visibility_pool() -> TestResult {
    let Some(main) = cluster_fixture().await? else {
        return Ok(());
    };
    // The visibility cache has to be off here. This test makes three successive
    // calls for one template to pin that each of the three call sites reads the
    // sideline pool; with the cache live, calls two and three answer from the
    // freshness window without issuing a statement, so their assertions stop
    // observing which pool the call site uses and the test passes with two of the
    // three regressions present.
    let main = with_visibility_cache(main, disabled_visibility_cache());
    let Some(sideline) = cluster_fixture().await? else {
        return Ok(());
    };

    for service in [&main.service, &sideline.service] {
        register_template(service, "code-runtime").await?;
        register_release(
            service,
            VISIBILITY_TEST_DIGEST,
            &["latest"],
            &[VISIBILITY_TEST_STORAGE],
        )
        .await?;
    }
    // Main pool's database loses the column; the sideline's keeps it.
    // Registration records launch scope and so ran first, above.
    sqlx::query("ALTER TABLE templates DROP COLUMN visibility CASCADE")
        .execute(&main.db.pool)
        .await?;

    let service = main
        .service
        .clone()
        .with_visibility_pool(sideline.db.pool.clone());
    let response = service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?
        .into_inner();

    assert!(
        response.release.is_some(),
        "the release must still resolve from the main pool"
    );
    assert_eq!(
        response.template_visibility(),
        TemplateVisibility::Generic,
        "visibility must come from the injected pool, whose schema still has \
         the column; reading it from the main pool would report UNSPECIFIED"
    );

    // All three call sites, for the same reason the column-missing test covers
    // all three: each is a separate `template_visibility` call, so wiring any
    // one of them back to the shared pool is its own distinct bug.
    let by_hash = service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: VISIBILITY_TEST_DIGEST.to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        by_hash.template_visibility(),
        TemplateVisibility::Generic,
        "find_template_release_by_hash must also read the injected pool"
    );

    let latest = service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 5,
        }))
        .await?
        .into_inner();
    assert_eq!(
        latest.template_visibility(),
        TemplateVisibility::Generic,
        "list_latest_template_releases must also read the injected pool"
    );
    Ok(())
}

/// With the `templates.visibility` column present (the
/// `086_templates_visibility` migration is in the chain), the release
/// responses carry the mapped enum: `generic` → GENERIC and
/// `org_specific` → ORG_SPECIFIC. The template is registered with an
/// owner so the migration's `org_specific_requires_owner` CHECK is
/// satisfied when we flip it. The unrecognized-value → UNSPECIFIED
/// branch of the mapping is now unreachable through the database (the
/// migration's `visibility IN ('generic','org_specific')` CHECK
/// forbids any other value); its sibling UNSPECIFIED path — column
/// absent — is exercised by
/// `template_visibility_degrades_to_unspecified_without_column`.
#[tokio::test(flavor = "current_thread")]
async fn template_visibility_maps_column_values() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, disabled_visibility_cache());
    let tenant_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    register_template(&fixture.service, "code-runtime").await?;
    register_release(
        &fixture.service,
        VISIBILITY_TEST_DIGEST,
        &["latest"],
        &[VISIBILITY_TEST_STORAGE],
    )
    .await?;

    let find_by_tag = |tag: String| {
        let service = fixture.service.clone();
        async move {
            service
                .find_template_release(Request::new(FindTemplateReleaseRequest {
                    environment: None,
                    generic_only: false,
                    caller_org_id: None,
                    template_name: "code-runtime".to_string(),
                    runtime: "firecracker".to_string(),
                    tag,
                }))
                .await
                .map(|resp| resp.into_inner())
        }
    };

    assert_eq!(
        find_by_tag("latest".to_string())
            .await?
            .template_visibility(),
        TemplateVisibility::Generic
    );

    // The flip below has to be visible to the very next call, so this test runs
    // with the visibility cache disabled. It verifies the column-value mapping,
    // not the cache; that a live flip is *not* immediately visible under the
    // production configuration is the cache's documented staleness window, and
    // it has its own tests below.
    pplx_space_template_store::templates::update_visibility(
        &fixture.db.pool,
        "code-runtime",
        pplx_space_template_model::TemplateVisibility::OrgSpecific,
        Some(OrgId::from_uuid(tenant_org_id)),
    )
    .await?;
    assert_eq!(
        find_by_tag("latest".to_string())
            .await?
            .template_visibility(),
        TemplateVisibility::OrgSpecific
    );

    let by_hash = fixture
        .service
        .find_template_release_by_hash(Request::new(FindTemplateReleaseByHashRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            hash: VISIBILITY_TEST_DIGEST.to_string(),
        }))
        .await?
        .into_inner();
    assert_eq!(
        by_hash.template_visibility(),
        TemplateVisibility::OrgSpecific
    );

    let latest = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 5,
        }))
        .await?
        .into_inner();
    assert_eq!(latest.entries.len(), 1);
    assert_eq!(
        latest.entries[0].template_visibility(),
        TemplateVisibility::OrgSpecific
    );
    Ok(())
}

/// The response-level visibility on ListLatestTemplateReleases must
/// be set even when the template has zero releases — that's what
/// lets the prefetch loop drop stale pins for an org-specific
/// template whose releases are all gone (there are no entries left
/// to carry the per-entry field).
#[tokio::test(flavor = "current_thread")]
async fn list_latest_carries_visibility_with_zero_releases() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let tenant_org_id = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    register_template(&fixture.service, "code-runtime").await?;
    pplx_space_template_store::templates::update_visibility(
        &fixture.db.pool,
        "code-runtime",
        pplx_space_template_model::TemplateVisibility::OrgSpecific,
        Some(OrgId::from_uuid(tenant_org_id)),
    )
    .await?;

    let latest = fixture
        .service
        .list_latest_template_releases(Request::new(ListLatestTemplateReleasesRequest {
            environment: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            limit: 5,
        }))
        .await?
        .into_inner();
    assert!(latest.entries.is_empty());
    assert_eq!(
        latest.template_visibility(),
        TemplateVisibility::OrgSpecific
    );
    Ok(())
}

/// Seed one successful visibility read for `code-runtime`, then make the column
/// unreachable, so a later lookup can only answer from the cache.
///
/// Dropping the column is the sharpest available failure injection: it is a
/// genuine `Err` from the same statement, which is the arm the fallback hangs
/// off, and unlike a killed pool it cannot be confused with an acquire timeout.
async fn seed_then_break_visibility(
    fixture: &ClusterFixture,
    breaking_sql: &'static str,
) -> TestResult {
    register_template(&fixture.service, "code-runtime").await?;
    register_release(
        &fixture.service,
        VISIBILITY_TEST_DIGEST,
        &["latest"],
        &[VISIBILITY_TEST_STORAGE],
    )
    .await?;

    assert_eq!(
        visibility_of_find(fixture).await?,
        TemplateVisibility::Generic,
        "the seeding read must have succeeded, or the fallback has nothing to serve"
    );

    sqlx::query(breaking_sql).execute(&fixture.db.pool).await?;
    Ok(())
}

/// Breaks it with `42703 undefined_column` — a *durable* failure, so it must
/// invalidate and degrade rather than fall back.
const BREAK_VISIBILITY_COLUMN_MISSING: &str =
    "ALTER TABLE templates DROP COLUMN visibility CASCADE";

/// Breaks it with `42P01 undefined_table`, also durable. Kept distinct from the
/// dropped column so the durable set is exercised at more than one SQLSTATE.
const BREAK_VISIBILITY_TABLE_MISSING: &str = "ALTER TABLE templates RENAME TO templates_hidden";

async fn visibility_of_find(fixture: &ClusterFixture) -> TestResult<TemplateVisibility> {
    Ok(fixture
        .service
        .find_template_release(Request::new(FindTemplateReleaseRequest {
            environment: None,
            generic_only: false,
            caller_org_id: None,
            template_name: "code-runtime".to_string(),
            runtime: "firecracker".to_string(),
            tag: "latest".to_string(),
        }))
        .await?
        .into_inner()
        .template_visibility())
}

/// The bound on the above: with no usable cached read the lookup degrades
/// exactly as it did before the cache — what makes this a bounded absorption of
/// a blip rather than a permanent carve-out.
///
/// A zero ceiling is how that state is reached here, which is the kill switch's
/// configuration rather than the aging path: `get_within` short-circuits on a
/// zero window before comparing ages. The aging comparison itself is covered by
/// the unit tests, which can move the clock; an RPC-level test would have to
/// sleep out a real ceiling to reach it. Named for what it checks rather than
/// for the aging path it does not take.
///
/// Note it is over-determined, so treat it as a wiring check rather than a guard
/// on either mechanism: with both windows at zero, `store` never writes *and*
/// `get_within` never reads, so `UNSPECIFIED` is guaranteed twice and deleting
/// either short-circuit leaves this green. The per-guard behavior is pinned in
/// the cache's own unit tests, which can configure the two windows apart.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_visibility_lookup_degrades_when_the_cache_is_off() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, disabled_visibility_cache());
    seed_then_break_visibility(&fixture, BREAK_VISIBILITY_TABLE_MISSING).await?;

    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Unspecified,
        "with no usable cached read the lookup must degrade as it did before the cache"
    );
    Ok(())
}

/// The load half: inside the freshness window the lookup does not query at all.
///
/// Attributed without reading a counter, by making the query fatal if it ran:
/// the `templates` table is renamed out from under the lookup and the staleness
/// ceiling is zero, so any answer other than UNSPECIFIED proves no statement was
/// issued.
#[tokio::test(flavor = "current_thread")]
async fn a_fresh_visibility_read_is_answered_without_querying() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, visibility_cache(600, 0));
    seed_then_break_visibility(&fixture, BREAK_VISIBILITY_TABLE_MISSING).await?;

    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Generic,
        "a fresh entry must be served without a query; a query here could only degrade"
    );
    Ok(())
}

/// Seed one successful read, then make the visibility lookup fail *transiently*
/// by closing the pool it runs on.
///
/// This is the only injection here that is genuinely transient. Every schema-level
/// break (dropped column, renamed table) is durable, and durable failures
/// deliberately invalidate rather than fall back — so a schema break cannot be
/// used to exercise the fallback at all. Closing the sideline pool produces a
/// `PoolClosed`, which carries no `DatabaseError` and is not a decode error, so
/// it lands in the transient class. The release query is unaffected because it
/// runs on the service's general pool.
async fn seed_then_break_visibility_transiently(
    fixture: ClusterFixture,
    sideline: &ClusterFixture,
) -> TestResult<ClusterFixture> {
    let fixture = ClusterFixture {
        service: fixture
            .service
            .with_visibility_pool(sideline.db.pool.clone()),
        db: fixture.db,
    };
    register_template(&fixture.service, "code-runtime").await?;
    register_release(
        &fixture.service,
        VISIBILITY_TEST_DIGEST,
        &["latest"],
        &[VISIBILITY_TEST_STORAGE],
    )
    .await?;
    // Seed the sideline database with the same template so the seeding read
    // succeeds there too, then close the pool underneath it.
    register_template(&sideline.service, "code-runtime").await?;
    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Generic,
        "the seeding read must have succeeded, or the fallback has nothing to serve"
    );
    sideline.db.pool.close().await;
    Ok(fixture)
}

/// A durable failure must invalidate, so a *later transient* failure cannot fall
/// back to the value either.
///
/// This is the ordering that matters and the one a per-invocation gate missed:
/// suppressing the fallback only for the durable attempt leaves the cached value
/// resident, and the next pool timeout serves it — after the database has already
/// established that the column is not readable.
///
/// The second lookup **has to be transient**, and an earlier version of this test
/// got that wrong: it made two durable lookups, and since a durable failure never
/// reaches `get_stale` at all, deleting the `invalidate` call left both
/// assertions passing. Here the sideline pool is closed between the two calls, so
/// lookup two is a `PoolClosed` — the one shape that *would* serve a surviving
/// entry. `ttl 0` keeps the freshness window from answering either call.
#[tokio::test(flavor = "current_thread")]
async fn a_durable_failure_invalidates_so_a_later_transient_one_cannot_serve_stale() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let Some(sideline) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, visibility_cache(0, 600));
    let fixture = ClusterFixture {
        service: fixture
            .service
            .with_visibility_pool(sideline.db.pool.clone()),
        db: fixture.db,
    };
    register_template(&fixture.service, "code-runtime").await?;
    register_release(
        &fixture.service,
        VISIBILITY_TEST_DIGEST,
        &["latest"],
        &[VISIBILITY_TEST_STORAGE],
    )
    .await?;
    register_template(&sideline.service, "code-runtime").await?;

    // Warm the cache through the sideline pool.
    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Generic,
        "the seeding read must succeed, or there is nothing for the fallback to serve"
    );

    // Durable failure: the column is gone from the database the lookup reads.
    sqlx::query(BREAK_VISIBILITY_COLUMN_MISSING)
        .execute(&sideline.db.pool)
        .await?;
    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Unspecified,
        "a durable failure must degrade"
    );

    // Now a *transient* failure. If the durable arm had left the entry resident,
    // this is the call that would serve it.
    sideline.db.pool.close().await;
    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Unspecified,
        "the durable failure must have invalidated, leaving the transient one nothing to serve"
    );
    Ok(())
}

/// The complement, so the test above cannot be satisfied by a fallback that never
/// works: the same transient failure *does* serve a cached read when no durable
/// failure preceded it.
#[tokio::test(flavor = "current_thread")]
async fn a_transient_failure_alone_serves_the_cached_read() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let Some(sideline) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, visibility_cache(0, 600));
    let fixture = seed_then_break_visibility_transiently(fixture, &sideline).await?;

    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Generic,
        "a transient failure with no durable failure before it must serve the cached read"
    );
    Ok(())
}

/// A renamed table (`42P01`) degrades rather than serving a remembered value —
/// end to end, through the real RPC and a real Postgres.
///
/// What this cannot show is *why*. `42P01` is on the durable list, so the failure
/// both refuses the fallback and erases the entry; but an unclassified code also
/// refuses the fallback, so removing `42P01` from that list would leave this test
/// green. The durable-specific half — the erasure — is pinned by
/// `visibility_degradation_tests::a_durable_failure_erases_the_cached_read`,
/// which can ask the predicates directly. This test's job is that the wiring
/// carries a real table-level failure all the way to `UNSPECIFIED` without a
/// cached read papering over it.
#[tokio::test(flavor = "current_thread")]
async fn a_missing_templates_table_degrades_end_to_end() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let fixture = with_visibility_cache(fixture, visibility_cache(0, 600));
    seed_then_break_visibility(&fixture, BREAK_VISIBILITY_TABLE_MISSING).await?;

    assert_eq!(
        visibility_of_find(&fixture).await?,
        TemplateVisibility::Unspecified,
        "a durable schema failure must not be covered by the cache"
    );
    Ok(())
}

mod activating_routes;
mod backup_generation_fence;
mod execution_currency;
#[cfg(feature = "kubernetes")]
mod firewall_rules;
mod publication;
mod restoring_routes;

#[tokio::test(flavor = "current_thread")]
async fn ecw_route_resolve_enforces_key_surface_and_organization() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("route-scope-test-token")),
        ),
    ]) {
        return Ok(());
    }
    let fixture = cluster_fixture()
        .await?
        .expect("Postgres is required for this reproduction");
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let key_hash = sha256_hex("route-scope-test-native-only-key");
    insert_data_plane_worker_node(&fixture.db.pool, node_id, "192.0.2.41").await?;
    let node_api = sim_worker_node_api(node_id).await?;
    insert_data_plane_direct_node_endpoint(&fixture.db.pool, node_id, node_api.endpoint()).await?;
    insert_data_plane_active_sandbox(&fixture.db.pool, sandbox_id, node_id).await?;
    insert_active_execution(&fixture.db.pool, sandbox_id, "192.0.2.42", 1).await?;
    insert_e2b_api_key(&fixture.db.pool, &key_hash).await?;

    let request = |hash: String| {
        Request::new(UnstableResolveSandboxServiceRouteRequest {
            sandbox_id: sandbox_id.to_string(),
            port: 49_983,
            route_kind: SandboxServiceRouteKind::Agent as i32,
            transport: SandboxServiceRouteTransport::Direct as i32,
            credential_proofs: vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::OrgApiKey,
                hash,
            )],
        })
    };

    let invalid = fixture
        .service
        .unstable_resolve_sandbox_service_route(request(sha256_hex("wrong-key")))
        .await
        .expect_err("an invalid key must be rejected");
    assert_eq!(invalid.code(), Code::Unauthenticated);

    // One key per surface set, as an organization admin creates each.
    for surfaces in [vec!["ecw"], vec!["native"], vec!["ecw", "native"]] {
        let key_hash = sha256_hex(&format!("route-scope-test-{}-key", surfaces.join("-")));
        create_route_scope_api_key(
            &fixture.db.pool,
            OrgId::from_uuid(SEEDED_ORG_ID),
            &key_hash,
            &surfaces,
        )
        .await?;
        let result = fixture
            .service
            .unstable_resolve_sandbox_service_route(request(key_hash))
            .await;
        if surfaces.contains(&"ecw") {
            let route = result?.into_inner();
            assert_eq!(route.sandbox_id, sandbox_id.to_string());
            assert!(route.space_api_route_token.is_some());
        } else {
            assert!(
                matches!(result, Err(status) if status.code() == Code::Unauthenticated),
                "native-only keys cannot control the ECW agent"
            );
        }
    }

    let other_org_key_hash = sha256_hex("route-scope-test-other-org-key");
    create_route_scope_api_key(
        &fixture.db.pool,
        OrgId::from_uuid(Uuid::parse_str("00000000-0000-0000-0000-000000000002")?),
        &other_org_key_hash,
        &["ecw"],
    )
    .await?;
    let other_org = fixture
        .service
        .unstable_resolve_sandbox_service_route(request(other_org_key_hash))
        .await
        .expect_err("a key from another organization must be rejected");
    assert_eq!(other_org.code(), Code::Unauthenticated);

    let traffic_token_hash = sha256_hex(&ecw_test_token(sandbox_id, EcwTestTokenKind::Traffic));
    let traffic_on_agent = fixture
        .service
        .unstable_resolve_sandbox_service_route(Request::new(
            UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: sandbox_id.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs: vec![route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    traffic_token_hash,
                )],
            },
        ))
        .await
        .expect_err("traffic token must be rejected on the agent route");
    assert_eq!(traffic_on_agent.code(), Code::Unauthenticated);
    Ok(())
}

async fn insert_federated_data_plane_active_sandbox(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    subject_id: &str,
    node_id: NodeId,
) -> TestResult<SandboxId> {
    let proposed_user_id = UserId::new();
    let user_id = pplx_space_accounts_store::users::upsert_federated_user(
        pool,
        pplx_space_accounts_store::users::FederatedUser {
            proposed_id: proposed_user_id,
            proposed_email: &format!("federated-{proposed_user_id}@space.invalid"),
            display_name: "Federated Example User",
            org_id,
            upstream_issuer: "example-issuer",
            upstream_subject_id: subject_id,
        },
    )
    .await?
    .id;
    let sandbox_id = SandboxId::new();
    seed_started_sandbox(pool, sandbox_id, (user_id, org_id), "base", node_id, true).await?;
    Ok(sandbox_id)
}

fn ecw_test_token_at_epoch(
    sandbox_id: SandboxId,
    epoch: EcwCredentialEpoch,
    kind: EcwTestTokenKind,
) -> String {
    test_ecw_credential_keyring()
        .mint(sandbox_id, epoch, kind.credential_kind())
        .expect("test ECW credential mints")
        .expect("test keyring has a current key")
        .secret()
        .to_string()
}

#[tokio::test(flavor = "current_thread")]
async fn ecw_agent_route_requires_agent_token_for_federated_sandbox() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("federated-route-test-token")),
        ),
    ]) {
        return Ok(());
    }
    let fixture = cluster_fixture()
        .await?
        .expect("Postgres is required for this test");
    let node_id = NodeId::new();
    insert_data_plane_worker_node(&fixture.db.pool, node_id, "192.0.2.43").await?;
    let node_api = sim_worker_node_api(node_id).await?;
    insert_data_plane_direct_node_endpoint(&fixture.db.pool, node_id, node_api.endpoint()).await?;

    let proposed_org_id = OrgId::new();
    let org_id = pplx_space_accounts_store::organizations::upsert_federated_organization(
        &fixture.db.pool,
        pplx_space_accounts_store::organizations::FederatedOrganization {
            proposed_id: proposed_org_id,
            name: "Federated Route Org",
            slug: &format!("federated-route-{proposed_org_id}"),
            upstream_issuer: "example-issuer",
            upstream_org_id: "example-route-upstream-org",
        },
    )
    .await?;
    let subject_a_sandbox =
        insert_federated_data_plane_active_sandbox(&fixture.db.pool, org_id, "subject-a", node_id)
            .await?;
    insert_active_execution(&fixture.db.pool, subject_a_sandbox, "192.0.2.44", 1).await?;

    let subject_b_sandbox =
        insert_federated_data_plane_active_sandbox(&fixture.db.pool, org_id, "subject-b", node_id)
            .await?;
    insert_active_execution(&fixture.db.pool, subject_b_sandbox, "192.0.2.45", 1).await?;

    let org_ecw_key_hash = sha256_hex("federated-org-ecw-api-key");
    create_route_scope_api_key(&fixture.db.pool, org_id, &org_ecw_key_hash, &["ecw"]).await?;

    let agent_request =
        |target: SandboxId,
         credential_proofs: Vec<crate::proto::SandboxServiceRouteCredentialProof>| {
            Request::new(UnstableResolveSandboxServiceRouteRequest {
                sandbox_id: target.to_string(),
                port: 49_983,
                route_kind: SandboxServiceRouteKind::Agent as i32,
                transport: SandboxServiceRouteTransport::Direct as i32,
                credential_proofs,
            })
        };

    // Federated sandbox with matching org ECW API key only -> rejected.
    let org_key_only = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::OrgApiKey,
                org_ecw_key_hash.clone(),
            )],
        ))
        .await
        .expect_err("org ECW API key alone must be rejected for a federated sandbox");
    assert_eq!(org_key_only.code(), Code::Unauthenticated);

    // Federated sandbox with valid sandbox agent token -> allowed.
    let epoch_1 = EcwCredentialEpoch::new(1).expect("epoch 1 is valid");
    let subject_a_epoch_1_hash = sha256_hex(&ecw_test_token_at_epoch(
        subject_a_sandbox,
        epoch_1,
        EcwTestTokenKind::Envd,
    ));
    let allowed = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::SandboxAgentToken,
                subject_a_epoch_1_hash.clone(),
            )],
        ))
        .await?
        .into_inner();
    assert_eq!(allowed.sandbox_id, subject_a_sandbox.to_string());
    assert!(allowed.space_api_route_token.is_some());

    // Federated sandbox with valid sandbox agent token + valid same-org ECW API key -> allowed.
    let allowed_with_org_key = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    subject_a_epoch_1_hash.clone(),
                ),
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::OrgApiKey,
                    org_ecw_key_hash.clone(),
                ),
            ],
        ))
        .await?
        .into_inner();
    assert_eq!(
        allowed_with_org_key.sandbox_id,
        subject_a_sandbox.to_string()
    );
    assert!(allowed_with_org_key.space_api_route_token.is_some());

    // Federated sandbox with invalid agent token + valid org ECW API key -> rejected.
    let invalid_token_with_org_key = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    sha256_hex("invalid-agent-token"),
                ),
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::OrgApiKey,
                    org_ecw_key_hash.clone(),
                ),
            ],
        ))
        .await
        .expect_err("invalid agent token with org ECW API key must be rejected");
    assert_eq!(invalid_token_with_org_key.code(), Code::Unauthenticated);

    // Subject A's federated sandbox agent token against Subject B's federated sandbox -> rejected.
    let cross_subject = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_b_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::SandboxAgentToken,
                subject_a_epoch_1_hash.clone(),
            )],
        ))
        .await
        .expect_err("agent token from another federated sandbox must be rejected");
    assert_eq!(cross_subject.code(), Code::Unauthenticated);

    // Traffic token used against agent endpoint on federated sandbox -> rejected.
    let federated_traffic_hash = sha256_hex(&ecw_test_token_at_epoch(
        subject_a_sandbox,
        epoch_1,
        EcwTestTokenKind::Traffic,
    ));
    let traffic_on_agent = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::SandboxAgentToken,
                federated_traffic_hash,
            )],
        ))
        .await
        .expect_err("traffic token must be rejected on federated sandbox agent route");
    assert_eq!(traffic_on_agent.code(), Code::Unauthenticated);

    // After an explicit credential epoch advance, old epoch tokens (with or without org API key)
    // are rejected and the newly issued epoch token is allowed.
    let epoch_2 = pplx_space_sandbox_store::ecw_credential_epochs::advance(
        &fixture.db.pool,
        subject_a_sandbox,
    )
    .await?
    .expect("federated sandbox exists for epoch advance");
    assert_eq!(epoch_2.get(), 2);

    let stale_epoch_with_org_key = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::SandboxAgentToken,
                    subject_a_epoch_1_hash.clone(),
                ),
                route_credential_proof(
                    SandboxServiceRouteCredentialKind::OrgApiKey,
                    org_ecw_key_hash,
                ),
            ],
        ))
        .await
        .expect_err("previous epoch token with org API key must be rejected");
    assert_eq!(stale_epoch_with_org_key.code(), Code::Unauthenticated);

    let stale_epoch_only = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::SandboxAgentToken,
                subject_a_epoch_1_hash,
            )],
        ))
        .await
        .expect_err(
            "previous epoch token alone must be rejected after an explicit credential epoch advance",
        );
    assert_eq!(stale_epoch_only.code(), Code::Unauthenticated);

    let subject_a_epoch_2_hash = sha256_hex(&ecw_test_token_at_epoch(
        subject_a_sandbox,
        epoch_2,
        EcwTestTokenKind::Envd,
    ));
    let epoch_2_allowed = fixture
        .service
        .unstable_resolve_sandbox_service_route(agent_request(
            subject_a_sandbox,
            vec![route_credential_proof(
                SandboxServiceRouteCredentialKind::SandboxAgentToken,
                subject_a_epoch_2_hash,
            )],
        ))
        .await?
        .into_inner();
    assert_eq!(epoch_2_allowed.sandbox_id, subject_a_sandbox.to_string());
    assert!(epoch_2_allowed.space_api_route_token.is_some());
    Ok(())
}

/// Create an API key of `org_id` at `key_hash` for `surfaces`.
async fn create_route_scope_api_key(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    key_hash: &str,
    surfaces: &[&str],
) -> TestResult {
    let surfaces = surfaces
        .iter()
        .map(|surface| surface.parse())
        .collect::<Result<Vec<pplx_space_accounts_store::ApiSurface>, _>>()?;
    pplx_space_accounts_store::api_keys::create_api_key(
        pool,
        pplx_space_accounts_store::CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id,
            name: "route scope test key",
            key_hash,
            created_by: UserId::from_uuid(SEEDED_USER_ID),
            allowed_surfaces: &surfaces,
        },
    )
    .await?;
    Ok(())
}

fn test_artifact_digests() -> Vec<crate::proto::SnapshotArtifactDigest> {
    vec![
        crate::proto::SnapshotArtifactDigest {
            artifact: "memfile".to_string(),
            digest: format!("sha256:{}", "22".repeat(32)),
            size_bytes: 1 << 30,
        },
        crate::proto::SnapshotArtifactDigest {
            artifact: "binfile".to_string(),
            digest: format!("sha256:{}", "11".repeat(32)),
            size_bytes: 4096,
        },
    ]
}

async fn finalize_ready_with_digests(
    service: &ClusterApiService,
    backup_attempt_id: SnapshotId,
    artifact_digests: Vec<crate::proto::SnapshotArtifactDigest>,
) -> Result<(), tonic::Status> {
    service
        .finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: backup_attempt_id.to_string(),
                target_state: SuspendSnapshotTerminalState::Ready as i32,
                bytes_uploaded: 4096 + (1 << 30),
                failure_reason: None,
                artifact_digests,
                suspend_uncommitted: false,
            },
            TEST_WORKER_IP,
        ))
        .await
        .map(|_| ())
}

/// Digests the source node reports at finalize travel with the backup to
/// both restore lookups, ordered by artifact file name.
#[tokio::test(flavor = "current_thread")]
async fn finalize_to_ready_publishes_artifact_digests_to_restore_lookups() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let local_artifact_id = LocalArtifactId::new();
    let backup_attempt_id = SnapshotId::new();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_ready_with_digests(&fixture.service, backup_attempt_id, test_artifact_digests())
        .await?;

    let mut expected = test_artifact_digests();
    expected.sort_by(|a, b| a.artifact.cmp(&b.artifact));
    let artifact = get_artifact_location(
        &fixture.service,
        sandbox_id,
        local_artifact_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
    )
    .await?;
    assert_eq!(artifact.artifact_digests, expected);
    let suspend = get_location(&fixture.service, sandbox_id).await?;
    assert_eq!(suspend.snapshot_id, backup_attempt_id.to_string());
    assert_eq!(suspend.artifact_digests, expected);
    Ok(())
}

/// Malformed digests are refused at the wire boundary and leave the attempt
/// open for a well-formed retry.
#[tokio::test(flavor = "current_thread")]
async fn finalize_rejects_malformed_artifact_digests() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
    let backup_attempt_id = SnapshotId::new();
    begin_artifact_backup(
        &fixture.service,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
        pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
    )
    .await?;

    let good = test_artifact_digests();
    let mut unknown_artifact = good.clone();
    unknown_artifact[0].artifact = "../memfile".to_string();
    let mut malformed_digest = good.clone();
    malformed_digest[0].digest = "sha256:not-hex".to_string();
    let mut duplicate_artifact = good.clone();
    duplicate_artifact[1].artifact = "memfile".to_string();
    for artifact_digests in [unknown_artifact, malformed_digest, duplicate_artifact] {
        let err =
            finalize_ready_with_digests(&fixture.service, backup_attempt_id, artifact_digests)
                .await
                .expect_err("malformed digests must be refused");
        assert_eq!(err.code(), Code::InvalidArgument);
    }
    let state = snapshot_state(&fixture.db.pool, backup_attempt_id).await?;
    assert_eq!(state, "creating");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_locations_keep_digests_during_catalog_deletion() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(4).await? else {
        return Ok(());
    };
    let mut results = Vec::new();
    for use_artifact_lookup in [false, true] {
        let sandbox_id = seed_sandbox(&fixture.db.pool).await?;
        let local_artifact_id = LocalArtifactId::new();
        let attempt = SnapshotId::new();
        begin_artifact_backup(
            &fixture.service,
            sandbox_id,
            local_artifact_id,
            attempt,
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
        )
        .await?;
        finalize_ready_with_digests(&fixture.service, attempt, test_artifact_digests()).await?;

        // Stop the digest read after the location read, then perform real
        // teardown. Object bytes outlive the catalog until the orphan sweep.
        let mut deletion = fixture.db.pool.begin().await?;
        sqlx::query(sql!(
            "LOCK TABLE snapshot_artifact_digests IN ACCESS EXCLUSIVE MODE"
        ))
        .execute(&mut *deletion)
        .await?;
        let blocker: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *deletion)
            .await?;
        let lookup = async {
            if use_artifact_lookup {
                get_artifact_location(
                    &fixture.service,
                    sandbox_id,
                    local_artifact_id,
                    pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
                )
                .await
                .map(|location| location.artifact_digests)
            } else {
                get_location(&fixture.service, sandbox_id)
                    .await
                    .map(|location| location.artifact_digests)
            }
        };
        let remove = async {
            loop {
                let blocked: bool = sqlx::query_scalar(sql!(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_stat_activity
                         WHERE datname = current_database()
                           AND $1 = ANY(pg_blocking_pids(pid)))"
                ))
                .bind(blocker)
                .fetch_one(&fixture.db.pool)
                .await?;
                if blocked {
                    break;
                }
                tokio::task::yield_now().await;
            }
            pplx_space_sandbox_store::delete::delete_with_dependents(&mut *deletion, sandbox_id)
                .await?;
            deletion.commit().await
        };
        let (result, removed) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(lookup, remove)
        })
        .await?;
        removed?;
        results.push((use_artifact_lookup, result));
    }

    let mut expected = test_artifact_digests();
    expected.sort_by(|a, b| a.artifact.cmp(&b.artifact));
    for (use_artifact_lookup, result) in results {
        match result {
            Ok(digests) => assert_eq!(
                digests, expected,
                "a selected location must retain its digests (artifact lookup: {use_artifact_lookup})"
            ),
            Err(status) => assert_eq!(status.code(), Code::NotFound),
        }
    }
    Ok(())
}

/// The node-bound template and policy reads answer for the templates the
/// node has a sandbox placed on, warms, or builds from, plus generic ones,
/// and for the sandboxes placed on it: the same placement the release lookups
/// use. Inventory is reported by the node itself, so holding a template only
/// lets the node hear that the template is being retired.
#[tokio::test(flavor = "current_thread")]
async fn node_template_and_policy_reads_follow_placement() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let (release_id, _) = seed_private_release(&fixture, "private-base", owner).await?;
    register_template(&fixture.service, "code-runtime").await?;
    let host_ip = std::net::Ipv4Addr::new(10, 0, 0, 30);
    let other_ip = std::net::Ipv4Addr::new(10, 0, 0, 31);
    let builder_ip = std::net::Ipv4Addr::new(10, 0, 0, 40);
    let host = insert_k8s_node(pool, host_ip, "worker").await?;
    let other = insert_k8s_node(pool, other_ip, "worker").await?;
    let builder = insert_k8s_node(pool, builder_ip, "builder").await?;
    let sandbox = SandboxId::new();
    let sandbox_id = sandbox.as_uuid();
    seed_started_sandbox(
        pool,
        sandbox,
        (UserId::from_uuid(SEEDED_USER_ID), OrgId::from_uuid(owner)),
        "private-base",
        NodeId::from_uuid(host),
        false,
    )
    .await?;

    struct Seen {
        policy: Vec<String>,
        sandboxes: Vec<String>,
        desired: Vec<(String, Option<bool>)>,
        released: Vec<String>,
        base: Vec<String>,
    }
    async fn seen_by(
        fixture: &ClusterFixture,
        node: Uuid,
        node_ip: std::net::Ipv4Addr,
        role: ProtoNodeRole,
        sandbox_id: Uuid,
    ) -> TestResult<Seen> {
        let node_ip = std::net::IpAddr::V4(node_ip);
        let templates = vec![
            "private-base".to_string(),
            "code-runtime".to_string(),
            "hand-registered".to_string(),
        ];
        let role = Some(role as i32);
        let policy = fixture
            .service
            .get_node_network_policy_state(request_from_node(
                GetNodeNetworkPolicyStateRequest {
                    node_id: node.to_string(),
                    templates: templates.clone(),
                    sandbox_ids: vec![sandbox_id.to_string()],
                    role,
                    guarded_read: false,
                },
                node_ip,
            ))
            .await?
            .into_inner();
        let desired = fixture
            .service
            .get_node_template_desired_state(request_from_node(
                GetNodeTemplateDesiredStateRequest {
                    node_id: node.to_string(),
                    templates: templates.clone(),
                    role,
                },
                node_ip,
            ))
            .await?
            .into_inner();
        let base = fixture
            .service
            .get_node_template_base_snapshot_policy_state(request_from_node(
                GetNodeTemplateBaseSnapshotPolicyStateRequest {
                    node_id: node.to_string(),
                    templates,
                    role,
                },
                node_ip,
            ))
            .await?
            .into_inner();
        let mut seen = Seen {
            policy: policy.templates.into_iter().map(|t| t.template).collect(),
            sandboxes: policy.sandboxes.into_iter().map(|s| s.sandbox_id).collect(),
            desired: desired
                .templates
                .into_iter()
                .map(|t| (t.template, t.present))
                .collect(),
            released: desired.released_templates,
            base: base.templates.into_iter().map(|t| t.template).collect(),
        };
        seen.policy.sort();
        seen.desired.sort();
        seen.released.sort();
        seen.base.sort();
        Ok(seen)
    }
    fn assert_seen(
        seen: &Seen,
        templates: &[&str],
        released: &[&str],
        sandbox: Option<Uuid>,
        label: &str,
    ) {
        let templates: Vec<String> = templates.iter().map(|t| t.to_string()).collect();
        let present: Vec<(String, Option<bool>)> =
            templates.iter().map(|t| (t.clone(), Some(true))).collect();
        assert_eq!(seen.policy, templates, "{label}: policy templates");
        assert_eq!(seen.base, templates, "{label}: base-snapshot templates");
        assert_eq!(seen.desired, present, "{label}: desired templates");
        assert_eq!(seen.released, released, "{label}: released templates");
        let sandbox: Vec<String> = sandbox.into_iter().map(|id| id.to_string()).collect();
        assert_eq!(seen.sandboxes, sandbox, "{label}: sandboxes");
    }
    const BOTH: &[&str] = &["code-runtime", "private-base"];
    const GENERIC: &[&str] = &["code-runtime"];
    let worker = ProtoNodeRole::Worker;

    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(&seen, BOTH, &[], Some(sandbox_id), "active host");
    let seen = seen_by(&fixture, other, other_ip, worker, sandbox_id).await?;
    assert_seen(&seen, GENERIC, &[], None, "unplaced worker");
    let seen = seen_by(
        &fixture,
        builder,
        builder_ip,
        ProtoNodeRole::Builder,
        sandbox_id,
    )
    .await?;
    assert_seen(&seen, GENERIC, &[], None, "unplaced builder");

    // A pending migration is a target placement: the destination may read
    // before the sandbox is active there, and the source keeps reading while
    // it still hosts the sandbox.
    target_sandbox_at(
        pool,
        sandbox,
        NodeId::from_uuid(host),
        NodeId::from_uuid(other),
    )
    .await?;
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(&seen, BOTH, &[], Some(sandbox_id), "migration source");
    let seen = seen_by(&fixture, other, other_ip, worker, sandbox_id).await?;
    assert_seen(&seen, BOTH, &[], Some(sandbox_id), "migration target");

    // Once the sandbox is active only on the destination, the source loses it.
    move_sandbox_to(pool, sandbox, NodeId::from_uuid(other)).await?;
    let seen = seen_by(&fixture, other, other_ip, worker, sandbox_id).await?;
    assert_seen(&seen, BOTH, &[], Some(sandbox_id), "active destination");
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(&seen, GENERIC, &[], None, "former host");

    // Inventory is what the node reports about itself, so holding a template
    // is not a placement. A held template the cluster keeps present but the
    // node has no reason to hold is released. A template the cluster does not
    // know, also requested, never is: inventory only lists known templates.
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        pool,
        NodeId::from_uuid(host),
        &serde_json::json!([{ "template_name": "private-base" }]),
    )
    .await?;
    if !accepted
        .iter()
        .any(|build| build.template_name == "private-base")
    {
        return Err("the node's inventory accepted no private-base build".into());
    }
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(
        &seen,
        GENERIC,
        &["private-base"],
        None,
        "self-reported inventory",
    );

    // An enabled warm pool covers registered workers, not builders.
    let config_id = upsert_pool_config(pool, release_id, 1, false).await?;
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(&seen, GENERIC, &["private-base"], None, "disabled pool");
    upsert_pool_config(pool, release_id, 1, true).await?;
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(&seen, BOTH, &[], None, "enabled pool, worker");
    let seen = seen_by(
        &fixture,
        builder,
        builder_ip,
        ProtoNodeRole::Builder,
        sandbox_id,
    )
    .await?;
    assert_seen(&seen, GENERIC, &[], None, "enabled pool, builder");
    pplx_space_cluster_pool::WarmPoolStore::disable_config(&mut *pool.acquire().await?, config_id)
        .await?
        .expect("pool config row");

    // A fresh build grant covers registered builders, not workers.
    pplx_space_template_store::build_base_grants::insert(
        pool,
        Uuid::now_v7(),
        &pplx_space_template_model::TemplateName::parse("private-child")?,
        &pplx_space_template_model::TemplateName::parse("private-base")?,
        OrgId::from_uuid(owner),
    )
    .await?;
    let seen = seen_by(
        &fixture,
        builder,
        builder_ip,
        ProtoNodeRole::Builder,
        sandbox_id,
    )
    .await?;
    assert_seen(&seen, BOTH, &[], None, "fresh grant, builder");
    let seen = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_seen(
        &seen,
        GENERIC,
        &["private-base"],
        None,
        "fresh grant, worker",
    );

    // Retiring a template: a node that still holds it hears `present = false`
    // and nothing else, while placement keeps serving the sandbox's host.
    request_template_delete(pool, "private-base", "deleting").await?;
    let retiring = vec![
        ("code-runtime".to_string(), Some(true)),
        ("private-base".to_string(), Some(false)),
    ];
    let holder = seen_by(&fixture, host, host_ip, worker, sandbox_id).await?;
    assert_eq!(holder.policy, GENERIC, "retiring holder: policy templates");
    assert_eq!(
        holder.base, GENERIC,
        "retiring holder: base-snapshot templates"
    );
    assert_eq!(
        holder.desired, retiring,
        "retiring holder: desired templates"
    );
    assert!(holder.sandboxes.is_empty(), "retiring holder: sandboxes");
    assert!(
        holder.released.is_empty(),
        "retiring holder: released templates"
    );
    let active = seen_by(&fixture, other, other_ip, worker, sandbox_id).await?;
    assert_eq!(
        active.policy, BOTH,
        "retiring sandbox host: policy templates"
    );
    assert_eq!(
        active.base, BOTH,
        "retiring sandbox host: base-snapshot templates"
    );
    assert_eq!(
        active.desired, retiring,
        "retiring sandbox host: desired templates"
    );
    assert_eq!(active.sandboxes, vec![sandbox_id.to_string()]);
    Ok(())
}
