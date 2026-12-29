use super::*;
use crate::routes::hidden_operations::{EnabledOrgs, HiddenOperationsGate};
use axum::{
    Router,
    body::Body,
    http::{HeaderMap, Method, Request, StatusCode},
};
use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDb, TestDbResult, pg_test_db};
use pplx_space_feature_flags::{
    AttributeValue, Attributes, FeatureFlagClient, FeatureFlagProvider, ProviderState,
    SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG, SPACE_NATIVE_VOLUME_OPERATIONS_FLAG, Unresolved,
};
use pplx_space_public_api::{PublicSandboxId, routes::NATIVE_V1_OPERATIONS};
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use tower::ServiceExt;
use uuid::Uuid;

use crate::federated_identity::{
    FEDERATED_ORG_ID_HEADER, FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
    FEDERATED_SERVICE_GRANT_HEADER, FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER,
    FEDERATED_USER_ID_HEADER,
};

const KEY: &str = "hidden-operations-test-key";
const FEDERATED_ORG: &str = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
/// Every native router mount the tests exercise, including one under a prefix
/// the gate has never heard of: it must not depend on where it is nested.
const ROOTS: [&str; 3] = [
    "/v1",
    crate::routes::PUBLIC_API_SHARED_ROOT,
    "/elsewhere/v1",
];

/// Each hidden operation is enforced by exactly one of the two checks: it owns
/// its mount and gets the route gate, or it is a sandbox action, which
/// `parse_action_segment` checks.
#[test]
fn every_hidden_operation_is_enforced_by_its_route_or_its_action() {
    let mut mounts = BTreeMap::<_, Vec<NativeOperation>>::new();
    for operation in NATIVE_V1_OPERATIONS {
        assert!(
            operation.surface() == NativeSurface::ControlPlane
                || !operation.status().is_hidden_by_default(),
            "{operation:?}"
        );
        if operation.surface() == NativeSurface::ControlPlane {
            mounts
                .entry((operation.relative_runtime_path(), operation.method()))
                .or_default()
                .push(*operation);
        }
    }
    let mounts = mounts.values().map(Vec::as_slice).collect::<Vec<_>>();
    for (operations, gate) in mounts.iter().zip(route_gates(&mounts)) {
        for operation in *operations {
            if !operation.status().is_hidden_by_default() {
                assert_ne!(gate, Some(*operation), "{operation:?}");
            } else if gate != Some(*operation) {
                let action = operation
                    .path()
                    .rsplit_once(':')
                    .and_then(|(_, action)| SandboxLifecycleAction::parse_known(action).ok())
                    .unwrap_or_else(|| panic!("{operation:?} is not enforced"));
                assert_eq!(
                    super::super::sandboxes::lifecycle_operation(action),
                    *operation
                );
            }
        }
    }
}

/// Building the router refuses a hidden operation that neither check would
/// cover, rather than serving it to every org.
#[test]
fn the_router_refuses_a_hidden_operation_no_check_covers() {
    let mounts: &[&[NativeOperation]] = &[
        &[native::LIST_SNAPSHOTS],
        &[native::GET_SESSION],
        &[native::REVOKE_SESSION],
        &[
            native::START_SANDBOX,
            native::ROLLBACK_SANDBOX,
            native::SET_SANDBOX_TIMEOUT,
        ],
        &[native::LIST_PROCESSES, native::CREATE_COMMAND],
    ];
    let manifest = &[
        native::LIST_SNAPSHOTS,
        native::GET_SESSION,
        native::REVOKE_SESSION,
        native::START_SANDBOX,
        native::ROLLBACK_SANDBOX,
        native::SET_SANDBOX_TIMEOUT,
        native::LIST_PROCESSES,
        native::CREATE_COMMAND,
        native::STREAM_SESSION_EVENTS,
    ];
    let gates = |hidden: &'static [NativeOperation]| {
        std::panic::catch_unwind(|| {
            route_gates_marking(mounts, manifest, |operation| hidden.contains(&operation))
        })
    };
    assert_eq!(
        gates(&[native::LIST_SNAPSHOTS, native::ROLLBACK_SANDBOX]).ok(),
        Some(vec![Some(native::LIST_SNAPSHOTS), None, None, None, None]),
    );
    assert_eq!(
        gates(&[native::GET_SESSION, native::REVOKE_SESSION]).ok(),
        Some(vec![
            None,
            Some(native::GET_SESSION),
            Some(native::REVOKE_SESSION),
            None,
            None
        ]),
    );
    for (hidden, why) in [
        (
            &[native::LIST_PROCESSES][..],
            "a shared mount that is not the action mount",
        ),
        (
            &[native::SET_SANDBOX_TIMEOUT],
            "an action answered before the action parser",
        ),
        (&[native::STREAM_SESSION_EVENTS], "a data-plane operation"),
        (&[native::GET_SESSION], "a path with an ungated method"),
    ] {
        assert!(gates(hidden).is_err(), "{why}");
    }
}

#[test]
fn a_volume_operation_that_is_no_longer_hidden_keeps_its_route_gate() {
    let mounts: &[&[NativeOperation]] = &[&[native::GET_VOLUME]];
    assert_eq!(
        route_gates_marking(mounts, &[native::GET_VOLUME], |_| false),
        [Some(native::GET_VOLUME)]
    );
}

/// A flag backend that opens hidden operations only for `subject`, and only
/// the operation `operation_id` names.
struct Targeted {
    flag: &'static str,
    subject: String,
    operation_id: &'static str,
}

impl FeatureFlagProvider for Targeted {
    fn state(&self) -> ProviderState {
        ProviderState::Ready
    }

    fn bool_value(
        &self,
        flag_key: &str,
        subject_key: &str,
        attributes: &Attributes,
    ) -> Result<bool, Unresolved> {
        assert_eq!(flag_key, self.flag);
        Ok(subject_key == self.subject
            && attributes.get("operation_id")
                == Some(&AttributeValue::String(self.operation_id.to_owned())))
    }

    fn integer_value(&self, _: &str, _: &str, _: &Attributes) -> Result<i64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn float_value(&self, _: &str, _: &str, _: &Attributes) -> Result<f64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn string_value(&self, _: &str, _: &str, _: &Attributes) -> Result<String, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn json_value(&self, _: &str, _: &str, _: &Attributes) -> Result<Value, Unresolved> {
        Err(Unresolved::NoAssignment)
    }
}

#[tokio::test]
async fn shared_hidden_path_only_dispatches_and_advertises_enabled_methods() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let org = pplx_space_accounts_store::organizations::get_organization(&db.pool, org_id)
        .await?
        .expect("seed organization");
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.native_hidden_operations = HiddenOperationsGate::listing(EnabledOrgs::None);
    let only = |operation: NativeOperation| {
        FeatureFlagClient::from_provider(Targeted {
            flag: SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(),
            subject: org_id.to_string(),
            operation_id: operation.operation_id(),
        })
    };

    // Use independent hidden IDs so this dispatch check doesn't depend on
    // the handlers or the resource's current state.
    let read = axum::routing::get(|| async { "read" });
    let remove = axum::routing::delete(|| async { "removed" });
    let gated = gated_methods(vec![
        (native::LIST_SNAPSHOTS, read.clone()),
        (native::GET_SNAPSHOT, remove.clone()),
    ]);
    let without_org = gated
        .clone()
        .with_state::<()>(state.clone())
        .oneshot(Request::new(Body::empty()))
        .await?;
    assert_eq!(without_org.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let public = |router: Router| {
        router
            .fallback(super::super::error::public_route_not_found)
            .layer(axum::middleware::from_fn(
                super::super::error::normalize_public_error_response,
            ))
            .layer(axum::middleware::from_fn(
                pplx_space_public_api_http::with_public_request_id,
            ))
            .layer(axum::Extension(AuthOrg(org.clone())))
    };
    let both = FeatureFlagClient::fixed_bools([(SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(), true)]);
    for (case, flags, oracle) in [
        ("none", FeatureFlagClient::disabled(), Router::new()),
        (
            "GET",
            only(native::LIST_SNAPSHOTS),
            Router::new().route("/shared", read.clone()),
        ),
        (
            "DELETE",
            only(native::GET_SNAPSHOT),
            Router::new().route("/shared", remove.clone()),
        ),
        (
            "both",
            both,
            Router::new()
                .route("/shared", read)
                .route("/shared", remove),
        ),
    ] {
        state.feature_flags = flags;
        let actual = public(
            Router::new()
                .route("/shared", gated.clone())
                .with_state(state.clone()),
        );
        let expected = public(oracle);
        for method in [
            Method::GET,
            Method::HEAD,
            Method::DELETE,
            Method::POST,
            Method::PATCH,
            Method::OPTIONS,
        ] {
            let request = || {
                Request::builder()
                    .uri("/shared")
                    .method(method.clone())
                    .header("x-request-id", "req-hidden")
                    .body(Body::empty())
            };
            let got = actual.clone().oneshot(request()?).await?;
            let want = expected.clone().oneshot(request()?).await?;
            assert_eq!(got.status(), want.status(), "{method} with {case}");
            assert_eq!(got.headers()["x-request-id"], "req-hidden");
            for name in ["allow", "content-type", "x-request-id"] {
                assert_eq!(
                    got.headers().get(name),
                    want.headers().get(name),
                    "{name} for {method} with {case}"
                );
            }
            assert_eq!(
                axum::body::to_bytes(got.into_body(), 65536).await?,
                axum::body::to_bytes(want.into_body(), 65536).await?,
                "body for {method} with {case}"
            );
        }
    }
    Ok(())
}

/// The read and the delete of a volume share one path and are hidden apart.
/// For each set of enabled operations, every method on the item answers as
/// a router that mounts only the enabled ones: same status, same `Allow`,
/// same body.
#[tokio::test]
async fn volume_methods_match_mounting_only_the_enabled_operations() -> TestDbResult<()> {
    use super::super::{mount, native_router, volumes};
    use pplx_space_public_api::PublicVolumeId;

    let db = pg_test_db().await?;
    let mut state = volumes::tests::volume_test_state(&db, KEY).await?;
    let id = PublicVolumeId::new();
    let only = |op: NativeOperation| {
        FeatureFlagClient::from_provider(Targeted {
            flag: SPACE_NATIVE_VOLUME_OPERATIONS_FLAG.key(),
            subject: OrgId::from_uuid(SEED_ORG_ID).to_string(),
            operation_id: op.operation_id(),
        })
    };
    let get = mount(native::GET_VOLUME, volumes::get_volume);
    let delete = mount(native::DELETE_VOLUME, volumes::delete_volume);
    for (case, flags, enabled) in [
        ("none", FeatureFlagClient::disabled(), vec![]),
        ("GET", only(native::GET_VOLUME), vec![get.clone()]),
        ("DELETE", only(native::DELETE_VOLUME), vec![delete.clone()]),
        (
            "both",
            FeatureFlagClient::fixed_bools([(SPACE_NATIVE_VOLUME_OPERATIONS_FLAG.key(), true)]),
            vec![get, delete],
        ),
    ] {
        state.native_hidden_operations = HiddenOperationsGate::listing(EnabledOrgs::None);
        state.feature_flags = flags;
        let actual = app(state.clone());
        // An empty reference mount takes the ordinary unknown-path fallback.
        state.feature_flags =
            FeatureFlagClient::fixed_bools([(SPACE_NATIVE_VOLUME_OPERATIONS_FLAG.key(), true)]);
        let reference = native_router(state.clone(), enabled);
        let expected = ROOTS
            .into_iter()
            .fold(Router::new(), |router, root| {
                router.nest(root, reference.clone())
            })
            .with_state::<()>(state.clone());
        for root in ROOTS {
            let uri = format!("{root}/volumes/{id}");
            for method in [
                Method::GET,
                Method::HEAD,
                Method::DELETE,
                Method::POST,
                Method::PATCH,
                Method::OPTIONS,
            ] {
                let request = || {
                    Request::builder()
                        .uri(&uri)
                        .method(method.clone())
                        .header("authorization", format!("Bearer {KEY}"))
                        .header("x-request-id", "req-hidden")
                        .body(Body::empty())
                };
                let got = actual.clone().oneshot(request()?).await?;
                let want = expected.clone().oneshot(request()?).await?;
                assert_eq!(got.status(), want.status(), "{root} {method} with {case}");
                assert_eq!(got.headers()["x-request-id"], "req-hidden");
                for header in ["allow", "content-type", "x-request-id"] {
                    assert_eq!(
                        got.headers().get(header),
                        want.headers().get(header),
                        "{header} for {root} {method} with {case}"
                    );
                }
                assert_eq!(
                    axum::body::to_bytes(got.into_body(), 65536).await?,
                    axum::body::to_bytes(want.into_body(), 65536).await?,
                    "body for {root} {method} with {case}"
                );
            }
        }
    }
    Ok(())
}

fn owner_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(FEDERATED_ORG_ID_HEADER, FEDERATED_ORG.parse().unwrap());
    headers.insert(FEDERATED_USER_ID_HEADER, "101".parse().unwrap());
    headers
}

/// A local caller in the integration key's own org, and a federated end user
/// the same key asserts, each with a sandbox of their own.
struct Fixture {
    _db: TestDb,
    app: Router,
    local_sandbox: String,
    federated_sandbox: String,
}

impl Fixture {
    /// `gate` and `flags` are handed the federated caller's effective org,
    /// which only exists once that caller has made a request.
    async fn new(
        gate: impl FnOnce(OrgId) -> HiddenOperationsGate,
        flags: impl FnOnce(OrgId) -> FeatureFlagClient,
    ) -> TestDbResult<Self> {
        let db = pg_test_db().await?;
        sqlx::query(sql!(
            "INSERT INTO api_keys (
                 id, org_id, name, key_hash, allowed_surfaces, federated_owner_assertions_enabled
             ) VALUES ($1, $2, 'hidden-operations-test', $3, ARRAY['native'], TRUE)"
        ))
        .bind(Uuid::now_v7())
        .bind(SEED_ORG_ID)
        .bind(crate::auth::hash_token(KEY))
        .execute(&db.pool)
        .await?;
        let mut state = AppState::from_pool(db.pool.clone()).await?;
        state.federated_identity = crate::federated_identity::FederatedIdentityConfig {
            enabled: true,
            policy: crate::federated_identity::FederatedIdentityPolicy::parse(
                Some("test-issuer"),
                None,
                Some(r#"["0"]"#),
            )?,
        };
        let local_sandbox = Self::seed(&state, &HeaderMap::new()).await?;
        let mut grant = owner_headers();
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        grant.insert(FEDERATED_SERVICE_GRANT_HEADER, "opaque-grant".parse()?);
        grant.insert(
            FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER,
            (now + 3600).to_string().parse()?,
        );
        grant.insert(
            FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER,
            now.to_string().parse()?,
        );
        let federated_sandbox = Self::seed(&state, &grant).await?;
        let federated_org = pplx_space_sandbox_store::debug_reads::record(
            &db.pool,
            federated_sandbox.parse::<PublicSandboxId>()?.into(),
        )
        .await?
        .ok_or("the federated sandbox is recorded")?
        .org_id
        .ok_or("the federated sandbox has an org")?;
        assert_ne!(federated_org, OrgId::from_uuid(SEED_ORG_ID));
        state.native_hidden_operations = gate(federated_org);
        state.feature_flags = flags(federated_org);
        Ok(Self {
            _db: db,
            app: app(state),
            local_sandbox,
            federated_sandbox,
        })
    }

    /// Admit a create as `headers` names the caller, and record its sandbox
    /// as started.
    async fn seed(state: &AppState, headers: &HeaderMap) -> TestDbResult<String> {
        let (status, _, created) = send(
            &app(state.clone()),
            Method::POST,
            "/v1/sandboxes",
            headers,
            json!({"template": "seed:latest"}),
        )
        .await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{created}");
        let sandbox_id: PublicSandboxId = created["sandbox_id"].as_str().unwrap().parse()?;
        let operation_id: pplx_space_public_api::OperationId =
            created["operation_id"].as_str().unwrap().parse()?;
        // The create's insert, then its finalize on a Direct node.
        let operation =
            pplx_space_public_operation_store::operations::fetch_admin(&state.pool, operation_id)
                .await?
                .ok_or("the create is recorded")?
                .operation;
        let id = pplx_space_sandbox_model::SandboxId::from(sandbox_id);
        pplx_space_sandbox_store::insert_unplaced(
            &state.pool,
            &pplx_space_sandbox_store::SandboxCreate {
                id,
                name: None,
                user_id: operation.actor_user_id.ok_or("the create has an actor")?,
                org_id: operation.org_id,
                managed_by: "space",
                template: "seed",
                content_hash: "hash-seed",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
                env: &BTreeMap::new(),
                metadata: &BTreeMap::new(),
                auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
                network_policy_override_json: Some(&serde_json::to_value(
                    pplx_space_net_common::NetworkPolicyV1::default(),
                )?),
                egress_profiles: &[],
                activating_client_id: None,
            },
            false,
            None,
            0,
        )
        .await?;
        let node = pplx_space_accounts::NodeId::new();
        pplx_space_node_registration_store::direct::registry::register_node(
            &state.pool,
            node,
            &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
                address: Some("127.0.0.1"),
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by: pplx_space_node_model::NodeManagedBy::Space,
                state: Some("registered"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        if !pplx_space_sandbox_store::create::finalize_created(
            &state.pool,
            id,
            "started",
            "on_node",
            Some(node),
            true,
            None,
        )
        .await?
        {
            return Err("the create's finalize was refused".into());
        }
        Ok(sandbox_id.to_string())
    }
}

fn app(state: AppState) -> Router {
    ROOTS
        .into_iter()
        .fold(Router::new(), |router, root| {
            router.nest(root, crate::routes::public::v1_router(state.clone()))
        })
        .with_state(state)
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    headers: &HeaderMap,
    body: Value,
) -> TestDbResult<(StatusCode, HeaderMap, Value)> {
    let mut request = Request::builder()
        .method(method.clone())
        .uri(path)
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .header("idempotency-key", format!("key-{method}-{path}"))
        .header("x-request-id", "req-hidden");
    request.headers_mut().unwrap().extend(headers.clone());
    let response = app
        .clone()
        .oneshot(request.body(Body::from(serde_json::to_vec(&body)?))?)
        .await?;
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body)?
    };
    Ok((status, headers, body))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Caller {
    Local,
    Federated,
}

type GateFor = Box<dyn Fn(OrgId) -> HiddenOperationsGate>;
type FlagsFor = Box<dyn Fn(OrgId) -> FeatureFlagClient>;
type Enabled = fn(Caller, NativeOperation) -> bool;

#[rstest::rstest]
#[case::nothing_enabled(
    "nothing enabled",
    Box::new(|_| HiddenOperationsGate::default()),
    Box::new(|_| FeatureFlagClient::disabled()),
    |_, _| false
)]
#[case::an_unrelated_org_listed(
    "an unrelated org listed",
    Box::new(|_| HiddenOperationsGate::listing(EnabledOrgs::Listed(BTreeSet::from([OrgId::from_uuid(Uuid::from_u128(2))])))),
    Box::new(|_| FeatureFlagClient::disabled()),
    |_, _| false
)]
// The key's own org owns only the key's local data, not its end users'.
#[case::the_integration_keys_org_listed(
    "the integration key's org listed",
    Box::new(|_| HiddenOperationsGate::listing(EnabledOrgs::Listed(BTreeSet::from([OrgId::from_uuid(SEED_ORG_ID)])))),
    Box::new(|_| FeatureFlagClient::disabled()),
    |caller, _| caller == Caller::Local
)]
#[case::the_federated_owners_org_listed(
    "the federated owner's org listed",
    Box::new(|federated: OrgId| HiddenOperationsGate::listing(EnabledOrgs::Listed(BTreeSet::from([federated])))),
    Box::new(|_| FeatureFlagClient::disabled()),
    |caller, _| caller == Caller::Federated
)]
#[case::every_org(
    "every org",
    Box::new(|_| HiddenOperationsGate::listing(EnabledOrgs::All)),
    Box::new(|_| FeatureFlagClient::disabled()),
    |_, _| true
)]
#[case::the_flag_on_for_everyone(
    "the flag on for everyone",
    Box::new(|_| HiddenOperationsGate::default()),
    Box::new(|_| {
        FeatureFlagClient::fixed_bools([(SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(), true)])
    }),
    |_, _| true
)]
#[case::the_flag_targeting_the_federated_orgs_snapshot_list(
    "the flag targeting the federated org's snapshot list",
    Box::new(|_| HiddenOperationsGate::default()),
    Box::new(|federated: OrgId| {
        FeatureFlagClient::from_provider(Targeted {
            flag: SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(),
            subject: federated.to_string(),
            operation_id: native::LIST_SNAPSHOTS.operation_id(),
        })
    }),
    |caller, operation| caller == Caller::Federated && operation == native::LIST_SNAPSHOTS
)]
#[tokio::test]
async fn hidden_operations_answer_as_nonexistent_unless_the_effective_org_is_enabled(
    #[case] case: &str,
    #[case] gate: GateFor,
    #[case] flags: FlagsFor,
    #[case] enabled: Enabled,
    #[values(Caller::Local, Caller::Federated)] caller: Caller,
) -> TestDbResult<()> {
    let fixture = Fixture::new(gate, flags).await?;
    let (headers, own, foreign) = match caller {
        Caller::Local => (
            HeaderMap::new(),
            &fixture.local_sandbox,
            &fixture.federated_sandbox,
        ),
        Caller::Federated => (
            owner_headers(),
            &fixture.federated_sandbox,
            &fixture.local_sandbox,
        ),
    };
    let app = &fixture.app;
    let ids = [own.as_str(), "not-a-sandbox-id", foreign.as_str()];
    for root in ROOTS {
        let case = format!("{case}: {caller:?} under {root}");

        // A route only a hidden operation owns answers, for every
        // method and every id, as a route that does not exist,
        // headers included: no `Allow` naming the hidden method.
        let visible = enabled(caller, native::LIST_SNAPSHOTS);
        for (method, id, visible_status) in [
            (Method::GET, ids[0], StatusCode::OK),
            (Method::GET, ids[1], StatusCode::BAD_REQUEST),
            (Method::GET, ids[2], StatusCode::NOT_FOUND),
            (Method::HEAD, ids[0], StatusCode::OK),
            (Method::OPTIONS, ids[0], StatusCode::METHOD_NOT_ALLOWED),
            (Method::POST, ids[0], StatusCode::METHOD_NOT_ALLOWED),
        ] {
            let path = format!("{root}/sandboxes/{id}/snapshots");
            let answer = send(app, method.clone(), &path, &headers, Value::Null).await?;
            if visible {
                assert_eq!(
                    answer.0, visible_status,
                    "{case}: {method} {path}: {answer:?}"
                );
            } else {
                let unmounted = format!("{root}/sandboxes/{id}/no-such-route");
                let absent = send(app, method.clone(), &unmounted, &headers, Value::Null).await?;
                assert_eq!(absent.0, StatusCode::NOT_FOUND, "{case}: {absent:?}");
                assert_eq!(answer, absent, "{case}: {method} {path}");
            }
        }

        // A hidden action answers, for every id, as an unknown one.
        let visible = enabled(caller, native::ROLLBACK_SANDBOX);
        for id in ids {
            let path = format!("{root}/sandboxes/{id}:rollback");
            let body = json!({"snapshot_name": "s"});
            let answer = send(app, Method::POST, &path, &headers, body.clone()).await?;
            if visible && id == own.as_str() {
                assert_eq!(answer.0, StatusCode::ACCEPTED, "{case}: {path}: {answer:?}");
            } else {
                let unknown = format!("{root}/sandboxes/{id}:no_such_action");
                let absent = send(app, Method::POST, &unknown, &headers, body).await?;
                assert_ne!(absent.0, StatusCode::ACCEPTED, "{case}: {absent:?}");
                assert_eq!(answer, absent, "{case}: {path}");
            }
        }
    }

    // Visible incubating actions on the same mount are served
    // regardless: `:resume` and `:restore` reach transitions `:wake`
    // already offers, and `:disable_snapshots` is the off switch for
    // a schedule enabled before the gate.
    for action in ["stop", "resume", "restore", "disable_snapshots"] {
        let path = format!("/v1/sandboxes/{own}:{action}");
        let answer = send(app, Method::POST, &path, &headers, Value::Null).await?;
        assert_eq!(
            answer.0,
            StatusCode::ACCEPTED,
            "{case}: {caller:?}: {path}: {answer:?}"
        );
    }
    Ok(())
}

/// The full document lists hidden operations, so it needs the same
/// credentials as `/v1`; the default one stays public. It reads no tenant
/// data, so a service credential that resolves no actor may fetch it too.
#[tokio::test]
async fn only_the_full_contract_requires_authentication() -> TestDbResult<()> {
    const ACTORLESS_KEY: &str = "hidden-operations-docs-actorless-key";
    let db = pg_test_db().await?;
    // The second seeded org has no users, so its key resolves no actor. Each
    // key's creator is gone, as `api_keys.created_by` is `ON DELETE SET NULL`.
    for (key, org) in [(KEY, SEED_ORG_ID), (ACTORLESS_KEY, Uuid::from_u128(2))] {
        use pplx_space_accounts_store::{
            ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users,
        };
        let org = OrgId::from_uuid(org);
        let creator = pplx_space_accounts::UserId::new();
        users::create_user(
            &db.pool,
            NewUser {
                id: creator,
                email: format!("docs-key-creator-{creator}@space.invalid"),
                password_hash: "unused".to_string(),
                display_name: "Key Creator".to_string(),
                org_id: org,
                role: UserRole::Member,
            },
        )
        .await?;
        api_keys::create_api_key(
            &db.pool,
            CreateApiKey {
                id: pplx_space_accounts::ApiKeyId::from_uuid(Uuid::now_v7()),
                org_id: org,
                name: "hidden-operations-docs-test",
                key_hash: &crate::auth::hash_token(key),
                created_by: creator,
                allowed_surfaces: &[ApiSurface::Native],
            },
        )
        .await?;
        users::delete_user(&db.pool, creator)
            .await?
            .then_some(())
            .ok_or("the key's creator is deleted")?;
    }
    let app = crate::routes::router(AppState::from_pool(db.pool.clone()).await?);
    let operations = |document: &Value| {
        document["paths"]
            .as_object()
            .expect("paths should be an object")
            .values()
            .flat_map(|item| item.as_object().expect("path item").values())
            .filter(|operation| operation.get("operationId").is_some())
            .count()
    };
    let get = async |path: String, token: Option<&str>| -> TestDbResult<(StatusCode, Value)> {
        let mut request = Request::builder().uri(path);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = app.clone().oneshot(request.body(Body::empty())?).await?;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024 * 1024).await?;
        Ok((status, serde_json::from_slice(&body)?))
    };
    for root in ["", "/api"] {
        let (status, default) = get(format!("{root}/openapi.json"), None).await?;
        assert_eq!(status, StatusCode::OK, "{root}/openapi.json");
        let (status, body) = get(format!("{root}/openapi-full.json"), None).await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{root}: {body}");
        assert_eq!(body["code"], "unauthorized", "{root}: {body}");
        for key in [KEY, ACTORLESS_KEY] {
            let (status, full) = get(format!("{root}/openapi-full.json"), Some(key)).await?;
            assert_eq!(
                status,
                StatusCode::OK,
                "{root}/openapi-full.json: {key}: {full}"
            );
            assert_eq!(operations(&full), NATIVE_V1_OPERATIONS.len(), "{root}");
            assert!(operations(&default) < operations(&full), "{root}");
        }
        // The marker the documents set does not leak to `/v1`.
        let (status, body) = get(format!("{root}/v1/templates"), Some(ACTORLESS_KEY)).await?;
        assert_eq!(status, StatusCode::FORBIDDEN, "{root}/v1/templates: {body}");
    }
    Ok(())
}
