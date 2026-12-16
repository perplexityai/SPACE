use std::collections::BTreeMap;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request};
use pplx_space_accounts::OrgId;
use pplx_space_content_digest::Digest;
use pplx_space_node_model::SubstrateKind;
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicy;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use sqlx::PgPool;
use time::OffsetDateTime;
use tower::ServiceExt;
use uuid::Uuid;

use super::*;

use crate::routes::admin::test_fixtures::{
    Fixture, TestResult, assert_error_contains, postgres_fixture, seed_node, seed_session,
    seed_user,
};

/// The managing org the migrations seed.
const SEED_ORG: Uuid = Uuid::from_u128(0x1);
/// A user of [`SEED_ORG`] the migrations seed.
const SEED_USER: Uuid = Uuid::from_u128(0x10);

fn environment(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

fn observation(
    allowed: &[EnvironmentReference],
    default: Option<EnvironmentReference>,
    legacy_unbound_allowed: bool,
) -> ExecutionPolicyObservation {
    ExecutionPolicyObservation::new(
        1,
        allowed.to_vec(),
        default,
        legacy_unbound_allowed,
        None,
        false,
    )
    .expect("valid observation")
}

/// An observation from a node that applied cluster policy `generation`.
fn applied_observation(
    allowed: &[EnvironmentReference],
    default: Option<EnvironmentReference>,
    generation: u64,
) -> ExecutionPolicyObservation {
    ExecutionPolicyObservation::new(2, allowed.to_vec(), default, false, Some(generation), false)
        .expect("valid applied observation")
}

fn policy(
    default: Option<EnvironmentReference>,
    states: &[(EnvironmentReference, RuntimeEnvironmentState)],
    legacy_unbound_allowed: Option<bool>,
) -> RuntimeEnvironmentPolicy {
    RuntimeEnvironmentPolicy {
        generation: 7,
        default_environment: default,
        legacy_unbound_allowed,
        environments: states.iter().copied().collect(),
    }
}

#[test]
fn conformance_compares_the_published_policy_with_the_cluster_policy() {
    use RuntimeEnvironmentState::{Allowed, Blocked, Deprecated};
    let (e0, e1, e2) = (environment(0), environment(1), environment(2));
    let cluster = policy(
        Some(e1),
        &[(e0, Deprecated), (e1, Allowed), (e2, Blocked)],
        Some(false),
    );

    assert_eq!(conformance(&cluster, None), NodePolicyConformance::Unknown);
    // Exactly the executing set.
    assert_eq!(
        conformance(&cluster, Some(&observation(&[e0, e1], Some(e1), false))),
        NodePolicyConformance::Conforms
    );
    // A build that certifies less narrows further, which still conforms.
    assert_eq!(
        conformance(&cluster, Some(&observation(&[e1], Some(e1), false))),
        NodePolicyConformance::Conforms
    );
    // Still executing a blocked environment, on the old default.
    assert_eq!(
        conformance(&cluster, Some(&observation(&[e0, e2], Some(e0), false))),
        NodePolicyConformance::Diverges {
            default_differs: true,
            executes_outside_policy: vec![e2],
            allows_revoked_legacy_unbound: false,
        }
    );
    // An environment with no state row doesn't execute either.
    let e3 = environment(3);
    assert_eq!(
        conformance(&cluster, Some(&observation(&[e1, e3], Some(e1), false))),
        NodePolicyConformance::Diverges {
            default_differs: false,
            executes_outside_policy: vec![e3],
            allows_revoked_legacy_unbound: false,
        }
    );
    assert_eq!(
        conformance(&cluster, Some(&observation(&[e1], Some(e1), true))),
        NodePolicyConformance::Diverges {
            default_differs: false,
            executes_outside_policy: vec![],
            allows_revoked_legacy_unbound: true,
        }
    );
}

#[test]
fn without_a_cluster_default_only_a_revoked_legacy_permission_can_diverge() {
    let (e0, e1) = (environment(0), environment(1));
    // A deprecated state with no default narrows nothing on a node.
    let bootstrap = policy(None, &[(e1, RuntimeEnvironmentState::Deprecated)], None);
    for published in [
        observation(&[e0], Some(e0), false),
        observation(&[e0, e1], Some(e0), true),
        observation(&[], None, false),
    ] {
        assert_eq!(
            conformance(&bootstrap, Some(&published)),
            NodePolicyConformance::Conforms
        );
    }

    // The cluster can't grant the legacy permission: a node that keeps
    // refusing it is stricter, not divergent.
    let granted = policy(None, &[], Some(true));
    assert_eq!(
        conformance(&granted, Some(&observation(&[e0], Some(e0), false))),
        NodePolicyConformance::Conforms
    );
    let revoked = policy(None, &[], Some(false));
    assert_eq!(
        conformance(&revoked, Some(&observation(&[e0], Some(e0), false))),
        NodePolicyConformance::Conforms
    );
    assert_eq!(
        conformance(&revoked, Some(&observation(&[e0], Some(e0), true))),
        NodePolicyConformance::Diverges {
            default_differs: false,
            executes_outside_policy: vec![],
            allows_revoked_legacy_unbound: true,
        }
    );
}

#[test]
fn an_applied_policy_without_the_cluster_default_diverges() {
    use RuntimeEnvironmentState::Allowed;
    let (e0, e1) = (environment(0), environment(1));
    let cluster = policy(Some(e1), &[(e0, Allowed), (e1, Allowed)], None);
    // Schema 2 allows no default: the node refused the cluster's.
    assert_eq!(
        conformance(&cluster, Some(&applied_observation(&[e0], None, 7))),
        NodePolicyConformance::Diverges {
            default_differs: true,
            executes_outside_policy: vec![],
            allows_revoked_legacy_unbound: false,
        }
    );
    // A node that can't read the policy it persisted refuses everything, which
    // says nothing of what it would enforce: unknown, with or without a default.
    let unreadable = ExecutionPolicyObservation::new(2, vec![], None, false, None, true)
        .expect("valid unreadable observation");
    assert_eq!(
        conformance(&cluster, Some(&unreadable)),
        NodePolicyConformance::Unknown
    );
    assert_eq!(
        conformance(&policy(None, &[], None), Some(&unreadable)),
        NodePolicyConformance::Unknown
    );
    assert_eq!(
        conformance(&cluster, Some(&applied_observation(&[e0, e1], Some(e1), 7))),
        NodePolicyConformance::Conforms
    );
}

#[test]
fn conformance_serializes_as_a_tagged_flat_object() {
    let value = serde_json::to_value(NodePolicyConformance::Diverges {
        default_differs: true,
        executes_outside_policy: vec![environment(2)],
        allows_revoked_legacy_unbound: false,
    })
    .unwrap();
    assert_eq!(
        value,
        json!({
            "conformance": "diverges",
            "default_differs": true,
            "executes_outside_policy": [environment(2).to_string()],
            "allows_revoked_legacy_unbound": false,
        })
    );
    assert_eq!(
        serde_json::to_value(NodePolicyConformance::Unknown).unwrap(),
        json!({"conformance": "unknown"})
    );
}

#[test]
fn a_binding_record_classifies_its_rows() {
    let e1 = environment(1);
    assert_eq!(
        binding(Some(&e1.to_string()), true, false),
        Binding::Bound(e1)
    );
    assert_eq!(binding(None, true, false), Binding::Unbound);
    assert_eq!(binding(None, false, false), Binding::Unrecorded);
    assert_eq!(binding(Some("sha256:nope"), true, false), Binding::Invalid);
    assert_eq!(binding(Some(""), true, false), Binding::Invalid);
    // Metadata the query found malformed is invalid, not legacy.
    assert_eq!(binding(None, true, true), Binding::Invalid);
}

fn release_row(
    environment_ref: Option<String>,
    in_use: bool,
    template_releases: i64,
) -> store::TemplateReleasePopulationRow {
    store::TemplateReleasePopulationRow {
        environment_ref,
        in_use,
        malformed: false,
        template_releases,
    }
}

fn sandbox_row(
    environment_ref: Option<String>,
    recorded: bool,
    lifecycle: &str,
    sandboxes: i64,
) -> store::SandboxPopulationRow {
    store::SandboxPopulationRow {
        environment_ref,
        recorded,
        lifecycle: lifecycle.to_owned(),
        // A recorded failed row is always runnable (live observation or
        // repair snapshot). An unrecorded one is runnable only with a live
        // execution, which the route tests cover; here it's the dead case.
        runnable: match lifecycle {
            "deleting" => false,
            "failed" => recorded,
            _ => true,
        },
        malformed: false,
        sandboxes,
    }
}

#[test]
fn population_adds_up_per_binding_and_lists_environments_without_work() {
    let (e0, e1, e2) = (environment(0), environment(1), environment(2));
    let population = Population::from_rows(
        vec![
            sandbox_row(Some(e1.to_string()), true, "started", 3),
            sandbox_row(Some(e1.to_string()), true, "suspended", 2),
            sandbox_row(Some(e0.to_string()), true, "stopped", 1),
            sandbox_row(None, true, "started", 4),
            sandbox_row(None, false, "creating", 5),
            sandbox_row(Some("garbage".into()), true, "paused", 6),
            // Never negative from `COUNT(*)`, and clamped if it somehow is.
            sandbox_row(None, true, "stopped", -1),
        ],
        vec![
            release_row(Some(e1.to_string()), true, 8),
            release_row(None, false, 9),
        ],
    );
    assert_eq!(population.environments[&e1].sandboxes, 5);
    assert_eq!(
        population.environments[&e1].sandboxes_by_lifecycle,
        BTreeMap::from([("started".into(), 3), ("suspended".into(), 2)])
    );
    assert_eq!(population.environments[&e1].template_releases, 8);
    assert_eq!(population.unbound.sandboxes, 4);
    assert_eq!(population.unbound.template_releases, 9);
    assert_eq!(population.unrecorded.sandboxes, 5);
    assert_eq!(population.invalid.sandboxes, 6);

    let cluster = policy(
        Some(e1),
        &[
            (e1, RuntimeEnvironmentState::Allowed),
            (e2, RuntimeEnvironmentState::Blocked),
        ],
        None,
    );
    let response = serde_json::to_value(population_response(&cluster, population)).unwrap();
    let environments = response["environments"].as_array().unwrap();
    let refs: Vec<_> = environments
        .iter()
        .map(|entry| entry["environment_ref"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(refs, [e0, e1, e2].map(|e| e.to_string()));
    // Work bound to an environment with no state row: listed, state null.
    assert_eq!(environments[0]["state"], Value::Null);
    assert_eq!(environments[0]["sandboxes"], 1);
    assert_eq!(environments[1]["state"], "allowed");
    assert_eq!(environments[1]["is_default"], true);
    // A state row with no work is still listed, at zero.
    assert_eq!(environments[2]["state"], "blocked");
    assert_eq!(environments[2]["sandboxes"], 0);
    assert_eq!(environments[2]["template_releases"], 0);
    assert_eq!(response["generation"], 7);
}

#[test]
fn a_block_counts_work_bound_to_it_and_sandboxes_whose_environment_is_unknown() {
    let (e0, e1) = (environment(0), environment(1));
    // Unused template releases with an unknown binding are reported, not
    // counted.
    let only_other = Population::from_rows(
        vec![sandbox_row(Some(e0.to_string()), true, "started", 2)],
        vec![
            release_row(None, false, 4),
            release_row(Some("x".into()), false, 1),
        ],
    );
    assert!(AtRisk::of_block(&only_other, e1).is_empty());
    assert!(!AtRisk::of_block(&only_other, e0).is_empty());

    for at_risk in [
        Population::from_rows(vec![sandbox_row(None, true, "stopped", 1)], vec![]),
        Population::from_rows(vec![sandbox_row(None, false, "started", 1)], vec![]),
        Population::from_rows(
            vec![sandbox_row(Some("x".into()), true, "stopped", 1)],
            vec![],
        ),
        Population::from_rows(vec![], vec![release_row(Some(e1.to_string()), true, 1)]),
    ] {
        assert!(!AtRisk::of_block(&at_risk, e1).is_empty(), "{at_risk:?}");
    }

    // An in-use release whose environment can't be told counts: new creates
    // from its tag may run on the environment that stops.
    for tagged in [
        Population::from_rows(vec![], vec![release_row(None, true, 1)]),
        Population::from_rows(vec![], vec![release_row(Some("x".into()), true, 1)]),
    ] {
        assert!(!AtRisk::of_block(&tagged, e1).is_empty(), "{tagged:?}");
    }
    assert!(
        AtRisk::of_block(
            &Population::from_rows(vec![], vec![release_row(None, false, 4)]),
            e1
        )
        .is_empty()
    );

    // A superseded release, untagged and unpooled, is reported, not counted.
    let superseded =
        Population::from_rows(vec![], vec![release_row(Some(e1.to_string()), false, 3)]);
    let at_risk = AtRisk::of_block(&superseded, e1);
    assert!(at_risk.is_empty(), "{at_risk:?}");
    assert_eq!(at_risk.bound.template_releases, 3);
    assert_eq!(superseded.environments[&e1].template_releases, 3);
}

#[test]
fn the_first_default_stops_every_environment_with_no_state() {
    let (e0, e1, e2, e3) = (
        environment(0),
        environment(1),
        environment(2),
        environment(3),
    );
    let population = Population::from_rows(
        vec![
            sandbox_row(Some(e0.to_string()), true, "started", 2),
            sandbox_row(Some(e1.to_string()), true, "started", 3),
            sandbox_row(Some(e2.to_string()), true, "stopped", 4),
            sandbox_row(Some(e3.to_string()), true, "paused", 1),
        ],
        vec![release_row(Some(e3.to_string()), true, 5)],
    );
    // E1 becomes the default and E2 is already allowed: E0 and E3 stop.
    let cluster = policy(None, &[(e2, RuntimeEnvironmentState::Allowed)], None);
    let at_risk = AtRisk::of_first_default(&population, &cluster, e1);
    assert_eq!(at_risk.environments, [e0, e3]);
    // A block left by direct SQL takes effect with the first default too.
    let stray_block = policy(
        None,
        &[
            (e0, RuntimeEnvironmentState::Allowed),
            (e2, RuntimeEnvironmentState::Blocked),
            (e3, RuntimeEnvironmentState::Allowed),
        ],
        None,
    );
    assert_eq!(
        AtRisk::of_first_default(&population, &stray_block, e1).environments,
        [e2]
    );
    assert_eq!(at_risk.bound.sandboxes, 3);
    assert_eq!(
        at_risk.bound.sandboxes_by_lifecycle,
        BTreeMap::from([("paused".into(), 1), ("started".into(), 2)])
    );
    assert_eq!(at_risk.bound.template_releases, 5);
    assert!(!at_risk.is_empty());

    // With every environment that has work given a state, nothing stops.
    let stated = policy(
        None,
        &[
            (e0, RuntimeEnvironmentState::Allowed),
            (e2, RuntimeEnvironmentState::Allowed),
            (e3, RuntimeEnvironmentState::Deprecated),
        ],
        None,
    );
    let at_risk = AtRisk::of_first_default(&population, &stated, e1);
    assert!(at_risk.environments.is_empty());
    assert!(at_risk.is_empty());
}

#[test]
fn sandboxes_that_cant_run_are_reported_but_never_gate() {
    let (e0, e1) = (environment(0), environment(1));
    let dead = Population::from_rows(
        vec![
            sandbox_row(Some(e0.to_string()), true, "deleting", 2),
            sandbox_row(None, false, "deleting", 1),
            sandbox_row(Some("x".into()), true, "deleting", 1),
        ],
        vec![],
    );
    let at_risk = AtRisk::of_block(&dead, e0);
    assert!(at_risk.is_empty(), "{at_risk:?}");
    // Reported all the same, for an operator deciding on `strand`.
    assert_eq!(at_risk.environments, [e0]);
    assert_eq!(at_risk.bound.sandboxes, 2);
    assert_eq!(at_risk.unrecorded.sandboxes, 1, "still reported");
    assert_eq!(at_risk.unrecorded.sandboxes_not_runnable, 1);

    // A runnable one next to dead ones still gates. (Which lifecycles can
    // run is the query's rule; the population route test covers it.)
    let mixed = Population::from_rows(
        vec![
            sandbox_row(Some(e0.to_string()), true, "deleting", 2),
            sandbox_row(Some(e0.to_string()), true, "stopped", 1),
        ],
        vec![],
    );
    assert_eq!(AtRisk::of_block(&mixed, e0).environments, [e0]);
    assert!(!AtRisk::of_block(&mixed, e0).is_empty());
    assert!(AtRisk::of_block(&mixed, e1).is_empty());
}

#[test]
fn an_unknown_state_names_every_accepted_one() {
    for state in RuntimeEnvironmentState::ALL {
        assert_eq!(parse_state(state.as_str()).ok(), Some(state));
    }
    let (status, _) = parse_state("Blocked").unwrap_err();
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[test]
fn a_snapshot_is_stale_from_its_stale_after() {
    let now = OffsetDateTime::now_utc();
    assert!(status_fresh(now + time::Duration::SECOND, now));
    assert!(!status_fresh(now, now));
    assert!(!status_fresh(now - time::Duration::SECOND, now));
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_read_is_retryable_only_when_it_lost_a_race() -> TestResult {
    use pplx_space_db_test_fixtures::raise_sqlstate;
    let Some(db) = postgres_fixture().await? else {
        return Ok(());
    };
    for (sqlstate, expected) in [
        ("55P03", StatusCode::SERVICE_UNAVAILABLE),
        // A read wrote nothing, so it never gets the write-race 409.
        ("40P01", StatusCode::SERVICE_UNAVAILABLE),
        ("23505", StatusCode::INTERNAL_SERVER_ERROR),
    ] {
        let error = raise_sqlstate(&db.pool, sqlstate).await;
        assert_eq!(
            read_db_error(DbError::from(error)).status(),
            expected,
            "{sqlstate}"
        );
    }
    // Each `raise_sqlstate` fails a statement on the connection it borrows;
    // close the pool so nextest doesn't report them as leaked.
    db.pool.close().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// Route tests: the real admin router, session auth and audit middleware
// included, against a migrated database.

struct Harness {
    db: Fixture,
    app: Router,
    token: String,
    user_id: UserId,
}

async fn insert_session_user(
    pool: &PgPool,
    role: pplx_space_accounts_store::UserRole,
) -> TestResult<(UserId, String)> {
    let user_id = seed_user(pool, OrgId::from_uuid(SEED_ORG), role, "runtime env tests")
        .await?
        .id;
    Ok((user_id, seed_session(pool, user_id).await?))
}

async fn harness() -> TestResult<Option<Harness>> {
    let Some(db) = postgres_fixture().await? else {
        return Ok(None);
    };
    harness_on(db).await
}

/// A harness whose pool fits a test holding a transaction open while a
/// request runs: the default pool has two connections.
async fn harness_with_connections(max_connections: u32) -> TestResult<Option<Harness>> {
    let Some(db) =
        pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(max_connections).await?
    else {
        return Ok(None);
    };
    harness_on(db).await
}

async fn harness_on(db: Fixture) -> TestResult<Option<Harness>> {
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    harness_with_state(db, state).await
}

/// A harness on a deployment whose creates boot the twin they resolve to: a
/// Kubernetes substrate with the environment placement gate `on`.
#[cfg(feature = "kubernetes")]
async fn harness_booting_twins() -> TestResult<Option<Harness>> {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        mock_kubernetes_client, substrate_with_store_and_client,
    };
    let Some(db) = postgres_fixture().await? else {
        return Ok(None);
    };
    let mut kubernetes = substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(std::sync::Arc::default()),
    );
    kubernetes.k8s.environment_placement =
        crate::controllers::substrate::environment_placement::EnvironmentPlacementGate::On;
    let substrate = crate::controllers::substrate::Substrate::from_kubernetes(kubernetes);
    assert!(substrate.boots_template_twins());
    let mut state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    state.sandbox_controller = crate::controllers::sandbox::SandboxController::new(substrate);
    harness_with_state(db, state).await
}

async fn harness_with_state(db: Fixture, state: AppState) -> TestResult<Option<Harness>> {
    let (user_id, token) = insert_session_user(
        &db.pool,
        pplx_space_accounts_store::UserRole::OrganizationAdmin,
    )
    .await?;
    let app = crate::routes::admin::shared_host_router(state.clone()).with_state(state);
    Ok(Some(Harness {
        db,
        app,
        token,
        user_id,
    }))
}

impl Harness {
    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        call(&self.app, &self.token, method, path, body).await
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.call(Method::GET, path, None).await
    }

    async fn put(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.call(Method::PUT, path, Some(body)).await
    }

    async fn set_default(&self, environment: EnvironmentReference) -> (StatusCode, Value) {
        self.put(
            "/admin/api/v1/runtime-environments/default",
            json!({"environment_ref": environment.to_string(), "reason": "roll forward"}),
        )
        .await
    }

    async fn set_state(
        &self,
        environment: EnvironmentReference,
        body: Value,
    ) -> (StatusCode, Value) {
        self.put(&state_path(environment), body).await
    }

    async fn set_memory(
        &self,
        environment: EnvironmentReference,
        body: Value,
    ) -> (StatusCode, Value) {
        self.put(&memory_path(environment), body).await
    }

    async fn put_if_match(&self, path: &str, body: Value, if_match: &str) -> (StatusCode, Value) {
        call_with_if_match(
            &self.app,
            &self.token,
            Method::PUT,
            path,
            Some(body),
            Some(if_match),
        )
        .await
    }

    async fn generation(&self) -> TestResult<u64> {
        Ok(policy_store::get(&self.db.pool).await?.generation)
    }
}

fn state_path(environment: EnvironmentReference) -> String {
    format!("/admin/api/v1{}", state_path_suffix(environment))
}

fn memory_path(environment: EnvironmentReference) -> String {
    format!("/admin/api/v1/runtime-environments/{environment}/memory")
}

async fn call(
    app: &Router,
    token: &str,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_with_if_match(app, token, method, path, body, None).await
}

async fn call_with_if_match(
    app: &Router,
    token: &str,
    method: Method,
    path: &str,
    body: Option<Value>,
    if_match: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json");
    if let Some(if_match) = if_match {
        request = request.header("if-match", if_match);
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, value)
}

fn state_path_suffix(environment: EnvironmentReference) -> String {
    format!("/runtime-environments/{environment}/state")
}

/// Realistic execution metadata, bound to `environment` when given.
fn metadata(environment: Option<EnvironmentReference>) -> Value {
    let mut value = json!({
        "runtime": {"kind": "firecracker", "version": "1.15.1"},
        "guest": {"os": "linux", "architecture": "x86_64"},
        "state_format": {"format": "firecracker-snapshot", "version": "9.0.0"},
    });
    if let Some(environment) = environment {
        value["environment"] = json!(environment.to_string());
    }
    value
}

/// A `substrate` sandbox as a create inserts it: `creating` and unplaced.
async fn insert_creating(pool: &PgPool, substrate: SubstrateKind) -> TestResult<SandboxId> {
    use pplx_space_sandbox_store::create::{SandboxCreate, insert_unplaced};

    let sandbox_id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER),
            org_id: OrgId::from_uuid(SEED_ORG),
            managed_by: substrate.as_str(),
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(sandbox_id)
}

/// End `sandbox_id`'s create as `lifecycle` at `placement` on `node`, as the
/// create's finalize does.
async fn finalize_create(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    placement: &str,
    node: Option<NodeId>,
) -> TestResult {
    if !pplx_space_sandbox_store::create::finalize_created(
        pool, sandbox_id, lifecycle, placement, node, true, None,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the create's finalize was refused").into());
    }
    Ok(())
}

/// A Kubernetes sandbox created and started on `node`, as a create's insert
/// and its finalize leave it.
async fn create_started_sandbox(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    create_started_on(pool, SubstrateKind::Kubernetes, node).await
}

/// A `substrate` sandbox created and started on `node`.
async fn create_started_on(
    pool: &PgPool,
    substrate: SubstrateKind,
    node: NodeId,
) -> TestResult<SandboxId> {
    let sandbox_id = insert_creating(pool, substrate).await?;
    finalize_create(pool, sandbox_id, "started", "on_node", Some(node)).await?;
    Ok(sandbox_id)
}

/// Stamp `stamp`'s lifecycle onto `sandbox_id`, as the action dispatcher does
/// once the substrate call succeeds.
async fn stamp(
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

/// `node`'s publication of `sandbox_id` running, carrying
/// `execution_metadata`. The sandbox must be on `node`.
async fn publish_running(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node: NodeId,
    execution_metadata: Option<Value>,
) -> TestResult {
    publish(pool, sandbox_id, node, "running", None, execution_metadata).await
}

/// `node`'s publication of `sandbox_id` in `status` with `pid`, carrying
/// `execution_metadata`. The sandbox must be on `node`.
async fn publish(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node: NodeId,
    status: &str,
    pid: Option<i32>,
    execution_metadata: Option<Value>,
) -> TestResult {
    use pplx_space_sandbox_teardown::direct::observed_publication::{
        PublishedObservedState, write_published_observed_states,
    };

    let accepted = write_published_observed_states(
        pool,
        node,
        &[PublishedObservedState {
            sandbox_id,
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
            execution_metadata: execution_metadata.as_ref(),
            pid,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: None,
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
            execution_generation: None,
            pod_uid: None,
        }],
    )
    .await?;
    if accepted.is_empty() {
        return Err(format!("{node} may not publish sandbox {sandbox_id}").into());
    }
    Ok(())
}

/// A `full` snapshot of `sandbox_id`, `age_secs` old. `located` gives it the
/// storage location every uploaded snapshot has. The snapshot store stamps a
/// snapshot with the time it registers it, and these tests compare snapshot
/// ages with a sandbox's placement and lifecycle clocks, so the row is
/// written here with its age.
async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    (state, origin, age_secs, located): (&str, Option<&str>, i64, bool),
    execution_metadata: Option<Value>,
) -> TestResult<Option<Uuid>> {
    // An origin needs an artifact kind, and every origin but `fork` a local
    // artifact identity (`snapshots_artifact_identity_check`).
    let local_artifact_id = origin
        .filter(|origin| *origin != "fork")
        .map(|_| Uuid::now_v7());
    let snapshot_id = pplx_space_snapshot_test_fixtures::aged::insert_full_snapshot_with_metadata(
        pool,
        sandbox_id,
        state,
        origin,
        local_artifact_id.map(pplx_space_snapshot_model::LocalArtifactId::from_uuid),
        pplx_space_snapshot_test_fixtures::DbTime::seconds_ago(age_secs),
        execution_metadata,
    )
    .await?;
    if located {
        pplx_space_snapshot_test_fixtures::aged::insert_location_without_org(
            pool,
            snapshot_id,
            "s3://synthetic-bucket/snapshot",
        )
        .await?;
    }
    Ok(local_artifact_id)
}

/// Point `sandbox_id`'s current local artifact marker at a suspend artifact.
/// This is the Direct substrate's marker write; it stands in for the marker a
/// Kubernetes node's suspended report records (`ingest::finalize_suspended`
/// with a published artifact), which leaves the same row.
async fn mark_current_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    local_artifact_id: Uuid,
) -> TestResult {
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((
            pplx_space_snapshot_model::LocalArtifactId::from_uuid(local_artifact_id),
            pplx_space_snapshot_model::ArtifactKind::Full,
        )),
        pplx_space_snapshot_model::ArtifactOrigin::Suspend,
    )
    .await?;
    Ok(())
}

/// An ownerless template `name`, as release registration inserts one.
/// `false` when a template of that name exists.
async fn insert_template(pool: &PgPool, name: &str) -> TestResult<bool> {
    Ok(pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name,
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .is_some())
}

/// A release of template `name`, created if it's new. Returns the release id.
async fn insert_template_release(
    pool: &PgPool,
    name: &str,
    execution_metadata: Option<Value>,
) -> TestResult<Uuid> {
    let hash = format!("sha256:{}", Uuid::now_v7().simple());
    insert_template_release_hashed(pool, name, &hash, execution_metadata).await
}

/// [`insert_template_release`] under `hash`, as spelled.
async fn insert_template_release_hashed(
    pool: &PgPool,
    name: &str,
    hash: &str,
    execution_metadata: Option<Value>,
) -> TestResult<Uuid> {
    insert_template(pool, name).await?;
    Ok(
        pplx_space_template_release_store::registration::insert_release(
            &mut *pool.acquire().await?,
            name,
            "fc",
            hash,
            None,
            execution_metadata.as_ref(),
        )
        .await?
        .ok_or("the release was not registered")?
        .id,
    )
}

/// The twin of release `original` bound to `environment`, as a runtime
/// upgrade campaign inserts one: it gives the original a storage location and
/// copies it. Returns the twin's id.
async fn insert_twin(
    pool: &PgPool,
    original: Uuid,
    environment: EnvironmentReference,
) -> TestResult<Uuid> {
    use pplx_space_template_release_store::{
        InsertTwin, PartitionSelector, registration::insert_storage_location,
    };

    let location = format!("s3://synthetic-bucket/templates/{original}");
    insert_storage_location(pool, original, None, &location)
        .await?
        .ok_or("the original release is gone")?;
    let mut tx = pplx_space_postgres_pool::Db::from(pool.clone())
        .begin()
        .await?;
    let twin = pplx_space_template_release_store::insert_twin(
        &mut tx,
        original,
        PartitionSelector {
            environment,
            includes_unbound: false,
        },
        &metadata(Some(environment)),
        &[location],
    )
    .await?;
    tx.commit().await?;
    match twin {
        InsertTwin::Inserted(twin) => Ok(twin),
        other => Err(format!("no twin of {original} in {environment}: {other:?}").into()),
    }
}

/// Point `tag` of template `name` at `release`.
async fn tag_release(pool: &PgPool, release: Uuid, name: &str, tag: &str) -> TestResult {
    let tag = pplx_space_template_model::TemplateTag::parse(tag)?;
    if !pplx_space_template_store::release_tags::insert_if_absent(pool, release, name, &tag).await?
    {
        return Err(format!("{name} already has tag {}", tag.as_str()).into());
    }
    Ok(())
}

/// The warm-pool config pinning `release`: created, or updated in place when
/// the release already has one of this shape. Returns the config id.
async fn pool_release(pool: &PgPool, release: Uuid, enabled: bool) -> TestResult<Uuid> {
    Ok(
        pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
            &mut *pool.acquire().await?,
            release,
            &pplx_space_cluster_pool::ManualPoolConfigSpec {
                vcpu: 1,
                memory_mib: 512,
                disk_mib: None,
                reset_disk_to_template_default: false,
                target_ready_slots: 1,
                refill_per_tick: 1,
                max_warming_slots: 1,
                namespace: "synthetic",
                enabled,
                encryptable: false,
            },
        )
        .await?,
    )
}

/// `node_id`'s node-state publication carrying `execution_policy`, fresh for
/// an hour, or with `stale` a window already past.
async fn publish_policy(
    pool: &PgPool,
    node_id: NodeId,
    stale: bool,
    execution_policy: Option<&ExecutionPolicyObservation>,
) -> TestResult {
    use pplx_space_node_status_store::{
        EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
    };

    upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id,
            reported_window_secs: Some(if stale { -60.0 } else { 3600.0 }),
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy,
            default_window_secs: 3600.0,
            environment_refs: EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    // The publication writes nothing for a node that isn't registered.
    if pplx_space_node_status_store::status_summaries::<Value, Value>(pool, &[node_id])
        .await?
        .is_empty()
    {
        return Err(format!("node {node_id} is not registered").into());
    }
    Ok(())
}

mod memory;
mod nodes;
mod population;
mod reconcile;
mod restore_upgrade;
mod writes;
