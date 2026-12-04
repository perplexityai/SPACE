//! Postgres fixture for the admin store test suites.
//!
//! Thin shim over the workspace-shared `pplx-space-db-test-fixtures` crate:
//! [`postgres_fixture`] returns `Ok(None)` when no Docker daemon is reachable
//! so the suites skip silently (a green run that skipped these is not a green
//! run that exercised them — bring Docker up). The shared crate clones a
//! per-test database from a migrated template, so every `db/postgres`
//! migration (including the node-group tables) is already applied.

pub(super) use pplx_space_db_test_fixtures::TestDb as Fixture;

/// `Result` alias with a `()` default, matching the call sites' `-> TestResult`.
pub(super) type TestResult<T = ()> = pplx_space_db_test_fixtures::TestDbResult<T>;

/// Graceful fixture: `Ok(None)` when the Postgres testcontainer is
/// unavailable, otherwise a migrated per-test database. `Fixture.pool` is the
/// connection pool.
pub(super) async fn postgres_fixture() -> TestResult<Option<Fixture>> {
    pplx_space_db_test_fixtures::try_pg_test_db().await
}

/// The admin router behind its real auth and audit middleware, with three
/// callers: a managing-organization admin (the operator), an admin of a tenant
/// organization, and nobody.
pub(super) struct AdminRouterHarness {
    pub(super) db: Fixture,
    app: axum::Router,
    pub(super) operator: crate::models::User,
    pub(super) operator_token: String,
    pub(super) tenant_org: pplx_space_accounts::OrgId,
    pub(super) tenant_admin: pplx_space_accounts::UserId,
    pub(super) tenant_admin_token: String,
    pub(super) state: crate::routes::AppState,
}

/// The managing organization the migrations seed.
const MANAGING_ORG: uuid::Uuid = uuid::Uuid::from_u128(0x1);

pub(super) async fn admin_router_harness() -> TestResult<Option<AdminRouterHarness>> {
    admin_router_harness_with(|_| {}).await
}

/// [`admin_router_harness`] with `configure` applied to the router's state.
pub(super) async fn admin_router_harness_with(
    configure: impl FnOnce(&mut crate::routes::AppState),
) -> TestResult<Option<AdminRouterHarness>> {
    use pplx_space_accounts::OrgId;
    use pplx_space_accounts_store::UserRole;

    let Some(db) = postgres_fixture().await? else {
        return Ok(None);
    };
    let tenant_org = seed_org(&db.pool, "Tenant", "tenant").await?;
    let mut sessions = Vec::new();
    for org_id in [OrgId::from_uuid(MANAGING_ORG), tenant_org] {
        let user = seed_user(&db.pool, org_id, UserRole::OrganizationAdmin, "Admin").await?;
        let token = seed_session(&db.pool, user.id).await?;
        sessions.push((user, token));
    }
    let (tenant_admin, tenant_admin_token) = sessions.pop().expect("tenant session");
    let (operator, operator_token) = sessions.pop().expect("operator session");
    let tenant_admin = tenant_admin.id;
    let mut state = crate::routes::AppState::from_pool(db.pool.clone()).await?;
    configure(&mut state);
    let app = super::shared_host_router(state.clone()).with_state(state.clone());
    Ok(Some(AdminRouterHarness {
        db,
        app,
        operator,
        operator_token,
        tenant_org,
        tenant_admin,
        tenant_admin_token,
        state,
    }))
}

impl AdminRouterHarness {
    /// Send a request to `/admin/api/v1{path}` as `token`'s caller, or with
    /// no credential.
    pub(super) async fn call(
        &self,
        token: Option<&str>,
        method: axum::http::Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<serde_json::Value>,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        self.send(
            token,
            method,
            path,
            headers,
            body.map(|body| body.to_string()),
        )
        .await
    }

    /// [`Self::call`] as the operator with a literal body, for bytes a JSON
    /// value can't hold, such as a duplicate key.
    pub(super) async fn as_operator_raw(
        &self,
        method: axum::http::Method,
        path: &str,
        body: &str,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        self.send(
            Some(&self.operator_token),
            method,
            path,
            &[],
            Some(body.to_owned()),
        )
        .await
    }

    async fn send(
        &self,
        token: Option<&str>,
        method: axum::http::Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<String>,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt as _;

        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(format!("/admin/api/v1{path}"))
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let body = body.map_or_else(axum::body::Body::empty, axum::body::Body::from);
        let response = self
            .app
            .clone()
            .oneshot(request.body(body).expect("request"))
            .await
            .expect("router answers");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned())
            })
        };
        (status, value)
    }

    pub(super) async fn as_operator(
        &self,
        method: axum::http::Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<serde_json::Value>,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        self.call(Some(&self.operator_token), method, path, headers, body)
            .await
    }

    /// Assert that a tenant organization's admin is refused with 403, and a
    /// caller with no credential with 401.
    pub(super) async fn assert_refused_to_non_operators(
        &self,
        method: axum::http::Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) {
        let headers = [("idempotency-key", "refused-caller")];
        let (status, _) = self
            .call(
                Some(&self.tenant_admin_token),
                method.clone(),
                path,
                &headers,
                body.clone(),
            )
            .await;
        assert_eq!(
            status,
            axum::http::StatusCode::FORBIDDEN,
            "tenant admin on {method} {path}"
        );
        let (status, _) = self.call(None, method.clone(), path, &headers, body).await;
        assert_eq!(
            status,
            axum::http::StatusCode::UNAUTHORIZED,
            "no credential on {method} {path}"
        );
    }

    /// The persisted audit events for `/admin/api/v1{path}`, newest first, as
    /// `GET /audit-events` lists them. The middleware records the path below
    /// the version mount.
    pub(super) async fn audit_events(&self, path: &str) -> Vec<serde_json::Value> {
        let (status, body) = self
            .as_operator(
                axum::http::Method::GET,
                "/audit-events?limit=250",
                &[],
                None,
            )
            .await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        body["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter(|event| event["path"] == path)
            .cloned()
            .collect()
    }
}

/// Create an organization named `name`, with a slug that starts with
/// `slug_prefix` and ends with its id.
pub(super) async fn seed_org(
    pool: &sqlx::PgPool,
    name: &str,
    slug_prefix: &str,
) -> TestResult<pplx_space_accounts::OrgId> {
    let id = pplx_space_accounts::OrgId::new();
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id,
            name: name.to_owned(),
            slug: format!("{slug_prefix}-{id}"),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(id)
}

/// Create a local user of `org_id` in `role`, with a synthetic email and
/// password hash.
pub(super) async fn seed_user(
    pool: &sqlx::PgPool,
    org_id: pplx_space_accounts::OrgId,
    role: pplx_space_accounts_store::UserRole,
    display_name: &str,
) -> TestResult<crate::models::User> {
    let id = pplx_space_accounts::UserId::new();
    Ok(pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id,
            email: format!("{id}@example.invalid"),
            password_hash: "synthetic-password-hash".to_owned(),
            display_name: display_name.to_owned(),
            org_id,
            role,
        },
    )
    .await?)
}

/// Create a one-hour session for `user_id` with the verb a password sign-in
/// uses, and return its bearer token.
pub(super) async fn seed_session(
    pool: &sqlx::PgPool,
    user_id: pplx_space_accounts::UserId,
) -> TestResult<String> {
    let (token, token_hash) = crate::auth::generate_session_token();
    pplx_space_accounts_store::sessions::create_session(
        pool,
        pplx_space_accounts_store::NewSession {
            id: uuid::Uuid::now_v7(),
            user_id,
            token_hash: &token_hash,
            ttl_seconds: 3600,
        },
    )
    .await?;
    Ok(token)
}

/// The organization admin with the lowest id in the cluster's managing
/// organization.
pub(super) async fn managing_org_admin(pool: &sqlx::PgPool) -> TestResult<crate::models::User> {
    use pplx_space_accounts_store::{UserRole, clusters, users};

    let org_id = clusters::cluster_managing_org_id(pool).await?;
    Ok(users::list_organization_users(pool, org_id)
        .await?
        .into_iter()
        .filter(|user| user.role == UserRole::OrganizationAdmin)
        .min_by_key(|user| user.id)
        .ok_or("the managing organization has no admin")?)
}

/// Register node `node_id` in `state`, with no heartbeat yet.
pub(super) async fn seed_node(
    pool: &sqlx::PgPool,
    node_id: pplx_space_accounts::NodeId,
    address: &str,
    role: pplx_space_node_model::NodeRole,
    managed_by: pplx_space_node_model::SubstrateKind,
    state: &str,
) -> TestResult {
    pplx_space_node_registration_store::direct::registry::register_node(
        pool,
        node_id,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some(address),
            role,
            managed_by,
            state: Some(state),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// Register Kubernetes node `node_id` in `role` at `address`, with its
/// `node_k8s` row, as the Kubernetes node sync does. A new node starts `ready`.
/// Returns the Kubernetes Node UID it records.
pub(super) async fn seed_k8s_node(
    pool: &sqlx::PgPool,
    node_id: pplx_space_accounts::NodeId,
    address: &str,
    role: pplx_space_node_model::NodeRole,
) -> TestResult<String> {
    let mut tx = pplx_space_postgres_pool::Db::from(pool.clone())
        .begin()
        .await?;
    let name = format!("node-{node_id}");
    let uid = format!("uid-{node_id}");
    let changed = pplx_space_node_registration_store::register_k8s_node(
        &mut tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role,
            address: Some(address),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !changed {
        return Err(format!("registering node {node_id} wrote nothing").into());
    }
    Ok(uid)
}

/// Assert that an admin error body's `error` message contains `needle`.
#[track_caller]
pub(super) fn assert_error_contains(body: &serde_json::Value, needle: &str) {
    let error = body["error"].as_str().unwrap_or_default();
    assert!(error.contains(needle), "expected {needle:?} in {body}");
}
