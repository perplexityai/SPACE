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
    let mut state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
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

pub(crate) mod template_delete_fixtures {
    use pplx_space_accounts::OrgId;
    use pplx_space_cluster_pool::{PoolConfigOwner, PoolSlotState};
    use pplx_space_db_test_fixtures::SEED_ORG_ID;
    use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
    use pplx_space_sql_locator::sql;
    use pplx_space_template_model::TemplateName;
    use pplx_space_test_env::TestResult;
    use sqlx::PgPool;
    use uuid::Uuid;

    use crate::public_operations::{
        ApiProduct, ClaimedPublicOperation, CreatePublicOperation, CreatePublicOperationResult,
        PublicOperationStore,
    };
    use crate::public_template_operations::DeleteTemplateOperationPayload;

    pub(crate) async fn create_delete_operation(
        pool: &PgPool,
        template: &TemplateName,
    ) -> TestResult<ClaimedPublicOperation> {
        let target = template.to_string();
        let created = PublicOperationStore::new(pool.clone())
            .create_operation(CreatePublicOperation {
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                actor_user_id: None,
                api_product: ApiProduct::Admin,
                kind: OperationKind::DeleteTemplate,
                target_type: Some(OperationTargetType::Template),
                target_id: Some(&target),
                payload_json: DeleteTemplateOperationPayload::new(template.clone()).into_json(),
                idempotency: None,
                traceparent: None,
            })
            .await?;
        let CreatePublicOperationResult::Created(id) = created else {
            return Err(format!("unexpected create result {created:?}").into());
        };
        Ok(claimed_delete_operation(id, template))
    }

    /// The claim the dispatcher hands the executor for delete operation `id`.
    pub(crate) fn claimed_delete_operation(
        id: OperationId,
        template: &TemplateName,
    ) -> ClaimedPublicOperation {
        ClaimedPublicOperation {
            id,
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Admin,
            kind: OperationKind::DeleteTemplate,
            target_type: Some(OperationTargetType::Template),
            target_id: Some(template.to_string()),
            payload: DeleteTemplateOperationPayload::new(template.clone()).into_json(),
            attempts: 1,
            claim_generation: 1,
            traceparent: None,
            age_at_first_claim_secs: None,
            claim_sent: tokio::time::Instant::now(),
            claim_answered: tokio::time::Instant::now(),
        }
    }

    pub(crate) async fn insert_release(
        pool: &PgPool,
        template: &TemplateName,
        hash_byte: u8,
    ) -> TestResult<Uuid> {
        crate::test_support::insert_release(
            pool,
            template.as_str(),
            &format!("sha256:{}", format!("{hash_byte:02x}").repeat(32)),
        )
        .await
    }

    pub(crate) async fn insert_pool_config<'c>(
        executor: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
        release_id: Uuid,
        owner: PoolConfigOwner,
        enabled: bool,
    ) -> TestResult<Uuid> {
        let mut connection = executor.acquire().await?;
        match owner {
            PoolConfigOwner::Manual => Ok(
                pplx_space_cluster_pool::WarmPoolStore::upsert_manual_config(
                    &mut *connection,
                    release_id,
                    &pplx_space_cluster_pool::ManualPoolConfigSpec {
                        vcpu: 2,
                        memory_mib: 4096,
                        disk_mib: None,
                        reset_disk_to_template_default: false,
                        target_ready_slots: 0,
                        refill_per_tick: 1,
                        max_warming_slots: 1,
                        namespace: "space-sandboxes",
                        enabled,
                        encryptable: false,
                    },
                )
                .await?,
            ),
            PoolConfigOwner::Autoscaler => {
                Err("an autoscaler config comes from WarmPoolStore::autoscale_configs".into())
            }
        }
    }

    /// A slot in `state` on `release_id`, which must belong to `template`.
    /// Returns the slot's reserved sandbox id.
    pub(crate) async fn insert_pool_slot(
        executor: impl sqlx::PgExecutor<'_>,
        config_id: Uuid,
        release_id: Uuid,
        template: &TemplateName,
        state: PoolSlotState,
    ) -> TestResult<Uuid> {
        let reserved_sandbox_id = Uuid::now_v7();
        let inserted = sqlx::query(sql!(
            "INSERT INTO kubernetes_pool_slots (
                 config_id, template_release_id, reserved_sandbox_id, template_name,
                 content_hash, vcpu, memory_mib, pod_name, pod_namespace, state
             )
             SELECT $1, r.id, $3, r.template_name, r.hash, 2, 4096,
                    $5, 'space-sandboxes', $6
             FROM template_releases r
             WHERE r.id = $2 AND r.template_name = $4"
        ))
        .bind(config_id)
        .bind(release_id)
        .bind(reserved_sandbox_id)
        .bind(template.as_str())
        .bind(format!("warm-slot-{reserved_sandbox_id}"))
        .bind(state.as_str())
        .execute(executor)
        .await?
        .rows_affected();
        if inserted != 1 {
            return Err(format!("release {release_id} is not a release of {template}").into());
        }
        Ok(reserved_sandbox_id)
    }

    pub(crate) async fn insert_policy(
        pool: &PgPool,
        template: &TemplateName,
        enabled: bool,
    ) -> TestResult {
        let policy = set_policy(pool, template, enabled).await?;
        // An insert stamps both columns with one `now()`; an update of an
        // existing policy restamps only `updated_at`.
        if policy.created_at != policy.updated_at {
            return Err(format!("{template} already had a 2 vCPU / 4096 MiB policy").into());
        }
        Ok(())
    }

    /// Write `template`'s 2 vCPU / 4096 MiB policy, `enabled` or not.
    async fn set_policy(
        pool: &PgPool,
        template: &TemplateName,
        enabled: bool,
    ) -> TestResult<pplx_space_cluster_pool::WarmPoolPolicyRecord> {
        // The table's defaults for the fields the policy doesn't set.
        Ok(pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
            pool,
            &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
                template_name: template.as_str(),
                vcpu: 2,
                memory_mib: 4096,
                disk_mib: None,
                min_ready_slots: 1,
                max_ready_slots: 2,
                refill_per_tick: 5,
                max_warming_slots: 10,
                retain_releases: 2,
                disk_io_max_operations_per_sec: None,
                disk_io_max_bandwidth_mib_per_sec: None,
                enabled,
                reset_disk_to_template_default: false,
                reset_disk_io_to_default: false,
            },
        )
        .await?)
    }
}
