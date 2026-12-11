//! The mirror's command session create, through the public session store
//! (`pplx-space-data-plane-sessions`) to the rows it writes.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{NewOrganization, NewUser, UserRole, organizations, users};
use pplx_space_data_plane_session_store::direct::SessionRoute;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_public_api::{DataPlaneSessionId, PublicSandboxId};
use pplx_space_public_operation_store as operation_store;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::public_operations::OperationPathTemplate;
use crate::public_sessions::PublicSessionStore;

/// End-to-end for the guest user: the value on the request has to survive
/// into the session row the data plane later reads to build the guest spawn.
/// The unit tests cover the two ends; this covers the hand-off between them.
#[tokio::test]
async fn command_session_persists_the_requested_guest_user() -> TestResult {
    use pplx_space_public_api::{CreateCommandRequest, CreateProcessRequest};

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let org = seed_org(&db.pool).await?;
    let user = seed_user(&db.pool, OrgId::from_uuid(org)).await?;
    let sandbox_id = seed_sandbox(&db.pool, OrgId::from_uuid(org), UserId::from_uuid(user)).await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "https://dp.example");

    let request = |guest_user: Option<String>| CreateCommandRequest {
        command: vec!["id".to_string()],
        cwd: None,
        env: Default::default(),
        pty: None,
        stdin: Some(false),
        user: guest_user,
        timeout: None,
    };

    for (guest_user, key) in [
        (Some("root".to_string()), "guest-user-root"),
        (None, "guest-user-default"),
    ] {
        let command = crate::routes::mirror::create_command_session(
            &store,
            OrgId::from_uuid(org),
            UserId::from_uuid(user),
            public_sandbox_id,
            request(guest_user.clone()),
            crate::routes::mirror::RouteIdempotency {
                key: IdempotencyKey::parse(key)?,
                path_template: OperationPathTemplate::new(
                    pplx_space_public_api::routes::CREATE_COMMAND.path(),
                ),
            },
            || Ok(()),
        )
        .await
        .expect("command session is created");

        let adapter_state = serde_json::from_str::<serde_json::Value>(
            &session_route(&db.pool, command.session_id)
                .await?
                .adapter_state_json,
        )?;

        // Absent rather than null when unset: this value feeds the
        // idempotency fingerprint, so a null would change the hash of a
        // request that has not otherwise changed.
        assert_eq!(adapter_state.get("user").is_some(), guest_user.is_some());
        let stored = serde_json::from_value::<CreateProcessRequest>(adapter_state)
            .expect("adapter state is a process request");
        assert_eq!(stored.user, guest_user);
    }

    Ok(())
}

/// The operator console runs commands through `create_command_session`
/// with the org taken from the sandbox row, not the caller's session. This
/// is what lets an admin run a command in a sandbox owned by another org —
/// the org-scoped public path returns "sandbox not found" for exactly this
/// case. Guard that the session and its operation land under the sandbox's
/// org while still being attributed to the operator who issued the command.
#[tokio::test]
async fn command_session_runs_under_sandbox_org_for_cross_org_caller() -> TestResult {
    use pplx_space_public_api::CreateCommandRequest;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // Sandbox owned by a customer org.
    let owner_org = seed_org(&db.pool).await?;
    let owner_user = seed_user(&db.pool, OrgId::from_uuid(owner_org)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(owner_org),
        UserId::from_uuid(owner_user),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);

    // The operator running the command belongs to a different (managing) org.
    let managing_org = seed_org(&db.pool).await?;
    let managing_admin = seed_user(&db.pool, OrgId::from_uuid(managing_org)).await?;
    assert_ne!(owner_org, managing_org);

    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "https://dp.example");
    let request = CreateCommandRequest {
        command: vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            "echo hi".to_string(),
        ],
        cwd: None,
        env: Default::default(),
        pty: None,
        stdin: Some(false),
        user: None,
        timeout: None,
    };
    let key = IdempotencyKey::parse("admin-command-cross-org")?;

    let command = crate::routes::mirror::create_command_session(
        &store,
        OrgId::from_uuid(owner_org),
        UserId::from_uuid(managing_admin),
        public_sandbox_id,
        request,
        crate::routes::mirror::RouteIdempotency {
            key,
            path_template: OperationPathTemplate::new(
                pplx_space_public_api::routes::CREATE_COMMAND.path(),
            ),
        },
        || Ok(()),
    )
    .await
    .expect("admin command session is created for a cross-org sandbox");

    assert_eq!(command.sandbox_id, public_sandbox_id);
    assert!(
        command.attach.is_some(),
        "command returns a data-plane attach token"
    );

    // The data-plane session is scoped to the sandbox's org, not the caller's.
    let session_org = session_route(&db.pool, command.session_id)
        .await?
        .org_id
        .as_uuid();
    assert_eq!(session_org, owner_org);
    assert_ne!(session_org, managing_org);

    // The operation is recorded under the sandbox's org and attributed to
    // the operator who issued the command.
    let op_actor = operations_on(
        &db.pool,
        Some(OrgId::from_uuid(owner_org)),
        command.session_id,
    )
    .await?
    .first()
    .ok_or("the command has an operation")?
    .operation
    .actor_user_id
    .map(UserId::as_uuid);
    assert_eq!(op_actor, Some(managing_admin));

    Ok(())
}

/// A local organization, BYOK off as every new one starts.
async fn seed_org(pool: &PgPool) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let org = organizations::create_organization(
        pool,
        NewOrganization {
            id: OrgId::from_uuid(id),
            name: format!("Org {id}"),
            slug: format!("org-{}", id.simple()),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(org.id.as_uuid())
}

async fn seed_user(pool: &PgPool, org_id: OrgId) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let user = users::create_user(
        pool,
        NewUser {
            id: UserId::from_uuid(id),
            email: format!("{id}@example.test"),
            password_hash: "hash".to_owned(),
            display_name: "Test User".to_owned(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    Ok(user.id.as_uuid())
}

/// A `started` Kubernetes sandbox of `user_id` in `org_id`, through its
/// create's writers: on a node the substrate didn't report.
async fn seed_sandbox(pool: &PgPool, org_id: OrgId, user_id: UserId) -> TestResult<Uuid> {
    let id = pplx_space_sandbox_model::SandboxId::new();
    crate::test_support::seed_sandbox(
        pool,
        crate::test_support::SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            placement: crate::test_support::SeedPlacement::OnNode(None),
            ..crate::test_support::SandboxSeed::new(
                id,
                user_id,
                org_id,
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
        },
    )
    .await?;
    Ok(id.as_uuid())
}

/// The session's route as the data plane reads it; the session must not have
/// expired.
async fn session_route(pool: &PgPool, session_id: DataPlaneSessionId) -> TestResult<SessionRoute> {
    Ok(
        pplx_space_data_plane_session_store::direct::live_session_route(
            pool,
            &session_id.to_string(),
            None,
        )
        .await?
        .ok_or("the session is stored and live")?,
    )
}

/// Every operation whose target is the session, in `org_id` when one is given.
async fn operations_on(
    pool: &PgPool,
    org_id: Option<OrgId>,
    session_id: DataPlaneSessionId,
) -> TestResult<Vec<operation_store::operations::AdminPublicOperationRow>> {
    Ok(operation_store::operations::list_admin(
        pool,
        operation_store::operations::AdminOperationFilter {
            org_id,
            state: None,
            kind: None,
            target_type: None,
            target_ids: Some(vec![session_id.to_string()]),
            limit: i64::MAX,
        },
    )
    .await?)
}
