use super::*;
use axum::body::to_bytes;
use pplx_space_accounts::OrgId;
use pplx_space_accounts_store::{organizations, users};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::routes::admin::test_fixtures::{
    managing_org_admin, seed_k8s_node, seed_node, seed_session, seed_user,
};

#[tokio::test(flavor = "current_thread")]
async fn password_update_revokes_existing_sessions_but_profile_update_does_not()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let initial_password_hash = crate::auth::hash_password_for_tests("initial-password");
    users::set_user_password_hash(&db.pool, actor.id, &initial_password_hash).await?;
    let mut raw_tokens = Vec::new();
    for _ in 0..2 {
        raw_tokens.push(seed_session(&db.pool, actor.id).await?);
    }

    let _ = update_user(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(actor.id),
        Json(UpdateUserRequest {
            email: None,
            password: None,
            display_name: Some("Updated display name".to_string()),
        }),
    )
    .await?;
    for raw_token in &raw_tokens {
        assert!(
            crate::auth::get_session_user(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                raw_token
            )
            .await?
            .is_some(),
            "a profile-only update must preserve every active session"
        );
    }

    let _ = update_user(
        State(state),
        Extension(AuthUser(actor.clone())),
        Path(actor.id),
        Json(UpdateUserRequest {
            email: None,
            password: Some("replacement-password".to_string()),
            display_name: None,
        }),
    )
    .await?;
    for raw_token in &raw_tokens {
        assert!(
            crate::auth::get_session_user(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                raw_token
            )
            .await?
            .is_none(),
            "a password update must revoke every existing session"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn password_update_is_rejected_for_federated_user() -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let org_id = OrgId::new();
    let user_id = UserId::new();
    let issuer = "https://identity.example.invalid";
    let org_id = organizations::upsert_federated_organization(
        &db.pool,
        pplx_space_accounts_store::FederatedOrganization {
            proposed_id: org_id,
            name: "Federated Admin Test Org",
            slug: &format!("federated-admin-{org_id}"),
            upstream_issuer: issuer,
            upstream_org_id: &format!("org-{org_id}"),
        },
    )
    .await?;
    // The hash the federated create stores in place of a local password.
    let original_hash = "federated-user-no-local-password";
    let user_id = users::upsert_federated_user(
        &db.pool,
        pplx_space_accounts_store::FederatedUser {
            proposed_id: user_id,
            proposed_email: &format!("federated-{user_id}@example.invalid"),
            display_name: "Federated Admin Test User",
            org_id,
            upstream_issuer: issuer,
            upstream_subject_id: &format!("subject-{user_id}"),
        },
    )
    .await?
    .id;

    let error = update_user(
        State(state),
        Extension(AuthUser(actor)),
        Path(user_id),
        Json(UpdateUserRequest {
            email: None,
            password: Some("must-not-be-installed".to_string()),
            display_name: None,
        }),
    )
    .await
    .expect_err("federated users must not accept local passwords");
    assert_eq!(error.status(), StatusCode::BAD_REQUEST);
    assert!(error.to_string().contains("federated users"));
    let stored_hash = users::get_user(&db.pool, user_id)
        .await?
        .ok_or("the federated user is gone")?
        .password_hash;
    assert_eq!(stored_hash, original_hash);
    Ok(())
}

/// Without a lazy platform provider, enabling BYOK for a keyless org would
/// create encrypted sandboxes that cannot obtain a volume DEK.
#[test]
fn byok_enable_is_refused_for_keyless_org_without_lazy_provisioning() {
    let err = ensure_byok_enable_allowed(None, None)
        .expect_err("enabling BYOK without an active master key must be refused");
    assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    assert!(err.to_string().contains("master key"), "{err}");
}

#[test]
fn byok_enable_is_allowed_with_an_authority_supported_active_master_key() {
    for provider in [KekProvider::InMemory, KekProvider::IntermediateKeyBroker] {
        ensure_byok_enable_allowed(Some(provider), None)
            .expect("org with an authority-supported active key may enable BYOK");
    }
}

/// A historical AWS KMS row blocks lazy provisioning but cannot wrap a new
/// volume DEK because the credential authority no longer serves that backend.
#[test]
fn byok_enable_is_refused_for_legacy_aws_kms_active_master_key() {
    let err = ensure_byok_enable_allowed(
        Some(KekProvider::AwsKms),
        Some(KekProvider::IntermediateKeyBroker),
    )
    .expect_err("legacy AWS KMS active key must not enable BYOK");

    assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    assert!(err.to_string().contains("not supported"), "{err}");
}

#[test]
fn byok_enable_is_refused_for_unknown_active_master_key_provider() {
    let err = parse_active_kek_provider(Some("unknown-provider".to_string()))
        .expect_err("unknown active key provider must not enable BYOK");

    assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    assert!(err.to_string().contains("not supported"), "{err}");
}

#[tokio::test(flavor = "current_thread")]
async fn active_master_key_provider_is_loaded_for_byok_policy() -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = Uuid::from_u128(1);
    insert_master_key(
        &db.pool,
        OrgId::from_uuid(org_id),
        KekProvider::AwsKms,
        "legacy-key",
    )
    .await?;

    let credentials_pool = pplx_space_postgres_pool::CredentialsPool::shared(db.pool.clone());
    assert_eq!(
        active_kek_provider(&credentials_pool, OrgId::from_uuid(org_id)).await?,
        Some(KekProvider::AwsKms),
        "the BYOK gate must evaluate the active row's provider, not mere row existence"
    );
    Ok(())
}

/// A keyless org may enable BYOK when the platform default provisions its
/// KEK lazily (intermediate-key-broker), because the credmgr authority mints it
/// on the org's first Encrypt / sandbox volume DEK. This closes the
/// chicken-and-egg where enablement required a KEK that could only be minted
/// after enablement.
#[test]
fn byok_enable_is_allowed_for_keyless_org_when_platform_provisions_lazily() {
    ensure_byok_enable_allowed(None, Some(KekProvider::IntermediateKeyBroker))
        .expect("keyless org on a lazy-provisioning platform may enable BYOK");
}

/// The identity handlers carry their own error enum instead of returning
/// `support::db_error`'s tuple, so the disposition has to come from the shared
/// helper rather than being restated here — a surface that re-derives the split
/// is a surface where one handler's `40P01` and the next one's describe the
/// same abort two ways.
///
/// What the helper answers depends on the `ContentionScope` the caller passes,
/// and this conversion passes `ReadOnly`. That is a deliberate under-claim:
/// it is one blanket `From` covering both `set_org_master_key`'s
/// `SELECT ... FOR UPDATE` and five pure-read handlers, so `Writing` would tell
/// a `list_orgs` caller that its own write lost a race — false, where the 503
/// is merely less specific. The divergence from `db_error`'s hardcoded
/// `Writing` is asserted below so it stays deliberate rather than becoming a
/// drift nobody notices.
#[tokio::test(flavor = "current_thread")]
async fn identity_handlers_take_the_admin_surface_contention_disposition()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_raw_pg_test_db().await? else {
        return Ok(());
    };
    use super::super::support::{ContentionScope, contention_disposition};

    // Under `ReadOnly` every contention SQLSTATE is retryable and none takes
    // the write-specific 409.
    let expected = [
        ("55P03", StatusCode::SERVICE_UNAVAILABLE),
        ("40001", StatusCode::SERVICE_UNAVAILABLE),
        ("40P01", StatusCode::SERVICE_UNAVAILABLE),
        ("23505", StatusCode::INTERNAL_SERVER_ERROR),
    ];
    for (sqlstate, status) in expected {
        let error = pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, sqlstate).await;
        let via_enum = IdentityAdminError::from(DbError::from(error)).status();
        assert_eq!(via_enum, status, "{sqlstate} disposition");

        // The same input through the shared helper: this enum must not invent
        // its own split.
        let via_helper = contention_disposition(
            ContentionScope::ReadOnly,
            &pplx_space_postgres_pool::DbError::from(
                pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, sqlstate).await,
            ),
        )
        .map_or(StatusCode::INTERNAL_SERVER_ERROR, |(status, _)| status);
        assert_eq!(
            via_enum, via_helper,
            "{sqlstate} must come from the shared disposition"
        );
    }

    // And the divergence from `db_error` is real, not incidental: a `40P01`
    // earns the 409 there because that path hardcodes `Writing`. If this ever
    // stops holding, the two have converged and the doc above is stale.
    let (via_db_error, _) = super::super::support::db_error(DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "40P01").await,
    ));
    assert_eq!(via_db_error, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_user_answers_conflict_while_the_user_owns_sandboxes()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let user_id = seed_user(&db.pool, actor.org_id, UserRole::Member, "Sandbox Owner")
        .await?
        .id;
    let delete = || {
        delete_user(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(user_id),
        )
    };

    let sandbox_id =
        pplx_space_db_test_fixtures::insert_suspended_sandbox(&db.pool, actor.org_id, user_id)
            .await?;
    let error = delete()
        .await
        .expect_err("an owned sandbox must block the delete");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("user_owns_sandboxes"));

    delete_sandbox(&db.pool, sandbox_id).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_archives (
             sandbox_id, org_id, user_id, sandbox_created_at, manifest_id,
             manifest_sha256, stored_bytes
         ) VALUES ($1, $2, $3, NOW(), $4, '\\x00', 0)"
    ))
    .bind(sandbox_id)
    .bind(actor.org_id)
    .bind(user_id)
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;
    let error = delete()
        .await
        .expect_err("an archived sandbox must block the delete");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("user_owns_archived_sandboxes"));

    sqlx::query(sql!("DELETE FROM sandbox_archives WHERE sandbox_id = $1"))
        .bind(sandbox_id)
        .execute(&db.pool)
        .await?;

    // A deleted sandbox's row is kept for retention and still holds the user.
    let (tombstone, deleted_at) =
        insert_tombstoned_sandbox(&db.pool, actor.org_id, user_id).await?;
    let error = delete()
        .await
        .expect_err("a retained deleted sandbox must block the delete");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("user_owns_retained_deleted_sandboxes"));
    let body = to_bytes(error.into_response().into_body(), usize::MAX).await?;
    let body: serde_json::Value = serde_json::from_slice(&body)?;
    let retained_until = time::OffsetDateTime::parse(
        body["retained_until"].as_str().expect("retained_until"),
        &time::format_description::well_known::Rfc3339,
    )?;
    assert_eq!(retained_until, deleted_at + time::Duration::days(7));

    delete_sandbox(&db.pool, tombstone).await?;
    assert_eq!(delete().await?, StatusCode::NO_CONTENT);

    // The self-target 409 stays distinguishable from the ownership 409s.
    let error = delete_user(
        State(state),
        Extension(AuthUser(actor.clone())),
        Path(actor.id),
    )
    .await
    .expect_err("self-delete must be refused");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("self_mutation"));
    Ok(())
}

/// A volume recorded under the user refuses the user's delete with a 409
/// that names volumes, and the refusal removes neither row. The delete
/// succeeds once the volume is gone.
#[tokio::test(flavor = "current_thread")]
async fn delete_user_answers_conflict_while_the_user_owns_volumes()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let user_id = seed_user(&db.pool, actor.org_id, UserRole::Member, "Volume User")
        .await?
        .id;
    let delete = || {
        delete_user(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(user_id),
        )
    };

    // The volume is the only row that references the user.
    let volume_id = insert_volume(&db.pool, actor.org_id, user_id).await?;
    let error = delete()
        .await
        .expect_err("a volume recorded under the user must block the delete");
    let (status, body) = refusal(error).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body,
        serde_json::json!({
            "error": "volumes are still recorded under this user; they must be deleted \
                      before the user can be deleted",
            "reason": "user_owns_volumes",
        })
    );
    assert!(
        users::get_user(&db.pool, user_id).await?.is_some(),
        "the refused delete keeps the user"
    );
    assert!(
        volume_exists(&db.pool, volume_id).await?,
        "the refused delete keeps the volume"
    );

    delete_volume(&db.pool, volume_id).await?;
    assert_eq!(delete().await?, StatusCode::NO_CONTENT);
    assert!(
        users::get_user(&db.pool, user_id).await?.is_none(),
        "the user is deleted once no volume references it"
    );
    Ok(())
}

/// The status and JSON body that `error` answers with.
async fn refusal(
    error: IdentityAdminError,
) -> pplx_space_test_env::TestResult<(StatusCode, serde_json::Value)> {
    let response = error.into_response();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    Ok((status, serde_json::from_slice(&body)?))
}

/// Insert a volume row of `org_id` recorded under `user_id`, written by SQL
/// with only the columns that have no default, and return its id.
/// `volumes.user_id` references `users` alone, so the user need not be a user
/// of `org_id`.
async fn insert_volume(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    user_id: UserId,
) -> pplx_space_test_env::TestResult<Uuid> {
    let volume_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO volumes (id, org_id, user_id, limit_mib) VALUES ($1, $2, $3, 1)"
    ))
    .bind(volume_id)
    .bind(org_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(volume_id)
}

async fn volume_exists(
    pool: &sqlx::PgPool,
    volume_id: Uuid,
) -> pplx_space_test_env::TestResult<bool> {
    Ok(
        sqlx::query_scalar(sql!("SELECT EXISTS (SELECT 1 FROM volumes WHERE id = $1)"))
            .bind(volume_id)
            .fetch_one(pool)
            .await?,
    )
}

/// Delete the volume row by SQL: no store verb or route deletes a volume.
async fn delete_volume(pool: &sqlx::PgPool, volume_id: Uuid) -> pplx_space_test_env::TestResult {
    let deleted = sqlx::query(sql!("DELETE FROM volumes WHERE id = $1"))
        .bind(volume_id)
        .execute(pool)
        .await?
        .rows_affected();
    if deleted != 1 {
        return Err("the volume row was not deleted".into());
    }
    Ok(())
}

async fn insert_org(pool: &sqlx::PgPool, parent: Option<OrgId>) -> Result<OrgId, DbError> {
    let org_id = OrgId::new();
    organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id: org_id,
            name: format!("Delete Test Org {org_id}"),
            slug: format!("delete-test-{org_id}"),
            parent_id: parent.map(|parent| parent.as_uuid()),
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(org_id)
}

/// Delete the sandbox row as the sandbox delete does, with its dependents.
async fn delete_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> pplx_space_test_env::TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::delete::delete_with_dependents(&mut *tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(())
}

/// A started sandbox of `org_id` owned by `user_id`, tombstoned as a node's
/// complete census does when it omits the sandbox, the writer of `deleted`
/// rows: its id and the `updated_at` the tombstone stamps.
async fn insert_tombstoned_sandbox(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    user_id: UserId,
) -> pplx_space_test_env::TestResult<(pplx_space_sandbox_model::SandboxId, time::OffsetDateTime)> {
    use pplx_space_node_model::{NodeRole, SubstrateKind};

    let node_id = pplx_space_accounts::NodeId::new();
    seed_node(
        pool,
        node_id,
        "127.0.0.1",
        NodeRole::Worker,
        SubstrateKind::Space,
        "ready",
    )
    .await?;
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new();
    let env = std::collections::BTreeMap::new();
    let metadata = pplx_space_sandbox_store::SandboxMetadata::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::default();
    pplx_space_sandbox_store::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id,
            org_id,
            managed_by: SubstrateKind::Space.as_str(),
            template: "delete-test",
            content_hash: "delete-test",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err("the create was not finalized".into());
    }
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
        &mut *tx,
        node_id,
        &[sandbox_id],
        pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
    )
    .await?;
    tx.commit().await?;
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the tombstoned sandbox is gone")?;
    if row.lifecycle != "deleted" {
        return Err(format!("the census left the sandbox {}", row.lifecycle).into());
    }
    Ok((sandbox_id, row.updated_at))
}

/// Delete `template` as the admin delete route and its operation do: request
/// the delete under a delete operation, then mark the template deleted. The
/// request time it returns is the `created_at` of a template of `actor`'s
/// organization created in the request's transaction: both are that
/// transaction's `NOW()`.
async fn delete_template(
    pool: &sqlx::PgPool,
    template: &str,
    actor: &crate::models::User,
) -> pplx_space_test_env::TestResult<time::OffsetDateTime> {
    let name = pplx_space_template_model::TemplateName::parse(template)?;
    let operation =
        crate::routes::admin::test_fixtures::template_delete_fixtures::create_delete_operation(
            pool, &name,
        )
        .await?;
    let mut tx = pool.begin().await?;
    let requested_at = pplx_space_template_store::templates::insert_if_absent(
        &mut *tx,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: &format!("{template}-clock"),
            description: None,
            org_id: Some(actor.org_id),
            visibility: pplx_space_template_model::TemplateVisibility::OrgSpecific,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template of that name exists")?
    .created_at;
    let requested = pplx_space_template_store::templates::request_delete(
        &mut *tx,
        &name,
        actor.id,
        operation.id.as_uuid(),
        None,
    )
    .await?;
    if requested != 1 {
        return Err("the template delete was not requested".into());
    }
    tx.commit().await?;
    match crate::public_template_operations::mark_template_deleted(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        &name,
        operation.id.as_uuid(),
    )
    .await?
    {
        crate::public_template_operations::MarkTemplateDeleted::Deleted => Ok(requested_at),
        crate::public_template_operations::MarkTemplateDeleted::InUse(_) => {
            Err("the template is still in use".into())
        }
    }
}

/// An active master key of `org_id`; its id.
async fn insert_master_key(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    provider: KekProvider,
    key_identifier: &str,
) -> pplx_space_test_env::TestResult<Uuid> {
    Ok(pplx_space_byok_store::insert_active_master_key(
        pool,
        org_id,
        provider,
        &pplx_space_byok_model::MasterKeyIdentifier::parse(key_identifier)?,
    )
    .await?
    .ok_or("the organization already has an active master key")?)
}

/// An `org_specific` template of `org_id`, as release registration inserts
/// one.
async fn insert_org_template(
    pool: &sqlx::PgPool,
    name: &str,
    org_id: OrgId,
) -> pplx_space_test_env::TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name,
            description: None,
            org_id: Some(org_id),
            visibility: pplx_space_template_model::TemplateVisibility::OrgSpecific,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template of that name exists")?;
    Ok(())
}

/// Each row kind that refuses an organization's delete answers a 409 naming
/// it, and the delete succeeds once it is gone. Rows whose foreign key
/// cascades, such as API keys, do not block it, and child organizations are
/// detached.
#[tokio::test(flavor = "current_thread")]
async fn delete_org_answers_conflict_naming_what_still_references_it()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let org_id = insert_org(&db.pool, None).await?;
    let delete = || {
        delete_org(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(org_id),
        )
    };
    let refused_with = |reason: &'static str| {
        let delete = delete();
        async move {
            let error = delete.await.expect_err(reason);
            assert_eq!(error.status(), StatusCode::CONFLICT, "{reason}");
            let body = to_bytes(error.into_response().into_body(), usize::MAX).await?;
            let body: serde_json::Value = serde_json::from_slice(&body)?;
            assert_eq!(body["reason"], reason);
            pplx_space_test_env::TestResult::Ok(body)
        }
    };

    // Each blocker is inserted alone and removed after its refusal. The
    // sandbox rows belong to the actor, a user outside the org, so the org's
    // own users never stand in for them.
    let member_id = seed_user(&db.pool, org_id, UserRole::Member, "Org Member")
        .await?
        .id;
    refused_with("org_has_users").await?;
    users::delete_user(&db.pool, member_id).await?;

    // A deleted sandbox's row is kept for retention and still blocks.
    let (sandbox_id, _) = insert_tombstoned_sandbox(&db.pool, org_id, actor.id).await?;
    refused_with("org_has_sandboxes").await?;
    delete_sandbox(&db.pool, sandbox_id).await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_archives (
             sandbox_id, org_id, user_id, sandbox_created_at, manifest_id,
             manifest_sha256, stored_bytes
         ) VALUES ($1, $2, $3, NOW(), $4, '\\x00', 0)"
    ))
    .bind(sandbox_id)
    .bind(org_id)
    .bind(actor.id)
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;
    refused_with("org_has_archived_sandboxes").await?;
    sqlx::query(sql!("DELETE FROM sandbox_archives WHERE sandbox_id = $1"))
        .bind(sandbox_id)
        .execute(&db.pool)
        .await?;

    let template_name = format!("delete-test-{org_id}");
    insert_org_template(&db.pool, &template_name, org_id).await?;
    refused_with("org_has_templates").await?;

    // A deleted template's row is kept for retention, measured from its
    // delete request, and still blocks; the template routes no longer show
    // it, so the refusal names when it goes rather than asking for a delete.
    let delete_requested_at = delete_template(&db.pool, &template_name, &actor).await?;
    let body = refused_with("org_has_retained_deleted_templates").await?;
    let retained_until = time::OffsetDateTime::parse(
        body["retained_until"].as_str().expect("retained_until"),
        &time::format_description::well_known::Rfc3339,
    )?;
    assert_eq!(
        retained_until,
        delete_requested_at + time::Duration::days(7)
    );

    // While a node still caches it, retention has no end to name.
    let node_id = pplx_space_accounts::NodeId::new();
    let node_uid = seed_k8s_node(
        &db.pool,
        node_id,
        "127.0.0.1",
        pplx_space_node_model::NodeRole::Worker,
    )
    .await?;
    let cached = pplx_space_node_template_inventory_store::upsert_published_templates(
        &db.pool,
        node_id,
        &serde_json::json!([{ "template_name": template_name }]),
    )
    .await?;
    if cached.is_empty() {
        return Err("the node's inventory did not accept the template".into());
    }
    let body = refused_with("org_has_retained_deleted_templates").await?;
    assert!(
        body.get("retained_until").is_none(),
        "a cached template's retention has no known end"
    );
    let mut tx = db.pool.begin().await?;
    if !pplx_space_node_registration_store::orphaned_nodes::delete_if_orphan(
        &mut *tx,
        node_id,
        Some(&node_uid),
    )
    .await?
    {
        return Err("the caching node was not deleted".into());
    }
    tx.commit().await?;
    // No longer cached, it is removed by a prune with zero retention.
    pplx_space_template_store::templates::prune_deleted(&db.pool, 0, i64::MAX).await?;

    // A snapshot storage location its deleted snapshots left behind, still
    // encrypted under the org's master key, outlives its sandboxes and blocks
    // through the master key the org's delete cascades to.
    let master_key_id =
        insert_master_key(&db.pool, org_id, KekProvider::InMemory, "delete-test").await?;
    let location_id =
        insert_orphaned_encrypted_location(&mut *db.pool.acquire().await?, org_id, master_key_id)
            .await?;
    refused_with("org_has_orphaned_snapshot_storage").await?;
    // While the org still has sandbox rows, the location may be one of
    // theirs, so they are what the operator removes first.
    let sandbox_id =
        pplx_space_db_test_fixtures::insert_suspended_sandbox(&db.pool, org_id, actor.id).await?;
    assert_eq!(
        OrgDeleteBlocker::OrphanedSnapshotStorage
            .refine(&state, org_id)
            .await?,
        OrgDeleteBlocker::Sandboxes
    );
    delete_sandbox(&db.pool, sandbox_id).await?;
    if !pplx_space_snapshot_store::orphan_locations::delete_if_orphan(&db.pool, location_id).await?
    {
        return Err("the location is gone or no longer an orphan".into());
    }

    let node_group_id = pplx_space_node_model::NodeGroupId::new();
    pplx_space_node_group_store::insert_node_group(
        &db.pool,
        pplx_space_node_group_store::NewNodeGroup {
            id: node_group_id,
            name: &pplx_space_node_model::NodeGroupName::parse("delete-test-group")?,
            org_id: Some(org_id),
            template_policy: pplx_space_node_model::NodeGroupTemplatePolicy::Default,
            is_default: false,
        },
    )
    .await?;
    refused_with("org_has_node_groups").await?;
    pplx_space_node_group_store::delete_node_group(&db.pool, node_group_id).await?;

    // A key whose creator was deleted, as a user's delete leaves it
    // (`api_keys.created_by` is `ON DELETE SET NULL`).
    let creator_id = seed_user(&db.pool, org_id, UserRole::Member, "Key Creator")
        .await?
        .id;
    pplx_space_accounts_store::api_keys::create_api_key(
        &db.pool,
        pplx_space_accounts_store::api_keys::CreateApiKey {
            id: pplx_space_accounts::ApiKeyId::new(),
            org_id,
            name: "cascades",
            key_hash: &format!("delete-test-{org_id}"),
            created_by: creator_id,
            allowed_surfaces: &[pplx_space_accounts_store::ApiSurface::Native],
        },
    )
    .await?;
    if !users::delete_user(&db.pool, creator_id).await? {
        return Err("the key's creator was not deleted".into());
    }
    let child_id = insert_org(&db.pool, Some(org_id)).await?;
    assert_eq!(delete().await?, StatusCode::NO_CONTENT);
    let api_keys =
        pplx_space_accounts_store::api_keys::list_organization_api_keys(&db.pool, org_id, true)
            .await?
            .len();
    assert_eq!(api_keys, 0, "the org's API keys go with it");
    let child_parent = organizations::get_organization(&db.pool, child_id)
        .await?
        .ok_or("the child org is gone")?
        .parent_id;
    assert_eq!(child_parent, None, "the org's children are detached");
    Ok(())
}

/// A volume of the organization refuses the organization's delete with a 409
/// that names volumes, and the refusal removes neither row. The delete
/// succeeds once the volume is gone.
///
/// The volume row is written by SQL because the API cannot make a volume
/// whose organization has no users: the user it records on a volume is a
/// user of the organization. Here that user is of another organization, so
/// `volumes_org_id_fkey` is the only foreign key that refuses the delete.
/// When the organization also has users, which of the two the database names
/// first is not tested here.
#[tokio::test(flavor = "current_thread")]
async fn delete_org_answers_conflict_while_a_volume_references_it()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let org_id = insert_org(&db.pool, None).await?;
    let delete = || {
        delete_org(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(org_id),
        )
    };

    let volume_id = insert_volume(&db.pool, org_id, actor.id).await?;
    let error = delete()
        .await
        .expect_err("a volume of the organization must block the delete");
    let (status, body) = refusal(error).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body,
        serde_json::json!({
            "error": "organization still has volumes; they must be deleted before the \
                      organization can be deleted",
            "reason": "org_has_volumes",
        })
    );
    assert!(
        organizations::get_organization(&db.pool, org_id)
            .await?
            .is_some(),
        "the refused delete keeps the organization"
    );
    assert!(
        volume_exists(&db.pool, volume_id).await?,
        "the refused delete keeps the volume"
    );

    delete_volume(&db.pool, volume_id).await?;
    assert_eq!(delete().await?, StatusCode::NO_CONTENT);
    assert!(
        organizations::get_organization(&db.pool, org_id)
            .await?
            .is_none(),
        "the organization is deleted once it has no volume"
    );
    Ok(())
}

/// A snapshot storage location detached from its snapshot, with its
/// connection string encrypted under `master_key_id`.
async fn insert_orphaned_encrypted_location(
    conn: &mut sqlx::PgConnection,
    org_id: OrgId,
    master_key_id: Uuid,
) -> Result<Uuid, DbError> {
    use pplx_space_snapshot_test_fixtures::other_release;
    let location_id = other_release::insert_orphaned_encrypted_location(&mut *conn, org_id).await?;
    other_release::insert_location_encrypted_fields(conn, location_id, org_id, master_key_id)
        .await?;
    Ok(location_id)
}

/// The blockers the handler does not reach in one request: the managing
/// organization, which it refuses first, and the encrypted rows that restrict
/// the delete of the master key an organization's delete cascades to, which
/// the database reports only if it checks them before the sandbox or template
/// row itself. Each is classified from the database's own error, one for each
/// constraint the classifier maps that restricts a master key's delete.
#[tokio::test(flavor = "current_thread")]
async fn org_delete_blockers_classify_the_database_constraint() -> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let actor = managing_org_admin(&db.pool).await?;
    let org_id = insert_org(&db.pool, None).await?;
    let master_key_id =
        insert_master_key(&db.pool, org_id, KekProvider::InMemory, "delete-test").await?;
    let sandbox_id =
        pplx_space_db_test_fixtures::insert_suspended_sandbox(&db.pool, org_id, actor.id).await?;
    let template_name = format!("delete-test-{org_id}");
    insert_org_template(&db.pool, &template_name, org_id).await?;
    let delete_master_key = sql!("DELETE FROM org_master_keys WHERE id = $1");

    let mut tx = db.pool.begin().await?;
    pplx_space_byok_store::insert_volume_wrap(&mut *tx, sandbox_id, org_id, master_key_id, b"\x00")
        .await?;
    let error = sqlx::query(delete_master_key)
        .bind(master_key_id)
        .execute(tx.as_mut())
        .await
        .expect_err("volume encryption restricts its master key's delete");
    assert_eq!(
        OrgDeleteBlocker::from_delete_error(&DbError::from(error)),
        Some(OrgDeleteBlocker::Sandboxes)
    );
    tx.rollback().await?;

    let mut tx = db.pool.begin().await?;
    pplx_space_template_test_fixtures::other_release::template_encrypted_fields(
        tx.as_mut(),
        &template_name,
        org_id,
        master_key_id,
    )
    .await?;
    let error = sqlx::query(delete_master_key)
        .bind(master_key_id)
        .execute(tx.as_mut())
        .await
        .expect_err("template encrypted fields restrict their master key's delete");
    assert_eq!(
        OrgDeleteBlocker::from_delete_error(&DbError::from(error)),
        Some(OrgDeleteBlocker::Templates)
    );
    tx.rollback().await?;

    let mut tx = db.pool.begin().await?;
    insert_orphaned_encrypted_location(tx.as_mut(), org_id, master_key_id).await?;
    let error = sqlx::query(delete_master_key)
        .bind(master_key_id)
        .execute(tx.as_mut())
        .await
        .expect_err("encrypted snapshot storage restricts its master key's delete");
    assert_eq!(
        OrgDeleteBlocker::from_delete_error(&DbError::from(error)),
        Some(OrgDeleteBlocker::OrphanedSnapshotStorage)
    );
    tx.rollback().await?;

    let mut tx = db.pool.begin().await?;
    let release_id = pplx_space_template_release_store::registration::insert_release(
        &mut *tx,
        &template_name,
        "fc",
        "delete-test",
        Some(org_id),
        None,
    )
    .await?
    .ok_or("the release was not registered")?
    .id;
    let location_id = pplx_space_template_release_store::registration::insert_storage_location(
        &mut *tx,
        release_id,
        Some(org_id),
        "",
    )
    .await?
    .ok_or("the release is gone")?
    .id;
    pplx_space_template_test_fixtures::other_release::storage_location_encrypted_fields(
        tx.as_mut(),
        location_id,
        org_id,
        master_key_id,
    )
    .await?;
    let error = sqlx::query(delete_master_key)
        .bind(master_key_id)
        .execute(tx.as_mut())
        .await
        .expect_err("encrypted template release storage restricts its master key's delete");
    assert_eq!(
        OrgDeleteBlocker::from_delete_error(&DbError::from(error)),
        Some(OrgDeleteBlocker::Templates)
    );
    tx.rollback().await?;

    // The template the probes encrypted fields for goes as an admin delete
    // removes it, so the organization's delete reaches the cluster row.
    delete_template(&db.pool, &template_name, &actor).await?;
    pplx_space_template_store::templates::prune_deleted(&db.pool, 0, i64::MAX).await?;

    let mut tx = db.pool.begin().await?;
    pplx_space_sandbox_store::delete::delete_with_dependents(&mut *tx, sandbox_id).await?;
    pplx_space_accounts_store::clusters::set_cluster_managing_org(&mut *tx, org_id)
        .await?
        .ok_or("no cluster row")?;
    let error = organizations::delete_organization(&mut *tx, org_id)
        .await
        .expect_err("the managing organization cannot be deleted");
    assert_eq!(
        OrgDeleteBlocker::from_delete_error(&error),
        Some(OrgDeleteBlocker::ManagesCluster)
    );
    tx.rollback().await?;
    Ok(())
}

/// Creating a user with, or changing a user to, an email another user has
/// answers a 409 rather than surfacing the unique violation as internal.
#[tokio::test(flavor = "current_thread")]
async fn an_email_in_use_answers_conflict_on_create_and_update() -> pplx_space_test_env::TestResult
{
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let state = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let create = |email: String| {
        create_user_for_org(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(actor.org_id),
            Json(CreateUserRequest {
                email,
                password: Uuid::now_v7().to_string(),
                display_name: "Email Test User".to_string(),
                role: UserRole::Member,
            }),
        )
    };
    let suffix = Uuid::now_v7();
    let (status, Json(first)) = create(format!("first-{suffix}@example.invalid")).await?;
    assert_eq!(status, StatusCode::CREATED);
    let (_, Json(second)) = create(format!("second-{suffix}@example.invalid")).await?;

    let error = create(format!("first-{suffix}@example.invalid"))
        .await
        .expect_err("a second user cannot take the email");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("email_in_use"));
    let body = to_bytes(error.into_response().into_body(), usize::MAX).await?;
    let body: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(
        body,
        serde_json::json!({"error": "email already in use", "reason": "email_in_use"})
    );

    let error = update_user(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        Path(second.user.id),
        Json(UpdateUserRequest {
            email: Some(first.user.email.clone()),
            password: None,
            display_name: None,
        }),
    )
    .await
    .expect_err("an update cannot take another user's email");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.reason(), Some("email_in_use"));
    let email = users::get_user(&db.pool, second.user.id)
        .await?
        .ok_or("the second user is gone")?
        .email;
    assert_eq!(
        email, second.user.email,
        "the refused update changes nothing"
    );
    Ok(())
}

#[test]
fn branding_accepts_hex_colors_and_https_logos_only() {
    for (value, valid) in [
        ("#abc", true),
        ("#A1b2C3", true),
        ("abc", false),
        ("#abcd", false),
        ("#ggg", false),
        ("", false),
        ("red", false),
    ] {
        assert_eq!(is_hex_color(value), valid, "color {value:?}");
    }
    for (value, valid) in [
        ("https://cdn.example.com/logo.png", true),
        ("https://example.com:8443/a/b.svg?v=1", true),
        ("http://localhost:3000/logo.png", true),
        ("http://127.0.0.1/logo.png", true),
        ("http://[::1]/logo.png", true),
        ("http://example.com/logo.png", false),
        ("https://user:secret@example.com/logo.png", false),
        ("//example.com/logo.png", false),
        ("/logo.png", false),
        ("javascript:alert(1)", false),
        ("data:image/png;base64,AAAA", false),
        ("https://", false),
        ("", false),
    ] {
        assert_eq!(is_logo_url(value), valid, "logo {value:?}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn org_branding_updates_answer_a_field_error_for_invalid_values()
-> pplx_space_test_env::TestResult {
    use axum::http::Method;
    use serde_json::json;

    let Some(harness) = crate::routes::admin::test_fixtures::admin_router_harness().await? else {
        return Ok(());
    };
    let path = format!("/orgs/{}", harness.tenant_org);
    harness
        .assert_refused_to_non_operators(
            Method::PATCH,
            &path,
            Some(json!({"theme_primary": "#fff"})),
        )
        .await;

    for (body, field) in [
        (json!({"theme_primary": "blue"}), "theme_primary"),
        (json!({"theme_secondary": "#12345"}), "theme_secondary"),
        (
            json!({"logo_url": "http://example.com/logo.png"}),
            "logo_url",
        ),
        (
            json!({"theme_primary": "#fff", "logo_url": "ftp://example.com/x"}),
            "logo_url",
        ),
    ] {
        let (status, error) = harness
            .as_operator(Method::PATCH, &path, &[], Some(body))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["field"], field, "{error}");
    }
    let (_, unchanged) = harness.as_operator(Method::GET, &path, &[], None).await;
    assert_eq!(
        unchanged["theme_primary"],
        serde_json::Value::Null,
        "a refused patch writes nothing"
    );

    let (status, org) = harness
        .as_operator(
            Method::PATCH,
            &path,
            &[],
            Some(json!({
                "theme_primary": "#0a7",
                "theme_secondary": "#00AA77",
                "logo_url": "https://cdn.example.com/logo.png"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{org}");
    assert_eq!(org["theme_primary"], "#0a7");
    assert_eq!(org["logo_url"], "https://cdn.example.com/logo.png");
    let (status, org) = harness
        .as_operator(Method::PATCH, &path, &[], Some(json!({"logo_url": null})))
        .await;
    assert_eq!(status, StatusCode::OK, "{org}");
    assert_eq!(
        org["logo_url"],
        serde_json::Value::Null,
        "null still clears"
    );
    assert_eq!(
        org["theme_primary"], "#0a7",
        "a field the patch omits is kept"
    );
    assert_eq!(
        org["theme_secondary"], "#00AA77",
        "a field the patch omits is kept"
    );

    // A value stored before validation existed is re-sent unchanged by the
    // console's save; only a field the patch changes is checked.
    organizations::update_organization(
        &harness.db.pool,
        harness.tenant_org,
        pplx_space_accounts_store::OrganizationPatch {
            name: None,
            slug: None,
            theme_primary: Some(Some("blue".to_owned())),
            theme_secondary: None,
            logo_url: None,
            snapshot_base_object_storage_uri: None,
            byok_enabled: None,
        },
    )
    .await?
    .ok_or("the tenant org is gone")?;
    let (status, org) = harness
        .as_operator(
            Method::PATCH,
            &path,
            &[],
            Some(json!({"theme_primary": "blue", "theme_secondary": "#123", "logo_url": null})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{org}");
    assert_eq!(org["theme_secondary"], "#123");
    let (status, error) = harness
        .as_operator(
            Method::PATCH,
            &path,
            &[],
            Some(json!({"theme_primary": "green"})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["field"], "theme_primary");

    let (status, error) = harness
        .as_operator(
            Method::POST,
            "/orgs",
            &[],
            Some(json!({"name": "Branded", "slug": "branded", "theme_primary": "nope"})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["field"], "theme_primary");
    Ok(())
}
