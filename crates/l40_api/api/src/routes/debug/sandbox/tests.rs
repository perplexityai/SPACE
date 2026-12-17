use super::*;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

/// `GET /admin/api/v1/debug/sandbox/{id}` takes the lock wait as a retryable
/// 503 and never takes the write conflict.
///
/// This is the surface an operator reaches for while a sandbox is wedged, so
/// answering a lock wait with "Internal server error" is worst exactly when it
/// matters: the point of the read is to find out what is stuck. Two statements
/// could produce it — the authz preflight on `clusters` and the lifecycle read
/// that gates the whole response — and both went through arms that discarded
/// the error entirely (`Err(_) =>`) or logged it and returned 500.
///
/// Only what this wrapper adds is asserted: that it pins the scope to
/// `ReadOnly` — so a serialization abort takes the generic retryable 503, not
/// the write-specific 409 — and shapes a `Response`. The SQLSTATE table lives
/// once in
/// `routes::admin::tests::a_read_only_statement_is_never_blamed_for_a_write_interleave`,
/// and the handler arms that call this wrapper are covered by
/// `the_debug_handler_answers_a_contended_read_with_a_503` below — this one
/// alone would stay green if either arm dropped the call.
#[tokio::test]
async fn a_sandbox_debug_read_pins_the_scope_to_read_only()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;

    let lock_wait = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03").await,
    );
    assert_eq!(
        contention_response(&lock_wait).map(|response| response.status()),
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "a lock wait on the debug read is retryable, not internal"
    );

    let deadlock = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "40P01").await,
    );
    assert_eq!(
        contention_response(&deadlock).map(|response| response.status()),
        Some(StatusCode::SERVICE_UNAVAILABLE),
        "a debug read never takes the write-specific 409, but the retry succeeds"
    );

    // Outside the contention set: this one really is a 500.
    let violation = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "23505").await,
    );
    assert!(contention_response(&violation).is_none());

    // Closed like the sibling `raise_sqlstate` tests: each injection fails a
    // statement on the connection it borrows.
    db.pool.close().await;
    Ok(())
}

/// Both of the handler's database arms are actually wired to the disposition.
///
/// The test above asserts `contention_response` in isolation, which survives a
/// handler arm being changed or dropped — an independent review proved exactly
/// that by reverting both arms and watching it stay green. So this one drives
/// `get_sandbox_debug` itself, once per arm, against a real held lock:
/// `clusters` for the authz preflight and `sandboxes` for the lifecycle read
/// that gates the whole response. Same technique and same reason as
/// `controllers::sandbox::lifecycle::tests::a_contended_delete_precheck_stays_retryable`.
#[tokio::test]
async fn the_debug_handler_answers_a_contended_read_with_a_503()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use pplx_space_db_test_fixtures::SEED_ORG_ID;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;

    // The role-level bound, so a blocked read aborts instead of waiting for the
    // lock to be released.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "250ms")]),
        )
        .await?;
    let state = crate::routes::test_app_state_from_pool(bounded)
        .await
        .expect("app state from the test pool");

    // An org_admin of the managing org, so the gate reaches its `clusters`
    // read rather than short-circuiting on the role check.
    let actor = User {
        id: UserId::new(),
        email: "contention-probe@example.test".to_string(),
        password_hash: String::new(),
        display_name: "contention probe".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };

    // `ACCESS EXCLUSIVE` is what DDL takes; it conflicts with each read's
    // `ACCESS SHARE`, so the read blocks and then aborts with `55P03`.
    for table in ["clusters", "sandboxes"] {
        let mut blocker = db.pool.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *blocker)
        .await?;

        let response = get_sandbox_debug(
            State(state.clone()),
            axum::Extension(crate::middleware::auth::AuthUser(actor.clone())),
            Path(SandboxId::new().to_string()),
        )
        .await;

        blocker.rollback().await?;

        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "a debug read blocked behind DDL on {table} is retryable, not internal"
        );
    }

    db.pool.close().await;
    Ok(())
}

/// The debug read carries the quarantine section and each snapshot's storage
/// placement, and a sandbox with neither reads as not quarantined with empty
/// lists. The placement and quarantine rules are the stores' own tests; this
/// pins that the route attaches them.
#[tokio::test]
async fn the_debug_read_reports_quarantine_and_snapshot_storage()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use axum::extract::{Path, State};
    use pplx_space_accounts::NodeId;
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
    use pplx_space_node_test_fixtures::insert_ready_worker_node;
    use pplx_space_sandbox_model::{
        SandboxLifecycle, SandboxQuarantineHistoryAction, SandboxQuarantineNextAction,
        SandboxQuarantineReasonCode, SandboxQuarantineSource,
    };
    use pplx_space_sandbox_teardown::direct::observed_publication::DegradedObservedState;
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let actor = User {
        id: UserId::new(),
        email: "debug-read@example.test".to_string(),
        password_hash: String::new(),
        display_name: "debug read".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let artifact = uuid::Uuid::now_v7();
    let plain = SandboxId::new();
    let quarantined = SandboxId::new();
    // Both held by their node's quarantine report, on that node; the
    // quarantined one pinned to a full suspend artifact the node reported.
    for (sandbox_id, artifact) in [(plain, None), (quarantined, Some(artifact))] {
        crate::test_support::seed_sandbox(
            &db.pool,
            crate::test_support::SandboxSeed {
                placement: crate::test_support::SeedPlacement::OnNode(Some(node_id)),
                lifecycle: pplx_space_sandbox_store::StoredSandboxLifecycle::Live(
                    SandboxLifecycle::Quarantined,
                ),
                ..crate::test_support::SandboxSeed::new(
                    sandbox_id,
                    UserId::from_uuid(SEED_USER_ID),
                    OrgId::from_uuid(SEED_ORG_ID),
                    SandboxLifecycle::Quarantined,
                )
            },
        )
        .await?;
        if let Some(artifact) = artifact {
            pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
                &mut *db.pool.acquire().await?,
                sandbox_id,
                Some((LocalArtifactId::from_uuid(artifact), ArtifactKind::Full)),
                ArtifactOrigin::Suspend,
            )
            .await?;
        }
    }
    let quarantine_id = uuid::Uuid::now_v7();
    let evidence = serde_json::json!({});
    let quarantine = pplx_space_sandbox_quarantine_store::orphan_quarantine::OrphanQuarantine {
        sandbox_id: quarantined,
        quarantine_id,
        source: SandboxQuarantineSource::SbxManager,
        reason_code: SandboxQuarantineReasonCode::PauseFailed,
        reason_message: "",
        next_action: SandboxQuarantineNextAction::RequiresOperatorAttention,
        evidence: &evidence,
    };
    pplx_space_sandbox_quarantine_store::orphan_quarantine::upsert_state(
        &db.pool,
        &quarantine,
        SandboxLifecycle::Started,
        None,
    )
    .await?;
    pplx_space_sandbox_quarantine_store::orphan_quarantine::insert_history(
        &db.pool,
        &quarantine,
        uuid::Uuid::now_v7(),
        SandboxQuarantineHistoryAction::EnteredQuarantine,
    )
    .await?;
    // A ready snapshot and its object store location, written by the store's insert verb.
    let snapshot = NewSnapshot::new(
        SnapshotId::new(),
        quarantined,
        SnapshotKind::Full,
        SnapshotState::Ready,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse("s3://synthetic-bucket/snapshots/x?region=us-east-1")?,
    )
    .with_artifact(SnapshotArtifact::new(
        Some(LocalArtifactId::from_uuid(artifact)),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?);
    let mut tx = db.pool.begin().await?;
    pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    let observed =
        pplx_space_sandbox_teardown::direct::observed_publication::write_degraded_observed_states(
            &db.pool,
            node_id,
            &[DegradedObservedState {
                sandbox_id: quarantined,
                status: None,
            }],
        )
        .await?;
    if observed != [quarantined] {
        return Err(format!("the node's observation was not recorded: {observed:?}").into());
    }
    pplx_space_sandbox_store::snapshot_inventory::upsert_published(
        &db.pool,
        &[quarantined],
        serde_json::json!([{
            "sandbox_id": quarantined.as_uuid(),
            "snapshot_id": "f-synthetic",
            "type": "full",
            "state": "ready",
        }]),
    )
    .await?;

    let read = |sandbox_id: SandboxId| {
        let state = state.clone();
        let actor = actor.clone();
        async move {
            let response = get_sandbox_debug(
                State(state),
                axum::Extension(crate::middleware::auth::AuthUser(actor)),
                Path(pplx_space_public_api::PublicSandboxId::from(sandbox_id).to_string()),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1_000_000).await?;
            pplx_space_db_test_fixtures::TestDbResult::Ok(serde_json::from_slice::<
                serde_json::Value,
            >(&body)?)
        }
    };

    let body = read(plain).await?;
    assert_eq!(
        body["quarantine"],
        serde_json::json!({"quarantined": false, "active": null, "history": []})
    );
    assert_eq!(body["snapshots"]["snapshots"], serde_json::json!([]));

    let body = read(quarantined).await?;
    assert_eq!(body["quarantine"]["quarantined"], true);
    assert_eq!(
        body["quarantine"]["active"]["quarantine_id"],
        quarantine_id.to_string()
    );
    assert_eq!(body["quarantine"]["active"]["reason_code"], "pause_failed");
    assert_eq!(
        body["quarantine"]["history"][0]["action"],
        "entered_quarantine"
    );
    // A quarantined sandbox is not settled on its node, so only the object
    // store copy is reported (the placement rule is the store's own test).
    assert_eq!(
        body["snapshots"]["snapshots"][0]["storage"],
        serde_json::json!({"location": "object_store", "node_id": null})
    );
    assert_eq!(body["snapshots"].get("storage_error"), None);
    assert_eq!(
        body["snapshots"]["inventory"][0]["snapshot_id"],
        "f-synthetic"
    );
    Ok(())
}

/// The debug read reports which environment variables a sandbox has without
/// their values, in the `{ "NAME": null }` shape that replaced
/// `{ "NAME": "value" }`.
#[tokio::test]
async fn the_debug_response_lists_env_names_without_values()
-> pplx_space_db_test_fixtures::TestDbResult<()> {
    use axum::extract::{Path, State};
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let state = crate::routes::test_app_state_from_pool(db.pool.clone())
        .await
        .expect("app state from the test pool");
    let sandbox_id = SandboxId::new();
    // A Kubernetes create with that env, finished `started`.
    let env = std::collections::BTreeMap::from([
        ("SYNTHETIC_TOKEN".to_owned(), "synthetic-value-1".to_owned()),
        ("EMPTY".to_owned(), String::new()),
    ]);
    pplx_space_sandbox_store::insert_unplaced(
        &db.pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "seed",
            content_hash: "sha256:seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &env,
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        &db.pool, sandbox_id, "started", "on_node", None, true, None,
    )
    .await?
    {
        return Err("the create finishes started".into());
    }
    let actor = User {
        id: UserId::new(),
        email: "debug-reader@example.test".to_string(),
        password_hash: String::new(),
        display_name: "debug reader".to_string(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        role: crate::user_role::UserRole::OrganizationAdmin,
        owner_source: pplx_space_accounts::SandboxOwnerSource::Local,
        created_at: OffsetDateTime::now_utc(),
        updated_at: OffsetDateTime::now_utc(),
    };

    let response = get_sandbox_debug(
        State(state),
        axum::Extension(crate::middleware::auth::AuthUser(actor)),
        Path(sandbox_id.to_string()),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1_000_000).await?;
    let body: serde_json::Value = serde_json::from_slice(&body)?;
    assert_eq!(
        body["resources"]["env"],
        serde_json::json!({ "SYNTHETIC_TOKEN": null, "EMPTY": null })
    );
    assert!(!body.to_string().contains("synthetic-value-1"));
    db.pool.close().await;
    Ok(())
}
