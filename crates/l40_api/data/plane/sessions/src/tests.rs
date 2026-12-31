use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{NewOrganization, NewUser, UserRole, organizations, users};
use pplx_space_data_plane_session_store::direct::SessionRoute;

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_public_api::PublicOperationEventType;
use pplx_space_public_operation_test_fixtures::aged;
use pplx_space_sql_locator::sql;

use super::*;
use sqlx::PgPool;

use pplx_space_test_env::TestResult;

/// [`PublicSessionStore::create_session`] with nothing to refuse it.
async fn create_unrefused(
    store: &PublicSessionStore,
    input: CreatePublicSession<'_>,
) -> Result<PublicSession, PublicSessionStoreError> {
    match store
        .create_session(input, || Ok::<(), std::convert::Infallible>(()))
        .await?
    {
        Ok(session) => Ok(session),
        Err(never) => match never {},
    }
}

#[test]
fn events_url_is_only_exposed_for_event_stream_sessions() {
    let process_id = DataPlaneSessionId::Process(Default::default());
    assert_eq!(
        events_url("https://dp.example/", process_id, SessionKind::Process),
        Some(format!(
            "https://dp.example/v1/sessions/{process_id}/events"
        ))
    );

    let file_watch_id = DataPlaneSessionId::FileWatch(Default::default());
    assert_eq!(
        events_url("", file_watch_id, SessionKind::FileWatch),
        Some(format!("/v1/sessions/{file_watch_id}/events"))
    );

    let terminal_id = DataPlaneSessionId::Terminal(Default::default());
    assert_eq!(
        events_url("https://dp.example", terminal_id, SessionKind::Terminal),
        None
    );
}

/// The session row stores the hex SHA-256 of the token, which the data plane's
/// `token_sha256` (`pplx-space-data-plane-server`) must reproduce from a
/// presented token. Pins this side to the SHA-256 test vector; the data plane
/// pins its side to the same one.
#[test]
fn hash_token_is_the_hex_sha256_of_the_token() {
    assert_eq!(
        hash_token("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[tokio::test]
async fn create_terminal_session_persists_scoped_token_and_operation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"command": [], "env": {}});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Terminal,
        None,
        None,
        None,
        &request,
    );
    let key = IdempotencyKey::parse("terminal-session-1")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "https://dp.example");

    let session = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Terminal,
            target_port: None,
            target_protocol: None,
            target_path: None,
            adapter_state: request,
            fingerprint_payload: &fingerprint,
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/terminal-sessions",
                ),
                key: &key,
            },
        },
    )
    .await?;

    assert_eq!(session.kind, SessionKind::Terminal);
    assert_eq!(session.sandbox_id, public_sandbox_id);
    assert_eq!(session.scopes, vec![DataPlaneScope::TerminalConnect]);
    assert_eq!(session.reconnect_count, 0);
    assert_eq!(session.last_reconnect_reason, None);
    let attach = session.attach.expect("create returns attach token");
    assert!(attach.token.starts_with(DATA_PLANE_TOKEN_PREFIX));
    assert_eq!(
        attach.url,
        format!("https://dp.example/v1/sessions/{}/attach", session.id)
    );
    assert_eq!(attach.events_url, None);
    assert_eq!(
        attach.token_transport,
        vec![
            DataPlaneTokenTransport::FirstFrame,
            DataPlaneTokenTransport::SecWebSocketProtocol,
            DataPlaneTokenTransport::AuthorizationHeader,
        ]
    );

    let route = session_route(&db.pool, session.id).await?;
    let stored: (String, Vec<String>, i64) = (
        route.token_hash.ok_or("the session keeps its token hash")?,
        route.scopes,
        i64::try_from(operations_on(&db.pool, None, session.id).await?.len())?,
    );
    assert_ne!(stored.0, attach.token);
    assert_eq!(stored.1, vec!["terminal:connect".to_string()]);
    assert_eq!(stored.2, 1);

    let operation_id = operations_on(&db.pool, Some(OrgId::from_uuid(org_id)), session.id)
        .await?
        .first()
        .ok_or("the session has an operation")?
        .operation
        .operation_id;
    let operation =
        pplx_space_public_operation_engine::public_operations::PublicOperationStore::new(
            db.pool.clone(),
        )
        .fetch_operation(
            OrgId::from_uuid(org_id),
            pplx_space_public_api::OperationId::from_uuid(operation_id),
        )
        .await?
        .expect("session operation should be tenant-visible");
    assert_eq!(
        operation.result,
        Some(PublicOperationResult::Session(
            PublicSessionOperationResult {
                session_id: session.id,
                sandbox_id: public_sandbox_id,
                kind: SessionKind::Terminal,
            }
        ))
    );

    let fetched = store
        .fetch_session(OrgId::from_uuid(org_id), public_sandbox_id, session.id)
        .await?
        .expect("created session should be fetchable");
    assert_eq!(fetched.id, session.id);
    assert_eq!(fetched.reconnect_count, 0);
    assert_eq!(fetched.last_reconnect_reason, None);
    assert!(fetched.attach.is_none());
    Ok(())
}

#[tokio::test]
async fn idempotency_replay_reuses_session_and_mints_new_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"protocol": "cdp", "port": 9222});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Protocol,
        Some(9222),
        Some(SessionTargetProtocol::Cdp),
        None,
        &request,
    );
    let key = IdempotencyKey::parse("protocol-session-1")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");

    let input = CreatePublicSession {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        sandbox_id: public_sandbox_id,
        kind: SessionKind::Protocol,
        target_port: Some(9222),
        target_protocol: Some(SessionTargetProtocol::Cdp),
        target_path: None,
        adapter_state: request,
        fingerprint_payload: &fingerprint,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new(
                "/v1/sandboxes/{sandbox_id}/protocol-sessions",
            ),
            key: &key,
        },
    };

    let first = create_unrefused(&store, input.clone()).await?;
    let second = create_unrefused(&store, input).await?;
    assert_eq!(first.id, second.id);
    assert_ne!(
        first.attach.as_ref().expect("first token").token,
        second.attach.as_ref().expect("second token").token,
    );
    assert_eq!(second.target_protocol, Some(SessionTargetProtocol::Cdp));
    assert_eq!(second.target_port, Some(9222));
    assert_eq!(second.scopes, vec![DataPlaneScope::ProtocolConnect]);
    let attach = second.attach.expect("replay returns attach token");
    assert_eq!(attach.url, format!("/v1/sessions/{}/proxy", second.id));
    assert_eq!(attach.events_url, None);
    assert_eq!(
        attach.token_transport,
        vec![
            DataPlaneTokenTransport::AuthorizationHeader,
            DataPlaneTokenTransport::SecWebSocketProtocol,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn create_session_reuses_key_after_idempotency_retention_expires() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"command": [], "env": {}});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Terminal,
        None,
        None,
        None,
        &request,
    );
    let key = IdempotencyKey::parse("expired-terminal-session-key")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");
    let input = CreatePublicSession {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        sandbox_id: public_sandbox_id,
        kind: SessionKind::Terminal,
        target_port: None,
        target_protocol: None,
        target_path: None,
        adapter_state: request,
        fingerprint_payload: &fingerprint,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new(
                "/v1/sandboxes/{sandbox_id}/terminal-sessions",
            ),
            key: &key,
        },
    };

    let first = create_unrefused(&store, input.clone()).await?;
    aged::idempotency_record_expired(&db.pool, OrgId::from_uuid(org_id), key.as_str()).await?;

    let second = create_unrefused(&store, input).await?;
    assert_ne!(second.id, first.id);
    let session_count = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*)
         FROM data_plane_sessions
         WHERE org_id = $1 AND sandbox_id = $2"
    ))
    .bind(org_id)
    .bind(public_sandbox_id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(session_count, 2);
    Ok(())
}

/// Keep `sqlx::query` events enabled for the whole test process.
///
/// Scoped subscribers on other test threads come and go concurrently, and a
/// callsite-interest rebuild racing ours can compute the global max level (and
/// cached interest) from a dispatcher set that no longer includes ours, which
/// silently drops every event we meant to count. One process-lifetime
/// dispatcher that accepts everything keeps each rebuild's answer "enabled";
/// events still reach only the subscriber in scope on this thread.
fn keep_query_events_enabled() {
    static ALWAYS_ENABLED: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    ALWAYS_ENABLED.get_or_init(|| tracing::Dispatch::new(tracing_subscriber::registry()));
    tracing::callsite::rebuild_interest_cache();
}

/// The session and its `sql!` locators (or the leading keyword, such as
/// `COMMIT`) of every statement one `create_session` sends, in order.
async fn create_statements(
    store: &PublicSessionStore,
    input: CreatePublicSession<'_>,
) -> Result<(PublicSession, Vec<String>), PublicSessionStoreError> {
    use pplx_space_observability::test_capture::{CapturedEventsLayer, field_value};
    use tracing_subscriber::layer::SubscriberExt;

    let layer = CapturedEventsLayer::new().with_target("sqlx::query");
    let events = layer.events();
    let session = {
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        keep_query_events_enabled();
        create_unrefused(store, input).await?
    };
    let statements = events
        .events()
        .iter()
        .map(|event| {
            let summary = field_value(event, "summary").unwrap_or_default();
            let statement = field_value(event, "db.statement").unwrap_or_default();
            let sql = if statement.is_empty() {
                summary
            } else {
                statement
            };
            match sql
                .trim_start()
                .strip_prefix("/*")
                .and_then(|rest| rest.split_once("*/"))
            {
                Some((locator, _)) => locator.to_string(),
                None => sql
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_string(),
            }
        })
        .collect();
    Ok((session, statements))
}

#[tokio::test(flavor = "current_thread")]
async fn create_session_sends_one_statement_per_write() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"command": ["echo", "hello"]});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Process,
        None,
        None,
        None,
        &request,
    );
    let key = IdempotencyKey::parse("counted-command-key")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");
    let input = CreatePublicSession {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        sandbox_id: public_sandbox_id,
        kind: SessionKind::Process,
        target_port: None,
        target_protocol: None,
        target_path: None,
        adapter_state: request,
        fingerprint_payload: &fingerprint,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}/commands"),
            key: &key,
        },
    };

    // Lock, lookup (discarding an expired record), session, operation with
    // its event, idempotency record, commit. This was nine before the
    // expired-record delete, the event, and the session re-read were folded.
    let (first, statements) = create_statements(&store, input.clone()).await?;
    assert_eq!(statements.len(), 6, "{statements:#?}");
    assert_eq!(statements.last().map(String::as_str), Some("COMMIT"));
    assert_eq!(first.kind, SessionKind::Process);
    assert_eq!(first.state, SessionState::Pending);
    assert!(first.attach.is_some());
    let fetched = store
        .fetch_session(OrgId::from_uuid(org_id), public_sandbox_id, first.id)
        .await?
        .expect("created session should be fetchable");
    assert_eq!(fetched.created_at, first.created_at);
    assert_eq!(fetched.updated_at, first.updated_at);
    assert_eq!(fetched.expires_at, first.expires_at);

    // The folded event is still the operation's first and only one.
    let operation_id = operations_on(&db.pool, Some(OrgId::from_uuid(org_id)), first.id)
        .await?
        .first()
        .ok_or("the session has an operation")?
        .operation
        .operation_id;
    let events = pplx_space_public_operation_engine::public_operations::PublicOperationStore::new(
        db.pool.clone(),
    )
    .fetch_operation_events(
        OrgId::from_uuid(org_id),
        pplx_space_public_api::OperationId::from_uuid(operation_id),
        None,
        10,
    )
    .await?
    .expect("session operation should be tenant-visible");
    assert_eq!(events.len(), 1, "{events:#?}");
    let event = events.first().expect("one event");
    assert_eq!(event.sequence, 1);
    assert_eq!(event.event_type, PublicOperationEventType::Completed);
    assert_eq!(
        event.event.pointer("/state"),
        Some(&serde_json::json!("succeeded"))
    );
    assert_eq!(
        event.event.pointer("/result/session_id"),
        Some(&serde_json::json!(first.id.to_string()))
    );

    // A replay reads the session the record points to; it is unchanged.
    let (replayed, statements) = create_statements(&store, input.clone()).await?;
    assert_eq!(replayed.id, first.id);
    assert_eq!(statements.len(), 6, "{statements:#?}");

    // Past retention the key starts a new session in the same six, and its
    // record replaces the expired one rather than colliding with it.
    aged::idempotency_record_expired(&db.pool, OrgId::from_uuid(org_id), key.as_str()).await?;
    let (renewed, statements) = create_statements(&store, input).await?;
    assert_ne!(renewed.id, first.id);
    assert_eq!(statements.len(), 6, "{statements:#?}");
    let records: Vec<(Uuid, bool)> = sqlx::query_as(sql!(
        "SELECT r.operation_id, r.expires_at > NOW()
         FROM public_idempotency_records r
         WHERE r.org_id = $1 AND r.idempotency_key = $2"
    ))
    .bind(org_id)
    .bind(key.as_str())
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(records.len(), 1, "{records:#?}");
    assert_ne!(records.first().map(|r| r.0), Some(operation_id));
    assert_eq!(records.first().map(|r| r.1), Some(true));
    Ok(())
}

#[tokio::test]
async fn concurrent_idempotent_create_replays_one_session() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"protocol": "cdp", "port": 9222});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Protocol,
        Some(9222),
        Some(SessionTargetProtocol::Cdp),
        None,
        &request,
    );
    let key = IdempotencyKey::parse("protocol-session-concurrent")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");
    let input = CreatePublicSession {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        sandbox_id: public_sandbox_id,
        kind: SessionKind::Protocol,
        target_port: Some(9222),
        target_protocol: Some(SessionTargetProtocol::Cdp),
        target_path: None,
        adapter_state: request,
        fingerprint_payload: &fingerprint,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new(
                "/v1/sandboxes/{sandbox_id}/protocol-sessions",
            ),
            key: &key,
        },
    };

    let results =
        futures_util::future::join_all((0..16).map(|_| create_unrefused(&store, input.clone())))
            .await;
    let mut sessions = Vec::new();
    for result in results {
        sessions.push(result?);
    }

    let first_id = sessions[0].id;
    assert!(sessions.iter().all(|session| session.id == first_id));
    let session_count = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*)
         FROM data_plane_sessions
         WHERE org_id = $1 AND sandbox_id = $2"
    ))
    .bind(org_id)
    .bind(public_sandbox_id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(session_count, 1);

    let operation_count = operations_on(&db.pool, Some(OrgId::from_uuid(org_id)), first_id)
        .await?
        .len();
    assert_eq!(operation_count, 1);
    Ok(())
}

#[tokio::test]
async fn create_port_session_advertises_proxy_endpoint_and_header_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"port": 8080, "protocol": "http"});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Port,
        Some(8080),
        Some(SessionTargetProtocol::Http),
        None,
        &request,
    );
    let key = IdempotencyKey::parse("port-session-proxy-contract")?;
    let store =
        PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "https://dp.example/");

    let session = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Port,
            target_port: Some(8080),
            target_protocol: Some(SessionTargetProtocol::Http),
            target_path: None,
            adapter_state: request,
            fingerprint_payload: &fingerprint,
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/port-sessions",
                ),
                key: &key,
            },
        },
    )
    .await?;

    assert_eq!(session.kind, SessionKind::Port);
    assert_eq!(session.target_port, Some(8080));
    assert_eq!(session.target_protocol, Some(SessionTargetProtocol::Http));
    assert_eq!(session.scopes, vec![DataPlaneScope::PortConnect]);
    let attach = session.attach.expect("create returns attach token");
    assert_eq!(
        attach.url,
        format!("https://dp.example/v1/sessions/{}/proxy", session.id)
    );
    assert_eq!(attach.events_url, None);
    assert_eq!(
        attach.token_transport,
        vec![
            DataPlaneTokenTransport::AuthorizationHeader,
            DataPlaneTokenTransport::SecWebSocketProtocol,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn idempotency_rejects_fingerprint_mismatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let first_request = serde_json::json!({"port": 8080, "protocol": "http"});
    let second_request = serde_json::json!({"port": 9090, "protocol": "http"});
    let key = IdempotencyKey::parse("port-session-1")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");

    create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Port,
            target_port: Some(8080),
            target_protocol: Some(SessionTargetProtocol::Http),
            target_path: None,
            adapter_state: first_request.clone(),
            fingerprint_payload: &session_fingerprint_payload(
                public_sandbox_id,
                SessionKind::Port,
                Some(8080),
                Some(SessionTargetProtocol::Http),
                None,
                &first_request,
            ),
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/port-sessions",
                ),
                key: &key,
            },
        },
    )
    .await?;

    let conflict = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Port,
            target_port: Some(9090),
            target_protocol: Some(SessionTargetProtocol::Http),
            target_path: None,
            adapter_state: second_request.clone(),
            fingerprint_payload: &session_fingerprint_payload(
                public_sandbox_id,
                SessionKind::Port,
                Some(9090),
                Some(SessionTargetProtocol::Http),
                None,
                &second_request,
            ),
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/port-sessions",
                ),
                key: &key,
            },
        },
    )
    .await
    .expect_err("mismatched idempotency fingerprint must fail");
    assert!(matches!(
        conflict,
        PublicSessionStoreError::IdempotencyConflict
    ));
    Ok(())
}

#[tokio::test]
async fn list_sessions_filters_by_kind_and_returns_without_attach_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");
    let terminal_key = IdempotencyKey::parse("list-terminal-session")?;

    let terminal_request = serde_json::json!({"command": [], "env": {}});
    let terminal = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Terminal,
            target_port: None,
            target_protocol: None,
            target_path: None,
            adapter_state: terminal_request.clone(),
            fingerprint_payload: &session_fingerprint_payload(
                public_sandbox_id,
                SessionKind::Terminal,
                None,
                None,
                None,
                &terminal_request,
            ),
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/terminal-sessions",
                ),
                key: &terminal_key,
            },
        },
    )
    .await?;

    let port_key = IdempotencyKey::parse("list-port-session")?;
    let port_request = serde_json::json!({"port": 8080, "protocol": "http"});
    let port = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Port,
            target_port: Some(8080),
            target_protocol: Some(SessionTargetProtocol::Http),
            target_path: None,
            adapter_state: port_request.clone(),
            fingerprint_payload: &session_fingerprint_payload(
                public_sandbox_id,
                SessionKind::Port,
                Some(8080),
                Some(SessionTargetProtocol::Http),
                None,
                &port_request,
            ),
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/port-sessions",
                ),
                key: &port_key,
            },
        },
    )
    .await?;

    let all = store
        .list_sessions(ListPublicSessions {
            org_id: OrgId::from_uuid(org_id),
            sandbox_id: public_sandbox_id,
            kind: None,
            cursor: None,
            limit: 10,
        })
        .await?;
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|session| session.attach.is_none()));
    assert!(all.iter().any(|session| session.id == terminal.id));
    assert!(all.iter().any(|session| session.id == port.id));

    let terminals = store
        .list_sessions(ListPublicSessions {
            org_id: OrgId::from_uuid(org_id),
            sandbox_id: public_sandbox_id,
            kind: Some(SessionKind::Terminal),
            cursor: None,
            limit: 10,
        })
        .await?;
    assert_eq!(terminals.len(), 1);
    assert_eq!(terminals[0].id, terminal.id);
    Ok(())
}

#[tokio::test]
async fn revoke_session_marks_revoked_and_is_idempotent() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"command": [], "env": {}});
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "");
    let key = IdempotencyKey::parse("revoke-terminal-session")?;
    let session = create_unrefused(
        &store,
        CreatePublicSession {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            sandbox_id: public_sandbox_id,
            kind: SessionKind::Terminal,
            target_port: None,
            target_protocol: None,
            target_path: None,
            adapter_state: request.clone(),
            fingerprint_payload: &session_fingerprint_payload(
                public_sandbox_id,
                SessionKind::Terminal,
                None,
                None,
                None,
                &request,
            ),
            idempotency: CreatePublicSessionIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new(
                    "/v1/sandboxes/{sandbox_id}/terminal-sessions",
                ),
                key: &key,
            },
        },
    )
    .await?;

    let revoked = store
        .revoke_session(RevokePublicSession {
            org_id: OrgId::from_uuid(org_id),
            sandbox_id: public_sandbox_id,
            session_id: session.id,
            reason: "user_requested",
        })
        .await?
        .expect("session should be revoked");
    assert_eq!(revoked.state, SessionState::Revoked);
    assert!(revoked.attach.is_none());

    let first_row: (i64, String, String, Option<String>, Option<OffsetDateTime>) =
        sqlx::query_as(sql!(
            "SELECT revocation_epoch,
                    revocation_status,
                    state,
                    token_hash,
                    attach_deadline_at
             FROM data_plane_sessions
             WHERE session_id = $1"
        ))
        .bind(session.id.to_string())
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(first_row.0, 1);
    assert_eq!(first_row.1, "revoked");
    assert_eq!(first_row.2, "revoked");
    assert!(first_row.3.is_none());
    assert!(first_row.4.is_none());

    let revoked_again = store
        .revoke_session(RevokePublicSession {
            org_id: OrgId::from_uuid(org_id),
            sandbox_id: public_sandbox_id,
            session_id: session.id,
            reason: "user_requested",
        })
        .await?
        .expect("second revoke should return the session");
    assert_eq!(revoked_again.state, SessionState::Revoked);

    let revocation = pplx_space_data_plane_session_store::live_session_revocation(
        &db.pool,
        &session.id.to_string(),
        None,
    )
    .await?
    .ok_or("the revoked session is still stored")?;
    let (session_epoch, org_epoch) = (revocation.revocation_epoch, revocation.org_revocation_epoch);
    assert_eq!(session_epoch, 1);
    assert_eq!(org_epoch, 1);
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
///
/// The writers, arguments and transaction are those api's
/// `test_support::seed_sandbox` runs for this seed, which this crate's tests
/// cannot reach.
async fn seed_sandbox(pool: &PgPool, org_id: OrgId, user_id: UserId) -> TestResult<Uuid> {
    use pplx_space_sandbox_store::create;

    let id = pplx_space_sandbox_model::SandboxId::new();
    let no_env = std::collections::BTreeMap::new();
    let no_metadata = pplx_space_sandbox_store::SandboxMetadata::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::default();
    let mut tx = pool.begin().await?;
    create::insert_unplaced(
        &mut *tx,
        &pplx_space_sandbox_store::SandboxCreate {
            id,
            name: None,
            user_id,
            org_id,
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes.as_str(),
            template: "seed",
            content_hash: "sha256:seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &no_env,
            metadata: &no_metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        60,
    )
    .await?;
    if !create::finalize_created(
        &mut *tx,
        id,
        pplx_space_sandbox_model::SandboxLifecycle::Started.as_str(),
        "on_node",
        None,
        true,
        None,
    )
    .await?
    {
        return Err(format!("sandbox {id}: the create did not finish").into());
    }
    tx.commit().await?;
    Ok(id.as_uuid())
}

/// One terminal session create, replayable with the same key and body.
struct ReplayableCreate {
    store: PublicSessionStore,
    org_id: OrgId,
    actor_id: UserId,
    sandbox_id: PublicSandboxId,
    request: serde_json::Value,
    fingerprint: serde_json::Value,
    key: IdempotencyKey,
}

impl ReplayableCreate {
    async fn seed(pool: &PgPool, key: &str) -> TestResult<Self> {
        let org_id = OrgId::from_uuid(seed_org(pool).await?);
        let actor_id = UserId::from_uuid(seed_user(pool, org_id).await?);
        let sandbox_id = PublicSandboxId::from_uuid(seed_sandbox(pool, org_id, actor_id).await?);
        let request = serde_json::json!({"command": [], "env": {}});
        let fingerprint = session_fingerprint_payload(
            sandbox_id,
            SessionKind::Terminal,
            None,
            None,
            None,
            &request,
        );
        Ok(Self {
            store: PublicSessionStore::with_data_plane_base_url(pool.clone(), ""),
            org_id,
            actor_id,
            sandbox_id,
            request,
            fingerprint,
            key: IdempotencyKey::parse(key)?,
        })
    }

    async fn create(&self) -> Result<PublicSession, PublicSessionStoreError> {
        create_unrefused(
            &self.store,
            CreatePublicSession {
                org_id: self.org_id,
                actor_user_id: Some(self.actor_id),
                sandbox_id: self.sandbox_id,
                kind: SessionKind::Terminal,
                target_port: None,
                target_protocol: None,
                target_path: None,
                adapter_state: self.request.clone(),
                fingerprint_payload: &self.fingerprint,
                idempotency: CreatePublicSessionIdempotency {
                    method: HttpOperationMethod::Post,
                    path_template: OperationPathTemplate::new(
                        "/v1/sandboxes/{sandbox_id}/terminal-sessions",
                    ),
                    key: &self.key,
                },
            },
        )
        .await
    }
}

#[tokio::test]
async fn grant_replay_binds_actor_and_launch_without_storing_a_runnable_route() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let seed = ReplayableCreate::seed(&db.pool, "report").await?;
    let now = OffsetDateTime::now_utc();
    let grant = grants::Reservation {
        org_id: seed.org_id,
        actor_id: seed.actor_id,
        sandbox_id: seed.sandbox_id.into(),
        node_id: pplx_space_accounts::NodeId::new(),
        activation_id: pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
        execution_generation: pplx_space_sandbox_model::ExecutionGeneration::new(1)?,
        revision: 1,
        daemon_id: "guest".into(),
        request_id: Uuid::now_v7(),
        operation_id: Uuid::now_v7(),
        launch_digest: [8; 32],
        specification: grants::LaunchSpec {
            name: "report".into(),
            executable: "/bin/report".into(),
            pod_uid: None,
            allow_vm_fence: true,
            issued_at: 1,
            withdrawal_margin_ms: 40_000,
        },
        start_by: now + time::Duration::seconds(30),
        recover_by: now + time::Duration::minutes(1),
        expires_at: now + time::Duration::minutes(2),
    };
    let input = CreatePublicSession {
        org_id: seed.org_id,
        actor_user_id: Some(seed.actor_id),
        sandbox_id: seed.sandbox_id,
        kind: SessionKind::Process,
        target_port: None,
        target_protocol: None,
        target_path: None,
        adapter_state: seed.request.clone(),
        fingerprint_payload: &seed.request,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}/commands"),
            key: &seed.key,
        },
    };
    let admit = || Ok::<_, std::convert::Infallible>(());
    let session = seed
        .store
        .create_with_reservation(input.clone(), Some(&grant), admit)
        .await?
        .unwrap();
    let replay = seed
        .store
        .create_with_reservation(input.clone(), Some(&grant), || Err("launch window closed"))
        .await?
        .unwrap();
    assert_eq!(session.id, replay.id);
    let route = session_route(&db.pool, session.id).await?;
    assert!(route.guarded);
    let subject = seed.store.guarded_subject(session.id).await?.unwrap();
    assert_eq!(subject.actor_id, seed.actor_id);
    assert_eq!(
        subject.token_hash,
        hash_token(&replay.attach.as_ref().unwrap().token)
    );
    let stored = serde_json::from_str::<serde_json::Value>(&route.adapter_state_json)?;
    assert_eq!(stored["operation_id"], grant.operation_id.to_string());
    Uuid::parse_str(stored["dispatch_id"].as_str().unwrap())?;
    assert_eq!(stored.as_object().unwrap().len(), 2);
    let mut other = input.clone();
    let mut other_grant = grant.clone();
    other_grant.actor_id = UserId::from_uuid(seed_user(&db.pool, seed.org_id).await?);
    other.actor_user_id = Some(other_grant.actor_id);
    let mut changed = grant.clone();
    changed.launch_digest[0] ^= 1;
    for (attempt, reservation) in [
        (other.clone(), Some(&grant)),
        (other, Some(&other_grant)),
        (input.clone(), Some(&changed)),
        (input.clone(), None),
    ] {
        assert!(matches!(
            seed.store
                .create_with_reservation(attempt, reservation, admit)
                .await,
            Err(PublicSessionStoreError::IdempotencyConflict)
        ));
    }
    let mut tx = db.pool.begin().await?;
    data_plane_session_store::advance_org_revocation_epoch(&mut *tx, seed.org_id).await?;
    tx.commit().await?;
    let fresh = seed.store.guarded_subject(session.id).await?.unwrap();
    assert!(fresh.org_epoch > subject.org_epoch);
    assert_eq!(fresh.session_epoch, subject.session_epoch);
    assert_eq!(
        seed.store
            .create_with_reservation(input.clone(), Some(&grant), admit)
            .await?
            .unwrap()
            .id,
        session.id
    );
    seed.store
        .revoke_session(RevokePublicSession {
            org_id: seed.org_id,
            sandbox_id: seed.sandbox_id,
            session_id: session.id,
            reason: "user_requested",
        })
        .await?
        .unwrap();
    assert!(seed.store.guarded_subject(session.id).await?.is_none());
    assert!(matches!(
        seed.store
            .create_with_reservation(input, Some(&grant), admit)
            .await,
        Err(PublicSessionStoreError::SessionEnded)
    ));
    Ok(())
}

async fn stored_token_hash(
    pool: &PgPool,
    session_id: DataPlaneSessionId,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar::<_, Option<String>>(sql!(
        "SELECT token_hash FROM data_plane_sessions WHERE session_id = $1"
    ))
    .bind(session_id.to_string())
    .fetch_one(pool)
    .await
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

#[tokio::test]
async fn replay_of_a_revoked_session_is_refused_without_a_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let create = ReplayableCreate::seed(&db.pool, "revoked-session-replay").await?;
    let first = create.create().await?;
    create
        .store
        .revoke_session(RevokePublicSession {
            org_id: create.org_id,
            sandbox_id: create.sandbox_id,
            session_id: first.id,
            reason: "user_requested",
        })
        .await?
        .expect("session should be revoked");

    let replay = create
        .create()
        .await
        .expect_err("a revoked session's replay must not mint a token");
    assert!(
        matches!(replay, PublicSessionStoreError::SessionEnded),
        "{replay:?}"
    );
    assert_eq!(stored_token_hash(&db.pool, first.id).await?, None);
    Ok(())
}

/// The guard reads `revocation_status`, not `state`: a session whose
/// revocation has started is refused while its state is still `pending`.
#[tokio::test]
async fn replay_is_refused_once_revocation_starts_while_still_pending() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for status in ["revoking", "revoked"] {
        let create = ReplayableCreate::seed(&db.pool, &format!("{status}-status-replay")).await?;
        let first = create.create().await?;
        let first_hash = hash_token(&first.attach.as_ref().expect("attach token").token);
        sqlx::query(sql!(
            "UPDATE data_plane_sessions SET revocation_status = $2 WHERE session_id = $1"
        ))
        .bind(first.id.to_string())
        .bind(status)
        .execute(&db.pool)
        .await?;

        let replay = create.create().await.expect_err(status);
        assert!(
            matches!(replay, PublicSessionStoreError::SessionEnded),
            "{status}: {replay:?}"
        );
        assert_eq!(
            stored_token_hash(&db.pool, first.id).await?,
            Some(first_hash),
            "{status}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn replay_of_an_expired_session_is_refused() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let create = ReplayableCreate::seed(&db.pool, "expired-session-replay").await?;
    let first = create.create().await?;
    let first_hash = hash_token(&first.attach.as_ref().expect("attach token").token);
    sqlx::query(sql!(
        "UPDATE data_plane_sessions
         SET expires_at = NOW() - INTERVAL '1 minute'
         WHERE session_id = $1"
    ))
    .bind(first.id.to_string())
    .execute(&db.pool)
    .await?;

    let replay = create
        .create()
        .await
        .expect_err("an expired session's replay must be refused");
    assert!(
        matches!(replay, PublicSessionStoreError::SessionEnded),
        "{replay:?}"
    );
    assert_eq!(
        stored_token_hash(&db.pool, first.id).await?,
        Some(first_hash)
    );
    Ok(())
}

/// Retention deletes an ended session's row long before its idempotency key
/// expires. The replay is still refused rather than run as a new create.
#[tokio::test]
async fn replay_of_a_revoked_session_is_refused_after_its_row_is_swept() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let create = ReplayableCreate::seed(&db.pool, "swept-session-replay").await?;
    let first = create.create().await?;
    create
        .store
        .revoke_session(RevokePublicSession {
            org_id: create.org_id,
            sandbox_id: create.sandbox_id,
            session_id: first.id,
            reason: "user_requested",
        })
        .await?
        .expect("session should be revoked");
    // Retention sweeps it: revoked, and last updated before this statement.
    let swept =
        pplx_space_data_plane_session_store::delete_ended_sessions(&db.pool, 0, 100).await?;
    if swept != 1 {
        return Err(format!("retention swept {swept} sessions, not the revoked one").into());
    }

    let replay = create
        .create()
        .await
        .expect_err("a swept session's replay must be refused");
    assert!(
        matches!(replay, PublicSessionStoreError::SessionEnded),
        "{replay:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn response_only_idempotency_skips_operation_writes_and_replays() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        OrgId::from_uuid(org_id),
        UserId::from_uuid(actor_id),
    )
    .await?;
    let public_sandbox_id = PublicSandboxId::from_uuid(sandbox_id);
    let request = serde_json::json!({"command": ["echo", "hello"]});
    let fingerprint = session_fingerprint_payload(
        public_sandbox_id,
        SessionKind::Process,
        None,
        None,
        None,
        &request,
    );
    let key = IdempotencyKey::parse("response-only-session-1")?;
    let store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "")
        .with_response_only_idempotency(true);
    let input = CreatePublicSession {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        sandbox_id: public_sandbox_id,
        kind: SessionKind::Process,
        target_port: None,
        target_protocol: None,
        target_path: None,
        adapter_state: request,
        fingerprint_payload: &fingerprint,
        idempotency: CreatePublicSessionIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}/commands"),
            key: &key,
        },
    };

    // Lock, lookup, session insert, response-only idempotency record, commit.
    let (first, statements) = create_statements(&store, input.clone()).await?;
    assert_eq!(statements.len(), 5, "{statements:#?}");
    assert_eq!(statements.last().map(String::as_str), Some("COMMIT"));
    assert!(
        operations_on(&db.pool, Some(OrgId::from_uuid(org_id)), first.id)
            .await?
            .is_empty()
    );

    // Replay resolves session_id directly from response_json without querying
    // public_operations.
    let (replayed, statements) = create_statements(&store, input.clone()).await?;
    assert_eq!(replayed.id, first.id);
    assert_eq!(statements.len(), 5, "{statements:#?}");
    assert_ne!(
        first.attach.as_ref().expect("first token").token,
        replayed.attach.as_ref().expect("replayed token").token,
    );

    // A default store (with response_only_idempotency = false) can also replay
    // a response-only record cleanly.
    let default_store = PublicSessionStore::with_data_plane_base_url(db.pool.clone(), "")
        .with_response_only_idempotency(false);
    let cross_replayed = create_unrefused(&default_store, input.clone()).await?;
    assert_eq!(cross_replayed.id, first.id);

    // Past retention the key starts a new session in five statements.
    aged::idempotency_record_expired(&db.pool, OrgId::from_uuid(org_id), key.as_str()).await?;
    let (renewed, statements) = create_statements(&store, input).await?;
    assert_ne!(renewed.id, first.id);
    assert_eq!(statements.len(), 5, "{statements:#?}");
    Ok(())
}

#[tokio::test]
async fn response_only_store_replays_legacy_operation_linked_record() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut create = ReplayableCreate::seed(&db.pool, "legacy-to-response-only").await?;
    create.store = create.store.with_response_only_idempotency(false);
    let first = create.create().await?;

    // Verify the legacy writer populated operation_id with response_json NULL.
    let (op_id, response_json): (Option<Uuid>, Option<serde_json::Value>) = sqlx::query_as(sql!(
        "SELECT operation_id, response_json
         FROM public_idempotency_records
         WHERE org_id = $1 AND idempotency_key = $2"
    ))
    .bind(create.org_id.as_uuid())
    .bind(create.key.as_str())
    .fetch_one(&db.pool)
    .await?;
    assert!(op_id.is_some());
    assert!(response_json.is_none());

    // A store with response-only writes enabled still replays the legacy record.
    create.store = create.store.with_response_only_idempotency(true);
    let replayed = create.create().await?;
    assert_eq!(replayed.id, first.id);
    assert_ne!(
        first.attach.as_ref().expect("first token").token,
        replayed.attach.as_ref().expect("replayed token").token,
    );
    Ok(())
}
