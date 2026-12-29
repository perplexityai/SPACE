use crate::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationResult, PublicOperationStore,
};
use futures_util::StreamExt;
use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_public_api::{OperationKind, OperationTargetType};
use pplx_space_public_operation_store::operations;
use uuid::Uuid;

use super::*;

fn operation_event(sequence: i64) -> PublicOperationEvent {
    PublicOperationEvent {
        operation_id: OperationId::new(),
        sequence,
        event_type: PublicOperationEventType::Claimed,
        event: serde_json::json!({}),
        created_at: time::OffsetDateTime::UNIX_EPOCH,
    }
}

#[test]
fn operation_event_query_defaults_and_caps_limit() {
    assert_eq!(
        ListOperationEventsQuery {
            cursor: None,
            limit: None,
        }
        .limit(),
        DEFAULT_OPERATION_EVENT_LIMIT
    );
    assert_eq!(
        ListOperationEventsQuery {
            cursor: None,
            limit: Some(MAX_OPERATION_EVENT_LIMIT + 1),
        }
        .limit(),
        MAX_OPERATION_EVENT_LIMIT
    );
}

#[test]
fn operation_event_page_cursor_requires_overfetch_row() {
    let page = operation_event_page(vec![operation_event(1), operation_event(2)], 2).unwrap();
    assert_eq!(page.data.len(), 2);
    assert!(page.next_cursor.is_none());

    let page = operation_event_page(
        vec![operation_event(1), operation_event(2), operation_event(3)],
        2,
    )
    .unwrap();
    assert_eq!(page.data.len(), 2);
    assert_eq!(
        page.next_cursor.as_ref().and_then(|cursor| decode_cursor(
            CursorKind::OperationEvent,
            cursor.as_str()
        )
        .ok()),
        Some("2".to_string())
    );
}

#[test]
fn operation_event_query_parses_sequence_cursor() {
    let cursor = encode_cursor(CursorKind::OperationEvent, "42".to_string()).unwrap();
    assert_eq!(
        ListOperationEventsQuery {
            cursor: Some(cursor.to_string()),
            limit: None,
        }
        .after_sequence(&HeaderMap::new())
        .unwrap(),
        Some(42)
    );
    ListOperationEventsQuery {
        cursor: Some("-1".to_string()),
        limit: None,
    }
    .after_sequence(&HeaderMap::new())
    .unwrap_err();
}

#[test]
fn operation_event_query_uses_last_event_id_when_cursor_missing() {
    let mut headers = HeaderMap::new();
    headers.insert("last-event-id", "17".parse().unwrap());
    assert_eq!(
        ListOperationEventsQuery {
            cursor: None,
            limit: None,
        }
        .after_sequence(&headers)
        .unwrap(),
        Some(17)
    );

    let cursor = encode_cursor(CursorKind::OperationEvent, "21".to_string()).unwrap();
    assert_eq!(
        ListOperationEventsQuery {
            cursor: Some(cursor.to_string()),
            limit: None,
        }
        .after_sequence(&headers)
        .unwrap(),
        Some(21)
    );
}

#[test]
fn accept_header_detects_event_stream() {
    let mut headers = HeaderMap::new();
    assert!(!accepts_event_stream(&headers));
    headers.insert(
        header::ACCEPT,
        "application/json, text/event-stream; q=0.9"
            .parse()
            .unwrap(),
    );
    assert!(accepts_event_stream(&headers));
}

#[test]
fn accept_header_event_stream_with_zero_weight_is_not_acceptable() {
    for (accept, expected) in [
        ("text/event-stream;q=0", false),
        ("text/event-stream; Q=0.000", false),
        ("text/event-stream;q=0, application/json", false),
        ("text/event-stream;q=0.1", true),
        ("text/event-stream;q=0, text/event-stream", true),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, accept.parse().unwrap());
        assert_eq!(accepts_event_stream(&headers), expected, "{accept}");
    }
}

#[test]
fn operation_terminal_helpers_cover_states_and_events() {
    assert!(operation_state_is_terminal(OperationState::Succeeded));
    assert!(operation_state_is_terminal(OperationState::Failed));
    assert!(operation_state_is_terminal(OperationState::Canceled));
    assert!(operation_state_is_terminal(OperationState::Expired));
    assert!(!operation_state_is_terminal(OperationState::Queued));
    assert!(!operation_state_is_terminal(OperationState::Running));

    let mut event = PublicOperationEvent {
        operation_id: OperationId::new(),
        sequence: 1,
        event_type: PublicOperationEventType::Completed,
        event: serde_json::json!({}),
        created_at: time::OffsetDateTime::UNIX_EPOCH,
    };
    assert!(operation_event_is_terminal(&event));
    event.event_type = PublicOperationEventType::Claimed;
    assert!(!operation_event_is_terminal(&event));
}

#[tokio::test]
async fn operation_event_stream_stops_when_operation_state_is_terminal() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let CreatePublicOperationResult::Created(operation_id) = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::WakeSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_terminal"),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        panic!("test operation should be created");
    };
    // The operation's claim and terminal write without the terminal event
    // its transaction appends: what the stream reads when that transaction
    // commits between its event read and its state read.
    let claim_token = "terminal-claim";
    operations::claim_created(&mut *db.pool.acquire().await?, operation_id, claim_token).await?;
    let woken = serde_json::to_value(pplx_space_public_api::PublicOperationResult::Sandbox(
        pplx_space_public_api::PublicSandboxOperationResult {
            sandbox_id: pplx_space_public_api::PublicSandboxId::new(),
            state: pplx_space_public_api::SandboxLifecycleState::Running,
            action: Some(pplx_space_public_api::SandboxLifecycleAction::Wake),
            controller_response: None,
        },
    ))?;
    operations::complete_claimed(&db.pool, operation_id, claim_token, "done", woken)
        .await?
        .then_some(())
        .ok_or("the operation completes under its claim")?;

    let initial_events = store
        .fetch_operation_events(
            OrgId::from_uuid(org_id),
            operation_id,
            None,
            OPERATION_EVENT_STREAM_BATCH_LIMIT,
        )
        .await?
        .unwrap_or_default();
    let stream = operation_event_stream(
        store,
        OrgId::from_uuid(org_id),
        operation_id,
        false,
        initial_events,
        None,
    );
    futures_util::pin_mut!(stream);
    assert!(stream.next().await.is_some());
    let next = tokio::time::timeout(Duration::from_secs(2), stream.next()).await;
    assert!(
        matches!(next, Ok(None)),
        "terminal operation without a terminal event should close the stream"
    );
    Ok(())
}

use pplx_space_test_env::TestResult;

async fn seed_org(pool: &sqlx::PgPool) -> Result<Uuid, pplx_space_postgres_pool::DbError> {
    let id = Uuid::now_v7();
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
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
    Ok(id)
}

#[test]
fn legacy_failed_child_fork_operation_is_normalized_to_failed_on_native_read() {
    let mut record = PublicOperationRecord {
        id: OperationId::new(),
        kind: OperationKind::ForkSandbox,
        state: OperationState::Succeeded,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(SandboxId::new().to_string()),
        progress_message: "fork completed".to_string(),
        terminal_error_code: None,
        terminal_error: None,
        result: Some(pplx_space_public_api::PublicOperationResult::Fork(
            pplx_space_public_api::PublicForkOperationResult {
                results: vec![
                    serde_json::to_value(crate::fork_operations::ForkTargetOutcome::Failed {
                        code: 504,
                        message: "fork target restore reached its deadline".to_string(),
                    })
                    .unwrap(),
                ],
            },
        )),
        created_at: time::OffsetDateTime::UNIX_EPOCH,
        started_at: Some(time::OffsetDateTime::UNIX_EPOCH),
        completed_at: Some(time::OffsetDateTime::UNIX_EPOCH),
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
    };

    crate::fork_operation_executor::normalize_legacy_native_fork_operation(&mut record);
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(
        record.terminal_error_code,
        Some(PublicErrorCode::ServiceUnavailable)
    );
    assert_eq!(
        record.progress_message,
        "fork target restore reached its deadline"
    );
    assert!(record.result.is_none());
}

#[test]
fn legacy_failed_child_fork_event_is_normalized_to_failed_on_native_read() {
    let mut event = pplx_space_public_api::PublicOperationEvent {
        operation_id: OperationId::new(),
        sequence: 2,
        event_type: pplx_space_public_api::PublicOperationEventType::Completed,
        event: serde_json::json!({
            "state": "succeeded",
            "result": {
                "results": [
                    serde_json::to_value(crate::fork_operations::ForkTargetOutcome::Failed {
                        code: 504,
                        message: "fork target restore reached its deadline".to_string(),
                    })
                    .unwrap()
                ]
            }
        }),
        created_at: time::OffsetDateTime::UNIX_EPOCH,
    };

    assert!(crate::fork_operation_executor::has_legacy_failed_fork_event(&event));
    crate::fork_operation_executor::normalize_legacy_native_fork_event(&mut event);
    assert_eq!(
        event.event_type,
        pplx_space_public_api::PublicOperationEventType::Failed
    );
    assert_eq!(event.event["state"], "failed");
    assert_eq!(event.event["code"], "service_unavailable");
    assert_eq!(
        event.event["error"]["message"],
        "fork target restore reached its deadline"
    );

    let mut succeeded_event = pplx_space_public_api::PublicOperationEvent {
        operation_id: OperationId::new(),
        sequence: 2,
        event_type: pplx_space_public_api::PublicOperationEventType::Completed,
        event: serde_json::json!({
            "state": "succeeded",
            "result": {
                "results": [
                    serde_json::to_value(crate::fork_operations::ForkTargetOutcome::Succeeded {
                        sandbox_id: SandboxId::new(),
                        template_id: "seed:latest".to_string(),
                        ecw_host_domain: None,
                        credential_epoch: pplx_space_sandbox_model::EcwCredentialEpoch::new(1)
                            .expect("valid credential epoch"),
                    })
                    .unwrap()
                ]
            }
        }),
        created_at: time::OffsetDateTime::UNIX_EPOCH,
    };
    assert!(!crate::fork_operation_executor::has_legacy_failed_fork_event(&succeeded_event));
    crate::fork_operation_executor::normalize_legacy_native_fork_event(&mut succeeded_event);
    assert_eq!(
        succeeded_event.event_type,
        pplx_space_public_api::PublicOperationEventType::Completed
    );
}
