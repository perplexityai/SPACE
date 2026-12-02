use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

use pplx_space_db_test_fixtures::{try_pg_test_db, try_pg_test_db_with_max_connections};
use pplx_space_public_api::{
    PublicSandboxId, PublicSandboxOperationResult, SandboxLifecycleAction, SandboxLifecycleState,
};

use super::*;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;

use pplx_space_test_env::TestResult;

#[tokio::test]
async fn archive_operation_is_only_visible_to_internal_readers() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let org = OrgId::from_uuid(seed_org(&db.pool).await?);
    let sandbox = SandboxId::new();
    let target_id = PublicSandboxId::from(sandbox).to_string();
    let store = PublicOperationStore::new(db.pool.clone());
    let mut ids = Vec::new();
    for kind in [OperationKind::WakeSandbox, OperationKind::ArchiveSandbox] {
        let result = store
            .create_operation(CreatePublicOperation {
                org_id: org,
                actor_user_id: None,
                api_product: ApiProduct::Native,
                kind,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&target_id),
                payload_json: serde_json::json!({}),
                idempotency: None,
                traceparent: None,
            })
            .await?;
        let CreatePublicOperationResult::Created(id) = result else {
            return Err("operation was not created".into());
        };
        ids.push(id);
    }
    let [wake, archive] = ids[..] else {
        return Err("expected two operations".into());
    };
    assert_eq!(
        store
            .fetch_operation_admin(archive)
            .await?
            .map(|op| op.kind),
        Some(OperationKind::ArchiveSandbox)
    );
    let admin = store
        .list_operations_admin(ListAdminPublicOperations {
            limit: 10,
            org_id: Some(org),
            state: None,
            kind: None,
            target_type: None,
            target_id: None,
        })
        .await?;
    assert!(
        admin
            .iter()
            .any(|op| op.id == archive && op.kind == OperationKind::ArchiveSandbox)
    );
    assert!(store.fetch_operation(org, archive).await?.is_none());
    assert!(!store.operation_in_owner_scope(org, None, archive).await?);
    assert!(
        store
            .fetch_operation_events(org, archive, None, 10)
            .await?
            .is_none()
    );
    assert!(store.fetch_operation(org, wake).await?.is_some());
    for (cursor, limit) in [
        (None, 1),
        (
            Some(SandboxOperationEventCursor {
                created_at: OffsetDateTime::UNIX_EPOCH,
                operation_id: OperationId::from_uuid(Uuid::nil()),
                sequence: 0,
            }),
            2,
        ),
    ] {
        let events = store
            .fetch_sandbox_operation_events(org, sandbox, cursor.as_ref(), limit)
            .await?;
        assert_eq!(
            events
                .iter()
                .map(|event| event.operation_id)
                .collect::<Vec<_>>(),
            [wake]
        );
    }
    Ok(())
}

#[tokio::test]
async fn fork_operation_kind_persists_in_native_scope() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let source_id = Uuid::now_v7();
    let source_id_string = source_id.to_string();
    let key = IdempotencyKey::parse("fork-sandbox-1")?;
    let fingerprint = RequestFingerprint::parse("f".repeat(64))?;
    let store = PublicOperationStore::new(db.pool.clone());

    let result = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&source_id_string),
            payload_json: serde_json::json!({
                "source_sandbox_id": source_id,
                "requested_timeout_seconds": 300,
                "requested_count": 2,
            }),
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/sandboxes/{sandboxID}/fork"),
                key: &key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(operation_id) = result else {
        return Err("fork operation was not created".into());
    };

    let operation = store.fetch_operation_admin(operation_id).await?.unwrap();
    assert_eq!(operation.api_product, ApiProduct::Native);
    assert_eq!(operation.kind, OperationKind::ForkSandbox);
    assert_eq!(
        operation.target_id.as_deref(),
        Some(source_id_string.as_str())
    );

    // The admin filter finds this bare-UUID fork row by either form of the
    // source's id, as it finds the `sbx_` rows newer forks record.
    for target_id in [
        source_id_string.clone(),
        pplx_space_public_api::PublicSandboxId::from(SandboxId::from_uuid(source_id)).to_string(),
    ] {
        let listed = store
            .list_operations_admin(ListAdminPublicOperations {
                limit: 10,
                org_id: Some(OrgId::from_uuid(org_id)),
                state: None,
                kind: Some(OperationKind::ForkSandbox),
                target_type: None,
                target_id: Some(target_id.clone()),
            })
            .await?;
        assert_eq!(
            listed
                .iter()
                .map(|operation| operation.id)
                .collect::<Vec<_>>(),
            vec![operation_id],
            "the admin filter must find the fork row by either form of the source's id"
        );
    }

    // The source's lifecycle events carry this bare-UUID fork's, as they do
    // an `sbx_` fork's, whatever form the switch had it record.
    let events = store
        .fetch_sandbox_operation_events(
            OrgId::from_uuid(org_id),
            SandboxId::from_uuid(source_id),
            None,
            10,
        )
        .await?;
    assert!(
        events
            .iter()
            .any(|event| event.operation_id == operation_id),
        "{events:?}"
    );

    // A target that is not a sandbox is matched as typed, even when it
    // parses as one: a template named by 32 hex digits finds its own delete.
    let template = "0123456789abcdef0123456789abcdef";
    let CreatePublicOperationResult::Created(template_operation_id) = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            api_product: ApiProduct::Admin,
            kind: OperationKind::DeleteTemplate,
            target_type: Some(OperationTargetType::Template),
            target_id: Some(template),
            payload_json: serde_json::json!({ "template": template }),
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        return Err("template delete operation was not created".into());
    };
    let listed = store
        .list_operations_admin(ListAdminPublicOperations {
            limit: 10,
            org_id: Some(OrgId::from_uuid(org_id)),
            state: None,
            kind: None,
            target_type: None,
            target_id: Some(template.to_string()),
        })
        .await?;
    assert_eq!(
        listed
            .iter()
            .map(|operation| operation.id)
            .collect::<Vec<_>>(),
        vec![template_operation_id]
    );
    Ok(())
}

#[tokio::test]
async fn create_operation_idempotency_reuses_matching_fingerprint() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let key = IdempotencyKey::parse("create-sandbox-1")?;
    let fingerprint = RequestFingerprint::parse("a".repeat(64))?;
    let store = PublicOperationStore::new(db.pool.clone());

    let input = CreatePublicOperation {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some("sbx_pending"),
        payload_json: serde_json::json!({"template": "seed"}),
        idempotency: Some(CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes"),
            key: &key,
            request_fingerprint: &fingerprint,
        }),
        traceparent: None,
    };

    let created = store.create_operation(input.clone()).await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        panic!("first insert should create operation: {created:?}");
    };

    let reused = store.create_operation(input).await?;
    assert_eq!(reused, CreatePublicOperationResult::Existing(operation_id));

    let operation = store
        .fetch_operation(OrgId::from_uuid(org_id), operation_id)
        .await?
        .expect("operation should be tenant-visible");
    assert_eq!(operation.id, operation_id);
    assert_eq!(operation.kind, OperationKind::CreateSandbox);
    assert_eq!(operation.state, OperationState::Queued);
    Ok(())
}

#[tokio::test]
async fn create_operation_reuses_key_after_idempotency_retention_expires() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let key = IdempotencyKey::parse("expired-create-sandbox-key")?;
    let fingerprint = RequestFingerprint::parse("a".repeat(64))?;
    let store = PublicOperationStore::new(db.pool.clone());
    let input = CreatePublicOperation {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some("sbx_expired_key"),
        payload_json: serde_json::json!({"template": "seed"}),
        idempotency: Some(CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes"),
            key: &key,
            request_fingerprint: &fingerprint,
        }),
        traceparent: None,
    };

    let first_operation_id = store
        .create_operation(input.clone())
        .await?
        .expect_created();
    sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET expires_at = NOW() - INTERVAL '1 second'
         WHERE operation_id = $1"
    ))
    .bind(first_operation_id.as_uuid())
    .execute(&db.pool)
    .await?;

    let second_operation_id = store.create_operation(input).await?.expect_created();
    assert_ne!(second_operation_id, first_operation_id);
    let retained_operation_id = pplx_space_public_operation_store::idempotency::find_live(
        &db.pool,
        "native",
        pplx_space_public_operation_store::idempotency::IdempotencyKeyRef {
            org_id: OrgId::from_uuid(org_id),
            method: "POST",
            path_template: "/v1/sandboxes",
            idempotency_key: key.as_str(),
        },
    )
    .await?
    .ok_or("the key's record is retained")?
    .operation_id
    .ok_or("the retained record names an operation")?;
    assert_eq!(retained_operation_id, second_operation_id.as_uuid());
    Ok(())
}

#[tokio::test]
async fn create_operation_idempotency_rejects_fingerprint_mismatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let key = IdempotencyKey::parse("create-sandbox-1")?;
    let first = RequestFingerprint::parse("a".repeat(64))?;
    let second = RequestFingerprint::parse("b".repeat(64))?;
    let store = PublicOperationStore::new(db.pool.clone());

    let input = CreatePublicOperation {
        org_id: OrgId::from_uuid(org_id),
        actor_user_id: Some(UserId::from_uuid(actor_id)),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: None,
        payload_json: serde_json::json!({}),
        idempotency: Some(CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new("/v1/sandboxes"),
            key: &key,
            request_fingerprint: &first,
        }),
        traceparent: None,
    };
    let created = store.create_operation(input).await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        panic!("first insert should create operation: {created:?}");
    };

    let conflict = store
        .create_operation(CreatePublicOperation {
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes"),
                key: &key,
                request_fingerprint: &second,
            }),
            traceparent: None,
            ..CreatePublicOperation {
                org_id: OrgId::from_uuid(org_id),
                actor_user_id: Some(UserId::from_uuid(actor_id)),
                api_product: ApiProduct::Native,
                kind: OperationKind::CreateSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: None,
                payload_json: serde_json::json!({}),
                idempotency: None,
                traceparent: None,
            }
        })
        .await?;

    assert_eq!(
        conflict,
        CreatePublicOperationResult::IdempotencyConflict {
            operation_id: Some(operation_id),
            expected_fingerprint: first,
        }
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_idempotent_create_reuses_existing_operation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());

    sqlx::query(sql!(
        "CREATE OR REPLACE FUNCTION slow_idempotency_insert_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             PERFORM pg_sleep(1);
             RETURN NEW;
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER slow_idempotency_insert_for_test
         BEFORE INSERT ON public_idempotency_records
         FOR EACH ROW
         EXECUTE FUNCTION slow_idempotency_insert_for_test()"
    ))
    .execute(&db.pool)
    .await?;

    let first = tokio::spawn(create_idempotent_test_operation(
        store.clone(),
        OrgId::from_uuid(org_id),
    ));
    tokio::time::sleep(Duration::from_millis(150)).await;
    let second = tokio::spawn(create_idempotent_test_operation(
        store,
        OrgId::from_uuid(org_id),
    ));

    let first = first.await??;
    let second = second.await??;
    let (created, reused) = match (first, second) {
        (
            CreatePublicOperationResult::Created(created),
            CreatePublicOperationResult::Existing(reused),
        )
        | (
            CreatePublicOperationResult::Existing(reused),
            CreatePublicOperationResult::Created(created),
        ) => (created, reused),
        other => panic!("expected one create and one idempotent reuse, got {other:?}"),
    };
    assert_eq!(created, reused);
    Ok(())
}

fn delete_operation_input(org_id: OrgId, target_id: &str) -> CreatePublicOperation<'_> {
    CreatePublicOperation {
        org_id,
        actor_user_id: None,
        api_product: ApiProduct::Native,
        kind: OperationKind::DeleteSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(target_id),
        payload_json: serde_json::json!({"action": "delete"}),
        idempotency: None,
        traceparent: None,
    }
}

#[tokio::test]
async fn active_sandbox_deletes_coalesce_per_tenant_and_target() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();

    let (first, second) = tokio::join!(
        store.create_or_join_active_sandbox_delete(
            OrgId::from_uuid(org_id),
            &target_id,
            serde_json::json!({"action": "delete"}),
            None,
        ),
        store.create_or_join_active_sandbox_delete(
            OrgId::from_uuid(org_id),
            &target_id,
            serde_json::json!({"action": "delete"}),
            None,
        ),
    );
    let ids = [first?, second?].map(|result| match result {
        CreatePublicOperationResult::Created(id) | CreatePublicOperationResult::Existing(id) => id,
        other => panic!("unexpected delete admission result: {other:?}"),
    });
    assert_eq!(ids[0], ids[1]);

    let other_target = PublicSandboxId::new().to_string();
    let other_target_id = match store
        .create_or_join_active_sandbox_delete(
            OrgId::from_uuid(org_id),
            &other_target,
            serde_json::json!({"action": "delete"}),
            None,
        )
        .await?
    {
        CreatePublicOperationResult::Created(id) => id,
        other => panic!("different target should create independently: {other:?}"),
    };
    let other_org_id = seed_org(&db.pool).await?;
    let other_org_operation_id = match store
        .create_or_join_active_sandbox_delete(
            OrgId::from_uuid(other_org_id),
            &target_id,
            serde_json::json!({"action": "delete"}),
            None,
        )
        .await?
    {
        CreatePublicOperationResult::Created(id) => id,
        other => panic!("different tenant should create independently: {other:?}"),
    };
    assert_ne!(ids[0], other_target_id);
    assert_ne!(ids[0], other_org_operation_id);

    let active = target_operations(
        &db.pool,
        OrgId::from_uuid(org_id),
        &target_id,
        Some(OperationKind::DeleteSandbox),
    )
    .await?
    .into_iter()
    .filter(|row| {
        [OperationState::Queued, OperationState::Running]
            .iter()
            .any(|state| row.operation.state == state.as_str())
    })
    .count();
    assert_eq!(active, 1);
    Ok(())
}

#[tokio::test]
async fn implicit_wake_sorts_after_a_suspend_committed_during_its_lock_wait() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();

    let mut lock_tx = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
    ))
    .bind(format!(
        "{org_id}:{target_id}:{}",
        OperationKind::WakeSandbox.as_str()
    ))
    .execute(&mut *lock_tx)
    .await?;

    let wake = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            store
                .create_or_join_active_sandbox_wake(
                    org_id,
                    &target_id,
                    serde_json::json!({"action": "wake"}),
                    None,
                )
                .await
        }
    });
    // The wake's transaction has begun, and so fixed its start time, once it
    // waits on the advisory lock held above.
    wait_for_advisory_lock_waiter(&db.pool).await?;

    let suspend_id =
        create_test_operation_for_target(&store, org_id, OperationKind::SuspendSandbox, &target_id)
            .await?
            .expect_created();
    lock_tx.commit().await?;
    let wake_id = match wake.await?? {
        CreatePublicOperationResult::Created(id) => id,
        other => panic!("a wake queued before the suspend must not be joined: {other:?}"),
    };

    assert_eq!(
        dispatch_order(&db.pool, org_id, &target_id).await?,
        vec![suspend_id.as_uuid(), wake_id.as_uuid()]
    );
    Ok(())
}

#[tokio::test]
async fn operation_sorts_after_one_committed_during_its_idempotency_lock_wait() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let key = IdempotencyKey::parse("suspend-after-lock-wait")?;
    let fingerprint = RequestFingerprint::parse("e".repeat(64))?;
    let path_template = OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}:suspend");

    let mut lock_tx = pplx_space_postgres_pool::Db::from(db.pool.clone())
        .begin()
        .await?;
    lock_idempotency_key(
        &mut lock_tx,
        org_id,
        ApiProduct::Native,
        &CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template,
            key: &key,
            request_fingerprint: &fingerprint,
        },
    )
    .await?;

    let suspend = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            store
                .create_operation(CreatePublicOperation {
                    org_id,
                    actor_user_id: None,
                    api_product: ApiProduct::Native,
                    kind: OperationKind::SuspendSandbox,
                    target_type: Some(OperationTargetType::Sandbox),
                    target_id: Some(&target_id),
                    payload_json: serde_json::json!({}),
                    idempotency: Some(CreatePublicOperationIdempotency {
                        method: HttpOperationMethod::Post,
                        path_template,
                        key: &key,
                        request_fingerprint: &fingerprint,
                    }),
                    traceparent: None,
                })
                .await
        }
    });
    wait_for_advisory_lock_waiter(&db.pool).await?;

    let stop_id =
        create_test_operation_for_target(&store, org_id, OperationKind::StopSandbox, &target_id)
            .await?
            .expect_created();
    lock_tx.commit().await?;
    let suspend_id = suspend.await??.expect_created();

    assert_eq!(
        dispatch_order(&db.pool, org_id, &target_id).await?,
        vec![stop_id.as_uuid(), suspend_id.as_uuid()]
    );
    Ok(())
}

/// Inserts for one sandbox wait for each other to commit, so the sandbox's
/// request order is its commit order; another sandbox's inserts don't wait.
#[tokio::test]
async fn inserts_for_one_sandbox_commit_in_request_order() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(6).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let other_target_id = PublicSandboxId::new().to_string();

    let mut first = db.pool.begin().await?;
    let (created, superseded) = create_operation_tx(
        &mut *first,
        CreatePublicOperation {
            org_id,
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::WakeSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        },
    )
    .await?;
    let first_id = created.expect_created();
    let second = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            create_test_operation_for_target(&store, org_id, OperationKind::StopSandbox, &target_id)
                .await
        }
    });
    wait_for_advisory_lock_waiter(&db.pool).await?;
    tokio::time::timeout(
        Duration::from_secs(5),
        create_test_operation_for_target(
            &store,
            org_id,
            OperationKind::StopSandbox,
            &other_target_id,
        ),
    )
    .await
    .expect("another sandbox's insert does not wait on this sandbox's queue")?
    .expect_created();

    let committing_at: time::OffsetDateTime = sqlx::query_scalar(sql!("SELECT clock_timestamp()"))
        .fetch_one(&mut *first)
        .await?;
    first.commit().await?;
    superseded.record();
    let second_id = second.await??.expect_created();

    let second_requested_at = admin_operation(&db.pool, second_id)
        .await?
        .operation
        .requested_at;
    assert!(
        second_requested_at > committing_at,
        "the second insert is stamped after the first commits"
    );
    assert_eq!(
        dispatch_order(&db.pool, org_id, &target_id).await?,
        vec![first_id.as_uuid(), second_id.as_uuid()]
    );
    Ok(())
}

/// The sandbox queue lock comes before row locks: a delete holds it while it
/// waits for a create's row, so a later insert for the sandbox waits behind
/// the delete. Claims and releases, which lock rows, never wait for it, so a
/// release holding the create's row can't wait on the delete.
#[tokio::test]
async fn the_sandbox_queue_lock_is_taken_before_row_locks_and_never_by_claims() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let claim_create = || {
        store.claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(4),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::CreateSandbox],
        })
    };
    let create_id =
        create_test_operation_for_target(&store, org_id, OperationKind::CreateSandbox, &target_id)
            .await?
            .expect_created();

    // While an insert for the sandbox holds its queue, a claim and a
    // release of its create go ahead.
    let mut inserting = pplx_space_postgres_pool::Db::from(db.pool.clone())
        .begin()
        .await?;
    lock_sandbox_queue(&mut inserting, org_id, &target_id).await?;
    let claim = tokio::time::timeout(Duration::from_secs(5), claim_create()).await??;
    assert_eq!(claim.operations.len(), 1);
    let released = tokio::time::timeout(
        Duration::from_secs(5),
        store.release_claimed_operation(ReleaseClaimedPublicOperation {
            claim_token: claim.claim_token,
            operation_id: create_id,
            progress_message: "sandbox pod is not ready".to_string(),
            retry_after: Duration::ZERO,
            count_attempt: true,
            undo_first_start: false,
            cancel_if_superseded: true,
            carried_error: None,
        }),
    )
    .await??;
    assert_eq!(released, ReleasedClaim::Requeued);
    inserting.rollback().await?;

    // Hold the claimed create's row, as a release does until it commits.
    let claim = claim_create().await?;
    assert_eq!(claim.operations.len(), 1);
    let mut releasing = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(create_id.as_uuid())
    .execute(&mut *releasing)
    .await?;
    let delete = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            create_test_operation_for_target(
                &store,
                org_id,
                OperationKind::DeleteSandbox,
                &target_id,
            )
            .await
        }
    });
    wait_for_row_lock_waiter(&db.pool).await?;
    let wake = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            create_test_operation_for_target(&store, org_id, OperationKind::WakeSandbox, &target_id)
                .await
        }
    });
    // The wake waits on the queue the delete holds while it waits for the
    // row.
    wait_for_advisory_lock_waiter(&db.pool).await?;
    assert!(!wake.is_finished());

    releasing.commit().await?;
    let delete_id = delete.await??.expect_created();
    let wake_id = wake.await??.expect_created();
    assert_eq!(
        dispatch_order(&db.pool, org_id, &target_id).await?,
        vec![create_id.as_uuid(), delete_id.as_uuid(), wake_id.as_uuid()]
    );
    Ok(())
}

/// What a sandbox already has when admission records a new operation for it.
#[derive(Debug, Clone, Copy)]
enum SandboxAhead {
    Nothing,
    Finished,
    AnotherSandboxBusy,
    Queued,
    QueuedInBackoff,
    LiveClaim,
    StaleClaim,
}

/// A claim of every due wake, as the dispatcher's claim would take them.
async fn claim_wakes(
    store: &PublicOperationStore,
) -> Result<PublicOperationClaim, PublicOperationStoreError> {
    store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(16),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await
}

async fn operation_state_and_attempts(
    pool: &PgPool,
    operation_id: OperationId,
) -> TestResult<(String, i32)> {
    let operation = admin_operation(pool, operation_id).await?.operation;
    Ok((operation.state, operation.attempts))
}

/// `operation_id`'s row as the admin read returns it.
async fn admin_operation(
    pool: &PgPool,
    operation_id: OperationId,
) -> TestResult<pplx_space_public_operation_store::operations::AdminPublicOperationRow> {
    Ok(
        pplx_space_public_operation_store::operations::fetch_admin(pool, operation_id)
            .await?
            .ok_or_else(|| format!("operation {operation_id} exists"))?,
    )
}

/// Every operation of `org_id` on `target_id`, of `kind` when given, newest
/// first.
async fn target_operations(
    pool: &PgPool,
    org_id: OrgId,
    target_id: &str,
    kind: Option<OperationKind>,
) -> TestResult<Vec<pplx_space_public_operation_store::operations::AdminPublicOperationRow>> {
    Ok(pplx_space_public_operation_store::operations::list_admin(
        pool,
        pplx_space_public_operation_store::operations::AdminOperationFilter {
            org_id: Some(org_id),
            state: None,
            kind,
            target_type: None,
            target_ids: Some(vec![target_id.to_owned()]),
            limit: 1000,
        },
    )
    .await?)
}

/// Admission claims the operation it records only when nothing else for its
/// sandbox is queued or running; otherwise it is queued behind that work.
#[rstest::rstest]
#[case::nothing(SandboxAhead::Nothing, true)]
#[case::finished(SandboxAhead::Finished, true)]
#[case::another_sandbox_busy(SandboxAhead::AnotherSandboxBusy, true)]
#[case::queued(SandboxAhead::Queued, false)]
#[case::queued_in_backoff(SandboxAhead::QueuedInBackoff, false)]
#[case::live_claim(SandboxAhead::LiveClaim, false)]
#[case::stale_claim(SandboxAhead::StaleClaim, false)]
#[tokio::test]
async fn admission_claims_a_new_operation_only_on_an_otherwise_idle_sandbox(
    #[case] ahead: SandboxAhead,
    #[case] claimed: bool,
) -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let ahead_target = match ahead {
        SandboxAhead::AnotherSandboxBusy => PublicSandboxId::new().to_string(),
        _ => target_id.clone(),
    };
    if !matches!(ahead, SandboxAhead::Nothing) {
        let earlier = create_test_operation_for_target(
            &store,
            org_id,
            OperationKind::WakeSandbox,
            &ahead_target,
        )
        .await?
        .expect_created();
        match ahead {
            SandboxAhead::QueuedInBackoff => {
                let claim = claim_wakes(&store).await?;
                if claim.operations.len() != 1 {
                    return Err("the earlier wake was not claimed".into());
                }
                if !pplx_space_public_operation_store::operations::requeue_claimed(
                    &db.pool,
                    earlier,
                    &claim.claim_token,
                    pplx_space_public_operation_store::operations::Requeue {
                        progress_message: "waiting for an earlier operation on the same sandbox",
                        retry_after_secs: 300.0,
                        count_attempt: false,
                        undo_first_start: true,
                    },
                )
                .await?
                {
                    return Err("the wake's claim was lost".into());
                }
            }
            SandboxAhead::Finished | SandboxAhead::LiveClaim | SandboxAhead::StaleClaim => {
                let claim = claim_wakes(&store).await?;
                assert_eq!(claim.operations.len(), 1, "{ahead:?}");
                if matches!(ahead, SandboxAhead::Finished) {
                    assert!(
                        store
                            .complete_claimed_operation(CompleteClaimedPublicOperation {
                                claim_token: claim.claim_token,
                                operation_id: earlier,
                                progress_message: "woken".to_string(),
                                result_json: serde_json::json!({}),
                            })
                            .await?
                    );
                }
                if matches!(ahead, SandboxAhead::StaleClaim) {
                    sqlx::query(sql!(
                        "UPDATE public_operations
                         SET claimed_at = NOW() - INTERVAL '10 minutes'
                         WHERE operation_id = $1"
                    ))
                    .bind(earlier.as_uuid())
                    .execute(&db.pool)
                    .await?;
                }
            }
            SandboxAhead::Nothing | SandboxAhead::AnotherSandboxBusy | SandboxAhead::Queued => {}
        }
    }

    let key = IdempotencyKey::parse("stop-if-idle")?;
    let fingerprint = RequestFingerprint::parse("f".repeat(64))?;
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}:stop"),
        key: &key,
        request_fingerprint: &fingerprint,
    };
    let input = || CreatePublicOperation {
        org_id,
        actor_user_id: None,
        api_product: ApiProduct::Native,
        kind: OperationKind::StopSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(&target_id),
        payload_json: serde_json::json!({}),
        idempotency: Some(idempotency.clone()),
        traceparent: None,
    };
    let recorded = store
        .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
        .await?
        .create_claimed_if_sole_active(input(), offer(None))
        .await?;
    let operation_id = match (claimed, recorded) {
        (true, CreateInlinePublicOperationResult::Claimed(claim)) => {
            let InlineClaimed {
                claim_token,
                operation,
                ..
            } = claim.commit().await?;
            assert!(claim_token.starts_with(ADMISSION_CLAIM_TOKEN_PREFIX));
            assert_eq!(operation.kind, OperationKind::StopSandbox);
            assert_eq!(
                operation_state_and_attempts(&db.pool, operation.id).await?,
                ("running".to_string(), 1),
                "{ahead:?}"
            );
            // Live, so the dispatcher leaves it to its claimant.
            assert!(
                store
                    .claim_operations(ClaimPublicOperations {
                        limits: ClaimLimits::any(16),
                        claim_stale_after: Duration::from_secs(60),
                        claimable_kinds: &[OperationKind::StopSandbox],
                    })
                    .await?
                    .operations
                    .is_empty()
            );
            operation.id
        }
        (
            false,
            CreateInlinePublicOperationResult::Queued(operation_id, InlineQueueReason::Busy),
        ) => {
            assert_eq!(
                operation_state_and_attempts(&db.pool, operation_id).await?,
                ("queued".to_string(), 0),
                "{ahead:?}"
            );
            operation_id
        }
        (_, other) => panic!("{ahead:?}: unexpected {other:?}"),
    };

    // A replay neither records nor claims anything.
    let replay = store
        .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
        .await?
        .create_claimed_if_sole_active(input(), offer(None))
        .await?;
    assert!(
        matches!(
            replay,
            CreateInlinePublicOperationResult::NotCreated(
                CreatePublicOperationResult::Existing(id)
            ) if id == operation_id
        ),
        "{ahead:?}: {replay:?}"
    );
    Ok(())
}

/// An admission that waited on the sandbox's queue lock longer than the
/// claim staleness window still commits a live claim: it is stamped when it
/// is taken, not when the admission's transaction began, so the dispatcher
/// leaves it to its claimant.
#[tokio::test]
async fn an_admission_claim_is_stamped_when_taken_not_when_its_transaction_began() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let claim_stale_after = Duration::from_secs(1);

    // Another insert for the sandbox holds its queue past the window.
    let mut holding = pplx_space_postgres_pool::Db::from(db.pool.clone())
        .begin()
        .await?;
    lock_sandbox_queue(&mut holding, org_id, &target_id).await?;
    let admission = tokio::spawn({
        let store = store.clone();
        let target_id = target_id.clone();
        async move {
            let key = IdempotencyKey::parse("stop-after-a-wait")?;
            let fingerprint = RequestFingerprint::parse("f".repeat(64))?;
            let idempotency = CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}:stop"),
                key: &key,
                request_fingerprint: &fingerprint,
            };
            let recorded = store
                .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
                .await?
                .create_claimed_if_sole_active(
                    CreatePublicOperation {
                        org_id,
                        actor_user_id: None,
                        api_product: ApiProduct::Native,
                        kind: OperationKind::StopSandbox,
                        target_type: Some(OperationTargetType::Sandbox),
                        target_id: Some(&target_id),
                        payload_json: serde_json::json!({}),
                        idempotency: Some(idempotency.clone()),
                        traceparent: None,
                    },
                    offer(None),
                )
                .await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(recorded)
        }
    });
    wait_for_advisory_lock_waiter(&db.pool).await?;
    tokio::time::sleep(claim_stale_after + Duration::from_millis(500)).await;
    holding.rollback().await?;
    let CreateInlinePublicOperationResult::Claimed(claim) =
        admission.await?.map_err(|error| error.to_string())?
    else {
        panic!("admission claims the stop on its otherwise idle sandbox");
    };
    let operation = claim.commit().await?.operation;

    let dispatched = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(4),
            claim_stale_after,
            claimable_kinds: &[OperationKind::StopSandbox],
        })
        .await?;
    assert!(
        dispatched.operations.is_empty(),
        "the dispatcher took over {} as stale the moment admission committed its claim",
        operation.id
    );
    Ok(())
}

/// A system wake is claimed when it is created on an idle sandbox; one that
/// joins a wake is not, and one queued behind other work stays queued.
#[tokio::test]
async fn an_implicit_wake_is_claimed_only_when_created_on_an_idle_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let wake = || {
        store.create_or_join_active_sandbox_wake_claimed_if_sole_active(
            org_id,
            &target_id,
            serde_json::json!({"action": "wake"}),
            None,
            offer(None),
        )
    };

    let CreateInlinePublicOperationResult::Claimed(claim) = wake().await? else {
        panic!("a wake on an idle sandbox is claimed");
    };
    let InlineClaimed {
        claim_token,
        operation,
        ..
    } = claim.commit().await?;
    assert_eq!(operation.actor_user_id, None);
    assert!(matches!(
        wake().await?,
        CreateInlinePublicOperationResult::NotCreated(CreatePublicOperationResult::Existing(id))
            if id == operation.id
    ));
    assert!(
        store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token,
                operation_id: operation.id,
                progress_message: "woken".to_string(),
                result_json: serde_json::json!({}),
            })
            .await?
    );

    let suspend =
        create_test_operation_for_target(&store, org_id, OperationKind::SuspendSandbox, &target_id)
            .await?
            .expect_created();
    let CreateInlinePublicOperationResult::Queued(behind, InlineQueueReason::Busy) = wake().await?
    else {
        panic!("a wake behind a queued suspend stays queued");
    };
    assert_eq!(
        dispatch_order(&db.pool, org_id, &target_id).await?,
        vec![operation.id.as_uuid(), suspend.as_uuid(), behind.as_uuid()]
    );
    assert_eq!(
        operation_state_and_attempts(&db.pool, behind).await?,
        ("queued".to_string(), 0)
    );
    Ok(())
}

/// Admission claims a new operation for inline execution only while its
/// organization has fewer than its limit of live inline claims other than
/// teardowns. Dispatcher claims, stale claims, finished ones and another
/// organization's don't count.
#[tokio::test]
async fn admission_holds_an_organization_to_its_inline_limit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let other_org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let org_limit = InlineOrgLimit {
        limit: NonZeroU32::new(2).expect("nonzero"),
        claim_stale_after: Duration::from_secs(60),
    };
    let admit = |org_id: OrgId, kind: OperationKind| {
        let store = store.clone();
        async move {
            let key = IdempotencyKey::parse(Uuid::now_v7().to_string())?;
            let fingerprint = RequestFingerprint::parse("e".repeat(64))?;
            let idempotency = CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}:wake"),
                key: &key,
                request_fingerprint: &fingerprint,
            };
            let target_id = PublicSandboxId::new().to_string();
            let recorded = store
                .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
                .await?
                .create_claimed_if_sole_active(
                    CreatePublicOperation {
                        org_id,
                        actor_user_id: None,
                        api_product: ApiProduct::Native,
                        kind,
                        target_type: Some(OperationTargetType::Sandbox),
                        target_id: Some(&target_id),
                        payload_json: serde_json::json!({}),
                        idempotency: Some(idempotency.clone()),
                        traceparent: None,
                    },
                    offer(Some(org_limit)),
                )
                .await?;
            // A claim, committed, as its token and operation.
            TestResult::<Result<(String, OperationId), CreateInlinePublicOperationResult>>::Ok(
                match recorded {
                    CreateInlinePublicOperationResult::Claimed(claim) => {
                        let committed = claim.commit().await?;
                        Ok((committed.claim_token, committed.operation.id))
                    }
                    other => Err(other),
                },
            )
        }
    };
    let claimed = |admitted: Result<(String, OperationId), CreateInlinePublicOperationResult>| {
        admitted.unwrap_or_else(|other| panic!("expected an inline claim, got {other:?}"))
    };
    let wake = OperationKind::WakeSandbox;

    // None of these count: a dispatcher claim, a teardown claimed inline,
    // an inline claim gone stale, and one that finished.
    create_test_operation_for_target(&store, org_id, wake, &PublicSandboxId::new().to_string())
        .await?
        .expect_created();
    assert_eq!(claim_wakes(&store).await?.operations.len(), 1);
    claimed(admit(org_id, OperationKind::DeleteSandbox).await?);
    let (_, stale) = claimed(admit(org_id, wake).await?);
    sqlx::query(sql!(
        "UPDATE public_operations
         SET claimed_at = NOW() - INTERVAL '10 minutes'
         WHERE operation_id = $1"
    ))
    .bind(stale.as_uuid())
    .execute(&db.pool)
    .await?;
    let (finished_token, finished) = claimed(admit(org_id, wake).await?);
    assert!(
        store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token: finished_token,
                operation_id: finished,
                progress_message: "woken".to_string(),
                result_json: serde_json::json!({}),
            })
            .await?
    );

    // Two live inline claims reach the limit.
    let (first_token, first) = claimed(admit(org_id, wake).await?);
    claimed(admit(org_id, wake).await?);
    let Err(CreateInlinePublicOperationResult::Queued(held, InlineQueueReason::OrgLimit)) =
        admit(org_id, wake).await?
    else {
        panic!("an organization at its limit has its operation queued");
    };
    assert_eq!(
        operation_state_and_attempts(&db.pool, held).await?,
        ("queued".to_string(), 0)
    );
    let system_wake = store
        .create_or_join_active_sandbox_wake_claimed_if_sole_active(
            org_id,
            &PublicSandboxId::new().to_string(),
            serde_json::json!({"action": "wake"}),
            None,
            offer(Some(org_limit)),
        )
        .await?;
    assert!(
        matches!(
            system_wake,
            CreateInlinePublicOperationResult::Queued(_, InlineQueueReason::OrgLimit)
        ),
        "{system_wake:?}"
    );

    // Another organization is not held to it.
    claimed(admit(other_org_id, wake).await?);

    // Once one of its claims finishes, the organization has room again.
    assert!(
        store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token: first_token,
                operation_id: first,
                progress_message: "woken".to_string(),
                result_json: serde_json::json!({}),
            })
            .await?
    );
    claimed(admit(org_id, wake).await?);
    Ok(())
}

/// An inline claim offer under `org_limit` whose permit is always free.
fn offer(org_limit: Option<InlineOrgLimit>) -> InlineClaimOffer<impl FnOnce() -> Option<()>> {
    InlineClaimOffer {
        org_limit,
        acquire: || Some(()),
    }
}

/// Returns once some transaction waits for a row another one has locked.
async fn wait_for_row_lock_waiter(pool: &PgPool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(*)
                   FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND wait_event IN ('transactionid', 'tuple')"
            ))
            .fetch_one(pool)
            .await?;
            if waiting > 0 {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

/// Returns once some transaction waits on an advisory lock in this database.
async fn wait_for_advisory_lock_waiter(pool: &PgPool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(*)
                   FROM pg_locks
                  WHERE locktype = 'advisory'
                    AND NOT granted
                    AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            ))
            .fetch_one(pool)
            .await?;
            if waiting > 0 {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

/// A target's operations in the dispatcher's `(requested_at, operation_id)`
/// order.
async fn dispatch_order(pool: &PgPool, org_id: OrgId, target_id: &str) -> TestResult<Vec<Uuid>> {
    let mut operations = target_operations(pool, org_id, target_id, None).await?;
    operations.sort_by_key(|row| (row.operation.requested_at, row.operation.operation_id));
    Ok(operations
        .into_iter()
        .map(|row| row.operation.operation_id)
        .collect())
}

#[tokio::test]
async fn queued_delete_survives_observer_loss_and_reaches_authoritative_finality() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let sandbox_id = PublicSandboxId::new();
    let target_id = sandbox_id.to_string();
    let operation_id = match PublicOperationStore::new(db.pool.clone())
        .create_or_join_active_sandbox_delete(
            OrgId::from_uuid(org_id),
            &target_id,
            serde_json::json!({"action": "delete"}),
            None,
        )
        .await?
    {
        CreatePublicOperationResult::Created(id) => id,
        other => panic!("first delete should create durable work: {other:?}"),
    };

    // The route owns no execution claim. Dropping its only store handle models
    // a disconnected HTTP observer before the dispatcher sees the queued row.
    let dispatcher_store = PublicOperationStore::new(db.pool.clone());
    let claimed = dispatcher_store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::DeleteSandbox],
        })
        .await?;
    let operation = claimed
        .operations
        .into_iter()
        .next()
        .expect("dispatcher claims delete after observer disappears");
    assert_eq!(operation.id, operation_id);
    let result = PublicOperationResult::Sandbox(PublicSandboxOperationResult {
        sandbox_id,
        state: SandboxLifecycleState::Deleted,
        action: Some(SandboxLifecycleAction::Delete),
        controller_response: None,
    });
    assert!(
        dispatcher_store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token: claimed.claim_token,
                operation_id,
                progress_message: "sandbox deleted".to_string(),
                result_json: serde_json::to_value(&result)?,
            })
            .await?
    );

    let finalized = dispatcher_store
        .fetch_operation(OrgId::from_uuid(org_id), operation_id)
        .await?
        .expect("completed delete remains visible");
    assert_eq!(finalized.state, OperationState::Succeeded);
    assert_eq!(finalized.result, Some(result));
    Ok(())
}

#[tokio::test]
async fn create_claimed_operation_is_invisible_to_fresh_dispatcher_claims() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let sandbox_id = PublicSandboxId::new();
    let target_id = sandbox_id.to_string();

    let created = store
        .create_claimed_operation(delete_operation_input(OrgId::from_uuid(org_id), &target_id))
        .await?;
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = created
    else {
        panic!("create without idempotency must claim: {created:?}");
    };
    assert_eq!(operation.attempts, 1);
    assert_eq!(operation.api_product, ApiProduct::Native);
    assert_eq!(operation.target_id.as_deref(), Some(target_id.as_str()));

    // A dispatcher tick with a normal staleness window must not steal
    // the inline claim.
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(10),
            claim_stale_after: Duration::from_secs(300),
            claimable_kinds: &[OperationKind::DeleteSandbox],
        })
        .await?;
    assert!(claim.operations.is_empty());

    // Inline completion persists under the atomic claim's token.
    let updated = store
        .complete_claimed_operation(CompleteClaimedPublicOperation {
            claim_token,
            operation_id: operation.id,
            progress_message: "sandbox delete dispatched".to_string(),
            result_json: serde_json::to_value(PublicOperationResult::Sandbox(
                PublicSandboxOperationResult {
                    sandbox_id,
                    state: SandboxLifecycleState::Deleted,
                    action: None,
                    controller_response: None,
                },
            ))?,
        })
        .await?;
    assert!(updated);
    let record = store
        .fetch_operation(OrgId::from_uuid(org_id), operation.id)
        .await?
        .expect("operation should be tenant-visible");
    assert_eq!(record.state, OperationState::Succeeded);
    Ok(())
}

#[tokio::test]
async fn stale_inline_claim_is_reclaimed_for_background_redrive() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();

    let created = store
        .create_claimed_operation(delete_operation_input(OrgId::from_uuid(org_id), &target_id))
        .await?;
    let CreateClaimedPublicOperationResult::Claimed { operation, .. } = created else {
        panic!("create without idempotency must claim: {created:?}");
    };

    // Simulate the inline owner dying between the external teardown and
    // the DB finalization: the claim is never completed, so once it goes
    // stale a dispatcher claim reclaims the operation and re-drives the
    // same idempotent delete.
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(10),
            claim_stale_after: Duration::ZERO,
            claimable_kinds: &[OperationKind::DeleteSandbox],
        })
        .await?;
    assert_eq!(claim.operations.len(), 1);
    assert_eq!(claim.operations[0].id, operation.id);
    assert_eq!(claim.operations[0].attempts, 2);
    Ok(())
}

#[tokio::test]
async fn operation_events_are_tenant_scoped() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let other_org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());

    let CreatePublicOperationResult::Created(operation_id) = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::WakeSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_demo"),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        panic!("non-idempotent create should create operation");
    };

    let events = store
        .fetch_operation_events(OrgId::from_uuid(org_id), operation_id, None, 10)
        .await?
        .expect("owning tenant should see operation events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].sequence, 1);

    assert!(
        store
            .fetch_operation_events(OrgId::from_uuid(other_org_id), operation_id, None, 10)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn claimed_operation_returns_the_traceparent_it_was_created_with() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let traced_target = PublicSandboxId::new().to_string();
    let invalid_target = PublicSandboxId::new().to_string();
    let traced = store
        .create_operation(CreatePublicOperation {
            traceparent: Some(traceparent.to_string()),
            ..delete_operation_input(org_id, &traced_target)
        })
        .await?
        .expect_created();
    // Trace context is validated before it is stored, not by the column.
    let invalid = store
        .create_operation(CreatePublicOperation {
            traceparent: Some("00-not-a-traceparent".to_string()),
            ..delete_operation_input(org_id, &invalid_target)
        })
        .await?
        .expect_created();

    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(10),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::DeleteSandbox],
        })
        .await?;

    let claimed = |id| {
        claim
            .operations
            .iter()
            .find(|operation| operation.id == id)
            .expect("both operations are claimed")
            .traceparent
            .as_deref()
    };
    assert_eq!(claimed(traced), Some(traceparent));
    assert_eq!(claimed(invalid), None);
    Ok(())
}

#[tokio::test]
async fn claim_operations_filters_kind_and_marks_running() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let wake_operation =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::WakeSandbox)
            .await?
            .expect_created();
    let _create_operation = create_test_operation(
        &store,
        OrgId::from_uuid(org_id),
        OperationKind::CreateSandbox,
    )
    .await?
    .expect_created();

    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(10),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;

    assert_eq!(claim.operations.len(), 1);
    assert_eq!(claim.operations[0].id, wake_operation);
    assert_eq!(claim.operations[0].kind, OperationKind::WakeSandbox);
    assert_eq!(claim.operations[0].attempts, 1);

    let operation = store
        .fetch_operation(OrgId::from_uuid(org_id), wake_operation)
        .await?
        .expect("claimed operation should remain visible");
    assert_eq!(operation.state, OperationState::Running);

    let events = store
        .fetch_operation_events(OrgId::from_uuid(org_id), wake_operation, None, 10)
        .await?
        .expect("owning tenant should see operation events");
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event_type, PublicOperationEventType::Claimed);
    Ok(())
}

#[tokio::test]
async fn claimed_payload_updates_require_the_active_claim_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let operation_id =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::ForkSandbox)
            .await?
            .expect_created();
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::ForkSandbox],
        })
        .await?;
    let operation = claim.operations.first().expect("operation is claimed");

    let wrong_generation = store
        .update_claimed_payload(UpdateClaimedPublicOperationPayload {
            claim_token: claim.claim_token.clone(),
            operation_id,
            claim_generation: operation.claim_generation + 1,
            payload_json: serde_json::json!({"phase": "wrong-generation"}),
        })
        .await?;
    assert!(!wrong_generation);

    let wrong_token = store
        .update_claimed_payload(UpdateClaimedPublicOperationPayload {
            claim_token: "stale-claim-token".to_string(),
            operation_id,
            claim_generation: operation.claim_generation,
            payload_json: serde_json::json!({"phase": "wrong-token"}),
        })
        .await?;
    assert!(!wrong_token);

    let updated_payload = serde_json::json!({"phase": "disk-captured"});
    let updated = store
        .update_claimed_payload(UpdateClaimedPublicOperationPayload {
            claim_token: claim.claim_token,
            operation_id,
            claim_generation: operation.claim_generation,
            payload_json: updated_payload.clone(),
        })
        .await?;
    assert!(updated);

    let stored_payload = fork_payload(&db.pool, OrgId::from_uuid(org_id), operation_id).await?;
    assert_eq!(stored_payload, updated_payload);
    Ok(())
}

#[tokio::test]
async fn complete_claimed_operation_terminalizes_and_unclaims() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let operation_id =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::WakeSandbox)
            .await?
            .expect_created();
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    let result = PublicOperationResult::Sandbox(PublicSandboxOperationResult {
        sandbox_id: PublicSandboxId::new(),
        state: SandboxLifecycleState::Running,
        action: None,
        controller_response: None,
    });

    assert!(
        store
            .complete_claimed_operation(CompleteClaimedPublicOperation {
                claim_token: claim.claim_token,
                operation_id,
                progress_message: "done".to_string(),
                result_json: serde_json::to_value(&result)?,
            })
            .await?
    );

    let operation = store
        .fetch_operation(OrgId::from_uuid(org_id), operation_id)
        .await?
        .expect("completed operation should remain visible");
    assert_eq!(operation.state, OperationState::Succeeded);
    assert_eq!(operation.progress_message, "done");
    assert_eq!(operation.result, Some(result));

    let empty_claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    assert!(empty_claim.operations.is_empty());
    Ok(())
}

#[tokio::test]
async fn release_claimed_operation_requeues_with_backoff() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let operation_id =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::WakeSandbox)
            .await?
            .expect_created();
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;

    assert_eq!(
        store
            .release_claimed_operation(ReleaseClaimedPublicOperation {
                claim_token: claim.claim_token,
                operation_id,
                progress_message: "retry later".to_string(),
                // Sub-second precision is kept, so jitter is not rounded off.
                retry_after: Duration::from_millis(300_500),
                count_attempt: true,
                undo_first_start: false,
                cancel_if_superseded: false,
                carried_error: None,
            })
            .await?,
        ReleasedClaim::Requeued
    );
    let released = admin_operation(&db.pool, operation_id).await?.operation;
    let delay_secs = (released.next_attempt_at - released.updated_at).as_seconds_f64();
    assert!((delay_secs - 300.5).abs() < 0.001, "{delay_secs}");

    let operation = store
        .fetch_operation(OrgId::from_uuid(org_id), operation_id)
        .await?
        .expect("released operation should remain visible");
    assert_eq!(operation.state, OperationState::Queued);
    assert_eq!(operation.progress_message, "retry later");

    let immediate_claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    assert!(immediate_claim.operations.is_empty());
    Ok(())
}

#[tokio::test]
async fn backpressure_release_rolls_back_claim_attempt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let operation_id =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::WakeSandbox)
            .await?
            .expect_created();

    // First claim increments attempts to 1.
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    assert_eq!(claim.operations[0].attempts, 1);

    // A backpressure release rolls that increment back.
    assert_eq!(
        store
            .release_claimed_operation(ReleaseClaimedPublicOperation {
                claim_token: claim.claim_token,
                operation_id,
                progress_message: "cluster admission rate limited".to_string(),
                retry_after: Duration::ZERO,
                count_attempt: false,
                undo_first_start: false,
                cancel_if_superseded: false,
                carried_error: None,
            })
            .await?,
        ReleasedClaim::Requeued
    );

    // Re-claim: attempts goes 0 -> 1, not 1 -> 2, proving the rollback so a
    // long limiter wait never inflates a later ordinary error's budget.
    let reclaim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    assert_eq!(reclaim.operations.len(), 1);
    assert_eq!(
        reclaim.operations[0].attempts, 1,
        "backpressure release must roll back the claim's attempt increment"
    );
    Ok(())
}

#[tokio::test]
async fn admin_operation_listing_can_filter_across_tenants() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let first_org = seed_org(&db.pool).await?;
    let second_org = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let first = create_test_operation(
        &store,
        OrgId::from_uuid(first_org),
        OperationKind::CreateSandbox,
    )
    .await?
    .expect_created();
    let second = create_test_operation(
        &store,
        OrgId::from_uuid(second_org),
        OperationKind::WakeSandbox,
    )
    .await?
    .expect_created();

    let all = store
        .list_operations_admin(ListAdminPublicOperations {
            limit: 10,
            org_id: None,
            state: None,
            kind: None,
            target_type: None,
            target_id: None,
        })
        .await?;
    assert!(all.iter().any(|operation| operation.id == first));
    assert!(all.iter().any(|operation| operation.id == second));

    let filtered = store
        .list_operations_admin(ListAdminPublicOperations {
            limit: 10,
            org_id: Some(OrgId::from_uuid(second_org)),
            state: Some(OperationState::Queued),
            kind: Some(OperationKind::WakeSandbox),
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_demo".to_string()),
        })
        .await?;
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, second);
    assert_eq!(filtered[0].org_id, OrgId::from_uuid(second_org));
    assert_eq!(filtered[0].kind, OperationKind::WakeSandbox);

    let fetched = store
        .fetch_operation_admin(first)
        .await?
        .expect("admin should fetch an operation without tenant scoping");
    assert_eq!(fetched.id, first);
    assert_eq!(fetched.org_id, OrgId::from_uuid(first_org));
    Ok(())
}

/// The admin reads name each operation's actor by the email the user has
/// now. Deleting the user clears the operation's actor, so it reads as an
/// operation without one: no actor id and no email.
#[tokio::test]
async fn admin_operations_name_the_actor_by_email() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let kept = UserId::from_uuid(seed_user(&db.pool, org_id).await?);
    let gone = UserId::from_uuid(seed_user(&db.pool, org_id).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let mut operations = Vec::new();
    for actor_user_id in [kept, gone] {
        let operation = store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: Some(actor_user_id),
                api_product: ApiProduct::Native,
                kind: OperationKind::WakeSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some("sbx_demo"),
                payload_json: serde_json::json!({}),
                idempotency: None,
                traceparent: None,
            })
            .await?
            .expect_created();
        operations.push(operation);
    }
    pplx_space_accounts_store::users::update_user_profile(
        &db.pool,
        kept,
        pplx_space_accounts_store::UserProfilePatch {
            email: Some("renamed-actor@example.test".to_owned()),
            password_hash: None,
            display_name: None,
        },
    )
    .await?
    .ok_or("the kept actor exists")?;
    if !pplx_space_accounts_store::users::delete_user(&db.pool, gone).await? {
        return Err("the gone actor existed".into());
    }

    let listed = store
        .list_operations_admin(ListAdminPublicOperations {
            limit: 10,
            org_id: Some(org_id),
            state: None,
            kind: None,
            target_type: None,
            target_id: None,
        })
        .await?;
    let expected = [
        (Some(kept), Some("renamed-actor@example.test")),
        (None, None),
    ];
    for (operation_id, (actor_user_id, actor_email)) in operations.iter().zip(expected) {
        let listed = listed
            .iter()
            .find(|operation| operation.id == *operation_id)
            .expect("the operation is listed");
        assert_eq!(listed.actor_user_id, actor_user_id, "listed actor");
        assert_eq!(listed.actor_email.as_deref(), actor_email, "listed");
        let fetched = store
            .fetch_operation_admin(*operation_id)
            .await?
            .expect("the operation exists");
        assert_eq!(fetched.actor_user_id, actor_user_id, "fetched actor");
        assert_eq!(fetched.actor_email.as_deref(), actor_email, "fetched");
    }
    Ok(())
}

#[tokio::test]
async fn archive_admission_serializes_capacity_and_counts_issued_terminal_operations() -> TestResult
{
    Box::pin(archive_admission_cases()).await
}

async fn archive_admission_cases() -> TestResult {
    use pplx_space_artifact_model::snapshot_attempt_key_prefix;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};

    let db = pg_test_db().await?;
    let pool = CredentialsPool::shared(db.pool.clone());
    sqlx::query(sql!(
        "UPDATE organizations SET snapshot_base_object_storage_uri = 's3://example-snapshots/tenant?region=us-east-1' WHERE id = $1"
    )).bind(SEED_ORG_ID).execute(&db.pool).await?;
    let [recent, idle] = std::array::from_fn(|_| SandboxId::new());
    for (sandbox, last_used_days, managed_by) in [(recent, 1, "space"), (idle, 40, "k8s")] {
        seed_sandbox(
            &db.pool,
            sandbox,
            UserId::from_uuid(SEED_USER_ID),
            OrgId::from_uuid(SEED_ORG_ID),
            "suspended",
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '40 days',
                  last_used_at = NOW() - make_interval(days => $2), managed_by = $3 WHERE id = $1"
        ))
        .bind(sandbox)
        .bind(last_used_days)
        .bind(managed_by)
        .execute(&db.pool)
        .await?;
        let snapshot = Uuid::now_v7();
        let path =
            snapshot_attempt_key_prefix("tenant", &sandbox.to_string(), &snapshot.to_string());
        sqlx::query(sql!(
            "WITH snapshot AS (
                 INSERT INTO snapshots (id, sandbox_id, type, state, org_id, local_artifact_id, artifact_kind, artifact_origin)
                 VALUES ($1, $2, 'full', 'ready', $3, $1, 'full', 'suspend') RETURNING id
             )
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
             SELECT id, $4, $3 FROM snapshot"
        )).bind(snapshot).bind(sandbox).bind(SEED_ORG_ID)
            .bind(format!("s3://example-snapshots/{path}?region=us-east-1")).execute(&db.pool).await?;
    }
    let admit = |substrate, global, org| {
        admit_archive(
            &pool,
            substrate,
            "example-snapshots",
            30,
            NonZeroU32::new(global).unwrap(),
            NonZeroU32::new(org).unwrap(),
        )
    };
    assert!(
        admit("space", 1, 2).await?.is_none(),
        "recent use resets the idle window"
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '50 days', last_used_at = NULL WHERE id = $1"
    )).bind(recent).execute(&db.pool).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(idle)
    .execute(&db.pool)
    .await?;
    let candidate = || archive_candidate(&db.pool, 30, "example-snapshots", "space", &[], None);
    assert_eq!(candidate().await?.ok_or("no candidate")?.sandbox_id, recent);
    // A completed archive leaves the location under the Cold prefix, outside the suspend path.
    let (location, snapshot, source): (Uuid, Uuid, String) = sqlx::query_as(sql!(
        "SELECT l.id, l.snapshot_id, l.storage_connection_string FROM snapshot_storage_locations l
           JOIN snapshots sn ON sn.id = l.snapshot_id WHERE sn.sandbox_id = $1"
    ))
    .bind(recent)
    .fetch_one(&db.pool)
    .await?;
    let archived = pplx_space_artifact_model::StorageUri::parse(
        "s3://example-snapshots/tenant?region=us-east-1",
    )?
    .cold_snapshot_destination(
        &Uuid::now_v7().to_string(),
        &recent.to_string(),
        &snapshot.to_string(),
    );
    for (uri, expected) in [(archived.to_string(), idle), (source, recent)] {
        sqlx::query(sql!(
            "UPDATE snapshot_storage_locations SET storage_connection_string = $2 WHERE id = $1"
        ))
        .bind(location)
        .bind(uri)
        .execute(&db.pool)
        .await?;
        assert_eq!(
            candidate().await?.ok_or("no candidate")?.sandbox_id,
            expected
        );
    }
    for (kind, target) in [
        (
            OperationKind::StartSandbox,
            pplx_space_public_api::PublicSandboxId::from(recent).to_string(),
        ),
        (OperationKind::ForkSandbox, recent.to_string()),
        (
            OperationKind::ArchiveSandbox,
            pplx_space_public_api::PublicSandboxId::from(recent).to_string(),
        ),
    ] {
        let operation_id = OperationId::new();
        let archive_failed = kind == OperationKind::ArchiveSandbox;
        operation_store::operations::insert(
            &db.pool,
            operation_store::operations::NewOperation {
                operation_id,
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                actor_user_id: None,
                api_product: ApiProduct::Native.as_str(),
                kind,
                target_type: Some(&OperationTargetType::Sandbox),
                target_id: Some(&target),
                payload_json: serde_json::json!({}),
                gc_after_days: 7,
                traceparent: None,
            },
        )
        .await?;
        if archive_failed {
            sqlx::query(sql!(
                "UPDATE public_operations SET state = 'failed' WHERE operation_id = $1"
            ))
            .bind(operation_id.as_uuid())
            .execute(&db.pool)
            .await?;
        }
        assert_eq!(
            candidate()
                .await?
                .ok_or("oldest blocked the sweep")?
                .sandbox_id,
            idle
        );
        if archive_failed {
            sqlx::query(sql!(
                "UPDATE public_operations SET created_at = NOW() - INTERVAL '25 hours' WHERE operation_id = $1"
            ))
            .bind(operation_id.as_uuid())
            .execute(&db.pool)
            .await?;
            assert_eq!(candidate().await?.ok_or("no candidate")?.sandbox_id, recent);
        }
        sqlx::query(sql!(
            "DELETE FROM public_operations WHERE operation_id = $1"
        ))
        .bind(operation_id.as_uuid())
        .execute(&db.pool)
        .await?;
    }
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'k8s' WHERE id = $1"
    ))
    .bind(idle)
    .execute(&db.pool)
    .await?;
    // Distinct candidates, so a sandbox row lock alone cannot enforce the global cap.
    let (a, b) = tokio::join!(admit("space", 1, 2), admit("k8s", 1, 2));
    let (id, waiting) = match (a?, b?) {
        (Some(id), None) => (id, "k8s"),
        (None, Some(id)) => (id, "space"),
        _ => return Err("concurrent admission did not yield exactly one operation".into()),
    };
    let event: String = sqlx::query_scalar(sql!(
        "SELECT event_type FROM public_operation_events WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(event, PublicOperationEventType::Created.as_str());
    assert!(
        admit(waiting, 2, 1).await?.is_none(),
        "the org ceiling binds independently"
    );
    sqlx::query(sql!(
        "UPDATE public_operations SET state = 'failed', payload_json = payload_json ||
             jsonb_build_object('copy_issued', jsonb_build_object('not_after', NOW() - INTERVAL '1 second'))
         WHERE operation_id = $1"
    )).bind(id.as_uuid()).execute(&db.pool).await?;
    assert!(
        admit(waiting, 1, 2).await?.is_none(),
        "the issued failure still counts"
    );
    sqlx::query(sql!(
        "UPDATE public_operations SET state = 'expired' WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&db.pool)
    .await?;
    assert!(
        admit(waiting, 1, 2).await?.is_none(),
        "expiry preserves the issued slot"
    );
    sqlx::query(sql!(
        "UPDATE public_operations SET payload_json = jsonb_set(payload_json, '{copy_issued,not_after}',
             to_jsonb(NOW() - make_interval(secs => $2))) WHERE operation_id = $1"
    )).bind(id.as_uuid()).bind(f64::from(STORAGE_SESSION_TTL_SECONDS) + 1.0).execute(&db.pool).await?;
    assert!(
        admit(waiting, 1, 2).await?.is_some(),
        "the elapsed credential horizon frees admission"
    );
    Ok(())
}

#[tokio::test]
async fn archive_cleanup_gc_hands_off_only_after_the_credential_horizon() -> TestResult {
    Box::pin(archive_cleanup_gc_cases()).await
}

async fn archive_cleanup_gc_cases() -> TestResult {
    use pplx_space_artifact_model::StorageUri;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let org_id = SEED_ORG_ID;
    let store = PublicOperationStore::new(db.pool.clone());
    let [failed, succeeded, malformed, conflict, ordinary] =
        std::array::from_fn(|_| Uuid::now_v7());
    let sandbox = SandboxId::new();
    seed_sandbox(
        &db.pool,
        sandbox,
        UserId::from_uuid(SEED_USER_ID),
        OrgId::from_uuid(org_id),
        "suspended",
    )
    .await?;
    let base = StorageUri::parse("s3://example-snapshots/tenant?region=us-east-1")?;
    let uri = |id: Uuid| {
        base.cold_snapshot_destination(&id.to_string(), &sandbox.to_string(), &id.to_string())
            .to_string()
    };
    let destination = uri(failed);
    let past_horizon = f64::from(STORAGE_SESSION_TTL_SECONDS) + 1.0;
    let insert = |id, kind, state, age: Option<f64>| {
        sqlx::query(sql!(
            "INSERT INTO public_operations
                (operation_id, org_id, kind, state, gc_after, payload_json)
             VALUES ($1, $2, $3, $4, NOW(), jsonb_build_object(
                'destination_uri', $5::text, 'copy_issued', jsonb_build_object(
                     'not_after', COALESCE(to_jsonb(NOW() - make_interval(secs => $6)),
                                          to_jsonb('2026-02-30T00:00:00Z'::text)))))"
        ))
        .bind(id)
        .bind(org_id)
        .bind(kind)
        .bind(state)
        .bind(uri(id))
        .bind(age)
        .execute(&db.pool)
    };
    insert(failed, "archive_sandbox", "failed", Some(1.0)).await?;
    insert(malformed, "archive_sandbox", "failed", None).await?;
    insert(ordinary, "wake_sandbox", "succeeded", None).await?;
    for (id, state) in [(succeeded, "succeeded"), (conflict, "failed")] {
        insert(id, "archive_sandbox", state, Some(past_horizon)).await?;
        sqlx::query(sql!(
            "WITH snapshot AS (
                 INSERT INTO snapshots (id, sandbox_id, type, state, org_id, timestamp)
                 VALUES ($1, $2, 'full', 'ready', $3, NOW()) RETURNING id
             )
             INSERT INTO snapshot_storage_locations
                 (id, snapshot_id, storage_connection_string, org_id)
             SELECT id, id, $4, $3 FROM snapshot"
        ))
        .bind(id)
        .bind(sandbox)
        .bind(org_id)
        .bind(uri(id))
        .execute(&db.pool)
        .await?;
    }
    let gc = || {
        store.gc_expired(PublicOperationGcRequest {
            max_records: 100,
            payload_scrub_rules: &[],
        })
    };
    let orphans = || {
        sqlx::query_as::<_, (Uuid, String, Uuid, OffsetDateTime)>(sql!(
            "SELECT id, storage_connection_string, org_id, orphaned_at
               FROM snapshot_storage_locations
              WHERE snapshot_id IS NULL AND orphaned_at IS NOT NULL"
        ))
        .fetch_all(&db.pool)
    };
    let intent = |id| {
        sqlx::query_scalar::<_, String>(sql!(
        "SELECT payload_json ->> 'destination_uri' FROM public_operations WHERE operation_id = $1"
    )).bind(id).fetch_optional(&db.pool)
    };
    assert_eq!(
        gc().await?.operations_deleted,
        2,
        "collect ordinary and success only"
    );
    assert!(orphans().await?.is_empty());
    assert_eq!(intent(failed).await?.as_deref(), Some(destination.as_str()));
    assert!(intent(ordinary).await?.is_none());

    sqlx::query(sql!(
        "UPDATE public_operations SET payload_json = jsonb_set(
             payload_json, '{copy_issued,not_after}',
             to_jsonb(NOW() - make_interval(secs => $2))), gc_after = NOW() + INTERVAL '1 hour'
         WHERE operation_id = $1"
    ))
    .bind(failed)
    .bind(past_horizon)
    .execute(&db.pool)
    .await?;
    assert_eq!(gc().await?, PublicOperationGcReport::default());
    assert!(orphans().await?.is_empty(), "not yet due for row GC");
    sqlx::query(sql!(
        "UPDATE public_operations SET gc_after = NOW() WHERE operation_id = $1"
    ))
    .bind(failed)
    .execute(&db.pool)
    .await?;
    assert_eq!(gc().await?.operations_deleted, 1, "handoff releases GC");
    let adopted = orphans().await?;
    let [(id, adopted_uri, adopted_org, _)] = adopted.as_slice() else {
        return Err("expected one orphan".into());
    };
    assert_eq!(
        (*id, adopted_uri.as_str(), *adopted_org),
        (failed, destination.as_str(), org_id)
    );
    // Replay the intent while the first handoff's orphan still exists.
    insert(failed, "archive_sandbox", "failed", Some(past_horizon)).await?;
    assert_eq!(gc().await?.operations_deleted, 1);
    assert_eq!(gc().await?, PublicOperationGcReport::default());
    assert_eq!(orphans().await?, adopted);
    for id in [malformed, conflict] {
        assert_eq!(intent(id).await?, Some(uri(id)));
    }
    for id in [succeeded, conflict] {
        let attached: (Uuid, String) = sqlx::query_as(sql!(
            "SELECT snapshot_id, storage_connection_string FROM snapshot_storage_locations
             WHERE id = $1 AND orphaned_at IS NULL"
        ))
        .bind(id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(attached, (id, uri(id)));
    }
    Ok(())
}

#[tokio::test]
async fn unadoptable_archive_cleanups_stay_pending_without_blocking_later_ones() -> TestResult {
    Box::pin(archive_cleanup_conflict_case()).await
}

async fn archive_cleanup_conflict_case() -> TestResult {
    use pplx_space_artifact_model::StorageUri;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    // The older cleanups sort first. The last destination can be handed off.
    let [conflict, endpoint, path_style, nested, alias, later] =
        std::array::from_fn(|_| Uuid::now_v7());
    let sandbox = SandboxId::new();
    seed_sandbox(
        &db.pool,
        sandbox,
        UserId::from_uuid(SEED_USER_ID),
        OrgId::from_uuid(SEED_ORG_ID),
        "suspended",
    )
    .await?;
    let base = StorageUri::parse("s3://example-snapshots/tenant?region=us-east-1")?;
    let custom = StorageUri::parse(
        "s3://example-snapshots/tenant?region=us-east-1&endpoint=http://object-store.example:9000&path_style=false",
    )?;
    let path = StorageUri::parse("s3://example-snapshots/tenant?region=us-east-1&path_style=true")?;
    let destination = |id: Uuid, base: &StorageUri| {
        base.cold_snapshot_destination(&id.to_string(), &sandbox.to_string(), &id.to_string())
    };
    for (id, base) in [
        (conflict, &base),
        (endpoint, &custom),
        (path_style, &path),
        (nested, &base),
        (alias, &base),
        (later, &base),
    ] {
        sqlx::query(sql!(
            "INSERT INTO public_operations
                (operation_id, org_id, kind, state, gc_after, payload_json)
             VALUES ($1, $2, 'archive_sandbox', 'failed', NOW(), jsonb_build_object(
                'destination_uri', $3::text, 'copy_issued', jsonb_build_object(
                     'not_after', NOW() - make_interval(secs => $4))))"
        ))
        .bind(id)
        .bind(SEED_ORG_ID)
        .bind(destination(id, base).to_string())
        .bind(f64::from(STORAGE_SESSION_TTL_SECONDS) + 1.0)
        .execute(&db.pool)
        .await?;
    }
    let mut descendant = destination(nested, &base);
    descendant.key_prefix.push_str("/attached");
    for (id, uri) in [
        (conflict, "s3://example-snapshots/elsewhere".to_owned()),
        (Uuid::now_v7(), descendant.to_string()),
        (Uuid::now_v7(), destination(alias, &base).to_string()),
    ] {
        sqlx::query(sql!(
            "WITH snapshot AS (
                 INSERT INTO snapshots (id, sandbox_id, type, state, org_id, timestamp)
                 VALUES ($1, $2, 'full', 'ready', $3, NOW()) RETURNING id
             )
             INSERT INTO snapshot_storage_locations
                 (id, snapshot_id, storage_connection_string, org_id)
             SELECT id, id, $4, $3 FROM snapshot"
        ))
        .bind(id)
        .bind(sandbox)
        .bind(SEED_ORG_ID)
        .bind(uri)
        .execute(&db.pool)
        .await?;
    }
    for _ in 0..6 {
        store
            .gc_expired(PublicOperationGcRequest {
                max_records: 1,
                payload_scrub_rules: &[],
            })
            .await?;
    }
    let adopted: Vec<Uuid> = sqlx::query_scalar(sql!(
        "SELECT id FROM snapshot_storage_locations
          WHERE snapshot_id IS NULL AND orphaned_at IS NOT NULL"
    ))
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(adopted, vec![later]);
    for id in [conflict, endpoint, path_style, nested, alias] {
        let (pending, deferred): (bool, bool) = sqlx::query_as(sql!(
            "SELECT payload_json ? 'destination_uri', gc_after > NOW()
               FROM public_operations WHERE operation_id = $1"
        ))
        .bind(id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!((pending, deferred), (true, true), "{id} stays pending");
    }
    Ok(())
}

#[tokio::test]
async fn gc_expired_removes_terminal_operations_and_idempotency_records() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let terminal_operation =
        create_test_operation(&store, OrgId::from_uuid(org_id), OperationKind::WakeSandbox)
            .await?
            .expect_created();
    let queued_operation = create_test_operation(
        &store,
        OrgId::from_uuid(org_id),
        OperationKind::PauseSandbox,
    )
    .await?
    .expect_created();
    let key = IdempotencyKey::parse("retention-key")?;
    let fingerprint = RequestFingerprint::parse("c".repeat(64))?;
    let idempotent_operation = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::CreateSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_retention"),
            payload_json: serde_json::json!({}),
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes"),
                key: &key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: None,
        })
        .await?
        .expect_created();

    crate::test_support::claim_and_finish(
        &db.pool,
        terminal_operation,
        crate::test_support::Finish::Succeeded(serde_json::json!({})),
    )
    .await?;
    // Backdated: only time passing brings an operation's retention to its end.
    sqlx::query(sql!(
        "UPDATE public_operations
         SET gc_after = NOW() - INTERVAL '1 second'
         WHERE operation_id IN ($1, $2, $3)"
    ))
    .bind(terminal_operation.as_uuid())
    .bind(queued_operation.as_uuid())
    .bind(idempotent_operation.as_uuid())
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET expires_at = NOW() - INTERVAL '1 second'"
    ))
    .execute(&db.pool)
    .await?;

    let report = store
        .gc_expired(PublicOperationGcRequest {
            max_records: 100,
            payload_scrub_rules: &[],
        })
        .await?;

    assert_eq!(
        report,
        PublicOperationGcReport {
            operations_deleted: 1,
            idempotency_records_deleted: 1,
        }
    );
    assert!(
        store
            .fetch_operation(OrgId::from_uuid(org_id), terminal_operation)
            .await?
            .is_none()
    );
    assert!(
        store
            .fetch_operation(OrgId::from_uuid(org_id), queued_operation)
            .await?
            .is_some()
    );
    assert!(
        store
            .fetch_operation(OrgId::from_uuid(org_id), idempotent_operation)
            .await?
            .is_some()
    );

    // Every writer numbers an operation's events from 1, so `sequence > 0` skips none.
    let event_count = pplx_space_public_operation_store::events::list_after_sequence(
        &db.pool,
        terminal_operation,
        None,
        1000,
    )
    .await?
    .len();
    assert_eq!(event_count, 0);

    let idempotency_count =
        sqlx::query_scalar::<_, i64>(sql!("SELECT COUNT(*) FROM public_idempotency_records"))
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(idempotency_count, 0);
    Ok(())
}

#[tokio::test]
async fn gc_expired_removes_live_idempotency_references_before_operations() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let key = IdempotencyKey::parse("live-retention-key")?;
    let fingerprint = RequestFingerprint::parse("d".repeat(64))?;
    let operation_id = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::WakeSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_live_retention"),
            payload_json: serde_json::json!({}),
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes/{sandbox_id}/wake"),
                key: &key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: None,
        })
        .await?
        .expect_created();

    crate::test_support::claim_and_finish(
        &db.pool,
        operation_id,
        crate::test_support::Finish::Succeeded(serde_json::json!({})),
    )
    .await?;
    // Backdated: only time passing brings an operation's retention to its end.
    sqlx::query(sql!(
        "UPDATE public_operations
         SET gc_after = NOW() - INTERVAL '1 second'
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(&db.pool)
    .await?;

    let report = store
        .gc_expired(PublicOperationGcRequest {
            max_records: 100,
            payload_scrub_rules: &[],
        })
        .await?;

    assert_eq!(
        report,
        PublicOperationGcReport {
            operations_deleted: 1,
            idempotency_records_deleted: 1,
        }
    );
    assert!(
        store
            .fetch_operation(OrgId::from_uuid(org_id), operation_id)
            .await?
            .is_none()
    );
    let idempotency_count =
        sqlx::query_scalar::<_, i64>(sql!("SELECT COUNT(*) FROM public_idempotency_records"))
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(idempotency_count, 0);
    Ok(())
}

trait ExpectCreated {
    fn expect_created(self) -> OperationId;
}

impl ExpectCreated for CreatePublicOperationResult {
    fn expect_created(self) -> OperationId {
        match self {
            CreatePublicOperationResult::Created(operation_id) => operation_id,
            other => panic!("expected created operation, got {other:?}"),
        }
    }
}

async fn create_test_operation(
    store: &PublicOperationStore,
    org_id: OrgId,
    kind: OperationKind,
) -> Result<CreatePublicOperationResult, PublicOperationStoreError> {
    create_test_operation_for_target(store, org_id, kind, "sbx_demo").await
}

async fn create_test_operation_for_target(
    store: &PublicOperationStore,
    org_id: OrgId,
    kind: OperationKind,
    target_id: &str,
) -> Result<CreatePublicOperationResult, PublicOperationStoreError> {
    store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(target_id),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        })
        .await
}

async fn create_idempotent_test_operation(
    store: PublicOperationStore,
    org_id: OrgId,
) -> Result<CreatePublicOperationResult, PublicOperationStoreError> {
    let key = IdempotencyKey::parse("concurrent-create-sandbox")
        .expect("test idempotency key should be valid");
    let fingerprint =
        RequestFingerprint::parse("d".repeat(64)).expect("test fingerprint should be valid");
    store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::CreateSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("sbx_concurrent"),
            payload_json: serde_json::json!({"template": "seed"}),
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: OperationPathTemplate::new("/v1/sandboxes"),
                key: &key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: None,
        })
        .await
}

/// A fork that ended without succeeding reads as failed, not pending. No
/// writer cancels a fork, so the fork here failed; a canceled or expired one
/// reads the same way.
#[tokio::test]
async fn failed_fork_operation_is_terminal() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let operation_id = create_fork_operation(&db.pool, OrgId::from_uuid(org_id), actor_id).await?;

    crate::test_support::claim_and_finish(
        &db.pool,
        operation_id,
        crate::test_support::Finish::Failed(
            pplx_space_public_operation_store::operations::TerminalError {
                progress_message: "fork failed",
                code: "internal",
                error: serde_json::json!({"message": "fork failed"}),
            },
        ),
    )
    .await?;

    let outcome = PublicOperationStore::new(db.pool.clone())
        .fetch_fork_outcome(OrgId::from_uuid(org_id), operation_id)
        .await?
        .ok_or("fork operation was not found")?;
    assert!(
        matches!(outcome, ForkOperationOutcome::Failed { .. }),
        "failed fork operations must not remain pending"
    );
    Ok(())
}

#[tokio::test]
async fn completed_fork_result_uses_the_public_operation_contract() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let operation_id = create_fork_operation(&db.pool, OrgId::from_uuid(org_id), actor_id).await?;

    crate::test_support::claim_and_finish(
        &db.pool,
        operation_id,
        crate::test_support::Finish::Succeeded(
            serde_json::json!({"type": "fork", "results": [{"sandboxID": "sbx_123"}]}),
        ),
    )
    .await?;

    let store = PublicOperationStore::new(db.pool.clone());
    let operation = store
        .fetch_operation(OrgId::from_uuid(org_id), operation_id)
        .await?
        .ok_or("fork operation was not found")?;
    assert!(
        operation.result.is_some(),
        "completed fork results must decode through the generic operation endpoint"
    );
    let outcome = store
        .fetch_fork_outcome(OrgId::from_uuid(org_id), operation_id)
        .await?
        .ok_or("fork operation outcome was not found")?;
    assert_eq!(
        outcome,
        ForkOperationOutcome::Succeeded(serde_json::json!([
            {"sandboxID": "sbx_123"}
        ])),
        "the E2B outcome path must decode the same tagged result"
    );
    Ok(())
}

#[tokio::test]
async fn completed_fork_result_accepts_the_legacy_array_shape() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let operation_id = create_fork_operation(&db.pool, OrgId::from_uuid(org_id), actor_id).await?;

    // The prior executor completed a fork with the bare array.
    crate::test_support::claim_and_finish(
        &db.pool,
        operation_id,
        crate::test_support::Finish::Succeeded(serde_json::json!([{"sandboxID": "sbx_legacy"}])),
    )
    .await?;

    let outcome = PublicOperationStore::new(db.pool.clone())
        .fetch_fork_outcome(OrgId::from_uuid(org_id), operation_id)
        .await?
        .ok_or("fork operation outcome was not found")?;
    assert_eq!(
        outcome,
        ForkOperationOutcome::Succeeded(serde_json::json!([
            {"sandboxID": "sbx_legacy"}
        ])),
        "rolling deploys must replay results written by the prior executor"
    );
    Ok(())
}

async fn create_fork_operation(
    pool: &PgPool,
    org_id: OrgId,
    actor_id: Uuid,
) -> TestResult<OperationId> {
    let source_id = Uuid::now_v7();
    let source_id_string = source_id.to_string();
    let store = PublicOperationStore::new(pool.clone());
    let result = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(UserId::from_uuid(actor_id)),
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&source_id_string),
            payload_json: serde_json::json!({
                "source_sandbox_id": source_id,
                "requested_timeout_seconds": 300,
                "requested_count": 1,
            }),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    match result {
        CreatePublicOperationResult::Created(operation_id) => Ok(operation_id),
        CreatePublicOperationResult::Existing(_) => {
            Err("unexpected existing fork operation".into())
        }
        CreatePublicOperationResult::IdempotencyConflict { .. } => {
            Err("unexpected fork operation idempotency conflict".into())
        }
        CreatePublicOperationResult::AdmissionDenied => {
            Err("unexpected denied fork operation admission".into())
        }
    }
}

#[tokio::test]
async fn fork_hard_deadline_uses_the_persisted_operation_deadline() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let operation_id = create_fork_operation(&db.pool, OrgId::from_uuid(org_id), actor_id).await?;
    let payload = crate::fork_operations::ForkSandboxPayload::v1(
        crate::fork_operations::ForkSandboxPayloadV1::new_with_deadline(
            SandboxId::new(),
            crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1))?,
            "e2b.example.test".to_string(),
            Duration::from_secs(42),
        ),
    );
    if !pplx_space_public_operation_store::operations::set_active_fork_payload(
        &db.pool,
        OrgId::from_uuid(org_id),
        operation_id,
        serde_json::to_value(payload)?,
    )
    .await?
    {
        return Err("the fork operation is queued".into());
    }

    let timeout = PublicOperationStore::new(db.pool.clone())
        .fetch_fork_hard_deadline(OrgId::from_uuid(org_id), operation_id)
        .await?;

    assert_eq!(timeout, Some(Duration::from_secs(42)));
    Ok(())
}

#[tokio::test]
async fn idempotency_observation_is_read_only_when_the_key_is_missing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let key = IdempotencyKey::parse("read-only-operation-observation")?;
    let fingerprint = RequestFingerprint::parse("d".repeat(64))?;
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new("/sandboxes/{sandboxID}/fork"),
        key: &key,
        request_fingerprint: &fingerprint,
    };

    assert_eq!(
        store
            .observe_operation_idempotency(
                OrgId::from_uuid(org_id),
                ApiProduct::Native,
                &idempotency
            )
            .await?,
        ObservePublicOperationIdempotency::Missing
    );
    let records = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*)
         FROM public_idempotency_records
         WHERE org_id = $1 AND idempotency_key = $2"
    ))
    .bind(org_id)
    .bind(key.as_str())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(records, 0, "observation must not reserve a missing key");
    Ok(())
}

#[tokio::test]
async fn operation_admission_serializes_the_pre_insert_idempotency_window() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let key = IdempotencyKey::parse("serialized-operation-admission")?;
    let fingerprint = RequestFingerprint::parse("c".repeat(64))?;
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new("/sandboxes/{sandboxID}/fork"),
        key: &key,
        request_fingerprint: &fingerprint,
    };

    let first = store
        .begin_operation_admission(OrgId::from_uuid(org_id), ApiProduct::Native, &idempotency)
        .await?;
    assert_eq!(
        first.observation(),
        &ObservePublicOperationIdempotency::Missing
    );

    let competing = tokio::time::timeout(
        Duration::from_millis(150),
        store.begin_operation_admission(OrgId::from_uuid(org_id), ApiProduct::Native, &idempotency),
    )
    .await;
    assert!(
        competing.is_err(),
        "same-key admission must wait until the first request inserts or releases"
    );

    let created = first
        .create(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("source-sandbox"),
            payload_json: serde_json::json!({}),
            idempotency: Some(idempotency.clone()),
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        panic!("first locked admission should create the operation: {created:?}");
    };

    let replay = store
        .begin_operation_admission(OrgId::from_uuid(org_id), ApiProduct::Native, &idempotency)
        .await?;
    assert_eq!(
        replay.observation(),
        &ObservePublicOperationIdempotency::Existing(operation_id)
    );
    replay.finish().await?;
    Ok(())
}

#[tokio::test]
async fn renewing_a_claim_prevents_stale_dispatcher_takeover() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let target_id = PublicSandboxId::new().to_string();
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = store
        .create_claimed_operation(delete_operation_input(OrgId::from_uuid(org_id), &target_id))
        .await?
    else {
        panic!("operation should be claimed");
    };

    sqlx::query(sql!(
        "UPDATE public_operations
             SET claimed_at = NOW() - INTERVAL '2 minutes'
             WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .execute(&db.pool)
    .await?;

    assert!(
        store
            .renew_claimed_operation(&claim_token, &operation)
            .await?
    );
    let competing = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::DeleteSandbox],
        })
        .await?;
    assert!(competing.operations.is_empty());
    Ok(())
}

#[tokio::test]
async fn terminal_fork_failure_scrubs_the_claimed_federated_grant() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let source_id = Uuid::now_v7().to_string();
    let created = store
        .create_claimed_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(org_id),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&source_id),
            payload_json: serde_json::json!({
                "version": "1",
                "payload": {
                    "federated_create": {
                        "owner": {"issuer": "example-issuer"},
                        "service_grant_base64": "sensitive-grant"
                    }
                }
            }),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = created
    else {
        panic!("fork operation should be created and claimed: {created:?}");
    };

    assert!(
        store
            .scrub_claimed_fork_federated_service_grant(&claim_token, &operation)
            .await?,
        "the active claim should own terminal credential scrubbing"
    );

    let stored = fork_payload(&db.pool, OrgId::from_uuid(org_id), operation.id).await?;
    assert_eq!(
        stored.pointer("/payload/federated_create/owner"),
        Some(&serde_json::json!({"issuer": "example-issuer"})),
        "terminal scrubbing must preserve non-secret federated ownership"
    );
    assert_eq!(
        stored.pointer("/payload/federated_create/service_grant_base64"),
        None,
        "terminal completion must not retain the federated service grant"
    );
    Ok(())
}

#[tokio::test]
async fn gc_scrubs_failed_fork_credentials_before_row_retention_expires() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let operation_id = create_fork_operation(&db.pool, OrgId::from_uuid(org_id), actor_id).await?;
    // No writer cancels a fork. A failed fork is terminal and keeps its
    // grant, since a failure drops only a create's grant.
    if !pplx_space_public_operation_store::operations::set_active_fork_payload(
        &db.pool,
        OrgId::from_uuid(org_id),
        operation_id,
        serde_json::json!({
            "version": "1",
            "payload": {
                "federated_create": {
                    "owner": {"issuer": "example-issuer"},
                    "service_grant_base64": "sensitive-grant"
                }
            }
        }),
    )
    .await?
    {
        return Err("the fork operation is queued".into());
    }
    crate::test_support::claim_and_finish(
        &db.pool,
        operation_id,
        crate::test_support::Finish::Failed(
            pplx_space_public_operation_store::operations::TerminalError {
                progress_message: "fork failed",
                code: "internal",
                error: serde_json::json!({"message": "fork failed"}),
            },
        ),
    )
    .await?;

    PublicOperationStore::new(db.pool.clone())
        .gc_expired(PublicOperationGcRequest {
            max_records: 100,
            payload_scrub_rules: crate::fork_operations::FORK_OPERATION_PAYLOAD_SCRUB_RULES,
        })
        .await?;

    let payload = fork_payload(&db.pool, OrgId::from_uuid(org_id), operation_id).await?;
    assert_eq!(
        payload.pointer("/payload/federated_create/service_grant_base64"),
        None,
        "terminal retention must not retain a federated service grant"
    );
    assert_eq!(
        payload.pointer("/payload/federated_create/owner"),
        Some(&serde_json::json!({"issuer": "example-issuer"}))
    );
    Ok(())
}

/// `lock_target_lifecycle` gates fork admission on the target sandbox: it
/// must refuse a mid-delete target and a missing one, and admit a live one.
///
/// Pinned because the predicate's shape changed when it moved onto
/// `sandbox_store::get` (`SELECT EXISTS(.. AND lifecycle != 'deleting')`
/// became `get(..).is_some_and(..)`): equivalent today, and this test is what
/// keeps "equivalent" from silently becoming "almost" under a later refactor
/// — the same drift class as the wake-completion CAS.
#[tokio::test]
async fn lock_target_lifecycle_refuses_deleting_and_missing_targets() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, OrgId::from_uuid(org_id)).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let key = IdempotencyKey::parse("fork-target-lifecycle-1")?;
    let fingerprint = RequestFingerprint::parse("f".repeat(64))?;
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new("/sandboxes/{sandboxID}/fork"),
        key: &key,
        request_fingerprint: &fingerprint,
    };

    for (lifecycle, expected, case) in [
        (Some("started"), true, "live target admits"),
        (Some("suspended"), true, "suspended target admits"),
        (Some("deleting"), false, "mid-delete target refuses"),
        (None, false, "missing target refuses"),
    ] {
        let target_id = SandboxId::new();
        if let Some(lifecycle) = lifecycle {
            seed_sandbox(
                &db.pool,
                target_id,
                UserId::from_uuid(actor_id),
                OrgId::from_uuid(org_id),
                lifecycle,
            )
            .await?;
        }
        let mut admission = store
            .begin_operation_admission(OrgId::from_uuid(org_id), ApiProduct::Native, &idempotency)
            .await?;
        assert_eq!(
            admission.lock_target_lifecycle(target_id).await?,
            expected,
            "{case}"
        );
    }
    Ok(())
}

async fn seed_sandbox(
    pool: &PgPool,
    id: SandboxId,
    user_id: UserId,
    org_id: OrgId,
    lifecycle: &str,
) -> TestResult {
    crate::test_support::seed_sandbox(
        pool,
        crate::test_support::SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            ..crate::test_support::SandboxSeed::new(id, user_id, org_id, lifecycle.parse()?)
        },
    )
    .await?;
    Ok(())
}

async fn bind_file_key(
    pool: &PgPool,
    org_id: OrgId,
    path_template: &'static str,
    key: &str,
    fingerprint: char,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let key = IdempotencyKey::parse(key)?;
    let fingerprint = RequestFingerprint::parse(fingerprint.to_string().repeat(64))?;
    Ok(bind_idempotency_key(
        pool,
        org_id,
        &CreatePublicOperationIdempotency {
            method: HttpOperationMethod::Post,
            path_template: OperationPathTemplate::new(path_template),
            key: &key,
            request_fingerprint: &fingerprint,
        },
    )
    .await?)
}

async fn expire_keys(pool: &PgPool, org_id: OrgId, keys: &[&str]) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET expires_at = NOW() - INTERVAL '1 second'
         WHERE org_id = $1 AND idempotency_key = ANY($2)"
    ))
    .bind(org_id)
    .bind(keys)
    .execute(pool)
    .await?;
    Ok(())
}

/// An expired binding takes the next request's fingerprint, and from then on
/// refuses the first one.
#[tokio::test]
async fn an_expired_key_binding_takes_the_next_request() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);

    assert!(bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'a').await?);
    assert!(bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'a').await?);
    assert!(!bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'b').await?);
    expire_keys(&db.pool, org_id, &["key"]).await?;
    assert!(bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'b').await?);
    assert!(!bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'a').await?);
    Ok(())
}

const RESERVED_BUILD: &str = "/admin/v1/system-templates/{template}/builds";

/// A committed reservation answers every replay without repeating the work:
/// in flight while young, of unknown outcome once older than its lifetime, the
/// recorded response once completed; a released one can be taken again, and
/// a different request is refused throughout.
#[tokio::test]
async fn a_response_reservation_answers_replays_without_repeating_work() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let key = IdempotencyKey::parse("build-key")?;
    let same = RequestFingerprint::parse("a".repeat(64))?;
    let other = RequestFingerprint::parse("b".repeat(64))?;
    let idempotency = |request_fingerprint| CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new(RESERVED_BUILD),
        key: &key,
        request_fingerprint,
    };
    let lifetime = Duration::from_secs(600);
    let reserve = |request_fingerprint| {
        let store = &store;
        let idempotency = idempotency(request_fingerprint);
        async move {
            store
                .reserve_response(org_id, ApiProduct::Admin, &idempotency, lifetime)
                .await
        }
    };

    let ResponseReservation::Reserved(first) = reserve(&same).await? else {
        panic!("an unused key is reserved");
    };
    assert!(matches!(
        reserve(&same).await?,
        ResponseReservation::InProgress { .. }
    ));
    assert!(matches!(
        reserve(&other).await,
        Err(ResponseAdmissionError::Conflict)
    ));
    assert!(store.release_response_reservation(first).await?);
    let ResponseReservation::Reserved(second) = reserve(&same).await? else {
        panic!("a released key is reserved again");
    };

    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET created_at = NOW() - INTERVAL '601 seconds'
         WHERE org_id = $1"
    ))
    .bind(org_id)
    .execute(&db.pool)
    .await?;
    let ResponseReservation::OutcomeUnknown { reserved_at, .. } = reserve(&same).await? else {
        panic!("a pending reservation past its lifetime has an unknown outcome");
    };
    assert!(reserved_at < OffsetDateTime::now_utc() - Duration::from_secs(600));

    let response = serde_json::json!({ "job_id": "synthetic-job" });
    assert!(
        store
            .complete_response_reservation(second, response.clone())
            .await?
    );
    let ResponseReservation::Completed(replayed) = reserve(&same).await? else {
        panic!("a completed reservation replays its response");
    };
    assert_eq!(replayed, response);
    assert!(!store.release_response_reservation(second).await?);
    assert!(matches!(
        reserve(&other).await,
        Err(ResponseAdmissionError::Conflict)
    ));

    // A reservation whose work may have happened keeps the key for good,
    // and its replays report the outcome unknown at once, with what it noted.
    // Its retention ends, and the next reservation clears the record.
    expire_keys(&db.pool, org_id, &[key.as_str()]).await?;
    let ResponseReservation::Reserved(third) = reserve(&same).await? else {
        panic!("an unused key is reserved");
    };
    let known = serde_json::json!({ "job_id": "synthetic-job" });
    assert!(store.note_unresolved_response(third, known.clone()).await?);
    let ResponseReservation::OutcomeUnknown {
        known: replayed, ..
    } = reserve(&same).await?
    else {
        panic!("a noted reservation has an unknown outcome at once");
    };
    assert_eq!(replayed, Some(known));
    assert!(!store.release_response_reservation(third).await?);
    assert!(
        !store
            .complete_response_reservation(third, response.clone())
            .await?
    );
    Ok(())
}

const FILE_WRITE: &str = "/v1/sandboxes/{sandbox_id}/files:write";

/// Hold `renew` uncommitted on an expired binding, start `sweep` so it
/// selects that binding as expired and waits on it, then commit the renewal
/// and let the sweep finish. Returns whether the renewed binding, with
/// fingerprint `b`, survived: it still refuses fingerprint `c`.
async fn renewal_survives_a_waiting_sweep<R, S>(
    db: &pplx_space_db_test_fixtures::TestDb,
    renew: R,
    sweep: S,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>>
where
    R: for<'c> FnOnce(
        &'c mut sqlx::PgConnection,
        OrgId,
    ) -> futures_util::future::BoxFuture<'c, Result<(), sqlx::Error>>,
    S: std::future::Future<Output = Result<(), sqlx::Error>> + Send + 'static,
{
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    assert!(bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'a').await?);
    expire_keys(&db.pool, org_id, &["key"]).await?;

    let mut renewal = db.pool.begin().await?;
    renew(&mut renewal, org_id).await?;
    let sweep = tokio::spawn(sweep);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND wait_event_type = 'Lock'
                   AND query LIKE '%DELETE FROM public_idempotency_records%'
             )"
        ))
        .fetch_one(&db.pool)
        .await?;
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sweep never waited on the renewed binding"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    renewal.commit().await?;
    sweep.await??;

    Ok(!bind_file_key(&db.pool, org_id, FILE_WRITE, "key", 'c').await?)
}

/// A controller released before the sweep rechecked `expires_at` deletes
/// whatever row still has the `id` it selected. A binding renewed while that
/// sweep waits on it survives anyway, because the renewal gives it a new id.
#[tokio::test]
async fn a_renewed_key_binding_survives_a_sweep_that_deletes_by_id() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let sweep = async move {
        // The retention DELETE as such a controller runs it.
        sqlx::query(sql!(
            "DELETE FROM public_idempotency_records
             WHERE id IN (
                 SELECT id
                 FROM public_idempotency_records
                 WHERE expires_at <= NOW()
                 ORDER BY expires_at ASC, id ASC
                 LIMIT 100
             )"
        ))
        .execute(&pool)
        .await
        .map(drop)
    };
    let survived = renewal_survives_a_waiting_sweep(
        &db,
        |conn, org_id| {
            Box::pin(async move {
                let key = IdempotencyKey::parse("key").expect("valid key");
                let fingerprint = RequestFingerprint::parse("b".repeat(64)).expect("valid");
                let bound = bind_idempotency_key(
                    conn,
                    org_id,
                    &CreatePublicOperationIdempotency {
                        method: HttpOperationMethod::Post,
                        path_template: OperationPathTemplate::new(FILE_WRITE),
                        key: &key,
                        request_fingerprint: &fingerprint,
                    },
                )
                .await?;
                assert!(bound);
                Ok(())
            })
        },
        sweep,
    )
    .await?;
    assert!(survived, "the sweep deleted the renewed binding");
    Ok(())
}

/// A binding renewed while the current retention sweep waits on it is kept:
/// the renewal gives the record a new id, so the waiting delete no longer
/// matches it.
#[tokio::test]
async fn the_retention_sweep_keeps_a_record_renewed_while_it_waits() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let store = PublicOperationStore::new(db.pool.clone());
    let sweep = async move {
        store
            .gc_expired(PublicOperationGcRequest {
                max_records: 100,
                payload_scrub_rules: &[],
            })
            .await
            .map(drop)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))
    };
    let survived = renewal_survives_a_waiting_sweep(
        &db,
        |conn, org_id| {
            Box::pin(async move {
                let key = IdempotencyKey::parse("key").expect("valid key");
                let fingerprint = RequestFingerprint::parse("b".repeat(64)).expect("valid");
                let bound = bind_idempotency_key(
                    conn,
                    org_id,
                    &CreatePublicOperationIdempotency {
                        method: HttpOperationMethod::Post,
                        path_template: OperationPathTemplate::new(FILE_WRITE),
                        key: &key,
                        request_fingerprint: &fingerprint,
                    },
                )
                .await?;
                if !bound {
                    return Err(sqlx::Error::Protocol("the renewal did not bind".into()));
                }
                Ok(())
            })
        },
        sweep,
    )
    .await?;
    assert!(survived, "the sweep deleted the renewed record");
    Ok(())
}

async fn seed_org(pool: &PgPool) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    crate::test_support::create_organization(
        pool,
        OrgId::from_uuid(id),
        &format!("Org {id}"),
        &format!("org-{}", id.simple()),
    )
    .await?;
    Ok(id)
}

async fn seed_user(pool: &PgPool, org_id: OrgId) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    crate::test_support::create_member(
        pool,
        UserId::from_uuid(id),
        org_id,
        &format!("{id}@example.test"),
        "hash",
        "Test User",
    )
    .await?;
    Ok(id)
}

/// The payload of the fork operation `operation_id` of `org_id`.
async fn fork_payload(
    pool: &PgPool,
    org_id: OrgId,
    operation_id: OperationId,
) -> TestResult<serde_json::Value> {
    Ok(
        pplx_space_public_operation_store::operations::fork_payload(pool, org_id, operation_id)
            .await?
            .ok_or_else(|| format!("fork operation {operation_id} exists"))?,
    )
}

/// Adding or dropping a `public_operations` column must not break the
/// operation reads on a connection that already ran them. A `SELECT *` would:
/// the column change alters its result type, and Postgres then refuses the
/// connection's cached statement with `0A000` ("cached plan must not change
/// result type") until the pool recycles the connection. One connection runs
/// every read, the table gains and then loses a column, and the same
/// connection runs every read again and gets the same records back.
#[tokio::test]
async fn operation_reads_survive_a_column_change_on_the_same_connection() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(1).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let actor_id = UserId::from_uuid(seed_user(&db.pool, org_id).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let created = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(actor_id),
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some("column-change-probe"),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        return Err(format!("operation was not created: {created:?}").into());
    };
    let backend = || async {
        sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
            .fetch_one(&db.pool)
            .await
    };
    let read_all = || async {
        let public = store.fetch_operation(org_id, operation_id).await?;
        let admin = store.fetch_operation_admin(operation_id).await?;
        let listed = store
            .list_operations_admin(ListAdminPublicOperations {
                limit: 10,
                org_id: Some(org_id),
                state: None,
                kind: None,
                target_type: None,
                target_id: Some("column-change-probe".to_string()),
            })
            .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
            public,
            serde_json::to_value(admin)?,
            serde_json::to_value(listed)?,
        ))
    };
    let connection = backend().await?;
    let before = read_all().await?;
    assert_eq!(
        before.0.as_ref().map(|record| record.id),
        Some(operation_id)
    );
    assert_eq!(
        before.1["id"],
        serde_json::to_value(operation_id)?,
        "the admin read finds the operation"
    );
    assert_eq!(
        before.2.as_array().map(Vec::len),
        Some(1),
        "the list finds the operation"
    );

    sqlx::query("ALTER TABLE public_operations ADD COLUMN column_change_probe INTEGER")
        .execute(&db.pool)
        .await?;
    assert_eq!(read_all().await?, before, "after a column is added");

    sqlx::query("ALTER TABLE public_operations DROP COLUMN column_change_probe")
        .execute(&db.pool)
        .await?;
    assert_eq!(read_all().await?, before, "after a column is dropped");
    assert_eq!(
        backend().await?,
        connection,
        "every read ran on the one connection, so it reused its cached statements"
    );
    Ok(())
}
