//! Golden values for the operation store's advisory-lock keys and the admin
//! operation record.
//!
//! Replicas of two releases serialize on the same advisory locks during a
//! deploy or rollback, so each key must keep the value an older release
//! takes. The admin operations API returns the record JSON under
//! `fixtures/`. A failure means a lock key or that JSON changed: do not
//! update the literal or regenerate the file. Add the new form beside the old
//! one with a mixed-version plan.

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;

const ORG: OrgId = OrgId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0011));

#[test]
fn claim_lock_key_reads_space_op() {
    assert_eq!(PUBLIC_OPERATION_CLAIM_LOCK_KEY, 8_318_255_591_283_715_952);
    assert_eq!(PUBLIC_OPERATION_CLAIM_LOCK_KEY.to_be_bytes(), *b"space_op");
}

/// Each key is the first eight bytes, big-endian, of the SHA-256 of the org
/// UUID's bytes, the product, the method, the path template and the key,
/// separated by NUL bytes, computed outside this crate.
#[test]
fn idempotency_lock_keys_keep_their_values() -> TestResult {
    let fingerprint = RequestFingerprint::parse("0".repeat(64))?;
    let cases = [
        (
            ApiProduct::Native,
            HttpOperationMethod::Post,
            "/sandboxes/{sandboxID}/fork",
            "fork-retry-1",
            4_471_225_230_367_618_515_i64,
        ),
        (
            ApiProduct::Admin,
            HttpOperationMethod::Delete,
            "/v1/sandboxes/{sandbox_id}",
            "admin-delete-1",
            -5_444_734_172_207_798_043,
        ),
        (
            ApiProduct::Native,
            HttpOperationMethod::Patch,
            "/v1/sandboxes/{sandbox_id}",
            "update-1",
            2_625_690_112_213_087_607,
        ),
    ];
    for (api_product, method, path_template, key, expected) in cases {
        let key = IdempotencyKey::parse(key)?;
        let idempotency = CreatePublicOperationIdempotency {
            method,
            path_template: OperationPathTemplate::new(path_template),
            key: &key,
            request_fingerprint: &fingerprint,
        };
        assert_eq!(
            idempotency_lock_key(ORG, api_product, &idempotency),
            expected,
            "{api_product} {method:?} {path_template} {key:?}"
        );
    }
    Ok(())
}

/// Whether another session can take the advisory lock an older release
/// takes for `key`.
async fn key_is_free(pool: &PgPool, key: &str) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))"
    ))
    .bind(key)
    .fetch_one(pool)
    .await?)
}

/// The store hashes these keys' text in Postgres, so the text is what two
/// releases must share. Each lock taken here must block exactly the key an
/// older release takes from another session.
#[tokio::test]
async fn sandbox_lock_keys_keep_their_text() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let target = "sbx_01930000-0000-7000-8000-000000000012";
    let queue =
        "01930000-0000-7000-8000-000000000011:sbx_01930000-0000-7000-8000-000000000012:queue";
    let delete = "01930000-0000-7000-8000-000000000011:sbx_01930000-0000-7000-8000-000000000012";
    let wake = "01930000-0000-7000-8000-000000000011:sbx_01930000-0000-7000-8000-000000000012:wake_sandbox";

    for (expected, kind) in [
        (queue, None),
        (delete, Some(OperationKind::DeleteSandbox)),
        (wake, Some(OperationKind::WakeSandbox)),
    ] {
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        match kind {
            None => lock_sandbox_queue(&mut tx, ORG, target).await?,
            Some(kind) => lock_active_sandbox_operation(&mut tx, ORG, kind, target).await?,
        }
        for key in [queue, delete, wake] {
            assert_eq!(
                key_is_free(&db.pool, key).await?,
                key != expected,
                "{kind:?} lock against {key}"
            );
        }
        tx.rollback().await?;
        assert!(
            key_is_free(&db.pool, expected).await?,
            "{kind:?} lock released"
        );
    }
    Ok(())
}

fn at(unix: i64) -> TestResult<OffsetDateTime> {
    Ok(OffsetDateTime::from_unix_timestamp(unix)?)
}

#[test]
fn admin_operation_record_json_keeps_its_shape() -> TestResult {
    let target = "sbx_01930000-0000-7000-8000-000000000012";
    let succeeded = AdminPublicOperationRecord {
        id: OperationId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0031)),
        org_id: ORG,
        actor_user_id: Some(UserId::from_uuid(Uuid::from_u128(
            0x0193_0000_0000_7000_8000_0000_0000_0032,
        ))),
        actor_email: Some("owner@example.test".to_string()),
        api_product: ApiProduct::Admin,
        kind: OperationKind::CreateSandbox,
        state: OperationState::Succeeded,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(target.to_string()),
        requested_by_user_id: Some(UserId::from_uuid(Uuid::from_u128(
            0x0193_0000_0000_7000_8000_0000_0000_0033,
        ))),
        progress_message: "sandbox is running".to_string(),
        terminal_error_code: None,
        terminal_error: None,
        result: Some(serde_json::json!({"kind": "sandbox", "sandbox_id": target})),
        attempts: 1,
        requested_at: at(1_796_515_200)?,
        next_attempt_at: at(1_796_515_200)?,
        created_at: at(1_796_515_200)?,
        started_at: Some(at(1_796_515_201)?),
        completed_at: Some(at(1_796_515_260)?),
        updated_at: at(1_796_515_260)?,
    };
    let failed = AdminPublicOperationRecord {
        id: OperationId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0034)),
        api_product: ApiProduct::Native,
        kind: OperationKind::WakeSandbox,
        state: OperationState::Failed,
        requested_by_user_id: None,
        progress_message: "sandbox wake failed".to_string(),
        terminal_error_code: Some(PublicErrorCode::CapacityUnavailable),
        terminal_error: Some(serde_json::json!({
            "code": "capacity_unavailable",
            "message": "no node can host the sandbox",
        })),
        result: None,
        attempts: 3,
        next_attempt_at: at(1_796_515_230)?,
        ..succeeded.clone()
    };
    let queued = AdminPublicOperationRecord {
        id: OperationId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0035)),
        org_id: ORG,
        actor_user_id: None,
        actor_email: None,
        api_product: ApiProduct::Native,
        kind: OperationKind::DeleteTemplate,
        state: OperationState::Queued,
        target_type: None,
        target_id: None,
        requested_by_user_id: None,
        progress_message: String::new(),
        terminal_error_code: None,
        terminal_error: None,
        result: None,
        attempts: 0,
        requested_at: at(1_796_515_200)?,
        next_attempt_at: at(1_796_515_200)?,
        created_at: at(1_796_515_200)?,
        started_at: None,
        completed_at: None,
        updated_at: at(1_796_515_200)?,
    };
    let records = [succeeded, failed, queued];
    // The list endpoint returns this array as its body.
    assert_eq!(
        serde_json::to_string_pretty(&records)? + "\n",
        include_str!("fixtures/admin-operation-records.json")
    );
    Ok(())
}
