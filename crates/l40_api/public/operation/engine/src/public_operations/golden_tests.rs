//! Golden values for the operation store's advisory-lock keys.
//!
//! Replicas of two releases serialize on the same advisory locks during a
//! deploy or rollback, so each key must keep the value an older release
//! takes. A failure means a lock key changed: do not update the literal. Add
//! the new form beside the old one with a mixed-version plan.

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
/// separated by NUL bytes, computed outside this crate. The cases are the
/// fork route (`fork_operations::golden_tests` pins `FORK_PATH_TEMPLATE` to
/// this text), the admin force-delete route and the native update route.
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
            HttpOperationMethod::Post,
            "/v1/sandboxes/{sandbox_id}:force-delete",
            "admin-delete-1",
            -8_554_937_569_431_419_415,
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

/// The store's exported `advisory_lock_key` and this crate's private
/// `idempotency_lock_key` give the same key for every product and method,
/// for several orgs, path templates and keys, so the two copies are compared
/// directly and not only through three shared literals. Pure: no database.
#[test]
fn exported_advisory_lock_key_equals_the_engines_copy() -> TestResult {
    let fingerprint = RequestFingerprint::parse("0".repeat(64))?;
    let orgs = [
        ORG,
        OrgId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0022)),
        OrgId::from_uuid(Uuid::nil()),
    ];
    let paths: [&'static str; 4] = [
        "/v1/volumes",
        "/v1/volumes/{volume_id}",
        "/sandboxes/{sandboxID}/fork",
        "/x",
    ];
    // Every key must pass IdempotencyKey::parse (non-empty, no NUL): the
    // engine's type cannot hold any other. The empty key is pinned in
    // `advisory_lock_key_matches_a_second_implementation`.
    let keys = ["vol-create-1", "z", "yz", "a b\tc"];
    let mut compared = 0_usize;
    for org_id in orgs {
        for api_product in ApiProduct::ALL {
            for method in [
                HttpOperationMethod::Post,
                HttpOperationMethod::Patch,
                HttpOperationMethod::Delete,
            ] {
                for path_template in paths {
                    for text in keys {
                        let key = IdempotencyKey::parse(text)?;
                        let engine = idempotency_lock_key(
                            org_id,
                            api_product,
                            &CreatePublicOperationIdempotency {
                                method,
                                path_template: OperationPathTemplate::new(path_template),
                                key: &key,
                                request_fingerprint: &fingerprint,
                            },
                        );
                        let exported = operation_store::idempotency::advisory_lock_key(
                            api_product.as_str(),
                            &operation_store::idempotency::IdempotencyKeyRef {
                                org_id,
                                method: method.as_str(),
                                path_template,
                                idempotency_key: text,
                            },
                        );
                        assert_eq!(
                            exported, engine,
                            "{api_product} {method:?} {path_template} {text:?}"
                        );
                        compared += 1;
                    }
                }
            }
        }
    }
    assert_eq!(compared, 3 * 2 * 3 * 4 * 4);
    Ok(())
}
