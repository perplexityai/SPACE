//! Golden key for the fork capture-leader advisory lock.
//!
//! Replicas of two releases elect a capture leader for the same source during
//! a deploy or rollback, so each must take the lock an older release takes:
//! the source's bare UUID hashed with its execution generation as the seed.
//! A failure means the key changed: do not update the literal. Add the new
//! key beside the old one with a mixed-version plan.

use std::time::Duration;

use pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::fork_operations::{ForkRequest, ForkSandboxPayload, ForkTargetConfig};

const SOURCE: SandboxId =
    SandboxId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0041));

/// Returns once some transaction waits on an advisory lock in this database.
async fn wait_for_advisory_lock_waiter(pool: &PgPool) -> TestResult {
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
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn capture_leader_lock_keeps_its_key() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    let mut payload = ForkSandboxPayloadV1::new(
        SOURCE,
        ForkRequest::from_wire(Some(60), Some(1))?,
        "e2b.example.test".to_string(),
    );
    payload.freeze_source(
        7,
        ForkSourceLifecycle::Started,
        ForkTargetConfig {
            volume_encryption: false,
            egress_profiles: Default::default(),
            added_egress_profiles: Default::default(),
            template: "seed:latest".parse()?,
            source_template_id: Some("seed".to_string()),
            runtime: None,
            env: Default::default(),
            metadata: Default::default(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy: None,
        },
        None,
    );
    let payload_json = serde_json::to_value(ForkSandboxPayload::v1(payload.clone()))?;
    let operation_id = OperationId::new();
    let claim_token = format!("capture-lock-{operation_id}");
    let target_id = SOURCE.to_string();
    operation_store::operations::insert(
        &db.pool,
        operation_store::operations::NewOperation {
            operation_id,
            org_id,
            actor_user_id: None,
            api_product: crate::public_operations::ApiProduct::Native.as_str(),
            kind: pplx_space_public_api::OperationKind::ForkSandbox,
            target_type: Some(&pplx_space_public_api::OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: payload_json.clone(),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    operation_store::operations::claim_created(
        &mut *db.pool.acquire().await?,
        operation_id,
        &claim_token,
    )
    .await?;
    let operation = ClaimedPublicOperation {
        id: operation_id,
        org_id,
        actor_user_id: None,
        api_product: crate::public_operations::ApiProduct::Native,
        kind: pplx_space_public_api::OperationKind::ForkSandbox,
        target_type: Some(pplx_space_public_api::OperationTargetType::Sandbox),
        target_id: Some(target_id),
        payload: payload_json,
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
        claim_sent: tokio::time::Instant::now(),
        claim_answered: tokio::time::Instant::now(),
    };

    // Hold the lock an older release takes for this source and generation.
    let mut older = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, $2))"
    ))
    .bind("01930000-0000-7000-8000-000000000041")
    .bind(7_i64)
    .execute(&mut *older)
    .await?;

    let store = ForkOperationStore::new(db.pool.clone());
    let mut election = tokio::spawn(async move {
        store
            .select_capture_leader(&claim_token, &operation, &mut payload)
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            elected = &mut election => {
                panic!("the election took the lock an older release holds: {elected:?}")
            }
            waiting = wait_for_advisory_lock_waiter(&db.pool) => waiting,
        }
    })
    .await??;

    older.commit().await?;
    let leader = tokio::time::timeout(Duration::from_secs(10), election).await???;
    assert_eq!(leader, operation_id);
    Ok(())
}
