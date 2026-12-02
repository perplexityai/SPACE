use std::time::Duration;

use pplx_space_accounts::UserId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_public_api::{
    OperationId, OperationKind, OperationTargetType, PublicOperationEventType, PublicSandboxId,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_sql_locator::sql;
use serde_json::json;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::*;
use crate::public_operation_driver::{
    OperationExecutionConfig, OperationExecutor, drive_claimed_operation,
};
use crate::public_operations::{
    ApiProduct, ClaimLimits, ClaimPublicOperations, CreatePublicOperation, PublicOperationStore,
};
use crate::test_support::{SandboxSeed, direct_substrate, insert_snapshot, seed_sandbox};

#[tokio::test]
async fn archive_replay_and_commit_arbitrate_under_real_postgres() -> pplx_space_test_env::TestResult
{
    Box::pin(archive_replay_cases()).await
}

async fn archive_replay_cases() -> pplx_space_test_env::TestResult {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let executor = ArchiveOperationExecutor::new(db.pool.clone(), direct_substrate(&db.pool));
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let base = StorageUri::parse("s3://example-snapshots/tenant?region=us-east-1")?;
    sqlx::query(sql!(
        "UPDATE organizations SET snapshot_base_object_storage_uri = $1 WHERE id = $2"
    ))
    .bind(base.to_string())
    .bind(org_id.as_uuid())
    .execute(&db.pool)
    .await?;
    let claim = || {
        store.claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(30),
            claimable_kinds: &[OperationKind::ArchiveSandbox],
        })
    };
    for (competing, has_receipt, owned) in [
        (None, false, true),
        (Some(OperationKind::WakeSandbox), true, true),
        (Some(OperationKind::ForkSandbox), true, true),
        (None, true, true),
        (None, false, false),
    ] {
        let sandbox_id = SandboxId::new();
        let snapshot_id = SnapshotId::new();
        let id = OperationId::new();
        let target = PublicSandboxId::from(sandbox_id).to_string();
        let source_uri = format!("s3://example-snapshots/hot/{snapshot_id}?region=us-east-1");
        let destination_uri = if owned {
            base.cold_snapshot_destination(
                &id.as_uuid().to_string(),
                &sandbox_id.to_string(),
                &snapshot_id.to_string(),
            )
            .to_string()
        } else {
            "s3://example-snapshots/tenant/another-destination?region=us-east-1".into()
        };
        seed_sandbox(
            &db.pool,
            SandboxSeed::new(
                sandbox_id,
                UserId::from_uuid(SEED_USER_ID),
                org_id,
                SandboxLifecycle::Suspended,
            ),
        )
        .await?;
        let old_location = insert_snapshot(
            &db.pool,
            &NewSnapshot::new(
                snapshot_id,
                sandbox_id,
                SnapshotKind::Full,
                SnapshotState::Ready,
                org_id,
                source_uri.parse()?,
            )
            .with_artifact(SnapshotArtifact::new(
                Some(LocalArtifactId::new()),
                ArtifactKind::Full,
                ArtifactOrigin::Suspend,
                None,
            )?),
        )
        .await?;
        let receipt = serde_json::to_value(PublishedDurableSnapshot {
            storage_uri: destination_uri.clone(),
            bytes_published: 123,
        })?;
        operations::insert(
            &db.pool,
            operations::NewOperation {
                operation_id: id,
                org_id,
                actor_user_id: None,
                api_product: ApiProduct::Native.as_str(),
                kind: OperationKind::ArchiveSandbox,
                target_type: Some(&OperationTargetType::Sandbox),
                target_id: Some(&target),
                payload_json: json!({
                    "org_id": org_id, "sandbox_id": sandbox_id, "source_snapshot_id": snapshot_id,
                    "source_location_id": old_location, "source_uri": source_uri,
                    "destination_uri": destination_uri, "storage_class": ForkDiskStorageClass::Cold,
                    "extra_field": true,
                }),
                gc_after_days: 0,
                traceparent: None,
            },
        )
        .await?;
        let first = claim().await?;
        let mut old = first.operations.into_iter().next().expect("first claim");
        let old_token = first.claim_token;
        let mut sent_deadline = None;
        if owned {
            let mark = || {
                operations::mark_archive_copy_issued(
                    &db.pool,
                    id,
                    &old_token,
                    old.claim_generation,
                    "not-a-real-worker",
                    DURABLE_COPY_RPC_BUDGET + COPY_DEADLINE_SLACK,
                )
            };
            sent_deadline = mark().await?;
            assert!(sent_deadline.is_some());
            assert_eq!(mark().await?, None, "cannot reset the deadline");
            if has_receipt {
                assert!(
                    operations::set_archive_copy_receipt(
                        &db.pool,
                        id,
                        &old_token,
                        old.claim_generation,
                        receipt.clone(),
                    )
                    .await?
                );
            }
            old.payload = sqlx::query_scalar(sql!(
                "UPDATE public_operations SET claimed_at = NOW() - INTERVAL '1 minute'
                 WHERE operation_id = $1 RETURNING payload_json"
            ))
            .bind(id.as_uuid())
            .fetch_one(&db.pool)
            .await?;
        }
        let (token, op) = if owned {
            let fresh = claim().await?;
            let op = fresh.operations.into_iter().next().expect("stale reclaim");
            assert_eq!(op.id, id);
            assert_ne!(fresh.claim_token, old_token);
            assert!(op.claim_generation > old.claim_generation);
            assert_eq!(op.payload, old.payload);
            let stamp = |field: &str| {
                OffsetDateTime::parse(
                    op.payload["copy_issued"][field]
                        .as_str()
                        .expect("DB timestamp"),
                    &Rfc3339,
                )
            };
            assert_eq!(
                stamp("not_after")? - stamp("issued_at")?,
                time::Duration::seconds(630)
            );
            // The executor sends exactly the deadline the database froze.
            assert_eq!(
                sent_deadline,
                Some(i64::try_from(
                    stamp("not_after")?.unix_timestamp_nanos() / 1_000_000
                )?)
            );
            assert_eq!(op.payload["extra_field"], true);
            if has_receipt && competing.is_none() {
                assert!(matches!(
                    executor.run(&old_token, &old).await,
                    Err(ArchiveStop::Retry("archive_claim_lost"))
                ));
                let attached: Uuid = sqlx::query_scalar(sql!(
                    "SELECT id FROM snapshot_storage_locations WHERE snapshot_id = $1"
                ))
                .bind(snapshot_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                assert_eq!(attached, old_location);
            }
            (fresh.claim_token, op)
        } else {
            (old_token.clone(), old.clone())
        };
        if let Some(kind) = competing {
            store
                .create_operation(CreatePublicOperation {
                    org_id,
                    actor_user_id: None,
                    api_product: ApiProduct::Native,
                    kind,
                    target_type: Some(OperationTargetType::Sandbox),
                    target_id: Some(&target),
                    payload_json: serde_json::json!({}),
                    idempotency: None,
                    traceparent: None,
                })
                .await?;
        }
        drive_claimed_operation(
            store.clone(),
            token.clone(),
            OperationExecutionConfig::default(),
            op.clone(),
            OperationExecutor::Dispatcher,
            executor.execute(&token, &op),
        )
        .await?;
        let succeeded = has_receipt && competing.is_none();
        if owned && !has_receipt {
            // A response from the original in-flight RPC arrived after replay terminalized it.
            let accepted = operations::set_archive_copy_receipt(
                &db.pool,
                id,
                &old_token,
                old.claim_generation,
                receipt,
            )
            .await?;
            assert!(!accepted, "the late response cannot publish a receipt");
        }
        if !owned {
            let (issued, reason): (bool, String) = sqlx::query_as(sql!(
                "SELECT payload_json ? 'copy_issued', terminal_error_json ->> 'reason'
                 FROM public_operations WHERE operation_id = $1"
            ))
            .bind(id.as_uuid())
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                (issued, reason.as_str()),
                (false, "archive_destination_not_owned")
            );
        }

        let (state, orphaned, attached_id, completed): (String, bool, Uuid, i64) = sqlx::query_as(sql!(
            "SELECT op.state, old.orphaned_at IS NOT NULL, attached.id,
                    (SELECT COUNT(*) FROM public_operation_events WHERE operation_id = $1 AND event_type = $4)
             FROM public_operations op, snapshot_storage_locations old, snapshot_storage_locations attached
             WHERE op.operation_id = $1 AND old.id = $2 AND attached.snapshot_id = $3"
        )).bind(id.as_uuid()).bind(old_location).bind(snapshot_id.as_uuid())
          .bind(PublicOperationEventType::Completed.as_str()).fetch_one(&db.pool).await?;
        let expected = if succeeded {
            ("succeeded", true, id.as_uuid(), 1)
        } else {
            ("failed", false, old_location, 0)
        };
        assert_eq!((state.as_str(), orphaned, attached_id, completed), expected);
        let due = operations::due_for_gc(&db.pool, 100).await?;
        assert_eq!(
            due.contains(&id.as_uuid()),
            succeeded || !owned,
            "failed copies retain their cleanup intent"
        );
    }
    Ok(())
}
