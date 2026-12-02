//! Replacing a suspend snapshot's storage location against real Postgres.

use super::*;
use crate::relocation::{
    LocationReplace, LocationReplaceOutcome, replace_suspend_snapshot_location,
};
use pplx_space_sandbox_store::restore_source::{
    SuspendRestoreSnapshot, suspend_restore_storage_uri,
};

/// A suspended, idle sandbox with a `ready` full suspend snapshot, and the
/// request that moves that snapshot to a cold copy.
async fn suspended_with_snapshot(pool: &PgPool) -> TestResult<(LocationReplace, SnapshotArtifact)> {
    let sandbox_id = insert_suspended_sandbox(pool).await?;
    let artifact = SnapshotArtifact::new(
        Some(LocalArtifactId::new()),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?;
    let snapshot_id = SnapshotId::new();
    insert_snapshot_as(
        pool,
        sandbox_id,
        snapshot_id,
        "full",
        "ready",
        60,
        Some(artifact.clone()),
    )
    .await?;
    let request = LocationReplace {
        sandbox_id,
        snapshot_id,
        old: live_location(pool, snapshot_id)
            .await?
            .ok_or("no location")?,
        new: (
            Uuid::now_v7(),
            format!("s3://test-bucket/cold/op/snap/{snapshot_id}?region=us-east-1"),
        ),
    };
    Ok((request, artifact))
}

async fn live_location(
    pool: &PgPool,
    snapshot_id: SnapshotId,
) -> TestResult<Option<(Uuid, String)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, storage_connection_string
           FROM snapshot_storage_locations
          WHERE snapshot_id = $1 AND orphaned_at IS NULL"
    ))
    .bind(snapshot_id)
    .fetch_optional(pool)
    .await?)
}

async fn replace(pool: &PgPool, request: &LocationReplace) -> TestResult<LocationReplaceOutcome> {
    let mut tx = pool.begin().await?;
    let outcome = replace_suspend_snapshot_location(&mut *tx, request).await?;
    tx.commit().await?;
    Ok(outcome)
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_preserves_attached_descendants_and_aliases() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (request, artifact) = suspended_with_snapshot(&db.pool).await?;
    let child_owner = insert_suspended_sandbox(&db.pool).await?;
    let child = SnapshotId::new();
    insert_snapshot_as(
        &db.pool,
        child_owner,
        child,
        "full",
        "creating",
        0,
        Some(artifact),
    )
    .await?;
    let (prefix, _) = request.old.1.split_once('?').ok_or("missing region")?;
    for suffix in ["/fork/child", "/"] {
        sqlx::query(sql!(
            "UPDATE snapshot_storage_locations SET storage_connection_string = $2
             WHERE snapshot_id = $1"
        ))
        .bind(child)
        .bind(format!(
            "{prefix}{suffix}?path_style=false&region=us-east-1"
        ))
        .execute(&db.pool)
        .await?;
        assert_eq!(
            replace(&db.pool, &request).await?,
            LocationReplaceOutcome::Busy("another attached location shares the old prefix")
        );
        assert_eq!(
            live_location(&db.pool, request.snapshot_id).await?,
            Some(request.old.clone())
        );
    }
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
    ))
    .bind(child)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        replace(&db.pool, &request).await?,
        LocationReplaceOutcome::Replaced
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn replacement_orphans_the_old_location_and_the_next_wake_reads_the_new_one() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (request, _) = suspended_with_snapshot(&db.pool).await?;
    assert_eq!(
        replace(&db.pool, &request).await?,
        LocationReplaceOutcome::Replaced
    );

    let (old_snapshot, old_orphaned): (Option<Uuid>, bool) = sqlx::query_as(sql!(
        "SELECT snapshot_id, orphaned_at IS NOT NULL
           FROM snapshot_storage_locations WHERE id = $1"
    ))
    .bind(request.old.0)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((old_snapshot, old_orphaned), (None, true));
    let (state, same_org): (String, bool) = sqlx::query_as(sql!(
        "SELECT sn.state, ssl.org_id IS NOT NULL AND ssl.org_id = sn.org_id
           FROM snapshots sn
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE ssl.id = $1 AND ssl.orphaned_at IS NULL"
    ))
    .bind(request.new.0)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((state.as_str(), same_org), ("ready", true));
    // A wake claims the restore lease, then selects its source as a retry.
    start_user_restore(&db.pool, request.sandbox_id).await?;
    assert_eq!(
        suspend_restore_storage_uri(
            &db.pool,
            request.sandbox_id,
            SuspendRestoreSnapshot::RestoreRetrySource
        )
        .await?,
        Some(request.new.1.clone())
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn refused_replacements_write_nothing() -> TestResult {
    use LocationReplaceOutcome::{Busy, Ineligible};
    type Setup = for<'a> fn(
        &'a PgPool,
        &'a mut LocationReplace,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TestResult> + 'a>,
    >;
    let not_newest = Ineligible("snapshot is not the newest ready full suspend snapshot");
    let location = Ineligible("live location is not the unencrypted old one");
    let cases: [(Setup, LocationReplaceOutcome); 11] = [
        (
            |_, r| {
                Box::pin(async move {
                    r.new.1 = r.old.1.replace("?region", "/cold?region");
                    Ok(())
                })
            },
            Ineligible("new route is not disjoint from the old one"),
        ),
        (
            |_, r| {
                Box::pin(async move {
                    r.new.1 = r.new.1.replace("test-bucket", "other-bucket");
                    Ok(())
                })
            },
            Ineligible("new route is not disjoint from the old one"),
        ),
        (
            |_, r| {
                Box::pin(async move {
                    r.old.0 = Uuid::now_v7();
                    Ok(())
                })
            },
            location,
        ),
        (
            |pool, r| {
                Box::pin(async move {
                    let mut conn = pool.acquire().await?;
                    pplx_space_snapshot_store::retention::claim(&mut *conn, r.snapshot_id).await?;
                    Ok(())
                })
            },
            not_newest,
        ),
        (
            |pool, r| {
                Box::pin(async move {
                    let legacy = SnapshotId::new();
                    insert_snapshot_as(pool, r.sandbox_id, legacy, "full", "ready", 60, None)
                        .await?;
                    (r.snapshot_id, r.old) =
                        (legacy, live_location(pool, legacy).await?.ok_or("none")?);
                    Ok(())
                })
            },
            not_newest,
        ),
        (
            // A newer failed or still-creating suspend blocks the wake's retry
            // selector from falling back to this snapshot.
            |pool, r| {
                Box::pin(async move {
                    let id = SnapshotId::new();
                    record_snapshot(
                        pool,
                        r.sandbox_id,
                        id,
                        SnapshotKind::Full,
                        SnapshotState::Failed,
                        None,
                    )
                    .await
                })
            },
            not_newest,
        ),
        (
            |pool, r| {
                Box::pin(async move {
                    let id = SnapshotId::new();
                    record_snapshot(
                        pool,
                        r.sandbox_id,
                        id,
                        SnapshotKind::Full,
                        SnapshotState::Creating,
                        None,
                    )
                    .await
                })
            },
            not_newest,
        ),
        (
            |pool, r| {
                Box::pin(
                    async move { insert_full_ready(pool, r.sandbox_id, SnapshotId::new()).await },
                )
            },
            not_newest,
        ),
        (
            // Placed again after the snapshot: a retry would not restore it.
            |pool, r| Box::pin(backdate_sandbox_clocks(pool, r.sandbox_id, None, Some(0))),
            not_newest,
        ),
        (
            |pool, r| Box::pin(start_user_restore(pool, r.sandbox_id)),
            Busy("sandbox is not suspended and idle"),
        ),
        (
            |pool, r| {
                Box::pin(async move {
                    let target_id = r.sandbox_id.to_string();
                    pplx_space_public_operation_store::operations::insert(
                        pool,
                        NewOperation {
                            operation_id: OperationId::from_uuid(Uuid::now_v7()),
                            org_id: OrgId::from_uuid(SEEDED_ORG_ID),
                            actor_user_id: None,
                            api_product: "native",
                            kind: OperationKind::ForkSandbox,
                            target_type: Some(&OperationTargetType::Sandbox),
                            target_id: Some(&target_id),
                            payload_json: "{}".parse()?,
                            gc_after_days: 7,
                            traceparent: None,
                        },
                    )
                    .await?;
                    Ok(())
                })
            },
            Busy("a fork reads the sandbox"),
        ),
    ];
    for (setup, expected) in cases {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let (mut request, _) = suspended_with_snapshot(&db.pool).await?;
        setup(&db.pool, &mut request).await?;
        let before = live_location(&db.pool, request.snapshot_id).await?;
        assert_eq!(replace(&db.pool, &request).await?, expected);
        assert_eq!(
            live_location(&db.pool, request.snapshot_id).await?,
            before,
            "{expected:?}"
        );
        let attached: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM snapshot_storage_locations WHERE id = $1)"
        ))
        .bind(request.new.0)
        .fetch_one(&db.pool)
        .await?;
        assert!(!attached, "{expected:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_late_backup_replay_cannot_restore_the_old_location() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (request, artifact) = suspended_with_snapshot(&db.pool).await?;
    assert_eq!(
        replace(&db.pool, &request).await?,
        LocationReplaceOutcome::Replaced
    );
    // The suspend's original registration, replayed with the old route.
    let replay = new_snapshot(
        request.sandbox_id,
        request.snapshot_id,
        SnapshotKind::Full,
        SnapshotState::Ready,
    )?
    .with_artifact(artifact);
    let mut tx = db.pool.begin().await?;
    let error = pplx_space_snapshot_store::insert(&mut *tx, &replay)
        .await
        .expect_err("a replay with the old route must conflict");
    assert!(
        matches!(
            error,
            pplx_space_snapshot_store::InsertSnapshotError::StorageLocationConflict { .. }
        ),
        "{error:?}"
    );
    tx.rollback().await?;
    assert_eq!(
        live_location(&db.pool, request.snapshot_id).await?,
        Some(request.new.clone())
    );
    Ok(())
}
