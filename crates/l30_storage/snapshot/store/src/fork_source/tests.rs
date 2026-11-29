//! [`super::suspended_artifact`] against Postgres: the capture a fork copies
//! is the one the source's restore loads.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_postgres_pool::DbError;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::suspended_artifact;

/// The source's fork artifact, as `(snapshot, storage location)`.
struct Source<'a>(&'a PgPool);

impl Source<'_> {
    async fn suspended_source_artifact(
        &self,
        source_sandbox_id: SandboxId,
    ) -> Result<Option<(SnapshotId, Uuid)>, DbError> {
        Ok(suspended_artifact(self.0, source_sandbox_id)
            .await?
            .map(|artifact| (artifact.snapshot_id, artifact.storage_location_id)))
    }
}

/// A suspended source sandbox in its own org, pinned to `pinned` when given,
/// last placed `placement_minutes_ago` when given.
async fn insert_suspended_source(
    pool: &PgPool,
    pinned: Option<LocalArtifactId>,
    placement_minutes_ago: Option<i32>,
) -> (OrgId, SandboxId) {
    let org_id = OrgId::new();
    let user_id = UserId::new();
    let sandbox_id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, $2, $3)"
    ))
    .bind(org_id)
    .bind(format!("Fork source {org_id}"))
    .bind(format!("fork-source-{}", org_id.as_uuid().simple()))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($1, $2, 'unused', 'Fork source', $3, 'member')"
    ))
    .bind(user_id)
    .bind(format!("fork-source-{user_id}@example.com"))
    .bind(org_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, network_policy_generation,
             current_local_artifact_id, current_local_artifact_kind,
             current_local_artifact_origin, placement_changed_at
         ) VALUES ($1, $2, $3, 'suspended', 'unplaced', 1, $4,
                   CASE WHEN $4::UUID IS NOT NULL THEN 'full' END,
                   CASE WHEN $4::UUID IS NOT NULL THEN 'suspend' END,
                   NOW() - make_interval(mins => $5::INT))"
    ))
    .bind(sandbox_id)
    .bind(user_id)
    .bind(org_id)
    .bind(pinned)
    .bind(placement_minutes_ago)
    .execute(pool)
    .await
    .unwrap();
    (org_id, sandbox_id)
}

/// A full suspend backup of `artifact` with a storage location, registered
/// `minutes_ago`.
async fn insert_suspend_backup(
    pool: &PgPool,
    (org_id, sandbox_id): (OrgId, SandboxId),
    artifact: LocalArtifactId,
    state: &str,
    generation: Option<i64>,
    minutes_ago: i32,
) -> SnapshotId {
    let snapshot_id = SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, timestamp, artifact_kind, artifact_origin,
             local_artifact_id, generation, org_id
         ) VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), 'full',
                   'suspend', $5, $6, $7)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(state)
    .bind(minutes_ago)
    .bind(artifact)
    .bind(generation)
    .bind(org_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
         VALUES ($1, $2, 's3://fork-source/artifact')"
    ))
    .bind(Uuid::now_v7())
    .bind(snapshot_id)
    .execute(pool)
    .await
    .unwrap();
    snapshot_id
}

/// A pinned source forks from its pinned capture even when a failed capture
/// of a later execution outranks it, as its restore loads the pin: an
/// operator pins such a capture through the admin route. The newest ready
/// backup of the pin is the one forked, here a re-upload registered after
/// the failed capture.
#[tokio::test]
async fn a_pinned_source_forks_from_its_pin_whatever_outranks_it() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let pinned = LocalArtifactId::new();
    let source = insert_suspended_source(&db.pool, Some(pinned), None).await;
    insert_suspend_backup(&db.pool, source, pinned, "ready", Some(5), 30).await;
    insert_suspend_backup(
        &db.pool,
        source,
        LocalArtifactId::new(),
        "failed",
        Some(6),
        20,
    )
    .await;
    let reupload = insert_suspend_backup(&db.pool, source, pinned, "ready", Some(5), 10).await;

    let (snapshot_id, _) = Source(&db.pool)
        .suspended_source_artifact(source.1)
        .await
        .unwrap()
        .expect("a pinned source forks from its pin");
    assert_eq!(snapshot_id, reupload);
}

/// An unpinned source forks only from a capture first registered since its
/// last placement, as its restore requires. A re-upload registered after the
/// placement of a capture taken before it isn't fresh; a capture taken after
/// it is.
#[tokio::test]
async fn an_unpinned_source_forks_only_from_a_capture_since_its_placement() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let store = Source(&db.pool);
    let source = insert_suspended_source(&db.pool, None, Some(15)).await;
    let capture = LocalArtifactId::new();
    insert_suspend_backup(&db.pool, source, capture, "ready", Some(5), 30).await;
    insert_suspend_backup(&db.pool, source, capture, "ready", Some(5), 10).await;
    assert_eq!(
        store.suspended_source_artifact(source.1).await.unwrap(),
        None
    );

    let mut fresh_artifacts = [LocalArtifactId::new(), LocalArtifactId::new()];
    fresh_artifacts.sort_by_key(|id| id.as_uuid());
    let [low_fresh_artifact, high_fresh_artifact] = fresh_artifacts;
    let fresh =
        insert_suspend_backup(&db.pool, source, low_fresh_artifact, "ready", Some(6), 5).await;
    let (snapshot_id, _) = store
        .suspended_source_artifact(source.1)
        .await
        .unwrap()
        .expect("a capture since the placement is fresh");
    assert_eq!(snapshot_id, fresh);

    // A named snapshot registered after the suspend capture (without a
    // generation, as nodes emit named snapshots) doesn't hide or reorder the
    // unpinned fork source, and a tied suspend capture breaks ties on higher
    // local_artifact_id before (timestamp, id).
    let named_id = SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, timestamp, artifact_kind, artifact_origin,
             local_artifact_id, artifact_snapshot_name, org_id
         ) VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '1 minute', 'full',
                   'snapshot', $3, 'named-after-suspend', $4)"
    ))
    .bind(named_id)
    .bind(source.1)
    .bind(LocalArtifactId::new())
    .bind(source.0)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
         VALUES ($1, $2, 's3://fork-source/named')"
    ))
    .bind(Uuid::now_v7())
    .bind(named_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let (snapshot_id, _) = store
        .suspended_source_artifact(source.1)
        .await
        .unwrap()
        .expect("a later named snapshot does not hide the suspend capture");
    assert_eq!(snapshot_id, fresh);

    let tied_high =
        insert_suspend_backup(&db.pool, source, high_fresh_artifact, "ready", Some(6), 5).await;
    sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
          WHERE id = $2"
    ))
    .bind(fresh)
    .bind(tied_high)
    .execute(&db.pool)
    .await
    .unwrap();
    insert_suspend_backup(&db.pool, source, low_fresh_artifact, "ready", Some(6), 2).await;
    let (snapshot_id, _) = store
        .suspended_source_artifact(source.1)
        .await
        .unwrap()
        .expect("higher local_artifact_id wins a tied capture");
    assert_eq!(snapshot_id, tied_high);
}

/// An unpinned source forks from the capture its placement-fresh restore
/// loads. A later capture of the same execution whose upload failed doesn't
/// outrank it, so it doesn't hold the fork back, as it doesn't hold the
/// restore; a later execution's failed capture does, as it does there.
#[tokio::test]
async fn a_failed_later_capture_of_the_same_execution_doesnt_hold_the_fork() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let store = Source(&db.pool);
    // (the failed capture's generation, the ready capture forks)
    for (failed_generation, forks) in [(6_i64, true), (7, false)] {
        let source = insert_suspended_source(&db.pool, None, Some(15)).await;
        let ready = insert_suspend_backup(
            &db.pool,
            source,
            LocalArtifactId::new(),
            "ready",
            Some(6),
            10,
        )
        .await;
        insert_suspend_backup(
            &db.pool,
            source,
            LocalArtifactId::new(),
            "failed",
            Some(failed_generation),
            5,
        )
        .await;
        let picked = store
            .suspended_source_artifact(source.1)
            .await
            .unwrap()
            .map(|(snapshot_id, _)| snapshot_id);
        assert_eq!(
            picked,
            forks.then_some(ready),
            "failed generation {failed_generation}"
        );
    }
}

/// An unpinned source whose history is unordered has no fork source, as its
/// restore refuses it: a capture without a generation registered after one
/// with a generation may be the latest state or a re-upload of an older
/// capture. Once a pin names a capture, the source forks from it.
#[tokio::test]
async fn an_unpinned_source_with_an_unordered_history_has_no_fork_source() {
    let Some(db) = try_pg_test_db().await.unwrap() else {
        return;
    };
    let store = Source(&db.pool);
    let source = insert_suspended_source(&db.pool, None, None).await;
    let ranked = LocalArtifactId::new();
    insert_suspend_backup(&db.pool, source, ranked, "ready", Some(5), 30).await;
    let unranked =
        insert_suspend_backup(&db.pool, source, LocalArtifactId::new(), "ready", None, 10).await;
    assert_eq!(
        store.suspended_source_artifact(source.1).await.unwrap(),
        None
    );

    sqlx::query(sql!(
        "UPDATE sandboxes
         SET current_local_artifact_id = local_artifact_id,
             current_local_artifact_kind = 'full',
             current_local_artifact_origin = 'suspend'
         FROM snapshots
         WHERE sandboxes.id = $1 AND snapshots.id = $2"
    ))
    .bind(source.1)
    .bind(unranked)
    .execute(&db.pool)
    .await
    .unwrap();
    let (snapshot_id, _) = store
        .suspended_source_artifact(source.1)
        .await
        .unwrap()
        .expect("a pinned capture forks");
    assert_eq!(snapshot_id, unranked);
}
