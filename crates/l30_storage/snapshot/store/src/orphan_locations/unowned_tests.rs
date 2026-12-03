use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    canonical_route_key, delete_if_orphan, expire_abandoned_staged_locations,
    has_staged_unowned_location, lock_snapshot_stage, lock_storage_route, orphan_pending,
    orphan_staged_or_unowned_location, orphan_staged_unowned_location, orphan_unowned_location,
    page, refresh_staged_unowned_location, stage_unowned_location,
};
use crate::{InsertOutcome, InsertSnapshotError as InsertErr};

async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, 1)"
    ))
    .bind(sandbox_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

/// A ready snapshot of `(artifact_id, kind)` with one storage location and
/// one artifact digest.
async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    kind: &str,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let origin = if kind == "full" { "suspend" } else { "stop" };
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, $3, 'ready', NOW(), $4, $3, $5, $6::UUID)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(kind)
    .bind(artifact_id)
    .bind(origin)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(snapshot_id)
    .bind(uri_of(sandbox_id, snapshot_id))
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

/// The location URI [`insert_snapshot`] gives a snapshot.
fn uri_of(sandbox_id: SandboxId, snapshot_id: SnapshotId) -> String {
    format!("s3://test-bucket/{sandbox_id}/{snapshot_id}?region=us-east-1")
}

/// Every orphaned location's URI, sorted. Exact URIs, not a count or a
/// prefix match: the sweeper deletes exactly what these name.
async fn orphaned_uris(pool: &PgPool) -> TestResult<Vec<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT storage_connection_string
           FROM snapshot_storage_locations
          WHERE snapshot_id IS NULL
            AND orphaned_at IS NOT NULL
          ORDER BY storage_connection_string"
    ))
    .fetch_all(pool)
    .await?)
}

/// The URI of the location still attached to `snapshot_id`, if any.
async fn attached_uri(pool: &PgPool, snapshot_id: SnapshotId) -> TestResult<Option<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT storage_connection_string
           FROM snapshot_storage_locations
          WHERE snapshot_id = $1
            AND orphaned_at IS NULL"
    ))
    .bind(snapshot_id)
    .fetch_optional(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn an_unowned_prefix_goes_to_the_sweeper_and_an_owned_one_doesnt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = insert_sandbox(&db.pool).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let unowned = SnapshotId::new();
    let uri = ExactStorageUri::parse(&uri_of(sandbox_id, unowned))?;

    assert!(orphan_unowned_location(&db.pool, unowned, &uri, org_id).await?);
    let alt_raw = format!("s3://alt-bucket/{sandbox_id}/{unowned}?region=us-east-1");
    assert!(orphan_unowned_location(&db.pool, unowned, &parse_uri(&alt_raw)?, org_id).await?);
    let mut unowned_only = vec![alt_raw, uri_of(sandbox_id, unowned)];
    unowned_only.sort();
    assert_eq!(orphaned_uris(&db.pool).await?, unowned_only);

    let owned_art = LocalArtifactId::new();
    let owned = insert_snapshot(&db.pool, sandbox_id, owned_art, "disk").await?;
    let uri = ExactStorageUri::parse(&uri_of(sandbox_id, owned))?;
    assert!(!orphan_unowned_location(&db.pool, owned, &uri, org_id).await?);
    assert_eq!(orphaned_uris(&db.pool).await?, unowned_only);
    assert_eq!(
        attached_uri(&db.pool, owned).await?,
        Some(uri_of(sandbox_id, owned))
    );

    let seed_q = sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id) VALUES ($1, NULL, $2, $3)"
    );
    sqlx::query(seed_q)
        .bind(owned.as_uuid())
        .bind(uri.as_wire())
        .bind(org_id)
        .execute(&db.pool)
        .await?;
    let art = crate::SnapshotArtifact::new(
        Some(owned_art),
        ArtifactKind::Disk,
        ArtifactOrigin::Stop,
        None,
    )?;
    let dup = disk_snap(owned, sandbox_id, uri).with_artifact(art);
    assert_eq!(
        insert_tx(&db.pool, &dup).await?,
        InsertOutcome::AlreadyRegistered
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_prefix_is_pending_only_while_its_orphan_row_exists() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = insert_sandbox(&db.pool).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let orphaned = SnapshotId::new();
    let uri = ExactStorageUri::parse(&uri_of(sandbox_id, orphaned))?;
    assert!(!orphan_pending(&db.pool, &uri).await?);

    assert!(orphan_unowned_location(&db.pool, orphaned, &uri, org_id).await?);
    assert!(orphan_pending(&db.pool, &uri).await?);

    // A location still attached to a snapshot isn't the sweeper's.
    let owned = insert_snapshot(&db.pool, sandbox_id, LocalArtifactId::new(), "disk").await?;
    let owned_uri = ExactStorageUri::parse(&uri_of(sandbox_id, owned))?;
    assert!(!orphan_pending(&db.pool, &owned_uri).await?);

    // The sweeper removes the row once it has deleted the bytes.
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations
          WHERE snapshot_id IS NULL AND storage_connection_string = $1"
    ))
    .bind(uri.as_wire())
    .execute(&db.pool)
    .await?;
    assert!(!orphan_pending(&db.pool, &uri).await?);
    Ok(())
}

async fn unattached(pool: &PgPool, id: SnapshotId) -> TestResult<bool> {
    Ok(crate::get(pool, id).await?.is_none() && attached_uri(pool, id).await?.is_none())
}

fn parse_uri(raw: impl AsRef<str>) -> TestResult<ExactStorageUri> {
    Ok(ExactStorageUri::parse(raw.as_ref())?)
}

fn disk_snap(id: SnapshotId, sbx: SandboxId, uri: ExactStorageUri) -> crate::NewSnapshot {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    crate::NewSnapshot::new(id, sbx, SnapshotKind::Disk, SnapshotState::Ready, org, uri)
}

async fn stage<'e, E: super::OrphanLocationExecutor<'e>>(
    ex: E,
    id: SnapshotId,
    uri: &ExactStorageUri,
) -> TestResult<Option<crate::StagedLocation>> {
    Ok(stage_unowned_location(ex, id, uri, OrgId::from_uuid(SEED_ORG_ID)).await?)
}

async fn insert_tx(pool: &PgPool, snap: &crate::NewSnapshot) -> Result<InsertOutcome, InsertErr> {
    let mut tx = pool
        .begin()
        .await
        .map_err(pplx_space_postgres_pool::DbError::from)?;
    let out = crate::insert(&mut *tx, snap).await.map(|(_, o)| o);
    tx.commit()
        .await
        .map_err(pplx_space_postgres_pool::DbError::from)?;
    out
}

#[tokio::test(flavor = "current_thread")]
async fn staging_archives_displaced_uri_scopes_expiry_to_bucket_and_blocks_insert() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, org_id) = (&db.pool, OrgId::from_uuid(SEED_ORG_ID));
    let (sbx, restaged) = (insert_sandbox(p).await?, SnapshotId::new());
    let b = format!("s3://test-bucket/{sbx}/{restaged}");
    let (ea, eb) = (
        "https://s3-old.example.test?m=a",
        "https://s3-new.example.test?m=b",
    );
    let mk = |q: String| parse_uri(format!("{b}?{q}"));
    let uri_a = mk(format!("region=us-east-1&endpoint={ea}&path_style=false"))?;
    let uri_a2 = mk(format!("path_style=false&endpoint={ea}&region=us-east-1"))?;
    let uri_b1 = mk(format!("region=us-east-1&endpoint={eb}&path_style=false"))?;
    let uri_b = mk(format!("path_style=false&endpoint={eb}&region=us-east-1"))?;
    assert!(stage(p, restaged, &uri_a).await?.is_some());
    assert!(stage(p, restaged, &uri_b1).await?.is_some());
    assert!(stage(p, restaged, &uri_a2).await?.is_none());
    let stage_rb = stage(p, restaged, &uri_b).await?.unwrap();
    assert_eq!(orphaned_uris(p).await?, vec![uri_a.as_wire()]);

    let nested = SnapshotId::new();
    let parent_u = parse_uri(format!(
        "s3://org-custom-bucket/{sbx}/copies/{nested}?region=us-east-1"
    ))?;
    let child_u = parse_uri(format!(
        "s3://org-custom-bucket/{sbx}/copies/{nested}/retry/{nested}?region=us-east-1"
    ))?;
    let anc_u = parse_uri(format!(
        "s3://org-custom-bucket/{sbx}/copies?region=us-east-1"
    ))?;
    let alt_u = parse_uri(format!(
        "s3://org-custom-bucket/{sbx}/other/{nested}?region=us-east-1"
    ))?;
    assert!(stage(p, nested, &parent_u).await?.is_some());
    assert!(stage(p, nested, &child_u).await?.is_none());
    assert_eq!(orphaned_uris(p).await?, vec![uri_a.as_wire()]);
    let tok_alt = stage(p, nested, &alt_u).await?.unwrap();
    assert!(stage(p, nested, &child_u).await?.is_none());
    assert!(stage(p, nested, &anc_u).await?.is_none());
    for r in page(p, None, 100, None).await? {
        if r.storage_connection_string == parent_u.as_wire() {
            assert!(delete_if_orphan(p, r.id).await?);
        }
    }
    assert!(orphan_staged_unowned_location(p, nested, tok_alt).await?);
    assert!(delete_if_orphan(p, nested.as_uuid()).await?);
    let tok_child = stage(p, nested, &child_u).await?.unwrap();
    assert!(stage(p, nested, &parent_u).await?.is_none());
    assert_eq!(orphaned_uris(p).await?, vec![uri_a.as_wire()]);
    assert!(orphan_staged_unowned_location(p, nested, tok_child).await?);
    assert!(delete_if_orphan(p, nested.as_uuid()).await?);

    let custom = SnapshotId::new();
    let cb = format!("s3://org-custom-bucket/{sbx}/{custom}");
    let c_old = parse_uri(format!("{cb}-old?region=us-east-1"))?;
    let c_pri = parse_uri(format!("{cb}-pri?region=us-east-1"))?;
    let c_pri_ps = parse_uri(format!("{cb}-pri?region=us-east-1&path_style=true"))?;
    let c_uri = parse_uri(format!("{cb}?region=us-east-1"))?;
    let c_ps = parse_uri(format!("{cb}?region=us-east-1&path_style=true"))?;
    let uri_b_ps = parse_uri(format!("{b}?region=us-east-1&endpoint={eb}"))?;
    assert_eq!(canonical_route_key(&c_uri), canonical_route_key(&c_ps));
    assert_ne!(canonical_route_key(&uri_b), canonical_route_key(&uri_b_ps));
    assert!(stage(p, custom, &c_old).await?.is_some());
    let stale_c = stage(p, custom, &c_uri).await?.unwrap();
    let mid_c = stage(p, custom, &c_ps).await?.unwrap();
    assert!(!orphan_unowned_location(p, custom, &c_old, org_id).await?);
    assert!(!orphan_unowned_location(p, custom, &c_uri, org_id).await?);
    assert!(!orphan_staged_or_unowned_location(p, custom, &c_uri, org_id, stale_c).await?);
    assert!(!orphan_staged_unowned_location(p, custom, stale_c).await?);
    assert!(orphan_staged_or_unowned_location(p, custom, &c_uri, org_id, mid_c).await?);
    assert!(delete_if_orphan(p, custom.as_uuid()).await?);
    assert!(stage(p, custom, &c_ps).await?.is_some());
    assert!(orphan_unowned_location(p, custom, &c_pri, org_id).await?);
    assert!(orphan_pending(p, &c_pri_ps).await? && has_staged_unowned_location(p, custom).await?);
    assert!(!orphan_pending(p, &c_uri).await? && !orphan_pending(p, &c_ps).await?);

    let (other, unstaged) = (SnapshotId::new(), SnapshotId::new());
    let bad_e = insert_tx(p, &disk_snap(other, sbx, c_uri.clone())).await;
    assert!(
        matches!(bad_e, Err(InsertErr::StorageLocationConflict { snapshot_id: s }) if s == other)
    );
    assert!(unattached(p, other).await?);

    let free_u = parse_uri(format!(
        "s3://org-custom-bucket/{sbx}/{unstaged}?region=us-east-1"
    ))?;
    let free_s = disk_snap(unstaged, sbx, free_u.clone());
    let mut rr_tx = p.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        .execute(&mut *rr_tx)
        .await?;
    let rr_res = crate::insert(&mut *rr_tx, &free_s).await;
    assert!(matches!(rr_res, Err(InsertErr::Database(_))));
    rr_tx.rollback().await?;
    assert_eq!(insert_tx(p, &free_s).await?, InsertOutcome::Created);
    assert_eq!(
        attached_uri(p, unstaged).await?,
        Some(free_u.as_wire().into())
    );

    let ep_only = SnapshotId::new();
    let ep_only_u = parse_uri(format!(
        "s3://test-bucket/{sbx}/shared-copy?region=us-east-1&endpoint=https://s3.example.test/{ep_only}?m=a"
    ))?;
    assert!(stage(p, ep_only, &ep_only_u).await?.is_some());
    let age_q = sql!(
        "UPDATE snapshot_storage_locations SET created_at = NOW() - INTERVAL '2 hours' WHERE id = ANY($1)"
    );
    sqlx::query(age_q)
        .bind(vec![
            restaged.as_uuid(),
            custom.as_uuid(),
            ep_only.as_uuid(),
        ])
        .execute(p)
        .await?;
    assert_eq!(
        expire_abandoned_staged_locations(p, Duration::from_secs(3600), "test-bucket").await?,
        1
    );
    assert!(
        has_staged_unowned_location(p, ep_only).await? && !orphan_pending(p, &ep_only_u).await?
    );
    assert!(!orphan_pending(p, &c_uri).await? && orphan_pending(p, &uri_b).await?);
    let stage_c = stage(p, custom, &c_ps).await?.unwrap();
    let stale_s = disk_snap(custom, sbx, c_uri.clone()).with_staged_location(stale_c);
    let stale_e = insert_tx(p, &stale_s).await;
    assert!(matches!(stale_e, Err(InsertErr::LocationOrphaned { snapshot_id: s }) if s == custom));

    let mut adopt_tx = p.begin().await?;
    let adopt_snap = disk_snap(custom, sbx, c_uri.clone()).with_staged_location(stage_c);
    let (persisted, out) = crate::insert(&mut *adopt_tx, &adopt_snap).await?;
    adopt_tx.commit().await?;
    assert_eq!(out, InsertOutcome::Created);
    assert_eq!(
        persisted.storage_location().map(|l| l.id()),
        Some(custom.as_uuid())
    );
    assert!(!has_staged_unowned_location(p, custom).await?);
    assert_eq!(attached_uri(p, custom).await?, Some(c_uri.as_wire().into()));

    let rejected = disk_snap(restaged, sbx, uri_b.clone()).with_staged_location(stage_rb);
    for swept in [false, true] {
        if swept {
            assert!(
                delete_if_orphan(p, restaged.as_uuid()).await?
                    && !orphan_pending(p, &uri_b).await?
            );
        }
        let e = insert_tx(p, &rejected).await;
        assert!(matches!(e, Err(InsertErr::LocationOrphaned { snapshot_id: s }) if s == restaged));
        assert!(unattached(p, restaged).await?);
    }
    let stage_rb2 = stage(p, restaged, &uri_b).await?.unwrap();
    assert!(
        refresh_staged_unowned_location(p, restaged, stage_rb)
            .await?
            .is_none()
    );
    let stage_rb2 = refresh_staged_unowned_location(p, restaged, stage_rb2)
        .await?
        .unwrap();
    let e = insert_tx(p, &rejected).await;
    assert!(matches!(e, Err(InsertErr::LocationOrphaned { snapshot_id: s }) if s == restaged));
    assert!(has_staged_unowned_location(p, restaged).await? && unattached(p, restaged).await?);
    let fresh = disk_snap(restaged, sbx, uri_b.clone()).with_staged_location(stage_rb2);
    assert_eq!(insert_tx(p, &fresh).await?, InsertOutcome::Created);
    assert_eq!(
        insert_tx(p, &fresh).await?,
        InsertOutcome::AlreadyRegistered
    );
    assert_eq!(
        insert_tx(p, &disk_snap(restaged, sbx, uri_b.clone())).await?,
        InsertOutcome::AlreadyRegistered
    );
    let replay_stale = insert_tx(p, &rejected).await;
    assert!(
        matches!(replay_stale, Err(InsertErr::LocationOrphaned { snapshot_id: s }) if s == restaged)
    );
    Ok(())
}

async fn wait_for_blocked_lock(tx: &mut sqlx::PgConnection) -> TestResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
    );
    while !sqlx::query_scalar::<_, bool>(q).fetch_one(&mut *tx).await? {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

#[tokio::test]
async fn route_lock_serializes_stage_adoption_and_failed_copy_cleanup() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let (p, org_id) = (&db.pool, OrgId::from_uuid(SEED_ORG_ID));
    let sbx = insert_sandbox(p).await?;

    let (staged_1, stale_1) = (SnapshotId::new(), SnapshotId::new());
    let uri_1 = parse_uri(uri_of(sbx, staged_1))?;
    let mut tx_stage = p.begin().await?;
    let tok_1a = stage(&mut tx_stage, staged_1, &uri_1).await?.unwrap();
    let (pool, u1) = (p.clone(), uri_1.clone());
    let cleanup =
        tokio::spawn(async move { orphan_unowned_location(&pool, stale_1, &u1, org_id).await });
    wait_for_blocked_lock(&mut tx_stage).await?;
    tx_stage.commit().await?;
    assert!(!cleanup.await?? && has_staged_unowned_location(p, staged_1).await?);
    let tok_1b = stage(p, staged_1, &uri_1).await?.unwrap();
    assert!(!orphan_staged_unowned_location(p, staged_1, tok_1a).await?);
    assert!(!orphan_pending(p, &uri_1).await?);
    assert!(orphan_staged_unowned_location(p, staged_1, tok_1b).await?);

    let orphan_2 = SnapshotId::new();
    let uri_2 = parse_uri(uri_of(sbx, orphan_2))?;
    let mut tx_orphan = p.begin().await?;
    assert!(orphan_unowned_location(&mut tx_orphan, orphan_2, &uri_2, org_id).await?);
    let (pool, u2) = (p.clone(), uri_2.clone());
    let stager = tokio::spawn(async move { stage(&pool, orphan_2, &u2).await });
    wait_for_blocked_lock(&mut tx_orphan).await?;
    tx_orphan.commit().await?;
    assert!(stager.await??.is_none() && !has_staged_unowned_location(p, orphan_2).await?);
    assert!(orphan_pending(p, &uri_2).await?);

    let adopted = SnapshotId::new();
    let uri_3 = parse_uri(uri_of(sbx, adopted))?;
    let stage_3 = stage(p, adopted, &uri_3).await?.unwrap();
    let mut tx_adopt = p.begin().await?;
    let new_snap = disk_snap(adopted, sbx, uri_3.clone()).with_staged_location(stage_3);
    let (_, out_3) = crate::insert(&mut *tx_adopt, &new_snap).await?;
    assert_eq!(out_3, InsertOutcome::Created);
    let (pool, u3, fresh_late) = (p.clone(), uri_3.clone(), SnapshotId::new());
    let late =
        tokio::spawn(async move { orphan_unowned_location(&pool, fresh_late, &u3, org_id).await });
    wait_for_blocked_lock(&mut tx_adopt).await?;
    tx_adopt.commit().await?;
    assert!(!late.await?? && !orphan_pending(p, &uri_3).await?);
    let rows = page(p, None, 100, None).await?;
    assert!(
        rows.iter()
            .all(|r| r.storage_connection_string != uri_3.as_wire())
    );

    let (exp_stage, other_b, other_c) = (SnapshotId::new(), SnapshotId::new(), SnapshotId::new());
    let uri_4 = parse_uri(uri_of(sbx, exp_stage))?;
    assert!(stage(p, exp_stage, &uri_4).await?.is_some());
    let age_1 = sql!(
        "UPDATE snapshot_storage_locations SET created_at = NOW() - INTERVAL '2 hours' WHERE id = $1"
    );
    sqlx::query(age_1)
        .bind(exp_stage.as_uuid())
        .execute(p)
        .await?;
    let mut tx_b = p.begin().await?;
    lock_snapshot_stage(&mut *tx_b, other_b).await?;
    lock_storage_route(&mut *tx_b, &uri_4).await?;
    assert!(!orphan_pending(&mut *tx_b, &uri_4).await?);
    let (pool, h1) = (p.clone(), Duration::from_secs(3600));
    let exp =
        tokio::spawn(
            async move { expire_abandoned_staged_locations(&pool, h1, "test-bucket").await },
        );
    wait_for_blocked_lock(&mut tx_b).await?;
    let b_res = crate::insert(&mut *tx_b, &disk_snap(other_b, sbx, uri_4.clone())).await;
    let is_loc_err = |r: Result<InsertOutcome, InsertErr>, id| matches!(r, Err(InsertErr::StorageLocationConflict { snapshot_id }) if snapshot_id == id);
    assert!(is_loc_err(b_res.map(|(_, o)| o), other_b));
    tx_b.commit().await?;
    assert_eq!(exp.await??, 1);
    assert!(orphan_pending(p, &uri_4).await? && unattached(p, other_b).await?);
    let c_res = insert_tx(p, &disk_snap(other_c, sbx, uri_4)).await;
    assert!(matches!(c_res, Err(InsertErr::LocationOrphaned { snapshot_id: s }) if s == other_c));

    let id5 = SnapshotId::new();
    let uri_x = parse_uri(format!("s3://test-bucket/{sbx}/{id5}-x?region=us-east-1"))?;
    let uri_y = parse_uri(format!("s3://test-bucket/{sbx}/{id5}-y?region=us-east-1"))?;
    let mut tx_s = p.begin().await?;
    assert!(stage(&mut tx_s, id5, &uri_x).await?.is_some());
    let pool = p.clone();
    let ins_y = tokio::spawn(async move { insert_tx(&pool, &disk_snap(id5, sbx, uri_y)).await });
    wait_for_blocked_lock(&mut tx_s).await?;
    tx_s.commit().await?;
    assert!(is_loc_err(ins_y.await?, id5));
    assert!(has_staged_unowned_location(p, id5).await? && unattached(p, id5).await?);

    let (par_6, chd_6) = (SnapshotId::new(), SnapshotId::new());
    let par_u6 = parse_uri(format!(
        "s3://test-bucket/{sbx}/copies/{par_6}?region=us-east-1"
    ))?;
    let chd_u6 = parse_uri(format!(
        "s3://test-bucket/{sbx}/copies/{par_6}/retry/{chd_6}?region=us-east-1"
    ))?;
    let mut tx_par = p.begin().await?;
    assert!(orphan_unowned_location(&mut tx_par, par_6, &par_u6, org_id).await?);
    let (pool, cu6) = (p.clone(), chd_u6.clone());
    let chd_stage = tokio::spawn(async move { stage(&pool, chd_6, &cu6).await });
    wait_for_blocked_lock(&mut tx_par).await?;
    tx_par.commit().await?;
    assert!(chd_stage.await??.is_none() && !has_staged_unowned_location(p, chd_6).await?);
    assert!(orphan_pending(p, &chd_u6).await?);

    let (par_7, chd_7) = (SnapshotId::new(), SnapshotId::new());
    let par_u7 = parse_uri(format!(
        "s3://test-bucket/{sbx}/copies/{par_7}?region=us-east-1"
    ))?;
    let chd_u7 = parse_uri(format!(
        "s3://test-bucket/{sbx}/copies/{par_7}/retry/{chd_7}?region=us-east-1"
    ))?;
    let mut tx_chd = p.begin().await?;
    assert!(stage(&mut tx_chd, chd_7, &chd_u7).await?.is_some());
    let (pool, pu7) = (p.clone(), par_u7.clone());
    let par_orp =
        tokio::spawn(async move { orphan_unowned_location(&pool, par_7, &pu7, org_id).await });
    wait_for_blocked_lock(&mut tx_chd).await?;
    tx_chd.commit().await?;
    assert!(!par_orp.await?? && !orphan_pending(p, &par_u7).await?);
    assert!(has_staged_unowned_location(p, chd_7).await?);
    Ok(())
}
