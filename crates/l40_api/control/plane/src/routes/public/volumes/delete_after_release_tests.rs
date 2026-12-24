//! The delete of a volume that waits for the row while a release ends the
//! use of the volume, on the Postgres store.

use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::PublicVolumeId;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use pplx_space_volume_store::{NewVolume, insert_volume};
use uuid::Uuid;

use super::{DeleteVolumeError, PostgresVolumeStore, VolumeStore};
use crate::test_support::{SandboxSeed, seed_sandbox};

/// Wait until the transaction `holder` blocks a lock request of another
/// session: that of the task `waiter`, the only other session of the test.
/// Each poll takes 10 ms. `Err` when the task ends first, and at the bound
/// of 30 s.
async fn seen_waiting<T>(
    holder: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    waiter: &tokio::task::JoinHandle<T>,
) -> Result<(), &'static str> {
    let blocked = sql!(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
              WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
         )
           FROM pg_sleep(0.01)"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if waiter.is_finished() {
            return Err("the delete finished without waiting for the row");
        }
        let waiting = sqlx::query_scalar::<_, bool>(blocked);
        match waiting.fetch_one(&mut **holder).await {
            Ok(true) => return Ok(()),
            Ok(false) if Instant::now() < deadline => {}
            Ok(false) => return Err("the delete was not seen waiting for the row"),
            Err(_) => return Err("the poll of the locks failed"),
        }
    }
}

/// The bind state and the sandbox of the `volumes` row of a volume, and the
/// number of its mount rows.
async fn row_of(
    pool: &sqlx::PgPool,
    id: PublicVolumeId,
) -> TestResult<(String, Option<Uuid>, i64)> {
    let row = sqlx::query_as(sql!(
        "SELECT v.bind_state, v.bound_sandbox_id,
                (SELECT COUNT(*) FROM volume_mounts m WHERE m.volume_id = v.id)
           FROM volumes v
          WHERE v.id = $1"
    ));
    Ok(row.bind(id.as_uuid()).fetch_one(pool).await?)
}

/// A delete answers by the volume as it is when the delete has the row. The
/// volume is an hour past its lifetime, attached to a sandbox and mounted
/// there: in use, it is not expired, and a read finds it. A release removes
/// the mount row and makes the row `available`, and commits while a delete
/// of the volume waits for the row. The volume is then free and past its
/// lifetime, so it is expired: a read finds no volume. The delete answers
/// `NotFound`, as the read does, and not `InUse`. It leaves the row for the
/// expiry pass, and a second delete answers the same. No production path
/// writes a bind state or a mount row yet, so the test does it in SQL.
#[tokio::test]
async fn a_delete_that_waits_while_a_release_makes_the_volume_expired_is_not_found() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = UserId::from_uuid(SEED_USER_ID);
    let sandbox = SandboxId::new();
    seed_sandbox(
        &db.pool,
        SandboxSeed::new(sandbox, user, org_id, SandboxLifecycle::Started),
    )
    .await?;
    let id = PublicVolumeId::new();
    let volume = NewVolume {
        id: id.as_uuid(),
        org_id,
        user_id: user,
        tenant_id: None,
        created_by: None,
        limit_mib: 1,
    };
    insert_volume(&db.pool, &volume).await?;
    let attached = sqlx::query(sql!(
        "UPDATE volumes
            SET created_at = now() - INTERVAL '721 hours',
                bind_state = 'attached', bound_sandbox_id = $2
          WHERE id = $1"
    ));
    let attached = attached.bind(id.as_uuid()).bind(sandbox.as_uuid());
    assert_eq!(attached.execute(&db.pool).await?.rows_affected(), 1);
    let mounted = sqlx::query(sql!(
        "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
         VALUES ($1, $2, $3, '/data', 'write', $4)"
    ));
    let mounted = mounted.bind(id.as_uuid()).bind(SEED_ORG_ID);
    let mounted = mounted.bind(sandbox.as_uuid()).bind(Uuid::now_v7());
    assert_eq!(mounted.execute(&db.pool).await?.rows_affected(), 1);
    let store = PostgresVolumeStore::new(Db::from(db.pool.clone()));
    let in_use = store.get_volume(org_id, id).await;
    assert!(matches!(in_use, Ok(Some(_))), "a volume in use is read");

    // The release has one of the pool's two connections and the delete the
    // other, so the polls run on the release's.
    let mut release = db.pool.begin().await?;
    let unmounted = sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = $1"))
        .bind(id.as_uuid())
        .execute(&mut *release)
        .await?;
    let freed = sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&mut *release)
    .await?;
    let waiting_store = PostgresVolumeStore::new(Db::from(db.pool.clone()));
    let delete = tokio::spawn(async move {
        waiting_store
            .delete_available_volume(org_id, id, user)
            .await
    });
    let seen = seen_waiting(&mut release, &delete).await;
    // The release ends before any assert, so a failure leaves no blocked delete.
    release.commit().await?;
    let late = delete.await.expect("delete task");
    assert_eq!(seen, Ok(()));
    assert_eq!((unmounted.rows_affected(), freed.rows_affected()), (1, 1));
    assert!(
        matches!(late, Err(DeleteVolumeError::NotFound)),
        "the answer of the delete that waited: {late:?}"
    );
    let after = store.get_volume(org_id, id).await;
    assert!(matches!(after, Ok(None)), "an expired volume is not read");
    let second = store.delete_available_volume(org_id, id, user).await;
    assert!(
        matches!(second, Err(DeleteVolumeError::NotFound)),
        "the answer of a second delete: {second:?}"
    );
    assert_eq!(
        row_of(&db.pool, id).await?,
        ("available".to_owned(), None, 0)
    );
    Ok(())
}
