use std::sync::{Arc, Mutex};

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_metrics_emit::test_capture::{
    CapturedCounter, CapturedValue, capture_counters_guard, capture_values_guard,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use pplx_space_volume_store::VOLUME_LIFETIME;
use uuid::Uuid;

use super::*;
use crate::tombstone_retention::{RetentionSink, TombstoneRetentionStore};

/// A volume age in hours: the store's lifetime plus `offset_hours`.
fn lifetime_hours_plus(offset_hours: i32) -> i32 {
    let lifetime_hours =
        i32::try_from(VOLUME_LIFETIME.as_secs() / 3600).expect("the lifetime in hours fits i32");
    lifetime_hours + offset_hours
}

/// A volume `id` of the seed organization's seed user, created `age_hours`
/// before the database's `now()`.
async fn insert_volume(pool: &sqlx::PgPool, id: Uuid, age_hours: i32) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO volumes (id, org_id, user_id, limit_mib, created_at)
         VALUES ($1, $2, $3, 1, now() - make_interval(hours => $4))"
    ))
    .bind(id)
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(age_hours)
    .execute(pool)
    .await?;
    Ok(())
}

/// [`insert_volume`] with a new id, which it returns.
async fn insert_volume_aged(pool: &sqlx::PgPool, age_hours: i32) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    insert_volume(pool, id, age_hours).await?;
    Ok(id)
}

/// The ids of every `volumes` row, sorted.
async fn volume_ids(pool: &sqlx::PgPool) -> TestResult<Vec<Uuid>> {
    Ok(
        sqlx::query_scalar(sql!("SELECT id FROM volumes ORDER BY id"))
            .fetch_all(pool)
            .await?,
    )
}

fn sorted(mut ids: Vec<Uuid>) -> Vec<Uuid> {
    ids.sort();
    ids
}

#[derive(Clone, Default)]
struct FakeSink {
    requests: Arc<Mutex<Vec<u32>>>,
    reports: Arc<Mutex<Vec<TickReport>>>,
}

impl FakeSink {
    fn push_report(&self, report: TickReport) {
        self.reports.lock().unwrap().push(report);
    }

    fn requests(&self) -> Vec<u32> {
        self.requests.lock().unwrap().clone()
    }
}

impl VolumeExpirySink for FakeSink {
    async fn prune_expired(&self, max_records: u32) -> Result<TickReport, DbError> {
        self.requests.lock().unwrap().push(max_records);
        Ok(self.reports.lock().unwrap().pop().unwrap_or_default())
    }
}

fn reconciler(sink: &FakeSink, max_records_per_tick: u32) -> Reconciler<FakeSink> {
    Reconciler::new(
        ReconcilerConfig {
            tick: Duration::from_secs(1),
            max_records_per_tick,
        },
        sink.clone(),
    )
}

/// The gauge of expired rows not yet deleted, as the capture records it.
fn pending_rows(value: f64) -> CapturedValue {
    CapturedValue {
        name: "volume.expiry.pending_rows".to_string(),
        value,
        tags: vec!["kind:volume".to_string()],
    }
}

#[tokio::test]
async fn tick_passes_the_row_maximum_and_returns_the_report() {
    let sink = FakeSink::default();
    let pruned = TickReport {
        volumes_deleted: 2,
        expired_volumes_pending: 5,
    };
    sink.push_report(pruned);

    let report = reconciler(&sink, 17).tick().await.expect("tick succeeds");

    assert_eq!(sink.requests(), vec![17]);
    assert_eq!(report, pruned);
}

#[test]
fn config_defaults_to_the_built_in_tick_and_row_maximum() {
    let config = ReconcilerConfig::from_env();

    assert_eq!(config.tick, Duration::from_secs(300));
    assert_eq!(config.max_records_per_tick, 1_000);
}

#[tokio::test(flavor = "current_thread")]
async fn tick_reports_metrics_with_the_volume_kind() {
    let sink = FakeSink::default();
    sink.push_report(TickReport {
        volumes_deleted: 3,
        expired_volumes_pending: 2,
    });
    let reconciler = reconciler(&sink, 10);

    let counters = capture_counters_guard();
    let values = capture_values_guard();
    reconciler.tick().await.expect("tick succeeds");
    let counters = counters.finish();
    let values = values.finish();

    assert_eq!(
        counters,
        [CapturedCounter {
            name: "volume.expiry.deleted".to_string(),
            value: 3,
            tags: vec!["kind:volume".to_string()],
        }]
    );
    assert_eq!(values, [pending_rows(2.0)]);

    // The sink has no report left, so this tick deletes nothing: the gauge
    // is still reported, as zero, and the counter is not.
    let counters = capture_counters_guard();
    let values = capture_values_guard();
    reconciler.tick().await.expect("tick succeeds");
    let counters = counters.finish();
    let values = values.finish();

    assert!(counters.is_empty(), "{counters:?}");
    assert_eq!(values, [pending_rows(0.0)]);
}

#[tokio::test(flavor = "current_thread")]
async fn store_deletes_expired_rows_only() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for age_hours in [lifetime_hours_plus(24), lifetime_hours_plus(1)] {
        insert_volume_aged(&db.pool, age_hours).await?;
    }
    let almost_expired = insert_volume_aged(&db.pool, lifetime_hours_plus(-1)).await?;
    let new = insert_volume_aged(&db.pool, 0).await?;

    let report = VolumeExpiryStore::new(db.pool.clone())
        .prune_expired(100)
        .await?;

    assert_eq!(
        report,
        TickReport {
            volumes_deleted: 2,
            expired_volumes_pending: 0,
        }
    );
    assert_eq!(
        volume_ids(&db.pool).await?,
        sorted(vec![almost_expired, new])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn store_deletes_oldest_first() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // The older an expired row, the later it is inserted and the greater its
    // id, so neither the insert order nor the id order deletes `oldest`
    // first: only the order by `created_at` does.
    let [new, youngest, middle, oldest] = [1, 2, 3, 4].map(Uuid::from_u128);
    insert_volume(&db.pool, new, 0).await?;
    insert_volume(&db.pool, youngest, lifetime_hours_plus(1)).await?;
    insert_volume(&db.pool, middle, lifetime_hours_plus(2)).await?;
    insert_volume(&db.pool, oldest, lifetime_hours_plus(3)).await?;
    let store = VolumeExpiryStore::new(db.pool.clone());

    let first = store.prune_expired(1).await?;

    assert_eq!(
        first,
        TickReport {
            volumes_deleted: 1,
            expired_volumes_pending: 2,
        }
    );
    assert_eq!(volume_ids(&db.pool).await?, vec![new, youngest, middle]);

    let second = store.prune_expired(1).await?;

    assert_eq!(
        second,
        TickReport {
            volumes_deleted: 1,
            expired_volumes_pending: 1,
        }
    );
    assert_eq!(volume_ids(&db.pool).await?, vec![new, youngest]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn store_deletes_nothing_when_nothing_is_expired() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let store = VolumeExpiryStore::new(db.pool.clone());

    // An empty table, which is every release's until one creates volumes.
    assert_eq!(store.prune_expired(100).await?, TickReport::default());

    let almost_expired = insert_volume_aged(&db.pool, lifetime_hours_plus(-1)).await?;
    let new = insert_volume_aged(&db.pool, 0).await?;

    assert_eq!(store.prune_expired(100).await?, TickReport::default());
    assert_eq!(
        volume_ids(&db.pool).await?,
        sorted(vec![almost_expired, new])
    );
    Ok(())
}

/// The tombstone-retention loop's retention is not the volume lifetime. With
/// it far below and far above the lifetime, the volume pass deletes the same
/// rows.
#[tokio::test(flavor = "current_thread")]
async fn tombstone_retention_does_not_change_the_volume_pass() -> TestResult {
    const HUNDRED_YEARS: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);
    for tombstone_retention in [Duration::from_secs(1), HUNDRED_YEARS] {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let expired = insert_volume_aged(&db.pool, lifetime_hours_plus(1)).await?;
        let almost_expired = insert_volume_aged(&db.pool, lifetime_hours_plus(-1)).await?;

        TombstoneRetentionStore::new(db.pool.clone())
            .prune_tombstones(tombstone_retention, 100)
            .await?;
        assert_eq!(
            volume_ids(&db.pool).await?,
            sorted(vec![expired, almost_expired]),
            "the tombstone pass deletes no volume ({tombstone_retention:?})"
        );
        let report = VolumeExpiryStore::new(db.pool.clone())
            .prune_expired(100)
            .await?;

        assert_eq!(
            report,
            TickReport {
                volumes_deleted: 1,
                expired_volumes_pending: 0,
            },
            "{tombstone_retention:?}"
        );
        assert_eq!(
            volume_ids(&db.pool).await?,
            vec![almost_expired],
            "{tombstone_retention:?}"
        );
    }
    Ok(())
}
