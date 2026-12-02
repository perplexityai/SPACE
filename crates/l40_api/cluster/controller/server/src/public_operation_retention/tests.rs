use std::sync::{Arc, Mutex};

use super::*;

#[tokio::test]
async fn archive_sweep_requires_flag_and_dispatcher_headroom() -> pplx_space_test_env::TestResult {
    use pplx_space_artifact_model::snapshot_attempt_key_prefix;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
    use pplx_space_sandbox_fixtures::{DbTime, SandboxSeed, seed_sandbox};
    use pplx_space_sandbox_model::SandboxLifecycle;
    use pplx_space_sql_locator::sql;
    use serde_json::json;

    let db = pg_test_db().await?;
    let sandbox = seed_sandbox(
        &db.pool,
        SandboxSeed {
            lifecycle: SandboxLifecycle::Suspended.into(),
            lifecycle_changed_at: DbTime::Ago(Duration::from_secs(40 * 86400)),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let snapshot = uuid::Uuid::now_v7();
    let key = snapshot_attempt_key_prefix("tenant", &sandbox.to_string(), &snapshot.to_string());
    sqlx::query(sql!(
        "WITH org AS (
             UPDATE organizations SET snapshot_base_object_storage_uri = 's3://example-snapshots/tenant?region=us-east-1'
              WHERE id = $3 RETURNING id
         ), snapshot AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, org_id, local_artifact_id, artifact_kind, artifact_origin)
             SELECT $1, $2, 'full', 'ready', id, $1, 'full', 'suspend' FROM org RETURNING id, org_id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, $4, org_id FROM snapshot"
    )).bind(snapshot).bind(sandbox).bind(SEED_ORG_ID)
        .bind(format!("s3://example-snapshots/{key}?region=us-east-1")).execute(&db.pool).await?;

    let dispatcher = crate::public_operation_dispatcher::ReconcilerConfig::default();
    let capacity = dispatcher
        .archive_admission_capacity()
        .ok_or("default dispatcher capacity missing")?;
    let mut sweep = ArchiveSweep {
        pool: CredentialsPool::shared(db.pool.clone()),
        flags: FeatureFlagClient::disabled(),
        bucket: "example-snapshots".into(),
        managed_by: "space",
        capacity,
    };
    let tick = Some("test-cluster");
    assert!(sweep.tick(tick).await?.is_none());
    for assignment in [
        json!({}),
        json!({"enabled": true, "idle_days": "30"}),
        json!({"enabled": true, "idle_days": 45}),
        json!({"enabled": true, "global_active": capacity.0}),
        json!({"enabled": true, "per_org_active": capacity.1.get()}),
    ] {
        sweep.flags = FeatureFlagClient::fixed_json([(ARCHIVE_SWEEP_CONFIG.key(), assignment)]);
        assert!(sweep.tick(tick).await?.is_none());
    }
    let unbounded = crate::public_operation_dispatcher::ReconcilerConfig {
        org_slot_limit: None,
        ..dispatcher.clone()
    };
    assert!(unbounded.archive_admission_capacity().is_none());
    let unkeyed = crate::public_operation_dispatcher::ReconcilerConfig {
        keyed_claim_enabled: false,
        ..dispatcher
    };
    assert!(unkeyed.archive_admission_capacity().is_none());
    sweep.flags =
        FeatureFlagClient::fixed_json([(ARCHIVE_SWEEP_CONFIG.key(), json!({"enabled": true}))]);
    assert!(
        sweep.tick(tick).await?.is_some(),
        "the same fixture admits with safe defaults"
    );
    Ok(())
}

#[derive(Clone, Default)]
struct FakeSink {
    requests: Arc<Mutex<Vec<PublicOperationGcRequest>>>,
    reports: Arc<Mutex<Vec<PublicOperationGcReport>>>,
}

impl FakeSink {
    fn push_report(&self, report: PublicOperationGcReport) {
        self.reports.lock().unwrap().push(report);
    }

    fn requests(&self) -> Vec<PublicOperationGcRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl RetentionSink for FakeSink {
    async fn gc_expired(
        &self,
        request: PublicOperationGcRequest,
    ) -> Result<PublicOperationGcReport, PublicOperationStoreError> {
        self.requests.lock().unwrap().push(request);
        Ok(self.reports.lock().unwrap().pop().unwrap_or_default())
    }
}

fn config(max_records_per_batch: u32, max_batches_per_tick: u32) -> ReconcilerConfig {
    ReconcilerConfig {
        tick: Duration::from_secs(60),
        max_records_per_batch,
        max_batches_per_tick,
    }
}

fn batch(operations_deleted: u64, idempotency_records_deleted: u64) -> PublicOperationGcReport {
    PublicOperationGcReport {
        operations_deleted,
        idempotency_records_deleted,
    }
}

#[tokio::test]
async fn tick_uses_configured_batch_and_reports_counts() {
    let sink = FakeSink::default();
    sink.push_report(batch(3, 5));
    let reconciler = Reconciler::new(config(42, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(
        sink.requests(),
        vec![PublicOperationGcRequest {
            max_records: 42,
            payload_scrub_rules: FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES,
        }]
    );
    assert_eq!(
        report,
        TickReport {
            operations_deleted: 3,
            idempotency_records_deleted: 5,
        }
    );
}

/// A full batch means more may be expired, so the tick runs another, until
/// one comes back short; either kind of record filling its batch counts.
#[tokio::test]
async fn tick_keeps_deleting_while_batches_come_back_full() {
    let sink = FakeSink::default();
    // Reports are popped from the end: full idempotency, full operations,
    // then a short batch.
    for report in [batch(1, 2), batch(10, 3), batch(0, 10)] {
        sink.push_report(report);
    }
    let reconciler = Reconciler::new(config(10, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(
        report,
        TickReport {
            operations_deleted: 11,
            idempotency_records_deleted: 15,
        }
    );
}

/// However far behind retention is, one tick runs at most its budget of
/// batches and leaves the rest for the next.
#[tokio::test]
async fn tick_stops_at_its_batch_budget() {
    let sink = FakeSink::default();
    for _ in 0..5 {
        sink.push_report(batch(0, 10));
    }
    let reconciler = Reconciler::new(config(10, 3), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(report.idempotency_records_deleted, 30);
}
