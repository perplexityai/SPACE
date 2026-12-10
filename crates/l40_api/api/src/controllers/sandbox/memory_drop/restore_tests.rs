use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use pplx_space_accounts::UserId;
use pplx_space_artifact_model::{SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::Db;
use pplx_space_runtime_environment_policy_store::{
    PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_default,
    set_environment_memory_retired, set_environment_state,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy;
use pplx_space_sandbox_store::memory_drop::{self, CandidateRead, MemoryDropRefusal};
use pplx_space_sandbox_store::restore_lease;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

use super::tests::{BUCKET, Fixture, MapObjects, PARENT, queue_fork, storage_uri};
use super::{
    CopyPlan, MemoryDrop, MemoryDropIneligible, MemoryDropObjects, MemoryDropObjectsError,
    MemoryDropOutcome, StoredObject,
};

fn exhaustive_label(sample: MemoryDropIneligible) -> &'static str {
    match sample {
        MemoryDropIneligible::Row(refusal) => match refusal {
            MemoryDropRefusal::NotFound => "not_found",
            MemoryDropRefusal::NotKubernetes => "not_kubernetes",
            MemoryDropRefusal::NotSuspended => "not_suspended",
            MemoryDropRefusal::Sealed => "sealed",
            MemoryDropRefusal::AlreadyDropped => "already_dropped",
            MemoryDropRefusal::Placed => "placed",
            MemoryDropRefusal::Encrypted => "encrypted",
            MemoryDropRefusal::NotFullSuspendPin => "not_full_suspend_pin",
            MemoryDropRefusal::NoDurableCopy => "no_durable_copy",
            MemoryDropRefusal::NewerFullSnapshot => "newer_full_snapshot",
            MemoryDropRefusal::NodeNotGone => "node_not_gone",
        },
        MemoryDropIneligible::ForkActive => "fork_active",
        MemoryDropIneligible::UnsupportedLocation => "unsupported_location",
        MemoryDropIneligible::EndpointOverride => "endpoint_override",
        MemoryDropIneligible::PlaintextEndpoint => "plaintext_endpoint",
        MemoryDropIneligible::Metadata(_) => "metadata",
    }
}

#[test]
fn retryability_sweeps_every_ineligible_and_refusal_variant() {
    use MemoryDropIneligible::{
        EndpointOverride, ForkActive, Metadata, PlaintextEndpoint, Row, UnsupportedLocation,
    };
    use MemoryDropRefusal::*;
    for (reason, offline, restore) in [
        (Row(NotFound), false, false),
        (Row(NotKubernetes), false, false),
        (Row(NotSuspended), false, false),
        (Row(Sealed), true, true),
        (Row(AlreadyDropped), false, false),
        (Row(Placed), false, true),
        (Row(Encrypted), false, false),
        (Row(NotFullSuspendPin), false, false),
        (Row(NoDurableCopy), false, false),
        (Row(NewerFullSnapshot), false, false),
        (Row(NodeNotGone), false, false),
        (ForkActive, true, true),
        (UnsupportedLocation, false, false),
        (EndpointOverride, false, false),
        (PlaintextEndpoint, false, false),
        (Metadata("bad"), false, false),
    ] {
        let label = exhaustive_label(reason);
        assert_eq!(reason.is_retryable(), offline, "{label} offline");
        assert_eq!(
            reason.is_retryable_for_restore(),
            restore,
            "{label} restore"
        );
    }
}

fn test_env(hex_digit: char) -> EnvironmentReference {
    format!("sha256:{}", hex_digit.to_string().repeat(64))
        .parse()
        .expect("env ref")
}

async fn claim_restore(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Uuid> {
    let token = Uuid::now_v7();
    assert!(
        restore_lease::claim_user_restore(pool, sandbox_id, 60, token, 60, None)
            .await?
            .is_some()
    );
    Ok(token)
}

async fn set_memory_retired(pool: &PgPool, env: EnvironmentReference, retired: bool) -> TestResult {
    let default_env = test_env('0');
    let change = PolicyChange {
        actor: Some(UserId::from_uuid(SEED_USER_ID)),
        reason: PolicyChangeReason::new("test").expect("reason"),
    };
    let mut tx = pool.begin().await?;
    if retired {
        let (env_ref, def_ref) = (env.to_string(), default_env.to_string());
        for (r, v, f, edges) in [
            (env_ref.as_str(), "1.15.1", "9.0.0", vec![def_ref.as_str()]),
            (def_ref.as_str(), "1.17.0", "12.0.0", vec![]),
        ] {
            sqlx::query(sql!(
                "INSERT INTO runtime_environments (environment_ref, runtime, runtime_version,
                     kernel_version, state_format_name, state_format_version, upgrade_edges, memory_edges)
                 VALUES ($1, 'firecracker', $2, '6.1.155', 'firecracker-snapshot', $3, $4, '{}'::text[])
                 ON CONFLICT (environment_ref) DO UPDATE SET upgrade_edges = EXCLUDED.upgrade_edges"
            ))
            .bind(r)
            .bind(v)
            .bind(f)
            .bind(edges)
            .execute(&mut *tx)
            .await?;
        }
        set_default(&mut *tx, default_env, &change).await?;
        set_environment_state(&mut *tx, env, RuntimeEnvironmentState::Deprecated, &change).await?;
    }
    set_environment_memory_retired(&mut *tx, env, retired, &change).await?;
    tx.commit().await?;
    Ok(())
}

async fn repoint_to_full(pool: &PgPool, sandbox_id: SandboxId, art: LocalArtifactId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full',
             current_local_artifact_origin = 'suspend' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(art)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn drop_for_restore_repins_parks_and_reuses_registered_disk() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (objects, env) = (Arc::new(MapObjects::default()), test_env('1'));
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    set_memory_retired(&db.pool, env, true).await?;

    let token = claim_restore(&db.pool, fixture.sandbox_id).await?;
    let drop = MemoryDrop::new(objects.clone());
    let db_ref = Db::from(db.pool.clone());
    let MemoryDropOutcome::Dropped(dropped) = drop
        .drop_for_restore(&db_ref, fixture.sandbox_id, token, Some(env))
        .await?
    else {
        panic!("expected Dropped");
    };
    assert_eq!(
        (dropped.retained_artifact_id, dropped.retained_snapshot_id),
        (fixture.artifact_id, fixture.snapshot_id)
    );
    assert_eq!(objects.copies.load(Ordering::Relaxed), 1);
    assert_eq!(
        fixture.lifecycle(&db.pool).await?,
        (
            "suspended".to_string(),
            dropped.disk_artifact_id,
            "disk".to_string()
        )
    );
    let lease_cleared: bool = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token IS NULL AND restore_lease_expires_at IS NULL
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(lease_cleared);

    let dest_uri = StorageUri::parse(&storage_uri(fixture.sandbox_id, dropped.disk_snapshot_id))?;
    let written: Value =
        serde_json::from_slice(&objects.get(&dest_uri, SnapshotFile::Metadata).unwrap())?;
    assert_eq!(
        (&written["version"], &written["artifact_kind"]),
        (&json!(2), &json!("disk"))
    );

    // Re-calling on the parked `suspended` + `disk` row answers AlreadyDropped without copying.
    assert_eq!(
        drop.drop_for_restore(&db_ref, fixture.sandbox_id, token, Some(env))
            .await?,
        MemoryDropOutcome::AlreadyDropped
    );

    // Repointing back to the retained full artifact reuses the ready disk without re-copying.
    repoint_to_full(&db.pool, fixture.sandbox_id, fixture.artifact_id).await?;
    let third_token = claim_restore(&db.pool, fixture.sandbox_id).await?;
    assert_eq!(
        drop.drop_for_restore(&db_ref, fixture.sandbox_id, third_token, Some(env))
            .await?,
        MemoryDropOutcome::Dropped(dropped)
    );
    assert_eq!(objects.copies.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn drop_for_restore_covers_refusals_endpoints_and_normalized_v1_metadata() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let token = claim_restore(&db.pool, fixture.sandbox_id).await?;
    let (drop, db_ref) = (MemoryDrop::new(objects.clone()), Db::from(db.pool.clone()));

    let wrong = drop
        .drop_for_restore(&db_ref, fixture.sandbox_id, Uuid::now_v7(), None)
        .await
        .unwrap_err();
    assert_eq!(
        (wrong.status(), objects.calls.load(Ordering::Relaxed)),
        (StatusCode::SERVICE_UNAVAILABLE, 0)
    );

    queue_fork(&db.pool, fixture.sandbox_id).await;
    assert_eq!(
        drop.drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
            .await?,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::ForkActive)
    );
    sqlx::query(sql!("DELETE FROM public_operations WHERE target_id = $1"))
        .bind(fixture.sandbox_id.to_string())
        .execute(&db.pool)
        .await?;

    fixture
        .set_endpoint(&db.pool, "http://127.0.0.1:9000")
        .await?;
    assert_eq!(
        drop.drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
            .await?,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::PlaintextEndpoint)
    );
    let source = fixture.source();
    let mut meta: Value =
        serde_json::from_slice(&objects.get(&source, SnapshotFile::Metadata).unwrap())?;
    meta["version"] = json!(1);
    let saved_exec = meta["execution"].clone();
    meta.as_object_mut().unwrap().remove("execution");
    objects.put(&source, SnapshotFile::Metadata, serde_json::to_vec(&meta)?);

    let allow_http = MemoryDrop::new(objects.clone())
        .with_endpoint_policy(MemoryDropEndpointPolicy::AllowPlaintextEndpoints);
    assert_eq!(
        allow_http
            .drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
            .await?,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::Metadata("no execution metadata"))
    );

    meta["execution"] = saved_exec;
    objects.put(&source, SnapshotFile::Metadata, serde_json::to_vec(&meta)?);
    let MemoryDropOutcome::Dropped(dropped) = allow_http
        .drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
        .await?
    else {
        panic!("normalized v1 metadata should drop");
    };
    let dest = StorageUri::parse(&format!(
        "s3://{BUCKET}/{PARENT}/{}/{}?region=us-east-1",
        fixture.sandbox_id, dropped.disk_snapshot_id
    ))?;
    let projected: Value =
        serde_json::from_slice(&objects.get(&dest, SnapshotFile::Metadata).unwrap())?;
    assert_eq!(projected["version"], 2);
    Ok(())
}

#[tokio::test]
async fn drop_for_restore_unretire_fence_keeps_stage_reusable_and_preserves_reused_disk()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (env, db_ref) = (test_env('2'), Db::from(db.pool.clone()));
    set_memory_retired(&db.pool, env, true).await?;

    let hook_pool = db.pool.clone();
    let objects = Arc::new(MapObjects {
        objects: Default::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let pool = hook_pool.clone();
            async move { set_memory_retired(&pool, env, false).await.unwrap() }.boxed()
        })),
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    // Use an org-override bucket outside `SPACE_SNAPSHOT_BUCKET` to prove an
    // aborted `unretire` leaves the staged row reusable instead of creating an
    // unsweepable orphan that wedges subsequent drops with 503.
    let override_src = format!(
        "s3://org-override-bucket/custom/{}/{}?region=us-east-1",
        fixture.sandbox_id, fixture.snapshot_id
    );
    let override_parsed = StorageUri::parse(&override_src)?;
    for file in [SnapshotFile::Metadata, SnapshotFile::RootfsBtrfsSend] {
        let bytes = objects.get(&fixture.source(), file).expect("seeded");
        objects.put(&override_parsed, file, bytes);
    }
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations SET storage_connection_string = $2 WHERE snapshot_id = $1"
    ))
    .bind(fixture.snapshot_id.as_uuid())
    .bind(&override_src)
    .execute(&db.pool)
    .await?;

    let cand = memory_drop::candidate(&db.pool, fixture.sandbox_id, CandidateRead::Plain)
        .await?
        .unwrap();
    let plan = CopyPlan::new(fixture.sandbox_id, &cand).unwrap();
    let token = claim_restore(&db.pool, fixture.sandbox_id).await?;

    let err = MemoryDrop::new(objects.clone())
        .drop_for_restore(&db_ref, fixture.sandbox_id, token, Some(env))
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
    let staged: Option<(Option<SnapshotId>, bool)> = sqlx::query_as(sql!(
        "SELECT snapshot_id, orphaned_at IS NOT NULL
           FROM snapshot_storage_locations
          WHERE storage_connection_string = $1"
    ))
    .bind(plan.dest.as_wire())
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(staged, Some((None, false)));
    assert_eq!(fixture.lifecycle(&db.pool).await?.0, "restoring");

    // Re-retiring the environment adopts the preserved stage cleanly on retry.
    set_memory_retired(&db.pool, env, true).await?;
    let retry_objects = Arc::new(MapObjects::default());
    for file in [SnapshotFile::Metadata, SnapshotFile::RootfsBtrfsSend] {
        let bytes = objects.get(&override_parsed, file).expect("seeded");
        retry_objects.put(&override_parsed, file, bytes);
    }
    let retried = MemoryDrop::new(retry_objects)
        .drop_for_restore(&db_ref, fixture.sandbox_id, token, Some(env))
        .await?;
    assert!(
        matches!(retried, MemoryDropOutcome::Dropped(_)),
        "{retried:?}"
    );

    let reuse_objects = Arc::new(MapObjects::default());
    let reuse_fixture = Fixture::insert(&db.pool, &reuse_objects).await?;
    set_memory_retired(&db.pool, env, true).await?;
    let t1 = claim_restore(&db.pool, reuse_fixture.sandbox_id).await?;
    let MemoryDropOutcome::Dropped(dropped) = MemoryDrop::new(reuse_objects.clone())
        .drop_for_restore(&db_ref, reuse_fixture.sandbox_id, t1, Some(env))
        .await?
    else {
        panic!("initial drop succeeds");
    };
    repoint_to_full(
        &db.pool,
        reuse_fixture.sandbox_id,
        reuse_fixture.artifact_id,
    )
    .await?;
    let t2 = claim_restore(&db.pool, reuse_fixture.sandbox_id).await?;
    set_memory_retired(&db.pool, env, false).await?;
    let err = MemoryDrop::new(reuse_objects.clone())
        .drop_for_restore(&db_ref, reuse_fixture.sandbox_id, t2, Some(env))
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
    let disk_uri = storage_uri(reuse_fixture.sandbox_id, dropped.disk_snapshot_id);
    assert_eq!(
        reuse_fixture
            .locations(&db.pool)
            .await?
            .get(&disk_uri)
            .copied(),
        Some(Some(dropped.disk_snapshot_id))
    );
    // Re-retire `env`, then move `default_environment` to an uncertified target:
    // commit must refuse with 412 without committing the disk pin.
    set_memory_retired(&db.pool, env, true).await?;
    let change = PolicyChange {
        actor: Some(UserId::from_uuid(SEED_USER_ID)),
        reason: PolicyChangeReason::new("uncertified-default").expect("reason"),
    };
    let mut tx = db.pool.begin().await?;
    set_default(&mut *tx, test_env('9'), &change).await?;
    let reuse_cand =
        memory_drop::restore::lock_candidate_for_restore(&mut tx, reuse_fixture.sandbox_id, t2)
            .await?
            .unwrap();
    tx.commit().await?;
    let reuse_plan = CopyPlan::new(reuse_fixture.sandbox_id, &reuse_cand).unwrap();
    assert_eq!(
        MemoryDrop::new(reuse_objects.clone())
            .commit_restore_drop(
                &db_ref,
                reuse_fixture.sandbox_id,
                t1,
                Some(env),
                &reuse_cand,
                &reuse_plan,
                super::CommitDisk::Reused,
            )
            .await?,
        super::restore::RestoreCommitOutcome::Inner(super::CommitOutcome::Lost)
    );
    let err = MemoryDrop::new(reuse_objects)
        .drop_for_restore(&db_ref, reuse_fixture.sandbox_id, t2, Some(env))
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(
        reuse_fixture.lifecycle(&db.pool).await?.1,
        reuse_fixture.artifact_id
    );
    Ok(())
}

struct BlockingCopyObjects {
    inner: MapObjects,
    copy_entered: Notify,
    copy_dropped: Arc<AtomicBool>,
}

struct CopyDropGuard(Arc<AtomicBool>);
impl Drop for CopyDropGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl MemoryDropObjects for BlockingCopyObjects {
    fn read<'a>(
        &'a self,
        p: &'a StorageUri,
        f: SnapshotFile,
    ) -> BoxFuture<'a, Result<Vec<u8>, MemoryDropObjectsError>> {
        self.inner.read(p, f)
    }
    fn head<'a>(
        &'a self,
        p: &'a StorageUri,
        f: SnapshotFile,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, MemoryDropObjectsError>> {
        self.inner.head(p, f)
    }
    fn copy<'a>(
        &'a self,
        _s: &'a StorageUri,
        _d: &'a StorageUri,
        _f: SnapshotFile,
        _o: &'a StoredObject,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        let guard = CopyDropGuard(self.copy_dropped.clone());
        async move {
            self.copy_entered.notify_one();
            std::future::pending::<()>().await;
            drop(guard);
            Ok(())
        }
        .boxed()
    }
    fn write<'a>(
        &'a self,
        p: &'a StorageUri,
        f: SnapshotFile,
        b: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        self.inner.write(p, f, b)
    }
}

#[tokio::test]
async fn drop_for_restore_lease_loss_aborts_and_joins_copy_before_retiring_stage() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let copy_dropped = Arc::new(AtomicBool::new(false));
    let objects = Arc::new(BlockingCopyObjects {
        inner: MapObjects::default(),
        copy_entered: Notify::new(),
        copy_dropped: copy_dropped.clone(),
    });
    let fixture = Fixture::insert(&db.pool, &objects.inner).await?;
    let cand = memory_drop::candidate(&db.pool, fixture.sandbox_id, CandidateRead::Plain)
        .await?
        .unwrap();
    let plan = CopyPlan::new(fixture.sandbox_id, &cand).unwrap();
    let token = claim_restore(&db.pool, fixture.sandbox_id).await?;

    let drop = MemoryDrop::new(objects.clone())
        .with_seal_timing(Duration::from_secs(60), Duration::from_millis(20));
    let (db_ref, sandbox_id) = (Db::from(db.pool.clone()), fixture.sandbox_id);
    let mut task = tokio::spawn(async move {
        drop.drop_for_restore(&db_ref, sandbox_id, token, None)
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            res = &mut task => panic!("restore exited before copy started: {res:?}"),
            () = objects.copy_entered.notified() => {}
        }
    })
    .await
    .expect("copy must start before the deadline");
    sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $2, current_local_artifact_id = $3 WHERE id = $1"))
        .bind(fixture.sandbox_id)
        .bind(Uuid::now_v7())
        .bind(LocalArtifactId::from_uuid(Uuid::now_v7()))
        .execute(&db.pool)
        .await?;

    let err = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()?
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(copy_dropped.load(Ordering::SeqCst));
    assert_eq!(
        objects
            .inner
            .get(plan.dest.parsed(), SnapshotFile::Metadata),
        None
    );
    assert_eq!(
        fixture
            .locations(&db.pool)
            .await?
            .get(plan.dest.as_wire())
            .copied(),
        Some(None)
    );
    assert_eq!(SEED_ORG_ID, cand.org_id.as_uuid());
    Ok(())
}

#[tokio::test]
async fn restore_memory_drop_trait_maps_outcomes_and_retryability() -> TestResult {
    use pplx_space_substrate::SubstrateError;
    use pplx_space_substrate::runtime_upgrade::{RestoreMemoryDrop, RestoreMemoryDropOutcome};

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let f1 = Fixture::insert(&db.pool, &objects).await?;
    let f2 = Fixture::insert(&db.pool, &objects).await?;
    let db_ref = Db::from(db.pool.clone());
    let drop = MemoryDrop::new(objects.clone())
        .with_endpoint_policy(MemoryDropEndpointPolicy::DefaultEndpoints);

    let tok1 = claim_restore(&db.pool, f1.sandbox_id).await?;
    assert!(matches!(
        RestoreMemoryDrop::drop_for_restore(&drop, &db_ref, f1.sandbox_id, Uuid::now_v7(), None)
            .await,
        Err(SubstrateError::Timeout { .. })
    ));
    assert_eq!(
        RestoreMemoryDrop::drop_for_restore(&drop, &db_ref, f1.sandbox_id, tok1, None).await?,
        RestoreMemoryDropOutcome::Dropped
    );
    assert_eq!(
        RestoreMemoryDrop::drop_for_restore(&drop, &db_ref, f1.sandbox_id, tok1, None).await?,
        RestoreMemoryDropOutcome::AlreadyDropped
    );
    let disk_tok = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1"
    ))
    .bind(f1.snapshot_id.as_uuid())
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id = $1"
    ))
    .bind(f1.sandbox_id)
    .bind(disk_tok)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET orphaned_at = NOW()
          WHERE snapshot_id IN (
              SELECT id FROM snapshots WHERE sandbox_id = $1 AND type = 'disk'
          )"
    ))
    .bind(f1.sandbox_id)
    .execute(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    assert!(
        !memory_drop::restore::park_unplaced_restore_as_suspended(&mut tx, f1.sandbox_id, disk_tok)
            .await?
    );
    tx.rollback().await?;
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET orphaned_at = NULL
          WHERE snapshot_id IN (
              SELECT id FROM snapshots WHERE sandbox_id = $1 AND type = 'disk'
          )"
    ))
    .bind(f1.sandbox_id)
    .execute(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    assert!(
        memory_drop::restore::park_unplaced_restore_as_suspended(&mut tx, f1.sandbox_id, disk_tok)
            .await?
    );
    tx.commit().await?;
    assert_eq!(f1.lifecycle(&db.pool).await?.0, "suspended");

    let http_uri = format!(
        "s3://{BUCKET}/{PARENT}/{}/{}?region=us-east-1&endpoint=http://minio:9000",
        f2.sandbox_id, f2.snapshot_id
    );
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations SET storage_connection_string = $2 WHERE snapshot_id = $1"
    ))
    .bind(f2.snapshot_id.as_uuid())
    .bind(&http_uri)
    .execute(&db.pool)
    .await?;
    let tok2 = claim_restore(&db.pool, f2.sandbox_id).await?;
    assert_eq!(
        RestoreMemoryDrop::drop_for_restore(&drop, &db_ref, f2.sandbox_id, tok2, None).await?,
        RestoreMemoryDropOutcome::NotEligible {
            reason: "plaintext_endpoint".into(),
            retryable: false,
        }
    );
    Ok(())
}
