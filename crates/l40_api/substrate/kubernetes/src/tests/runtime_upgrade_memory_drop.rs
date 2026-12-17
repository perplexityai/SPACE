//! Restore-time memory drop and campaign-seal waiting on Kubernetes.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{
    EnvironmentReference, ExecutionMetadata, HostCpu, SnapshotExecutionMetadata,
};
use pplx_space_postgres_pool::Db;
use pplx_space_runtime_environment_policy_store::{
    PolicyChange, PolicyChangeReason,
    RuntimeEnvironmentState::{self, Allowed, Blocked, Deprecated},
    get_key_share_locked, set_default, set_environment_memory_retired, set_environment_state,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::memory_drop::{
    self as store_drop,
    restore::{
        RestoreDropRefusal, commit_for_restore, lock_candidate_for_restore, refusal_for_restore,
    },
};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_substrate::client_live_cap::{
    LiveHandoff, LiveReservation, Member, PendingFuture, PendingMembers, PendingTiming,
};
use pplx_space_substrate::runtime_upgrade::{
    EnvironmentMove, RestoreMemoryDrop, RestoreMemoryDropOutcome, RuntimeUpgradeAtActivation,
    UpgradeActivation, UpgradeCause,
};
use pplx_space_substrate::{
    ActivationOptions, CapPolicy, RecoveryCharge, SubstrateAdapter, SubstrateError,
};
use sqlx::{Connection, PgPool};
use tokio::sync::Notify;
use uuid::Uuid;

use super::runtime_upgrade_dispatch::read_until_settled;
use super::*;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::runtime_upgrade::ActivationRuntimePlan::{self, DropMemoryAndColdBoot, NoWakeUpgrade};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const E0: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

struct StubRestoreDrop {
    pool: PgPool,
    calls: AtomicUsize,
    fail_io: AtomicBool,
    next_ineligible: Mutex<Option<(&'static str, bool)>>,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

fn db_err(e: impl std::fmt::Display) -> SubstrateError {
    SubstrateError::Unavailable {
        message: e.to_string(),
    }
}

fn timeout_err(msg: &str) -> SubstrateError {
    SubstrateError::Timeout {
        message: msg.to_string(),
        phase: None,
    }
}

async fn insert_disk_snapshot<'c, E>(
    ex: E,
    id: SandboxId,
    art: LocalArtifactId,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    let snap = SnapshotId::from_uuid(Uuid::now_v7());
    let uri = format!("s3://space-test/suspend-snapshots/{id}/{snap}?region=us-east-1");
    sqlx::query(sql!(
        "WITH ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, size_bytes, timestamp,
             local_artifact_id, artifact_kind, artifact_origin)
             VALUES ($1, $2, 'disk', 'ready', 4, NOW(), $3, 'disk', 'stop'))
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) VALUES ($1, $4)"
    ))
    .bind(snap).bind(id).bind(art.as_uuid()).bind(uri).execute(ex).await?;
    Ok(())
}

#[tonic::async_trait]
impl RestoreMemoryDrop for StubRestoreDrop {
    async fn drop_for_restore(
        &self,
        _db: &Db,
        id: SandboxId,
        token: Uuid,
        retiring_env: Option<EnvironmentReference>,
    ) -> Result<RestoreMemoryDropOutcome, SubstrateError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some((reason, retryable)) = self.next_ineligible.lock().unwrap().take() {
            return Ok(RestoreMemoryDropOutcome::NotEligible {
                reason: reason.into(),
                retryable,
            });
        }
        if matches!(
            refusal_for_restore(&self.pool, id, token)
                .await
                .map_err(db_err)?,
            Some(RestoreDropRefusal::AlreadyDropped)
        ) {
            return Ok(RestoreMemoryDropOutcome::AlreadyDropped);
        }
        if let Some((entered, release)) = &self.gate {
            entered.notify_one();
            release.notified().await;
        }
        if self.fail_io.load(Ordering::SeqCst) {
            return Err(timeout_err("writing the disk artifact failed"));
        }
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        if let Some(env) = retiring_env
            && !get_key_share_locked(&mut *tx)
                .await
                .map_err(db_err)?
                .is_memory_retired(env)
        {
            return Err(timeout_err("unretired before commit"));
        }
        let cand = lock_candidate_for_restore(&mut tx, id, token)
            .await
            .map_err(db_err)?
            .ok_or_else(|| timeout_err("candidate vanished"))?;
        let art = LocalArtifactId::from_uuid(Uuid::now_v7());
        insert_disk_snapshot(&mut *tx, id, art)
            .await
            .map_err(db_err)?;
        if !commit_for_restore(&mut tx, id, token, &cand, art)
            .await
            .map_err(db_err)?
        {
            return Err(timeout_err("commit_for_restore lost race"));
        }
        tx.commit().await.map_err(db_err)?;
        Ok(RestoreMemoryDropOutcome::Dropped)
    }
}

async fn set_e0_policy(
    pool: &PgPool,
    state: Option<RuntimeEnvironmentState>,
    retired: Option<bool>,
) -> Result<(), BoxError> {
    let ch = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test")?,
    };
    let mut tx = pool.begin().await?;
    if retired == Some(false) {
        set_environment_state(&mut *tx, E0.parse()?, Deprecated, &ch).await?;
        set_environment_memory_retired(&mut *tx, E0.parse()?, false, &ch).await?;
    }
    if let Some(s) = state {
        set_environment_state(&mut *tx, E0.parse()?, s, &ch).await?;
    }
    if retired == Some(true) {
        set_environment_memory_retired(&mut *tx, E0.parse()?, true, &ch).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn seed_sandbox_on_env(
    pool: &PgPool,
    env: &str,
) -> Result<(SandboxId, SnapshotId, LocalArtifactId, String), BoxError> {
    let (id, art, snap) = (
        SandboxId::new(),
        LocalArtifactId::from_uuid(Uuid::now_v7()),
        SnapshotId::from_uuid(Uuid::now_v7()),
    );
    insert_unplaced_k8s_sandbox(pool, id, "suspended").await?;
    let uri = format!("s3://space-test/suspend-snapshots/{id}/{snap}?region=us-east-1");
    let meta = SnapshotExecutionMetadata::new(
        ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![])
            .with_environment(env.parse()?),
    )?
    .with_host_cpu(Some(HostCpu::parse("cpu-a")?));
    sqlx::query(sql!(
        "WITH snap AS (INSERT INTO snapshots (id, sandbox_id, type, state, size_bytes, timestamp,
             local_artifact_id, artifact_kind, artifact_origin, runtime, runtime_version,
             state_format_name, state_format_version, execution_metadata)
             VALUES ($1, $2, 'full', 'ready', 9000, NOW() - INTERVAL '10 minutes', $3, 'full',
                 'suspend', 'firecracker', '1.15.1', 'firecracker-snapshot', '9.0.0', $4)),
         loc AS (INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) VALUES ($1, $5)),
         exec AS (INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace,
             pod_uid, k8s_node_name, state, active, updated_at)
             VALUES ($2, 1, $7, 'space', $6, 'gone-e0-node', 'terminated', FALSE, NOW() - INTERVAL '1 hour'))
         UPDATE sandboxes SET current_local_artifact_id = $3, current_local_artifact_kind = 'full',
             current_local_artifact_origin = 'suspend', placement_changed_at = NOW() - INTERVAL '1 hour',
             lifecycle_changed_at = NOW() - INTERVAL '10 minutes' WHERE id = $2"
    ))
    .bind(snap).bind(id).bind(art.as_uuid()).bind(sqlx::types::Json(meta)).bind(&uri).bind(format!("uid-{id}")).bind(format!("space-sbx-{id}-g1"))
    .execute(pool).await?;
    Ok((id, snap, art, uri))
}

type Cluster = (
    pplx_space_db_test_fixtures::TestDb,
    Arc<StubRestoreDrop>,
    KubernetesSubstrate,
);

async fn setup_cluster(gate: Option<(Arc<Notify>, Arc<Notify>)>) -> Result<Cluster, BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let drop = Arc::new(StubRestoreDrop {
        pool: db.pool.clone(),
        calls: AtomicUsize::new(0),
        fail_io: AtomicBool::new(false),
        next_ineligible: Mutex::new(None),
        gate,
    });
    for (r, v, f, edges) in [
        (E0, "1.15.1", "9.0.0", vec![E1]),
        (E1, "1.17.0", "12.0.0", vec![]),
    ] {
        sqlx::query(sql!(
            "INSERT INTO runtime_environments (environment_ref, runtime, runtime_version,
                 kernel_version, state_format_name, state_format_version, upgrade_edges, memory_edges)
             VALUES ($1, 'firecracker', $2, '6.1.155', 'firecracker-snapshot', $3, $4, '{}'::text[])"
        ))
        .bind(r).bind(v).bind(f).bind(edges).execute(&db.pool).await?;
    }
    let ch = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("seed")?,
    };
    let mut tx = db.pool.begin().await?;
    set_default(&mut *tx, E1.parse()?, &ch).await?;
    set_environment_state(&mut *tx, E0.parse()?, Deprecated, &ch).await?;
    set_environment_memory_retired(&mut *tx, E0.parse()?, true, &ch).await?;
    tx.commit().await?;
    let mut sub = substrate_with_store(db.pool.clone()).with_memory_drop(Some(drop.clone()));
    sub.budgets.create_ready_phase_margin = Duration::from_millis(50);
    Ok((db, drop, sub))
}

fn opts(ms: u64) -> ActivationOptions {
    ActivationOptions {
        blocking: true,
        ready_timeout: Duration::from_millis(ms),
    }
}

async fn restore_err(sub: &KubernetesSubstrate, id: SandboxId, ms: u64) -> SubstrateError {
    sub.restore_execution(
        SandboxApiMetricIdentity::native("restore"),
        id,
        opts(ms),
        RecoveryCharge::exempt_for_tests(),
    )
    .await
    .unwrap_err()
}

async fn decide_restore(
    sub: &KubernetesSubstrate,
    id: SandboxId,
    uri: Option<&str>,
) -> Result<ActivationRuntimePlan, SubstrateError> {
    sub.decide_activation_runtime(id, UpgradeActivation::Restore, uri, None, true)
        .await
}

async fn pin_state(
    pool: &PgPool,
    id: SandboxId,
) -> Result<(String, Option<Uuid>, Option<String>, Option<Uuid>), sqlx::Error> {
    sqlx::query_as(sql!("SELECT lifecycle, current_local_artifact_id, current_local_artifact_kind, restore_lease_token FROM sandboxes WHERE id = $1"))
        .bind(id).fetch_one(pool).await
}

async fn wait_until<F, Fut>(mut cond: F) -> Result<(), BoxError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, BoxError>>,
{
    let dl = tokio::time::Instant::now() + Duration::from_secs(2);
    while !cond().await? {
        assert!(tokio::time::Instant::now() < dl);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

fn assert_memory_dropped(err: &SubstrateError) {
    assert!(
        matches!(err, SubstrateError::Timeout { message, .. } if message.contains("its memory was dropped, its disk is durable")),
        "got {err:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn restore_of_retired_memory_drops_inline_and_handles_failures_and_policy_locks()
-> Result<(), BoxError> {
    let (db, drop, sub) = setup_cluster(None).await?;
    let (id, snap, art, _) = seed_sandbox_on_env(&db.pool, E0).await?;

    let err = restore_err(&sub.clone().with_memory_drop(None), id, 2000).await;
    assert!(
        matches!(&err, SubstrateError::Timeout { message, .. } if message.contains("disabled"))
    );
    let expected_full = (
        "suspended".into(),
        Some(art.as_uuid()),
        Some("full".into()),
        None,
    );
    wait_until(|| async { Ok(pin_state(&db.pool, id).await? == expected_full) }).await?;

    drop.fail_io.store(true, Ordering::SeqCst);
    let err = restore_err(&sub, id, 2000).await;
    assert!(
        matches!(&err, SubstrateError::Timeout { message, .. } if message.contains("disk artifact"))
    );
    drop.fail_io.store(false, Ordering::SeqCst);

    *drop.next_ineligible.lock().unwrap() = Some(("placed", true));
    assert!(matches!(
        restore_err(&sub, id, 2000).await,
        SubstrateError::Timeout { .. }
    ));
    *drop.next_ineligible.lock().unwrap() = Some(("encrypted", false));
    let err = restore_err(&sub, id, 2000).await;
    assert!(
        matches!(err, SubstrateError::FailedPrecondition { message } if message.contains("encrypted"))
    );
    assert_eq!(pin_state(&db.pool, id).await?.0, "suspended");

    // Redrive of an already-`restoring` row releases the lease on drop failure
    // without reverting to `suspended` or resetting `lifecycle_changed_at`.
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring',
             restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    drop.fail_io.store(true, Ordering::SeqCst);
    assert!(matches!(
        restore_err(&sub, id, 2000).await,
        SubstrateError::Timeout { .. }
    ));
    drop.fail_io.store(false, Ordering::SeqCst);
    let (redrive_lc, aged, lease_expired): (String, bool, bool) = sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_changed_at < NOW() - INTERVAL '30 minutes',
                restore_lease_expires_at <= NOW() FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        (redrive_lc.as_str(), aged, lease_expired),
        ("restoring", true, true)
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspended',
             restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;

    let (id_e1, _, _, uri_e1) = seed_sandbox_on_env(&db.pool, E1).await?;
    let mut p_conn = sqlx::PgConnection::connect(&db.database_url).await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut p_conn)
        .await?;
    sqlx::query(sql!("BEGIN")).execute(&mut p_conn).await?;
    sqlx::query(sql!(
        "SELECT singleton FROM runtime_environment_policy FOR UPDATE"
    ))
    .fetch_one(&mut p_conn)
    .await?;
    // Bound checkpoints on `Allowed` `E1` stay off the singleton policy lock.
    let e1_plan = tokio::time::timeout(
        Duration::from_millis(300),
        decide_restore(&sub, id_e1, Some(&uri_e1)),
    )
    .await??;
    assert_eq!(e1_plan, NoWakeUpgrade);
    let mut s_conn = sqlx::PgConnection::connect(&db.database_url).await?;
    sqlx::query(sql!("BEGIN")).execute(&mut s_conn).await?;
    let sub_t = sub.clone();
    let mut h = tokio::spawn(async move { restore_err(&sub_t, id, 300).await });
    wait_until(|| async {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND $1 = ANY(pg_blocking_pids(pid)))"
        ))
        .bind(pid)
        .fetch_one(&db.pool)
        .await?;
        Ok(blocked)
    })
    .await?;
    let locked_lc: String = sqlx::query_scalar(sql!(
        "SELECT lifecycle FROM sandboxes WHERE id = $1 FOR UPDATE NOWAIT"
    ))
    .bind(id)
    .fetch_one(&mut s_conn)
    .await?;
    assert_eq!(locked_lc, "restoring");
    let timed_out = tokio::time::timeout(Duration::from_secs(7), &mut h).await??;
    sqlx::query(sql!("ROLLBACK")).execute(&mut s_conn).await?;
    s_conn.close().await?;
    assert!(matches!(timed_out, SubstrateError::Timeout { .. }));
    wait_until(|| async {
        Ok(matches!(pin_state(&db.pool, id).await?, (ref lc, _, _, None) if lc == "suspended"))
    })
    .await?;

    // A redrive that times out on `runtime_environment_policy` keeps its lease when an
    // active execution row exists, and releases it once active execution state is absent.
    let g2_pod_name = format!("space-sbx-{id}-g2");
    let mut sub_redrive = substrate_with_inventory_caches_and_pool(
        vec![k8s_openapi::api::core::v1::Pod {
            metadata: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
                name: Some(g2_pod_name.clone()),
                namespace: Some("space".to_owned()),
                uid: Some("uid-g2".to_owned()),
                ..Default::default()
            },
            spec: Some(k8s_openapi::api::core::v1::PodSpec {
                node_name: Some("worker-1".to_owned()),
                ..Default::default()
            }),
            status: Some(k8s_openapi::api::core::v1::PodStatus {
                pod_ip: Some("10.0.0.2".to_owned()),
                ..Default::default()
            }),
        }],
        Vec::new(),
        db.pool.clone(),
    )
    .with_memory_drop(Some(drop.clone()));
    sub_redrive.budgets.create_ready_phase_margin = Duration::from_millis(50);
    sqlx::query(sql!("ROLLBACK")).execute(&mut p_conn).await?;
    for (keep_active_exec, expect_live_lease) in [(true, true), (false, false)] {
        if keep_active_exec {
            sqlx::query(sql!(
                "INSERT INTO sandbox_k8s_executions (
                     sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active, updated_at
                 ) VALUES ($1, 2, $2, 'space', 'uid-g2', 'recovering', TRUE, NOW() - INTERVAL '10 minutes')"
            ))
            .bind(id)
            .bind(&g2_pod_name)
            .execute(&db.pool)
            .await?;
        } else {
            sqlx::query(sql!(
                "DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 2"
            ))
            .bind(id)
            .execute(&db.pool)
            .await?;
        }
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'restoring',
                 restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
        ))
        .bind(id)
        .execute(&db.pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(id)
        .execute(&db.pool)
        .await?;
        sqlx::query(sql!("BEGIN")).execute(&mut p_conn).await?;
        sqlx::query(sql!(
            "SELECT singleton FROM runtime_environment_policy FOR UPDATE"
        ))
        .fetch_one(&mut p_conn)
        .await?;
        let err = restore_err(&sub_redrive, id, 300).await;
        sqlx::query(sql!("ROLLBACK")).execute(&mut p_conn).await?;
        assert!(matches!(err, SubstrateError::Timeout { .. }), "{err:?}");
        wait_until(|| async {
            let live_lease: bool = sqlx::query_scalar(sql!(
                "SELECT restore_lease_token IS NOT NULL AND restore_lease_expires_at > NOW()
                   FROM sandboxes WHERE id = $1"
            ))
            .bind(id)
            .fetch_one(&db.pool)
            .await?;
            Ok(live_lease == expect_live_lease)
        })
        .await?;
    }
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspended',
             restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    let _ = sqlx::query(sql!("ROLLBACK")).execute(&mut p_conn).await;
    p_conn.close().await?;

    assert_memory_dropped(&restore_err(&sub, id, 2000).await);
    let (lc, pin_id, kind, tok) = pin_state(&db.pool, id).await?;
    assert_eq!(
        (lc.as_str(), kind.as_deref(), tok),
        ("suspended", Some("disk"), None)
    );
    assert_ne!(pin_id, Some(art.as_uuid()));
    let (full_state, orphaned): (String, Option<time::OffsetDateTime>) = sqlx::query_as(sql!(
        "SELECT sn.state, ssl.orphaned_at FROM snapshots sn
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id WHERE sn.id = $1"
    ))
    .bind(snap)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((full_state.as_str(), orphaned), ("ready", None));

    // Entry-reserved `LiveHandoff` (with `pod_may_exist` set) releases immediately
    // on pre-pod restore/wake exits rather than holding the pending slot for its TTL.
    struct CountReleases(Arc<AtomicUsize>);
    impl PendingMembers for CountReleases {
        fn renew<'a>(&'a self, _: &'a Member<'a>, _: PendingTiming) -> PendingFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }
        fn release<'a>(&'a self, _: &'a Member<'a>) -> PendingFuture<'a, ()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn swap<'a>(
            &'a self,
            _: &'a Member<'a>,
            _: SandboxId,
            _: PendingTiming,
        ) -> PendingFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }
    }
    let releases = Arc::new(AtomicUsize::new(0));
    let make_reserved_charge = |target_id: SandboxId| {
        let mut res = LiveReservation::hold(
            CountReleases(releases.clone()),
            pplx_space_accounts::ClientId::parse("alpha").unwrap(),
            target_id,
            Uuid::now_v7().to_string(),
            PendingTiming {
                ttl: Duration::from_secs(30),
                grace: Duration::from_secs(5),
            },
        );
        res.pod_may_exist();
        let handoff = LiveHandoff::new(Some(res));
        RecoveryCharge::exempt_for_tests()
            .with_cap(CapPolicy::Reserved)
            .with_live(&handoff)
    };
    let sbx = sub.store.require_sandbox(id).await?;
    // Direct wake/restore plus `StartedRecoveryClaimOutcome::SupersededBySuspend`
    // pre-pod failures (both pre-claim refusal and `ensure_pod_exists` before
    // pod creation) release `live`, whereas reaching pod creation keeps its TTL.
    let mut stale_started_dropped = sbx.clone();
    stale_started_dropped.lifecycle = "started".to_string();
    let mut stale_started_e1 = sub.store.require_sandbox(id_e1).await?;
    stale_started_e1.lifecycle = "started".to_string();
    let mut sub_cold = sub.clone();
    sub_cold.pod_reflector_ready = crate::pod_reflector::ReflectorReady::new();
    let (id_e1_pod, ..) = seed_sandbox_on_env(&db.pool, E1).await?;
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let mut sub_warm = substrate_with_store_client_and_proxy_port(
        db.pool.clone(),
        running_pod_kubernetes_client(pod_creates.clone(), "127.0.0.1"),
        9,
    );
    sub_warm.budgets.create_ready_phase_margin = Duration::from_millis(50);
    let mut stale_pod = sub_warm.store.require_sandbox(id_e1_pod).await?;
    stale_pod.lifecycle = "started".to_string();
    for (client_sub, target, expect_dropped, expected_releases) in [
        (&sub, &sbx, true, 1),
        (&sub, &stale_started_dropped, true, 2),
        (&sub_cold, &stale_started_e1, false, 3),
        (&sub_warm, &stale_pod, false, 3),
        (&sub, &sbx, true, 4),
    ] {
        let err = client_sub
            .wake_execution(
                SandboxApiMetricIdentity::native("wake"),
                target,
                Duration::from_millis(300),
                None,
                make_reserved_charge(target.id),
            )
            .await
            .unwrap_err();
        if expect_dropped {
            assert_memory_dropped(&err);
        }
        wait_until(|| async { Ok(releases.load(Ordering::SeqCst) == expected_releases) }).await?;
    }
    assert_eq!(pod_creates.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn detached_drop_campaign_seal_policy_refresh_and_drain_refusal() -> Result<(), BoxError> {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (db, drop, mut sub) = setup_cluster(Some((entered.clone(), release.clone()))).await?;
    let (id1, ..) = seed_sandbox_on_env(&db.pool, E0).await?;
    let sub1 = sub.clone();
    let mut first = tokio::spawn(async move { restore_err(&sub1, id1, 200).await });
    tokio::select! {
        res = tokio::time::timeout(Duration::from_secs(5), entered.notified()) => { res?; }
        early = &mut first => panic!("restore exited before drop started: {:?}", early?),
    }
    assert!(matches!(
        first.await?,
        SubstrateError::RestoreInFlight { .. }
    ));
    assert_eq!(pin_state(&db.pool, id1).await?.0, "restoring");

    let sub2 = sub.clone();
    let retry = tokio::spawn(async move { restore_err(&sub2, id1, 2000).await });
    wait_until(|| async { Ok(sub.restore_waiters.waiter_in_flight(id1).is_some()) }).await?;
    release.notify_one();
    assert_memory_dropped(&retry.await?);
    assert_eq!(drop.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        sub.in_flight_detached_restore_memory_drop(SandboxId::from_uuid(Uuid::now_v7()))
            .await,
        SubstrateError::NotFound { .. }
    ));

    set_e0_policy(&db.pool, Some(Allowed), Some(false)).await?;
    let (id2, ..) = seed_sandbox_on_env(&db.pool, E0).await?;
    let sub_fast = sub
        .clone()
        .with_recovery_join_backoff(Duration::from_millis(10), Duration::from_millis(50));
    let seal_tok = Uuid::now_v7();
    let mut tx = db.pool.begin().await?;
    let cand = store_drop::seal(&mut *tx, id2, seal_tok, Duration::from_secs(30))
        .await?
        .expect("seal");
    tx.commit().await?;
    let mut wait_fut = Box::pin(restore_err(&sub_fast, id2, 2000));
    let obs_dl = tokio::time::Instant::now() + Duration::from_secs(1);
    while sub_fast.restore_waiters.waiter_in_flight(id2) != Some(true) {
        assert!(tokio::time::Instant::now() < obs_dl);
        let _ = tokio::time::timeout(Duration::from_millis(5), &mut wait_fut).await;
    }
    let sealed_err = sub_fast
        .finish_timed_out_user_restore_wait(id2, None, false)
        .await
        .err()
        .expect("sealed observation must return memory-drop in progress");
    assert!(crate::store::is_memory_drop_in_progress(&sealed_err));
    let disk_art = LocalArtifactId::from_uuid(Uuid::now_v7());
    insert_disk_snapshot(&db.pool, id2, disk_art).await?;
    assert!(store_drop::commit(&db.pool, id2, seal_tok, &cand, disk_art).await?);
    assert_memory_dropped(&wait_fut.await);
    let join_err = sub_fast
        .join_restore_before_dial(
            id2,
            SandboxApiMetricIdentity::native("exec"),
            Duration::from_secs(1),
            RecoveryCharge::exempt_for_tests(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        join_err.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(join_err.retry_after_cause().is_none(), "{join_err:?}");
    assert!(
        join_err.to_string().contains("its memory was dropped"),
        "{join_err:?}"
    );

    let (id3, snap3, _, uri3) = seed_sandbox_on_env(&db.pool, E0).await?;
    assert_eq!(decide_restore(&sub, id3, None).await?, NoWakeUpgrade);
    set_e0_policy(&db.pool, Some(Deprecated), Some(true)).await?;
    let mv = EnvironmentMove {
        from: E0.parse()?,
        to: E1.parse()?,
        cause: UpgradeCause::MemoryRetired,
    };
    assert_eq!(
        decide_restore(&sub, id3, None).await?,
        DropMemoryAndColdBoot(mv)
    );
    set_e0_policy(&db.pool, Some(Blocked), None).await?;
    sub.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    assert_eq!(
        decide_restore(&sub, id3, Some(&uri3)).await?,
        DropMemoryAndColdBoot(mv)
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(id3)
    .execute(&db.pool)
    .await?;
    for (set_lc, expected_hint, expected_post) in [
        (
            None,
            "or restore/wake/delete the sandbox",
            ("suspended".to_string(), Some("started".to_string())),
        ),
        (
            Some("restoring"),
            "or delete the sandbox",
            ("restoring".to_string(), Some("started".to_string())),
        ),
    ] {
        if let Some(lc) = set_lc {
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                .bind(id3)
                .bind(lc)
                .execute(&db.pool)
                .await?;
        }
        let err = sub
            .restore_evacuated_execution(
                SandboxApiMetricIdentity::ecw("evacuation"),
                id3,
                opts(2000),
                None,
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            &err,
            SubstrateError::FailedPrecondition { message }
                if message.contains("without a user restore lease")
                    && message.contains(expected_hint)
        ));
        let post = read_until_settled(
            || async {
                let post: (String, Option<String>) = sqlx::query_as(sql!(
                    "SELECT lifecycle, evacuation_restore_target FROM sandboxes WHERE id = $1"
                ))
                .bind(id3)
                .fetch_one(&db.pool)
                .await?;
                Ok(post)
            },
            |post: &(String, Option<String>)| *post == expected_post,
        )
        .await?;
        assert_eq!(post, expected_post);
    }

    sqlx::query(sql!(
        "WITH s AS (UPDATE sandboxes SET lifecycle = 'suspended', current_local_artifact_id = NULL,
             current_local_artifact_kind = NULL, current_local_artifact_origin = NULL,
             evacuation_restore_target = NULL WHERE id = $1)
         UPDATE snapshots SET execution_metadata = NULL, runtime = NULL, runtime_version = NULL,
             state_format_name = NULL, state_format_version = NULL WHERE id = $2"
    ))
    .bind(id3)
    .bind(snap3)
    .execute(&db.pool)
    .await?;
    for storage in [None, Some(uri3.as_str())] {
        let err = decide_restore(&sub, id3, storage).await.unwrap_err();
        assert!(
            matches!(&err, SubstrateError::FailedPrecondition { message } if message.contains("unretire"))
        );
    }
    set_e0_policy(&db.pool, Some(Deprecated), Some(false)).await?;
    assert_eq!(decide_restore(&sub, id3, Some(&uri3)).await?, NoWakeUpgrade);
    Ok(())
}
