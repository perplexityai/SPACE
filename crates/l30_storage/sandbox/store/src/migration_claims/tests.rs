use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::{Duration as TimeDuration, OffsetDateTime};
use uuid::Uuid;

use super::{
    BindArtifactOutcome, BindArtifactRequest, CancelClaimOutcome, ClaimFence, ClaimGeneration,
    ClaimStatus, CompleteClaimOutcome, CompleteClaimRequest, EnrollClaimRequest, EnrollOutcome,
    MigrationClaim, MigrationClaimError as Err, OperationAdmission, SourceLifecycle,
    SourceSuspendOwnership, authorize_operation, bind_artifact, cancel, claim_source_suspend,
    complete, enroll, get_active, get_by_nonce, latest_claim_generation, list_active_by_status,
    list_active_for_campaign_wave, list_active_for_source_node,
    release_uncommitted_source_suspend_and_cancel,
};
use crate::{evacuation_restores, ingest, ready_suspend_projection, suspend};

const LOCK_WAIT: Duration = Duration::from_secs(5);

macro_rules! run_tx {
    ($pool:expr, |$tx:ident| $body:expr) => {{
        let mut $tx = ($pool).begin().await?;
        let res = $body;
        if res.is_ok() {
            $tx.commit().await?;
        } else {
            $tx.rollback().await?;
        }
        res
    }};
}

macro_rules! assert_err {
    ($expr:expr, $pat:pat $(if $guard:expr)?) => {
        match $expr {
            std::result::Result::Err($pat) $(if $guard)? => {}
            other => panic!("expected Err({}), got {other:?}", stringify!($pat)),
        }
    };
}

fn enroll_req<'a>(
    sbx: SandboxId,
    node: NodeId,
    exec: Uuid,
    exec_gen: i64,
) -> EnrollClaimRequest<'a> {
    EnrollClaimRequest {
        claim_nonce: Uuid::now_v7(),
        sandbox_id: sbx,
        campaign_id: "rollout-2026-12",
        wave_id: "wave-1",
        owner_id: "controller-a",
        source_node_id: node,
        source_execution_id: exec,
        source_execution_generation: ExecutionGeneration::new(exec_gen).expect("positive"),
        preferred_cohort: None,
    }
}

async fn bind_tx(
    pool: &PgPool,
    fence: &ClaimFence<'_>,
    snap: SnapshotId,
    art: LocalArtifactId,
) -> Result<BindArtifactOutcome, Err> {
    let req = BindArtifactRequest {
        snapshot_id: snap,
        local_artifact_id: art,
    };
    run_tx!(pool, |tx| bind_artifact(&mut *tx, fence, &req).await)
}

async fn complete_tx(
    pool: &PgPool,
    fence: &ClaimFence<'_>,
    node: NodeId,
    exec: Uuid,
    fallback: bool,
) -> Result<CompleteClaimOutcome, Err> {
    let req = CompleteClaimRequest {
        destination_node_id: node,
        destination_execution_id: exec,
        used_fallback: fallback,
    };
    run_tx!(pool, |tx| complete(&mut *tx, fence, &req).await)
}

async fn seed_node(pool: &PgPool, node_id: NodeId) -> TestResult<String> {
    insert_ready_worker_node(pool, node_id).await?;
    let k8s_name = format!("k8s-node-{node_id}");
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1, $2, $3)
         ON CONFLICT (node_id) DO UPDATE SET k8s_node_name = EXCLUDED.k8s_node_name"
    ))
    .bind(node_id)
    .bind(&k8s_name)
    .bind(format!("uid-{node_id}"))
    .execute(pool)
    .await?;
    Ok(k8s_name)
}

async fn seed_exec(
    pool: &PgPool,
    sbx: SandboxId,
    k8s: &str,
    exec_gen: i64,
    state: &str,
    active: bool,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (id, sandbox_id, generation, pod_name, pod_namespace, pod_uid, k8s_node_name, state, active)
         VALUES ($1, $2, $3, $4, 'sandboxes', $5, $6, $7, $8)"
    ))
    .bind(id).bind(sbx).bind(exec_gen).bind(format!("pod-{sbx}-{exec_gen}")).bind(format!("pod-uid-{sbx}-{exec_gen}"))
    .bind(k8s).bind(state).bind(active)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn seed_sbx(
    pool: &PgPool,
    node: NodeId,
    k8s: &str,
    lc: SandboxLifecycle,
    exec_gen: i64,
) -> TestResult<(SandboxId, Uuid)> {
    let sbx = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id, placement_changed_at, network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, 'placed', $6, NOW(), 1)"
    ))
    .bind(sbx).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(SubstrateKind::Kubernetes).bind(lc.as_str()).bind(node)
    .execute(pool)
    .await?;
    let exec = seed_exec(pool, sbx, k8s, exec_gen, "running", true).await?;
    Ok((sbx, exec))
}

async fn setup_claimed(
    pool: &PgPool,
    node: NodeId,
    k8s: &str,
    lc: SandboxLifecycle,
) -> TestResult<(SandboxId, MigrationClaim)> {
    let (sbx, exec) = seed_sbx(pool, node, k8s, lc, 1).await?;
    let req = enroll_req(sbx, node, exec, 1);
    let claim = run_tx!(pool, |tx| enroll(&mut *tx, &req).await)?.into_claim();
    Ok((sbx, claim))
}

struct SeedSnap {
    sbx: SandboxId,
    node: NodeId,
    state: &'static str,
    origin: Option<&'static str>,
    snap_name: Option<&'static str>,
    exec_gen: Option<i64>,
    ts: OffsetDateTime,
    live_loc: bool,
    orphan_loc: bool,
}

impl SeedSnap {
    fn ready_suspend(sbx: SandboxId, node: NodeId, exec_gen: i64, ts: OffsetDateTime) -> Self {
        Self {
            sbx,
            node,
            state: "ready",
            origin: Some("suspend"),
            snap_name: None,
            exec_gen: Some(exec_gen),
            ts,
            live_loc: true,
            orphan_loc: false,
        }
    }
}

async fn seed_snap(pool: &PgPool, p: SeedSnap) -> TestResult<(SnapshotId, LocalArtifactId)> {
    let (snap, art) = (SnapshotId::new(), LocalArtifactId::new());
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, timestamp, source_node_id, local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, generation)
         VALUES ($1, $2, $3, 'full', $4, $5, $6, $7, 'full', $8, $9, $10)"
    ))
    .bind(snap).bind(p.sbx).bind(SEED_ORG_ID).bind(p.state).bind(p.ts).bind(p.node)
    .bind(art).bind(p.origin).bind(p.snap_name).bind(p.exec_gen)
    .execute(pool)
    .await?;

    if p.live_loc || p.orphan_loc {
        sqlx::query(sql!(
            "INSERT INTO snapshot_storage_locations (snapshot_id, org_id, storage_connection_string, orphaned_at) VALUES ($1, $2, $3, $4)"
        ))
        .bind(snap).bind(SEED_ORG_ID).bind(format!("s3://test-bucket/snapshots/{snap}")).bind(p.orphan_loc.then(OffsetDateTime::now_utc))
        .execute(pool)
        .await?;
    }
    Ok((snap, art))
}

async fn seed_ready(
    pool: &PgPool,
    sbx: SandboxId,
    node: NodeId,
    exec_gen: i64,
    ts: OffsetDateTime,
) -> TestResult<(SnapshotId, LocalArtifactId)> {
    seed_snap(pool, SeedSnap::ready_suspend(sbx, node, exec_gen, ts)).await
}

async fn bind_and_finalize(
    pool: &PgPool,
    claim: &MigrationClaim,
    ts: OffsetDateTime,
) -> TestResult<(MigrationClaim, SnapshotId, LocalArtifactId)> {
    let (snap, art) = seed_ready(
        pool,
        claim.sandbox_id,
        claim.source_node_id,
        claim.source_execution_generation.get(),
        ts + TimeDuration::milliseconds(10),
    )
    .await?;
    let mut tx = pool.begin().await?;
    let req = BindArtifactRequest {
        snapshot_id: snap,
        local_artifact_id: art,
    };
    let BindArtifactOutcome::Bound(bound) = bind_artifact(&mut *tx, &claim.fence(), &req).await?
    else {
        panic!("expected Bound");
    };
    suspend::finalize_with_committed_artifact(&mut *tx, claim.sandbox_id, art, ArtifactKind::Full)
        .await?;
    tx.commit().await?;
    Ok((bound, snap, art))
}

async fn restore_dest(
    pool: &PgPool,
    sbx: SandboxId,
    node: NodeId,
    k8s: &str,
    lc: SourceLifecycle,
    exec_gen: i64,
) -> TestResult<Uuid> {
    let exec = seed_exec(pool, sbx, k8s, exec_gen, "running", true).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = $2, placement = 'placed', active_node_id = $3, placement_changed_at = NOW() WHERE id = $1"
    ))
    .bind(sbx).bind(lc.as_str()).bind(node)
    .execute(pool)
    .await?;
    Ok(exec)
}

async fn wait_blocked(pool: &PgPool, blocker_pid: i32) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    while sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND $1::int = ANY(pg_blocking_pids(pid))"
    ))
    .bind(blocker_pid)
    .fetch_one(pool)
    .await?
        == 0
    {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for pid {blocker_pid}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

#[test]
fn claim_generation_and_status_validation() {
    assert_err!(
        ClaimGeneration::new(0),
        Err::InvalidInput("claim_generation", _)
    );
    assert_err!(
        ClaimGeneration::new(-7),
        Err::InvalidInput("claim_generation", _)
    );
    assert_eq!(ClaimGeneration::new(3).unwrap().get(), 3);
    assert!(ClaimStatus::Claimed.is_active() && ClaimStatus::ArtifactBound.is_active());
    assert!(ClaimStatus::Completed.is_settled() && ClaimStatus::Cancelled.is_settled());
    assert_eq!(
        SandboxLifecycle::from(SourceLifecycle::Started),
        SandboxLifecycle::Started
    );
    assert_eq!(
        SandboxLifecycle::from(SourceLifecycle::Paused),
        SandboxLifecycle::Paused
    );
}

#[tokio::test]
async fn full_lifecycle_started_and_paused_with_preferred_and_fallback_completion() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let (blue_src, green_dst, blue_fb) = (NodeId::new(), NodeId::new(), NodeId::new());
    let blue_k8s = seed_node(pool, blue_src).await?;
    let green_k8s = seed_node(pool, green_dst).await?;
    let fb_k8s = seed_node(pool, blue_fb).await?;

    // 1) Started sandbox -> preferred green destination (used_fallback = false).
    let (sbx_1, exec_1) = seed_sbx(pool, blue_src, &blue_k8s, SandboxLifecycle::Started, 1).await?;
    let mut req_1 = enroll_req(sbx_1, blue_src, exec_1, 1);
    req_1.preferred_cohort = Some(("space.example.com/node-group", "worker-green-2"));

    let EnrollOutcome::Enrolled(c1) = run_tx!(pool, |tx| enroll(&mut *tx, &req_1).await)? else {
        panic!("expected Enrolled");
    };
    assert_eq!(
        (c1.status, c1.source_lifecycle, c1.claim_generation),
        (
            ClaimStatus::Claimed,
            SourceLifecycle::Started,
            ClaimGeneration::new(1)?
        )
    );
    assert_eq!(get_active(pool, sbx_1).await?, Some(c1.clone()));
    assert_eq!(
        latest_claim_generation(pool, sbx_1).await?,
        Some(ClaimGeneration::new(1)?)
    );
    assert!(
        matches!(run_tx!(pool, |tx| enroll(&mut *tx, &req_1).await)?, EnrollOutcome::AlreadyEnrolled(c) if c == c1)
    );

    assert!(matches!(
        authorize_operation(pool, sbx_1, None).await?,
        OperationAdmission::BlockedByActiveClaim { .. }
    ));
    let other_fence = ClaimFence {
        owner_id: "other-owner",
        ..c1.fence()
    };
    assert!(matches!(
        authorize_operation(pool, sbx_1, Some(&other_fence)).await?,
        OperationAdmission::BlockedByActiveClaim { .. }
    ));
    assert!(matches!(
        authorize_operation(pool, sbx_1, Some(&c1.fence())).await?,
        OperationAdmission::AuthorizedOwner(_)
    ));

    let SourceSuspendOwnership::Claimed {
        lifecycle_changed_at: ts_1,
    } = run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c1.fence()).await)?
    else {
        panic!("expected Claimed");
    };
    assert!(matches!(
        run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c1.fence()).await)?,
        SourceSuspendOwnership::AlreadyOwned { .. }
    ));

    let (b1, snap_1, art_1) = bind_and_finalize(pool, &c1, ts_1).await?;
    assert_eq!(b1.status, ClaimStatus::ArtifactBound);
    assert_eq!(b1.artifact_binding.as_ref().unwrap().snapshot_id, snap_1);
    assert_eq!(
        b1.artifact_binding.as_ref().unwrap().local_artifact_id,
        art_1
    );
    assert!(matches!(
        bind_tx(pool, &b1.fence(), snap_1, art_1).await?,
        BindArtifactOutcome::AlreadyBound(_)
    ));
    assert_err!(
        bind_tx(pool, &b1.fence(), SnapshotId::new(), LocalArtifactId::new()).await,
        Err::IdempotencyConflict(..)
    );

    assert_eq!(
        list_active_by_status(pool, ClaimStatus::ArtifactBound, 10)
            .await?
            .len(),
        1
    );
    assert_eq!(
        list_active_for_campaign_wave(pool, "rollout-2026-12", "wave-1", 10)
            .await?
            .len(),
        1
    );
    assert_eq!(
        list_active_for_source_node(pool, blue_src, 10).await?.len(),
        1
    );

    let dest_1 = restore_dest(
        pool,
        sbx_1,
        green_dst,
        &green_k8s,
        SourceLifecycle::Started,
        2,
    )
    .await?;
    let CompleteClaimOutcome::Completed(d1) =
        complete_tx(pool, &b1.fence(), green_dst, dest_1, false).await?
    else {
        panic!("expected Completed");
    };
    assert_eq!(d1.status, ClaimStatus::Completed);
    assert!(d1.settled_at.is_some());
    let out = d1.completion.as_ref().unwrap();
    assert_eq!(
        (
            out.destination_node_id,
            out.destination_execution_id,
            out.used_fallback
        ),
        (green_dst, dest_1, false)
    );
    assert_eq!(get_active(pool, sbx_1).await?, None);
    assert_eq!(
        authorize_operation(pool, sbx_1, None).await?,
        OperationAdmission::NoActiveClaim
    );
    assert!(matches!(
        complete_tx(pool, &d1.fence(), green_dst, dest_1, false).await?,
        CompleteClaimOutcome::AlreadyCompleted(_)
    ));
    assert_err!(
        complete_tx(pool, &d1.fence(), blue_fb, dest_1, true).await,
        Err::IdempotencyConflict(..)
    );

    // 2) Paused sandbox -> compatible blue fallback destination (used_fallback = true).
    let (sbx_2, exec_2) = seed_sbx(pool, blue_src, &blue_k8s, SandboxLifecycle::Paused, 1).await?;
    let mut req_2 = enroll_req(sbx_2, blue_src, exec_2, 1);
    req_2.preferred_cohort = Some(("space.example.com/node-group", "worker-green-2"));
    let c2 = run_tx!(pool, |tx| enroll(&mut *tx, &req_2).await)?.into_claim();
    let ts_2 = run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c2.fence()).await)?
        .lifecycle_changed_at();
    assert_eq!(c2.source_lifecycle, SourceLifecycle::Paused);

    let (b2, _, _) = bind_and_finalize(pool, &c2, ts_2).await?;
    let dest_2 = restore_dest(pool, sbx_2, blue_fb, &fb_k8s, SourceLifecycle::Paused, 2).await?;
    let d2 = complete_tx(pool, &b2.fence(), blue_fb, dest_2, true)
        .await?
        .into_claim();
    assert!(d2.completion.as_ref().unwrap().used_fallback);
    assert_eq!(d2.completion.as_ref().unwrap().destination_node_id, blue_fb);
    Ok(())
}

#[tokio::test]
async fn monotonic_generations_fencing_rejections_and_no_resurrection() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    let k8s_a = seed_node(pool, node_a).await?;
    let k8s_b = seed_node(pool, node_b).await?;
    let (sbx, exec_1) = seed_sbx(pool, node_a, &k8s_a, SandboxLifecycle::Started, 1).await?;

    let mut req_1 = enroll_req(sbx, node_a, exec_1, 1);
    req_1.owner_id = "owner-1";
    let c1 = run_tx!(pool, |tx| enroll(&mut *tx, &req_1).await)?.into_claim();
    assert_eq!(c1.claim_generation, ClaimGeneration::new(1)?);

    for (bad, wrong_owner) in [
        (
            ClaimFence {
                owner_id: "owner-imposter",
                ..c1.fence()
            },
            true,
        ),
        (
            ClaimFence {
                claim_generation: ClaimGeneration::new(2)?,
                ..c1.fence()
            },
            false,
        ),
    ] {
        for err in [
            run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &bad).await).unwrap_err(),
            bind_tx(pool, &bad, SnapshotId::new(), LocalArtifactId::new())
                .await
                .unwrap_err(),
            run_tx!(pool, |tx| cancel(&mut *tx, &bad).await).unwrap_err(),
        ] {
            if wrong_owner {
                assert!(matches!(err, Err::WrongOwner(..)), "got {err:?}");
            } else {
                assert!(matches!(err, Err::StaleClaimGeneration(..)), "got {err:?}");
            }
        }
    }

    // Active claim protects sandbox from deletion via ON DELETE RESTRICT.
    let del_err = sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(sbx)
        .execute(pool)
        .await
        .unwrap_err();
    assert_eq!(
        del_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    assert!(matches!(
        run_tx!(pool, |tx| cancel(&mut *tx, &c1.fence()).await)?,
        CancelClaimOutcome::Cancelled(_)
    ));
    assert!(matches!(
        run_tx!(pool, |tx| cancel(&mut *tx, &c1.fence()).await)?,
        CancelClaimOutcome::AlreadyCancelled(_)
    ));
    assert_err!(
        run_tx!(pool, |tx| enroll(&mut *tx, &req_1).await),
        Err::InvalidClaimStatus {
            actual: ClaimStatus::Cancelled,
            ..
        }
    );
    assert_err!(
        run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c1.fence()).await),
        Err::InvalidClaimStatus {
            actual: ClaimStatus::Cancelled,
            ..
        }
    );

    let mut req_2 = enroll_req(sbx, node_a, exec_1, 1);
    req_2.wave_id = "wave-2";
    req_2.owner_id = "owner-2";
    let c2 = run_tx!(pool, |tx| enroll(&mut *tx, &req_2).await)?.into_claim();
    assert_eq!(c2.claim_generation, ClaimGeneration::new(2)?);
    let ts_2 = run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c2.fence()).await)?
        .lifecycle_changed_at();

    assert_err!(
        run_tx!(pool, |tx| cancel(&mut *tx, &c2.fence()).await),
        Err::InvalidSandboxLifecycle(..)
    );
    assert_err!(
        complete_tx(pool, &c2.fence(), node_b, Uuid::now_v7(), false).await,
        Err::InvalidClaimStatus {
            actual: ClaimStatus::Claimed,
            ..
        }
    );

    let (b2, snap_2, _) = bind_and_finalize(pool, &c2, ts_2).await?;
    let dest_2 = restore_dest(pool, sbx, node_b, &k8s_b, SourceLifecycle::Started, 2).await?;
    for (n, e, fb) in [
        (node_a, dest_2, false),
        (node_b, exec_1, false),
        (node_b, dest_2, true),
    ] {
        assert_err!(
            complete_tx(pool, &b2.fence(), n, e, fb).await,
            Err::InvalidCompletion(..)
        );
    }

    let d2 = complete_tx(pool, &b2.fence(), node_b, dest_2, false)
        .await?
        .into_claim();
    assert_eq!(d2.status, ClaimStatus::Completed);
    assert_err!(
        run_tx!(pool, |tx| cancel(&mut *tx, &d2.fence()).await),
        Err::InvalidClaimStatus {
            actual: ClaimStatus::Completed,
            ..
        }
    );

    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
    ))
    .bind(snap_2)
    .execute(pool)
    .await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(sbx)
        .execute(pool)
        .await?;
    assert_eq!(
        get_by_nonce(pool, c1.claim_nonce).await?.unwrap().status,
        ClaimStatus::Cancelled
    );
    assert_eq!(
        get_by_nonce(pool, d2.claim_nonce).await?.unwrap().status,
        ClaimStatus::Completed
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_competing_enrollments_admit_exactly_one_winner() -> TestResult {
    let Some(test_db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;
    let (sbx, exec_1) = seed_sbx(pool, node_a, &k8s_a, SandboxLifecycle::Started, 1).await?;

    let mut gate_tx = pool.begin().await?;
    let gate_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *gate_tx)
        .await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sbx)
        .fetch_one(&mut *gate_tx)
        .await?;

    let spawn = |owner: &'static str, wave: &'static str| {
        let p = pool.clone();
        tokio::spawn(async move {
            let mut req = enroll_req(sbx, node_a, exec_1, 1);
            req.owner_id = owner;
            req.wave_id = wave;
            run_tx!(&p, |tx| enroll(&mut *tx, &req).await)
        })
    };
    let (ta, tb) = (spawn("owner-a", "wave-a"), spawn("owner-b", "wave-b"));

    // Postgres chains tuple-lock waiters; wait for both waiters and verify `gate_pid` heads the queue.
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    while sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND cardinality(pg_blocking_pids(pid)) > 0"
    ))
    .fetch_one(pool)
    .await?
        < 2
    {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for competing enrollments");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_blocked(pool, gate_pid).await?;
    gate_tx.rollback().await?;

    let (ra, rb) = tokio::join!(ta, tb);
    let (mut wins, mut conflicts) = (0, 0);
    for res in [ra.unwrap(), rb.unwrap()] {
        match res {
            Ok(EnrollOutcome::Enrolled(c)) => {
                assert_eq!(c.claim_generation, ClaimGeneration::new(1)?);
                wins += 1;
            }
            std::result::Result::Err(Err::AlreadyClaimed { .. }) => conflicts += 1,
            other => panic!("unexpected competing enroll outcome: {other:?}"),
        }
    }
    assert_eq!((wins, conflicts), (1, 1));
    assert!(get_active(pool, sbx).await?.is_some());
    Ok(())
}

/// RACE PROOF 1: Concurrent local idle auto-suspend `BeginArtifactBackup`
/// (`creating` full suspend snapshot holding FK `FOR KEY SHARE` on `sandboxes`)
/// serializes `enroll` (`FOR UPDATE`) and forces `ConcurrentSuspendInProgress`.
#[tokio::test]
async fn race_enroll_vs_concurrent_idle_begin_artifact_backup() -> TestResult {
    let Some(test_db) = try_pg_test_db_with_max_connections(6).await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;
    let (sbx, exec_1) = seed_sbx(pool, node_a, &k8s_a, SandboxLifecycle::Started, 1).await?;

    let mut idle_tx = pool.begin().await?;
    let idle_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *idle_tx)
        .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, source_node_id, local_artifact_id, artifact_kind, artifact_origin, generation)
         VALUES ($1, $2, $3, 'full', 'creating', $4, $5, 'full', 'suspend', 1)"
    ))
    .bind(SnapshotId::new()).bind(sbx).bind(SEED_ORG_ID).bind(node_a).bind(LocalArtifactId::new())
    .execute(&mut *idle_tx)
    .await?;

    let p = pool.clone();
    let task = tokio::spawn(async move {
        let req = enroll_req(sbx, node_a, exec_1, 1);
        run_tx!(&p, |tx| enroll(&mut *tx, &req).await)
    });

    wait_blocked(pool, idle_pid).await?;
    idle_tx.commit().await?;

    assert_err!(task.await.unwrap(), Err::ConcurrentSuspendInProgress(..));
    assert_eq!(get_active(pool, sbx).await?, None);
    Ok(())
}

/// RACE PROOF 2: Local idle auto-suspend completes (`ready_suspend_projection`
/// -> `finalize_suspended_with_captures`) AFTER `enroll` but BEFORE
/// `claim_source_suspend`. Both `claim_source_suspend` and `bind_artifact`
/// reject the unowned/ambiguous suspend, and `cancel` leaves it `suspended`.
#[tokio::test]
async fn race_idle_auto_suspend_after_enroll_rejects_handshake_and_ambiguous_bind() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;
    let (sbx, claim) = setup_claimed(pool, node_a, &k8s_a, SandboxLifecycle::Started).await?;
    let (idle_snap, idle_art) = seed_ready(
        pool,
        sbx,
        node_a,
        1,
        OffsetDateTime::now_utc() + TimeDuration::milliseconds(10),
    )
    .await?;

    let mut proj_tx = pool.begin().await?;
    let candidates = ready_suspend_projection::lock_candidates(&mut *proj_tx, idle_snap).await?;
    assert_eq!(candidates.len(), 1);
    let cand = &candidates[0];
    ingest::finalize_suspended_with_captures(
        &mut *proj_tx,
        &[ingest::SuspendedCaptureFinalizationCandidate {
            sandbox_id: cand.sandbox_id,
            clear_marker: cand.clear_marker,
            published_artifact: None,
            published_execution_identity: None,
            captured_artifact: cand.captured_artifact,
        }],
    )
    .await?;
    proj_tx.commit().await?;

    assert_err!(
        run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &claim.fence())
            .await),
        Err::StaleSourceExecution(..) | Err::InvalidSandboxLifecycle(..)
    );
    assert_err!(
        bind_tx(pool, &claim.fence(), idle_snap, idle_art).await,
        Err::AmbiguousOrUnownedSuspend(..)
    );
    assert!(matches!(
        run_tx!(pool, |tx| cancel(&mut *tx, &claim.fence()).await)?,
        CancelClaimOutcome::Cancelled(_)
    ));
    assert_eq!(crate::get(pool, sbx).await?.unwrap().lifecycle, "suspended");
    assert_eq!(get_active(pool, sbx).await?, None);
    Ok(())
}

/// RACE PROOF 3: Once `claim_source_suspend` commits (`lifecycle = 'suspending'`),
/// a concurrent unowned local idle auto-suspend calling
/// `ready_suspend_projection::lock_candidates` is deterministically locked out.
#[tokio::test]
async fn race_claim_source_suspend_locks_out_unowned_ready_suspend_projection() -> TestResult {
    let Some(test_db) = try_pg_test_db_with_max_connections(6).await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;
    let (sbx, claim) = setup_claimed(pool, node_a, &k8s_a, SandboxLifecycle::Started).await?;

    let mut own_tx = pool.begin().await?;
    let own_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *own_tx)
        .await?;
    let suspend_ts = claim_source_suspend(&mut *own_tx, &claim.fence())
        .await?
        .lifecycle_changed_at();

    let p_idle = pool.clone();
    let idle_task = tokio::spawn(async move {
        let (idle_snap, _) = seed_ready(
            &p_idle,
            sbx,
            node_a,
            1,
            suspend_ts + TimeDuration::milliseconds(5),
        )
        .await?;
        let mut proj_tx = p_idle.begin().await?;
        let candidates =
            ready_suspend_projection::lock_candidates(&mut *proj_tx, idle_snap).await?;
        proj_tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(candidates)
    });

    wait_blocked(pool, own_pid).await?;
    own_tx.commit().await?;

    assert!(
        idle_task.await.unwrap()?.is_empty(),
        "unowned ready_suspend_projection MUST be locked out"
    );
    assert_eq!(
        crate::get(pool, sbx).await?.unwrap().lifecycle,
        "suspending"
    );
    Ok(())
}

/// RACE PROOF 4: Stale execution generation race + non-migration/ambiguous
/// suspend receipt rejection across every ineligible snapshot shape.
#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    let k8s_a = seed_node(pool, node_a).await?;
    let _k8s_b = seed_node(pool, node_b).await?;
    let (sbx, exec_1) = seed_sbx(pool, node_a, &k8s_a, SandboxLifecycle::Started, 1).await?;

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced' WHERE id = $1"
    ))
    .bind(exec_1)
    .execute(pool)
    .await?;
    let exec_2 = seed_exec(pool, sbx, &k8s_a, 2, "running", true).await?;

    let stale_req = enroll_req(sbx, node_a, exec_1, 1);
    assert_err!(
        run_tx!(pool, |tx| enroll(&mut *tx, &stale_req).await),
        Err::StaleSourceExecution(..)
    );

    let fresh_req = enroll_req(sbx, node_a, exec_2, 2);
    let claim = run_tx!(pool, |tx| enroll(&mut *tx, &fresh_req).await)?.into_claim();
    assert_err!(
        bind_tx(
            pool,
            &claim.fence(),
            SnapshotId::new(),
            LocalArtifactId::new()
        )
        .await,
        Err::SourceSuspendNotOwned(..)
    );

    let suspend_ts = run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &claim.fence())
        .await)?
    .lifecycle_changed_at();
    let valid_ts = suspend_ts + TimeDuration::milliseconds(20);
    let base = || SeedSnap::ready_suspend(sbx, node_a, 2, valid_ts);
    let bad_specs = [
        SeedSnap {
            ts: suspend_ts - TimeDuration::seconds(5),
            ..base()
        },
        SeedSnap {
            exec_gen: None,
            ..base()
        },
        SeedSnap {
            exec_gen: Some(1),
            ..base()
        },
        SeedSnap {
            node: node_b,
            ..base()
        },
        SeedSnap {
            origin: Some("snapshot"),
            snap_name: Some("manual-checkpoint"),
            ..base()
        },
        SeedSnap {
            live_loc: false,
            orphan_loc: true,
            ..base()
        },
        SeedSnap {
            state: "creating",
            ts: valid_ts - TimeDuration::milliseconds(5),
            ..base()
        },
    ];
    for spec in bad_specs {
        let (snap, art) = seed_snap(pool, spec).await?;
        assert_err!(
            bind_tx(pool, &claim.fence(), snap, art).await,
            Err::ArtifactNotEligible(..)
        );
    }

    let (good_snap, good_art) = seed_ready(
        pool,
        sbx,
        node_a,
        2,
        valid_ts + TimeDuration::milliseconds(20),
    )
    .await?;
    assert!(matches!(
        bind_tx(pool, &claim.fence(), good_snap, good_art).await?,
        BindArtifactOutcome::Bound(_)
    ));
    Ok(())
}

#[tokio::test]
async fn release_uncommitted_source_suspend_reverts_only_before_backup_registration() -> TestResult
{
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;

    // Case 1: Pre-RPC abort before any snapshot registers reverts to `paused` and cancels.
    let (sbx_1, c1) = setup_claimed(pool, node_a, &k8s_a, SandboxLifecycle::Paused).await?;
    run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c1.fence()).await)?;
    assert_eq!(
        crate::get(pool, sbx_1).await?.unwrap().lifecycle,
        "suspending"
    );
    assert!(matches!(
        run_tx!(pool, |tx| release_uncommitted_source_suspend_and_cancel(
            &mut *tx,
            &c1.fence()
        )
        .await)?,
        CancelClaimOutcome::Cancelled(_)
    ));
    assert_eq!(crate::get(pool, sbx_1).await?.unwrap().lifecycle, "paused");
    assert_eq!(get_active(pool, sbx_1).await?, None);

    // Case 2: Once a backup snapshot registers, revert is refused.
    let (sbx_2, c2) = setup_claimed(pool, node_a, &k8s_a, SandboxLifecycle::Started).await?;
    let ts_2 = run_tx!(pool, |tx| claim_source_suspend(&mut *tx, &c2.fence()).await)?
        .lifecycle_changed_at();
    seed_snap(
        pool,
        SeedSnap {
            state: "creating",
            live_loc: false,
            ..SeedSnap::ready_suspend(sbx_2, node_a, 1, ts_2 + TimeDuration::milliseconds(5))
        },
    )
    .await?;
    assert_err!(
        run_tx!(pool, |tx| release_uncommitted_source_suspend_and_cancel(
            &mut *tx,
            &c2.fence()
        )
        .await),
        Err::ConcurrentSuspendInProgress(..)
    );
    assert_eq!(
        crate::get(pool, sbx_2).await?.unwrap().lifecycle,
        "suspending"
    );
    Ok(())
}

#[tokio::test]
async fn preserves_v1_evacuation_markers_and_rejects_enrollment_collision() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;

    let node_a = NodeId::new();
    let k8s_a = seed_node(pool, node_a).await?;

    let (sbx_v1, exec_v1) = seed_sbx(pool, node_a, &k8s_a, SandboxLifecycle::Started, 1).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(sbx_v1)
    .execute(pool)
    .await?;

    let req = enroll_req(sbx_v1, node_a, exec_v1, 1);
    assert_err!(
        run_tx!(pool, |tx| enroll(&mut *tx, &req).await),
        Err::EvacuationMarkerActive(..)
    );
    let marker: Option<String> = sqlx::query_scalar(sql!(
        "SELECT evacuation_restore_target FROM sandboxes WHERE id = $1"
    ))
    .bind(sbx_v1)
    .fetch_one(pool)
    .await?;
    assert_eq!(marker.as_deref(), Some("started"));

    let sbx_v1_susp = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, placement_changed_at, network_policy_generation, evacuation_restore_target)
         VALUES ($1, $2, $3, $4, 'suspended', 'unplaced', NOW(), 1, 'started')"
    ))
    .bind(sbx_v1_susp).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    seed_ready(pool, sbx_v1_susp, node_a, 1, OffsetDateTime::now_utc()).await?;

    let pending = evacuation_restores::pending(pool, true).await?;
    assert!(
        pending.iter().any(|row| row.id == sbx_v1_susp),
        "v1 evacuation restore query must remain unchanged"
    );
    Ok(())
}
