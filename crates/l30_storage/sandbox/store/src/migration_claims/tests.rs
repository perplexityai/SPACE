use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDb, try_pg_test_db_with_max_connections,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as Lc};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::{Duration as TimeDuration, OffsetDateTime};
use uuid::Uuid;

use super::{
    BindArtifactOutcome as BindOut, CancelClaimOutcome as CancelOut, ClaimStatus as St,
    CompleteClaimOutcome as DoneOut, EnrollOutcome as EnOut, MigrationClaimError as Err,
    OperationAdmission as Adm, SourceLifecycle as SrcLc, SourceSuspendOwnership as Own, *,
};
use crate::{evacuation_restores, ingest, ready_suspend_projection, suspend};

const LOCK_WAIT: Duration = Duration::from_secs(5);
fn ms(n: i64) -> TimeDuration {
    TimeDuration::milliseconds(n)
}
fn sec(n: i64) -> TimeDuration {
    TimeDuration::seconds(n)
}
async fn pg_pid(ex: impl sqlx::PgExecutor<'_>) -> TestResult<i32> {
    Ok(sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(ex)
        .await?)
}

macro_rules! run_tx {
    ($db:expr, |$tx:ident| $body:expr) => {{
        let mut $tx = ($db).begin().await?;
        let res = $body;
        if res.is_ok() {
            $tx.commit().await?;
        } else {
            $tx.rollback().await?;
        }
        res
    }};
}

macro_rules! fx_or_skip {
    () => {
        fx_or_skip!(4)
    };
    ($n:expr) => {
        match Fx::open($n).await? {
            Some(fx) => fx,
            None => return Ok(()),
        }
    };
}

macro_rules! assert_ok {
    ($e:expr, $p:pat $(if $g:expr)?) => {
        match $e { $p $(if $g)? => {} o => panic!("expected {}, got {o:?}", stringify!($p)) }
    };
}

macro_rules! assert_err {
    ($e:expr, $p:pat $(if $g:expr)?) => {
        match $e { std::result::Result::Err($p) $(if $g)? => {} o => panic!("expected Err({}), got {o:?}", stringify!($p)) }
    };
}

fn assert_status_err<T: std::fmt::Debug>(res: Result<T, Err>, expected: St) {
    assert_err!(res, Err::InvalidClaimStatus { actual, .. } if actual == expected);
}

fn req<'a>(sbx: SandboxId, node: NodeId, exec: Uuid, g: i64) -> EnrollClaimRequest<'a> {
    req_gen(sbx, node, exec, g, 1)
}

fn req_gen<'a>(
    sbx: SandboxId,
    node: NodeId,
    exec: Uuid,
    g: i64,
    cg: i64,
) -> EnrollClaimRequest<'a> {
    EnrollClaimRequest {
        claim_nonce: Uuid::now_v7(),
        sandbox_id: sbx,
        expected_claim_generation: ClaimGeneration::new(cg).expect("positive"),
        campaign_id: "rollout-2026-12",
        wave_id: "wave-1",
        owner_id: "controller-a",
        source_node_id: node,
        source_execution_id: exec,
        source_execution_generation: ExecutionGeneration::new(g).expect("positive"),
        preferred_cohort: None,
    }
}

struct TestNode {
    id: NodeId,
    k8s: String,
}

#[derive(Clone, Copy)]
struct Snap {
    sbx: SandboxId,
    node: NodeId,
    state: &'static str,
    origin: Option<&'static str>,
    name: Option<&'static str>,
    g: Option<i64>,
    nonce: Option<Uuid>,
    art: Option<LocalArtifactId>,
    ts: OffsetDateTime,
    /// `None` = no location row, `Some(false)` = live, `Some(true)` = orphaned.
    storage: Option<bool>,
}

impl Snap {
    fn new(sbx: SandboxId, node: NodeId, g: i64, ts: OffsetDateTime, nonce: Option<Uuid>) -> Self {
        Self {
            sbx,
            node,
            state: "ready",
            origin: Some("suspend"),
            name: None,
            g: Some(g),
            nonce,
            art: None,
            ts,
            storage: Some(false),
        }
    }
    fn creating(mut self) -> Self {
        self.state = "creating";
        self.storage = None;
        self
    }
    fn with(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
    async fn insert(
        self,
        ex: &mut sqlx::PgConnection,
    ) -> TestResult<(SnapshotId, LocalArtifactId)> {
        let (snap, art) = (SnapshotId::new(), self.art.unwrap_or_default());
        let q = sql!(
            "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, timestamp, source_node_id, \
             local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, generation, \
             migration_claim_nonce) VALUES ($1,$2,$3,'full',$4,$5,$6,$7,'full',$8,$9,$10,$11)"
        );
        sqlx::query(q)
            .bind(snap)
            .bind(self.sbx)
            .bind(SEED_ORG_ID)
            .bind(self.state)
            .bind(self.ts)
            .bind(self.node)
            .bind(art)
            .bind(self.origin)
            .bind(self.name)
            .bind(self.g)
            .bind(self.nonce)
            .execute(&mut *ex)
            .await?;
        if let Some(orphaned) = self.storage {
            let ql = sql!(
                "INSERT INTO snapshot_storage_locations (snapshot_id, org_id, storage_connection_string, orphaned_at) \
                 VALUES ($1,$2,$3,$4)"
            );
            sqlx::query(ql)
                .bind(snap)
                .bind(SEED_ORG_ID)
                .bind(format!("s3://test-bucket/snapshots/{snap}"))
                .bind(orphaned.then(OffsetDateTime::now_utc))
                .execute(&mut *ex)
                .await?;
        }
        Ok((snap, art))
    }
    async fn insert_pool(self, pool: &PgPool) -> TestResult<(SnapshotId, LocalArtifactId)> {
        let mut conn = pool.acquire().await?;
        self.insert(&mut conn).await
    }
}

struct Fx {
    test_db: TestDb,
    db: Db,
}

impl Fx {
    async fn open(max: u32) -> TestResult<Option<Self>> {
        Ok(try_pg_test_db_with_max_connections(max)
            .await?
            .map(|test_db| {
                let db = Db::from(test_db.pool.clone());
                Self { test_db, db }
            }))
    }
    fn pool(&self) -> &PgPool {
        &self.test_db.pool
    }
    fn db(&self) -> &Db {
        &self.db
    }
    async fn node(&self) -> TestResult<TestNode> {
        let id = NodeId::new();
        insert_ready_worker_node(self.pool(), id).await?;
        let k8s = format!("k8s-node-{id}");
        let q = sql!(
            "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1,$2,$3) \
             ON CONFLICT (node_id) DO UPDATE SET k8s_node_name = EXCLUDED.k8s_node_name"
        );
        sqlx::query(q)
            .bind(id)
            .bind(&k8s)
            .bind(format!("uid-{id}"))
            .execute(self.pool())
            .await?;
        Ok(TestNode { id, k8s })
    }
    async fn exec(&self, sbx: SandboxId, n: &TestNode, g: i64) -> TestResult<Uuid> {
        let id = Uuid::now_v7();
        let q = sql!(
            "INSERT INTO sandbox_k8s_executions (id, sandbox_id, generation, pod_name, pod_namespace, \
             pod_uid, k8s_node_name, state, active) VALUES ($1,$2,$3,$4,'sandboxes',$5,$6,'running',TRUE)"
        );
        sqlx::query(q)
            .bind(id)
            .bind(sbx)
            .bind(g)
            .bind(format!("pod-{sbx}-{g}"))
            .bind(format!("pod-uid-{sbx}-{g}"))
            .bind(&n.k8s)
            .execute(self.pool())
            .await?;
        Ok(id)
    }
    async fn sbx(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, Uuid)> {
        let sbx = SandboxId::new();
        let q = sql!(
            "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, \
             active_node_id, placement_changed_at, network_policy_generation) \
             VALUES ($1,$2,$3,$4,$5,'placed',$6,NOW(),1)"
        );
        sqlx::query(q)
            .bind(sbx)
            .bind(SEED_USER_ID)
            .bind(SEED_ORG_ID)
            .bind(SubstrateKind::Kubernetes)
            .bind(lc.as_str())
            .bind(n.id)
            .execute(self.pool())
            .await?;
        Ok((sbx, self.exec(sbx, n, 1).await?))
    }
    async fn claimed(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, MigrationClaim)> {
        let (sbx, exec) = self.sbx(n, lc).await?;
        Ok((
            sbx,
            self.enroll(&req(sbx, n.id, exec, 1)).await?.into_claim(),
        ))
    }
    async fn enroll(&self, r: &EnrollClaimRequest<'_>) -> Result<EnOut, Err> {
        run_tx!(&self.db, |tx| enroll(&mut tx, r).await)
    }
    async fn auth(&self, sbx: SandboxId, f: Option<&ClaimFence<'_>>) -> Result<Adm, Err> {
        run_tx!(&self.db, |tx| authorize_operation(&mut tx, sbx, f).await)
    }
    async fn suspend(&self, f: &ClaimFence<'_>) -> Result<Own, Err> {
        run_tx!(&self.db, |tx| claim_source_suspend(&mut tx, f).await)
    }
    async fn bind(
        &self,
        f: &ClaimFence<'_>,
        s: SnapshotId,
        a: LocalArtifactId,
    ) -> Result<BindOut, Err> {
        let r = BindArtifactRequest {
            snapshot_id: s,
            local_artifact_id: a,
        };
        run_tx!(&self.db, |tx| bind_artifact(&mut tx, f, &r).await)
    }
    async fn complete(
        &self,
        f: &ClaimFence<'_>,
        n: NodeId,
        e: Uuid,
        fb: bool,
    ) -> Result<DoneOut, Err> {
        let r = CompleteClaimRequest {
            destination_node_id: n,
            destination_execution_id: e,
            used_fallback: fb,
        };
        run_tx!(&self.db, |tx| complete(&mut tx, f, &r).await)
    }
    async fn cancel(&self, f: &ClaimFence<'_>) -> Result<CancelOut, Err> {
        run_tx!(&self.db, |tx| cancel(&mut tx, f).await)
    }
    async fn release(&self, f: &ClaimFence<'_>) -> Result<CancelOut, Err> {
        run_tx!(&self.db, |tx| {
            release_uncommitted_source_suspend_and_cancel(&mut tx, f).await
        })
    }
    async fn lc(&self, sbx: SandboxId) -> TestResult<String> {
        Ok(crate::get(self.pool(), sbx).await?.unwrap().lifecycle)
    }
    async fn del_sbx(&self, sbx: SandboxId) -> sqlx::Result<()> {
        sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
            .bind(sbx)
            .execute(self.pool())
            .await?;
        Ok(())
    }
    async fn snap(&self, p: Snap) -> TestResult<(SnapshotId, LocalArtifactId)> {
        p.insert_pool(self.pool()).await
    }
    async fn bind_finalize(
        &self,
        c: &MigrationClaim,
        ts: OffsetDateTime,
    ) -> TestResult<(MigrationClaim, SnapshotId, LocalArtifactId)> {
        let g = c.source_execution_generation.get();
        let p = Snap::new(
            c.sandbox_id,
            c.source_node_id,
            g,
            ts + ms(10),
            Some(c.claim_nonce),
        );
        let (snap, art) = self.snap(p).await?;
        let mut tx = self.db().begin().await?;
        let r = BindArtifactRequest {
            snapshot_id: snap,
            local_artifact_id: art,
        };
        let BindOut::Bound(b) = bind_artifact(&mut tx, &c.fence(), &r).await? else {
            panic!("Bound");
        };
        suspend::finalize_with_committed_artifact(&mut tx, c.sandbox_id, art, ArtifactKind::Full)
            .await?;
        tx.commit().await?;
        Ok((b, snap, art))
    }
    async fn restore(&self, sbx: SandboxId, n: &TestNode, lc: SrcLc, g: i64) -> TestResult<Uuid> {
        let exec = self.exec(sbx, n, g).await?;
        let q = sql!(
            "UPDATE sandboxes SET lifecycle=$2, placement='placed', active_node_id=$3, placement_changed_at=NOW() WHERE id=$1"
        );
        sqlx::query(q)
            .bind(sbx)
            .bind(lc.as_str())
            .bind(n.id)
            .execute(self.pool())
            .await?;
        Ok(exec)
    }
    async fn wait_blocked(&self, pid: i32, min: i64) -> TestResult {
        let dl = tokio::time::Instant::now() + LOCK_WAIT;
        // Multiple FOR UPDATE waiters on one tuple queue on the first waiter's
        // tuple lock, so count all lock-waiting backends in this isolated test
        // DB while ensuring at least one is directly blocked by `pid`.
        let q = sql!(
            "SELECT COUNT(*) FILTER (WHERE wait_event_type = 'Lock' AND pid <> $1), \
                    BOOL_OR($1::int = ANY(pg_blocking_pids(pid))) \
               FROM pg_stat_activity WHERE datname = current_database()"
        );
        loop {
            let (n, hit): (i64, Option<bool>) =
                sqlx::query_as(q).bind(pid).fetch_one(self.pool()).await?;
            if n >= min && hit == Some(true) {
                return Ok(());
            }
            assert!(
                tokio::time::Instant::now() < dl,
                "timed out waiting for {min} lock waiters behind pid {pid} (saw {n}, hit={hit:?})"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[test]
fn claim_generation_and_status_validation() {
    for bad in [0, -7] {
        assert_err!(
            ClaimGeneration::new(bad),
            Err::InvalidInput("claim_generation", _)
        );
    }
    assert_eq!(ClaimGeneration::new(3).unwrap().get(), 3);
    assert!(St::Claimed.is_active() && St::Suspending.is_active() && St::ArtifactBound.is_active());
    assert!(St::Completed.is_settled() && St::Cancelled.is_settled());
    assert_eq!(
        (Lc::from(SrcLc::Started), Lc::from(SrcLc::Paused)),
        (Lc::Started, Lc::Paused)
    );
}

#[tokio::test]
async fn full_lifecycle_started_and_paused_with_preferred_and_fallback_completion() -> TestResult {
    let fx = fx_or_skip!();
    let (blue, green, fb) = (fx.node().await?, fx.node().await?, fx.node().await?);
    let p = fx.pool();

    // 1) Started sandbox -> preferred green destination (used_fallback = false).
    let (sbx_1, exec_1) = fx.sbx(&blue, Lc::Started).await?;
    let mut r1 = req(sbx_1, blue.id, exec_1, 1);
    r1.preferred_cohort = Some(("space.example.com/node-group", "worker-green-2"));
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    assert_eq!(
        (c1.status, c1.source_lifecycle, c1.claim_generation.get()),
        (St::Claimed, SrcLc::Started, 1)
    );
    assert!(c1.source_suspend_claimed_at.is_none());
    assert_eq!(get_active(p, sbx_1).await?, Some(c1.clone()));
    assert_eq!(
        latest_claim_generation(p, sbx_1).await?,
        Some(c1.claim_generation)
    );
    assert_ok!(fx.enroll(&r1).await?, EnOut::AlreadyEnrolled(c) if c == c1);

    let other = ClaimFence {
        owner_id: "other-owner",
        ..f1
    };
    for f in [None, Some(&other)] {
        assert_ok!(fx.auth(sbx_1, f).await?, Adm::BlockedByActiveClaim { .. });
    }
    assert_ok!(fx.auth(sbx_1, Some(&f1)).await?, Adm::AuthorizedOwner(_));

    let Own::Claimed {
        claim: s1,
        lifecycle_changed_at: ts_1,
    } = fx.suspend(&f1).await?
    else {
        panic!("Claimed");
    };
    assert_eq!(s1.status, St::Suspending);
    assert!(s1.source_suspend_claimed_at.is_some());
    assert_eq!(list_active_by_status(p, St::Suspending, 10).await?.len(), 1);
    assert_ok!(fx.suspend(&f1).await?, Own::AlreadyOwned { .. });

    // Verify bind_artifact refreshes sandbox_k8s_executions.updated_at.
    let old_ts = OffsetDateTime::now_utc() - TimeDuration::minutes(5);
    let q_set = sql!("UPDATE sandbox_k8s_executions SET updated_at = $2 WHERE id = $1");
    sqlx::query(q_set)
        .bind(exec_1)
        .bind(old_ts)
        .execute(p)
        .await?;
    let (b1, snap_1, art_1) = fx.bind_finalize(&s1, ts_1).await?;
    let q_get = sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE id = $1");
    let new_ts: OffsetDateTime = sqlx::query_scalar(q_get).bind(exec_1).fetch_one(p).await?;
    assert!(new_ts > old_ts, "bind_artifact must refresh updated_at");
    assert_eq!(b1.status, St::ArtifactBound);
    let ab = b1.artifact_binding.as_ref().unwrap();
    assert_eq!((ab.snapshot_id, ab.local_artifact_id), (snap_1, art_1));
    assert_ok!(fx.bind(&f1, snap_1, art_1).await?, BindOut::AlreadyBound(_));
    assert_err!(
        fx.bind(&f1, SnapshotId::new(), LocalArtifactId::new())
            .await,
        Err::IdempotencyConflict(..)
    );
    let by_st = list_active_by_status(p, St::ArtifactBound, 10).await?;
    let by_wave = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", 10).await?;
    let by_node = list_active_for_source_node(p, blue.id, 10).await?;
    assert_eq!((by_st.len(), by_wave.len(), by_node.len()), (1, 1, 1));

    let dst_1 = fx.restore(sbx_1, &green, SrcLc::Started, 2).await?;
    let d1 = fx.complete(&f1, green.id, dst_1, false).await?.into_claim();
    let out = d1.completion.as_ref().unwrap();
    assert_eq!(
        (d1.status, d1.settled_at.is_some(), out.used_fallback),
        (St::Completed, true, false)
    );
    assert_eq!(
        (out.destination_node_id, out.destination_execution_id),
        (green.id, dst_1)
    );
    assert_eq!(get_active(p, sbx_1).await?, None);
    assert_eq!(fx.auth(sbx_1, None).await?, Adm::NoActiveClaim);
    assert_ok!(
        fx.complete(&f1, green.id, dst_1, false).await?,
        DoneOut::AlreadyCompleted(_)
    );
    assert_err!(
        fx.complete(&f1, fb.id, dst_1, true).await,
        Err::IdempotencyConflict(..)
    );

    // 2) Paused sandbox -> compatible blue fallback destination (used_fallback = true).
    let (sbx_2, exec_2) = fx.sbx(&blue, Lc::Paused).await?;
    let mut r2 = req(sbx_2, blue.id, exec_2, 1);
    r2.preferred_cohort = Some(("space.example.com/node-group", "worker-green-2"));
    let c2 = fx.enroll(&r2).await?.into_claim();
    assert_eq!(c2.source_lifecycle, SrcLc::Paused);
    let ts_2 = fx.suspend(&c2.fence()).await?.lifecycle_changed_at();
    let (b2, _, _) = fx.bind_finalize(&c2, ts_2).await?;
    let dst_2 = fx.restore(sbx_2, &fb, SrcLc::Paused, 2).await?;
    let d2 = fx
        .complete(&b2.fence(), fb.id, dst_2, true)
        .await?
        .into_claim();
    let out2 = d2.completion.as_ref().unwrap();
    assert_eq!(
        (out2.destination_node_id, out2.used_fallback),
        (fb.id, true)
    );
    Ok(())
}

#[tokio::test]
async fn monotonic_generations_fencing_rejections_and_no_resurrection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb) = (fx.node().await?, fx.node().await?);
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;
    let p = fx.pool();

    let mut r1 = req(sbx, na.id, exec_1, 1);
    r1.owner_id = "owner-1";
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    assert_eq!(c1.claim_generation.get(), 1);

    let bad_owner = ClaimFence {
        owner_id: "owner-imposter",
        ..f1
    };
    let bad_gen = ClaimFence {
        claim_generation: ClaimGeneration::new(2)?,
        ..f1
    };
    for (bad, wrong_owner) in [(bad_owner, true), (bad_gen, false)] {
        for err in [
            fx.suspend(&bad).await.unwrap_err(),
            fx.bind(&bad, SnapshotId::new(), LocalArtifactId::new())
                .await
                .unwrap_err(),
            fx.cancel(&bad).await.unwrap_err(),
        ] {
            assert!(if wrong_owner {
                matches!(err, Err::WrongOwner(..))
            } else {
                matches!(err, Err::StaleClaimGeneration(..))
            });
        }
    }

    // Active claim protects sandbox from deletion via ON DELETE RESTRICT.
    let del_err = fx.del_sbx(sbx).await.unwrap_err();
    assert_eq!(
        del_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    assert_ok!(fx.cancel(&f1).await?, CancelOut::Cancelled(_));
    assert_ok!(fx.cancel(&f1).await?, CancelOut::AlreadyCancelled(_));
    assert_status_err(fx.enroll(&r1).await, St::Cancelled);
    assert_status_err(fx.suspend(&f1).await, St::Cancelled);

    let mut r2 = req_gen(sbx, na.id, exec_1, 1, 2);
    (r2.wave_id, r2.owner_id) = ("wave-2", "owner-2");
    let c2 = fx.enroll(&r2).await?.into_claim();
    let f2 = c2.fence();
    assert_eq!(c2.claim_generation.get(), 2);
    let ts_2 = fx.suspend(&f2).await?.lifecycle_changed_at();

    assert_err!(fx.cancel(&f2).await, Err::InvalidSandboxLifecycle(..));
    assert_status_err(
        fx.complete(&f2, nb.id, Uuid::now_v7(), false).await,
        St::Suspending,
    );

    let (b2, snap_2, _) = fx.bind_finalize(&c2, ts_2).await?;
    let dst_2 = fx.restore(sbx, &nb, SrcLc::Started, 2).await?;
    let bf = b2.fence();
    for (n, e, fb) in [
        (na.id, dst_2, false),
        (nb.id, exec_1, false),
        (nb.id, dst_2, true),
    ] {
        assert_err!(fx.complete(&bf, n, e, fb).await, Err::InvalidCompletion(..));
    }

    let d2 = fx.complete(&bf, nb.id, dst_2, false).await?.into_claim();
    assert_eq!(d2.status, St::Completed);
    assert_status_err(fx.cancel(&d2.fence()).await, St::Completed);

    let q_loc = sql!("DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1");
    sqlx::query(q_loc).bind(snap_2).execute(p).await?;
    fx.del_sbx(sbx).await?;
    assert_eq!(
        get_by_nonce(p, c1.claim_nonce).await?.unwrap().status,
        St::Cancelled
    );
    assert_eq!(
        get_by_nonce(p, d2.claim_nonce).await?.unwrap().status,
        St::Completed
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_competing_enrollments_admit_exactly_one_winner() -> TestResult {
    let fx = fx_or_skip!(8);
    let na = fx.node().await?;
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;

    let mut gate = fx.pool().begin().await?;
    let gate_pid = pg_pid(&mut *gate).await?;
    let q_lock = sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE");
    sqlx::query(q_lock).bind(sbx).fetch_one(&mut *gate).await?;

    let spawn = |owner: &'static str, wave: &'static str| {
        let (db, node) = (fx.db().clone(), na.id);
        tokio::spawn(async move {
            let mut r = req(sbx, node, exec_1, 1);
            (r.owner_id, r.wave_id) = (owner, wave);
            run_tx!(&db, |tx| enroll(&mut tx, &r).await)
        })
    };
    let (ta, tb) = (spawn("owner-a", "wave-a"), spawn("owner-b", "wave-b"));

    fx.wait_blocked(gate_pid, 2).await?;
    gate.rollback().await?;

    let (ra, rb) = tokio::join!(ta, tb);
    let (mut wins, mut conflicts) = (0, 0);
    for res in [ra.unwrap(), rb.unwrap()] {
        match res {
            Ok(EnOut::Enrolled(c)) => {
                assert_eq!(c.claim_generation.get(), 1);
                wins += 1;
            }
            std::result::Result::Err(Err::AlreadyClaimed { .. }) => conflicts += 1,
            other => panic!("unexpected competing enroll outcome: {other:?}"),
        }
    }
    assert_eq!((wins, conflicts), (1, 1));
    assert!(get_active(fx.pool(), sbx).await?.is_some());

    // Verify `authorize_operation` serializes behind an uncommitted `enroll` on
    // `sandboxes FOR UPDATE` and sees `BlockedByActiveClaim` once `enroll` commits.
    let (sbx2, exec_2) = fx.sbx(&na, Lc::Started).await?;
    let mut en_tx = fx.db().begin().await?;
    let en_pid = pg_pid((&mut en_tx).into_sqlx()).await?;
    enroll(&mut en_tx, &req(sbx2, na.id, exec_2, 1)).await?;
    let db_auth = fx.db().clone();
    let auth_task = tokio::spawn(async move {
        run_tx!(&db_auth, |tx| authorize_operation(&mut tx, sbx2, None)
            .await)
    });
    fx.wait_blocked(en_pid, 1).await?;
    en_tx.commit().await?;
    assert_ok!(auth_task.await.unwrap()?, Adm::BlockedByActiveClaim { .. });
    Ok(())
}

/// RACE PROOF 1: Concurrent local idle auto-suspend `BeginArtifactBackup`
/// (`creating` full suspend snapshot holding FK `FOR KEY SHARE` on `sandboxes`)
/// serializes `enroll` (`FOR UPDATE`) and forces `ConcurrentSuspendInProgress`,
/// including for legacy/mixed-version rows with `generation IS NULL`.
#[tokio::test]
async fn race_enroll_vs_concurrent_idle_begin_artifact_backup() -> TestResult {
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;

    let mut idle = fx.pool().begin().await?;
    let idle_pid = pg_pid(&mut *idle).await?;
    let now = OffsetDateTime::now_utc();
    Snap::new(sbx, na.id, 1, now, None)
        .creating()
        .insert(&mut idle)
        .await?;

    let (db, node) = (fx.db().clone(), na.id);
    let task = tokio::spawn(async move {
        run_tx!(&db, |tx| enroll(&mut tx, &req(sbx, node, exec_1, 1)).await)
    });
    fx.wait_blocked(idle_pid, 1).await?;
    idle.commit().await?;

    assert_err!(task.await.unwrap(), Err::ConcurrentSuspendInProgress(..));
    assert_eq!(get_active(fx.pool(), sbx).await?, None);

    // Legacy/mixed-version `creating` backup with `generation IS NULL` must also block.
    let (sbx_null, exec_null) = fx.sbx(&na, Lc::Started).await?;
    let p_null = Snap::new(sbx_null, na.id, 1, now, None)
        .creating()
        .with(|s| s.g = None);
    fx.snap(p_null).await?;
    assert_err!(
        fx.enroll(&req(sbx_null, na.id, exec_null, 1)).await,
        Err::ConcurrentSuspendInProgress(..)
    );
    Ok(())
}

/// RACE PROOF 2: Local idle auto-suspend completes (`ready_suspend_projection`
/// -> `finalize_suspended_with_captures`) AFTER `enroll` but BEFORE
/// `claim_source_suspend`. Both `claim_source_suspend` and `bind_artifact`
/// reject the unowned/ambiguous suspend, and `cancel` leaves it `suspended`.
#[tokio::test]
async fn race_idle_auto_suspend_after_enroll_rejects_handshake_and_ambiguous_bind() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let f = c.fence();
    let ts = OffsetDateTime::now_utc() + ms(10);
    let (idle_snap, idle_art) = fx.snap(Snap::new(sbx, na.id, 1, ts, None)).await?;

    let mut proj = fx.pool().begin().await?;
    let cands = ready_suspend_projection::lock_candidates(&mut *proj, idle_snap).await?;
    assert_eq!(cands.len(), 1);
    let cand = &cands[0];
    ingest::finalize_suspended_with_captures(
        &mut *proj,
        &[ingest::SuspendedCaptureFinalizationCandidate {
            sandbox_id: cand.sandbox_id,
            clear_marker: cand.clear_marker,
            published_artifact: None,
            published_execution_identity: None,
            captured_artifact: cand.captured_artifact,
        }],
    )
    .await?;
    proj.commit().await?;

    assert_err!(fx.suspend(&f).await, Err::InvalidSandboxLifecycle(..));
    assert_err!(
        fx.bind(&f, idle_snap, idle_art).await,
        Err::AmbiguousOrUnownedSuspend(..)
    );
    assert_ok!(fx.cancel(&f).await?, CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx).await?, "suspended");
    assert_eq!(get_active(fx.pool(), sbx).await?, None);
    Ok(())
}

/// RACE PROOF 3: Once `claim_source_suspend` commits (`status = 'suspending'`),
/// a concurrent local idle auto-suspend registered AFTER `T1` (with
/// `migration_claim_nonce IS NULL`) is both locked out of
/// `ready_suspend_projection::lock_candidates` AND rejected by `bind_artifact`.
#[tokio::test]
async fn race_claim_source_suspend_locks_out_post_t1_idle_projection_and_bind() -> TestResult {
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let f = c.fence();

    let mut own = fx.db().begin().await?;
    let own_pid = pg_pid((&mut own).into_sqlx()).await?;
    let ts = claim_source_suspend(&mut own, &f)
        .await?
        .lifecycle_changed_at();

    let (p, node) = (fx.pool().clone(), na.id);
    let idle_task = tokio::spawn(async move {
        let (snap, art) = Snap::new(sbx, node, 1, ts + ms(5), None)
            .insert_pool(&p)
            .await?;
        let mut proj = p.begin().await?;
        let cands = ready_suspend_projection::lock_candidates(&mut *proj, snap).await?;
        proj.commit().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((snap, art, cands))
    });

    fx.wait_blocked(own_pid, 1).await?;
    own.commit().await?;

    let (idle_snap, idle_art, cands) = idle_task.await.unwrap()?;
    assert!(
        cands.is_empty(),
        "unowned ready_suspend_projection MUST be locked out"
    );
    assert_err!(
        fx.bind(&f, idle_snap, idle_art).await,
        Err::ArtifactNotEligible(_, "snapshot lacks migration_claim_nonce provenance")
    );
    assert_eq!(fx.lc(sbx).await?, "suspending");
    Ok(())
}

/// RACE PROOF 4: Ordinary `suspend::claim` wins between `enroll` and
/// `claim_source_suspend`. Because the claim stays `claimed`, retries,
/// `bind_artifact`, and `release_uncommitted_source_suspend_and_cancel` cannot
/// adopt or revert the unrelated suspend, while `cancel` settles cleanly.
#[tokio::test]
async fn race_ordinary_suspend_claim_after_enroll_is_not_adopted_or_reverted() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let f = c.fence();

    let mut ord = fx.pool().begin().await?;
    let pod = PodUid::try_from(format!("pod-uid-{sbx}-1"))?;
    assert!(
        suspend::claim(
            &mut *ord,
            sbx,
            ExecutionGeneration::new(1)?,
            &pod,
            Lc::Started
        )
        .await?
    );
    ord.commit().await?;
    assert_eq!(fx.lc(sbx).await?, "suspending");

    assert_err!(fx.suspend(&f).await, Err::InvalidSandboxLifecycle(..));
    let ts = OffsetDateTime::now_utc() + ms(10);
    let (snap, art) = fx
        .snap(Snap::new(sbx, na.id, 1, ts, Some(c.claim_nonce)))
        .await?;
    assert_err!(fx.bind(&f, snap, art).await, Err::SourceSuspendNotOwned(..));
    assert_status_err(fx.release(&f).await, St::Claimed);
    assert_eq!(fx.lc(sbx).await?, "suspending");

    assert_ok!(fx.cancel(&f).await?, CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx).await?, "suspending");
    assert_eq!(get_active(fx.pool(), sbx).await?, None);
    Ok(())
}

/// RACE PROOF 5: Stale execution generation + non-migration/ambiguous suspend
/// receipt rejection across every ineligible snapshot shape, including missing
/// or foreign `migration_claim_nonce` and retry uploads whose first capture
/// predated ownership (`capture_registered_at`).
#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb) = (fx.node().await?, fx.node().await?);
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;

    let q_rep =
        sql!("UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced' WHERE id = $1");
    sqlx::query(q_rep).bind(exec_1).execute(fx.pool()).await?;
    let exec_2 = fx.exec(sbx, &na, 2).await?;

    assert_err!(
        fx.enroll(&req(sbx, na.id, exec_1, 1)).await,
        Err::StaleSourceExecution(..)
    );
    let c = fx.enroll(&req(sbx, na.id, exec_2, 2)).await?.into_claim();
    let f = c.fence();
    assert_err!(
        fx.bind(&f, SnapshotId::new(), LocalArtifactId::new()).await,
        Err::SourceSuspendNotOwned(..)
    );

    // Pre-ownership failed backup for `retry_art`; retry upload must be rejected via `capture_registered_at`.
    let retry_art = LocalArtifactId::new();
    let failed_ts = OffsetDateTime::now_utc() - sec(10);
    let pre = Snap::new(sbx, na.id, 2, failed_ts, None).with(|s| {
        (s.state, s.art, s.storage) = ("failed", Some(retry_art), None);
    });
    fx.snap(pre).await?;

    let sus_ts = fx.suspend(&f).await?.lifecycle_changed_at();
    let ok_ts = sus_ts + ms(20);
    let b = Snap::new(sbx, na.id, 2, ok_ts, Some(c.claim_nonce));
    let bad_specs = [
        b.with(|s| s.nonce = None),
        b.with(|s| s.nonce = Some(Uuid::now_v7())),
        b.with(|s| s.art = Some(retry_art)),
        b.with(|s| s.ts = sus_ts - sec(5)),
        b.with(|s| s.g = None),
        b.with(|s| s.g = Some(1)),
        b.with(|s| s.node = nb.id),
        b.with(|s| (s.origin, s.name) = (Some("snapshot"), Some("manual-checkpoint"))),
        b.with(|s| s.storage = Some(true)),
        b.with(|s| (s.state, s.ts) = ("creating", ok_ts - ms(5))),
    ];
    for spec in bad_specs {
        let (snap, art) = fx.snap(spec).await?;
        assert_err!(fx.bind(&f, snap, art).await, Err::ArtifactNotEligible(..));
        if spec.state == "creating" {
            let q = sql!("UPDATE snapshots SET state = 'failed' WHERE id = $1");
            sqlx::query(q).bind(snap).execute(fx.pool()).await?;
        }
    }

    // Late retry of an earlier capture `old_art` (first registered at +5ms,
    // retried ready at +50ms) must lose to `good_snap` (first registered at
    // +20ms) under `suspend_snapshot_is_current_capture`.
    let old_art = LocalArtifactId::new();
    let old_fail = b.with(|s| {
        (s.state, s.art, s.ts, s.storage) = ("failed", Some(old_art), ok_ts + ms(5), None);
    });
    fx.snap(old_fail).await?;
    let (good_snap, good_art) = fx.snap(b.with(|s| s.ts = ok_ts + ms(20))).await?;
    let late = b.with(|s| (s.art, s.ts) = (Some(old_art), ok_ts + ms(50)));
    let (late_retry_snap, _) = fx.snap(late).await?;
    assert_err!(
        fx.bind(&f, late_retry_snap, old_art).await,
        Err::ArtifactNotEligible(
            _,
            "snapshot is not the sandbox's current full suspend capture"
        )
    );
    assert_ok!(fx.bind(&f, good_snap, good_art).await?, BindOut::Bound(_));
    Ok(())
}

#[tokio::test]
async fn release_uncommitted_source_suspend_reverts_only_before_backup_registration() -> TestResult
{
    let fx = fx_or_skip!();
    let na = fx.node().await?;

    let (sbx_1, c1) = fx.claimed(&na, Lc::Paused).await?;
    let f1 = c1.fence();
    fx.suspend(&f1).await?;
    assert_eq!(fx.lc(sbx_1).await?, "suspending");
    assert_ok!(fx.release(&f1).await?, CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx_1).await?, "paused");
    assert_eq!(get_active(fx.pool(), sbx_1).await?, None);

    let (sbx_2, c2) = fx.claimed(&na, Lc::Started).await?;
    let f2 = c2.fence();
    let ts_2 = fx.suspend(&f2).await?.lifecycle_changed_at();
    let creating = Snap::new(sbx_2, na.id, 1, ts_2 + ms(5), Some(c2.claim_nonce))
        .creating()
        .with(|s| s.g = None);
    fx.snap(creating).await?;
    assert_err!(fx.release(&f2).await, Err::ConcurrentSuspendInProgress(..));
    assert_eq!(fx.lc(sbx_2).await?, "suspending");
    Ok(())
}

#[tokio::test]
async fn mutating_verbs_reject_non_read_committed_isolation() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c1) = fx.claimed(&na, Lc::Started).await?;
    let (f1, r) = (c1.fence(), req(sbx, na.id, c1.source_execution_id, 1));
    let br = BindArtifactRequest {
        snapshot_id: SnapshotId::new(),
        local_artifact_id: LocalArtifactId::new(),
    };
    let cr = CompleteClaimRequest {
        destination_node_id: NodeId::new(),
        destination_execution_id: Uuid::now_v7(),
        used_fallback: false,
    };
    for iso in ["REPEATABLE READ", "SERIALIZABLE"] {
        let mut tx = fx.db().begin().await?;
        let stmt = format!("SET TRANSACTION ISOLATION LEVEL {iso}");
        sqlx::query(sqlx::AssertSqlSafe(stmt.as_str()))
            .execute((&mut tx).into_sqlx())
            .await?;
        for e in [
            authorize_operation(&mut tx, sbx, None).await.unwrap_err(),
            enroll(&mut tx, &r).await.unwrap_err(),
            claim_source_suspend(&mut tx, &f1).await.unwrap_err(),
            bind_artifact(&mut tx, &f1, &br).await.unwrap_err(),
            complete(&mut tx, &f1, &cr).await.unwrap_err(),
            cancel(&mut tx, &f1).await.unwrap_err(),
            release_uncommitted_source_suspend_and_cancel(&mut tx, &f1)
                .await
                .unwrap_err(),
        ] {
            assert!(
                matches!(e, Err::UnsupportedTransactionIsolation(_)),
                "{e:?}"
            );
        }
        tx.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
async fn prune_settled_preserves_live_generation_monotonicity_and_clears_deleted_sandboxes()
-> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let p = fx.pool();

    // 1) Live sandbox with two old settled claims (gen 1 & gen 2): only gen 1 prunes.
    let (live_sbx, live_exec) = fx.sbx(&na, Lc::Started).await?;
    let r1 = req_gen(live_sbx, na.id, live_exec, 1, 1);
    let c1 = fx.enroll(&r1).await?.into_claim();
    fx.cancel(&c1.fence()).await?;
    let c2 = fx
        .enroll(&req_gen(live_sbx, na.id, live_exec, 1, 2))
        .await?
        .into_claim();
    fx.cancel(&c2.fence()).await?;

    // 2) Tombstoned sandbox (`lifecycle = 'deleted'`): all settled rows prune.
    let (tomb_sbx, ct) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&ct.fence()).await?;
    let q_tomb = sql!(
        "UPDATE sandboxes SET lifecycle='deleted', placement='unplaced', active_node_id=NULL WHERE id=$1"
    );
    sqlx::query(q_tomb).bind(tomb_sbx).execute(p).await?;

    // 3) Hard-deleted sandbox: all settled rows prune.
    let (gone_sbx, cg) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&cg.fence()).await?;
    fx.del_sbx(gone_sbx).await?;

    // 4) Active claim must never be pruned.
    let (_, act_c) = fx.claimed(&na, Lc::Started).await?;

    let cutoff = OffsetDateTime::now_utc() + TimeDuration::minutes(1);
    assert_eq!(prune_settled(p, cutoff, 100).await?, 3);
    assert_eq!(get_by_nonce(p, c1.claim_nonce).await?, None);
    assert!(get_by_nonce(p, c2.claim_nonce).await?.is_some());
    assert_eq!(get_by_nonce(p, ct.claim_nonce).await?, None);
    assert_eq!(get_by_nonce(p, cg.claim_nonce).await?, None);
    assert!(get_by_nonce(p, act_c.claim_nonce).await?.is_some());

    // Delayed replay of pruned gen-1 request is rejected by expected_claim_generation.
    assert_err!(
        fx.enroll(&r1).await,
        Err::StaleClaimGeneration(n, g_exp, g_next)
            if n == r1.claim_nonce && g_exp.get() == 1 && g_next.get() == 3
    );

    // Subsequent enrollment with expected generation 3 succeeds cleanly.
    let c3 = fx
        .enroll(&req_gen(live_sbx, na.id, live_exec, 1, 3))
        .await?
        .into_claim();
    assert_eq!(c3.claim_generation.get(), 3);
    Ok(())
}

#[tokio::test]
async fn preserves_v1_evacuation_markers_and_rejects_enrollment_collision() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let p = fx.pool();

    let (sbx_v1, exec_v1) = fx.sbx(&na, Lc::Started).await?;
    let q_v1 = sql!("UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1");
    sqlx::query(q_v1).bind(sbx_v1).execute(p).await?;
    assert_err!(
        fx.enroll(&req(sbx_v1, na.id, exec_v1, 1)).await,
        Err::EvacuationMarkerActive(..)
    );
    let q_m = sql!("SELECT evacuation_restore_target FROM sandboxes WHERE id = $1");
    let marker: Option<String> = sqlx::query_scalar(q_m).bind(sbx_v1).fetch_one(p).await?;
    assert_eq!(marker.as_deref(), Some("started"));

    let (sbx_susp, _) = fx.sbx(&na, Lc::Suspended).await?;
    let q_susp = sql!(
        "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL, \
         evacuation_restore_target='started' WHERE id=$1"
    );
    sqlx::query(q_susp).bind(sbx_susp).execute(p).await?;
    fx.snap(Snap::new(
        sbx_susp,
        na.id,
        1,
        OffsetDateTime::now_utc(),
        None,
    ))
    .await?;
    let pending = evacuation_restores::pending(p, true).await?;
    assert!(
        pending.iter().any(|row| row.id == sbx_susp),
        "v1 evacuation restore query unchanged"
    );
    Ok(())
}
