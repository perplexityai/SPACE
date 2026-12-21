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
use crate::{
    evacuation_restores, ingest, k8s_executions, ready_suspend_projection, suspend, suspend_reads,
};

const LOCK_WAIT: Duration = Duration::from_secs(5);
fn ms(n: i64) -> TimeDuration {
    TimeDuration::milliseconds(n)
}
fn sec(n: i64) -> TimeDuration {
    TimeDuration::seconds(n)
}
fn pod_uid(sbx: SandboxId, g: i64) -> PodUid {
    PodUid::parse(format!("pod-uid-{sbx}-{g}")).unwrap()
}
async fn pg_pid(ex: impl sqlx::PgExecutor<'_>) -> TestResult<i32> {
    let q = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"));
    Ok(q.fetch_one(ex).await?)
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
fn req<'a>(sbx: SandboxId, n: NodeId, ex: Uuid, g: i64, p: &'a PodUid) -> EnrollClaimRequest<'a> {
    req_gen(sbx, n, ex, g, p, 1)
}
fn req_gen<'a>(
    sbx: SandboxId,
    node: NodeId,
    exec: Uuid,
    g: i64,
    pod: &'a PodUid,
    cg: i64,
) -> EnrollClaimRequest<'a> {
    EnrollClaimRequest {
        claim_nonce: Uuid::now_v7(),
        sandbox_id: sbx,
        expected_claim_generation: ClaimGeneration::new(cg).unwrap(),
        campaign_id: "rollout-2026-12",
        wave_id: "wave-1",
        owner_id: "controller-a",
        source_node_id: node,
        source_execution_id: exec,
        source_execution_generation: ExecutionGeneration::new(g).unwrap(),
        source_pod_uid: pod,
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
    fn for_claim(c: &MigrationClaim, ts: OffsetDateTime) -> Self {
        let g = c.source_execution_generation.get();
        Self::new(c.sandbox_id, c.source_node_id, g, ts, Some(c.claim_nonce))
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
        let q = sqlx::query(q)
            .bind(snap)
            .bind(self.sbx)
            .bind(SEED_ORG_ID)
            .bind(self.state);
        let q = q
            .bind(self.ts)
            .bind(self.node)
            .bind(art)
            .bind(self.origin)
            .bind(self.name);
        q.bind(self.g).bind(self.nonce).execute(&mut *ex).await?;
        if let Some(orphaned) = self.storage {
            let ql = sql!(
                "INSERT INTO snapshot_storage_locations (snapshot_id, org_id, storage_connection_string, orphaned_at) \
                 VALUES ($1,$2,$3,$4)"
            );
            let uri = format!("s3://test-bucket/snapshots/{snap}");
            let orph = orphaned.then(OffsetDateTime::now_utc);
            let ql = sqlx::query(ql)
                .bind(snap)
                .bind(SEED_ORG_ID)
                .bind(uri)
                .bind(orph);
            ql.execute(&mut *ex).await?;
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
        let Some(test_db) = try_pg_test_db_with_max_connections(max).await? else {
            return Ok(None);
        };
        let db = Db::from(test_db.pool.clone());
        Ok(Some(Self { test_db, db }))
    }
    fn pool(&self) -> &PgPool {
        &self.test_db.pool
    }
    fn db(&self) -> &Db {
        &self.db
    }
    async fn exec_sbx(&self, q: &'static str, id: SandboxId) -> TestResult {
        let q = sqlx::query(sqlx::AssertSqlSafe(q)).bind(id);
        q.execute(self.pool()).await?;
        Ok(())
    }
    async fn node(&self) -> TestResult<TestNode> {
        let id = NodeId::new();
        insert_ready_worker_node(self.pool(), id).await?;
        let (k8s, uid) = (format!("k8s-node-{id}"), format!("uid-{id}"));
        let q = sql!(
            "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1,$2,$3) \
             ON CONFLICT (node_id) DO UPDATE SET k8s_node_name = EXCLUDED.k8s_node_name"
        );
        let q = sqlx::query(q).bind(id).bind(&k8s).bind(uid);
        q.execute(self.pool()).await?;
        Ok(TestNode { id, k8s })
    }
    async fn exec(&self, sbx: SandboxId, n: &TestNode, g: i64) -> TestResult<Uuid> {
        let id = Uuid::now_v7();
        let (pn, pu) = (format!("pod-{sbx}-{g}"), format!("pod-uid-{sbx}-{g}"));
        let q = sql!(
            "INSERT INTO sandbox_k8s_executions (id, sandbox_id, generation, pod_name, pod_namespace, \
             pod_uid, k8s_node_name, state, active) VALUES ($1,$2,$3,$4,'sandboxes',$5,$6,'running',TRUE)"
        );
        let q = sqlx::query(q)
            .bind(id)
            .bind(sbx)
            .bind(g)
            .bind(pn)
            .bind(pu)
            .bind(&n.k8s);
        q.execute(self.pool()).await?;
        Ok(id)
    }
    async fn sbx(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, Uuid)> {
        let sbx = SandboxId::new();
        let q = sql!(
            "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, \
             active_node_id, placement_changed_at, network_policy_generation) \
             VALUES ($1,$2,$3,$4,$5,'placed',$6,NOW(),1)"
        );
        let q = sqlx::query(q)
            .bind(sbx)
            .bind(SEED_USER_ID)
            .bind(SEED_ORG_ID);
        let q = q
            .bind(SubstrateKind::Kubernetes)
            .bind(lc.as_str())
            .bind(n.id);
        q.execute(self.pool()).await?;
        Ok((sbx, self.exec(sbx, n, 1).await?))
    }
    async fn claimed(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, MigrationClaim)> {
        let (sbx, exec) = self.sbx(n, lc).await?;
        let p = pod_uid(sbx, 1);
        let c = self
            .enroll(&req(sbx, n.id, exec, 1, &p))
            .await?
            .into_claim();
        Ok((sbx, c))
    }
    async fn enroll(&self, r: &EnrollClaimRequest<'_>) -> Result<EnOut, Err> {
        run_tx!(&self.db, |tx| enroll(&mut tx, r).await)
    }
    async fn auth(&self, sbx: SandboxId, f: Option<&ClaimFence<'_>>) -> Result<Adm, Err> {
        run_tx!(&self.db, |tx| authorize_operation(&mut tx, sbx, f).await)
    }
    async fn suspend(&self, f: &ClaimFence<'_>) -> Result<Own, Err> {
        let pod = pod_uid(f.sandbox_id, 1);
        run_tx!(&self.db, |tx| claim_source_suspend(&mut tx, f, &pod).await)
    }
    async fn bind(
        &self,
        f: &ClaimFence<'_>,
        s: SnapshotId,
        a: LocalArtifactId,
    ) -> Result<BindOut, Err> {
        self.bind_p(f, s, a, &pod_uid(f.sandbox_id, 1)).await
    }
    async fn bind_p(
        &self,
        f: &ClaimFence<'_>,
        s: SnapshotId,
        a: LocalArtifactId,
        pod: &PodUid,
    ) -> Result<BindOut, Err> {
        let r = BindArtifactRequest {
            snapshot_id: s,
            local_artifact_id: a,
            expected_source_pod_uid: pod,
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
        let pod = pod_uid(f.sandbox_id, 1);
        run_tx!(&self.db, |tx| {
            release_uncommitted_source_suspend_and_cancel(&mut tx, f, &pod).await
        })
    }
    async fn lc(&self, sbx: SandboxId) -> TestResult<String> {
        Ok(crate::get(self.pool(), sbx).await?.unwrap().lifecycle)
    }
    async fn del_sbx(&self, sbx: SandboxId) -> sqlx::Result<()> {
        let q = sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1")).bind(sbx);
        q.execute(self.pool()).await?;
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
        let pod = pod_uid(c.sandbox_id, c.source_execution_generation.get());
        let (snap, art) = self.snap(Snap::for_claim(c, ts + ms(10))).await?;
        let mut tx = self.db().begin().await?;
        let r = BindArtifactRequest {
            snapshot_id: snap,
            local_artifact_id: art,
            expected_source_pod_uid: &pod,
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
        let q = sqlx::query(q).bind(sbx).bind(lc.as_str()).bind(n.id);
        q.execute(self.pool()).await?;
        Ok(exec)
    }
    async fn wait_blocked(&self, pid: i32, min: i64) -> TestResult {
        let dl = tokio::time::Instant::now() + LOCK_WAIT;
        // Multiple FOR UPDATE waiters on one tuple queue on the first waiter's tuple lock;
        // count all lock-waiting backends in this test DB while checking `pid` blocks at least one.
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
                "timed out behind pid {pid} ({n}, {hit:?})"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[test]
fn claim_generation_and_status_validation() {
    for bad in [0, -7] {
        let r = ClaimGeneration::new(bad);
        assert_err!(r, Err::InvalidInput("claim_generation", _));
    }
    assert_eq!(ClaimGeneration::new(3).unwrap().get(), 3);
    assert!(St::Claimed.is_active() && St::Suspending.is_active() && St::ArtifactBound.is_active());
    assert!(St::Completed.is_settled() && St::Cancelled.is_settled());
    let lcs = (Lc::from(SrcLc::Started), Lc::from(SrcLc::Paused));
    assert_eq!(lcs, (Lc::Started, Lc::Paused));
}

#[tokio::test]
async fn full_lifecycle_started_and_paused_with_preferred_and_fallback_completion() -> TestResult {
    let fx = fx_or_skip!();
    let (blue, green, fb) = (fx.node().await?, fx.node().await?, fx.node().await?);
    let p = fx.pool();

    // 1) Started sandbox -> preferred green destination (used_fallback = false).
    let (sbx_1, exec_1) = fx.sbx(&blue, Lc::Started).await?;
    let p1 = pod_uid(sbx_1, 1);
    let mut r1 = req(sbx_1, blue.id, exec_1, 1, &p1);
    r1.preferred_cohort = Some(("space.example.com/node-group", "worker-green-2"));
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    let got = (c1.status, c1.source_lifecycle, c1.claim_generation.get());
    assert_eq!(got, (St::Claimed, SrcLc::Started, 1));
    assert!(c1.source_suspend_claimed_at.is_none());
    assert_eq!(get_active(p, sbx_1).await?, Some(c1.clone()));
    let lg = latest_claim_generation(p, sbx_1).await?;
    assert_eq!(lg, Some(c1.claim_generation));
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
    assert!(s1.status == St::Suspending && s1.source_suspend_claimed_at.is_some());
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
    let bad = fx
        .bind(&f1, SnapshotId::new(), LocalArtifactId::new())
        .await;
    assert_err!(bad, Err::IdempotencyConflict(..));
    let n_st = list_active_by_status(p, St::ArtifactBound, 10).await?.len();
    let n_w = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", 10)
        .await?
        .len();
    let n_n = list_active_for_source_node(p, blue.id, 10).await?.len();
    assert_eq!((n_st, n_w, n_n), (1, 1, 1));

    let dst_1 = fx.restore(sbx_1, &green, SrcLc::Started, 2).await?;
    let d1 = fx.complete(&f1, green.id, dst_1, false).await?.into_claim();
    let out = d1.completion.as_ref().unwrap();
    let fin = (d1.status, d1.settled_at.is_some(), out.used_fallback);
    assert_eq!(fin, (St::Completed, true, false));
    assert_eq!(out.destination_node_id, green.id);
    assert_eq!(out.destination_execution_id, dst_1);
    assert_eq!(get_active(p, sbx_1).await?, None);
    assert_eq!(fx.auth(sbx_1, None).await?, Adm::NoActiveClaim);
    let r = fx.complete(&f1, green.id, dst_1, false).await?;
    assert_ok!(r, DoneOut::AlreadyCompleted(_));
    let r = fx.complete(&f1, fb.id, dst_1, true).await;
    assert_err!(r, Err::IdempotencyConflict(..));

    // 2) Paused sandbox -> compatible blue fallback destination (used_fallback = true).
    let (sbx_2, exec_2) = fx.sbx(&blue, Lc::Paused).await?;
    let p2 = pod_uid(sbx_2, 1);
    let mut r2 = req(sbx_2, blue.id, exec_2, 1, &p2);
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
    let (p, pod) = (fx.pool(), pod_uid(sbx, 1));

    let mut r1 = req(sbx, na.id, exec_1, 1, &pod);
    r1.owner_id = "owner-1";
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    assert_eq!(c1.claim_generation.get(), 1);

    let bad_o = ClaimFence {
        owner_id: "owner-imposter",
        ..f1
    };
    let bad_g = ClaimFence {
        claim_generation: ClaimGeneration::new(2)?,
        ..f1
    };
    for (bad, is_o) in [(bad_o, true), (bad_g, false)] {
        let (s, a) = (SnapshotId::new(), LocalArtifactId::new());
        let errs = [
            fx.suspend(&bad).await.unwrap_err(),
            fx.bind(&bad, s, a).await.unwrap_err(),
            fx.cancel(&bad).await.unwrap_err(),
        ];
        for e in errs {
            assert!(
                if is_o {
                    matches!(e, Err::WrongOwner(..))
                } else {
                    matches!(e, Err::StaleClaimGeneration(..))
                },
                "{e:?}"
            );
        }
    }

    // Active claim protects sandbox from deletion via ON DELETE RESTRICT.
    let err = fx.del_sbx(sbx).await.unwrap_err();
    let code = err.as_database_error().and_then(|e| e.code());
    assert_eq!(code.as_deref(), Some("23503"));

    assert_ok!(fx.cancel(&f1).await?, CancelOut::Cancelled(_));
    assert_ok!(fx.cancel(&f1).await?, CancelOut::AlreadyCancelled(_));
    assert_status_err(fx.enroll(&r1).await, St::Cancelled);
    assert_status_err(fx.suspend(&f1).await, St::Cancelled);

    let mut r2 = req_gen(sbx, na.id, exec_1, 1, &pod, 2);
    (r2.wave_id, r2.owner_id) = ("wave-2", "owner-2");
    let c2 = fx.enroll(&r2).await?.into_claim();
    let f2 = c2.fence();
    assert_eq!(c2.claim_generation.get(), 2);
    let ts_2 = fx.suspend(&f2).await?.lifecycle_changed_at();

    assert_err!(fx.cancel(&f2).await, Err::InvalidSandboxLifecycle(..));
    let r = fx.complete(&f2, nb.id, Uuid::now_v7(), false).await;
    assert_status_err(r, St::Suspending);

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
        let (db, node, pod) = (fx.db().clone(), na.id, pod_uid(sbx, 1));
        tokio::spawn(async move {
            let mut r = req(sbx, node, exec_1, 1, &pod);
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

    // `authorize_operation` serializes behind uncommitted `enroll` on `sandboxes FOR UPDATE`.
    let (sbx2, exec_2) = fx.sbx(&na, Lc::Started).await?;
    let mut en_tx = fx.db().begin().await?;
    let en_pid = pg_pid((&mut en_tx).into_sqlx()).await?;
    let p2 = pod_uid(sbx2, 1);
    enroll(&mut en_tx, &req(sbx2, na.id, exec_2, 1, &p2)).await?;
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

/// RACE PROOF 1: Concurrent idle `BeginArtifactBackup` (`creating` snapshot holding FK
/// `FOR KEY SHARE`) serializes `enroll` (`FOR UPDATE`) and forces `ConcurrentSuspendInProgress`,
/// including for legacy rows with `generation IS NULL`.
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

    let (db, node, pod) = (fx.db().clone(), na.id, pod_uid(sbx, 1));
    let task = tokio::spawn(async move {
        run_tx!(&db, |tx| enroll(&mut tx, &req(sbx, node, exec_1, 1, &pod))
            .await)
    });
    fx.wait_blocked(idle_pid, 1).await?;
    idle.commit().await?;

    assert_err!(task.await.unwrap(), Err::ConcurrentSuspendInProgress(..));
    assert_eq!(get_active(fx.pool(), sbx).await?, None);

    // Legacy/mixed-version `creating` backup with `generation IS NULL` must also block.
    let (sbx_n, exec_n) = fx.sbx(&na, Lc::Started).await?;
    let sn = Snap::new(sbx_n, na.id, 1, now, None)
        .creating()
        .with(|s| s.g = None);
    fx.snap(sn).await?;
    let pod_n = pod_uid(sbx_n, 1);
    let res = fx.enroll(&req(sbx_n, na.id, exec_n, 1, &pod_n)).await;
    assert_err!(res, Err::ConcurrentSuspendInProgress(..));
    Ok(())
}

/// RACE PROOF 2: Local idle auto-suspend completes after `enroll` but before
/// `claim_source_suspend`. Both `claim_source_suspend` and `bind_artifact` reject it.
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
    let fin = ingest::SuspendedCaptureFinalizationCandidate {
        sandbox_id: cand.sandbox_id,
        clear_marker: cand.clear_marker,
        published_artifact: None,
        published_execution_identity: None,
        captured_artifact: cand.captured_artifact,
    };
    ingest::finalize_suspended_with_captures(&mut *proj, &[fin]).await?;
    proj.commit().await?;

    assert_err!(fx.suspend(&f).await, Err::InvalidSandboxLifecycle(..));
    let r = fx.bind(&f, idle_snap, idle_art).await;
    assert_err!(r, Err::AmbiguousOrUnownedSuspend(..));
    assert_ok!(fx.cancel(&f).await?, CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx).await?, "suspended");
    assert_eq!(get_active(fx.pool(), sbx).await?, None);
    Ok(())
}

/// RACE PROOF 3: Once `claim_source_suspend` commits, a post-T1 idle suspend (`nonce IS NULL`)
/// is locked out of `ready_suspend_projection::lock_candidates` AND rejected by `bind_artifact`.
#[tokio::test]
async fn race_claim_source_suspend_locks_out_post_t1_idle_projection_and_bind() -> TestResult {
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let f = c.fence();

    let mut own = fx.db().begin().await?;
    let own_pid = pg_pid((&mut own).into_sqlx()).await?;
    let pod = pod_uid(sbx, 1);
    let ts = claim_source_suspend(&mut own, &f, &pod)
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
    assert!(cands.is_empty(), "idle projection must be locked out");
    let res = fx.bind(&f, idle_snap, idle_art).await;
    assert_err!(res, Err::ArtifactNotEligible(_, m) if m.contains("nonce provenance"));
    assert_eq!(fx.lc(sbx).await?, "suspending");
    Ok(())
}

/// RACE PROOF 4: Ordinary suspend (`suspend::claim`, `suspend_reads::claim_held`,
/// `suspend_reads::committed_marker`) serializes with concurrent `enroll` under
/// `READ COMMITTED` and is fenced across `claimed`, `suspending`, and `artifact_bound`;
/// mixed-version pre-fence `lifecycle = 'suspending'` is neither adopted nor reverted.
#[tokio::test]
async fn race_ordinary_suspend_claim_after_enroll_is_not_adopted_or_reverted() -> TestResult {
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;
    let (p, g1) = (fx.pool(), ExecutionGeneration::new(1)?);

    // Concurrent MVCC race: `enroll` holds `sandboxes` lock before `suspend::claim` starts.
    let (sbx_mvcc, exec_mvcc) = fx.sbx(&na, Lc::Started).await?;
    let pod_mvcc = pod_uid(sbx_mvcc, 1);
    let mut en_tx = fx.db().begin().await?;
    let en_pid = pg_pid((&mut en_tx).into_sqlx()).await?;
    assert_ok!(
        enroll(&mut en_tx, &req(sbx_mvcc, na.id, exec_mvcc, 1, &pod_mvcc)).await?,
        EnOut::Enrolled(_)
    );
    let (p_mvcc, pm) = (p.clone(), pod_mvcc.clone());
    let ord_task =
        tokio::spawn(async move { suspend::claim(&p_mvcc, sbx_mvcc, g1, &pm, Lc::Started).await });
    fx.wait_blocked(en_pid, 1).await?;
    en_tx.commit().await?;
    assert!(!ord_task.await.unwrap()?);
    assert_eq!(fx.lc(sbx_mvcc).await?, "started");

    // Current-version fences across `claimed`, `suspending`, and `artifact_bound`.
    let (sbx_cur, c_cur) = fx.claimed(&na, Lc::Started).await?;
    let (f_cur, pod_cur) = (c_cur.fence(), pod_uid(sbx_cur, 1));
    assert!(!suspend::claim(p, sbx_cur, g1, &pod_cur, Lc::Started).await?);
    let cur_ts = fx.suspend(&f_cur).await?.lifecycle_changed_at();
    assert!(!suspend_reads::claim_held(p, sbx_cur, g1, &pod_cur).await?);
    assert!(
        suspend_reads::committed_marker(p, sbx_cur, g1, &pod_cur)
            .await?
            .is_none()
    );
    let (cur_snap, cur_art) = fx.snap(Snap::for_claim(&c_cur, cur_ts + ms(10))).await?;
    assert_ok!(fx.bind(&f_cur, cur_snap, cur_art).await?, BindOut::Bound(_));
    assert!(!suspend_reads::claim_held(p, sbx_cur, g1, &pod_cur).await?);
    assert!(
        suspend_reads::committed_marker(p, sbx_cur, g1, &pod_cur)
            .await?
            .is_none()
    );
    fx.exec_sbx(
        "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1",
        sbx_cur,
    )
    .await?;
    fx.exec_sbx(
        "UPDATE sandbox_k8s_executions SET active = false WHERE sandbox_id = $1",
        sbx_cur,
    )
    .await?;
    assert!(
        suspend_reads::committed_marker(p, sbx_cur, g1, &pod_cur)
            .await?
            .is_none()
    );
    assert_ok!(fx.cancel(&f_cur).await?, CancelOut::Cancelled(_));
    assert_eq!(
        suspend_reads::committed_marker(p, sbx_cur, g1, &pod_cur)
            .await?
            .and_then(|m| m.artifact_id),
        Some(cur_art.as_uuid())
    );

    let (sbx_rel, c_rel) = fx.claimed(&na, Lc::Started).await?;
    let (f_rel, pod_rel) = (c_rel.fence(), pod_uid(sbx_rel, 1));
    fx.suspend(&f_rel).await?;
    assert_ok!(fx.release(&f_rel).await?, CancelOut::Cancelled(_));
    assert!(suspend::claim(p, sbx_rel, g1, &pod_rel, Lc::Started).await?);
    assert!(suspend_reads::claim_held(p, sbx_rel, g1, &pod_rel).await?);

    // Mixed-version race: older pre-fence writer flips `lifecycle = 'suspending'` while `claimed`.
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let f = c.fence();
    fx.exec_sbx(
        "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1",
        sbx,
    )
    .await?;

    assert_err!(fx.suspend(&f).await, Err::InvalidSandboxLifecycle(..));
    let (snap, art) = fx
        .snap(Snap::for_claim(&c, OffsetDateTime::now_utc() + ms(10)))
        .await?;
    assert_err!(fx.bind(&f, snap, art).await, Err::SourceSuspendNotOwned(..));
    assert_status_err(fx.release(&f).await, St::Claimed);
    assert_eq!(fx.lc(sbx).await?, "suspending");
    assert_ok!(fx.cancel(&f).await?, CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx).await?, "suspending");
    assert_eq!(get_active(p, sbx).await?, None);
    Ok(())
}

/// RACE PROOF 5: Stale execution generation, source pod replacement on the same active
/// execution row, and non-migration/ambiguous suspend receipt rejection across all shapes.
#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb) = (fx.node().await?, fx.node().await?);
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;
    let p = fx.pool();

    let q_rep =
        sql!("UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced' WHERE id = $1");
    sqlx::query(q_rep).bind(exec_1).execute(p).await?;
    let exec_2 = fx.exec(sbx, &na, 2).await?;
    let (pod_1, pod_2) = (pod_uid(sbx, 1), pod_uid(sbx, 2));

    let r = fx.enroll(&req(sbx, na.id, exec_1, 1, &pod_1)).await;
    assert_err!(r, Err::StaleSourceExecution(..));
    let c = fx
        .enroll(&req(sbx, na.id, exec_2, 2, &pod_2))
        .await?
        .into_claim();
    let f = c.fence();
    let unowned = fx
        .bind_p(&f, SnapshotId::new(), LocalArtifactId::new(), &pod_2)
        .await;
    assert_err!(unowned, Err::SourceSuspendNotOwned(..));

    // Pre-ownership failed backup for `retry_art`; retry upload fails `capture_registered_at`.
    let retry_art = LocalArtifactId::new();
    let pre = Snap::new(sbx, na.id, 2, OffsetDateTime::now_utc() - sec(10), None)
        .with(|s| (s.state, s.art, s.storage) = ("failed", Some(retry_art), None));
    fx.snap(pre).await?;

    let sus_ts = run_tx!(fx.db(), |tx| claim_source_suspend(&mut tx, &f, &pod_2)
        .await)?
    .lifecycle_changed_at();
    let ok_ts = sus_ts + ms(20);
    let b = Snap::for_claim(&c, ok_ts);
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
        let r = fx.bind_p(&f, snap, art, &pod_2).await;
        assert_err!(r, Err::ArtifactNotEligible(..));
        if spec.state == "creating" {
            let q = sql!("UPDATE snapshots SET state = 'failed' WHERE id = $1");
            sqlx::query(q).bind(snap).execute(p).await?;
        }
    }

    // Late retry of earlier capture `old_art` loses to `good_snap` under `is_current_capture`.
    let old_art = LocalArtifactId::new();
    let f_old = b.with(|s| {
        (s.state, s.art, s.ts, s.storage) = ("failed", Some(old_art), ok_ts + ms(5), None)
    });
    fx.snap(f_old).await?;
    let (good_snap, good_art) = fx.snap(b.with(|s| s.ts = ok_ts + ms(20))).await?;
    let (late_snap, _) = fx
        .snap(b.with(|s| (s.art, s.ts) = (Some(old_art), ok_ts + ms(50))))
        .await?;
    let r = fx.bind_p(&f, late_snap, old_art, &pod_2).await;
    assert_err!(r, Err::ArtifactNotEligible(_, m) if m.contains("current full suspend capture"));
    let r = fx.bind_p(&f, good_snap, good_art, &pod_2).await?;
    assert_ok!(r, BindOut::Bound(_));

    // Source pod replacement (replacing `pod_uid` and clearing `k8s_node_name`) fences `bind_artifact`.
    let (sbx_p, c_p) = fx.claimed(&na, Lc::Started).await?;
    let (f_p, orig_pod) = (c_p.fence(), pod_uid(sbx_p, 1));
    let p_ts = fx.suspend(&f_p).await?.lifecycle_changed_at();
    let (p_snap, p_art) = fx.snap(Snap::for_claim(&c_p, p_ts + ms(10))).await?;
    let repl_pod = PodUid::parse(format!("pod-uid-repl-{sbx_p}"))?;
    use k8s_executions::materialize::record_pod_metadata_if_pod_uid as rec_pod;
    let (op, rp) = (Some(orig_pod.as_str()), Some(repl_pod.as_str()));
    assert!(rec_pod(p, sbx_p, 1, op, None, None, rp, Some("10.0.0.2")).await?);
    for pod in [&orig_pod, &repl_pod] {
        let r = fx.bind_p(&f_p, p_snap, p_art, pod).await;
        assert_err!(r, Err::StaleSourceExecution(..));
    }
    let q_st = sql!("SELECT state FROM sandbox_k8s_executions WHERE id = $1");
    let st: String = sqlx::query_scalar(q_st)
        .bind(c_p.source_execution_id)
        .fetch_one(p)
        .await?;
    let q_art = sql!("SELECT current_local_artifact_id FROM sandboxes WHERE id = $1");
    let cur_art: Option<LocalArtifactId> =
        sqlx::query_scalar(q_art).bind(sbx_p).fetch_one(p).await?;
    assert_eq!((st.as_str(), cur_art), ("running", None));
    assert_eq!(get_active(p, sbx_p).await?.unwrap().status, St::Suspending);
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

    // Creating generationless backup after ownership blocks release.
    let (sbx_2, c2) = fx.claimed(&na, Lc::Started).await?;
    let f2 = c2.fence();
    let ts_2 = fx.suspend(&f2).await?.lifecycle_changed_at();
    fx.snap(
        Snap::for_claim(&c2, ts_2 + ms(5))
            .creating()
            .with(|s| s.g = None),
    )
    .await?;
    assert_err!(fx.release(&f2).await, Err::ConcurrentSuspendInProgress(..));
    assert_eq!(fx.lc(sbx_2).await?, "suspending");

    // Pre-ownership failed attempt + post-ownership ready retry must fail bind AND block release.
    let (sbx_3, c3) = fx.claimed(&na, Lc::Started).await?;
    let f3 = c3.fence();
    let retry_art = LocalArtifactId::new();
    let pre = Snap::new(sbx_3, na.id, 1, OffsetDateTime::now_utc() - sec(10), None)
        .with(|s| (s.state, s.art, s.storage) = ("failed", Some(retry_art), None));
    fx.snap(pre).await?;
    let ts_3 = fx.suspend(&f3).await?.lifecycle_changed_at();
    let (retry_snap, _) = fx
        .snap(Snap::for_claim(&c3, ts_3 + ms(10)).with(|s| s.art = Some(retry_art)))
        .await?;
    let r = fx.bind(&f3, retry_snap, retry_art).await;
    assert_err!(r, Err::ArtifactNotEligible(_, m) if m.contains("predates migration suspend"));
    assert_err!(fx.release(&f3).await, Err::ConcurrentSuspendInProgress(..));
    assert_eq!(fx.lc(sbx_3).await?, "suspending");
    Ok(())
}

#[tokio::test]
async fn mutating_verbs_reject_non_read_committed_isolation() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c1) = fx.claimed(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let (f1, r) = (c1.fence(), req(sbx, na.id, c1.source_execution_id, 1, &pod));
    let br = BindArtifactRequest {
        snapshot_id: SnapshotId::new(),
        local_artifact_id: LocalArtifactId::new(),
        expected_source_pod_uid: &pod,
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
        let rel = release_uncommitted_source_suspend_and_cancel(&mut tx, &f1, &pod).await;
        for e in [
            authorize_operation(&mut tx, sbx, None).await.unwrap_err(),
            enroll(&mut tx, &r).await.unwrap_err(),
            claim_source_suspend(&mut tx, &f1, &pod).await.unwrap_err(),
            bind_artifact(&mut tx, &f1, &br).await.unwrap_err(),
            complete(&mut tx, &f1, &cr).await.unwrap_err(),
            cancel(&mut tx, &f1).await.unwrap_err(),
            rel.unwrap_err(),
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
    let (na, p) = (fx.node().await?, fx.pool());

    // 1) Live sandbox with two old settled claims (gen 1 & gen 2): only gen 1 prunes.
    let (live_sbx, live_exec) = fx.sbx(&na, Lc::Started).await?;
    let live_pod = pod_uid(live_sbx, 1);
    let r1 = req_gen(live_sbx, na.id, live_exec, 1, &live_pod, 1);
    let c1 = fx.enroll(&r1).await?.into_claim();
    fx.cancel(&c1.fence()).await?;
    let c2 = fx
        .enroll(&req_gen(live_sbx, na.id, live_exec, 1, &live_pod, 2))
        .await?
        .into_claim();
    fx.cancel(&c2.fence()).await?;

    // 2) Tombstoned and 3) hard-deleted sandboxes prune fully; 4) active never prunes.
    let (tomb_sbx, ct) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&ct.fence()).await?;
    let q_t = "UPDATE sandboxes SET lifecycle='deleted', placement='unplaced', active_node_id=NULL WHERE id=$1";
    fx.exec_sbx(q_t, tomb_sbx).await?;
    let (gone_sbx, cg) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&cg.fence()).await?;
    fx.del_sbx(gone_sbx).await?;
    let (_, act_c) = fx.claimed(&na, Lc::Started).await?;

    let cutoff = OffsetDateTime::now_utc() + TimeDuration::minutes(1);
    assert_eq!(prune_settled(p, cutoff, 100).await?, 3);
    assert_eq!(get_by_nonce(p, c1.claim_nonce).await?, None);
    assert!(get_by_nonce(p, c2.claim_nonce).await?.is_some());
    assert_eq!(get_by_nonce(p, ct.claim_nonce).await?, None);
    assert_eq!(get_by_nonce(p, cg.claim_nonce).await?, None);
    assert!(get_by_nonce(p, act_c.claim_nonce).await?.is_some());

    // Delayed replay of pruned gen-1 request is rejected; gen-3 enrollment succeeds.
    assert_err!(
        fx.enroll(&r1).await,
        Err::StaleClaimGeneration(n, g_exp, g_next) if n == r1.claim_nonce && g_exp.get() == 1 && g_next.get() == 3
    );
    let c3 = fx
        .enroll(&req_gen(live_sbx, na.id, live_exec, 1, &live_pod, 3))
        .await?
        .into_claim();
    assert_eq!(c3.claim_generation.get(), 3);
    Ok(())
}

#[tokio::test]
async fn preserves_v1_evacuation_markers_and_rejects_enrollment_collision() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, fx.pool());

    let (sbx_v1, exec_v1) = fx.sbx(&na, Lc::Started).await?;
    fx.exec_sbx(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1",
        sbx_v1,
    )
    .await?;
    let pod_v1 = pod_uid(sbx_v1, 1);
    let r = fx.enroll(&req(sbx_v1, na.id, exec_v1, 1, &pod_v1)).await;
    assert_err!(r, Err::EvacuationMarkerActive(..));
    let q_m = sql!("SELECT evacuation_restore_target FROM sandboxes WHERE id = $1");
    let marker: Option<String> = sqlx::query_scalar(q_m).bind(sbx_v1).fetch_one(p).await?;
    assert_eq!(marker.as_deref(), Some("started"));

    let (sbx_susp, _) = fx.sbx(&na, Lc::Suspended).await?;
    let q_s = "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL, evacuation_restore_target='started' WHERE id=$1";
    fx.exec_sbx(q_s, sbx_susp).await?;
    fx.snap(Snap::new(
        sbx_susp,
        na.id,
        1,
        OffsetDateTime::now_utc(),
        None,
    ))
    .await?;
    let pending = evacuation_restores::pending(p, true).await?;
    assert!(pending.iter().any(|row| row.id == sbx_susp));
    Ok(())
}
