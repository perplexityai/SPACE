use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDb, try_pg_test_db_with_max_connections,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxId, SandboxLifecycle as Lc,
    SandboxQuarantineRecoveryPolicy as QPol, SandboxQuarantineSource as QSrc,
    SandboxTransitionReceiptKind as QKind,
};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId as ArtId, SnapshotId as SnapId,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::{Duration as TimeDuration, OffsetDateTime};
use uuid::Uuid;

use super::{
    BindArtifactOutcome as BindOut, CancelClaimOutcome as CancelOut, ClaimFence as Fence,
    ClaimStatus as St, CompleteClaimOutcome as DoneOut, EnrollOutcome as EnOut,
    MigrationClaimError as E, OperationAdmission as Adm, SourceLifecycle as SrcLc,
    SourceSuspendOwnership as Own, *,
};
use crate::{
    evacuation_restores, ingest, k8s_executions, quarantine_publication as qpub,
    ready_suspend_projection, restore_lease as rl, suspend, suspend_reads,
};

fn now() -> OffsetDateTime {
    OffsetDateTime::now_utc()
}
fn ms(n: i64) -> TimeDuration {
    TimeDuration::milliseconds(n)
}
fn pod_uid(sbx: SandboxId, g: i64) -> PodUid {
    PodUid::parse(format!("pod-uid-{sbx}-{g}")).unwrap()
}
async fn pg_pid(ex: impl sqlx::PgExecutor<'_>) -> TestResult<i32> {
    Ok(sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(ex)
        .await?)
}

macro_rules! run_tx {
    ($db:expr, |$tx:ident| $body:expr) => {{
        let mut $tx = $db.begin().await.map_err(E::Database)?;
        let out = $body;
        if out.is_ok() {
            $tx.commit().await.map_err(E::Database)?;
        }
        out
    }};
}
macro_rules! is {
    ($e:expr => $p:pat $(if $g:expr)?) => {
        assert!(matches!($e, $p $(if $g)?));
    };
}
macro_rules! fx_or_skip {
    () => {
        fx_or_skip!(4)
    };
    ($max:expr) => {
        match Fx::open($max).await? {
            Some(fx) => fx,
            None => return Ok(()),
        }
    };
}
fn req<'a>(
    s: SandboxId,
    n: NodeId,
    ex: Uuid,
    g: i64,
    p: &'a PodUid,
    cg: i64,
) -> EnrollClaimRequest<'a> {
    EnrollClaimRequest {
        claim_nonce: Uuid::now_v7(),
        sandbox_id: s,
        expected_claim_generation: ClaimGeneration::new(cg).unwrap(),
        campaign_id: "rollout-2026-12",
        wave_id: "wave-1",
        owner_id: "controller-a",
        source_node_id: n,
        source_execution_id: ex,
        source_execution_generation: ExecutionGeneration::new(g).unwrap(),
        source_pod_uid: p,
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
    g: Option<i64>,
    state: &'static str,
    origin: Option<&'static str>,
    name: Option<&'static str>,
    nonce: Option<Uuid>,
    art: Option<ArtId>,
    ts: OffsetDateTime,
    storage: Option<bool>,
}
impl Snap {
    fn ready(sbx: SandboxId, node: NodeId, ts: OffsetDateTime) -> Self {
        Self {
            sbx,
            node,
            g: Some(1),
            state: "ready",
            origin: Some("suspend"),
            name: None,
            nonce: None,
            art: None,
            ts,
            storage: Some(false),
        }
    }
    fn for_claim(c: &MigrationClaim, ts: OffsetDateTime) -> Self {
        Self {
            g: Some(c.source_execution_generation.get()),
            nonce: Some(c.claim_nonce),
            ..Self::ready(c.sandbox_id, c.source_node_id, ts)
        }
    }
    fn with(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
    async fn insert(self, ex: &mut sqlx::PgConnection) -> TestResult<(SnapId, ArtId)> {
        let (snap, art) = (SnapId::new(), self.art.unwrap_or_else(ArtId::new));
        let q = sql!(
            "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, timestamp, \
             source_node_id, local_artifact_id, artifact_kind, artifact_origin, \
             artifact_snapshot_name, generation, migration_claim_nonce) \
             VALUES ($1,$2,$3,'full',$4,$5,$6,$7,'full',$8,$9,$10,$11)"
        );
        let q = bind!(sqlx::query(q); snap, self.sbx, SEED_ORG_ID, self.state, self.ts, self.node, art, self.origin, self.name, self.g, self.nonce);
        q.execute(&mut *ex).await?;
        if let Some(orphaned) = self.storage {
            let ql = sql!(
                "INSERT INTO snapshot_storage_locations \
                 (snapshot_id, org_id, storage_connection_string, orphaned_at) VALUES ($1,$2,$3,$4)"
            );
            let uri = format!("s3://test-bucket/snapshots/{snap}");
            bind!(sqlx::query(ql); snap, SEED_ORG_ID, uri, orphaned.then(now))
                .execute(&mut *ex)
                .await?;
        }
        Ok((snap, art))
    }
}

struct Fx {
    _test_db: TestDb,
    pool: PgPool,
    db: Db,
}
macro_rules! fx_verbs {
    ($(async fn $m:ident($($a:ident: $t:ty),*) -> $ret:ty => $f:ident;)*) => {
        $(async fn $m(&self, $($a: $t),*) -> Result<$ret, E> {
            run_tx!(&self.db, |tx| $f(&mut tx, $($a),*).await)
        })*
    };
}
impl Fx {
    fx_verbs! {
        async fn enroll(r: &EnrollClaimRequest<'_>) -> EnOut => enroll;
        async fn auth(s: SandboxId, f: Option<&Fence<'_>>) -> Adm => authorize_operation;
        async fn suspend(f: &Fence<'_>, p: &PodUid) -> Own => claim_source_suspend;
        async fn cancel(f: &Fence<'_>) -> CancelOut => cancel;
        async fn release(f: &Fence<'_>, p: &PodUid) -> CancelOut => release_uncommitted_source_suspend_and_cancel;
    }
    async fn bind(&self, f: &Fence<'_>, s: SnapId, a: ArtId, p: &PodUid) -> Result<BindOut, E> {
        let r = BindArtifactRequest {
            snapshot_id: s,
            local_artifact_id: a,
            expected_source_pod_uid: p,
        };
        run_tx!(&self.db, |tx| bind_artifact(&mut tx, f, &r).await)
    }
    async fn complete(&self, f: &Fence<'_>, n: NodeId, e: Uuid, fb: bool) -> Result<DoneOut, E> {
        let r = CompleteClaimRequest {
            destination_node_id: n,
            destination_execution_id: e,
            used_fallback: fb,
        };
        run_tx!(&self.db, |tx| complete(&mut tx, f, &r).await)
    }
    async fn open(max: u32) -> TestResult<Option<Self>> {
        let Some(_test_db) = try_pg_test_db_with_max_connections(max).await? else {
            return Ok(None);
        };
        let (pool, db) = (_test_db.pool.clone(), Db::from(_test_db.pool.clone()));
        Ok(Some(Self { _test_db, pool, db }))
    }
    async fn exec_u(&self, q: &'static str, id: Uuid) -> sqlx::Result<()> {
        sqlx::query(sqlx::AssertSqlSafe(q))
            .bind(id)
            .execute(&self.pool)
            .await
            .map(|_| ())
    }
    async fn set_lc(&self, sbx: SandboxId, lc: &str) -> TestResult {
        let q = sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1");
        bind!(sqlx::query(q); sbx, lc).execute(&self.pool).await?;
        Ok(())
    }
    async fn del_sbx(&self, sbx: SandboxId) -> sqlx::Result<()> {
        self.exec_u("DELETE FROM sandboxes WHERE id = $1", sbx.as_uuid())
            .await
    }
    async fn node(&self) -> TestResult<TestNode> {
        let id = NodeId::new();
        insert_ready_worker_node(&self.pool, id).await?;
        let (k8s, uid) = (format!("k8s-node-{id}"), format!("uid-{id}"));
        let q = sql!(
            "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1,$2,$3) \
             ON CONFLICT (node_id) DO UPDATE SET k8s_node_name = EXCLUDED.k8s_node_name"
        );
        bind!(sqlx::query(q); id, &k8s, uid)
            .execute(&self.pool)
            .await?;
        Ok(TestNode { id, k8s })
    }
    async fn exec(&self, sbx: SandboxId, n: &TestNode, g: i64) -> TestResult<Uuid> {
        let (id, pn, pu) = (
            Uuid::now_v7(),
            format!("pod-{sbx}-{g}"),
            format!("pod-uid-{sbx}-{g}"),
        );
        let q = sql!(
            "INSERT INTO sandbox_k8s_executions (id, sandbox_id, generation, pod_name, \
             pod_namespace, pod_uid, k8s_node_name, state, active) \
             VALUES ($1,$2,$3,$4,'sandboxes',$5,$6,'running',TRUE)"
        );
        bind!(sqlx::query(q); id, sbx, g, pn, pu, &n.k8s)
            .execute(&self.pool)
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
        let q = bind!(sqlx::query(q); sbx, SEED_USER_ID, SEED_ORG_ID, SubstrateKind::Kubernetes, lc.as_str(), n.id);
        q.execute(&self.pool).await?;
        Ok((sbx, self.exec(sbx, n, 1).await?))
    }
    async fn enroll_sbx(&self, s: SandboxId, n: &TestNode, e: Uuid, g: i64) -> Result<EnOut, E> {
        self.enroll(&req(s, n.id, e, g, &pod_uid(s, g), 1)).await
    }
    async fn claimed(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, MigrationClaim)> {
        let (sbx, exec) = self.sbx(n, lc).await?;
        Ok((sbx, self.enroll_sbx(sbx, n, exec, 1).await?.into_claim()))
    }
    async fn suspending(
        &self,
        n: &TestNode,
        lc: Lc,
    ) -> TestResult<(SandboxId, MigrationClaim, OffsetDateTime)> {
        let (sbx, c) = self.claimed(n, lc).await?;
        let ts = self
            .suspend(&c.fence(), &c.source_pod_uid)
            .await?
            .lifecycle_changed_at();
        Ok((sbx, c, ts))
    }
    async fn lc(&self, sbx: SandboxId) -> TestResult<String> {
        Ok(crate::get(&self.pool, sbx).await?.unwrap().lifecycle)
    }
    async fn snap(&self, p: Snap) -> TestResult<(SnapId, ArtId)> {
        p.insert(&mut *self.pool.acquire().await?).await
    }
    async fn bind_finalize(
        &self,
        c: &MigrationClaim,
        ts: OffsetDateTime,
    ) -> TestResult<(MigrationClaim, SnapId, ArtId)> {
        let (s, a) = self.snap(Snap::for_claim(c, ts + ms(10))).await?;
        let mut tx = self.db.begin().await?;
        let r = BindArtifactRequest {
            snapshot_id: s,
            local_artifact_id: a,
            expected_source_pod_uid: &c.source_pod_uid,
        };
        let BindOut::Bound(b) = bind_artifact(&mut tx, &c.fence(), &r).await? else {
            panic!("Bound")
        };
        suspend::finalize_with_committed_artifact(&mut tx, c.sandbox_id, a, ArtifactKind::Full)
            .await?;
        tx.commit().await?;
        Ok((b, s, a))
    }
    async fn restore(&self, sbx: SandboxId, n: &TestNode, lc: SrcLc, g: i64) -> TestResult<Uuid> {
        let exec = self.exec(sbx, n, g).await?;
        let q = sql!(
            "UPDATE sandboxes SET lifecycle=$2, placement='placed', active_node_id=$3, placement_changed_at=NOW() WHERE id=$1"
        );
        bind!(sqlx::query(q); sbx, lc.as_str(), n.id)
            .execute(&self.pool)
            .await?;
        Ok(exec)
    }
    async fn replace_pod(&self, sbx: SandboxId, orig: &PodUid, n: &TestNode) -> TestResult<PodUid> {
        let repl = PodUid::parse(format!("pod-repl-{sbx}"))?;
        let (o, r, k) = (
            Some(orig.as_str()),
            Some(repl.as_str()),
            Some(n.k8s.as_str()),
        );
        use k8s_executions::materialize::record_pod_metadata_on_node as rec;
        assert!(rec(&self.pool, sbx, 1, o, None, r, Some("10.0.0.2"), k).await?);
        Ok(repl)
    }
    async fn wait_blocked(&self, pid: i32, min: i64) -> TestResult {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        let q = sql!(
            "SELECT COUNT(*) FILTER (WHERE wait_event_type = 'Lock' AND pid <> $1), \
                    BOOL_OR($1::int = ANY(pg_blocking_pids(pid))) \
               FROM pg_stat_activity WHERE datname = current_database()"
        );
        loop {
            let (n, hit): (i64, Option<bool>) =
                sqlx::query_as(q).bind(pid).fetch_one(&self.pool).await?;
            if n >= min && hit == Some(true) {
                return Ok(());
            }
            assert!(tokio::time::Instant::now() < dl, "timeout on pid {pid}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    async fn commit_race<R>(
        &self,
        pid: i32,
        tx: pplx_space_postgres_pool::Tx<'_>,
        task: tokio::task::JoinHandle<R>,
    ) -> TestResult<R> {
        self.wait_blocked(pid, 1).await?;
        tx.commit().await?;
        Ok(task.await.unwrap())
    }
}

#[test]
fn claim_generation_and_status_validation() {
    for bad in [0, -7] {
        is!(ClaimGeneration::new(bad) => Err(E::InvalidInput("claim_generation", _)));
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
    let (blue, green, fb, p) = (
        fx.node().await?,
        fx.node().await?,
        fx.node().await?,
        &fx.pool,
    );
    let cohort = Some(("space.example.com/node-group", "worker-green-2"));

    // 1) Started sandbox -> preferred green destination (used_fallback = false).
    let (sbx_1, exec_1) = fx.sbx(&blue, Lc::Started).await?;
    let p1 = pod_uid(sbx_1, 1);
    let mut r1 = req(sbx_1, blue.id, exec_1, 1, &p1, 1);
    r1.preferred_cohort = cohort;
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    assert!(
        c1.status == St::Claimed
            && c1.source_lifecycle == SrcLc::Started
            && c1.claim_generation.get() == 1
    );
    assert!(c1.source_pod_uid == p1 && c1.source_suspend_claimed_at.is_none());
    assert_eq!(get_active(p, sbx_1).await?, Some(c1.clone()));
    assert_eq!(
        latest_claim_generation(p, sbx_1).await?,
        Some(c1.claim_generation)
    );
    is!(fx.enroll(&r1).await? => EnOut::AlreadyEnrolled(c) if c == c1);
    let other_pod = PodUid::parse(format!("pod-uid-other-{sbx_1}"))?;
    let mut r1_bad = r1;
    r1_bad.source_pod_uid = &other_pod;
    is!(fx.enroll(&r1_bad).await => Err(E::IdempotencyConflict(..)));

    let mut other = f1;
    other.owner_id = "other-owner";
    for f in [None, Some(&other)] {
        is!(fx.auth(sbx_1, f).await? => Adm::BlockedByActiveClaim { .. });
    }
    is!(fx.auth(sbx_1, Some(&f1)).await? => Adm::AuthorizedOwner(_));

    let own = fx.suspend(&f1, &p1).await?;
    is!(&own => Own::Claimed { .. });
    let (s1, ts_1) = (own.claim().clone(), own.lifecycle_changed_at());
    assert!(s1.status == St::Suspending && s1.source_suspend_claimed_at.is_some());
    assert_eq!(list_active_by_status(p, St::Suspending, 10).await?.len(), 1);
    is!(fx.suspend(&f1, &p1).await? => Own::AlreadyOwned { .. });

    let old_ts = now() - TimeDuration::minutes(5);
    let q_ts = sql!("UPDATE sandbox_k8s_executions SET updated_at = $2 WHERE id = $1");
    bind!(sqlx::query(q_ts); exec_1, old_ts).execute(p).await?;
    let (b1, snap_1, art_1) = fx.bind_finalize(&s1, ts_1).await?;
    let q_get = sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE id = $1");
    let new_ts: OffsetDateTime = sqlx::query_scalar(q_get).bind(exec_1).fetch_one(p).await?;
    assert!(new_ts > old_ts && b1.status == St::ArtifactBound);
    let ab = b1.artifact_binding.as_ref().unwrap();
    assert_eq!((ab.snapshot_id, ab.local_artifact_id), (snap_1, art_1));
    is!(fx.bind(&f1, snap_1, art_1, &p1).await? => BindOut::AlreadyBound(_));
    is!(fx.bind(&f1, SnapId::new(), ArtId::new(), &p1).await => Err(E::IdempotencyConflict(..)));
    let by_st = list_active_by_status(p, St::ArtifactBound, 10).await?.len();
    let by_wv = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", 10)
        .await?
        .len();
    let by_nd = list_active_for_source_node(p, blue.id, 10).await?.len();
    assert_eq!((by_st, by_wv, by_nd), (1, 1, 1));

    let dst_1 = fx.restore(sbx_1, &green, SrcLc::Started, 2).await?;
    let d1 = fx.complete(&f1, green.id, dst_1, false).await?.into_claim();
    let out = d1.completion.as_ref().unwrap();
    assert!(d1.status == St::Completed && d1.settled_at.is_some() && !out.used_fallback);
    assert_eq!(
        (out.destination_node_id, out.destination_execution_id),
        (green.id, dst_1)
    );
    assert!(
        get_active(p, sbx_1).await?.is_none() && fx.auth(sbx_1, None).await? == Adm::NoActiveClaim
    );
    is!(fx.complete(&f1, green.id, dst_1, false).await? => DoneOut::AlreadyCompleted(_));
    is!(fx.complete(&f1, fb.id, dst_1, true).await => Err(E::IdempotencyConflict(..)));

    // 2) Paused sandbox -> compatible blue fallback destination (used_fallback = true).
    let (sbx_2, exec_2) = fx.sbx(&blue, Lc::Paused).await?;
    let p2 = pod_uid(sbx_2, 1);
    let mut r2 = req(sbx_2, blue.id, exec_2, 1, &p2, 1);
    r2.preferred_cohort = cohort;
    let c2 = fx.enroll(&r2).await?.into_claim();
    assert_eq!(c2.source_lifecycle, SrcLc::Paused);
    let ts_2 = fx.suspend(&c2.fence(), &p2).await?.lifecycle_changed_at();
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
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);

    let mut r1 = req(sbx, na.id, exec_1, 1, &pod, 1);
    r1.owner_id = "owner-1";
    let c1 = fx.enroll(&r1).await?.into_claim();
    let f1 = c1.fence();
    let (mut bad_o, mut bad_g) = (f1, f1);
    (bad_o.owner_id, bad_g.claim_generation) = ("owner-imposter", ClaimGeneration::new(2)?);
    for (bad, is_o) in [(bad_o, true), (bad_g, false)] {
        let (s, a) = (SnapId::new(), ArtId::new());
        for e in [
            fx.suspend(&bad, &pod).await.unwrap_err(),
            fx.bind(&bad, s, a, &pod).await.unwrap_err(),
            fx.cancel(&bad).await.unwrap_err(),
        ] {
            let ok = if is_o {
                matches!(e, E::WrongOwner(..))
            } else {
                matches!(e, E::StaleClaimGeneration(..))
            };
            assert!(ok, "{e:?}");
        }
    }

    let e = fx.del_sbx(sbx).await.unwrap_err();
    assert_eq!(
        e.as_database_error().and_then(|d| d.code()).as_deref(),
        Some("23503")
    );

    is!(fx.cancel(&f1).await? => CancelOut::Cancelled(_));
    is!(fx.cancel(&f1).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.enroll(&r1).await => Err(E::InvalidClaimStatus { actual: St::Cancelled, .. }));
    is!(fx.suspend(&f1, &pod).await => Err(E::InvalidClaimStatus { actual: St::Cancelled, .. }));

    let mut r2 = req(sbx, na.id, exec_1, 1, &pod, 2);
    (r2.wave_id, r2.owner_id) = ("wave-2", "owner-2");
    let c2 = fx.enroll(&r2).await?.into_claim();
    let f2 = c2.fence();
    let ts_2 = fx.suspend(&f2, &pod).await?.lifecycle_changed_at();
    is!(fx.cancel(&f2).await => Err(E::InvalidSandboxLifecycle(..)));
    let r = fx.complete(&f2, nb.id, Uuid::now_v7(), false).await;
    is!(r => Err(E::InvalidClaimStatus { actual: St::Suspending, .. }));

    let (b2, snap_2, _) = fx.bind_finalize(&c2, ts_2).await?;
    let dst_2 = fx.restore(sbx, &nb, SrcLc::Started, 2).await?;
    let bf = b2.fence();
    for (n, e, fb) in [
        (na.id, dst_2, false),
        (nb.id, exec_1, false),
        (nb.id, dst_2, true),
    ] {
        is!(fx.complete(&bf, n, e, fb).await => Err(E::InvalidCompletion(..)));
    }
    let d2 = fx.complete(&bf, nb.id, dst_2, false).await?.into_claim();
    assert_eq!(d2.status, St::Completed);
    is!(fx.cancel(&d2.fence()).await => Err(E::InvalidClaimStatus { actual: St::Completed, .. }));

    let q_loc = "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1";
    fx.exec_u(q_loc, snap_2.as_uuid()).await?;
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
    let mut gate = fx.pool.begin().await?;
    let gate_pid = pg_pid(&mut *gate).await?;
    let q = sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE");
    sqlx::query(q).bind(sbx).fetch_one(&mut *gate).await?;

    let spawn = |owner: &'static str, wave: &'static str| {
        let (db, node, pod) = (fx.db.clone(), na.id, pod_uid(sbx, 1));
        tokio::spawn(async move {
            let mut r = req(sbx, node, exec_1, 1, &pod, 1);
            (r.owner_id, r.wave_id) = (owner, wave);
            run_tx!(&db, |t| enroll(&mut t, &r).await)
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
            Err(E::AlreadyClaimed { .. }) => conflicts += 1,
            other => panic!("unexpected outcome: {other:?}"),
        }
    }
    assert_eq!((wins, conflicts), (1, 1));

    let (sbx2, exec_2) = fx.sbx(&na, Lc::Started).await?;
    let mut en_tx = fx.db.begin().await?;
    let en_pid = pg_pid((&mut en_tx).into_sqlx()).await?;
    enroll(
        &mut en_tx,
        &req(sbx2, na.id, exec_2, 1, &pod_uid(sbx2, 1), 1),
    )
    .await?;
    let db = fx.db.clone();
    let t = tokio::spawn(
        async move { run_tx!(&db, |t| authorize_operation(&mut t, sbx2, None).await) },
    );
    is!(fx.commit_race(en_pid, en_tx, t).await?? => Adm::BlockedByActiveClaim { .. });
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
    let mut idle = fx.pool.begin().await?;
    let idle_pid = pg_pid(&mut *idle).await?;
    let sp = Snap::ready(sbx, na.id, now()).with(|s| (s.state, s.storage) = ("creating", None));
    sp.insert(&mut idle).await?;
    let (db, node, pod) = (fx.db.clone(), na.id, pod_uid(sbx, 1));
    let task = tokio::spawn(async move {
        let r = req(sbx, node, exec_1, 1, &pod, 1);
        run_tx!(&db, |t| enroll(&mut t, &r).await)
    });
    fx.wait_blocked(idle_pid, 1).await?;
    idle.commit().await?;
    is!(task.await.unwrap() => Err(E::ConcurrentSuspendInProgress(..)));
    assert_eq!(get_active(&fx.pool, sbx).await?, None);

    let (sbx_n, exec_n) = fx.sbx(&na, Lc::Started).await?;
    let sp = Snap::ready(sbx_n, na.id, now())
        .with(|s| (s.state, s.storage, s.g) = ("creating", None, None));
    fx.snap(sp).await?;
    is!(fx.enroll_sbx(sbx_n, &na, exec_n, 1).await => Err(E::ConcurrentSuspendInProgress(..)));
    Ok(())
}

/// RACE PROOF 2: Local idle auto-suspend completes after `enroll` before `claim_source_suspend`.
#[tokio::test]
async fn race_idle_auto_suspend_after_enroll_rejects_handshake_and_ambiguous_bind() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let (idle_snap, idle_art) = fx.snap(Snap::ready(sbx, na.id, now() + ms(10))).await?;
    let mut proj = fx.pool.begin().await?;
    let cands = ready_suspend_projection::lock_candidates(&mut *proj, idle_snap).await?;
    assert_eq!(cands.len(), 1);
    let fin = ingest::SuspendedCaptureFinalizationCandidate {
        sandbox_id: cands[0].sandbox_id,
        clear_marker: cands[0].clear_marker,
        published_artifact: None,
        published_execution_identity: None,
        captured_artifact: cands[0].captured_artifact,
    };
    ingest::finalize_suspended_with_captures(&mut *proj, &[fin]).await?;
    proj.commit().await?;

    is!(fx.suspend(&f, pod).await => Err(E::InvalidSandboxLifecycle(..)));
    is!(fx.bind(&f, idle_snap, idle_art, pod).await => Err(E::AmbiguousOrUnownedSuspend(..)));
    is!(fx.cancel(&f).await? => CancelOut::Cancelled(_));
    assert!(fx.lc(sbx).await? == "suspended" && get_active(&fx.pool, sbx).await?.is_none());
    Ok(())
}

/// RACE PROOF 3: Once `claim_source_suspend` commits, a post-T1 idle suspend (`nonce IS NULL`)
/// is locked out of `ready_suspend_projection::lock_candidates` AND rejected by `bind_artifact`.
#[tokio::test]
async fn race_claim_source_suspend_locks_out_post_t1_idle_projection_and_bind() -> TestResult {
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let mut own = fx.db.begin().await?;
    let own_pid = pg_pid((&mut own).into_sqlx()).await?;
    let ts = claim_source_suspend(&mut own, &f, pod)
        .await?
        .lifecycle_changed_at();
    let (p, node) = (fx.pool.clone(), na.id);
    let idle_task = tokio::spawn(async move {
        let mut conn = p.acquire().await?;
        let (snap, art) = Snap::ready(sbx, node, ts + ms(5)).insert(&mut conn).await?;
        let mut proj = p.begin().await?;
        let cands = ready_suspend_projection::lock_candidates(&mut *proj, snap).await?;
        proj.commit().await?;
        TestResult::Ok((snap, art, cands))
    });
    let (idle_snap, idle_art, cands) = fx.commit_race(own_pid, own, idle_task).await??;
    assert!(cands.is_empty());
    let r = fx.bind(&f, idle_snap, idle_art, pod).await;
    is!(r => Err(E::ArtifactNotEligible(_, m)) if m.contains("nonce provenance"));
    assert_eq!(fx.lc(sbx).await?, "suspending");
    Ok(())
}

/// RACE PROOF 4: Ordinary suspend (`suspend::claim`, `suspend_reads::claim_held`,
/// `suspend_reads::committed_marker`) serializes with concurrent `enroll` under `READ COMMITTED`
/// and is fenced across `claimed`, `suspending`, and `artifact_bound`; mixed-version pre-fence
/// `lifecycle = 'suspending'` is neither adopted nor reverted.
#[tokio::test]
async fn race_ordinary_suspend_claim_after_enroll_is_not_adopted_or_reverted() -> TestResult {
    let fx = fx_or_skip!(6);
    let (na, p, g1) = (fx.node().await?, &fx.pool, ExecutionGeneration::new(1)?);

    let (sbx_m, exec_m) = fx.sbx(&na, Lc::Started).await?;
    let pod_m = pod_uid(sbx_m, 1);
    let mut en_tx = fx.db.begin().await?;
    let en_pid = pg_pid((&mut en_tx).into_sqlx()).await?;
    is!(enroll(&mut en_tx, &req(sbx_m, na.id, exec_m, 1, &pod_m, 1)).await? => EnOut::Enrolled(_));
    let (pm_pool, pm) = (p.clone(), pod_m.clone());
    let ord =
        tokio::spawn(async move { suspend::claim(&pm_pool, sbx_m, g1, &pm, Lc::Started).await });
    assert!(!fx.commit_race(en_pid, en_tx, ord).await?? && fx.lc(sbx_m).await? == "started");

    let (sbx_c, c_c) = fx.claimed(&na, Lc::Started).await?;
    let (f_c, pod_c) = (c_c.fence(), &c_c.source_pod_uid);
    let marker = || suspend_reads::committed_marker(p, sbx_c, g1, pod_c);
    assert!(!suspend::claim(p, sbx_c, g1, pod_c, Lc::Started).await?);
    let ts_c = fx.suspend(&f_c, pod_c).await?.lifecycle_changed_at();
    assert!(!suspend_reads::claim_held(p, sbx_c, g1, pod_c).await? && marker().await?.is_none());
    let (snap_c, art_c) = fx.snap(Snap::for_claim(&c_c, ts_c + ms(10))).await?;
    is!(fx.bind(&f_c, snap_c, art_c, pod_c).await? => BindOut::Bound(_));
    assert!(!suspend_reads::claim_held(p, sbx_c, g1, pod_c).await? && marker().await?.is_none());
    fx.set_lc(sbx_c, "suspended").await?;
    let q_de = "UPDATE sandbox_k8s_executions SET active = false WHERE sandbox_id = $1";
    fx.exec_u(q_de, sbx_c.as_uuid()).await?;
    assert!(marker().await?.is_none());
    is!(fx.cancel(&f_c).await? => CancelOut::Cancelled(_));
    assert_eq!(
        marker().await?.and_then(|m| m.artifact_id),
        Some(art_c.as_uuid())
    );

    let (sbx_r, c_r, _) = fx.suspending(&na, Lc::Started).await?;
    is!(fx.release(&c_r.fence(), &c_r.source_pod_uid).await? => CancelOut::Cancelled(_));
    assert!(suspend::claim(p, sbx_r, g1, &c_r.source_pod_uid, Lc::Started).await?);
    assert!(suspend_reads::claim_held(p, sbx_r, g1, &c_r.source_pod_uid).await?);

    // Mixed-version race: older pre-fence writer flips `lifecycle = 'suspending'` while `claimed`.
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    fx.set_lc(sbx, "suspending").await?;
    is!(fx.suspend(&f, pod).await => Err(E::InvalidSandboxLifecycle(..)));
    let (snap, art) = fx.snap(Snap::for_claim(&c, now() + ms(10))).await?;
    is!(fx.bind(&f, snap, art, pod).await => Err(E::SourceSuspendNotOwned(..)));
    is!(fx.release(&f, pod).await => Err(E::InvalidClaimStatus { actual: St::Claimed, .. }));
    is!(fx.cancel(&f).await? => CancelOut::Cancelled(_));
    assert!(fx.lc(sbx).await? == "suspending" && get_active(p, sbx).await?.is_none());
    Ok(())
}

/// RACE PROOF 5: Stale execution generation, source pod replacement on the same active
/// execution row, missing k8s node mapping, and non-migration/ambiguous suspend receipt rejection.
#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let (sbx, exec_1) = fx.sbx(&na, Lc::Started).await?;
    let q_rep =
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced' WHERE id = $1";
    fx.exec_u(q_rep, exec_1).await?;
    let (exec_2, pod_2) = (fx.exec(sbx, &na, 2).await?, pod_uid(sbx, 2));
    is!(fx.enroll_sbx(sbx, &na, exec_1, 1).await => Err(E::StaleSourceExecution(..)));
    let c = fx.enroll_sbx(sbx, &na, exec_2, 2).await?.into_claim();
    let f = c.fence();
    let sus_ts = fx.suspend(&f, &pod_2).await?.lifecycle_changed_at();
    let ok_ts = sus_ts + ms(20);
    let b = Snap::for_claim(&c, ok_ts);
    for spec in [
        b.with(|s| s.nonce = None),
        b.with(|s| s.nonce = Some(Uuid::now_v7())),
        b.with(|s| s.ts = sus_ts - ms(5_000)),
        b.with(|s| s.g = None),
        b.with(|s| s.g = Some(1)),
        b.with(|s| s.node = nb.id),
        b.with(|s| (s.origin, s.name) = (Some("snapshot"), Some("manual-checkpoint"))),
        b.with(|s| s.storage = Some(true)),
        b.with(|s| (s.state, s.ts) = ("creating", ok_ts - ms(5))),
    ] {
        let (snap, art) = fx.snap(spec).await?;
        is!(fx.bind(&f, snap, art, &pod_2).await => Err(E::ArtifactNotEligible(..)));
        if spec.state == "creating" {
            fx.exec_u(
                "UPDATE snapshots SET state = 'failed' WHERE id = $1",
                snap.as_uuid(),
            )
            .await?;
        }
    }

    let old_art = ArtId::new();
    let fs = b.with(|s| {
        (s.state, s.art, s.ts, s.storage) = ("failed", Some(old_art), ok_ts + ms(5), None)
    });
    fx.snap(fs).await?;
    let (good_snap, good_art) = fx.snap(b.with(|s| s.ts = ok_ts + ms(20))).await?;
    let (late_snap, _) = fx
        .snap(b.with(|s| (s.art, s.ts) = (Some(old_art), ok_ts + ms(50))))
        .await?;
    let r = fx.bind(&f, late_snap, old_art, &pod_2).await;
    is!(r => Err(E::ArtifactNotEligible(_, m)) if m.contains("current full suspend capture"));
    is!(fx.bind(&f, good_snap, good_art, &pod_2).await? => BindOut::Bound(_));

    // In-place pod replacement on same (execution_id, generation) rejects both UIDs on every source transition.
    let (sbx_c, c_c) = fx.claimed(&na, Lc::Started).await?;
    let repl_c = fx.replace_pod(sbx_c, &c_c.source_pod_uid, &na).await?;
    for pod in [&c_c.source_pod_uid, &repl_c] {
        is!(fx.suspend(&c_c.fence(), pod).await => Err(E::StaleSourceExecution(..)));
    }
    assert_eq!(fx.lc(sbx_c).await?, "started");

    let (sbx_p, c_p, p_ts) = fx.suspending(&na, Lc::Started).await?;
    let (p_snap, p_art) = fx.snap(Snap::for_claim(&c_p, p_ts + ms(10))).await?;
    let repl_p = fx.replace_pod(sbx_p, &c_p.source_pod_uid, &na).await?;
    let f_p = c_p.fence();
    for pod in [&c_p.source_pod_uid, &repl_p] {
        is!(fx.suspend(&f_p, pod).await => Err(E::StaleSourceExecution(..)));
        is!(fx.bind(&f_p, p_snap, p_art, pod).await => Err(E::StaleSourceExecution(..)));
        is!(fx.release(&f_p, pod).await => Err(E::StaleSourceExecution(..)));
    }
    let q_st = sql!("SELECT state FROM sandbox_k8s_executions WHERE id = $1");
    let st: String = sqlx::query_scalar(q_st)
        .bind(c_p.source_execution_id)
        .fetch_one(p)
        .await?;
    let q_ca = sql!("SELECT current_local_artifact_id FROM sandboxes WHERE id = $1");
    let ca: Option<ArtId> = sqlx::query_scalar(q_ca).bind(sbx_p).fetch_one(p).await?;
    assert_eq!(
        (st.as_str(), ca, get_active(p, sbx_p).await?.unwrap().status),
        ("running", None, St::Suspending)
    );

    // Missing `node_k8s` mapping fails both `enroll` and `complete`.
    let no_map = fx.node().await?;
    let (sbx_nm, exec_nm) = fx.sbx(&no_map, Lc::Started).await?;
    fx.exec_u(
        "DELETE FROM node_k8s WHERE node_id = $1",
        no_map.id.as_uuid(),
    )
    .await?;
    is!(fx.enroll_sbx(sbx_nm, &no_map, exec_nm, 1).await => Err(E::StaleSourceExecution(..)));
    let (sbx_d, cd, d_ts) = fx.suspending(&na, Lc::Started).await?;
    fx.bind_finalize(&cd, d_ts).await?;
    let dst_exec = fx.restore(sbx_d, &no_map, SrcLc::Started, 2).await?;
    let r = fx.complete(&cd.fence(), no_map.id, dst_exec, false).await;
    is!(r => Err(E::InvalidCompletion(_, m)) if m.contains("active running successor"));
    Ok(())
}

#[tokio::test]
async fn release_uncommitted_source_suspend_reverts_only_before_backup_registration() -> TestResult
{
    let fx = fx_or_skip!(6);
    let na = fx.node().await?;

    let (sbx_1, c1, _) = fx.suspending(&na, Lc::Paused).await?;
    is!(fx.release(&c1.fence(), &c1.source_pod_uid).await? => CancelOut::Cancelled(_));
    assert!(fx.lc(sbx_1).await? == "paused" && get_active(&fx.pool, sbx_1).await?.is_none());

    let (sbx_2, c2, ts_2) = fx.suspending(&na, Lc::Started).await?;
    let sp = Snap::for_claim(&c2, ts_2 + ms(5))
        .with(|s| (s.state, s.storage, s.g) = ("creating", None, None));
    fx.snap(sp).await?;
    is!(fx.release(&c2.fence(), &c2.source_pod_uid).await => Err(E::ConcurrentSuspendInProgress(..)));
    assert_eq!(fx.lc(sbx_2).await?, "suspending");

    // Pre-ownership failed attempt + post-ownership ready retry fails bind AND blocks release.
    let (sbx_3, c3) = fx.claimed(&na, Lc::Started).await?;
    let (f3, p3, retry_art) = (c3.fence(), &c3.source_pod_uid, ArtId::new());
    let pre = Snap::ready(sbx_3, na.id, now() - ms(10_000));
    fx.snap(pre.with(|s| (s.state, s.art, s.storage) = ("failed", Some(retry_art), None)))
        .await?;
    let ts_3 = fx.suspend(&f3, p3).await?.lifecycle_changed_at();
    let (retry_snap, _) = fx
        .snap(Snap::for_claim(&c3, ts_3 + ms(10)).with(|s| s.art = Some(retry_art)))
        .await?;
    let r = fx.bind(&f3, retry_snap, retry_art, p3).await;
    is!(r => Err(E::ArtifactNotEligible(_, m)) if m.contains("predates migration suspend"));
    is!(fx.release(&f3, p3).await => Err(E::ConcurrentSuspendInProgress(..)));
    assert_eq!(fx.lc(sbx_3).await?, "suspending");

    // Earlier-started backup tx (frozen NOW() < source_suspend_claimed_at) still blocks release.
    let (sbx_4, c4) = fx.claimed(&na, Lc::Started).await?;
    let mut b_tx = fx.pool.begin().await?;
    let t0: OffsetDateTime = sqlx::query_scalar(sql!("SELECT NOW()"))
        .fetch_one(&mut *b_tx)
        .await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut s_tx = fx.db.begin().await?;
    let s_pid = pg_pid((&mut s_tx).into_sqlx()).await?;
    let own = claim_source_suspend(&mut s_tx, &c4.fence(), &c4.source_pod_uid).await?;
    assert!(t0 < own.lifecycle_changed_at());
    let bak = tokio::spawn(async move {
        Snap::ready(sbx_4, na.id, t0).insert(&mut b_tx).await?;
        b_tx.commit().await?;
        TestResult::Ok(())
    });
    fx.commit_race(s_pid, s_tx, bak).await??;
    is!(fx.release(&c4.fence(), &c4.source_pod_uid).await => Err(E::ConcurrentSuspendInProgress(..)));
    assert_eq!(fx.lc(sbx_4).await?, "suspending");
    Ok(())
}

#[tokio::test]
async fn mutating_verbs_reject_non_read_committed_isolation() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c1) = fx.claimed(&na, Lc::Started).await?;
    let (f1, pod, g1) = (c1.fence(), &c1.source_pod_uid, ExecutionGeneration::new(1)?);
    let r = req(sbx, na.id, c1.source_execution_id, 1, pod, 1);
    let br = BindArtifactRequest {
        snapshot_id: SnapId::new(),
        local_artifact_id: ArtId::new(),
        expected_source_pod_uid: pod,
    };
    let cr = CompleteClaimRequest {
        destination_node_id: NodeId::new(),
        destination_execution_id: Uuid::now_v7(),
        used_fallback: false,
    };
    for iso in ["REPEATABLE READ", "SERIALIZABLE"] {
        let mut tx = fx.db.begin().await?;
        let stmt = format!("SET TRANSACTION ISOLATION LEVEL {iso}");
        sqlx::query(sqlx::AssertSqlSafe(stmt.as_str()))
            .execute((&mut tx).into_sqlx())
            .await?;
        for e in [
            authorize_operation(&mut tx, sbx, None).await.unwrap_err(),
            enroll(&mut tx, &r).await.unwrap_err(),
            claim_source_suspend(&mut tx, &f1, pod).await.unwrap_err(),
            bind_artifact(&mut tx, &f1, &br).await.unwrap_err(),
            complete(&mut tx, &f1, &cr).await.unwrap_err(),
            cancel(&mut tx, &f1).await.unwrap_err(),
            release_uncommitted_source_suspend_and_cancel(&mut tx, &f1, pod)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(e, E::UnsupportedTransactionIsolation(_)), "{e:?}");
        }
        assert!(
            suspend::claim(&mut tx, sbx, g1, pod, Lc::Started)
                .await
                .is_err()
        );
        assert!(
            rl::claim_user_restore_checked(&mut tx, sbx, 60, Uuid::now_v7(), 30, None)
                .await
                .is_err()
        );
        tx.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
async fn fences_node_published_finalization_and_ordinary_restores_until_owner_authorized()
-> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (sbx, c, ts) = fx.suspending(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let (snap, art) = fx.snap(Snap::for_claim(&c, ts + ms(10))).await?;
    let user = || rl::claim_user_restore_checked(p, sbx, 60, Uuid::now_v7(), 30, None);
    let mig_call = |tok, owner: &'static str, cg: ClaimGeneration| {
        let mut fc = f;
        (fc.owner_id, fc.claim_generation) = (owner, cg);
        async move { rl::claim_migration_restore_checked(p, sbx, 60, tok, 30, &fc).await }
    };
    let mig = |tok| mig_call(tok, "controller-a", f.claim_generation);

    let pub_json = serde_json::json!([{
        "sandbox_id": sbx.as_uuid(), "published_lifecycle": "suspended", "current_local_artifact_id": art.as_uuid(),
        "current_local_artifact_kind": "full", "current_local_artifact_origin": "suspend",
        "execution_generation": 1, "pod_uid": pod.as_str()
    }]);
    let binds = qpub::SuspendedProjectionBinds {
        recovery_receipt_kind: QKind::QuarantineRecovery,
        quarantine_source: QSrc::SbxManager,
        exact_policy: QPol::ExactSuspendArtifact,
        exact_or_pre_quarantine_policy: QPol::ExactOrPreQuarantineSuspendArtifact,
    };
    let mut tx = p.begin().await?;
    let rows = qpub::lock_suspended_projection_candidates(&mut *tx, na.id, pub_json.clone(), binds)
        .await?;
    let miss =
        suspend_reads::missing_suspending_pod_clear_marker(&mut *tx, sbx, 1, pod.as_str()).await?;
    tx.rollback().await?;
    assert!(rows.is_empty() && miss.is_none() && mig(Uuid::now_v7()).await?.is_none());

    is!(fx.bind(&f, snap, art, pod).await? => BindOut::Bound(_));
    let mut tx = p.begin().await?;
    let rows = qpub::lock_suspended_projection_candidates(&mut *tx, na.id, pub_json, binds).await?;
    assert_eq!(rows.len(), 1);
    let pa = ingest::PublishedSuspendArtifact {
        id: art,
        kind: ArtifactKind::Full,
        origin: ArtifactOrigin::Suspend,
    };
    let pe = ingest::PublishedExecutionIdentity {
        generation: ExecutionGeneration::new(1)?,
        pod_uid: pod.clone(),
        pod_uid_was_missing: false,
    };
    let cand = [ingest::SuspendedFinalizationCandidate {
        sandbox_id: sbx,
        clear_marker: rows[0].1,
        published_artifact: Some(pa),
        published_execution_identity: Some(pe),
    }];
    assert_eq!(
        ingest::finalize_suspended(&mut *tx, &cand).await?,
        [(sbx, false)]
    );
    tx.commit().await?;
    assert_eq!(fx.lc(sbx).await?, "suspended");

    let wrong = PodUid::parse(format!("pod-wrong-{sbx}"))?;
    is!(fx.bind(&f, snap, art, &wrong).await => Err(E::StaleSourceExecution(..)));
    is!(fx.bind(&f, snap, art, pod).await? => BindOut::AlreadyBound(_));

    let ev = rl::claim_evacuation_restore_checked(p, sbx, 60, 30, Some(Lc::Started)).await?;
    assert!(user().await?.is_none() && ev.is_none());
    for (o, g) in [
        ("other-owner", f.claim_generation),
        ("controller-a", ClaimGeneration::new(2)?),
    ] {
        assert!(mig_call(Uuid::now_v7(), o, g).await?.is_none());
    }
    let tok = Uuid::now_v7();
    let got_tok = mig(tok).await?.unwrap().restore_lease_token;
    assert_eq!(
        (got_tok, fx.lc(sbx).await?.as_str()),
        (Some(tok), "restoring")
    );

    let q_exp =
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1";
    fx.exec_u(q_exp, sbx.as_uuid()).await?;
    let mk = rl::claim_markerless_restoring_lease(p, sbx, 60, Uuid::now_v7(), 30).await?;
    assert!(mk.is_none() && user().await?.is_none() && mig(Uuid::now_v7()).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn prune_settled_preserves_live_generation_monotonicity_and_clears_deleted_sandboxes()
-> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (live_sbx, live_exec) = fx.sbx(&na, Lc::Started).await?;
    let live_pod = pod_uid(live_sbx, 1);
    let r1 = req(live_sbx, na.id, live_exec, 1, &live_pod, 1);
    let c1 = fx.enroll(&r1).await?.into_claim();
    fx.cancel(&c1.fence()).await?;
    let c2 = fx
        .enroll(&req(live_sbx, na.id, live_exec, 1, &live_pod, 2))
        .await?
        .into_claim();
    fx.cancel(&c2.fence()).await?;

    let (tomb_sbx, ct) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&ct.fence()).await?;
    let q_del = "UPDATE sandboxes SET lifecycle='deleted', placement='unplaced', active_node_id=NULL WHERE id=$1";
    fx.exec_u(q_del, tomb_sbx.as_uuid()).await?;
    let (gone_sbx, cg) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&cg.fence()).await?;
    fx.del_sbx(gone_sbx).await?;
    let (_, act_c) = fx.claimed(&na, Lc::Started).await?;

    let pruned = prune_settled(p, now() + TimeDuration::minutes(1), 100).await?;
    assert_eq!(pruned, 3);
    for (nonce, present) in [
        (c1.claim_nonce, false),
        (c2.claim_nonce, true),
        (ct.claim_nonce, false),
        (cg.claim_nonce, false),
        (act_c.claim_nonce, true),
    ] {
        assert_eq!(get_by_nonce(p, nonce).await?.is_some(), present);
    }
    let r = fx.enroll(&r1).await;
    is!(r => Err(E::StaleClaimGeneration(n, g, x)) if n == r1.claim_nonce && g.get() == 1 && x.get() == 3);
    let r3 = req(live_sbx, na.id, live_exec, 1, &live_pod, 3);
    assert_eq!(fx.enroll(&r3).await?.into_claim().claim_generation.get(), 3);
    Ok(())
}

#[tokio::test]
async fn preserves_v1_evacuation_markers_and_rejects_enrollment_collision() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (sbx_v1, exec_v1) = fx.sbx(&na, Lc::Started).await?;
    let q_mk = "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1";
    fx.exec_u(q_mk, sbx_v1.as_uuid()).await?;
    is!(fx.enroll_sbx(sbx_v1, &na, exec_v1, 1).await => Err(E::EvacuationMarkerActive(..)));
    let q_ev = sql!("SELECT evacuation_restore_target FROM sandboxes WHERE id = $1");
    let marker: Option<String> = sqlx::query_scalar(q_ev).bind(sbx_v1).fetch_one(p).await?;
    assert_eq!(marker.as_deref(), Some("started"));

    let (sbx_susp, _) = fx.sbx(&na, Lc::Suspended).await?;
    let q_s = "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL, evacuation_restore_target='started' WHERE id=$1";
    fx.exec_u(q_s, sbx_susp.as_uuid()).await?;
    fx.snap(Snap::ready(sbx_susp, na.id, now())).await?;
    let pend = evacuation_restores::pending(p, true).await?;
    assert!(pend.iter().any(|row| row.id == sbx_susp));
    Ok(())
}
