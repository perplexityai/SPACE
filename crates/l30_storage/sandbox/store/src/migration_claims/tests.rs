use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDb, try_pg_test_db_with_max_connections,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{
    ExecutionGeneration as Gen, SandboxId as Sbx, SandboxLifecycle as Lc,
    SandboxQuarantineRecoveryPolicy as QPol, SandboxQuarantineSource as QSrc,
    SandboxTransitionReceiptKind as QKind,
};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId as ArtId, SnapshotId as SnapId,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{AssertSqlSafe, PgPool};
use time::{Duration as TimeDuration, OffsetDateTime as Ts};
use tokio::task::JoinHandle as JH;
use uuid::Uuid;

use super::{
    BindArtifactOutcome as BindOut, CancelClaimOutcome as CancelOut, ClaimFence as Fence,
    ClaimGeneration as CG, ClaimStatus as St, CompleteClaimOutcome as DoneOut,
    EnrollOutcome as EnOut, MigrationClaim as Claim, MigrationClaimError as E,
    OperationAdmission as Adm, SourceLifecycle as SrcLc, SourceSuspendOwnership as Own, *,
};
use crate::action_stamp::{
    ActionStamp as ASt, StartSubstrate as Sub, stamp_action_lifecycle, stamp_started_after_start,
};
use crate::ingest::{
    PublishedExecutionIdentity, PublishedSuspendArtifact, SuspendedFinalizationCandidate,
    converge_published_restoring_to_started, finalize_suspended,
};
use crate::{
    drain, evacuation_restores, k8s_executions,
    memory_drop::{self, CandidateRead, MemoryDropRefusal},
    pod_tracking, quarantine_publication as qpub, ready_suspend_projection,
    restore_dispatch_fence as rdf, restore_lease as rl, suspend, suspend_reads, sweeper, wake,
};

macro_rules! is { ($v:expr => $($p:tt)+) => { match &$v { $($p)+ => {} o => panic!("{o:?}") } }; }
macro_rules! exec_sql { ($p:expr, $q:expr $(; $($a:expr),+)?) => { sqlx::query(AssertSqlSafe($q))$($(.bind($a))+)? .execute($p).await?; }; }
macro_rules! fx_or_skip { ($($n:expr)?) => { match Fx::open(0 $(+ $n)?).await? { Some(fx) => fx, None => return Ok(()) } }; }
macro_rules! fail_snap { ($p:expr, $id:expr) => { exec_sql!($p, "UPDATE snapshots SET state='failed' WHERE id=$1"; $id) }; }
macro_rules! snap_for {
    ($fx:expr, $c:expr, $ts:expr, $ms:expr) => {
        $fx.snap(Snap::for_claim($c, $ts + TimeDuration::milliseconds($ms)))
            .await?
    };
}
macro_rules! lock_proj {
    ($db:expr, $id:expr) => {
        ro_tx!($db, |tx| ready_suspend_projection::lock_candidates(
            &mut tx, $id
        )
        .await?)
        .len()
    };
}
macro_rules! run_tx {
    ($db:expr, |$tx:ident| $b:expr) => {{
        let mut $tx = $db.begin().await?;
        let r = $b;
        if r.is_ok() {
            $tx.commit().await?;
        }
        r
    }};
}
macro_rules! ro_tx {
    ($p:expr, |$tx:ident| $b:expr) => {{
        let mut $tx = $p.begin().await?;
        $b
    }};
}
fn pod_uid(s: Sbx, g: i64) -> PodUid {
    PodUid::parse(format!("pod-uid-{s}-{g}")).unwrap()
}
fn wrong_pod(s: Sbx) -> PodUid {
    PodUid::parse(format!("pod-wrong-{s}")).unwrap()
}
fn req<'a>(s: Sbx, n: NodeId, ex: Uuid, g: i64, p: &'a PodUid, cg: i64) -> EnrollClaimRequest<'a> {
    EnrollClaimRequest {
        claim_nonce: Uuid::now_v7(),
        sandbox_id: s,
        expected_claim_generation: CG::new(cg).unwrap(),
        campaign_id: "rollout-2026-12",
        wave_id: "wave-1",
        owner_id: "controller-a",
        source_node_id: n,
        source_execution_id: ex,
        source_execution_generation: Gen::new(g).unwrap(),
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
    sbx: Sbx,
    node: NodeId,
    g: Option<i64>,
    state: &'static str,
    manual: bool,
    nonce: Option<Uuid>,
    art: Option<ArtId>,
    ts: Ts,
    storage: Option<bool>,
}
impl Snap {
    fn ready(sbx: Sbx, node: NodeId, ts: Ts) -> Self {
        Self {
            sbx,
            node,
            g: Some(1),
            state: "ready",
            manual: false,
            nonce: None,
            art: None,
            ts,
            storage: Some(false),
        }
    }
    fn for_claim(c: &Claim, ts: Ts) -> Self {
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
    async fn insert(self, tx: &mut Tx<'_>) -> TestResult<(SnapId, ArtId)> {
        let ((snap, art), (orig, name)) = (
            (SnapId::new(), self.art.unwrap_or_default()),
            if self.manual {
                ("snapshot", Some("manual"))
            } else {
                ("suspend", None)
            },
        );
        let q = "INSERT INTO snapshots (id,sandbox_id,org_id,type,state,timestamp,source_node_id,local_artifact_id,artifact_kind,artifact_origin,artifact_snapshot_name,generation,migration_claim_nonce) VALUES ($1,$2,$3,'full',$4,$5,$6,$7,'full',$8,$9,$10,$11)";
        exec_sql!(tx.into_sqlx(), q; snap, self.sbx, SEED_ORG_ID, self.state, self.ts, self.node, art, orig, name, self.g, self.nonce);
        if let Some(orphaned) = self.storage {
            exec_sql!(tx.into_sqlx(), "INSERT INTO snapshot_storage_locations (snapshot_id,org_id,storage_connection_string,orphaned_at) VALUES ($1,$2,$3,$4)"; snap, SEED_ORG_ID, format!("s3://test-bucket/{snap}"), orphaned.then(Ts::now_utc));
        }
        Ok((snap, art))
    }
}
struct Fx {
    _db: TestDb,
    pool: PgPool,
    db: Db,
}
macro_rules! fx_verbs { ($(async fn $m:ident($($a:ident: $t:ty),*) -> $ret:ty => $f:ident;)*) => { $(async fn $m(&self, $($a: $t),*) -> Result<$ret, E> { run_tx!(&self.db, |tx| $f(&mut tx, $($a),*).await) })* }; }
impl Fx {
    async fn open(n: u32) -> TestResult<Option<Self>> {
        Ok(try_pg_test_db_with_max_connections(n.max(8))
            .await?
            .map(|t| Self {
                pool: t.pool.clone(),
                db: Db::from(t.pool.clone()),
                _db: t,
            }))
    }
    fx_verbs! {
        async fn enroll(r: &EnrollClaimRequest<'_>) -> EnOut => enroll;
        async fn auth(s: Sbx, f: Option<&Fence<'_>>) -> Adm => authorize_operation;
        async fn suspend(f: &Fence<'_>, p: &PodUid) -> Own => claim_source_suspend;
        async fn commit_susp(f: &Fence<'_>, p: &PodUid, a: ArtId) -> Claim => record_committed_source_suspend;
        async fn cancel(f: &Fence<'_>) -> CancelOut => cancel;
        async fn release(f: &Fence<'_>, p: &PodUid) -> CancelOut => release_uncommitted_source_suspend_and_cancel;
        async fn yield_unowned(f: &Fence<'_>, p: &PodUid) -> CancelOut => yield_to_unowned_source_suspend_and_cancel;
        async fn relinquish(f: &Fence<'_>, p: &PodUid) -> CancelOut => relinquish_committed_source_suspend_and_cancel;
        async fn cancel_superseded(f: &Fence<'_>) -> CancelOut => cancel_superseded_source_suspend;
    }
    async fn bind(&self, f: &Fence<'_>, s: SnapId, a: ArtId, p: &PodUid) -> Result<BindOut, E> {
        let r = BindArtifactRequest {
            snapshot_id: s,
            local_artifact_id: a,
            expected_source_pod_uid: p,
        };
        run_tx!(&self.db, |tx| bind_artifact(&mut tx, f, &r).await)
    }
    async fn complete(&self, f: &Fence<'_>, n: NodeId, ex: Uuid, fb: bool) -> Result<DoneOut, E> {
        let r = CompleteClaimRequest {
            destination_node_id: n,
            destination_execution_id: ex,
            used_fallback: fb,
        };
        run_tx!(&self.db, |tx| complete(&mut tx, f, &r).await)
    }
    async fn pin_art(&self, s: Sbx, art: Option<ArtId>) -> TestResult {
        let (k, o) = art.map_or((None, None), |_| (Some("full"), Some("suspend")));
        exec_sql!(&self.pool, "UPDATE sandboxes SET current_local_artifact_id=$2,current_local_artifact_kind=$3,current_local_artifact_origin=$4 WHERE id=$1"; s, art, k, o);
        Ok(())
    }
    async fn fin_art(&self, s: Sbx, a: ArtId) -> TestResult {
        let f = suspend::finalize_with_committed_artifact;
        run_tx!(&self.db, |tx| f(&mut tx, s, a, ArtifactKind::Full).await)?;
        Ok(())
    }
    async fn lock_pub(
        &self,
        n: NodeId,
        s: Sbx,
        a: ArtId,
        p: &PodUid,
        fin: bool,
    ) -> TestResult<usize> {
        let b = qpub::SuspendedProjectionBinds {
            recovery_receipt_kind: QKind::QuarantineRecovery,
            quarantine_source: QSrc::SbxManager,
            exact_policy: QPol::ExactSuspendArtifact,
            exact_or_pre_quarantine_policy: QPol::ExactOrPreQuarantineSuspendArtifact,
        };
        let j = serde_json::json!([{"sandbox_id": s.as_uuid(), "published_lifecycle": "suspended", "current_local_artifact_id": a.as_uuid(), "current_local_artifact_kind": "full", "current_local_artifact_origin": "suspend", "execution_generation": 1, "pod_uid": p.as_str()}]);
        let mut tx = self.pool.begin().await?;
        let r = qpub::lock_suspended_projection_candidates(&mut *tx, n, j, b).await?;
        if fin {
            let art = PublishedSuspendArtifact {
                id: a,
                kind: ArtifactKind::Full,
                origin: ArtifactOrigin::Suspend,
            };
            let id = PublishedExecutionIdentity {
                generation: Gen::new(1)?,
                pod_uid: p.clone(),
                pod_uid_was_missing: false,
            };
            let c = SuspendedFinalizationCandidate {
                sandbox_id: s,
                clear_marker: r[0].1,
                published_artifact: Some(art),
                published_execution_identity: Some(id),
            };
            assert_eq!(finalize_suspended(&mut *tx, &[c]).await?, [(s, false)]);
            tx.commit().await?;
        }
        Ok(r.len())
    }
    async fn node(&self) -> TestResult<TestNode> {
        let id = NodeId::new();
        insert_ready_worker_node(&self.pool, id).await?;
        let k8s = format!("k8s-node-{id}");
        exec_sql!(&self.pool, "INSERT INTO node_k8s (node_id,k8s_node_name,k8s_node_uid) VALUES ($1,$2,$3) ON CONFLICT (node_id) DO UPDATE SET k8s_node_name=EXCLUDED.k8s_node_name"; id, &k8s, format!("uid-{id}"));
        Ok(TestNode { id, k8s })
    }
    async fn exec(&self, s: Sbx, n: &TestNode, g: i64) -> TestResult<Uuid> {
        let id = Uuid::now_v7();
        exec_sql!(&self.pool, "INSERT INTO sandbox_k8s_executions (id,sandbox_id,generation,pod_name,pod_namespace,pod_uid,pod_ip,k8s_node_name,state,active) VALUES ($1,$2,$3,$4,'sandboxes',$5,'10.0.0.2'::inet,$6,'running',TRUE)"; id, s, g, format!("pod-{s}-{g}"), format!("pod-uid-{s}-{g}"), &n.k8s);
        Ok(id)
    }
    async fn sbx(&self, n: &TestNode, lc: Lc) -> TestResult<(Sbx, Uuid)> {
        let s = Sbx::new();
        exec_sql!(&self.pool, "INSERT INTO sandboxes (id,user_id,org_id,managed_by,lifecycle,placement,active_node_id,placement_changed_at,network_policy_generation) VALUES ($1,$2,$3,$4,$5,'placed',$6,NOW(),1)"; s, SEED_USER_ID, SEED_ORG_ID, SubstrateKind::Kubernetes, lc.as_str(), n.id);
        Ok((s, self.exec(s, n, 1).await?))
    }
    async fn enroll_gen(&self, s: Sbx, n: &TestNode, e: Uuid, g: i64, cg: i64) -> Result<EnOut, E> {
        self.enroll(&req(s, n.id, e, g, &pod_uid(s, g), cg)).await
    }
    async fn claimed(&self, n: &TestNode, lc: Lc) -> TestResult<(Sbx, Claim)> {
        let (s, e) = self.sbx(n, lc).await?;
        Ok((s, self.enroll_gen(s, n, e, 1, 1).await?.into_claim()))
    }
    async fn suspending(&self, n: &TestNode, lc: Lc) -> TestResult<(Sbx, Claim, Ts)> {
        let (s, c) = self.claimed(n, lc).await?;
        let own = self.suspend(&c.fence(), &c.source_pod_uid).await?;
        Ok((s, c, own.lifecycle_changed_at()))
    }
    async fn lc(&self, s: Sbx) -> TestResult<String> {
        Ok(crate::get(&self.pool, s).await?.unwrap().lifecycle)
    }
    async fn snap(&self, p: Snap) -> TestResult<(SnapId, ArtId)> {
        run_tx!(&self.db, |tx| p.insert(&mut tx).await)
    }
    async fn restore(&self, s: Sbx, n: &TestNode, lc: SrcLc, g: i64) -> TestResult<Uuid> {
        let e = self.exec(s, n, g).await?;
        exec_sql!(&self.pool, "UPDATE sandboxes SET lifecycle=$2,placement='placed',active_node_id=$3,placement_changed_at=NOW() WHERE id=$1"; s, lc.as_str(), n.id);
        Ok(e)
    }
    fn spawn_suspend(&self, c: &Claim) -> JH<Result<Own, E>> {
        let (db, c) = (self.db.clone(), c.clone());
        let f = claim_source_suspend;
        tokio::spawn(
            async move { run_tx!(&db, |tx| f(&mut tx, &c.fence(), &c.source_pod_uid).await) },
        )
    }
    async fn lock_tx(&self, s: Option<Sbx>) -> TestResult<(Tx<'_>, i32)> {
        let mut tx = self.db.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(tx.into_sqlx())
            .await?;
        if let Some(sbx) = s {
            exec_sql!(tx.into_sqlx(), "SELECT id FROM sandboxes WHERE id=$1 FOR UPDATE"; sbx);
        }
        Ok((tx, pid))
    }
    async fn wait_blocked(&self, pid: i32, min: i64) -> TestResult {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        let q = sql!(
            "SELECT COUNT(*) FILTER (WHERE wait_event_type='Lock' AND pid<>$1),BOOL_OR($1::int=ANY(pg_blocking_pids(pid))) FROM pg_stat_activity WHERE datname=current_database()"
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
    async fn replace_pod(&self, s: Sbx, n: &TestNode, orig: &PodUid) -> TestResult<PodUid> {
        let repl = PodUid::parse(format!("pod-repl-{s}"))?;
        let q =
            sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active");
        let ts: Ts = sqlx::query_scalar(q).bind(s).fetch_one(&self.pool).await?;
        let m = k8s_executions::materialize::record_pod_metadata_on_node;
        let (o, r, k) = (
            Some(orig.as_str()),
            Some(repl.as_str()),
            Some(n.k8s.as_str()),
        );
        assert!(m(&self.pool, s, 1, o, Some(ts), r, Some("10.0.0.3"), k).await?);
        Ok(repl)
    }
    async fn assert_gone_node_spared(&self, n: &TestNode, s: Sbx, d: Duration) -> TestResult {
        exec_sql!(&self.pool, "UPDATE nodes SET drain_phase='draining',drain_mode='forced',drain_engine=NULL WHERE id=$1"; n.id);
        let (lcs, uid) = (&["suspending", "restoring"], format!("uid-{}", n.id));
        let mut tx = self.db.begin().await?;
        let l = drain::lock_failable_residents_on_gone_node(&mut tx, n.id, lcs).await?;
        let f = drain::fail_resident_sandboxes_on_gone_node;
        let fl = f(&mut tx, n.id, "draining", lcs, Some(&uid), &[s], d).await?;
        assert!(l.is_empty() && fl.is_empty());
        Ok(())
    }
    async fn commit_race<R>(&self, pid: i32, tx: Tx<'_>, t: JH<R>) -> TestResult<R> {
        self.wait_blocked(pid, 1).await?;
        tx.commit().await?;
        Ok(t.await.unwrap())
    }
}

#[tokio::test]
async fn full_lifecycle_started_and_paused_with_preferred_and_fallback_completion() -> TestResult {
    is!(CG::new(0) => Err(E::InvalidInput("claim_generation", _)));
    is!(CG::new(-5) => Err(E::InvalidInput("claim_generation", _)));
    assert_eq!(CG::new(7)?.get(), 7);
    assert!(
        [St::Claimed, St::Suspending, St::ArtifactBound]
            .into_iter()
            .all(St::is_active)
    );
    assert!(
        [St::Completed, St::Cancelled]
            .into_iter()
            .all(St::is_settled)
    );
    assert_eq!(
        (Lc::from(SrcLc::Started), Lc::from(SrcLc::Paused)),
        (Lc::Started, Lc::Paused)
    );
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    for (lc, src_lc, fb) in [
        (Lc::Started, SrcLc::Started, false),
        (Lc::Paused, SrcLc::Paused, true),
    ] {
        let (sbx, ex) = fx.sbx(&na, lc).await?;
        let pod = pod_uid(sbx, 1);
        let mut r = req(sbx, na.id, ex, 1, &pod, 1);
        r.preferred_cohort = Some(("node_group", "ng-2"));
        let e1 = fx.enroll(&r).await?;
        is!(e1 => EnOut::Enrolled(_));
        let c = e1.into_claim();
        is!(fx.enroll(&r).await? => EnOut::AlreadyEnrolled(c2) if *c2 == c);
        assert!(c.source_lifecycle == src_lc && c.status == St::Claimed && c.source_pod_uid == pod);
        let mut bad = r;
        bad.owner_id = "other-controller";
        is!(fx.enroll(&bad).await => Err(E::IdempotencyConflict(..)));
        let f = c.fence();
        is!(fx.auth(sbx, None).await? => Adm::BlockedByActiveClaim { .. });
        is!(fx.auth(sbx, Some(&f)).await? => Adm::AuthorizedOwner(_));
        let l1 = list_active_by_status(p, St::Claimed, None, 10).await?.len();
        let l2 = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", None, 10)
            .await?
            .len();
        let l3 = list_active_for_source_node(p, na.id, None, 10).await?.len();
        assert_eq!((l1, l2, l3), (1, 1, 1));
        if !fb {
            let (sbx2, c2) = fx.claimed(&na, Lc::Started).await?;
            let p1 = list_active_by_status(p, St::Claimed, None, 1).await?;
            let cur = Some(p1[0].scan_cursor());
            let p2 = list_active_by_status(p, St::Claimed, cur, 1).await?;
            let w2 = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", cur, 1).await?;
            let n2 = list_active_for_source_node(p, na.id, cur, 1).await?;
            assert_eq!((p1.len(), p2.len()), (1, 1));
            assert!(p1[0].claim_nonce != p2[0].claim_nonce && p2 == w2 && p2 == n2);
            fx.cancel(&c2.fence()).await?;
            assert!(get_active(p, sbx2).await?.is_none());
        }
        for st in [ASt::Pause, ASt::Resume, ASt::Stop, ASt::Suspend] {
            assert!(!stamp_action_lifecycle(&fx.db, sbx, st).await?);
        }
        let own = fx.suspend(&f, &pod).await?;
        is!(own => Own::Claimed(..));
        let (cs, ts) = (own.claim(), own.lifecycle_changed_at());
        is!(fx.suspend(&f, &pod).await? => Own::AlreadyOwned(cs2, _) if cs2.claim_nonce == cs.claim_nonce);
        assert!(cs.status == St::Suspending && fx.lc(sbx).await? == "suspending");
        is!(fx.cancel(&f).await => Err(E::InvalidSandboxLifecycle(..)));
        let del_art = ArtId::new();
        let sp_del = Snap::for_claim(cs, ts + TimeDuration::milliseconds(5))
            .with(|s| (s.state, s.art, s.storage) = ("deleting", Some(del_art), Some(false)));
        fx.snap(sp_del).await?;
        is!(fx.commit_susp(&f, &pod, del_art).await => Err(E::ArtifactClaimedForDeletion(_, a)) if *a == del_art);
        let (snap, art) = snap_for!(fx, cs, ts, 10);
        fx.commit_susp(&f, &pod, art).await?;
        fx.commit_susp(&f, &pod, art).await?;
        is!(fx.commit_susp(&f, &pod, ArtId::new()).await => Err(E::CommittedArtifactMismatch(..)));
        let bo = fx.bind(&f, snap, art, &pod).await?;
        is!(bo => BindOut::Bound(_));
        let b = bo.into_claim();
        is!(fx.bind(&f, snap, art, &pod).await? => BindOut::AlreadyBound(b2) if b2.artifact_binding == b.artifact_binding);
        is!(fx.bind(&f, SnapId::new(), art, &pod).await => Err(E::IdempotencyConflict(..)));
        assert_eq!(b.artifact_binding.as_ref().unwrap().snapshot_id, snap);
        fx.fin_art(sbx, art).await?;
        let dst = fx.restore(sbx, &nb, src_lc, 2).await?;
        is!(fx.complete(&f, na.id, dst, fb).await => Err(E::InvalidCompletion(..)));
        let co = fx.complete(&f, nb.id, dst, fb).await?;
        is!(co => DoneOut::Completed(_));
        let done = co.into_claim();
        is!(fx.complete(&f, nb.id, dst, fb).await? => DoneOut::AlreadyCompleted(_));
        is!(fx.complete(&f, nb.id, dst, !fb).await => Err(E::IdempotencyConflict(..)));
        assert_eq!(done.completion.as_ref().unwrap().used_fallback, fb);
        assert!(get_active(p, sbx).await?.is_none());
        assert_eq!(
            get_by_nonce(p, c.claim_nonce).await?.unwrap().status,
            St::Completed
        );
        is!(fx.auth(sbx, None).await? => Adm::NoActiveClaim);
    }
    Ok(())
}

#[tokio::test]
async fn monotonic_generations_fencing_isolation_and_pruning() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let r1 = req(sbx, na.id, ex, 1, &pod, 1);
    let c1 = fx.enroll(&r1).await?.into_claim();
    let (f1, mut f_own, mut f_gen) = (c1.fence(), c1.fence(), c1.fence());
    (f_own.owner_id, f_gen.claim_generation) = ("rogue-owner", CG::new(2)?);
    is!(fx.cancel(&f_own).await => Err(E::WrongOwner(..)));
    is!(fx.cancel(&f_gen).await => Err(E::StaleClaimGeneration(..)));
    is!(fx.auth(sbx, Some(&f_own)).await? => Adm::BlockedByActiveClaim { .. });
    is!(fx.auth(sbx, Some(&f_gen)).await? => Adm::BlockedByActiveClaim { .. });
    is!(fx.enroll_gen(sbx, &na, ex, 1, 2).await => Err(E::AlreadyClaimed { .. }));
    // Every mutating verb and `authorize_operation` rejects non-READ COMMITTED isolation.
    let (r_iso, a0) = (req(sbx, na.id, ex, 1, &pod, 2), ArtId::new());
    let ba = BindArtifactRequest {
        snapshot_id: SnapId::new(),
        local_artifact_id: a0,
        expected_source_pod_uid: &pod,
    };
    let cr = CompleteClaimRequest {
        destination_node_id: nb.id,
        destination_execution_id: Uuid::now_v7(),
        used_fallback: false,
    };
    macro_rules! rr { ($tx:ident => $call:expr) => {{ let mut $tx = fx.db.begin().await?; exec_sql!($tx.into_sqlx(), "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); is!($call.await => Err(E::UnsupportedTransactionIsolation(iso)) if iso == "repeatable read"); $tx.rollback().await?; }}; }
    rr!(tx => enroll(&mut tx, &r_iso));
    rr!(tx => authorize_operation(&mut tx, sbx, Some(&f1)));
    rr!(tx => claim_source_suspend(&mut tx, &f1, &pod));
    rr!(tx => record_committed_source_suspend(&mut tx, &f1, &pod, a0));
    rr!(tx => bind_artifact(&mut tx, &f1, &ba));
    rr!(tx => complete(&mut tx, &f1, &cr));
    rr!(tx => cancel(&mut tx, &f1));
    rr!(tx => release_uncommitted_source_suspend_and_cancel(&mut tx, &f1, &pod));
    rr!(tx => yield_to_unowned_source_suspend_and_cancel(&mut tx, &f1, &pod));
    rr!(tx => relinquish_committed_source_suspend_and_cancel(&mut tx, &f1, &pod));
    rr!(tx => cancel_superseded_source_suspend(&mut tx, &f1));
    let (sbx_w, _) = fx.sbx(&na, Lc::Paused).await?;
    let mut w_tx = fx.db.begin().await?;
    exec_sql!(
        w_tx.into_sqlx(),
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    );
    let _ = wake::complete_wake(&mut w_tx, sbx_w, true)
        .await
        .unwrap_err();
    w_tx.rollback().await?;
    assert_eq!(fx.lc(sbx_w).await?, "paused");
    is!(fx.cancel(&f1).await? => CancelOut::Cancelled(_));
    is!(fx.cancel(&f1).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.enroll(&r1).await => Err(E::InvalidClaimStatus { actual: St::Cancelled, .. }));
    is!(fx.suspend(&f1, &pod).await => Err(E::InvalidClaimStatus { actual: St::Cancelled, .. }));
    is!(fx.enroll_gen(sbx, &na, ex, 1, 1).await => Err(E::StaleClaimGeneration(_, g, e)) if g.get()==1 && e.get()==2);
    let c2 = fx.enroll_gen(sbx, &na, ex, 1, 2).await?.into_claim();
    assert_eq!(latest_claim_generation(p, sbx).await?.unwrap().get(), 2);
    let f2 = c2.fence();
    fx.suspend(&f2, &pod).await?;
    exec_sql!(p, "UPDATE sandboxes SET lifecycle='restoring' WHERE id=$1"; sbx);
    is!(fx.cancel(&f2).await => Err(E::InvalidSandboxLifecycle(..)));
    let del_q = sql!("DELETE FROM sandboxes WHERE id=$1");
    let _ = sqlx::query(del_q).bind(sbx).execute(p).await.unwrap_err();
    exec_sql!(p, "UPDATE sandboxes SET lifecycle='deleted' WHERE id=$1"; sbx);
    is!(fx.cancel(&f2).await? => CancelOut::Cancelled(_));
    assert!(get_active(p, sbx).await?.is_none());
    let (live, lex) = fx.sbx(&na, Lc::Started).await?;
    let l1 = fx.enroll_gen(live, &na, lex, 1, 1).await?.into_claim();
    fx.cancel(&l1.fence()).await?;
    let l2 = fx.enroll_gen(live, &na, lex, 1, 2).await?.into_claim();
    fx.cancel(&l2.fence()).await?;
    let (del_sbx, del_c) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&del_c.fence()).await?;
    exec_sql!(p, "DELETE FROM sandboxes WHERE id=$1"; del_sbx);
    let (del_f, del_pod) = (del_c.fence(), &del_c.source_pod_uid);
    is!(fx.cancel(&del_f).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.release(&del_f, del_pod).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.yield_unowned(&del_f, del_pod).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.relinquish(&del_f, del_pod).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.cancel_superseded(&del_f).await? => CancelOut::AlreadyCancelled(_));
    is!(fx.release(&Fence { owner_id: "other", ..del_f }, del_pod).await => Err(E::WrongOwner(..)));
    assert_eq!(
        prune_settled(p, Ts::now_utc() + TimeDuration::minutes(1), 100).await?,
        4
    );
    for (n, keep) in [
        (l1.claim_nonce, false),
        (l2.claim_nonce, true),
        (del_c.claim_nonce, false),
        (c2.claim_nonce, false),
    ] {
        assert_eq!(get_by_nonce(p, n).await?.is_some(), keep);
    }
    is!(fx.enroll_gen(live, &na, lex, 1, 2).await => Err(E::StaleClaimGeneration(_, g, e)) if g.get()==2 && e.get()==3);
    is!(fx.enroll_gen(live, &na, lex, 1, 3).await? => EnOut::Enrolled(c) if c.claim_generation.get()==3);
    Ok(())
}

#[tokio::test]
async fn race_enrollment_and_idle_auto_suspend_ownership() -> TestResult {
    let fx = fx_or_skip!(16);
    let na = fx.node().await?;
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let (lock_tx, pid) = fx.lock_tx(Some(sbx)).await?;
    let tasks = ["c1", "c2", "c3", "c4", "c5", "c6"].map(|owner| {
        let (db, pod) = (fx.db.clone(), pod.clone());
        tokio::spawn(async move {
            let mut r = req(sbx, na.id, ex, 1, &pod, 1);
            r.owner_id = owner;
            run_tx!(&db, |tx| enroll(&mut tx, &r).await)
        })
    });
    fx.wait_blocked(pid, 6).await?;
    lock_tx.commit().await?;
    let (mut ok, mut dup) = (0, 0);
    for t in tasks {
        match t.await.unwrap() {
            Ok(EnOut::Enrolled(_)) => ok += 1,
            Err(E::AlreadyClaimed { .. }) => dup += 1,
            o => panic!("unexpected: {o:?}"),
        }
    }
    assert_eq!((ok, dup), (1, 5));
    // Concurrent idle BeginArtifactBackup (holding FK share lock on `sandboxes`) blocks `enroll`.
    let (sbx1, ex1) = fx.sbx(&na, Lc::Started).await?;
    let (pod1, db) = (pod_uid(sbx1, 1), fx.db.clone());
    let (mut tx1, pid1) = fx.lock_tx(None).await?;
    Snap::ready(sbx1, na.id, Ts::now_utc())
        .with(|s| (s.state, s.storage) = ("creating", None))
        .insert(&mut tx1)
        .await?;
    let t1 = tokio::spawn(async move {
        let r = req(sbx1, na.id, ex1, 1, &pod1, 1);
        run_tx!(&db, |tx| enroll(&mut tx, &r).await)
    });
    is!(fx.commit_race(pid1, tx1, t1).await? => Err(E::ConcurrentSuspendInProgress(..)));
    assert!(get_active(&fx.pool, sbx1).await?.is_none());
    // Idle auto-suspend winning after `enroll` rejects `claim_source_suspend` and ambiguous `bind`.
    let (sbx2, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod2) = (c.fence(), &c.source_pod_uid);
    let (mut tx2, pid2) = fx.lock_tx(Some(sbx2)).await?;
    let (snap, art) = Snap::ready(sbx2, na.id, Ts::now_utc())
        .insert(&mut tx2)
        .await?;
    suspend::finalize_with_committed_artifact(&mut tx2, sbx2, art, ArtifactKind::Full).await?;
    let t2 = fx.spawn_suspend(&c);
    is!(fx.commit_race(pid2, tx2, t2).await? => Err(E::InvalidSandboxLifecycle(_, a, "started")) if a == "suspended");
    is!(fx.bind(&f, snap, art, pod2).await => Err(E::AmbiguousOrUnownedSuspend(..)));
    is!(fx.cancel(&f).await? => CancelOut::Cancelled(_));
    // Post-T1 unowned idle suspend is locked out of projection/bind until explicit yield.
    let (sbx3, c3, ts3) = fx.suspending(&na, Lc::Started).await?;
    let (f3, pod3) = (c3.fence(), &c3.source_pod_uid);
    let ms10 = TimeDuration::milliseconds(10);
    let (idle_snap, idle_art) = fx.snap(Snap::ready(sbx3, na.id, ts3 + ms10)).await?;
    assert_eq!(lock_proj!(&fx.db, idle_snap), 0);
    assert_eq!(fx.lock_pub(na.id, sbx3, idle_art, pod3, false).await?, 0);
    is!(fx.release(&f3, pod3).await => Err(E::ConcurrentSuspendInProgress(..)));
    fx.commit_susp(&f3, pod3, idle_art).await?;
    is!(fx.bind(&f3, idle_snap, idle_art, pod3).await => Err(E::ArtifactNotEligible(_, m)) if m.contains("migration_claim_nonce"));
    is!(fx.cancel(&f3).await => Err(E::InvalidSandboxLifecycle(..)));
    is!(fx.release(&f3, pod3).await => Err(E::StaleSourceExecution(..)));
    is!(fx.yield_unowned(&f3, pod3).await? => CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx3).await?, "suspending");
    assert_eq!(lock_proj!(&fx.db, idle_snap), 1);
    assert_eq!(fx.lock_pub(na.id, sbx3, idle_art, pod3, false).await?, 1);
    // Yield is rejected if no unowned snapshot exists or if a migration-owned snapshot exists.
    let (sbx4, c4, ts4) = fx.suspending(&na, Lc::Started).await?;
    let (f4, pod4) = (c4.fence(), &c4.source_pod_uid);
    is!(fx.yield_unowned(&f4, pod4).await => Err(E::InvalidSandboxLifecycle(..)));
    fx.snap(Snap::ready(sbx4, na.id, ts4 + ms10)).await?;
    fx.snap(Snap::for_claim(&c4, ts4 + ms10)).await?;
    is!(fx.yield_unowned(&f4, pod4).await => Err(E::InvalidSandboxLifecycle(..)));
    Ok(())
}

#[tokio::test]
async fn race_ordinary_suspend_claim_after_enroll_is_not_adopted_or_reverted() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p, g1) = (fx.node().await?, &fx.pool, Gen::new(1)?);
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    // Current-version ordinary `suspend::claim` is fenced while a migration claim is active.
    assert!(!suspend::claim(p, sbx, g1, pod, Lc::Started).await?);
    // Mixed-version pre-fence writer transitions to `suspending` before `claim_source_suspend`.
    let (mut tx, pid) = fx.lock_tx(Some(sbx)).await?;
    let q_s = "UPDATE sandboxes SET lifecycle='suspending',lifecycle_changed_at=NOW() WHERE id=$1";
    exec_sql!(tx.into_sqlx(), q_s; sbx);
    let t = fx.spawn_suspend(&c);
    is!(fx.commit_race(pid, tx, t).await? => Err(E::InvalidSandboxLifecycle(_, actual, "started")) if actual == "suspending");
    is!(fx.release(&f, pod).await => Err(E::InvalidClaimStatus { actual: St::Claimed, .. }));
    is!(fx.cancel(&f).await? => CancelOut::Cancelled(_));
    assert_eq!(fx.lc(sbx).await?, "suspending");
    // Once `claim_source_suspend` owns the transition, ordinary suspend + reads stay fenced
    // until release, after which ordinary suspend can claim again.
    let (sbx2, c2) = fx.claimed(&na, Lc::Started).await?;
    let pod2 = c2.source_pod_uid.clone();
    let (mut tx2, pid2) = fx.lock_tx(None).await?;
    is!(claim_source_suspend(&mut tx2, &c2.fence(), &pod2).await? => Own::Claimed(..));
    let (p2, pod2_c) = (p.clone(), pod2.clone());
    let t2 = tokio::spawn(async move { suspend::claim(&p2, sbx2, g1, &pod2_c, Lc::Started).await });
    let claimed = fx.commit_race(pid2, tx2, t2).await??;
    let held = suspend_reads::claim_held(p, sbx2, g1, &pod2).await?;
    let comm = suspend_reads::committed_marker(p, sbx2, g1, &pod2).await?;
    assert!(!claimed && fx.lc(sbx2).await? == "suspending" && !held && comm.is_none());
    is!(fx.release(&c2.fence(), &pod2).await? => CancelOut::Cancelled(_));
    is!(fx.release(&c2.fence(), &pod2).await? => CancelOut::AlreadyCancelled(_));
    assert!(suspend::claim(p, sbx2, g1, &pod2, Lc::Started).await?);
    assert!(suspend_reads::claim_held(p, sbx2, g1, &pod2).await?);
    // Release reverts `paused` with wrong-pod rejected, and refuses once a backup or commit exists.
    let (sbx_p, c_p, _) = fx.suspending(&na, Lc::Paused).await?;
    is!(fx.release(&c_p.fence(), &wrong_pod(sbx_p)).await => Err(E::StaleSourceExecution(..)));
    is!(fx.release(&c_p.fence(), &c_p.source_pod_uid).await? => CancelOut::Cancelled(_));
    assert!(fx.lc(sbx_p).await? == "paused" && get_active(p, sbx_p).await?.is_none());
    let (sbx_b, c_b, ts_b) = fx.suspending(&na, Lc::Started).await?;
    let (fb, pod_b) = (c_b.fence(), &c_b.source_pod_uid);
    is!(fx.relinquish(&fb, pod_b).await => Err(E::SourceSuspendNotCommitted(..)));
    let sp_new = Snap::for_claim(&c_b, ts_b + TimeDuration::milliseconds(10));
    let sp_cr = sp_new.with(|s| (s.state, s.storage) = ("creating", None));
    let (snap_b, art_b) = fx.snap(sp_cr).await?;
    is!(fx.release(&fb, pod_b).await => Err(E::ConcurrentSuspendInProgress(..)));
    fx.commit_susp(&fb, pod_b, art_b).await?;
    is!(fx.relinquish(&fb, pod_b).await => Err(E::ConcurrentSuspendInProgress(..)));
    fail_snap!(p, snap_b);
    let (snap_ok, _) = fx.snap(sp_new.with(|s| s.art = Some(art_b))).await?;
    is!(fx.relinquish(&fb, pod_b).await => Err(E::ConcurrentSuspendInProgress(..)));
    fail_snap!(p, snap_ok);
    // A permanently unbindable claim-stamped `ready` backup (pre-cutoff) must not wedge recovery.
    let sp_old =
        Snap::for_claim(&c_b, ts_b - TimeDuration::seconds(1)).with(|s| s.art = Some(art_b));
    let (snap_pre, _) = fx.snap(sp_old).await?;
    is!(fx.bind(&fb, snap_pre, art_b, pod_b).await => Err(E::ArtifactNotEligible(_, m)) if m.contains("predates"));
    is!(fx.yield_unowned(&fb, pod_b).await => Err(E::InvalidSandboxLifecycle(..)));
    is!(fx.release(&fb, pod_b).await => Err(E::StaleSourceExecution(..)));
    is!(fx.relinquish(&fb, &wrong_pod(sbx_b)).await => Err(E::StaleSourceExecution(..)));
    is!(fx.relinquish(&fb, pod_b).await? => CancelOut::Cancelled(_));
    is!(fx.relinquish(&fb, pod_b).await? => CancelOut::AlreadyCancelled(_));
    let cm_b = suspend_reads::committed_marker(p, sbx_b, g1, pod_b).await?;
    assert_eq!(fx.lc(sbx_b).await?, "suspending");
    assert!(get_active(p, sbx_b).await?.is_none() && cm_b.is_some());
    // Preserve v1 evacuation markers and fence both acquisition orders + concurrent race.
    exec_sql!(p, "UPDATE nodes SET drain_phase='draining',drain_mode='forced',drain_engine=NULL WHERE id=$1"; na.id);
    let (sbx_v1, ex_v1) = fx.sbx(&na, Lc::Started).await?;
    assert!(drain::claim_evacuation_suspend(p, sbx_v1, na.id, Lc::Started).await?);
    is!(fx.enroll_gen(sbx_v1, &na, ex_v1, 1, 1).await => Err(E::EvacuationMarkerActive(s, m)) if *s == sbx_v1 && m == "started");
    let (sbx_v3, ex_v3) = fx.sbx(&na, Lc::Started).await?;
    let (mut tx_v3, pid_v3) = fx.lock_tx(None).await?;
    is!(enroll(&mut tx_v3, &req(sbx_v3, na.id, ex_v3, 1, &pod_uid(sbx_v3, 1), 1)).await? => EnOut::Enrolled(_));
    let p_v3 = p.clone();
    let t_v3 = tokio::spawn(async move {
        drain::claim_evacuation_suspend(&p_v3, sbx_v3, na.id, Lc::Started).await
    });
    assert!(!fx.commit_race(pid_v3, tx_v3, t_v3).await??);
    assert!(!drain::claim_evacuation_suspend(p, sbx_v3, na.id, Lc::Started).await?);
    assert_eq!(fx.lc(sbx_v3).await?, "started");
    let (sbx_susp, _) = fx.sbx(&na, Lc::Suspended).await?;
    exec_sql!(p, "UPDATE sandboxes SET placement='unplaced',active_node_id=NULL,evacuation_restore_target='started' WHERE id=$1"; sbx_susp);
    fx.snap(Snap::ready(sbx_susp, na.id, Ts::now_utc())).await?;
    let pend = evacuation_restores::pending(p, true).await?;
    assert!(pend.iter().any(|r| r.id == sbx_susp));
    Ok(())
}

#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let q_ret = "UPDATE sandbox_k8s_executions SET active=FALSE,state='replaced' WHERE id=$1";
    let (sbx, ex1) = fx.sbx(&na, Lc::Started).await?;
    exec_sql!(p, q_ret; ex1);
    let (ex2, pod2) = (fx.exec(sbx, &na, 2).await?, pod_uid(sbx, 2));
    is!(fx.enroll_gen(sbx, &na, ex1, 1, 1).await => Err(E::StaleSourceExecution(..)));
    let c = fx.enroll_gen(sbx, &na, ex2, 2, 1).await?.into_claim();
    let f = c.fence();
    let sus_ts = fx.suspend(&f, &pod2).await?.lifecycle_changed_at();
    let ms = TimeDuration::milliseconds;
    let ok_ts = sus_ts + ms(20);
    let b = Snap::for_claim(&c, ok_ts);
    let (unc_snap, unc_art) = fx.snap(b.with(|s| s.ts = ok_ts - ms(2))).await?;
    is!(fx.bind(&f, unc_snap, unc_art, &pod2).await => Err(E::SourceSuspendNotCommitted(..)));
    fail_snap!(p, unc_snap);
    fx.commit_susp(&f, &pod2, ArtId::new()).await?;
    for spec in [
        b.with(|s| s.nonce = None),
        b.with(|s| s.nonce = Some(Uuid::now_v7())),
        b.with(|s| s.ts = sus_ts - ms(5_000)),
        b.with(|s| s.g = None),
        b.with(|s| s.g = Some(1)),
        b.with(|s| s.node = nb.id),
        b.with(|s| s.manual = true),
        b.with(|s| s.storage = Some(true)),
        b.with(|s| (s.state, s.ts) = ("creating", ok_ts - ms(5))),
    ] {
        let (snap, art) = fx.snap(spec).await?;
        fx.pin_art(sbx, Some(art)).await?;
        is!(fx.bind(&f, snap, art, &pod2).await => Err(E::ArtifactNotEligible(..)));
        if spec.state == "creating" {
            fail_snap!(p, snap);
        }
    }
    let old_art = ArtId::new();
    fx.snap(b.with(|s| {
        (s.state, s.art, s.ts, s.storage) = ("failed", Some(old_art), ok_ts + ms(5), None)
    }))
    .await?;
    let (good_snap, good_art) = fx.snap(b.with(|s| s.ts = ok_ts + ms(20))).await?;
    let (late_snap, _) = fx
        .snap(b.with(|s| (s.art, s.ts) = (Some(old_art), ok_ts + ms(50))))
        .await?;
    fx.pin_art(sbx, Some(old_art)).await?;
    is!(fx.bind(&f, late_snap, old_art, &pod2).await => Err(E::ArtifactNotEligible(_, m)) if m.contains("current full suspend capture"));
    is!(fx.bind(&f, good_snap, good_art, &pod2).await => Err(E::CommittedArtifactMismatch(..)));
    fx.pin_art(sbx, Some(good_art)).await?;
    is!(fx.bind(&f, good_snap, good_art, &pod2).await? => BindOut::Bound(_));
    // Missing `node_k8s` mapping fails `enroll`/`complete`; missing `pod_ip` fails `complete`.
    fx.fin_art(sbx, good_art).await?;
    let no_map = fx.node().await?;
    let (sbx_nm, ex_nm) = fx.sbx(&no_map, Lc::Started).await?;
    exec_sql!(p, "DELETE FROM node_k8s WHERE node_id=$1"; no_map.id);
    is!(fx.enroll_gen(sbx_nm, &no_map, ex_nm, 1, 1).await => Err(E::StaleSourceExecution(..)));
    let dst_nm = fx.restore(sbx, &no_map, SrcLc::Started, 3).await?;
    is!(fx.complete(&f, no_map.id, dst_nm, false).await => Err(E::InvalidCompletion(_, m)) if m.contains("routable running successor"));
    exec_sql!(p, q_ret; dst_nm);
    let dst_ip = fx.restore(sbx, &nb, SrcLc::Started, 4).await?;
    exec_sql!(p, "UPDATE sandbox_k8s_executions SET pod_ip=NULL WHERE id=$1"; dst_ip);
    is!(fx.complete(&f, nb.id, dst_ip, false).await => Err(E::InvalidCompletion(_, m)) if m.contains("routable running successor"));
    exec_sql!(p, "UPDATE sandbox_k8s_executions SET pod_ip='10.0.0.9'::inet WHERE id=$1"; dst_ip);
    is!(fx.complete(&f, nb.id, dst_ip, false).await? => DoneOut::Completed(_));
    // In-place pod replacement on same (execution_id, generation) rejects both UIDs on every source transition.
    let (sbx_c, c_c) = fx.claimed(&na, Lc::Started).await?;
    let repl_c = fx.replace_pod(sbx_c, &na, &c_c.source_pod_uid).await?;
    for pod in [&c_c.source_pod_uid, &repl_c] {
        is!(fx.suspend(&c_c.fence(), pod).await => Err(E::StaleSourceExecution(..)));
    }
    assert_eq!(fx.lc(sbx_c).await?, "started");
    let (sbx_p, c_p, p_ts) = fx.suspending(&na, Lc::Started).await?;
    let (p_snap, p_art) = snap_for!(fx, &c_p, p_ts, 10);
    let f_p = c_p.fence();
    is!(fx.cancel_superseded(&f_p).await => Err(E::InvalidSandboxLifecycle(..)));
    let repl_p = fx.replace_pod(sbx_p, &na, &c_p.source_pod_uid).await?;
    for pod in [&c_p.source_pod_uid, &repl_p] {
        is!(fx.suspend(&f_p, pod).await => Err(E::StaleSourceExecution(..)));
        is!(fx.commit_susp(&f_p, pod, p_art).await => Err(E::StaleSourceExecution(..)));
        is!(fx.bind(&f_p, p_snap, p_art, pod).await => Err(E::StaleSourceExecution(..)));
        is!(fx.release(&f_p, pod).await => Err(E::StaleSourceExecution(..)));
        is!(fx.yield_unowned(&f_p, pod).await => Err(E::StaleSourceExecution(..)));
    }
    let qst = sql!(
        "SELECT e.state, s.current_local_artifact_id FROM sandbox_k8s_executions e JOIN sandboxes s ON s.id=e.sandbox_id WHERE e.id=$1"
    );
    let (st, ca): (String, Option<ArtId>) = sqlx::query_as(qst)
        .bind(c_p.source_execution_id)
        .fetch_one(p)
        .await?;
    assert!(
        st == "running"
            && ca.is_none()
            && get_active(p, sbx_p).await?.unwrap().status == St::Suspending
    );
    is!(fx.cancel(&f_p).await => Err(E::InvalidSandboxLifecycle(..)));
    is!(fx.cancel_superseded(&f_p).await? => CancelOut::Cancelled(_));
    is!(fx.cancel_superseded(&f_p).await? => CancelOut::AlreadyCancelled(_));
    assert!(get_active(p, sbx_p).await?.is_none() && fx.lc(sbx_p).await? == "suspending");
    Ok(())
}

#[tokio::test]
async fn fences_node_published_finalization_and_ordinary_restores_until_owner_authorized()
-> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let (sbx, c, ts) = fx.suspending(&na, Lc::Paused).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let (snap, art) = snap_for!(fx, &c, ts, 10);
    let user = || rl::claim_user_restore_checked(p, sbx, 60, Uuid::now_v7(), 30, None);
    let mig_call = |ttl, tok, owner_id: &'static str, claim_generation: ClaimGeneration| {
        let fc = Fence {
            owner_id,
            claim_generation,
            ..f
        };
        async move { rl::claim_migration_restore_checked(p, sbx, ttl, tok, 30, &fc).await }
    };
    let mig = |tok| mig_call(60, tok, "controller-a", f.claim_generation);
    let cm = suspend_reads::missing_suspending_pod_clear_marker;
    let miss = ro_tx!(&fx.db, |tx| cm(&mut tx, sbx, 1, pod.as_str()).await?);
    assert!(fx.lock_pub(na.id, sbx, art, pod, false).await? == 0 && miss.is_none());
    assert!(mig(Uuid::now_v7()).await?.is_none());
    let mut t_uncomm = p.begin().await?;
    exec_sql!(&mut *t_uncomm, "UPDATE sandboxes SET lifecycle='suspended' WHERE id=$1"; sbx);
    assert!(
        tokio::time::timeout(Duration::from_millis(250), user())
            .await??
            .is_none()
    );
    t_uncomm.rollback().await?;
    fx.commit_susp(&f, pod, art).await?;
    assert_eq!(lock_proj!(&fx.db, snap), 0);
    is!(fx.bind(&f, snap, art, pod).await? => BindOut::Bound(_));
    assert_eq!(
        (
            lock_proj!(&fx.db, snap),
            fx.lock_pub(na.id, sbx, art, pod, true).await?
        ),
        (1, 1)
    );
    assert_eq!(fx.lc(sbx).await?, "suspended");
    is!(fx.bind(&f, snap, art, &wrong_pod(sbx)).await => Err(E::StaleSourceExecution(..)));
    is!(fx.bind(&f, snap, art, pod).await? => BindOut::AlreadyBound(_));
    let ev = rl::claim_evacuation_restore_checked(p, sbx, 60, 30, Some(Lc::Paused)).await?;
    assert!(user().await?.is_none() && ev.is_none());
    let (cg, cg2) = (f.claim_generation, CG::new(2)?);
    for (ttl, o, g) in [
        (0, "controller-a", cg),
        (-5, "controller-a", cg),
        (60, "other", cg),
        (60, "controller-a", cg2),
    ] {
        assert!(mig_call(ttl, Uuid::now_v7(), o, g).await?.is_none());
    }
    for bad_art in [None, Some(ArtId::new())] {
        fx.pin_art(sbx, bad_art).await?;
        assert!(mig(Uuid::now_v7()).await?.is_none());
    }
    fx.pin_art(sbx, Some(art)).await?;
    let qr = "UPDATE sandbox_k8s_executions SET active=TRUE,restore_dispatch_fence_token=$2,restore_dispatch_fence_expires_at=NOW() WHERE sandbox_id=$1";
    exec_sql!(p, qr; sbx, Uuid::now_v7());
    exec_sql!(p, "UPDATE sandboxes SET lifecycle_changed_at=NOW()-INTERVAL '1 minute' WHERE id=$1"; sbx);
    let rev = ro_tx!(&fx.db, |tx| rdf::take_over_reverted_user_restore(
        &mut tx,
        sbx,
        60,
        Uuid::now_v7(),
        60
    )
    .await?);
    assert!(rev.is_none());
    exec_sql!(p, "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1"; sbx);
    exec_sql!(p, "DELETE FROM node_k8s WHERE node_id=$1"; na.id);
    let seal_d = Duration::from_secs(60);
    ro_tx!(&fx.db, |tx| {
        let sealed = memory_drop::seal(&mut tx, sbx, Uuid::now_v7(), seal_d).await?;
        let cand0 = memory_drop::candidate(p, sbx, CandidateRead::Plain).await?;
        let ref0 = memory_drop::refusal(p, sbx).await?;
        assert!(sealed.is_none() && cand0.is_none() && ref0 == Some(MemoryDropRefusal::Placed));
        cancel(&mut tx, &f).await?;
        assert!(
            memory_drop::candidate(&mut tx, sbx, CandidateRead::Plain)
                .await?
                .is_some()
        );
    });
    let tok = Uuid::now_v7();
    let mut aged = p.begin().await?;
    exec_sql!(&mut *aged, "SELECT pg_sleep(1.2)");
    let got = rl::claim_migration_restore_checked(&mut aged, sbx, 1, tok, 30, &f).await?;
    aged.commit().await?;
    assert_eq!(got.unwrap().restore_lease_token, Some(tok));
    assert!(mig(Uuid::now_v7()).await?.is_none() && fx.lc(sbx).await? == "restoring");
    fx.restore(sbx, &nb, SrcLc::Paused, 2).await?;
    let qp1 = "UPDATE sandboxes SET lifecycle='restoring',restore_lease_expires_at=NOW()-INTERVAL '1 hour',restore_lease_token=$2,lifecycle_changed_at=NOW()-INTERVAL '1 hour' WHERE id=$1";
    let qp2 = "UPDATE sandbox_k8s_executions SET restore_dispatch_fence_token=$2,restore_dispatch_fence_expires_at=NOW()-INTERVAL '1 second' WHERE sandbox_id=$1 AND active";
    exec_sql!(p, qp1; sbx, tok);
    exec_sql!(p, qp2; sbx, tok);
    let age = pplx_space_durations::PositiveDuration::new_panic(seal_d);
    let (k8s, lcs) = (
        SubstrateKind::Kubernetes.as_str(),
        &["suspending", "restoring"],
    );
    fx.assert_gone_node_spared(&nb, sbx, seal_d).await?;
    assert!(
        drain::abandon_stale_resident_sandboxes(p, nb.id, age, lcs)
            .await?
            .is_empty()
    );
    ro_tx!(&fx.db, |tx| {
        let unsent = rdf::take_over_unsent_user_restore(&mut tx, sbx, 60, Uuid::now_v7()).await?;
        let conv = sweeper::converge_restoring(&mut tx, sbx, k8s, Lc::Started, age).await?;
        assert!(unsent.is_none() && !conv);
    });
    let ps = serde_json::json!([{"sandbox_id": sbx.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "heartbeat"}]);
    assert!(
        converge_published_restoring_to_started(&fx.db, nb.id, ps)
            .await?
            .is_empty()
    );
    let r_w = wake::complete_redriven_wake(p, sbx).await?
        || wake::complete_wake(&fx.db, sbx, true).await?
        || wake::complete_wake(&fx.db, sbx, false).await?
        || stamp_action_lifecycle(&fx.db, sbx, ASt::Stop).await?
        || stamp_action_lifecycle(&fx.db, sbx, ASt::Start(Sub::ClaimsRestoring)).await?
        || stamp_started_after_start(&fx.db, sbx, Sub::ClaimsRestoring).await?;
    assert!(!r_w && fx.lc(sbx).await? == "restoring");
    let ng = fx.node().await?;
    let (sbx_g, c_g, ts_g) = fx.suspending(&ng, Lc::Started).await?;
    snap_for!(fx, &c_g, ts_g, 10);
    fx.assert_gone_node_spared(&ng, sbx_g, seal_d).await?;
    assert_eq!(fx.lc(sbx_g).await?, "suspending");
    exec_sql!(p, "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1"; sbx);
    let rec = pod_tracking::recover_markerless_restoring_after_execution_cleanup;
    run_tx!(&fx.db, |tx| rec(&mut tx, sbx).await)?;
    let mk = rl::claim_markerless_restoring_lease(p, sbx, 60, Uuid::now_v7(), 30).await?;
    assert!(mk.is_none() && user().await?.is_none() && mig(Uuid::now_v7()).await?.is_some());
    Ok(())
}
