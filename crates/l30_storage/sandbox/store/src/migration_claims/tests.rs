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
use sqlx::{AssertSqlSafe, PgPool};
use time::{Duration as TimeDuration, OffsetDateTime as Ts};
use uuid::Uuid;

use super::{
    BindArtifactOutcome as BindOut, CancelClaimOutcome as CancelOut, ClaimFence as Fence,
    ClaimStatus as St, CompleteClaimOutcome as DoneOut, EnrollOutcome as EnOut,
    MigrationClaimError as E, OperationAdmission as Adm, SourceLifecycle as SrcLc,
    SourceSuspendOwnership as Own, *,
};
use crate::ingest::{
    PublishedExecutionIdentity, PublishedSuspendArtifact, SuspendedFinalizationCandidate,
    converge_published_restoring_to_started, finalize_suspended,
};
use crate::{
    evacuation_restores, k8s_executions, quarantine_publication as qpub, ready_suspend_projection,
    restore_dispatch_fence as rdf, restore_lease as rl, suspend, suspend_reads, sweeper, wake,
};

macro_rules! is {
    ($v:expr => $($p:tt)+) => { match &$v { $($p)+ => {} other => panic!("unexpected: {other:?}") } };
}
macro_rules! take {
    ($v:expr => $p:pat => $o:expr) => {
        match $v {
            $p => $o,
            other => panic!("unexpected: {other:?}"),
        }
    };
}
macro_rules! fx_or_skip {
    () => {
        fx_or_skip!(8)
    };
    ($n:expr) => {
        match try_pg_test_db_with_max_connections($n).await? {
            Some(t) => Fx {
                pool: t.pool.clone(),
                db: Db::from(t.pool.clone()),
                _db: t,
            },
            None => return Ok(()),
        }
    };
}
macro_rules! exec_sql {
    ($pool:expr, $q:expr $(; $($a:expr),+)?) => {
        sqlx::query(AssertSqlSafe($q))$($(.bind($a))+)? .execute($pool).await?;
    };
}
macro_rules! run_tx {
    ($db:expr, |$tx:ident| $body:expr) => {{
        let mut $tx = $db.begin().await?;
        let r = $body;
        if r.is_ok() {
            $tx.commit().await?;
        } else {
            $tx.rollback().await?;
        }
        r
    }};
}

fn pod_uid(sbx: SandboxId, g: i64) -> PodUid {
    PodUid::parse(format!("pod-uid-{sbx}-{g}")).unwrap()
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
    ts: Ts,
    storage: Option<bool>,
}
impl Snap {
    fn ready(sbx: SandboxId, node: NodeId, ts: Ts) -> Self {
        let (g, state, origin, storage) = (Some(1), "ready", Some("suspend"), Some(false));
        Self {
            sbx,
            node,
            g,
            state,
            origin,
            name: None,
            nonce: None,
            art: None,
            ts,
            storage,
        }
    }
    fn for_claim(c: &MigrationClaim, ts: Ts) -> Self {
        let (g, nonce) = (
            Some(c.source_execution_generation.get()),
            Some(c.claim_nonce),
        );
        Self {
            g,
            nonce,
            ..Self::ready(c.sandbox_id, c.source_node_id, ts)
        }
    }
    fn with(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
    async fn insert(self, tx: &mut Tx<'_>) -> TestResult<(SnapId, ArtId)> {
        let (snap, art) = (SnapId::new(), self.art.unwrap_or_else(ArtId::new));
        let q = "INSERT INTO snapshots (id,sandbox_id,org_id,type,state,timestamp,source_node_id,\
                 local_artifact_id,artifact_kind,artifact_origin,artifact_snapshot_name,generation,\
                 migration_claim_nonce) VALUES ($1,$2,$3,'full',$4,$5,$6,$7,'full',$8,$9,$10,$11)";
        exec_sql!(tx.into_sqlx(), q; snap, self.sbx, SEED_ORG_ID, self.state, self.ts,
            self.node, art, self.origin, self.name, self.g, self.nonce);
        if let Some(orphaned) = self.storage {
            let uri = format!("s3://test-bucket/snapshots/{snap}");
            let ql = "INSERT INTO snapshot_storage_locations (snapshot_id,org_id,\
                      storage_connection_string,orphaned_at) VALUES ($1,$2,$3,$4)";
            exec_sql!(tx.into_sqlx(), ql; snap, SEED_ORG_ID, uri, orphaned.then(Ts::now_utc));
        }
        Ok((snap, art))
    }
}

struct Fx {
    _db: TestDb,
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
        async fn commit_susp(f: &Fence<'_>, p: &PodUid, a: ArtId) -> MigrationClaim => record_committed_source_suspend;
        async fn cancel(f: &Fence<'_>) -> CancelOut => cancel;
        async fn release(f: &Fence<'_>, p: &PodUid) -> CancelOut => release_uncommitted_source_suspend_and_cancel;
        async fn yield_unowned(f: &Fence<'_>, p: &PodUid) -> CancelOut => yield_to_unowned_source_suspend_and_cancel;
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
    async fn pin_art(&self, s: SandboxId, art: Option<ArtId>) -> TestResult {
        let (k, o) = art.map_or((None, None), |_| (Some("full"), Some("suspend")));
        let q = "UPDATE sandboxes SET current_local_artifact_id=$2,\
                 current_local_artifact_kind=$3,current_local_artifact_origin=$4 WHERE id=$1";
        exec_sql!(&self.pool, q; s, art, k, o);
        Ok(())
    }
    async fn lock_pub(
        &self,
        n: NodeId,
        s: SandboxId,
        a: ArtId,
        p: &PodUid,
        commit: bool,
    ) -> TestResult<usize> {
        let binds = qpub::SuspendedProjectionBinds {
            recovery_receipt_kind: QKind::QuarantineRecovery,
            quarantine_source: QSrc::SbxManager,
            exact_policy: QPol::ExactSuspendArtifact,
            exact_or_pre_quarantine_policy: QPol::ExactOrPreQuarantineSuspendArtifact,
        };
        let j = serde_json::json!([{
            "sandbox_id": s.as_uuid(), "published_lifecycle": "suspended",
            "current_local_artifact_id": a.as_uuid(), "current_local_artifact_kind": "full",
            "current_local_artifact_origin": "suspend", "execution_generation": 1, "pod_uid": p.as_str(),
        }]);
        let mut tx = self.pool.begin().await?;
        let r = qpub::lock_suspended_projection_candidates(&mut *tx, n, j, binds).await?;
        let len = r.len();
        if commit {
            let pa = PublishedSuspendArtifact {
                id: a,
                kind: ArtifactKind::Full,
                origin: ArtifactOrigin::Suspend,
            };
            let pe = PublishedExecutionIdentity {
                generation: ExecutionGeneration::new(1)?,
                pod_uid: p.clone(),
                pod_uid_was_missing: false,
            };
            let cand = [SuspendedFinalizationCandidate {
                sandbox_id: s,
                clear_marker: r[0].1,
                published_artifact: Some(pa),
                published_execution_identity: Some(pe),
            }];
            assert_eq!(finalize_suspended(&mut *tx, &cand).await?, [(s, false)]);
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        Ok(len)
    }
    async fn lock_proj(&self, snap: SnapId) -> TestResult<usize> {
        let mut tx = self.pool.begin().await?;
        let r = ready_suspend_projection::lock_candidates(&mut *tx, snap).await?;
        tx.rollback().await?;
        Ok(r.len())
    }
    async fn node(&self) -> TestResult<TestNode> {
        let id = NodeId::new();
        insert_ready_worker_node(&self.pool, id).await?;
        let (k8s, uid) = (format!("k8s-node-{id}"), format!("uid-{id}"));
        let q = "INSERT INTO node_k8s (node_id,k8s_node_name,k8s_node_uid) VALUES ($1,$2,$3) \
                 ON CONFLICT (node_id) DO UPDATE SET k8s_node_name=EXCLUDED.k8s_node_name";
        exec_sql!(&self.pool, q; id, &k8s, uid);
        Ok(TestNode { id, k8s })
    }
    async fn exec(&self, s: SandboxId, n: &TestNode, g: i64) -> TestResult<Uuid> {
        let (id, pn, pu) = (
            Uuid::now_v7(),
            format!("pod-{s}-{g}"),
            format!("pod-uid-{s}-{g}"),
        );
        let q = "INSERT INTO sandbox_k8s_executions (id,sandbox_id,generation,pod_name,\
                 pod_namespace,pod_uid,pod_ip,k8s_node_name,state,active) VALUES ($1,$2,$3,$4,\
                 'sandboxes',$5,'10.0.0.2'::inet,$6,'running',TRUE)";
        exec_sql!(&self.pool, q; id, s, g, pn, pu, &n.k8s);
        Ok(id)
    }
    async fn sbx(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, Uuid)> {
        let s = SandboxId::new();
        let q = "INSERT INTO sandboxes (id,user_id,org_id,managed_by,lifecycle,placement,\
                 active_node_id,placement_changed_at,network_policy_generation) \
                 VALUES ($1,$2,$3,$4,$5,'placed',$6,NOW(),1)";
        exec_sql!(&self.pool, q; s, SEED_USER_ID, SEED_ORG_ID, SubstrateKind::Kubernetes, lc.as_str(), n.id);
        Ok((s, self.exec(s, n, 1).await?))
    }
    async fn enroll_gen(
        &self,
        s: SandboxId,
        n: &TestNode,
        e: Uuid,
        g: i64,
        cg: i64,
    ) -> Result<EnOut, E> {
        self.enroll(&req(s, n.id, e, g, &pod_uid(s, g), cg)).await
    }
    async fn claimed(&self, n: &TestNode, lc: Lc) -> TestResult<(SandboxId, MigrationClaim)> {
        let (s, e) = self.sbx(n, lc).await?;
        Ok((s, self.enroll_gen(s, n, e, 1, 1).await?.into_claim()))
    }
    async fn suspending(
        &self,
        n: &TestNode,
        lc: Lc,
    ) -> TestResult<(SandboxId, MigrationClaim, Ts)> {
        let (s, c) = self.claimed(n, lc).await?;
        let own = self.suspend(&c.fence(), &c.source_pod_uid).await?;
        Ok((s, c, own.lifecycle_changed_at()))
    }
    async fn lc(&self, s: SandboxId) -> TestResult<String> {
        Ok(crate::get(&self.pool, s).await?.unwrap().lifecycle)
    }
    async fn snap(&self, p: Snap) -> TestResult<(SnapId, ArtId)> {
        run_tx!(&self.db, |tx| p.insert(&mut tx).await)
    }
    async fn restore(&self, s: SandboxId, n: &TestNode, lc: SrcLc, g: i64) -> TestResult<Uuid> {
        let e = self.exec(s, n, g).await?;
        let q = "UPDATE sandboxes SET lifecycle=$2,placement='placed',active_node_id=$3,\
                 placement_changed_at=NOW() WHERE id=$1";
        exec_sql!(&self.pool, q; s, lc.as_str(), n.id);
        Ok(e)
    }
    fn spawn_suspend(&self, c: &MigrationClaim) -> tokio::task::JoinHandle<Result<Own, E>> {
        let (db, s, n, g) = (
            self.db.clone(),
            c.sandbox_id,
            c.claim_nonce,
            c.claim_generation,
        );
        let pod = c.source_pod_uid.clone();
        tokio::spawn(async move {
            let fc = Fence {
                claim_nonce: n,
                sandbox_id: s,
                claim_generation: g,
                owner_id: "controller-a",
            };
            run_tx!(&db, |tx| claim_source_suspend(&mut tx, &fc, &pod).await)
        })
    }
    async fn lock_tx(&self, s: Option<SandboxId>) -> TestResult<(Tx<'_>, i32)> {
        let mut tx = self.db.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(tx.into_sqlx())
            .await?;
        if let Some(sbx) = s {
            let q = sql!("SELECT id FROM sandboxes WHERE id=$1 FOR UPDATE");
            let _: Uuid = sqlx::query_scalar(q)
                .bind(sbx)
                .fetch_one(tx.into_sqlx())
                .await?;
        }
        Ok((tx, pid))
    }
    async fn wait_blocked(&self, pid: i32, min: i64) -> TestResult {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        let q = sql!(
            "SELECT COUNT(*) FILTER (WHERE wait_event_type='Lock' AND pid<>$1),\
             BOOL_OR($1::int=ANY(pg_blocking_pids(pid))) FROM pg_stat_activity \
             WHERE datname=current_database()"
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
        tx: Tx<'_>,
        t: tokio::task::JoinHandle<R>,
    ) -> TestResult<R> {
        self.wait_blocked(pid, 1).await?;
        tx.commit().await?;
        Ok(t.await.unwrap())
    }
}

#[test]
fn claim_generation_and_status_validation() {
    is!(ClaimGeneration::new(0) => Err(E::InvalidInput("claim_generation", _)));
    is!(ClaimGeneration::new(-5) => Err(E::InvalidInput("claim_generation", _)));
    assert_eq!(ClaimGeneration::new(7).unwrap().get(), 7);
    assert!(St::Claimed.is_active() && St::Suspending.is_active() && St::ArtifactBound.is_active());
    assert!(St::Completed.is_settled() && St::Cancelled.is_settled());
    assert!(Lc::from(SrcLc::Started) == Lc::Started && Lc::from(SrcLc::Paused) == Lc::Paused);
}

#[tokio::test]
async fn full_lifecycle_started_and_paused_with_preferred_and_fallback_completion() -> TestResult {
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
        let c = take!(fx.enroll(&r).await? => EnOut::Enrolled(c) => c);
        is!(fx.enroll(&r).await? => EnOut::AlreadyEnrolled(c2) if *c2 == c);
        assert!(c.source_lifecycle == src_lc && c.status == St::Claimed && c.source_pod_uid == pod);

        let mut bad = r;
        bad.owner_id = "other-controller";
        is!(fx.enroll(&bad).await => Err(E::IdempotencyConflict(..)));
        let f = c.fence();
        is!(fx.auth(sbx, None).await? => Adm::BlockedByActiveClaim { .. });
        is!(fx.auth(sbx, Some(&f)).await? => Adm::AuthorizedOwner(_));
        let st = list_active_by_status(p, St::Claimed, 10).await?.len();
        let cw = list_active_for_campaign_wave(p, "rollout-2026-12", "wave-1", 10)
            .await?
            .len();
        let sn = list_active_for_source_node(p, na.id, 10).await?.len();
        assert_eq!((st, cw, sn), (1, 1, 1));

        let (cs, ts) = take!(fx.suspend(&f, &pod).await? => Own::Claimed(cs, ts) => (cs, ts));
        is!(fx.suspend(&f, &pod).await? => Own::AlreadyOwned(cs2, _) if cs2.claim_nonce == cs.claim_nonce);
        assert!(cs.status == St::Suspending && fx.lc(sbx).await? == "suspending");
        is!(fx.cancel(&f).await => Err(E::InvalidSandboxLifecycle(..)));

        let (snap, art) = fx
            .snap(Snap::for_claim(&cs, ts + TimeDuration::milliseconds(10)))
            .await?;
        fx.commit_susp(&f, &pod, art).await?;
        fx.commit_susp(&f, &pod, art).await?;
        is!(fx.commit_susp(&f, &pod, ArtId::new()).await => Err(E::CommittedArtifactMismatch(..)));

        let b = take!(fx.bind(&f, snap, art, &pod).await? => BindOut::Bound(b) => b);
        is!(fx.bind(&f, snap, art, &pod).await? => BindOut::AlreadyBound(b2) if b2.artifact_binding == b.artifact_binding);
        is!(fx.bind(&f, SnapId::new(), art, &pod).await => Err(E::IdempotencyConflict(..)));
        assert_eq!(b.artifact_binding.as_ref().unwrap().snapshot_id, snap);

        let k = ArtifactKind::Full;
        run_tx!(&fx.db, |tx| suspend::finalize_with_committed_artifact(
            &mut tx, sbx, art, k
        )
        .await)?;
        let dst = fx.restore(sbx, &nb, src_lc, 2).await?;
        is!(fx.complete(&f, na.id, dst, fb).await => Err(E::InvalidCompletion(..)));
        let done = take!(fx.complete(&f, nb.id, dst, fb).await? => DoneOut::Completed(d) => d);
        is!(fx.complete(&f, nb.id, dst, fb).await? => DoneOut::AlreadyCompleted(_));
        is!(fx.complete(&f, nb.id, dst, !fb).await => Err(E::IdempotencyConflict(..)));
        assert_eq!(done.completion.as_ref().unwrap().used_fallback, fb);
        let settled = get_by_nonce(p, c.claim_nonce).await?.unwrap().status;
        assert!(get_active(p, sbx).await?.is_none() && settled == St::Completed);
        is!(fx.auth(sbx, None).await? => Adm::NoActiveClaim);
    }
    Ok(())
}

#[tokio::test]
async fn monotonic_generations_fencing_rejections_and_no_resurrection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let r1 = req(sbx, na.id, ex, 1, &pod, 1);
    let c1 = fx.enroll(&r1).await?.into_claim();
    let (f1, mut f_own, mut f_gen) = (c1.fence(), c1.fence(), c1.fence());
    f_own.owner_id = "rogue-owner";
    f_gen.claim_generation = ClaimGeneration::new(2)?;
    is!(fx.cancel(&f_own).await => Err(E::WrongOwner(..)));
    is!(fx.cancel(&f_gen).await => Err(E::StaleClaimGeneration(..)));
    is!(fx.auth(sbx, Some(&f_own)).await? => Adm::BlockedByActiveClaim { .. });
    is!(fx.auth(sbx, Some(&f_gen)).await? => Adm::BlockedByActiveClaim { .. });
    is!(fx.enroll_gen(sbx, &na, ex, 1, 2).await => Err(E::AlreadyClaimed { .. }));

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
    let del = sqlx::query(sql!("DELETE FROM sandboxes WHERE id=$1")).bind(sbx);
    assert!(del.execute(p).await.is_err());
    exec_sql!(p, "UPDATE sandboxes SET lifecycle='deleted' WHERE id=$1"; sbx);
    is!(fx.cancel(&f2).await? => CancelOut::Cancelled(_));
    assert!(get_active(p, sbx).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn concurrent_competing_enrollments_admit_exactly_one_winner() -> TestResult {
    let fx = fx_or_skip!(16);
    let na = fx.node().await?;
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let (lock_tx, pid) = fx.lock_tx(Some(sbx)).await?;

    let mut tasks = Vec::new();
    for owner in ["ctrl-1", "ctrl-2", "ctrl-3", "ctrl-4", "ctrl-5", "ctrl-6"] {
        let (db, pod) = (fx.db.clone(), pod.clone());
        tasks.push(tokio::spawn(async move {
            let mut r = req(sbx, na.id, ex, 1, &pod, 1);
            r.owner_id = owner;
            run_tx!(&db, |tx| enroll(&mut tx, &r).await)
        }));
    }
    fx.wait_blocked(pid, 6).await?;
    lock_tx.commit().await?;

    let (mut ok, mut dup) = (0, 0);
    for t in tasks {
        match t.await.unwrap() {
            Ok(EnOut::Enrolled(_)) => ok += 1,
            Err(E::AlreadyClaimed { .. }) => dup += 1,
            other => panic!("unexpected: {other:?}"),
        }
    }
    assert_eq!((ok, dup), (1, 5));
    Ok(())
}

#[tokio::test]
async fn race_enroll_vs_concurrent_idle_begin_artifact_backup() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    let pod = pod_uid(sbx, 1);
    let (mut tx_b, pid) = fx.lock_tx(Some(sbx)).await?;
    let sp =
        Snap::ready(sbx, na.id, Ts::now_utc()).with(|s| (s.state, s.storage) = ("creating", None));
    sp.insert(&mut tx_b).await?;

    let db = fx.db.clone();
    let t = tokio::spawn(async move {
        let r = req(sbx, na.id, ex, 1, &pod, 1);
        run_tx!(&db, |tx| enroll(&mut tx, &r).await)
    });
    is!(fx.commit_race(pid, tx_b, t).await? => Err(E::ConcurrentSuspendInProgress(..)));
    assert!(get_active(&fx.pool, sbx).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn race_idle_auto_suspend_after_enroll_rejects_handshake_and_ambiguous_bind() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let (mut tx, pid) = fx.lock_tx(Some(sbx)).await?;
    let (snap, art) = Snap::ready(sbx, na.id, Ts::now_utc())
        .insert(&mut tx)
        .await?;
    suspend::finalize_with_committed_artifact(&mut tx, sbx, art, ArtifactKind::Full).await?;

    let t = fx.spawn_suspend(&c);
    is!(fx.commit_race(pid, tx, t).await? => Err(E::InvalidSandboxLifecycle(_, actual, "started")) if actual == "suspended");
    is!(fx.bind(&f, snap, art, pod).await => Err(E::AmbiguousOrUnownedSuspend(..)));
    is!(fx.cancel(&f).await? => CancelOut::Cancelled(_));
    Ok(())
}

#[tokio::test]
async fn race_claim_source_suspend_locks_out_post_t1_idle_projection_and_bind() -> TestResult {
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c, ts) = fx.suspending(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let ms10 = TimeDuration::milliseconds(10);

    let (idle_snap, idle_art) = fx.snap(Snap::ready(sbx, na.id, ts + ms10)).await?;
    let p0 = fx.lock_proj(idle_snap).await?;
    let q0 = fx.lock_pub(na.id, sbx, idle_art, pod, false).await?;
    assert_eq!((p0, q0), (0, 0));
    is!(fx.release(&f, pod).await => Err(E::ConcurrentSuspendInProgress(..)));
    fx.commit_susp(&f, pod, idle_art).await?;
    is!(fx.bind(&f, idle_snap, idle_art, pod).await => Err(E::ArtifactNotEligible(_, m)) if m.contains("migration_claim_nonce"));
    is!(fx.cancel(&f).await => Err(E::InvalidSandboxLifecycle(..)));
    is!(fx.release(&f, pod).await => Err(E::StaleSourceExecution(..)));

    // Yielding cancels the claim without reverting `sandboxes.lifecycle = 'suspending'`.
    is!(fx.yield_unowned(&f, pod).await? => CancelOut::Cancelled(_));
    let p1 = fx.lock_proj(idle_snap).await?;
    let q1 = fx.lock_pub(na.id, sbx, idle_art, pod, false).await?;
    assert!(fx.lc(sbx).await? == "suspending" && p1 == 1 && q1 == 1);

    // Yield is rejected if no unowned snapshot exists or if a migration-owned snapshot exists.
    let (sbx2, c2, ts2) = fx.suspending(&na, Lc::Started).await?;
    let (f2, pod2) = (c2.fence(), &c2.source_pod_uid);
    is!(fx.yield_unowned(&f2, pod2).await => Err(E::InvalidSandboxLifecycle(..)));
    fx.snap(Snap::ready(sbx2, na.id, ts2 + ms10)).await?;
    fx.snap(Snap::for_claim(&c2, ts2 + ms10)).await?;
    is!(fx.yield_unowned(&f2, pod2).await => Err(E::InvalidSandboxLifecycle(..)));
    Ok(())
}

#[tokio::test]
async fn race_ordinary_suspend_claim_after_enroll_is_not_adopted_or_reverted() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p, g1) = (fx.node().await?, &fx.pool, ExecutionGeneration::new(1)?);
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
    assert!(suspend::claim(p, sbx2, g1, &pod2, Lc::Started).await?);
    assert!(suspend_reads::claim_held(p, sbx2, g1, &pod2).await?);
    Ok(())
}

#[tokio::test]
async fn race_stale_execution_generation_and_non_migration_receipt_rejection() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let q_ret = "UPDATE sandbox_k8s_executions SET active=FALSE,state='replaced' WHERE id=$1";
    let q_fail = "UPDATE snapshots SET state='failed' WHERE id=$1";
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
    exec_sql!(p, q_fail; unc_snap);

    fx.commit_susp(&f, &pod2, ArtId::new()).await?;
    for spec in [
        b.with(|s| s.nonce = None),
        b.with(|s| s.nonce = Some(Uuid::now_v7())),
        b.with(|s| s.ts = sus_ts - ms(5_000)),
        b.with(|s| s.g = None),
        b.with(|s| s.g = Some(1)),
        b.with(|s| s.node = nb.id),
        b.with(|s| (s.origin, s.name) = (Some("snapshot"), Some("manual"))),
        b.with(|s| s.storage = Some(true)),
        b.with(|s| (s.state, s.ts) = ("creating", ok_ts - ms(5))),
    ] {
        let (snap, art) = fx.snap(spec).await?;
        fx.pin_art(sbx, Some(art)).await?;
        is!(fx.bind(&f, snap, art, &pod2).await => Err(E::ArtifactNotEligible(..)));
        if spec.state == "creating" {
            exec_sql!(p, q_fail; snap);
        }
    }

    let old_art = ArtId::new();
    let sf = b.with(|s| {
        (s.state, s.art, s.ts, s.storage) = ("failed", Some(old_art), ok_ts + ms(5), None)
    });
    fx.snap(sf).await?;
    let (good_snap, good_art) = fx.snap(b.with(|s| s.ts = ok_ts + ms(20))).await?;
    let sl = b.with(|s| (s.art, s.ts) = (Some(old_art), ok_ts + ms(50)));
    let (late_snap, _) = fx.snap(sl).await?;
    fx.pin_art(sbx, Some(old_art)).await?;
    is!(fx.bind(&f, late_snap, old_art, &pod2).await => Err(E::ArtifactNotEligible(_, m)) if m.contains("current full suspend capture"));
    is!(fx.bind(&f, good_snap, good_art, &pod2).await => Err(E::CommittedArtifactMismatch(..)));
    fx.pin_art(sbx, Some(good_art)).await?;
    is!(fx.bind(&f, good_snap, good_art, &pod2).await? => BindOut::Bound(_));

    // Missing `node_k8s` mapping fails `enroll`/`complete`; missing `pod_ip` fails `complete`.
    let k = ArtifactKind::Full;
    run_tx!(&fx.db, |tx| suspend::finalize_with_committed_artifact(
        &mut tx, sbx, good_art, k
    )
    .await)?;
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
    let replace = |s: SandboxId, orig: &PodUid| {
        let (pool, kn) = (p.clone(), na.k8s.clone());
        let orig = orig.as_str().to_owned();
        async move {
            let repl = PodUid::parse(format!("pod-repl-{s}"))?;
            let q = sql!(
                "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active"
            );
            let ts: Ts = sqlx::query_scalar(q).bind(s).fetch_one(&pool).await?;
            let (op, rp, k) = (Some(orig.as_str()), Some(repl.as_str()), Some(kn.as_str()));
            assert!(
                k8s_executions::materialize::record_pod_metadata_on_node(
                    &pool,
                    s,
                    1,
                    op,
                    Some(ts),
                    rp,
                    Some("10.0.0.3"),
                    k
                )
                .await?
            );
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(repl)
        }
    };
    let (sbx_c, c_c) = fx.claimed(&na, Lc::Started).await?;
    let repl_c = replace(sbx_c, &c_c.source_pod_uid).await?;
    for pod in [&c_c.source_pod_uid, &repl_c] {
        is!(fx.suspend(&c_c.fence(), pod).await => Err(E::StaleSourceExecution(..)));
    }
    assert_eq!(fx.lc(sbx_c).await?, "started");

    let (sbx_p, c_p, p_ts) = fx.suspending(&na, Lc::Started).await?;
    let (p_snap, p_art) = fx.snap(Snap::for_claim(&c_p, p_ts + ms(10))).await?;
    let repl_p = replace(sbx_p, &c_p.source_pod_uid).await?;
    let f_p = c_p.fence();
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
    let act_st = get_active(p, sbx_p).await?.unwrap().status;
    assert!(st == "running" && ca.is_none() && act_st == St::Suspending);
    Ok(())
}

#[tokio::test]
async fn release_uncommitted_source_suspend_reverts_only_before_backup_registration() -> TestResult
{
    let fx = fx_or_skip!();
    let na = fx.node().await?;
    let (sbx, c, _) = fx.suspending(&na, Lc::Paused).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let wrong = PodUid::parse(format!("pod-wrong-{sbx}"))?;
    is!(fx.release(&f, &wrong).await => Err(E::StaleSourceExecution(..)));
    is!(fx.release(&f, pod).await? => CancelOut::Cancelled(_));
    is!(fx.release(&f, pod).await? => CancelOut::AlreadyCancelled(_));
    assert!(fx.lc(sbx).await? == "paused" && get_active(&fx.pool, sbx).await?.is_none());

    // Once a `creating` backup row exists (even with an earlier timestamp), revert is blocked.
    let (sbx2, c2, ts2) = fx.suspending(&na, Lc::Started).await?;
    let sp2 = Snap::for_claim(&c2, ts2 - TimeDuration::seconds(1))
        .with(|s| (s.state, s.storage) = ("creating", None));
    fx.snap(sp2).await?;
    is!(fx.release(&c2.fence(), &c2.source_pod_uid).await => Err(E::ConcurrentSuspendInProgress(..)));
    assert_eq!(fx.lc(sbx2).await?, "suspending");

    // Once source suspend is committed (`state = 'suspended'`), revert is also blocked.
    let (sbx3, c3, _) = fx.suspending(&na, Lc::Started).await?;
    let (f3, pod3) = (c3.fence(), &c3.source_pod_uid);
    fx.commit_susp(&f3, pod3, ArtId::new()).await?;
    is!(fx.release(&f3, pod3).await => Err(E::StaleSourceExecution(..)));
    assert_eq!(fx.lc(sbx3).await?, "suspending");
    Ok(())
}

#[tokio::test]
async fn mutating_verbs_reject_non_read_committed_isolation() -> TestResult {
    let fx = fx_or_skip!();
    let (na, nb) = (fx.node().await?, fx.node().await?);
    let (sbx, c) = fx.claimed(&na, Lc::Started).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let r = req(sbx, na.id, c.source_execution_id, 1, pod, 2);
    let ba = BindArtifactRequest {
        snapshot_id: SnapId::new(),
        local_artifact_id: ArtId::new(),
        expected_source_pod_uid: pod,
    };
    let cr = CompleteClaimRequest {
        destination_node_id: nb.id,
        destination_execution_id: Uuid::now_v7(),
        used_fallback: false,
    };
    macro_rules! rr { ($tx:ident => $call:expr) => {{
        let mut $tx = fx.db.begin().await?;
        let q = sql!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        sqlx::query(q).execute($tx.into_sqlx()).await?;
        is!($call.await => Err(E::UnsupportedTransactionIsolation(iso)) if iso == "repeatable read");
        $tx.rollback().await?;
    }}; }
    rr!(tx => enroll(&mut tx, &r));
    rr!(tx => authorize_operation(&mut tx, sbx, Some(&f)));
    rr!(tx => claim_source_suspend(&mut tx, &f, pod));
    rr!(tx => record_committed_source_suspend(&mut tx, &f, pod, ArtId::new()));
    rr!(tx => bind_artifact(&mut tx, &f, &ba));
    rr!(tx => complete(&mut tx, &f, &cr));
    rr!(tx => cancel(&mut tx, &f));
    rr!(tx => release_uncommitted_source_suspend_and_cancel(&mut tx, &f, pod));
    rr!(tx => yield_to_unowned_source_suspend_and_cancel(&mut tx, &f, pod));
    Ok(())
}

#[tokio::test]
async fn fences_node_published_finalization_and_ordinary_restores_until_owner_authorized()
-> TestResult {
    let fx = fx_or_skip!();
    let (na, nb, p) = (fx.node().await?, fx.node().await?, &fx.pool);
    let (sbx, c, ts) = fx.suspending(&na, Lc::Paused).await?;
    let (f, pod) = (c.fence(), &c.source_pod_uid);
    let (snap, art) = fx
        .snap(Snap::for_claim(&c, ts + TimeDuration::milliseconds(10)))
        .await?;
    let user = || rl::claim_user_restore_checked(p, sbx, 60, Uuid::now_v7(), 30, None);
    let mig_call = |tok, owner: &'static str, cg: ClaimGeneration| {
        let mut fc = f;
        (fc.owner_id, fc.claim_generation) = (owner, cg);
        async move { rl::claim_migration_restore_checked(p, sbx, 60, tok, 30, &fc).await }
    };
    let mig = |tok| mig_call(tok, "controller-a", f.claim_generation);

    let mut tx = p.begin().await?;
    let miss =
        suspend_reads::missing_suspending_pod_clear_marker(&mut *tx, sbx, 1, pod.as_str()).await?;
    tx.rollback().await?;
    let pub0 = fx.lock_pub(na.id, sbx, art, pod, false).await?;
    assert!(pub0 == 0 && miss.is_none() && mig(Uuid::now_v7()).await?.is_none());

    fx.commit_susp(&f, pod, art).await?;
    is!(fx.bind(&f, snap, art, pod).await? => BindOut::Bound(_));
    assert_eq!(fx.lock_pub(na.id, sbx, art, pod, true).await?, 1);
    assert_eq!(fx.lc(sbx).await?, "suspended");

    let wrong = PodUid::parse(format!("pod-wrong-{sbx}"))?;
    is!(fx.bind(&f, snap, art, &wrong).await => Err(E::StaleSourceExecution(..)));
    is!(fx.bind(&f, snap, art, pod).await? => BindOut::AlreadyBound(_));

    let ev = rl::claim_evacuation_restore_checked(p, sbx, 60, 30, Some(Lc::Paused)).await?;
    assert!(user().await?.is_none() && ev.is_none());
    for (o, g) in [
        ("other-owner", f.claim_generation),
        ("controller-a", ClaimGeneration::new(2)?),
    ] {
        assert!(mig_call(Uuid::now_v7(), o, g).await?.is_none());
    }
    for bad_art in [None, Some(ArtId::new())] {
        fx.pin_art(sbx, bad_art).await?;
        assert!(mig(Uuid::now_v7()).await?.is_none());
    }
    fx.pin_art(sbx, Some(art)).await?;

    // Reverted user-restore takeover is fenced while an active migration claim exists.
    let qr = "UPDATE sandbox_k8s_executions SET active=TRUE,restore_dispatch_fence_token=$2,\
              restore_dispatch_fence_expires_at=NOW() WHERE sandbox_id=$1";
    exec_sql!(p, qr; sbx, Uuid::now_v7());
    exec_sql!(p, "UPDATE sandboxes SET lifecycle_changed_at=NOW()-INTERVAL '1 minute' WHERE id=$1"; sbx);
    let mut tx = p.begin().await?;
    let rev = rdf::take_over_reverted_user_restore(&mut *tx, sbx, 60, Uuid::now_v7(), 60).await?;
    tx.rollback().await?;
    assert!(rev.is_none());
    exec_sql!(p, "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1"; sbx);

    let tok = Uuid::now_v7();
    assert_eq!(mig(tok).await?.unwrap().restore_lease_token, Some(tok));
    assert_eq!(fx.lc(sbx).await?, "restoring");

    // Fence restore takeovers and ordinary restoring convergence (including paused migration target).
    fx.restore(sbx, &nb, SrcLc::Paused, 2).await?;
    let qp1 = "UPDATE sandboxes SET lifecycle='restoring',restore_lease_expires_at=NOW()-INTERVAL '1 hour',\
               restore_lease_token=$2,lifecycle_changed_at=NOW()-INTERVAL '1 hour' WHERE id=$1";
    let qp2 = "UPDATE sandbox_k8s_executions SET restore_dispatch_fence_token=$2,\
               restore_dispatch_fence_expires_at=NOW()-INTERVAL '1 second' WHERE sandbox_id=$1 AND active";
    exec_sql!(p, qp1; sbx, tok);
    exec_sql!(p, qp2; sbx, tok);

    let mut tx = p.begin().await?;
    let unsent = rdf::take_over_unsent_user_restore(&mut *tx, sbx, 60, Uuid::now_v7()).await?;
    let age = pplx_space_durations::PositiveDuration::new_panic(Duration::from_secs(60));
    let k8s = SubstrateKind::Kubernetes.as_str();
    let conv = sweeper::converge_restoring(&mut *tx, sbx, k8s, Lc::Started, age).await?;
    tx.rollback().await?;
    let ps = serde_json::json!([{"sandbox_id": sbx.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "heartbeat"}]);
    let pub_r = converge_published_restoring_to_started(&fx.db, nb.id, ps).await?;
    let redrive = wake::complete_redriven_wake(p, sbx).await?;
    assert!(
        unsent.is_none()
            && !conv
            && !redrive
            && pub_r.is_empty()
            && fx.lc(sbx).await? == "restoring"
    );

    exec_sql!(p, "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1"; sbx);
    let mk = rl::claim_markerless_restoring_lease(p, sbx, 60, Uuid::now_v7(), 30).await?;
    assert!(mk.is_none() && user().await?.is_none() && mig(Uuid::now_v7()).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn prune_settled_preserves_live_generation_monotonicity_and_clears_deleted_sandboxes()
-> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (live, ex) = fx.sbx(&na, Lc::Started).await?;
    let c1 = fx.enroll_gen(live, &na, ex, 1, 1).await?.into_claim();
    fx.cancel(&c1.fence()).await?;
    let c2 = fx.enroll_gen(live, &na, ex, 1, 2).await?.into_claim();
    fx.cancel(&c2.fence()).await?;

    let (del_sbx, del_c) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&del_c.fence()).await?;
    exec_sql!(p, "DELETE FROM sandboxes WHERE id=$1"; del_sbx);
    let (tomb, tomb_c) = fx.claimed(&na, Lc::Started).await?;
    fx.cancel(&tomb_c.fence()).await?;
    exec_sql!(p, "UPDATE sandboxes SET lifecycle='deleted' WHERE id=$1"; tomb);

    let pruned = prune_settled(p, Ts::now_utc() + TimeDuration::minutes(1), 100).await?;
    assert_eq!(pruned, 3);
    assert!(get_by_nonce(p, c1.claim_nonce).await?.is_none());
    assert!(get_by_nonce(p, c2.claim_nonce).await?.is_some());
    assert!(get_by_nonce(p, del_c.claim_nonce).await?.is_none());
    assert!(get_by_nonce(p, tomb_c.claim_nonce).await?.is_none());
    is!(fx.enroll_gen(live, &na, ex, 1, 2).await => Err(E::StaleClaimGeneration(_, g, e)) if g.get()==2 && e.get()==3);
    let c3 = fx.enroll_gen(live, &na, ex, 1, 3).await?.into_claim();
    assert_eq!(c3.claim_generation.get(), 3);
    Ok(())
}

#[tokio::test]
async fn preserves_v1_evacuation_markers_and_rejects_enrollment_collision() -> TestResult {
    let fx = fx_or_skip!();
    let (na, p) = (fx.node().await?, &fx.pool);
    let (sbx, ex) = fx.sbx(&na, Lc::Started).await?;
    exec_sql!(p, "UPDATE sandboxes SET evacuation_restore_target='started' WHERE id=$1"; sbx);
    is!(fx.enroll_gen(sbx, &na, ex, 1, 1).await => Err(E::EvacuationMarkerActive(s, m)) if *s == sbx && m == "started");
    let (sbx_susp, _) = fx.sbx(&na, Lc::Suspended).await?;
    let qs = "UPDATE sandboxes SET placement='unplaced',active_node_id=NULL,\
              evacuation_restore_target='started' WHERE id=$1";
    exec_sql!(p, qs; sbx_susp);
    fx.snap(Snap::ready(sbx_susp, na.id, Ts::now_utc())).await?;
    let pend = evacuation_restores::pending(p, true).await?;
    assert!(pend.iter().any(|r| r.id == sbx_susp));
    Ok(())
}
