//! `SandboxMemoryDropDriver` under the reconciler against Postgres and a fake
//! memory-drop dispatcher.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_runtime_environment_policy_store as policy_store;
use pplx_space_runtime_upgrade_campaign_store::{ItemError, ItemOutcome, LeasedItem};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::suspended_environment_pins::{self, SandboxPinState};
use pplx_space_snapshot_model::LocalArtifactId;
use serde_json::json;

use super::super::super::worker::Worker;
use super::super::memory_drops::{POLICY_STOPPED_DROPPING_MEMORY, UNRESOLVABLE_SUSPENDED_PIN};
use super::*;

#[derive(Clone)]
struct PinSeed {
    lifecycle: &'static str,
    managed_by: SubstrateKind,
    kind: &'static str,
    state: &'static str,
    meta: Option<serde_json::Value>,
    legacy_rt: bool,
    orphaned: bool,
}

impl PinSeed {
    fn full(env: EnvironmentReference) -> Self {
        Self {
            lifecycle: "suspended",
            managed_by: K8S,
            kind: "full",
            state: "ready",
            meta: Some(json!({ "environment": env.to_string() })),
            legacy_rt: false,
            orphaned: false,
        }
    }
    fn disk(env: EnvironmentReference) -> Self {
        Self {
            kind: "disk",
            ..Self::full(env)
        }
    }
    fn unbound_e0() -> Self {
        let meta = Some(json!({ "components": [{ "kind": "kernel", "version": "6.1.155" }] }));
        Self {
            meta,
            legacy_rt: true,
            ..Self::full(source())
        }
    }
    fn lc(mut self, lifecycle: &'static str) -> Self {
        self.lifecycle = lifecycle;
        self
    }
    fn orphaned(mut self) -> Self {
        self.orphaned = true;
        self
    }
}

async fn upsert_pin<'a, E: Executor<'a>>(exec: E, id: SandboxId, s: &PinSeed) -> TestResult {
    let origin = if s.kind == "disk" { "stop" } else { "suspend" };
    let rt = s
        .legacy_rt
        .then_some(("firecracker", "1.15.1", "firecracker-snapshot", "9.0.0"));
    sqlx::query(sql!(
        "WITH sbx AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
                 current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
                 placement_changed_at, network_policy_generation)
             VALUES ($1, $2, $3, $4, $5, 'unplaced', $6, $7, $8, NOW() - INTERVAL '1 hour', 1)
             ON CONFLICT (id) DO UPDATE SET lifecycle = EXCLUDED.lifecycle,
                 current_local_artifact_id = EXCLUDED.current_local_artifact_id,
                 current_local_artifact_kind = EXCLUDED.current_local_artifact_kind,
                 current_local_artifact_origin = EXCLUDED.current_local_artifact_origin
             RETURNING id
         ), snap AS (
             INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
                 artifact_origin, execution_metadata, runtime, runtime_version, state_format_name, state_format_version)
             SELECT id, $7, $9, NOW(), $6, $7, $8, $10, $11, $12, $13, $14 FROM sbx RETURNING id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, orphaned_at)
         SELECT id, 's3://synthetic-bucket/checkpoint', CASE WHEN $15 THEN NOW() END FROM snap"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(s.managed_by)
    .bind(s.lifecycle)
    .bind(LocalArtifactId::new())
    .bind(s.kind)
    .bind(origin)
    .bind(s.state)
    .bind(&s.meta)
    .bind(rt.map(|r| r.0))
    .bind(rt.map(|r| r.1))
    .bind(rt.map(|r| r.2))
    .bind(rt.map(|r| r.3))
    .bind(s.orphaned)
    .execute(exec.into_sqlx())
    .await?;
    Ok(())
}

async fn seed_pinned(pool: &PgPool, seed: PinSeed) -> TestResult<Uuid> {
    let id = SandboxId::from_uuid(Uuid::now_v7());
    upsert_pin(pool, id, &seed).await?;
    Ok(id.as_uuid())
}

async fn set_policy(p: &PgPool, def: EnvironmentReference, st: EnvState) -> TestResult {
    let mut tx = p.begin().await?;
    policy_store::set_environment_state(&mut *tx, source(), st, &change()).await?;
    policy_store::set_default(&mut *tx, def, &change()).await?;
    Ok(tx.commit().await?)
}

async fn add_upgrade_edge(pool: &PgPool) -> TestResult {
    let q = sql!("UPDATE runtime_environments SET upgrade_edges = $2 WHERE environment_ref = $1");
    sqlx::query(q)
        .bind(source().to_string())
        .bind(vec![target().to_string()])
        .execute(pool)
        .await?;
    Ok(())
}

type Expected = (&'static str, Option<&'static str>, i64);

async fn assert_item(pool: &PgPool, cid: CampaignId, sbx: Uuid, exp: Expected) -> TestResult {
    let (p, e, a) = item(pool, cid, sbx).await?;
    assert_eq!((p.as_str(), e.as_deref(), a), exp);
    Ok(())
}

async fn get_campaign(pool: &PgPool, cid: CampaignId) -> TestResult<Campaign> {
    Ok(store::get_record(pool, cid).await?.expect("c").campaign)
}

async fn lease_one(p: &PgPool, cid: CampaignId, sbx: Uuid) -> TestResult<(Campaign, LeasedItem)> {
    let (db, dur) = (Db::from(p.clone()), Duration::from_secs(60));
    let item = store::lease_selected_items(&db, cid, &[sbx], dur, 1)
        .await?
        .pop()
        .expect("leased");
    Ok((get_campaign(p, cid).await?, item))
}

type FenceLock = Arc<tokio::sync::Mutex<()>>;

#[derive(Default)]
struct RetirementState {
    retired: bool,
    generation: u64,
    reads: usize,
    flip_at: Option<(usize, bool, u64)>,
    fence_probe: Option<FenceLock>,
}

#[derive(Clone, Default)]
struct FakeMemoryRetirement(Arc<Mutex<RetirementState>>);

impl FakeMemoryRetirement {
    fn with(retired: bool) -> Self {
        let s = Self::default();
        retired.then(|| s.set(true));
        s
    }
    fn set(&self, retired: bool) {
        let mut s = self.0.lock().unwrap();
        (s.retired, s.generation) = (retired, s.generation + 1);
    }
    fn flip_on_read(&self, call: usize, retired: bool) {
        let mut s = self.0.lock().unwrap();
        (s.reads, s.flip_at) = (0, Some((call, retired, s.generation + 10)));
    }
    fn arm_completion_fence(&self) -> FenceLock {
        let lock = FenceLock::default();
        self.0.lock().unwrap().fence_probe = Some(Arc::clone(&lock));
        lock
    }
}

impl MemoryRetirementSource for FakeMemoryRetirement {
    async fn memory_retirement(&self, _: EnvironmentReference) -> Result<MemoryRetirement, String> {
        let mut s = self.0.lock().unwrap();
        s.reads += 1;
        if let Some((at, r, g)) = s.flip_at
            && s.reads == at
        {
            (s.retired, s.generation, s.flip_at) = (r, g, None);
        }
        let (retired, generation) = (s.retired, s.generation);
        Ok(MemoryRetirement {
            retired,
            generation,
        })
    }

    async fn memory_retirement_for_completion(
        &self,
        _tx: &mut pplx_space_postgres_pool::Tx<'_>,
        env: EnvironmentReference,
    ) -> Result<(MemoryRetirement, Option<CompletionFence>), String> {
        let ret = self.memory_retirement(env).await?;
        let probe = self.0.lock().unwrap().fence_probe.take();
        let fence = match probe {
            Some(lock) => Some(Box::new(lock.lock_owned().await) as CompletionFence),
            None => None,
        };
        Ok((ret, fence))
    }
}

type BoxPin = Option<Box<PinSeed>>;

#[derive(Clone)]
enum Step {
    Commit(BoxPin, BoxPin, Option<DispatchError>),
    RepinDiskAndHang(Arc<tokio::sync::Notify>),
    Direct(Result<SandboxMemoryDrop, DispatchError>),
}

#[derive(Clone)]
struct FakeDropDispatcher {
    pool: PgPool,
    retirement: FakeMemoryRetirement,
    calls: Arc<Mutex<Vec<Uuid>>>,
    scripts: Arc<Mutex<HashMap<Uuid, VecDeque<Step>>>>,
}

impl FakeDropDispatcher {
    fn new(pool: PgPool, retirement: FakeMemoryRetirement) -> Self {
        let (calls, scripts) = (Arc::default(), Arc::default());
        Self {
            pool,
            retirement,
            calls,
            scripts,
        }
    }
    fn script(&self, sandbox: Uuid, steps: impl IntoIterator<Item = Step>) {
        let q = steps.into_iter().collect();
        self.scripts.lock().unwrap().insert(sandbox, q);
    }
    fn call_count(&self, sandbox: Uuid) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|s| **s == sandbox).count()
    }

    async fn commit_drop_inner(
        &self,
        item: &LeasedItem,
        id: SandboxId,
        expected: LocalArtifactId,
        from: EnvironmentReference,
        to: EnvironmentReference,
    ) -> TestResult<SandboxMemoryDrop> {
        let mut tx = Db::from(self.pool.clone()).begin().await?;
        let kind = CampaignKind::SandboxMemoryDrops;
        if !store::lock_leasing_campaign(&mut tx, item.campaign_id, kind).await? {
            return Ok(SandboxMemoryDrop::Held("not leasing".to_owned()));
        }
        let inp = Inputs::read_locked_for_completion(&mut tx).await?;
        let ret = self.retirement.memory_retirement(from).await?;
        if !matches!(
            retired_memory_edge_plan(&inp.policy, inp.catalog_entry(from), ret.retired, from, to),
            RetiredMemoryPlan::Scan { moves: true }
        ) {
            let msg = POLICY_STOPPED_DROPPING_MEMORY.to_owned();
            return Ok(SandboxMemoryDrop::Held(msg));
        }
        let row = sqlx::query_as::<_, (String, Option<LocalArtifactId>, Option<String>)>(sql!(
            "SELECT lifecycle, current_local_artifact_id, current_local_artifact_kind
               FROM sandboxes WHERE id = $1 FOR UPDATE"
        ))
        .bind(id)
        .fetch_optional((&mut tx).into_sqlx())
        .await?;
        let Some((lc, cur_art, cur_kind)) = row else {
            return Ok(SandboxMemoryDrop::Moved("deleted".to_owned()));
        };
        if lc != SandboxLifecycle::Suspended.as_str() || cur_art != Some(expected) {
            return Ok(if cur_kind.as_deref() == Some("disk") {
                SandboxMemoryDrop::AlreadyDropped
            } else {
                SandboxMemoryDrop::Moved("pin changed before seal".to_owned())
            });
        }
        if !store::mark_leased_partial_move(&mut tx, item).await? {
            return Ok(SandboxMemoryDrop::Held("lease inactive".to_owned()));
        }
        upsert_pin(&mut tx, id, &PinSeed::disk(from)).await?;
        tx.commit().await?;
        Ok(SandboxMemoryDrop::Dropped)
    }
}

impl SandboxMemoryDropDispatcher for FakeDropDispatcher {
    async fn drop_memory(
        &self,
        item: &LeasedItem,
        id: SandboxId,
        expected: LocalArtifactId,
        from: EnvironmentReference,
        to: EnvironmentReference,
    ) -> Result<SandboxMemoryDrop, DispatchError> {
        let sbx = id.as_uuid();
        self.calls.lock().unwrap().push(sbx);
        let step = self
            .scripts
            .lock()
            .unwrap()
            .get_mut(&sbx)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Step::Commit(None, None, None));
        match step {
            Step::Direct(outcome) => outcome,
            Step::RepinDiskAndHang(repin_done) => {
                upsert_pin(&self.pool, id, &PinSeed::disk(from))
                    .await
                    .map_err(|e| DispatchError::Retryable(e.to_string()))?;
                repin_done.notify_waiters();
                std::future::pending().await
            }
            Step::Commit(before, after, err) => {
                if let Some(pin) = before {
                    upsert_pin(&self.pool, id, &pin).await.expect("repin");
                }
                let res = self
                    .commit_drop_inner(item, id, expected, from, to)
                    .await
                    .map_err(|e| DispatchError::Retryable(e.to_string()))?;
                if let Some(pin) = after {
                    upsert_pin(&self.pool, id, &pin).await.expect("repin after");
                }
                err.map_or(Ok(res), Err)
            }
        }
    }
}

fn drop_seed() -> CampaignSeed {
    CampaignSeed {
        kind: CampaignKind::SandboxMemoryDrops,
        per_node: 1,
        per_cluster: 5,
        ..seed()
    }
}

type EnvState = RuntimeEnvironmentState;

struct Harness {
    db: TestDb,
    ret: FakeMemoryRetirement,
    disp: FakeDropDispatcher,
    reconciler: Reconciler,
}

impl Harness {
    async fn setup(st: EnvState, edge: bool, ret: bool, page: u32) -> TestResult<Option<Self>> {
        let Some(db) = test_db().await? else {
            return Ok(None);
        };
        seed_policy(&db.pool, st, edge).await?;
        let ret = FakeMemoryRetirement::with(ret);
        let disp = FakeDropDispatcher::new(db.pool.clone(), ret.clone());
        let drv = SandboxMemoryDropDriver::new(db.pool.clone(), K8S, disp.clone(), ret.clone());
        let mut cfg = ReconcilerConfig::default();
        (cfg.enabled, cfg.candidate_page) = (true, page);
        let reconciler = Reconciler::new(db.pool.clone(), Drivers::default().with(drv), cfg);
        Ok(Some(Self {
            db,
            ret,
            disp,
            reconciler,
        }))
    }
    fn driver(&self) -> SandboxMemoryDropDriver<FakeDropDispatcher, FakeMemoryRetirement> {
        let (p, d, r) = (self.db.pool.clone(), self.disp.clone(), self.ret.clone());
        SandboxMemoryDropDriver::new(p, K8S, d, r)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn plan_holds_cursor_resets_and_completion_fences() -> TestResult {
    let Some(h) = Harness::setup(EnvState::Deprecated, false, false, 1).await? else {
        return Ok(());
    };
    let p = &h.db.pool;
    sqlx::query(sql!(
        "INSERT INTO runtime_environments (
             environment_ref, runtime, runtime_version, version_sort_key,
             kernel_version, state_format_name, state_format_version, upgrade_edges
         ) VALUES ($1, 'firecracker', '1.18.0', '{2}', '6.1.155', 'firecracker-snapshot', '13.0.0', '{}')"
    ))
    .bind(environment(2).to_string())
    .execute(p)
    .await?;

    let driver = h.driver();
    let cid = insert_campaign(p, drop_seed()).await?;
    let c = get_campaign(p, cid).await?;

    assert_eq!(driver.plan(&c).await?, Plan::Hold("memory_not_retired"));
    h.ret.set(true);
    assert!(matches!(
        driver.plan(&c).await?,
        Plan::Scan(ScanPlan { moves: false, .. })
    ));

    set_policy(p, target(), RuntimeEnvironmentState::Allowed).await?;
    assert_eq!(driver.plan(&c).await?, Plan::Hold("source_allowed"));
    set_policy(p, environment(2), EnvState::Blocked).await?;
    assert_eq!(driver.plan(&c).await?, Plan::Hold("target_not_default"));
    set_policy(p, target(), EnvState::Blocked).await?;

    let s1 = seed_pinned(p, PinSeed::full(source())).await?;
    let s2 = seed_pinned(p, PinSeed::full(source())).await?;
    tick(&h.reconciler).await;
    tick(&h.reconciler).await;
    assert_eq!(counts(p, cid).await?.pending, 2);
    assert_eq!(campaign_phase(p, cid).await?, "rolling");

    add_upgrade_edge(p).await?;
    let Plan::Scan(before) = driver.plan(&c).await? else {
        unreachable!()
    };
    assert!(before.moves);
    h.ret.flip_on_read(2, false);
    let scan = driver.find_subjects(&c, before, None, 10).await?;
    assert_eq!(scan, SubjectScan::PlanChanged);
    h.ret.set(true);
    let Plan::Scan(after) = driver.plan(&c).await? else {
        unreachable!()
    };
    assert_ne!(before.inputs, after.inputs);

    // Drain s1 and s2 and close the unsettled pass, then park completion inside
    // COMMIT via a deferred constraint trigger so the fence must hold past UPDATE.
    tick(&h.reconciler).await;
    tick(&h.reconciler).await;
    assert_eq!(campaign_phase(p, cid).await?, "rolling");
    sqlx::raw_sql(sql!(
        "CREATE FUNCTION wait_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock_shared(1, 1); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER gate_completion_commit AFTER UPDATE OF phase
             ON runtime_upgrade_campaigns DEFERRABLE INITIALLY DEFERRED
             FOR EACH ROW WHEN (NEW.phase = 'completed') EXECUTE FUNCTION wait_at_commit();"
    ))
    .execute(p)
    .await?;
    let mut barrier = p.begin().await?;
    let hold_q = sql!("SELECT pg_advisory_xact_lock(1, 1)");
    sqlx::query(hold_q).execute(&mut *barrier).await?;
    let fence_lock = h.ret.arm_completion_fence();
    let complete_tick = h.reconciler.tick();
    tokio::pin!(complete_tick);
    let wait_q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid = 1 AND objid = 1 AND NOT granted)"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        tokio::select! {
            rep = &mut complete_tick => panic!("completed past commit barrier: {rep:?}"),
            at_commit = async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                sqlx::query_scalar::<_, bool>(wait_q).fetch_one(p).await
            } => if at_commit? { break; },
        }
        assert!(tokio::time::Instant::now() < deadline, "commit timeout");
    }
    let mut revoker = std::pin::pin!(async {
        let _g = fence_lock.lock().await;
        h.ret.set(false);
        campaign_phase(p, cid).await
    });
    assert!(futures_util::poll!(&mut complete_tick).is_pending());
    assert!(futures_util::poll!(revoker.as_mut()).is_pending());
    fence_lock.try_lock().unwrap_err();
    assert_eq!(campaign_phase(p, cid).await?, "rolling");
    barrier.rollback().await?;
    let (phase_after_release, _) = tokio::join!(revoker, complete_tick);
    assert_eq!(phase_after_release?, "completed");
    assert_eq!((h.disp.call_count(s1), h.disp.call_count(s2)), (1, 1));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn subject_attribution_substrate_isolation_and_reopening() -> TestResult {
    let Some(h) = Harness::setup(EnvState::Blocked, true, true, 10).await? else {
        return Ok(());
    };
    let p = &h.db.pool;
    let bound_src = seed_pinned(p, PinSeed::full(source())).await?;
    let unbound_e0 = seed_pinned(p, PinSeed::unbound_e0()).await?;
    let bound_tgt = seed_pinned(p, PinSeed::full(target())).await?;
    let (mut direct_s, mut pre_s) = (PinSeed::full(source()), PinSeed::full(source()));
    (direct_s.managed_by, pre_s.meta) = (SubstrateKind::Space, None);
    let direct_src = seed_pinned(p, direct_s).await?;
    let pre_meta = seed_pinned(p, pre_s).await?;

    let c1 = insert_campaign(p, drop_seed()).await?;
    record(p, c1, &[pre_meta]).await?;

    tick(&h.reconciler).await;
    assert_item(p, c1, bound_src, ("done", None, 1)).await?;
    assert_item(p, c1, unbound_e0, ("done", None, 1)).await?;
    let off = Some(NO_LONGER_ON_SOURCE);
    assert_item(p, c1, pre_meta, ("skipped", off, 1)).await?;
    let skipped_calls = (h.disp.call_count(bound_tgt), h.disp.call_count(direct_src));
    assert_eq!(skipped_calls, (0, 0));

    let mut tx = p.begin().await?;
    policy_store::set_legacy_unbound_allowed(&mut *tx, false, &change()).await?;
    tx.commit().await?;

    tick_until_finished(&h.reconciler, p, c1, 5).await?;
    assert_eq!(campaign_phase(p, c1).await?, "completed");
    assert_item(p, c1, pre_meta, ("done", None, 2)).await?;
    Ok(())
}

struct Case(PinSeed, Vec<Step>, Expected, usize);

#[tokio::test(flavor = "current_thread")]
async fn item_outcomes_and_unresolvable_suspended_pins_table() -> TestResult {
    use SandboxMemoryDrop as M;
    let Some(h) = Harness::setup(EnvState::Blocked, true, true, 50).await? else {
        return Ok(());
    };
    let p = &h.db.pool;
    let mut cfg = drop_seed();
    (cfg.per_cluster, cfg.failure_budget) = (32, 20);
    let cid = insert_campaign(p, cfg).await?;

    let s = PinSeed::full(source());
    let ok = |d| vec![Step::Direct(Ok(d))];
    let repin = |pin| vec![Step::Commit(Some(Box::new(pin)), None, None)];
    let rep = |st: Step| std::iter::repeat_n(st, MAX_ATTEMPTS as usize).collect::<Vec<_>>();
    let (unres, off) = (Some(UNRESOLVABLE_SUSPENDED_PIN), Some(NO_LONGER_ON_SOURCE));
    let rest = Some("the sandbox is restoring; retrying once it settles");
    let chg = Some("pin changed before seal");
    let bad = Step::Direct(Ok(M::Ineligible("bad".into())));
    let tmo = Step::Direct(Err(DispatchError::Retryable("tmo".into())));
    let (busy, held) = (M::Sealed("busy".into()), M::Held("held".into()));
    let unk = Some(
        "unrecognized sandbox lifecycle in pin state: unknown sandbox lifecycle 'future_state'",
    );
    let (mut creat, tgt) = (s.clone(), PinSeed::full(target()));
    creat.state = "creating";
    let fail_err = Some(DispatchError::Failed("err".into()));
    let repin_fail = vec![Step::Commit(Some(Box::new(tgt.clone())), None, fail_err)];
    let specs = [
        Case(PinSeed::disk(source()), vec![], ("done", None, 1), 0),
        Case(s.clone().lc("started"), vec![], ("skipped", off, 1), 0),
        Case(s.clone().orphaned(), vec![], ("skipped", unres, 1), 0),
        Case(creat, vec![], ("skipped", unres, 1), 0),
        Case(s.clone().lc("restoring"), vec![], ("pending", rest, 0), 0),
        Case(s.clone(), ok(M::AlreadyDropped), ("done", None, 1), 1),
        Case(s.clone(), ok(busy), ("pending", Some("busy"), 0), 1),
        Case(s.clone(), ok(held), ("pending", Some("held"), 0), 1),
        Case(s.clone(), repin(s.clone()), ("pending", chg, 0), 1),
        Case(s.clone(), repin(tgt), ("skipped", chg, 1), 1),
        Case(s.clone(), repin_fail, ("skipped", off, 1), 1),
        Case(s.clone(), rep(bad), ("skipped", Some("bad"), 1), 1),
        Case(s.clone(), rep(tmo), ("pending", Some("tmo"), 1), 1),
        Case(s.clone().lc("deleted"), vec![], ("skipped", off, 1), 0),
        Case(s.clone().lc("future_state"), vec![], ("pending", unk, 1), 0),
    ];

    let mut ids = Vec::with_capacity(specs.len());
    for spec in &specs {
        let sbx = seed_pinned(p, spec.0.clone()).await?;
        if !spec.1.is_empty() {
            h.disp.script(sbx, spec.1.clone());
        }
        ids.push(sbx);
    }
    let [orphaned, creating, restoring] = [ids[2], ids[3], ids[4]];
    let [sealed, held, moved_src, inelig, retry_ex] = [ids[6], ids[7], ids[8], ids[11], ids[12]];
    let pin = suspended_environment_pins::pin_state(p, K8S, SandboxId::from_uuid(orphaned)).await?;
    let lifecycle = "suspended".to_owned();
    assert_eq!(pin, SandboxPinState::NotPinned { lifecycle });
    let spoofed = seed_pinned(p, s).await?;
    let nul = DispatchError::Failed("\0[partial_move_committed]\0".into());
    h.disp.script(spoofed, [Step::Direct(Err(nul))]);

    let mut all = ids.clone();
    all.push(spoofed);
    record(p, cid, &all).await?;
    tick(&h.reconciler).await;

    for (i, spec) in specs.iter().enumerate() {
        assert_item(p, cid, ids[i], spec.2).await?;
        assert_eq!(h.disp.call_count(ids[i]), spec.3, "case {i}");
    }
    let (fp, fe, fa) = item(p, cid, spoofed).await?;
    assert_eq!((fp.as_str(), fa), ("failed", 1));
    assert!(!fe.as_deref().unwrap_or_default().contains('\0'));

    set_lifecycle(p, restoring, "suspended").await?;
    let ready_q = sql!("UPDATE snapshots SET state = 'ready' WHERE sandbox_id = $1");
    sqlx::query(ready_q).bind(creating).execute(p).await?;
    for _ in 0..MAX_ATTEMPTS + 2 {
        tick(&h.reconciler).await;
    }

    assert_item(p, cid, orphaned, ("skipped", unres, 1)).await?;
    assert_item(p, cid, creating, ("done", None, 2)).await?;
    for sbx in [restoring, sealed, held, moved_src] {
        assert_item(p, cid, sbx, ("done", None, 1)).await?;
    }
    let inelig_end = ("skipped", Some("bad"), MAX_ATTEMPTS as i64);
    assert_item(p, cid, inelig, inelig_end).await?;
    for sbx in [retry_ex, ids[14]] {
        let (rp, _, ra) = item(p, cid, sbx).await?;
        assert_eq!((rp.as_str(), ra), ("failed", MAX_ATTEMPTS as i64));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn committed_partial_move_receipt_redrive_salvage_and_exclusivity() -> TestResult {
    let Some(h) = Harness::setup(EnvState::Blocked, true, true, 20).await? else {
        return Ok(());
    };
    let p = &h.db.pool;
    let db_pool = Db::from(p.clone());
    let lost_reply = seed_pinned(p, PinSeed::full(source())).await?;
    let untouched = seed_pinned(p, PinSeed::full(source())).await?;
    let mut canary_seed = drop_seed();
    canary_seed.phase = CampaignPhase::Canary;
    let c_canary = insert_campaign(p, canary_seed).await?;
    record(p, c_canary, &[lost_reply, untouched]).await?;
    let after_tgt = Some(Box::new(PinSeed::full(target())));
    let lost_err = Some(DispatchError::Retryable("lost reply".into()));
    h.disp
        .script(lost_reply, [Step::Commit(None, after_tgt, lost_err)]);
    let (c_rec, lr_leased) = lease_one(p, c_canary, lost_reply).await?;
    let lr_outcome = h.driver().upgrade(&c_rec, &lr_leased).await;
    assert_eq!(lr_outcome, ItemOutcome::Done);
    store::finish_item(&db_pool, &lr_leased, &lr_outcome).await?;

    tick(&h.reconciler).await;
    assert_item(p, c_canary, lost_reply, ("done", None, 1)).await?;
    assert_eq!(h.disp.call_count(untouched), 0);

    let roll_q = sql!("UPDATE runtime_upgrade_campaigns SET phase = 'rolling' WHERE id = $1");
    sqlx::query(roll_q).bind(c_canary).execute(p).await?;
    let mut other_seed = seed();
    other_seed.kind = CampaignKind::Sandboxes;
    let c_other = insert_campaign(p, other_seed).await?;
    sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts, lease_token, lease_expires_at)
         VALUES ($1, $2, $3, 'in_flight', 1, $4, NOW() + INTERVAL '5 minutes')"
    ))
    .bind(c_other)
    .bind(SubjectKind::Sandbox.as_str())
    .bind(untouched)
    .bind(Uuid::now_v7())
    .execute(p)
    .await?;

    let unres = seed_pinned(p, PinSeed::full(source()).orphaned()).await?;
    record(p, c_canary, &[unres]).await?;
    let (c_rec, sal) = lease_one(p, c_canary, unres).await?;
    let skip = ItemOutcome::Skipped(ItemError::new(UNRESOLVABLE_SUSPENDED_PIN));
    let salvaged = h.driver().salvage_after_deadline(&c_rec, &sal).await;
    assert_eq!(salvaged, Some(skip.clone()));
    store::finish_item(&db_pool, &sal, &skip).await?;

    let lapsed = seed_pinned(p, PinSeed::full(source())).await?;
    record(p, c_canary, &[lapsed]).await?;
    let (_, leased) = lease_one(p, c_canary, lapsed).await?;
    let mut tx = db_pool.begin().await?;
    assert!(store::mark_leased_partial_move(&mut tx, &leased).await?);
    tx.commit().await?;
    let exp_q = sql!(
        "UPDATE runtime_upgrade_items SET lease_expires_at = NOW() - INTERVAL '5 seconds' WHERE subject_id = $1"
    );
    sqlx::query(exp_q).bind(lapsed).execute(p).await?;

    tick(&h.reconciler).await;
    assert_item(p, c_canary, lapsed, ("done", None, 2)).await?;
    let end_calls = (h.disp.call_count(lapsed), h.disp.call_count(untouched));
    assert_eq!(end_calls, (0, 0));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stranded_ring_cursor_and_worker_deadline_salvage() -> TestResult {
    let Some(h) = Harness::setup(EnvState::Blocked, false, true, 1).await? else {
        return Ok(());
    };
    let p = &h.db.pool;
    let mut ids = Vec::from_iter((0..7).map(|_| SandboxId::from_uuid(Uuid::now_v7())));
    ids.sort_by_key(|id| id.as_uuid());
    let s = PinSeed::full(source());
    let (d, t) = (PinSeed::disk(source()), PinSeed::full(target()));
    let tail = [d, s.clone().orphaned(), t];
    for (i, &id) in ids.iter().enumerate() {
        upsert_pin(p, id, if i < 4 { &s } else { &tail[i - 4] }).await?;
    }
    let all: Vec<Uuid> = ids.iter().map(|id| id.as_uuid()).collect();
    let (ua, ub, disk, unres, off) = (all[0], all[1], all[4], all[5], all[6]);

    let cid = insert_campaign(p, drop_seed()).await?;
    record(p, cid, &all).await?;
    let c_rec = get_campaign(p, cid).await?;
    let drv = h.driver();
    for exp in [None, Some(disk), Some(unres), Some(off), None, Some(disk)] {
        let got = drv.stranded_lease_candidates(&c_rec, 1).await?;
        assert_eq!(got, exp.into_iter().collect::<Vec<_>>());
    }

    for _ in 0..3 {
        tick(&h.reconciler).await;
    }
    let (unres_e, off_e) = (Some(UNRESOLVABLE_SUSPENDED_PIN), Some(NO_LONGER_ON_SOURCE));
    assert_item(p, cid, disk, ("done", None, 1)).await?;
    assert_item(p, cid, unres, ("skipped", unres_e, 1)).await?;
    assert_item(p, cid, off, ("skipped", off_e, 1)).await?;
    assert_item(p, cid, ua, ("pending", None, 0)).await?;
    assert_item(p, cid, ub, ("pending", None, 0)).await?;
    assert_eq!((h.disp.call_count(ua), h.disp.call_count(ub)), (0, 0));

    add_upgrade_edge(p).await?;
    let repin_done = Arc::new(tokio::sync::Notify::new());
    let repinned = repin_done.notified();
    tokio::pin!(repinned);
    h.disp
        .script(ua, [Step::RepinDiskAndHang(Arc::clone(&repin_done))]);
    let drv: Arc<dyn CampaignDriver> = Arc::new(drv);
    let worker = Worker::new(p.clone(), Duration::from_secs(60), Duration::from_secs(5));
    let (campaign, leased) = lease_one(p, cid, ua).await?;
    let drive = worker.drive_item(drv, campaign, leased, tokio::time::Instant::now());
    tokio::pin!(drive);
    tokio::select! {
        () = &mut drive => panic!("worker exited before dispatcher hung"),
        () = &mut repinned => {}
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    drive.await;
    assert_item(p, cid, ua, ("done", None, 1)).await?;
    Ok(())
}
