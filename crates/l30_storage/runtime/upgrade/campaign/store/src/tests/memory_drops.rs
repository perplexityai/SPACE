//! `sandbox_memory_drops`: nodeless sandbox pacing, cross-kind `Sandbox`
//! handoff, cursor rotation, completion gates, and partial-move receipts.

use std::collections::BTreeSet;

use super::*;
use CampaignKind::{SandboxMemoryDrops as MemDrops, Sandboxes, Templates};
use CampaignPhase::{Canary, Completed, Rolling};
use SandboxLifecycle::Suspended;
use SubjectKind::{Sandbox, TemplateRelease};
use pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections as pg_max;
use pplx_space_postgres_pool::Tx as PoolTx;

type PgTx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;

struct FixedGate(bool);

impl CompletionGate for FixedGate {
    type Error = DbError;
    async fn allow_completion(&mut self, _: &mut PoolTx<'_>) -> Result<bool, DbError> {
        Ok(self.0)
    }
}

fn out(kind: u8, msg: &str) -> ItemOutcome {
    let e = ItemError::new(msg);
    match kind {
        0 => ItemOutcome::Release(e),
        1 => ItemOutcome::Retry(e),
        2 => ItemOutcome::Skipped(e),
        _ => ItemOutcome::Failed(e),
    }
}

type Page = PendingNodelessPage;

async fn camp(
    p: &PgPool,
    k: CampaignKind,
    ph: CampaignPhase,
    s: u8,
    c: i64,
) -> TestResult<CampaignId> {
    let mut seed = CampaignSeed::default();
    (seed.kind, seed.phase, seed.from, seed.to) = (k, ph, environment(s), environment(s + 1));
    (seed.per_node, seed.per_cluster, seed.failure_budget) = (1, c, 2);
    Ok(insert_campaign(p, seed).await?)
}

async fn add_sbx(p: &PgPool, node: Option<NodeId>) -> TestResult<Uuid> {
    insert_sandbox(p, SubstrateKind::Kubernetes, Suspended, node).await
}

async fn enq(db: &Db, id: CampaignId, sk: SubjectKind, ids: &[Uuid], max: u64) -> TestResult {
    let _ = insert_pending(db, id, sk, ids, max).await?;
    Ok(())
}

async fn probe(p: &PgPool, c: CampaignId, k: SubjectKind, a: Option<Uuid>) -> TestResult<Page> {
    Ok(pending_nodeless_subjects(p, c, k, a, 8).await?)
}

async fn expire(p: &PgPool, id: CampaignId, s: Uuid) -> TestResult {
    let q = sql!(
        "UPDATE runtime_upgrade_items SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE campaign_id = $1 AND subject_id = $2"
    );
    sqlx::query(q).bind(id).bind(s).execute(p).await?;
    Ok(())
}

async fn pick(db: &Db, id: CampaignId, s: Uuid) -> TestResult<LeasedItem> {
    Ok(lease_selected_items(db, id, &[s], LEASE, 1)
        .await?
        .remove(0))
}

async fn lock_ok(db: &Db, id: CampaignId, kind: CampaignKind) -> TestResult<bool> {
    let mut tx = db.begin().await?;
    Ok(lock_leasing_campaign(&mut tx, id, kind).await?)
}

async fn stamp(
    db: &Db,
    lk: Option<(CampaignId, CampaignKind)>,
    it: &LeasedItem,
) -> TestResult<bool> {
    let mut tx = db.begin().await?;
    if let Some((c, k)) = lk {
        assert!(lock_leasing_campaign(&mut tx, c, k).await?);
    }
    let ok = mark_leased_partial_move(&mut tx, it).await?;
    if ok {
        tx.commit().await?;
    }
    Ok(ok)
}

async fn lock_row(p: &PgPool, id: CampaignId, s: Uuid) -> TestResult<PgTx<'_>> {
    let mut tx = p.begin().await?;
    let q = sql!(
        "SELECT 1 FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2 FOR UPDATE"
    );
    sqlx::query(q).bind(id).bind(s).fetch_one(&mut *tx).await?;
    Ok(tx)
}

#[test]
fn campaign_kind_metadata_and_item_error_sanitization_cover_all_variants() {
    let cases = [
        (Templates, "templates", TemplateRelease, false),
        (Sandboxes, "sandboxes", Sandbox, true),
        (MemDrops, "sandbox_memory_drops", Sandbox, false),
        (
            CampaignKind::SandboxForceRestarts,
            "sandbox_force_restarts",
            Sandbox,
            true,
        ),
    ];
    assert_eq!(CampaignKind::ALL.len(), cases.len());
    for (k, wire, sk, paced) in cases {
        assert_eq!(
            (k.as_str(), k.subject_kind(), k.paces_per_node()),
            (wire, sk, paced)
        );
        assert_eq!(wire.parse::<CampaignKind>().unwrap(), k);
    }
    for (raw, want) in [
        ("plain failure", "plain failure"),
        ("nul\0byte", "nulbyte"),
        ("after\0 partial move: sealed", "sealed"),
        ("run\0 started", "fb"),
        ("before fresh run started: transient", "transient"),
        ("after partial move: ", "fb"),
        ("", "fb"),
    ] {
        assert_eq!(ItemError::sanitized(raw, "fb").as_deref(), Some(want));
    }
    assert_eq!(
        ItemError::sanitized("", "run started").as_deref(),
        Some("error")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn nodeless_pacing_unreachable_nodes_cross_kind_handoff_and_selected_leases() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sdb = Db::from(db.pool.clone());
    let unr = NodeId::new();
    insert_ready_worker_node(&db.pool, unr).await?;
    upsert_snapshot(
        &db.pool,
        unr,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;

    let d_unr = camp(&db.pool, MemDrops, Rolling, 1, 4).await?;
    let s_unr = camp(&db.pool, Sandboxes, Rolling, 3, 4).await?;
    let sbx_d = add_sbx(&db.pool, Some(unr)).await?;
    let sbx_n = add_sbx(&db.pool, Some(unr)).await?;
    enq(&sdb, d_unr, Sandbox, &[sbx_d], MAX_ATTEMPTS).await?;
    enq(&sdb, s_unr, Sandbox, &[sbx_n], MAX_ATTEMPTS).await?;
    assert!(lease(&db, s_unr).await?.is_empty());
    let l_unr = lease(&db, d_unr).await?;
    assert_eq!((l_unr[0].subject_id, l_unr[0].node_id), (sbx_d, None));
    finish_item(&db.pool, &l_unr[0], &ItemOutcome::Done).await?;

    let (live, live2) = (node(&db.pool).await?, node(&db.pool).await?);
    let mut sbxs = Vec::new();
    for _ in 0..6 {
        sbxs.push(add_sbx(&db.pool, Some(live)).await?);
    }
    sbxs.sort();
    let (sbx_sat, sbx_b) = (sbxs[4], sbxs[5]);
    let qn = sql!("UPDATE sandbox_observed_states SET node_id = $2 WHERE sandbox_id = $1");
    sqlx::query(qn)
        .bind(sbx_b)
        .bind(live2)
        .execute(&db.pool)
        .await?;
    let n_camp = camp(&db.pool, Sandboxes, Rolling, 11, 3).await?;
    let d_camp = camp(&db.pool, MemDrops, Rolling, 13, 3).await?;
    for c in [n_camp, d_camp] {
        enq(&sdb, c, Sandbox, &sbxs[..4], MAX_ATTEMPTS).await?;
    }
    let n_claim = lease(&db, n_camp).await?;
    assert_eq!((n_claim.len(), n_claim[0].subject_id), (1, sbxs[0]));
    assert!(
        lease_selected_items(&sdb, d_camp, &[sbxs[0]], LEASE, 1)
            .await?
            .is_empty()
    );
    let d_wave = lease(&db, d_camp).await?;
    let wave_ids: Vec<_> = d_wave.iter().map(|i| i.subject_id).collect();
    assert_eq!(wave_ids, sbxs[1..4]);
    assert!(d_wave.iter().all(|i| i.node_id.is_none()) && lease(&db, d_camp).await?.is_empty());
    enq(&sdb, n_camp, Sandbox, &[sbx_sat], MAX_ATTEMPTS).await?;
    let mut sat_cur = Some(sbxs[3]);
    assert!(
        lease_items_after(&sdb, n_camp, &mut sat_cur, LEASE, 5)
            .await?
            .is_empty()
    );
    assert_eq!(sat_cur, Some(sbxs[3]));
    let mut full_cur = Some(sbxs[3]);
    assert!(
        lease_items_after(&sdb, n_camp, &mut full_cur, LEASE, 1)
            .await?
            .is_empty()
    );
    assert_eq!(full_cur, Some(sbx_sat));
    enq(&sdb, n_camp, Sandbox, &[sbx_b], MAX_ATTEMPTS).await?;
    let b_claim = lease_items_after(&sdb, n_camp, &mut sat_cur, LEASE, 4).await?;
    assert_eq!(
        (b_claim.len(), b_claim[0].subject_id, sat_cur),
        (1, sbx_b, Some(sbx_b))
    );
    finish_item(&db.pool, &n_claim[0], &out(3, "f1")).await?;
    let sat_claim = lease_items_after(&sdb, n_camp, &mut sat_cur, LEASE, 4).await?;
    assert_eq!((sat_claim[0].subject_id, sat_cur), (sbx_sat, Some(sbx_sat)));
    assert!(lease(&db, n_camp).await?.is_empty());
    finish_item(&db.pool, &d_wave[0], &ItemOutcome::Done).await?;
    assert_eq!(pick(&sdb, d_camp, sbxs[0]).await?.subject_id, sbxs[0]);
    finish_item(&db.pool, &b_claim[0], &ItemOutcome::Done).await?;
    finish_item(&db.pool, &sat_claim[0], &out(3, "f2")).await?;
    let mut fb_cur = Some(sbxs[0]);
    assert!(
        lease_items_after(&sdb, n_camp, &mut fb_cur, LEASE, 4)
            .await?
            .is_empty()
    );
    assert_eq!(fb_cur, Some(sbxs[0]));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn canary_cursor_rotation_pinning_and_completion_gates() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sdb = Db::from(db.pool.clone());
    for (i_k, kind) in [Templates, MemDrops].into_iter().enumerate() {
        let c = camp(&db.pool, kind, Rolling, 20 + (i_k as u8) * 2, 1).await?;
        let mut ids: Vec<Uuid> = (0..4).map(|_| Uuid::now_v7()).collect();
        ids.sort();
        enq(&sdb, c, kind.subject_kind(), &ids, 10).await?;
        let expected: Vec<Uuid> = if kind == Templates {
            ids.iter().copied().rev().collect()
        } else {
            ids.clone()
        };
        let mut cur = None;
        for (i, want) in expected.iter().copied().enumerate() {
            let l = lease_items_after(&sdb, c, &mut cur, LEASE, 2).await?;
            assert_eq!(l[0].subject_id, want);
            let rv = if i == 1 { out(1, "t") } else { out(0, "h") };
            assert!(finish_item(&db.pool, &l[0], &rv).await?);
        }
        let w = lease_items_after(&sdb, c, &mut cur, LEASE, 2).await?;
        assert_eq!(w[0].subject_id, expected[0]);
        finish_item(&db.pool, &w[0], &ItemOutcome::Done).await?;
    }

    let can = camp(&db.pool, MemDrops, Canary, 40, 4).await?;
    let mut ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    ids.sort();
    let [s1, s2, s3] = ids;
    enq(&sdb, can, Sandbox, &ids, MAX_ATTEMPTS).await?;
    let chg = PhaseChange::default();
    finish_item(&db.pool, &pick(&sdb, can, s1).await?, &out(0, "")).await?;
    let p0 = probe(&db.pool, can, Sandbox, Some(s1)).await?;
    assert_eq!(p0.subject_ids, vec![s2, s3]);
    finish_item_phase(&db.pool, &pick(&sdb, can, s1).await?, &out(2, "off")).await?;
    enq(&sdb, can, Sandbox, &[s1], MAX_ATTEMPTS).await?;
    let mut cur = None;
    for spoof in ["", "not ready", "run\0 started", "after\0 partial move: x"] {
        let mut c0 = None;
        let l = lease_items_after(&sdb, can, &mut c0, LEASE, 8).await?;
        assert_eq!(l[0].subject_id, s1);
        cur = c0;
        finish_item(&db.pool, &l[0], &out(0, spoof)).await?;
    }
    let p1 = probe(&db.pool, can, Sandbox, Some(s1)).await?;
    assert_eq!(p1.subject_ids, vec![s2, s3]);
    let second = lease_items_after(&sdb, can, &mut cur, LEASE, 8).await?;
    assert_eq!(second[0].subject_id, s2);
    pause_campaign(&sdb, can, &chg).await?;
    finish_item(&db.pool, &second[0], &out(1, "")).await?;
    resume_campaign(&sdb, can, &chg, false).await?;
    for r in ["", "restoring", "sealed"] {
        let p = lease_items_after(&sdb, can, &mut cur, LEASE, 8).await?;
        assert_eq!(p[0].subject_id, s2);
        finish_item(&db.pool, &p[0], &out(0, r)).await?;
    }
    let pinned = lease_items_after(&sdb, can, &mut cur, LEASE, 8).await?;
    assert_eq!(pinned[0].subject_id, s2);
    let g = camp(&db.pool, MemDrops, Rolling, 42, 4).await?;
    assert!(!complete_if_drained_when(&sdb, g, 0, &mut FixedGate(false)).await?);
    assert!(!complete_if_drained_when(&sdb, g, 99, &mut FixedGate(true)).await?);
    assert!(complete_if_drained_when(&sdb, g, 0, &mut FixedGate(true)).await?);
    let rec_g = get_record(&db.pool, g).await?.unwrap();
    assert_eq!(rec_g.campaign.phase, Completed);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn partial_move_receipts_canary_serialization_and_finality() -> TestResult {
    let Some(db) = pg_max(4).await? else {
        return Ok(());
    };
    let sdb = Db::from(db.pool.clone());
    let chg = PhaseChange::default();
    let mut ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    ids.sort();
    let [s_first, s_comm, _] = ids;
    let can = camp(&db.pool, MemDrops, Canary, 48, 4).await?;
    let sbx_k = camp(&db.pool, Sandboxes, Rolling, 50, 4).await?;
    enq(&sdb, can, Sandbox, &ids, 2).await?;
    enq(&sdb, sbx_k, Sandbox, &[s_first], 2).await?;
    for (c, sk, want) in [
        (sbx_k, Sandbox, false),
        (can, TemplateRelease, false),
        (can, Sandbox, true),
    ] {
        assert_eq!(probe(&db.pool, c, sk, None).await?.gate_open, want);
    }

    let comm_l = pick(&sdb, can, s_comm).await?;
    let recorded = leased_partial_move_recorded(&db.pool, &comm_l).await?;
    assert_eq!(recorded, Some(false));
    assert!(!lock_ok(&sdb, can, Templates).await? && lock_ok(&sdb, can, MemDrops).await?);
    pause_campaign(&sdb, can, &chg).await?;
    assert!(!lock_ok(&sdb, can, MemDrops).await?);
    resume_campaign(&sdb, can, &chg, false).await?;

    let mut bad_tok = comm_l.clone();
    bad_tok.lease_token = Uuid::now_v7();
    assert!(!stamp(&sdb, None, &bad_tok).await?);
    expire(&db.pool, can, s_comm).await?;
    assert!(!stamp(&sdb, None, &comm_l).await?);
    super::lapse_in(&db.pool, can, 60_000).await?;
    {
        let mut tx = sdb.begin().await?;
        assert!(lock_leasing_campaign(&mut tx, can, MemDrops).await?);
        assert!(mark_leased_partial_move(&mut tx, &comm_l).await?);
        assert!(!mark_leased_partial_move(&mut tx, &comm_l).await?);
        tx.commit().await?;
    }
    expire(&db.pool, can, s_comm).await?;
    let r1 = redrive_expired(&db.pool, can, 2).await?;
    assert_eq!((r1.requeued, r1.failed, r1.done), (1, 0, 0));
    let pinned = probe(&db.pool, can, Sandbox, None).await?;
    assert_eq!(pinned.subject_ids, vec![s_comm]);
    assert_eq!(pinned.partial_move_subject_ids, BTreeSet::from([s_comm]));

    let mut r_cur = Some(s_comm);
    let res = lease_items_after(&sdb, can, &mut r_cur, LEASE, 8).await?;
    assert_eq!(res[0].subject_id, s_comm);
    pause_campaign(&sdb, can, &chg).await?;
    let rec2 = leased_partial_move_recorded(&db.pool, &res[0]).await?;
    assert_eq!(rec2, Some(true));
    resume_campaign(&sdb, can, &chg, false).await?;
    expire(&db.pool, can, s_comm).await?;
    let r2 = redrive_expired(&db.pool, can, 2).await?;
    assert_eq!((r2.requeued, r2.failed, r2.done), (0, 0, 1));
    assert_eq!(leased_partial_move_recorded(&db.pool, &res[0]).await?, None);
    assert_eq!(item_counts(&db.pool, can).await?.done, 1);
    assert!(!probe(&db.pool, can, Sandbox, None).await?.gate_open);

    let carry = camp(&db.pool, MemDrops, Rolling, 60, 4).await?;
    let [c_a, c_b, c_u] = [0x81, 0x82, 0x83].map(Uuid::from_u128);
    enq(&sdb, carry, Sandbox, &[c_a, c_b], 2).await?;
    let cl = lease(&db, carry).await?;
    pause_campaign(&sdb, carry, &chg).await?;
    resume_campaign(&sdb, carry, &chg, false).await?;
    {
        let mut tx_a = sdb.begin().await?;
        assert!(lock_leasing_campaign(&mut tx_a, carry, MemDrops).await?);
        assert!(mark_leased_partial_move(&mut tx_a, &cl[0]).await?);
        let (db2, l2) = (sdb.clone(), cl[1].clone());
        let sec = tokio::spawn(async move { stamp(&db2, Some((carry, MemDrops)), &l2).await });
        super::wait_for_lock_waiter(&db.pool).await?;
        assert!(!sec.is_finished());
        tx_a.commit().await?;
        assert!(!sec.await??);
    }
    let p_a = finish_item_phase(&db.pool, &cl[0], &out(3, "dl")).await?;
    assert_eq!(p_a, Some(ItemPhase::Done));
    resume_campaign(&sdb, carry, &chg, false).await?;
    {
        let (mut r1, mut r2) = (sdb.begin().await?, sdb.begin().await?);
        assert!(lock_leasing_campaign(&mut r1, carry, MemDrops).await?);
        let fut = lock_leasing_campaign(&mut r2, carry, MemDrops);
        let r2_ok = tokio::time::timeout(Duration::from_millis(500), fut).await;
        assert!(r2_ok.unwrap()? && mark_leased_partial_move(&mut r2, &cl[1]).await?);
        r2.commit().await?;
    }
    finish_item_phase(&db.pool, &cl[1], &out(1, "lost")).await?;
    let rb = pick(&sdb, carry, c_b).await?;
    let rb_rec = leased_partial_move_recorded(&db.pool, &rb).await?;
    let rb_st = stamp(&sdb, Some((carry, MemDrops)), &rb).await?;
    assert_eq!((rb_rec, rb_st), (Some(true), false));
    let p_b = finish_item_phase(&db.pool, &rb, &out(2, "woke")).await?;
    assert_eq!(p_b, Some(ItemPhase::Done));

    enq(&sdb, carry, Sandbox, &[c_u], 1).await?;
    let _ = pick(&sdb, carry, c_u).await?;
    expire(&db.pool, carry, c_u).await?;
    assert_eq!(redrive_expired(&db.pool, carry, 1).await?.failed, 1);

    let tpl = camp(&db.pool, Templates, Canary, 64, 4).await?;
    let [t_a, t_b] = [0x71, 0x72].map(Uuid::from_u128);
    enq(&sdb, tpl, TemplateRelease, &[t_a, t_b], 1).await?;
    let tl = pick(&sdb, tpl, t_b).await?;
    {
        let mut tx = sdb.begin().await?;
        assert!(mark_leased_partial_move(&mut tx, &tl).await?);
        assert!(mark_leased_partial_move(&mut tx, &tl).await?);
        tx.commit().await?;
    }
    expire(&db.pool, tpl, t_b).await?;
    assert_eq!(redrive_expired(&db.pool, tpl, 1).await?.failed, 1);
    let tp1 = probe(&db.pool, tpl, TemplateRelease, None).await?;
    assert_eq!(tp1.subject_ids, vec![t_a]);
    pause_campaign(&sdb, tpl, &chg).await?;
    resume_campaign(&sdb, tpl, &chg, true).await?;
    let tp2 = probe(&db.pool, tpl, TemplateRelease, None).await?;
    assert_eq!(tp2.subject_ids, vec![t_b]);

    // Plain receipt-free retries (started=true, no receipt) must not block mark_leased_partial_move
    // when a rolling campaign re-enters canary, while a committed receipt still does.
    let rc = camp(&db.pool, MemDrops, Rolling, 66, 4).await?;
    let [r_a, r_b] = [0x91, 0x92].map(Uuid::from_u128);
    enq(&sdb, rc, Sandbox, &[r_a, r_b], 3).await?;
    let rl = lease(&db, rc).await?;
    assert!(finish_item(&db.pool, &rl[0], &out(1, "rpc timeout")).await?);
    assert!(finish_item(&db.pool, &rl[1], &out(1, "rpc timeout")).await?);
    pause_campaign(&sdb, rc, &chg).await?;
    resume_campaign(&sdb, rc, &chg, false).await?;
    let r_can = pick(&sdb, rc, r_a).await?;
    assert!(stamp(&sdb, Some((rc, MemDrops)), &r_can).await?);
    assert!(finish_item(&db.pool, &r_can, &out(1, "after drop")).await?);
    let r_other = pick(&sdb, rc, r_b).await?;
    assert!(!stamp(&sdb, Some((rc, MemDrops)), &r_other).await?);

    // Mixed-version canary stamp fence: a base-written pending partial-move receipt
    // (started = FALSE) must still block a second live lease from stamping after re-entering canary.
    let mc = camp(&db.pool, MemDrops, Rolling, 67, 4).await?;
    let [m_a, m_b] = [0x93, 0x94].map(Uuid::from_u128);
    enq(&sdb, mc, Sandbox, &[m_a, m_b], 3).await?;
    let ml = lease(&db, mc).await?;
    assert!(stamp(&sdb, Some((mc, MemDrops)), &ml[0]).await?);
    assert!(finish_item(&db.pool, &ml[0], &out(1, "after drop")).await?);
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items SET started = FALSE WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(mc)
    .bind(m_a)
    .execute(&db.pool)
    .await?;
    pause_campaign(&sdb, mc, &chg).await?;
    resume_campaign(&sdb, mc, &chg, false).await?;
    assert!(!stamp(&sdb, Some((mc, MemDrops)), &ml[1]).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn mark_leased_partial_move_fences_item_lock_wait_and_cross_campaign_lease() -> TestResult {
    let Some(db) = pg_max(5).await? else {
        return Ok(());
    };
    let sdb = Db::from(db.pool.clone());
    let roll = camp(&db.pool, MemDrops, Rolling, 70, 4).await?;
    let [s_bef, s_past] = [0x91, 0x92].map(Uuid::from_u128);
    enq(&sdb, roll, Sandbox, &[s_bef, s_past], 2).await?;

    let lb = pick(&sdb, roll, s_bef).await?;
    let hb = lock_row(&db.pool, roll, s_bef).await?;
    let (d1, l1) = (sdb.clone(), lb.clone());
    let sb = tokio::spawn(async move { stamp(&d1, None, &l1).await });
    super::wait_for_lock_waiter(&db.pool).await?;
    hb.rollback().await?;
    assert!(sb.await??);
    finish_item(&db.pool, &lb, &ItemOutcome::Done).await?;

    let lp = pick(&sdb, roll, s_past).await?;
    let mut tries = 0;
    let (hp, sp) = loop {
        tries += 1;
        super::lapse_in(&db.pool, roll, 600).await?;
        let htx = lock_row(&db.pool, roll, s_past).await?;
        let live: bool = sqlx::query_scalar(sql!(
            "SELECT lease_expires_at > clock_timestamp() FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(roll).bind(s_past).fetch_one(&db.pool).await?;
        if !live {
            htx.rollback().await?;
            assert!(tries < 5);
            continue;
        }
        let (d2, l2) = (sdb.clone(), lp.clone());
        let t = tokio::spawn(async move { stamp(&d2, None, &l2).await });
        super::wait_for_lock_waiter(&db.pool).await?;
        break (htx, t);
    };
    super::wait_for_committed_lapse(&db.pool, roll).await?;
    hp.rollback().await?;
    assert!(!sp.await??);
    finish_item(&db.pool, &lp, &ItemOutcome::Done).await?;

    // Fast-path re-stamp on an already-stamped rolling Templates item must also recheck expiry after the row lock wait.
    let tpl_roll = camp(&db.pool, Templates, Rolling, 71, 4).await?;
    let t_past = Uuid::from_u128(0x95);
    enq(&sdb, tpl_roll, TemplateRelease, &[t_past], 2).await?;
    let tl = pick(&sdb, tpl_roll, t_past).await?;
    assert!(stamp(&sdb, None, &tl).await?);
    let mut ttries = 0;
    let (ht, st) = loop {
        ttries += 1;
        super::lapse_in(&db.pool, tpl_roll, 600).await?;
        let htx = lock_row(&db.pool, tpl_roll, t_past).await?;
        let live: bool = sqlx::query_scalar(sql!(
            "SELECT lease_expires_at > clock_timestamp() FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(tpl_roll).bind(t_past).fetch_one(&db.pool).await?;
        if !live {
            htx.rollback().await?;
            assert!(ttries < 5);
            continue;
        }
        let (d3, l3) = (sdb.clone(), tl.clone());
        let t = tokio::spawn(async move { stamp(&d3, None, &l3).await });
        super::wait_for_lock_waiter(&db.pool).await?;
        break (htx, t);
    };
    super::wait_for_committed_lapse(&db.pool, tpl_roll).await?;
    ht.rollback().await?;
    assert!(!st.await??);
    finish_item(&db.pool, &tl, &ItemOutcome::Done).await?;

    let shared = add_sbx(&db.pool, None).await?;
    let holder = camp(&db.pool, MemDrops, Rolling, 72, 4).await?;
    let cont = camp(&db.pool, Sandboxes, Rolling, 74, 4).await?;
    for c in [holder, cont] {
        enq(&sdb, c, Sandbox, &[shared], 2).await?;
    }
    let hs = pick(&sdb, holder, shared).await?;
    let mut stries = 0;
    let open_tx = loop {
        stries += 1;
        super::lapse_in(&db.pool, holder, 600).await?;
        let mut tx = sdb.begin().await?;
        if mark_leased_partial_move(&mut tx, &hs).await? {
            break tx;
        }
        tx.rollback().await?;
        assert!(stries < 5);
    };
    super::wait_for_committed_lapse(&db.pool, holder).await?;
    let cdb = sdb.clone();
    let comp = tokio::spawn(async move { lease_items(&cdb, cont, LEASE, 4).await });
    super::wait_for_lock_waiter(&db.pool).await?;
    assert!(!comp.is_finished());
    open_tx.commit().await?;
    assert_eq!(comp.await??[0].subject_id, shared);
    Ok(())
}
