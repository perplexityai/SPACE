use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxLifecycle::{self, Failed, Started, Starting, Stopped};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    CampaignSeed, LEASE, environment, insert_campaign, insert_sandbox, new_campaign, node,
};
use crate::items::*;
use crate::{CampaignKind as K, CampaignPhase as Ph, *};
use K::{SandboxForceRestarts as Fr, Sandboxes as Sbx, Templates as Tpl};
use Ph::{Canary, Rolling};

async fn set_reach(p: &PgPool, n: NodeId, reachable: bool) -> TestResult {
    let s = SnapshotSeed {
        reachable,
        ..Default::default()
    };
    Ok(upsert_snapshot(p, n, s).await?)
}

async fn after_ids(d: &Db, c: CampaignId, cur: &mut Option<Uuid>, l: u32) -> TestResult<Vec<Uuid>> {
    let v = lease_items_after(d, c, cur, LEASE, l).await?;
    Ok(v.iter().map(|i| i.subject_id).collect())
}

async fn sel_ids(d: &Db, c: CampaignId, ids: &[Uuid], l: u32) -> TestResult<Vec<Uuid>> {
    let v = lease_selected_items(d, c, ids, LEASE, l).await?;
    Ok(v.iter().map(|i| i.subject_id).collect())
}
async fn fin(p: &PgPool, it: &LeasedItem, o: ItemOutcome) -> TestResult {
    assert!(finish_item(p, it, &o).await?);
    Ok(())
}

async fn started_flag(p: &PgPool, cid: CampaignId, sid: Uuid) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT started FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(cid)
    .bind(sid)
    .fetch_one(p)
    .await?)
}

async fn reset_all(p: &PgPool, cid: CampaignId) -> TestResult {
    let q = sql!(
        "UPDATE runtime_upgrade_items SET phase = 'pending', lease_token = NULL, lease_expires_at = NULL, attempts = 0, last_error = NULL, started = FALSE WHERE campaign_id = $1"
    );
    sqlx::query(q).bind(cid).execute(p).await?;
    Ok(())
}

async fn set_mark(p: &PgPool, it: (CampaignId, Uuid), m: (bool, i64, Option<&str>)) -> TestResult {
    let q = sql!(
        "UPDATE runtime_upgrade_items SET phase = 'pending', lease_token = NULL, lease_expires_at = NULL, started = $3, attempts = $4, last_error = $5 WHERE campaign_id = $1 AND subject_id = $2"
    );
    let q = sqlx::query(q).bind(it.0).bind(it.1);
    q.bind(m.0).bind(m.1).bind(m.2).execute(p).await?;
    Ok(())
}

async fn sorted_sbx(p: &PgPool, specs: &[(NodeId, u8, SandboxLifecycle)]) -> TestResult<Vec<Uuid>> {
    let mut ids = Vec::with_capacity(specs.len());
    for _ in specs {
        ids.push(insert_sandbox(p, SubstrateKind::Kubernetes, Stopped, None).await?);
    }
    ids.sort_unstable();
    for (&id, &(n, env_b, lc)) in ids.iter().zip(specs) {
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(id)
            .bind(lc.as_str())
            .execute(p)
            .await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_observed_states (sandbox_id, node_id, runtime, runtime_version, execution_metadata)
             VALUES ($1, $2, 'firecracker', '1.15.1', jsonb_build_object('environment', $3::text))"
        ))
        .bind(id).bind(n).bind(environment(env_b).to_string()).execute(p).await?;
    }
    Ok(ids)
}

async fn seed_cmp(p: &PgPool, c: (u8, u8, i64, i64), k: K, ph: Ph) -> TestResult<CampaignId> {
    let mut s = CampaignSeed::default();
    (s.from, s.to, s.kind, s.phase, s.per_node, s.per_cluster) =
        (environment(c.0), environment(c.1), k, ph, c.2, c.3);
    Ok(insert_campaign(p, s).await?)
}

#[tokio::test]
async fn canary_pins_started_work_and_rotates_unstarted_across_mixed_versions() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let (na, nb, nc) = (node(pool).await?, node(pool).await?, node(pool).await?);

    for &kind in K::ALL {
        let cid = seed_cmp(pool, (1, 2, 2, 2), kind, Canary).await?;
        let sp = [na, nb, nc].map(|n| (n, 1, Stopped));
        let ids = if kind.paces_per_node() {
            sorted_sbx(pool, &sp).await?
        } else {
            let mut v = vec![Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
            v.sort_unstable();
            v
        };
        insert_pending(&db, cid, kind.subject_kind(), &ids, 5).await?;

        // Real store transitions: unstarted Release and Skipped->insert_pending keep started=false;
        // Retry, mark_leased_partial_move+Release, redrive_expired, and mixed-version partial-move
        // receipts promote/keep started=true and pin the canary across all selection verbs.
        let l1 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l1[0], ItemOutcome::Release(ItemError::new("gated"))).await?;
        assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[0]);
        reset_all(pool, cid).await?;
        let l_r = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_r[0], ItemOutcome::Retry(ItemError::new("retry"))).await?;
        let l_sk = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_sk[0], ItemOutcome::Skipped(ItemError::new("done"))).await?;
        // Simulate a skipped row left with `started = TRUE` by an older writer; new insert_pending
        // clears `started = FALSE` on reopen so untouched items stay ahead of it.
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET started = TRUE WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(ids[1])
        .execute(pool)
        .await?;
        insert_pending(&db, cid, kind.subject_kind(), &[ids[1]], 5).await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: insert_pending reopen must clear stored started=FALSE"
        );
        let mut cur = Some(ids[1]);
        let next = if kind == Tpl { ids[0] } else { ids[2] };
        assert_eq!(after_ids(&db, cid, &mut cur, 2).await?[0], next);
        reset_all(pool, cid).await?;

        // Mixed-version skip-and-reopen: even if an older insert_pending omits `started = FALSE`,
        // finish_item_phase(Skipped) already cleared `started`, so reopened items stay unpinned.
        let l_r2 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_r2[0], ItemOutcome::Retry(ItemError::new("retry"))).await?;
        let l_sk2 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(
            pool,
            &l_sk2[0],
            ItemOutcome::Skipped(ItemError::new("done")),
        )
        .await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: finish_item(Skipped) must clear stored started=FALSE"
        );
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET phase = 'pending', last_error = NULL WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(ids[1])
        .execute(pool)
        .await?;
        let mut cur2 = Some(ids[1]);
        assert_eq!(after_ids(&db, cid, &mut cur2, 2).await?[0], next);
        reset_all(pool, cid).await?;

        let l_pm = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        let mut tx = pool.begin().await?;
        assert!(mark_leased_partial_move(&mut *tx, &l_pm[0]).await?);
        tx.commit().await?;
        fin(pool, &l_pm[0], ItemOutcome::Release(ItemError::new("held"))).await?;
        assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[1]);
        reset_all(pool, cid).await?;

        // retry_failed clears `started` on ordinary failures so untouched subjects can lease,
        // while preserving `started` on failed items carrying a progress receipt.
        let l_fail = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(
            pool,
            &l_fail[0],
            ItemOutcome::Failed(ItemError::new("boom")),
        )
        .await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: finish_item(Failed) without receipt must clear stored started=FALSE"
        );
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET started = TRUE WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(ids[1])
        .execute(pool)
        .await?;
        pause_campaign(&db, cid, &PhaseChange::default()).await?;
        resume_campaign(&db, cid, &PhaseChange::default(), true).await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: resume_campaign(retry_failed=true) must clear stored started=FALSE"
        );
        assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[0]);
        reset_all(pool, cid).await?;
        if kind != K::SandboxMemoryDrops {
            let l_pmf = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
            let mut tx = pool.begin().await?;
            assert!(mark_leased_partial_move(&mut *tx, &l_pmf[0]).await?);
            tx.commit().await?;
            fin(
                pool,
                &l_pmf[0],
                ItemOutcome::Failed(ItemError::new("partial")),
            )
            .await?;
            pause_campaign(&db, cid, &PhaseChange::default()).await?;
            resume_campaign(&db, cid, &PhaseChange::default(), true).await?;
            assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[1]);
            reset_all(pool, cid).await?;
        }

        let l_exp = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        if kind == K::SandboxForceRestarts {
            assert!(mark_run_started(pool, &l_exp[0]).await?);
        }
        sqlx::query(sql!("UPDATE runtime_upgrade_items SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE campaign_id = $1 AND subject_id = $2"))
            .bind(cid)
            .bind(l_exp[0].subject_id)
            .execute(pool)
            .await?;
        assert_eq!(redrive_expired(pool, cid, 5).await?.requeued, 1);
        assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[1]);
        reset_all(pool, cid).await?;

        set_mark(pool, (cid, ids[1]), (false, 0, Some(RUN_STARTED))).await?;
        let l_mv = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_mv[0], ItemOutcome::Release(ItemError::new("held"))).await?;
        assert_eq!(sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0], ids[1]);
        reset_all(pool, cid).await?;

        let p_h = format!("{STARTED_HOLD_PREFIX}held");
        let mut started = vec![(1, "transient rpc error"), (0, &*p_h)];
        if kind == Fr {
            started.push((0, "run started"));
        }
        for (att, err) in started {
            set_mark(pool, (cid, ids[1]), (true, att, Some(err))).await?;
            let got = sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?[0];
            assert_eq!(got, ids[1], "{kind:?} ({att}, {err})");
            reset_all(pool, cid).await?;
            for start_cur in [None, Some(ids[0]), Some(ids[1]), Some(ids[2])] {
                set_mark(pool, (cid, ids[1]), (true, att, Some(err))).await?;
                let mut cur = start_cur;
                let pin = after_ids(&db, cid, &mut cur, 2).await?[0];
                assert_eq!(pin, ids[1], "{kind:?} ({att}, {err})");
                reset_all(pool, cid).await?;
            }
            if kind.paces_per_node() {
                set_mark(pool, (cid, ids[1]), (true, att, Some(err))).await?;
                set_reach(pool, nb, false).await?;
                let mut cur = Some(ids[1]);
                assert!(lease_items(&db, cid, LEASE, 3).await?.is_empty());
                assert!(after_ids(&db, cid, &mut cur, 3).await?.is_empty());
                set_mark(pool, (cid, ids[0]), (true, att, Some(err))).await?;
                assert_eq!(lease_items(&db, cid, LEASE, 3).await?[0].subject_id, ids[0]);
                reset_all(pool, cid).await?;
                set_reach(pool, na, false).await?;
                set_mark(pool, (cid, ids[0]), (true, att, Some(err))).await?;
                assert!(lease_items(&db, cid, LEASE, 3).await?.is_empty());
                set_reach(pool, na, true).await?;
                set_reach(pool, nb, true).await?;
                reset_all(pool, cid).await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn ring_cursor_selected_order_and_saturated_node_skip_across_kinds() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let (na, nb, unreach) = (node(pool).await?, node(pool).await?, NodeId::new());
    insert_ready_worker_node(pool, unreach).await?;
    set_reach(pool, unreach, false).await?;

    let tpl_cid = seed_cmp(pool, (1, 2, 4, 4), Tpl, Rolling).await?;
    let mut t = vec![Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    t.sort_unstable();
    insert_pending(&db, tpl_cid, SubjectKind::TemplateRelease, &t, 3).await?;
    assert!(sel_ids(&db, tpl_cid, &[], 4).await?.is_empty());
    let got_t = sel_ids(&db, tpl_cid, &[t[2], t[2], t[0], t[1]], 2).await?;
    assert_eq!(got_t, [t[2], t[0]]);

    let g_cid = create_campaign(&db, &new_campaign(3, Fr)).await?;
    let g_sp = [unreach, unreach, unreach, na].map(|n| (n, 1, Stopped));
    let g = sorted_sbx(pool, &g_sp).await?;
    insert_pending(&db, g_cid, SubjectKind::Sandbox, &g, 3).await?;
    let mut init_cur = None;
    assert!(after_ids(&db, g_cid, &mut init_cur, 2).await?.is_empty() && init_cur == Some(g[1]));
    assert_eq!(after_ids(&db, g_cid, &mut init_cur, 2).await?, [g[3]]);

    let s_cid = seed_cmp(pool, (5, 6, 1, 2), Fr, Rolling).await?;
    let s = sorted_sbx(pool, &[na, na, na, nb].map(|n| (n, 5, Stopped))).await?;
    insert_pending(&db, s_cid, SubjectKind::Sandbox, &s, 4).await?;
    let got_s = sel_ids(&db, s_cid, &[s[3], s[3], s[0], s[1]], 2).await?;
    assert_eq!(got_s, [s[3], s[0]]);
    reset_all(pool, s_cid).await?;
    let mut ring = None;
    let tick1 = after_ids(&db, s_cid, &mut ring, 4).await?;
    assert_eq!((tick1, ring), (vec![s[0], s[3]], Some(s[0])));
    reset_all(pool, s_cid).await?;
    assert_eq!(after_ids(&db, s_cid, &mut ring, 4).await?, [s[1], s[3]]);
    reset_all(pool, s_cid).await?;
    assert_eq!(sel_ids(&db, s_cid, &[s[0]], 1).await?, [s[0]]);
    let mut none_cur = None;
    assert!(after_ids(&db, s_cid, &mut none_cur, 2).await?.is_empty() && none_cur == Some(s[2]));
    assert!(after_ids(&db, s_cid, &mut none_cur, 2).await? == [s[3]] && none_cur == Some(s[3]));
    reset_all(pool, s_cid).await?;
    let mut live = None;
    let first = lease_items_after(&db, s_cid, &mut live, LEASE, 2).await?;
    assert_eq!((first.len(), first[0].subject_id), (1, s[0]));
    assert!(live == Some(s[0]) && after_ids(&db, s_cid, &mut live, 2).await?.is_empty());
    assert_eq!(live, Some(s[2]));
    let b_lease = lease_items_after(&db, s_cid, &mut live, LEASE, 2).await?;
    assert_eq!((b_lease.len(), b_lease[0].subject_id), (1, s[3]));
    assert!(live == Some(s[3]) && after_ids(&db, s_cid, &mut live, 2).await?.is_empty());
    assert!(live == Some(s[3]) && finish_item(pool, &first[0], &ItemOutcome::Done).await?);
    let a1_lease = lease_items_after(&db, s_cid, &mut live, LEASE, 2).await?;
    assert_eq!((a1_lease.len(), a1_lease[0].subject_id), (1, s[1]));
    assert!(live == Some(s[1]) && finish_item(pool, &a1_lease[0], &ItemOutcome::Done).await?);
    let a2_lease = lease_items_after(&db, s_cid, &mut live, LEASE, 2).await?;
    assert_eq!((a2_lease.len(), a2_lease[0].subject_id), (1, s[2]));
    assert!(live == Some(s[2]) && finish_item(pool, &b_lease[0], &ItemOutcome::Done).await?);
    set_mark(pool, (s_cid, s[1]), (false, 0, None)).await?;
    assert!(after_ids(&db, s_cid, &mut live, 2).await?.is_empty() && live == Some(s[2]));
    let (nc, m_cid) = (
        node(pool).await?,
        seed_cmp(pool, (7, 8, 1, 2), Fr, Rolling).await?,
    );
    let m = sorted_sbx(pool, &[na, na, nb, nc].map(|n| (n, 7, Stopped))).await?;
    insert_pending(&db, m_cid, SubjectKind::Sandbox, &m, 4).await?;
    let mut m_cur = Some(sel_ids(&db, m_cid, &[m[0]], 1).await?[0]);
    let mb = lease_items_after(&db, m_cid, &mut m_cur, LEASE, 2).await?;
    let rel = ItemOutcome::Release(ItemError::new("x"));
    assert!(m_cur == Some(m[2]) && finish_item(pool, &mb[0], &rel).await?);
    assert_eq!(after_ids(&db, m_cid, &mut m_cur, 2).await?, [m[3]]);

    for (cid, ids) in [(tpl_cid, &t[..]), (s_cid, &s[..])] {
        reset_all(pool, cid).await?;
        let fb_q = sql!("UPDATE runtime_upgrade_campaigns SET failure_budget = $2 WHERE id = $1");
        sqlx::query(fb_q)
            .bind(cid)
            .bind(1_i64)
            .execute(pool)
            .await?;
        let fl_q = sql!(
            "UPDATE runtime_upgrade_items SET phase = 'failed' WHERE campaign_id = $1 AND subject_id = $2"
        );
        sqlx::query(fl_q)
            .bind(cid)
            .bind(ids[0])
            .execute(pool)
            .await?;
        for start in [None, Some(ids[0])] {
            let mut cur = start;
            assert!(after_ids(&db, cid, &mut cur, 1).await?.is_empty() && cur == start);
        }
        sqlx::query(fb_q)
            .bind(cid)
            .bind(2_i64)
            .execute(pool)
            .await?;
        let mut cur = Some(ids[0]);
        let want = if cid == tpl_cid {
            *ids.last().unwrap()
        } else {
            ids[1]
        };
        assert_eq!(
            (after_ids(&db, cid, &mut cur, 1).await?, cur),
            (vec![want], Some(want))
        );
    }
    Ok(())
}

#[tokio::test]
async fn force_restart_target_markers_detach_from_source_node_and_node_slots() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let worker = node(pool).await?;
    let (sh, ch, rh, sth) = (
        format!("{TARGET_START_SETTLED_PREFIX}hold"),
        format!("{TARGET_START_FAILED_CLEANUP_PREFIX}hold"),
        format!("{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}hold"),
        format!("{TARGET_STARTING_PREFIX}hold"),
    );
    let (pm_s, pm_ch, pm_sth) = (
        format!("{STARTED_HOLD_PREFIX}{TARGET_START_SETTLED}"),
        format!("{STARTED_HOLD_PREFIX}{ch}"),
        format!("{STARTED_HOLD_PREFIX}{sth}"),
    );
    let cases = [
        (Fr, TARGET_START_SETTLED, Started, false, true),
        (Fr, &*sh, Started, false, true),
        (Fr, &*ch, Started, false, true),
        (Fr, &*rh, Started, false, true),
        (Fr, TARGET_STARTING, Failed, false, true),
        (Fr, &*sth, Started, true, true),
        (Fr, &*pm_s, Started, false, true),
        (Fr, &*pm_ch, Started, false, true),
        (Fr, &*pm_sth, Started, true, true),
        (Fr, &*pm_sth, Started, false, false),
        (Fr, TARGET_STARTING, Starting, true, false),
        (Fr, TARGET_STARTING, Started, false, false),
        (Sbx, TARGET_START_SETTLED, Started, true, false),
    ];
    let snap = |v: &[LeasedItem]| (v.len(), v[0].subject_id, v[0].node_id);

    for (idx, (kind, marker, lc, on_tgt, detached)) in cases.into_iter().enumerate() {
        let off = u8::try_from(idx * 2 + 20).unwrap();
        let cid = seed_cmp(pool, (off, off + 1, 1, 2), kind, Rolling).await?;
        let t_b = if on_tgt { off + 1 } else { off };
        let pair = sorted_sbx(pool, &[(worker, t_b, lc), (worker, off, Started)]).await?;
        let (t_sbx, p_sbx) = (pair[0], pair[1]);
        insert_pending(&db, cid, SubjectKind::Sandbox, &[t_sbx, p_sbx], 4).await?;

        for verb in 0..3 {
            reset_all(pool, cid).await?;
            set_mark(pool, (cid, t_sbx), (true, 1, Some(marker))).await?;
            set_reach(pool, worker, false).await?;
            let mut cur = None;
            let off_n = match verb {
                0 => lease_items(&db, cid, LEASE, 2).await?,
                1 => lease_items_after(&db, cid, &mut cur, LEASE, 2).await?,
                _ => lease_selected_items(&db, cid, &[t_sbx, p_sbx], LEASE, 2).await?,
            };
            set_reach(pool, worker, true).await?;
            let next = match verb {
                0 => lease_items(&db, cid, LEASE, 2).await?,
                1 => lease_items_after(&db, cid, &mut cur, LEASE, 2).await?,
                _ => lease_selected_items(&db, cid, &[t_sbx, p_sbx], LEASE, 2).await?,
            };
            if detached {
                assert_eq!(snap(&off_n), (1, t_sbx, None));
                assert_eq!(snap(&next), (1, p_sbx, Some(worker)));
            } else {
                assert!(
                    off_n.is_empty(),
                    "case {idx}/{verb} ({marker}) must stay gated"
                );
                assert_eq!((next.len(), next[0].node_id), (1, Some(worker)));
            }
        }
    }
    for (idx, (kind, expect_slot)) in [(Sbx, false), (Fr, true)].into_iter().enumerate() {
        let off = u8::try_from(idx * 2 + 80).unwrap();
        let cid = seed_cmp(pool, (off, off + 1, 1, 2), kind, Rolling).await?;
        let pair = sorted_sbx(
            pool,
            &[(worker, off + 1, Started), (worker, off + 1, Stopped)],
        )
        .await?;
        let (t_sbx, p_sbx) = (pair[0], pair[1]);
        insert_pending(&db, cid, SubjectKind::Sandbox, &[t_sbx, p_sbx], 4).await?;
        set_mark(pool, (cid, t_sbx), (true, 1, Some(TARGET_START_SETTLED))).await?;
        let in_flight = lease_selected_items(&db, cid, &[t_sbx], LEASE, 1).await?;
        assert_eq!(
            (
                in_flight.len(),
                in_flight[0].subject_id,
                in_flight[0].node_id
            ),
            (1, t_sbx, (!expect_slot).then_some(worker))
        );
        let probe =
            stopped_pending_target_sandboxes(pool, cid, SubstrateKind::Kubernetes, &[], None, 10)
                .await?;
        let leased = lease_selected_items(&db, cid, &[p_sbx], LEASE, 1).await?;
        if expect_slot {
            assert_eq!(probe.items.len(), 1);
            assert_eq!(probe.items[0].sandbox_id, p_sbx);
            assert_eq!(probe.items[0].remaining_node_slots, Some(1));
            assert_eq!(probe.items[0].remaining_cluster_slots, 1);
            assert_eq!(leased.len(), 1);
            assert_eq!(leased[0].subject_id, p_sbx);
        } else {
            assert!(probe.items.is_empty());
            assert!(leased.is_empty());
        }
        // Also compare probe vs selected lease when the settled target receipt sits on the PENDING
        // item on an unreachable node: only SandboxForceRestarts detaches it.
        reset_all(pool, cid).await?;
        set_mark(pool, (cid, t_sbx), (true, 1, Some(TARGET_START_SETTLED))).await?;
        set_reach(pool, worker, false).await?;
        let p_probe =
            started_pending_target_sandboxes(pool, cid, SubstrateKind::Kubernetes, &[], None, 10)
                .await?;
        let p_leased = lease_selected_items(&db, cid, &[t_sbx], LEASE, 1).await?;
        set_reach(pool, worker, true).await?;
        if expect_slot {
            assert_eq!(p_probe.items.len(), 1);
            assert_eq!(p_probe.items[0].sandbox_id, t_sbx);
            assert_eq!(p_probe.items[0].node_id, None);
            assert_eq!(p_leased.len(), 1);
            assert_eq!(p_leased[0].subject_id, t_sbx);
        } else {
            assert!(p_probe.items.is_empty());
            assert!(p_leased.is_empty());
        }
    }
    // Canary pin applies to pending-target probes too, even when the pinned item sits outside the probe window.
    let can_cid = seed_cmp(pool, (90, 91, 1, 2), Fr, Canary).await?;
    let can_pair = sorted_sbx(pool, &[(worker, 91, Stopped), (worker, 90, Started)]).await?;
    let (can_a, can_b) = (can_pair[0], can_pair[1]);
    insert_pending(&db, can_cid, SubjectKind::Sandbox, &[can_a, can_b], 4).await?;
    let unpinned =
        stopped_pending_target_sandboxes(pool, can_cid, SubstrateKind::Kubernetes, &[], None, 1)
            .await?;
    assert_eq!(unpinned.items.len(), 1);
    assert_eq!(unpinned.items[0].sandbox_id, can_a);
    set_mark(pool, (can_cid, can_a), (false, 0, Some("timeout"))).await?;
    let sp_pre =
        stopped_pending_target_sandboxes(pool, can_cid, SubstrateKind::Kubernetes, &[], None, 1)
            .await?;
    let st_pre =
        started_pending_target_sandboxes(pool, can_cid, SubstrateKind::Kubernetes, &[], None, 1)
            .await?;
    assert_eq!((sp_pre.items.len(), sp_pre.items[0].sandbox_id), (1, can_a));
    assert_eq!((st_pre.items.len(), st_pre.items[0].sandbox_id), (1, can_a));
    set_mark(pool, (can_cid, can_b), (true, 1, Some("timeout"))).await?;
    let sp_pin =
        stopped_pending_target_sandboxes(pool, can_cid, SubstrateKind::Kubernetes, &[], None, 1)
            .await?;
    let st_pin =
        started_pending_target_sandboxes(pool, can_cid, SubstrateKind::Kubernetes, &[], None, 1)
            .await?;
    assert!((sp_pin.gate_open, sp_pin.probed, sp_pin.items.is_empty()) == (true, 1, true));
    assert!((st_pin.gate_open, st_pin.probed, st_pin.items.is_empty()) == (true, 1, true));
    assert!(
        lease_selected_items(&db, can_cid, &[can_a], LEASE, 1)
            .await?
            .is_empty()
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(can_b)
        .bind(Stopped.as_str())
        .execute(pool)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states SET execution_metadata = jsonb_build_object('environment', $2::text) WHERE sandbox_id = $1"
    )).bind(can_b).bind(environment(91).to_string()).execute(pool).await?;
    let (sp_hit, st_hit) = (
        stopped_pending_target_sandboxes(
            pool,
            can_cid,
            SubstrateKind::Kubernetes,
            &[],
            Some(can_a),
            1,
        )
        .await?,
        started_pending_target_sandboxes(
            pool,
            can_cid,
            SubstrateKind::Kubernetes,
            &[],
            Some(can_a),
            1,
        )
        .await?,
    );
    assert_eq!((sp_hit.items.len(), sp_hit.items[0].sandbox_id), (1, can_b));
    assert_eq!((st_hit.items.len(), st_hit.items[0].sandbox_id), (1, can_b));
    Ok(())
}

#[tokio::test]
async fn old_admin_retry_failed_unpins_unreceipted_failures_and_keeps_receipts() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let (na, nb, nc) = (node(pool).await?, node(pool).await?, node(pool).await?);

    // Simulates an older admin binary's retry_failed (resets phase/attempts without touching started).
    let old_admin_retry_to_canary = async |cid: CampaignId| -> TestResult {
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET phase = 'pending', attempts = 0 WHERE campaign_id = $1 AND phase = 'failed'"
        ))
        .bind(cid)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_campaigns SET phase = 'canary' WHERE id = $1"
        ))
        .bind(cid)
        .execute(pool)
        .await?;
        Ok(())
    };

    for &kind in K::ALL {
        let cid = seed_cmp(pool, (1, 2, 1, 1), kind, Canary).await?;
        let sp = [na, nb, nc].map(|n| (n, 1, Stopped));
        let ids = if kind.paces_per_node() {
            sorted_sbx(pool, &sp).await?
        } else {
            let mut v = vec![Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
            v.sort_unstable();
            v
        };
        insert_pending(&db, cid, kind.subject_kind(), &ids, 5).await?;

        // Partial rollback / rollback+roll-forward: HEAD Retry (sets started=TRUE) -> HEAD ordinary Failed
        // -> old-admin retry_failed must NOT leave ids[1] pinned ahead of untouched subjects on any lease path.
        let l_r = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_r[0], ItemOutcome::Retry(ItemError::new("retry"))).await?;
        let l_f = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_f[0], ItemOutcome::Failed(ItemError::new("boom"))).await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: ordinary Failed must clear stored started=FALSE before old-admin retry"
        );
        pause_campaign(&db, cid, &PhaseChange::default()).await?;
        old_admin_retry_to_canary(cid).await?;

        let first_expected = if kind == Tpl { ids[2] } else { ids[0] };
        let after_expected = if kind == Tpl { ids[0] } else { ids[2] };
        let first = lease_items(&db, cid, LEASE, 3).await?;
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].subject_id, first_expected, "{kind:?}: lease_items");
        fin(pool, &first[0], ItemOutcome::Release(ItemError::new("rel"))).await?;

        let mut cur = Some(ids[1]);
        assert_eq!(
            after_ids(&db, cid, &mut cur, 3).await?,
            vec![after_expected],
            "{kind:?}: lease_items_after"
        );
        reset_all(pool, cid).await?;

        // Final-attempt redrive_expired without receipt -> old-admin retry_failed also stays unpinned.
        // Record a nonempty Retry first so `started = TRUE` before the final lease expires.
        let l_r1 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l_r1[0], ItemOutcome::Retry(ItemError::new("try1"))).await?;
        let l_exp = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(l_exp[0].subject_id)
        .execute(pool)
        .await?;
        assert_eq!(redrive_expired(pool, cid, 2).await?.failed, 1);
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: final-attempt redrive_expired without receipt must clear stored started=FALSE"
        );
        pause_campaign(&db, cid, &PhaseChange::default()).await?;
        old_admin_retry_to_canary(cid).await?;
        assert_eq!(
            sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?,
            vec![ids[0]],
            "{kind:?}: lease_selected_items after redrive_expired"
        );
        reset_all(pool, cid).await?;

        // Negative control: committed receipt + Failed -> old-admin retry_failed STILL stays pinned.
        if kind != K::SandboxMemoryDrops {
            let l_pm = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
            let mut tx = pool.begin().await?;
            assert!(mark_leased_partial_move(&mut *tx, &l_pm[0]).await?);
            tx.commit().await?;
            fin(
                pool,
                &l_pm[0],
                ItemOutcome::Failed(ItemError::new("partial")),
            )
            .await?;
            pause_campaign(&db, cid, &PhaseChange::default()).await?;
            old_admin_retry_to_canary(cid).await?;
            let mut cur = Some(ids[1]);
            assert_eq!(
                after_ids(&db, cid, &mut cur, 3).await?,
                vec![ids[1]],
                "{kind:?}: committed receipt must stay pinned"
            );
            reset_all(pool, cid).await?;
        }
    }

    // Negative receipt guard control on SandboxMemoryDrops: unreceipted old-admin-retried failure does
    // not block mark_leased_partial_move on another canary item, while a committed receipt still pins
    // r_ids[0] and blocks mark_leased_partial_move on another in-flight rolling lease (r_ids[2]).
    let rc = seed_cmp(pool, (1, 2, 3, 3), K::SandboxMemoryDrops, Rolling).await?;
    let mut r_ids = vec![Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    r_ids.sort_unstable();
    insert_pending(&db, rc, SubjectKind::Sandbox, &r_ids, 5).await?;
    let l_keep = lease_selected_items(&db, rc, &[r_ids[0]], LEASE, 1).await?;
    let l_fail = lease_selected_items(&db, rc, &[r_ids[1]], LEASE, 1).await?;
    let l_other0 = lease_selected_items(&db, rc, &[r_ids[2]], LEASE, 1).await?;
    fin(
        pool,
        &l_other0[0],
        ItemOutcome::Retry(ItemError::new("retry")),
    )
    .await?;
    let l_other = lease_selected_items(&db, rc, &[r_ids[2]], LEASE, 1).await?;
    fin(
        pool,
        &l_fail[0],
        ItemOutcome::Failed(ItemError::new("boom")),
    )
    .await?;
    assert!(!started_flag(pool, rc, r_ids[1]).await?);
    pause_campaign(&db, rc, &PhaseChange::default()).await?;
    old_admin_retry_to_canary(rc).await?;
    // Even if a competitor row carries stale started=TRUE with non-receipt text,
    // mark_leased_partial_move on l_keep must still succeed.
    set_mark(pool, (rc, r_ids[1]), (true, 0, Some("boom"))).await?;

    let mut tx1 = db.begin().await?;
    assert!(mark_leased_partial_move(&mut tx1, &l_keep[0]).await?);
    tx1.commit().await?;
    fin(
        pool,
        &l_keep[0],
        ItemOutcome::Retry(ItemError::new("after")),
    )
    .await?;

    // Keep l_other live while checking stamp refusal, then release it to free the canary slot
    // before asserting r_ids[1] still cannot lease while receipt-bearing r_ids[0] can.
    let mut tx2 = db.begin().await?;
    assert!(!mark_leased_partial_move(&mut tx2, &l_other[0]).await?);
    tx2.rollback().await?;
    fin(
        pool,
        &l_other[0],
        ItemOutcome::Release(ItemError::new("free")),
    )
    .await?;
    assert!(
        lease_selected_items(&db, rc, &[r_ids[1]], LEASE, 1)
            .await?
            .is_empty()
    );
    let pinned = lease_selected_items(&db, rc, &[r_ids[0]], LEASE, 1).await?;
    assert_eq!(pinned.len(), 1);
    assert_eq!(pinned[0].subject_id, r_ids[0]);
    Ok(())
}

#[tokio::test]
async fn unstarted_release_clears_started_after_empty_retry_and_preserves_receipts() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let (na, nb, nc) = (node(pool).await?, node(pool).await?, node(pool).await?);

    for &kind in K::ALL {
        let cid = seed_cmp(pool, (1, 2, 2, 2), kind, Rolling).await?;
        let sp = [na, nb, nc].map(|n| (n, 1, Stopped));
        let ids = if kind.paces_per_node() {
            sorted_sbx(pool, &sp).await?
        } else {
            let mut v = vec![Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
            v.sort_unstable();
            v
        };
        insert_pending(&db, cid, kind.subject_kind(), &ids, 5).await?;

        let untouched = if kind == Tpl { ids[2] } else { ids[0] };

        // 0. Rolling Retry("") alone, and Retry("timeout") -> Retry(""), must leave started=FALSE
        // so pausing and resuming into Canary leases an untouched subject first.
        for errs in [&[""][..], &["timeout", ""][..]] {
            for &err in errs {
                let l = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
                fin(pool, &l[0], ItemOutcome::Retry(ItemError::new(err))).await?;
            }
            assert!(
                !started_flag(pool, cid, ids[1]).await?,
                "{kind:?}: rolling retry sequence {errs:?} must persist started=FALSE"
            );
            pause_campaign(&db, cid, &PhaseChange::default()).await?;
            resume_campaign(&db, cid, &PhaseChange::default(), false).await?;
            let got0 = lease_items(&db, cid, LEASE, 3).await?;
            assert_eq!(got0.len(), 1);
            assert_eq!(
                got0[0].subject_id, untouched,
                "{kind:?}: rolling retry sequence {errs:?} must not pin canary"
            );
            reset_all(pool, cid).await?;
            sqlx::query(sql!(
                "UPDATE runtime_upgrade_campaigns SET phase = 'rolling' WHERE id = $1"
            ))
            .bind(cid)
            .execute(pool)
            .await?;
        }

        // 1. Stale started=TRUE with last_error=NULL (left by an older writer) -> Release("busy")
        // writes UNSTARTED_PREFIX and must clear started=FALSE so Canary leases an untouched subject first.
        let l1 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l1[0], ItemOutcome::Retry(ItemError::new(""))).await?;
        let l2 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET started = TRUE, last_error = NULL
             WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(ids[1])
        .execute(pool)
        .await?;
        fin(pool, &l2[0], ItemOutcome::Release(ItemError::new("busy"))).await?;
        assert!(
            !started_flag(pool, cid, ids[1]).await?,
            "{kind:?}: unstarted release after empty retry must persist started=FALSE"
        );
        pause_campaign(&db, cid, &PhaseChange::default()).await?;
        resume_campaign(&db, cid, &PhaseChange::default(), false).await?;

        let got = lease_items(&db, cid, LEASE, 3).await?;
        assert_eq!(got.len(), 1);
        assert_eq!(
            got[0].subject_id, untouched,
            "{kind:?}: unstarted release after empty retry must not pin canary"
        );
        reset_all(pool, cid).await?;

        // 2. Adjacent control: Retry with non-empty error -> Release("busy") preserves started=TRUE.
        let l3 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        if kind == K::SandboxForceRestarts {
            assert!(mark_run_started(pool, &l3[0]).await?);
        }
        fin(pool, &l3[0], ItemOutcome::Retry(ItemError::new("rpc err"))).await?;
        let l4 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(pool, &l4[0], ItemOutcome::Release(ItemError::new("busy"))).await?;
        assert_eq!(
            sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?,
            vec![ids[1]],
            "{kind:?}: non-empty retry + release must stay pinned"
        );
        reset_all(pool, cid).await?;

        // 2b. Legacy progressed row (started=FALSE, attempts=1, non-empty last_error) -> Release("busy")
        // promotes started=TRUE so Canary stays pinned on the previously-attempted subject.
        set_mark(pool, (cid, ids[1]), (false, 1, Some("timeout"))).await?;
        let l_leg = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        fin(
            pool,
            &l_leg[0],
            ItemOutcome::Release(ItemError::new("busy")),
        )
        .await?;
        assert_eq!(
            sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?,
            vec![ids[1]],
            "{kind:?}: legacy progressed item released must stay pinned"
        );
        reset_all(pool, cid).await?;

        // 3. Adjacent control: committed receipt (mark_leased_partial_move) + Release("held") preserves started=TRUE.
        let l5 = lease_selected_items(&db, cid, &[ids[1]], LEASE, 1).await?;
        let mut tx = pool.begin().await?;
        assert!(mark_leased_partial_move(&mut *tx, &l5[0]).await?);
        tx.commit().await?;
        fin(pool, &l5[0], ItemOutcome::Release(ItemError::new("held"))).await?;
        assert_eq!(
            sel_ids(&db, cid, &[ids[0], ids[1]], 1).await?,
            vec![ids[1]],
            "{kind:?}: committed receipt + release must stay pinned"
        );
        reset_all(pool, cid).await?;

        // 5. Rollback stale pin from base Failed + base retry_failed (started=TRUE, attempts=0,
        // non-receipt last_error="boom") must not pin canary on roll-forward.
        set_mark(pool, (cid, ids[1]), (true, 0, Some("boom"))).await?;
        let got = lease_items(&db, cid, LEASE, 1).await?;
        assert_eq!(
            got[0].subject_id, untouched,
            "{kind:?}: stale started=TRUE after base retry_failed must not pin canary"
        );
        reset_all(pool, cid).await?;

        // 6. Rollback stale pin from base Skipped + base insert_pending (started=TRUE, attempts=1,
        // last_error=NULL) must not pin canary on roll-forward.
        set_mark(pool, (cid, ids[1]), (true, 1, None)).await?;
        let got = lease_items(&db, cid, LEASE, 1).await?;
        assert_eq!(
            got[0].subject_id, untouched,
            "{kind:?}: stale started=TRUE after base insert_pending must not pin canary"
        );
        reset_all(pool, cid).await?;
    }
    Ok(())
}

#[tokio::test]
async fn template_canary_upgrade_preserves_legacy_retry_over_newer_untouched_release() -> TestResult
{
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let cid = seed_cmp(pool, (1, 2, 2, 2), Tpl, Canary).await?;

    // Seed an older release A and a newer release B so newest-first would pick B if A weren't prioritized.
    let (rel_a, rel_b) = (Uuid::now_v7(), Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO templates (id, name, desired_state) VALUES ($1, 'tpl-upgrade', 'present')
         ON CONFLICT (name) DO NOTHING"
    ))
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO template_releases (id, template_name, type, hash, created_at)
         VALUES ($1, 'tpl-upgrade', 'fc', 'sha256:' || repeat('a', 64), clock_timestamp() - interval '2 hours'),
                ($2, 'tpl-upgrade', 'fc', 'sha256:' || repeat('b', 64), clock_timestamp())"
    ))
    .bind(rel_a)
    .bind(rel_b)
    .execute(pool)
    .await?;
    insert_pending(&db, cid, SubjectKind::TemplateRelease, &[rel_a, rel_b], 5).await?;

    // Old controller left release A pending with attempts=1, last_error='timeout', started=FALSE.
    set_mark(pool, (cid, rel_a), (false, 1, Some("timeout"))).await?;

    // Selected lease of untouched [B] must return empty while legacy retry A owns the canary.
    assert!(sel_ids(&db, cid, &[rel_b], 3).await?.is_empty());
    assert_eq!(sel_ids(&db, cid, &[rel_a], 3).await?, vec![rel_a]);
    reset_all(pool, cid).await?;
    set_mark(pool, (cid, rel_a), (false, 1, Some("timeout"))).await?;

    // First unrestricted lease_items_after call must select A, not the newer untouched B.
    let mut cursor = None;
    let leased = lease_items_after(&db, cid, &mut cursor, LEASE, 3).await?;
    assert_eq!(leased.len(), 1);
    assert_eq!(
        leased[0].subject_id, rel_a,
        "first lease_items_after must preserve legacy template canary retry A over newer untouched B"
    );

    // With cursor positioned on A, both releases fall in the wrap group; legacy A still beats B.
    reset_all(pool, cid).await?;
    set_mark(pool, (cid, rel_a), (false, 1, Some("timeout"))).await?;
    let mut cursor_a = Some(rel_a);
    let leased_after = lease_items_after(&db, cid, &mut cursor_a, LEASE, 3).await?;
    assert_eq!(leased_after.len(), 1);
    assert_eq!(
        leased_after[0].subject_id, rel_a,
        "cursor-positioned lease_items_after must still prioritize legacy template canary retry A"
    );

    // While another campaign holds a live lease on legacy retry A, the canary must not lease untouched B.
    reset_all(pool, cid).await?;
    set_mark(pool, (cid, rel_a), (false, 1, Some("timeout"))).await?;
    let holder = seed_cmp(pool, (2, 1, 2, 2), Tpl, Rolling).await?;
    insert_pending(&db, holder, SubjectKind::TemplateRelease, &[rel_a], 5).await?;
    let held = lease_items_after(&db, holder, &mut None, LEASE, 1).await?;
    assert_eq!(held.len(), 1);
    assert!(
        lease_items_after(&db, cid, &mut None, LEASE, 3)
            .await?
            .is_empty()
    );
    assert!(
        lease_items_after(&db, cid, &mut Some(rel_a), LEASE, 3)
            .await?
            .is_empty()
    );
    assert!(finish_item(pool, &held[0], &ItemOutcome::Done).await?);
    let unblocked = lease_items_after(&db, cid, &mut None, LEASE, 3).await?;
    assert_eq!(unblocked.len(), 1);
    assert_eq!(unblocked[0].subject_id, rel_a);
    // Pausing mid-lease must still allow partial-move receipt recording (and O(1) re-stamp) while refusing new leases.
    pause_campaign(&db, cid, &PhaseChange::default()).await?;
    let mut ptx = db.begin().await?;
    assert!(mark_leased_partial_move(&mut ptx, &unblocked[0]).await?);
    assert!(mark_leased_partial_move(&mut ptx, &unblocked[0]).await?);
    ptx.commit().await?;
    assert!(started_flag(pool, cid, rel_a).await?);
    assert!(
        lease_items_after(&db, cid, &mut None, LEASE, 3)
            .await?
            .is_empty()
    );
    // Rolling campaign paused+resumed into canary with two partial-move receipts:
    // while both are in flight, re-stamping refuses; once one releases to pending, the other
    // can continue re-stamping (no mutual-exclusion livelock); once a sibling finishes Done,
    // re-stamping is refused so canary exclusivity holds.
    let rc = seed_cmp(pool, (3, 2, 3, 3), Tpl, Rolling).await?;
    let [ra, rb, rd] = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    insert_pending(&db, rc, SubjectKind::TemplateRelease, &[ra, rb, rd], 5).await?;
    let rl = lease_items_after(&db, rc, &mut None, LEASE, 3).await?;
    assert_eq!(rl.len(), 3);
    let mut rtx = db.begin().await?;
    assert!(mark_leased_partial_move(&mut rtx, &rl[0]).await?);
    assert!(mark_leased_partial_move(&mut rtx, &rl[0]).await?);
    assert!(mark_leased_partial_move(&mut rtx, &rl[1]).await?);
    rtx.commit().await?;
    pause_campaign(&db, rc, &PhaseChange::default()).await?;
    resume_campaign(&db, rc, &PhaseChange::default(), false).await?;
    let mut c_both = db.begin().await?;
    assert!(!mark_leased_partial_move(&mut c_both, &rl[0]).await?);
    c_both.rollback().await?;
    assert!(finish_item(pool, &rl[1], &ItemOutcome::Release(ItemError::new("yield"))).await?);
    let mut c_one = db.begin().await?;
    assert!(mark_leased_partial_move(&mut c_one, &rl[0]).await?);
    c_one.commit().await?;
    assert!(finish_item(pool, &rl[2], &ItemOutcome::Done).await?);
    let mut c_done = db.begin().await?;
    assert!(!mark_leased_partial_move(&mut c_done, &rl[0]).await?);
    c_done.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn expired_canary_on_unreachable_worker_pauses_after_recovery_deadline() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));

    for kind in [Sbx, Fr] {
        let (w_dead, w_ok) = (node(pool).await?, node(pool).await?);
        let cid = seed_cmp(pool, (1, 2, 2, 2), kind, Canary).await?;
        let pair = sorted_sbx(pool, &[(w_dead, 1, Stopped), (w_ok, 1, Stopped)]).await?;
        let (sbx_a, sbx_b) = (pair[0], pair[1]);
        insert_pending(&db, cid, SubjectKind::Sandbox, &[sbx_a, sbx_b], 5).await?;

        // Lease A on w_dead, then w_dead disappears before any progress receipt is written.
        let leased = lease_selected_items(&db, cid, &[sbx_a], LEASE, 1).await?;
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].subject_id, sbx_a);
        if kind == Fr {
            assert!(mark_run_started(pool, &leased[0]).await?);
        }
        set_reach(pool, w_dead, false).await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items
             SET lease_expires_at = clock_timestamp() - interval '1 second'
             WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid)
        .bind(sbx_a)
        .execute(pool)
        .await?;

        // redrive_expired returns A to pending with started=TRUE and last_error='lease expired'.
        assert_eq!(redrive_expired(pool, cid, 5).await?.requeued, 1);
        assert!(started_flag(pool, cid, sbx_a).await?);

        // Repeated ticks with healthy B available must NOT lease B (single-subject guarantee).
        let mut cursor = None;
        for _ in 0..3 {
            let tick = lease_items_after(&db, cid, &mut cursor, LEASE, 3).await?;
            assert!(
                tick.is_empty(),
                "{kind:?}: healthy B must not be leased while pinned canary A is blocked"
            );
        }

        // Before recovery deadline, campaign remains in Canary.
        assert_eq!(
            pause_if_canary_blocked(&db, cid, std::time::Duration::from_secs(300)).await?,
            None
        );

        // If another valid started subject B is ready (e.g. Rolling->Canary resume), do NOT pause; B leases.
        set_mark(pool, (cid, sbx_b), (true, 1, Some("retry"))).await?;
        assert_eq!(
            pause_if_canary_blocked(&db, cid, std::time::Duration::ZERO).await?,
            None
        );
        let ready_peer = lease_items_after(&db, cid, &mut cursor, LEASE, 3).await?;
        assert_eq!(ready_peer.len(), 1);
        assert_eq!(ready_peer[0].subject_id, sbx_b);
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET phase = 'pending', started = FALSE, attempts = 0, last_error = NULL, lease_token = NULL, lease_expires_at = NULL
             WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(cid).bind(sbx_b).execute(pool).await?;

        // Once the blocked canary passes its recovery deadline with no ready started peer, campaign pauses.
        let mut backdate = pool.begin().await?;
        sqlx::query(sql!(
            "ALTER TABLE runtime_upgrade_items DISABLE TRIGGER runtime_upgrade_items_set_updated_at"
        ))
        .execute(&mut *backdate)
        .await?;
        sqlx::query(sql!("UPDATE runtime_upgrade_items SET updated_at = clock_timestamp() - interval '301 seconds' WHERE campaign_id = $1 AND subject_id = $2"))
            .bind(cid)
            .bind(sbx_a)
            .execute(&mut *backdate)
            .await?;
        sqlx::query(sql!(
            "ALTER TABLE runtime_upgrade_items ENABLE TRIGGER runtime_upgrade_items_set_updated_at"
        ))
        .execute(&mut *backdate)
        .await?;
        backdate.commit().await?;
        let blocked = pause_if_canary_blocked(&db, cid, std::time::Duration::from_secs(300))
            .await?
            .expect("blocked canary past recovery deadline must pause campaign");
        assert_eq!(blocked.subject_id, sbx_a);
        assert_eq!(blocked.node_id, w_dead);
        assert_eq!(
            blocked.last_error.as_deref(),
            Some("the lease expired before an outcome was recorded")
        );
        assert!(blocked.reason.contains("unready worker"));

        let phase: String = sqlx::query_scalar(sql!(
            "SELECT phase FROM runtime_upgrade_campaigns WHERE id = $1"
        ))
        .bind(cid)
        .fetch_one(pool)
        .await?;
        assert_eq!(phase, CampaignPhase::Paused.as_str());

        // Subsequent ticks lease nothing while paused.
        assert!(
            lease_items_after(&db, cid, &mut cursor, LEASE, 3)
                .await?
                .is_empty()
        );
    }
    Ok(())
}
