//! Postgres equivalence and parameterized table tests for [`crate::capture_order`],
//! [`crate::pinnable`], and [`crate::capture_eligibility`].

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_ready_worker_node, pg_test_db_with_max_connections,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

macro_rules! sb_pair {
    ($f:ident) => {
        (stringify!($f), inlined::$f("s"), super::$f("s"))
    };
}
macro_rules! sn_pair {
    ($f:ident) => {
        (stringify!($f), inlined::$f("s", "sn"), super::$f("s", "sn"))
    };
}
macro_rules! sb_c {
    ($f:ident, $w:literal) => {
        (stringify!($f), super::$f("s"), $w)
    };
}

mod inlined {
    use pplx_space_snapshot_model::ArtifactOrigin;

    use crate::{
        capture_rank, capture_rank_in_retry_window, capture_registered_at,
        restore_retry_source_capture_window, snapshot_is_current_local_artifact,
    };

    fn rk(sb: &str, sn: &str, retry: bool) -> String {
        if retry {
            capture_rank_in_retry_window(sb, sn)
        } else {
            capture_rank(sn)
        }
    }

    fn outranked(sb: &str, rank: &str, cond: &str) -> String {
        format!(
            "EXISTS (SELECT 1 FROM snapshots dom WHERE dom.sandbox_id = {sb}.id AND dom.type = 'full' AND dom.generation IS NOT NULL AND dom.generation > {rank} AND {cond})"
        )
    }

    fn newest(sb: &str, sn: &str, retry: bool, newer_cond: &str, dom_cond: &str) -> String {
        let (r_me, r_nw) = (rk(sb, sn, retry), rk(sb, "newer", retry));
        let (c_me, c_nw) = (capture_registered_at(sn), capture_registered_at("newer"));
        let o_me = outranked(sb, &r_me, dom_cond);
        let o_nw = outranked(sb, &r_nw, dom_cond);
        format!(
            "(NOT {o_me} AND NOT EXISTS (SELECT 1 FROM snapshots newer WHERE newer.sandbox_id = {sb}.id AND newer.type = 'full' AND {c_nw} > {c_me} AND {newer_cond} AND NOT {o_nw}))"
        )
    }

    fn not_failed_retry(sn: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        format!(
            "NOT ({sn}.local_artifact_id IS NOT NULL AND newer.state = 'failed' AND newer.local_artifact_id IS NOT DISTINCT FROM {sn}.local_artifact_id AND newer.artifact_kind IS NOT DISTINCT FROM {sn}.artifact_kind AND COALESCE(newer.artifact_origin, '{s}') = COALESCE({sn}.artifact_origin, '{s}'))"
        )
    }

    pub(super) fn full_snapshot_outranked_by_generation(sb: &str, sn: &str) -> String {
        outranked(sb, &capture_rank(sn), "TRUE")
    }
    pub(super) fn no_newer_full_capture(sb: &str, sn: &str) -> String {
        newest(sb, sn, false, "TRUE", "TRUE")
    }
    pub(super) fn no_newer_suspend_capture(sb: &str, sn: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        let c = format!("COALESCE(newer.artifact_origin, '{s}') = '{s}'");
        newest(sb, sn, false, &c, "TRUE")
    }
    pub(super) fn no_newer_full_capture_ignoring_failed_retry(sb: &str, sn: &str) -> String {
        newest(sb, sn, false, &not_failed_retry(sn), "TRUE")
    }
    pub(super) fn restore_retry_source_capture_is_current(sb: &str, sn: &str) -> String {
        let (wm, wd) = (
            restore_retry_source_capture_window(sb, sn),
            restore_retry_source_capture_window(sb, "dom"),
        );
        let wn = format!(
            "{} AND {}",
            restore_retry_source_capture_window(sb, "newer"),
            not_failed_retry(sn)
        );
        format!("({wm} AND {})", newest(sb, sn, true, &wn, &wd))
    }
    pub(super) fn restore_order_unordered(sb: &str) -> String {
        unordered_where(sb, &capture_rank("unordered"), "TRUE", "TRUE")
    }
    pub(super) fn restore_order_unordered_in_retry_window(sb: &str) -> String {
        let r = capture_rank_in_retry_window(sb, "unordered");
        let wu = restore_retry_source_capture_window(sb, "unordered");
        let we = restore_retry_source_capture_window(sb, "era");
        unordered_where(sb, &r, &wu, &we)
    }
    fn unordered_where(sb: &str, rank: &str, cond: &str, era_cond: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        format!(
            "(EXISTS (SELECT 1 FROM snapshots era WHERE era.sandbox_id = {sb}.id AND era.type = 'full' AND era.generation IS NOT NULL AND {era_cond}) AND EXISTS (SELECT 1 FROM snapshots unordered WHERE unordered.sandbox_id = {sb}.id AND unordered.type = 'full' AND unordered.generation IS NULL AND {rank} IS NULL AND COALESCE(unordered.artifact_origin, '{s}') = '{s}' AND {cond}))"
        )
    }
    pub(super) fn pinnable_suspend_capture(sb: &str, sn: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        let (rk, cp) = (capture_rank(sn), capture_registered_at(sn));
        let (dc, bc) = (capture_registered_at("dom"), capture_registered_at("dom_b"));
        let fol = format!(
            "CASE WHEN EXISTS (SELECT 1 FROM sandbox_k8s_executions dom_ex WHERE dom_ex.sandbox_id = {sb}.id AND dom_ex.generation = dom.generation) THEN NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions dom_ex WHERE dom_ex.sandbox_id = {sb}.id AND dom_ex.generation = dom.generation AND dom_ex.created_at <= {cp}) ELSE {dc} > {cp} AND NOT EXISTS (SELECT 1 FROM snapshots dom_b WHERE dom_b.sandbox_id = {sb}.id AND dom_b.type = 'full' AND dom_b.generation >= dom.generation AND {bc} <= {cp}) END"
        );
        let out = format!(
            "EXISTS (SELECT 1 FROM snapshots dom WHERE dom.sandbox_id = {sb}.id AND dom.type = 'full' AND dom.generation IS NOT NULL AND dom.state <> 'failed' AND (dom.generation > {rk} OR ({rk} IS NULL AND {fol})))"
        );
        let (lr, lc) = (capture_rank("later"), capture_registered_at("later"));
        format!(
            "({sn}.sandbox_id = {sb}.id AND {sn}.type = 'full' AND {sn}.state = 'ready' AND {sn}.local_artifact_id IS NOT NULL AND {sn}.artifact_kind = 'full' AND {sn}.artifact_origin = '{s}' AND EXISTS (SELECT 1 FROM snapshot_storage_locations p_ssl WHERE p_ssl.snapshot_id = {sn}.id AND p_ssl.orphaned_at IS NULL) AND NOT {out} AND NOT EXISTS (SELECT 1 FROM snapshots later WHERE later.sandbox_id = {sb}.id AND later.type = 'full' AND (later.artifact_origin IS NULL OR later.artifact_origin = '{s}') AND later.local_artifact_id IS DISTINCT FROM {sn}.local_artifact_id AND {lr} IS NOT DISTINCT FROM {rk} AND later.state <> 'failed' AND {lc} > {cp}))"
        )
    }
    fn released_unpinned_copy(sb: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        let nw = no_newer_suspend_capture(sb, "sn");
        let (cp, out) = (
            capture_registered_at("sn"),
            full_snapshot_outranked_by_generation(sb, "sn"),
        );
        format!(
            "((sn.artifact_origin IS NULL OR sn.artifact_origin = '{s}') AND (({sb}.evacuation_restore_target IS NOT NULL AND {nw}) OR ({sb}.evacuation_restore_target IS NULL AND {nw} AND NOT {out} AND ({sb}.placement_changed_at IS NULL OR {cp} >= {sb}.placement_changed_at))))"
        )
    }
    fn durable_where(sb: &str, unpinned: &str) -> String {
        let pinned = snapshot_is_current_local_artifact(sb, "sn");
        format!(
            "EXISTS (SELECT 1 FROM snapshots sn JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id WHERE sn.sandbox_id = {sb}.id AND sn.type = 'full' AND sn.state = 'ready' AND ssl.orphaned_at IS NULL AND ({pinned} OR ({sb}.current_local_artifact_id IS NULL AND {unpinned})))"
        )
    }
    pub(super) fn capture_durable_for_source_release(sb: &str) -> String {
        let u = restore_order_unordered(sb);
        let c = durable_where(sb, &released_unpinned_copy(sb));
        format!("(({sb}.current_local_artifact_id IS NOT NULL OR NOT {u}) AND {c})")
    }
    pub(super) fn snapshot_durable_copy_exists(sb: &str) -> String {
        let s = ArtifactOrigin::Suspend.as_str();
        let (u, nw) = (restore_order_unordered(sb), no_newer_full_capture(sb, "sn"));
        let cp = capture_registered_at("sn");
        let out = full_snapshot_outranked_by_generation(sb, "sn");
        let rel = released_unpinned_copy(sb);
        let pin = pinnable_suspend_capture(sb, "sn");
        let ord = format!(
            "(({sb}.evacuation_restore_target IS NOT NULL AND {nw}) OR ({sb}.evacuation_restore_target IS NULL AND ({sb}.placement_changed_at IS NULL OR {cp} >= {sb}.placement_changed_at) AND NOT {out}))"
        );
        let up = format!(
            "((sn.artifact_origin IS NULL OR sn.artifact_origin = '{s}') AND ({pin} OR (NOT {u} AND ({ord} OR {rel}))))"
        );
        durable_where(sb, &up)
    }
}

const SB_FROM: &str = "sandboxes s WHERE s.id = ANY($1)";
const SN_FROM: &str = "snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id WHERE s.id = ANY($1) AND sn.type = 'full'";

#[tokio::test(flavor = "current_thread")]
async fn capture_order_fragments_match_the_inlined_ones() -> TestResult {
    let db = pg_test_db_with_max_connections(6).await?;
    let (pool, (node_id, sb)) = (&db.pool, insert_histories(&db.pool).await?);
    let plain = super::suspend_restore_history("s");
    let retry = super::retry_restore_history("s");
    let sb_a = [sb_pair!(snapshot_durable_copy_exists)];
    let sb_b = [
        sb_pair!(capture_durable_for_source_release),
        sb_pair!(restore_order_unordered),
        sb_pair!(restore_order_unordered_in_retry_window),
        (
            "unordered suspend history",
            super::restore_order_unordered("s"),
            format!("EXISTS (SELECT 1 FROM ({plain}) h WHERE h.unordered)"),
        ),
        (
            "unordered retry history",
            super::restore_order_unordered_in_retry_window("s"),
            format!("EXISTS (SELECT 1 FROM ({retry}) h WHERE h.unordered)"),
        ),
    ];
    let sn_a = [
        sn_pair!(no_newer_full_capture),
        sn_pair!(no_newer_suspend_capture),
        sn_pair!(pinnable_suspend_capture),
        (
            "outranked backup",
            super::full_snapshot_outranked_by_generation("s", "sn"),
            format!("EXISTS (SELECT 1 FROM ({plain}) h WHERE h.id = sn.id AND h.outranked)"),
        ),
        (
            "newest suspend backup",
            format!(
                "(COALESCE(sn.artifact_origin, 'suspend') = 'suspend' AND {})",
                super::no_newer_suspend_capture("s", "sn")
            ),
            format!("EXISTS (SELECT 1 FROM ({plain}) h WHERE h.id = sn.id AND h.newest_suspend)"),
        ),
    ];
    let sn_b = [
        sn_pair!(no_newer_full_capture_ignoring_failed_retry),
        sn_pair!(full_snapshot_outranked_by_generation),
        sn_pair!(restore_retry_source_capture_is_current),
        (
            "newest retry backup",
            super::restore_retry_source_capture_is_current("s", "sn"),
            format!("EXISTS (SELECT 1 FROM ({retry}) h WHERE h.id = sn.id AND h.newest_suspend)"),
        ),
    ];
    let (sb_f, sn_f) = (
        format!("s.id FROM {SB_FROM}"),
        format!("sn.id FROM {SN_FROM}"),
    );
    tokio::try_join!(
        assert_pairs(pool, &sb_f, &sb_a, &sb),
        assert_pairs(pool, &sb_f, &sb_b, &sb),
        assert_pairs(pool, &sn_f, &sn_a, &sb),
        assert_pairs(pool, &sn_f, &sn_b, &sb),
        assert_drain_and_ranks(pool, node_id, &sb),
    )?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn capture_order_new_predicates_decide_representative_histories() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let (pool, sb) = (&db.pool, insert_decision_cases(&db.pool).await?);
    let fin = super::started_suspend_finalize_eligibility("s");
    let st = super::started_suspend_capture_revert_eligibility("s");
    let mp = super::missing_suspending_pod_capture_revert_eligibility("s");
    let orp = super::orphan_recovery_capture_revert_eligibility("s");
    let fr = super::failed_repair_capture_revert_eligibility("s");
    let rpr = super::restore_retry_pinnable_revert_snapshot_exists("s");
    let rsr = super::restore_retry_suspended_revert_capture_exists("s");
    let rpp = super::restore_pinnable_pre_claim_capture_exists("s");
    let csc = super::current_suspend_capture_is_restore_source("s");
    let fwa = super::restore_revert_forfeits_window_agreed("s", false);
    let fwr = super::restore_revert_forfeits_window_agreed("s", true);
    let sb_cs: &[(&str, String, &str)] = &[
        sb_c!(pre_claim_restore_order_unordered, "0001100001110000"),
        sb_c!(restore_retry_source_capture_exists, "0100110110000000"),
        ("ret_pin_pre", rpp, "0001000001110000"),
        sb_c!(restoring_row_accepts_operator_pin, "0001000000000000"),
        ("ret_pin_rev", rpr, "0001000001000000"),
        ("ret_sus_rev", rsr, "0100010100000000"),
        sb_c!(restore_revert_forfeits_source_window, "0000100010110000"),
        ("fwa", fwa, "1111100011110001"),
        ("fwr", fwr, "1111100011110001"),
        ("cur_sus_src", csc, "1110011100111111"),
        sb_c!(pinned_capture_is_restore_source, "1011111111111111"),
        sb_c!(fresh_ready_capture_exists, "1100011100111110"),
        sb_c!(latest_full_capture_ready, "1110011100111111"),
        sb_c!(newest_full_capture_unambiguous, "1100011100111110"),
        sb_c!(newest_suspend_capture_activity_current, "0100011000111010"),
        sb_c!(newest_suspend_capture_current, "0100001000111010"),
        sb_c!(exact_marker_capture_backup_current, "0000010000001000"),
        ("fin_eligible", fin.eligible, "0100001010111010"),
        ("fin_clear", fin.clear_marker, "0100010100000000"),
        ("started_revert", st.eligible, "0100001000111010"),
        ("started_clear", st.clear_marker, "0100010100000000"),
        ("missing_pod", mp.eligible, "1100001000111110"),
        ("missing_clear", mp.clear_marker, "0100010100000000"),
        ("orphan_revert", orp.eligible, "0100011000111010"),
        ("failed_repair", fr.eligible, "0100011000111010"),
    ];
    let sb_t = format!("s.network_policy_generation) FROM {SB_FROM}");
    assert_bits(pool, &sb_t, sb_cs, &sb).await?;
    let nh =
        super::node_held_capture_is_latest("s", "sn", "sn.local_artifact_id", "s.active_node_id");
    let pq = super::pre_quarantine_suspend_capture_current("s", "sn", "NOW()");
    let qr = super::quarantine_recovery_suspend_capture_current("s", "sn");
    let ss = super::suspend_snapshot_is_current_capture("s", "sn");
    let pp = super::pinnable_pre_claim_suspend_capture("s", "sn");
    let ps = super::pinnable_suspend_capture("s", "sn");
    let sl = super::snapshot_is_live_capture_restore_source("s", "sn");
    let sn_cs: &[BitCase<'_>] = &[
        ("sus", ss, "0000010000000000000000000000000000010000110"),
        ("nhd", nh, "0100010000000001011010000010000100011010110"),
        ("pin_sus", ps, "0100011111000101011111100010000100011010110"),
        ("pin_pre", pp, "0000100011110100010101100100001000000000000"),
        ("lvs", sl, "0100100111111101111111110011100110111010110"),
        ("qrc", qr, "0000010001000101000010000010000100010000100"),
        ("pqr", pq, "0000010000000101000000000010000100010000100"),
    ];
    assert_bits(pool, &format!("sn.size_bytes) FROM {SN_FROM}"), sn_cs, &sb).await
}

type BitCase<'a> = (&'a str, String, &'a str);
type PairCase<'a> = (&'a str, String, String);

async fn assert_bits(p: &PgPool, tail: &str, cs: &[BitCase<'_>], sb: &[Uuid]) -> TestResult {
    for (name, expr, want) in cs {
        let q = format!(
            "SELECT STRING_AGG(CASE WHEN COALESCE({expr}, FALSE) THEN '1' ELSE '0' END, '' ORDER BY {tail}"
        );
        let got: String = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(q.as_str())))
            .bind(sb)
            .fetch_one(p)
            .await?;
        assert_eq!(got, *want, "{name}");
    }
    Ok(())
}

async fn assert_pairs(p: &PgPool, f: &str, ps: &[PairCase<'_>], sb: &[Uuid]) -> TestResult {
    let (id, rest) = f.split_once(' ').expect("id and FROM");
    for (name, o, n) in ps {
        let q = format!("SELECT {id}, {o} AS old, {n} AS new {rest}");
        let r: Vec<(Uuid, Option<bool>, Option<bool>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(sql!(q.as_str())))
                .bind(sb)
                .fetch_all(p)
                .await?;
        assert!(r.iter().all(|(_, o, n)| o == n), "{name} mismatch");
        assert!(
            r.iter().any(|(_, o, _)| o == &Some(true))
                && r.iter().any(|(_, o, _)| o == &Some(false))
        );
    }
    Ok(())
}

async fn assert_drain_and_ranks(p: &PgPool, nid: NodeId, sb: &[Uuid]) -> TestResult {
    let go = super::drain_gate_blocks_capture_source_release("s", "$2");
    let gn = super::drain_gate_capture_blockers_for_node("$2");
    let uo = super::restore_order_unordered("s");
    let cur = super::current_suspend_capture_is_restore_source("s");
    let pin = super::pinned_capture_is_restore_source("s");
    let gq = format!(
        "SELECT COALESCE({go}, FALSE), (s.id IN ({gn})), \
         NOT ({uo} AND ((s.current_local_artifact_id IS NULL AND {cur}) OR (s.current_local_artifact_id IS NOT NULL AND {pin}))) \
         FROM {SB_FROM}"
    );
    let gr: Vec<(bool, bool, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(sql!(gq.as_str())))
        .bind(sb)
        .bind(nid)
        .fetch_all(p)
        .await?;
    assert!(
        gr.iter().all(|(o, n, u)| o == n && *u)
            && gr.iter().any(|x| x.0)
            && gr.iter().any(|x| !x.0)
    );
    let ord = crate::capture_order::with_capture_order("s", crate::capture_order::Ranks::WithRetry);
    let win = super::restore_retry_source_capture_window("s", "rank_later");
    let c_reg = super::capture_registered_at("sn");
    let c_rk = super::capture_rank("sn");
    let c_rr = super::capture_rank_in_retry_window("s", "sn");
    let c_rw = crate::capture_order::capture_rank_where("sn", &win, None);
    let plain = super::suspend_restore_history("s");
    let retry = super::retry_restore_history("s");
    let in_window = super::restore_retry_source_capture_window("s", "sn");
    let q = format!(
        "SELECT COUNT(*) > 0, BOOL_AND(({c_reg}, {c_rk}, {c_rr}) IS NOT DISTINCT FROM (ordered.registered_at, ordered.rank, ordered.retry_rank)), \
         BOOL_OR({c_rk} IS NULL) AND BOOL_OR({c_rk} = 0) AND BOOL_OR(sn.generation IS NULL AND {c_rk} > 0), \
         BOOL_OR({c_reg} <> sn.timestamp) AND BOOL_OR({c_rk} IS DISTINCT FROM {c_rr}) AND BOOL_OR({c_rw} IS DISTINCT FROM ordered.retry_rank),
         BOOL_AND((p.registered_at, p.rank, r.registered_at, r.full_rank, r.rank, r.in_window)
                  IS NOT DISTINCT FROM (ordered.registered_at, ordered.rank, ordered.registered_at,
                                        ordered.rank, ordered.retry_rank, {in_window}))
         FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id
         CROSS JOIN LATERAL ({ord} SELECT * FROM capture_order me WHERE me.id = sn.id) ordered
         LEFT JOIN LATERAL ({plain}) p ON p.id = sn.id
         LEFT JOIN LATERAL ({retry}) r ON r.id = sn.id
         WHERE s.id = ANY($1) AND sn.type = 'full'"
    );
    let ok: (bool, bool, bool, bool, bool) = sqlx::query_as(sqlx::AssertSqlSafe(sql!(q.as_str())))
        .bind(sb)
        .fetch_one(p)
        .await?;
    assert_eq!(ok, (true, true, true, true, true));
    Ok(())
}

async fn insert_decision_cases(pool: &PgPool) -> TestResult<Vec<Uuid>> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    Ok(sqlx::query_scalar(sql!(
        "WITH arts(arr) AS (SELECT ARRAY['00000000-0000-7000-8000-000000000001'::UUID, '00000000-0000-7000-8000-000000000002', '00000000-0000-7000-8000-000000000003', '00000000-0000-7000-8000-000000000004']), \
         sb_spec(k, id, lc, on_node, pm, lcm, cmdm, pin_a1) AS (VALUES \
           (1::BIGINT, space_uuid_v7(), 'started', TRUE, -20, -15, -15::INT, FALSE), (2, space_uuid_v7(), 'started', TRUE, -20, -15, -14, TRUE), (3, space_uuid_v7(), 'suspended', TRUE, -8, -15, -9, FALSE), \
           (4, space_uuid_v7(), 'restoring', FALSE, -20, -10, NULL, FALSE), (5, space_uuid_v7(), 'restoring', TRUE, -15, -10, NULL, FALSE), (6, space_uuid_v7(), 'restoring', FALSE, -20, -10, NULL, TRUE), \
           (7, space_uuid_v7(), 'suspended', TRUE, -30, -25, NULL, FALSE), (8, space_uuid_v7(), 'started', TRUE, -30, -15, -12, TRUE), (9, space_uuid_v7(), 'started', TRUE, -30, -15, NULL, FALSE), (10, space_uuid_v7(), 'suspended', TRUE, -30, -5, NULL, FALSE), \
           (11, space_uuid_v7(), 'suspended', TRUE, -30, -20, NULL, FALSE), (12, space_uuid_v7(), 'suspended', TRUE, -30, -20, NULL, FALSE), (13, space_uuid_v7(), 'started', TRUE, -30, -15, -12, TRUE), \
           (14, space_uuid_v7(), 'started', TRUE, -30, -15, -14, FALSE), (15, space_uuid_v7(), 'started', TRUE, -30, -15, -14, FALSE), (16, space_uuid_v7(), 'suspended', TRUE, -8, -15, -9, FALSE)), \
         ins_sb AS (INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by, active_node_id, target_node_id, placement_changed_at, lifecycle_changed_at, last_command_at, current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin, network_policy_generation) \
           SELECT s.id, $2, $3, s.lc, 'unplaced', 'k8s', CASE WHEN s.on_node THEN $1::UUID END, $1::UUID, NOW() + s.pm * INTERVAL '1 minute', NOW() + s.lcm * INTERVAL '1 minute', CASE WHEN s.cmdm IS NOT NULL THEN NOW() + s.cmdm * INTERVAL '1 minute' END, CASE WHEN s.pin_a1 THEN arts.arr[1] END, CASE WHEN s.pin_a1 THEN 'full' END, CASE WHEN s.pin_a1 THEN 'suspend' END, s.k FROM sb_spec s CROSS JOIN arts RETURNING id), \
         sn_spec(slot, k, sid, st, m, g, art_ix, orig, has_loc) AS (VALUES \
           (1::BIGINT, 1::BIGINT, space_uuid_v7(), 'ready', -12, 2::BIGINT, 1::INT, 'suspend', TRUE), (2, 1, space_uuid_v7(), 'ready', -10, 2, 2, 'suspend', TRUE), (3, 1, space_uuid_v7(), 'ready', -5, NULL::BIGINT, 3, 'snapshot', TRUE), \
           (4, 1, space_uuid_v7(), 'ready', -4, 1, 4, 'suspend', TRUE), (5, 2, space_uuid_v7(), 'ready', -25, 1, 1, 'suspend', TRUE), (6, 2, space_uuid_v7(), 'ready', -10, 2, 2, 'suspend', TRUE), \
           (7, 3, space_uuid_v7(), 'ready', -10, 2, 1, 'suspend', TRUE), (8, 3, space_uuid_v7(), 'ready', -10, 2, 2, 'suspend', TRUE), (9, 4, space_uuid_v7(), 'ready', -18, 1, 1, 'suspend', TRUE), \
           (10, 4, space_uuid_v7(), 'ready', -14, NULL, 2, 'suspend', TRUE), (11, 5, space_uuid_v7(), 'ready', -18, NULL, 1, 'suspend', TRUE), (12, 5, space_uuid_v7(), 'ready', -12, 2, 2, 'suspend', TRUE), \
           (13, 5, space_uuid_v7(), 'creating', -5, 3, 3, 'suspend', FALSE), (14, 6, space_uuid_v7(), 'ready', -15, 1, 1, 'suspend', TRUE), (15, 7, space_uuid_v7(), 'ready', -20, NULL, 1, 'suspend', TRUE), \
           (16, 7, space_uuid_v7(), 'ready', -15, 2, 2, 'suspend', TRUE), (17, 7, space_uuid_v7(), 'failed', -10, 1, 3, 'suspend', FALSE), (18, 8, space_uuid_v7(), 'ready', -20, 1, 1, 'suspend', TRUE), \
           (19, 8, space_uuid_v7(), 'ready', -5, 1, 1, 'suspend', TRUE), (20, 9, space_uuid_v7(), 'ready', -18, 1, 1, 'suspend', TRUE), (21, 9, space_uuid_v7(), 'ready', -10, NULL, 2, 'suspend', TRUE), \
           (22, 10, space_uuid_v7(), 'ready', -20, 1, 1, 'suspend', TRUE), (23, 10, space_uuid_v7(), 'ready', -15, NULL, 2, 'suspend', TRUE), (24, 10, space_uuid_v7(), 'failed', -10, 3, 3, 'suspend', FALSE), \
           (25, 11, space_uuid_v7(), 'failed', -28, 1, 1, 'suspend', FALSE), (26, 11, space_uuid_v7(), 'ready', -24, NULL, 2, 'suspend', TRUE), (27, 11, space_uuid_v7(), 'ready', -18, 3, 3, 'suspend', TRUE), \
           (28, 11, space_uuid_v7(), 'failed', -14, 2, 4, 'suspend', FALSE), (29, 11, space_uuid_v7(), 'ready', -12, NULL, 4, 'suspend', TRUE), \
           (30, 12, space_uuid_v7(), 'failed', -28, 1, 1, 'suspend', FALSE), (31, 12, space_uuid_v7(), 'ready', -24, NULL, 2, 'suspend', TRUE), (32, 12, space_uuid_v7(), 'ready', -18, 3, 3, 'suspend', TRUE), \
           (33, 12, space_uuid_v7(), 'failed', -14, 2, 4, 'suspend', FALSE), (34, 12, space_uuid_v7(), 'ready', -12, NULL, 4, 'suspend', TRUE), (35, 12, space_uuid_v7(), 'ready', -11, NULL, 4, 'suspend', TRUE), \
           (36, 13, space_uuid_v7(), 'ready', -10, 1, 1, 'suspend', TRUE), (37, 14, space_uuid_v7(), 'ready', -12, 1, 1, 'suspend', TRUE), (38, 14, space_uuid_v7(), 'ready', -10, NULL, 2, 'snapshot', TRUE), \
           (39, 14, space_uuid_v7(), 'ready', -5, 1, 1, 'suspend', TRUE), (40, 15, space_uuid_v7(), 'ready', -12, NULL, 2, 'snapshot', TRUE), (41, 15, space_uuid_v7(), 'ready', -10, 1, 1, 'suspend', TRUE), \
           (42, 16, space_uuid_v7(), 'ready', -10, 2, 1, 'suspend', TRUE), (43, 16, space_uuid_v7(), 'ready', -10, 2, NULL::INT, 'fork', TRUE)), \
         ins_sn AS (INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, generation, local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, source_node_id, size_bytes) \
           SELECT sn.sid, sb.id, 'full', sn.st, NOW() + sn.m * INTERVAL '1 minute', sn.g, arts.arr[sn.art_ix], CASE WHEN sn.orig IS NOT NULL THEN 'full' END, sn.orig, CASE WHEN sn.orig = 'snapshot' THEN 'named' END, $1::UUID, sn.slot FROM sn_spec sn JOIN sb_spec sb ON sb.k = sn.k CROSS JOIN arts), \
         ins_loc AS (INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string) SELECT space_uuid_v7(), sid, 's3://space-test/durable' FROM sn_spec WHERE has_loc), \
         ins_ex AS (INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, pod_ip, created_at) \
           SELECT sb.id, ex.g, 'decision-' || space_uuid_v7(), 'default', ex.act, ex.ip, NOW() + ex.cm * INTERVAL '1 minute' FROM sb_spec sb JOIN (VALUES (1::BIGINT, 2::BIGINT, TRUE, NULL::INET, -16), (2, 2, TRUE, NULL::INET, -16), (3, 2, TRUE, NULL::INET, -16), (4, 1, FALSE, NULL::INET, -25), (5, 2, TRUE, '10.0.0.2'::INET, -25), (7, 2, FALSE, NULL::INET, -25), (8, 1, TRUE, NULL::INET, -15), (9, 1, TRUE, NULL::INET, -25), (10, 1, FALSE, NULL::INET, -25), (10, 3, FALSE, NULL::INET, -12), (11, 1, FALSE, NULL::INET, -30), (11, 2, FALSE, NULL::INET, -22), (11, 3, FALSE, NULL::INET, -26), (12, 1, FALSE, NULL::INET, -30), (12, 2, FALSE, NULL::INET, -22), (12, 3, FALSE, NULL::INET, -26), (13, 1, TRUE, NULL::INET, -16), (14, 1, TRUE, NULL::INET, -16), (15, 1, TRUE, NULL::INET, -16), (16, 2, TRUE, NULL::INET, -16)) AS ex(k, g, act, ip, cm) ON ex.k = sb.k) \
         SELECT id FROM ins_sb"
    ))
    .bind(node_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .fetch_all(pool)
    .await?)
}

async fn insert_histories(pool: &PgPool) -> TestResult<(NodeId, Vec<Uuid>)> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    let sandboxes: Vec<Uuid> = sqlx::query_scalar(sql!(
        "WITH gen_sb AS (SELECT i, space_uuid_v7() AS id, space_uuid_v7() AS a1, space_uuid_v7() AS a2, space_uuid_v7() AS a3, \
           CASE WHEN (hashint8extended(i, 10) & 3) = 0 THEN 1 + (hashint8extended(i, 11) & 3) END AS active_gen, space_uuid_v7() AS extra_pin, (hashint8extended(i, 13) & 1048575) % 100 AS pin_roll FROM generate_series(1::BIGINT, 400::BIGINT) AS i), \
         sb_rows AS (SELECT i, id, a1, a2, a3, active_gen, \
           CASE WHEN i > 0 AND (hashint8extended(i, 1) & 1048575) % 3 = 0 THEN 'restoring' ELSE 'suspended' END AS lc, \
           CASE WHEN i > 0 AND (hashint8extended(i, 2) & 1048575) % 100 < 40 THEN 'started' END AS evac, \
           CASE WHEN i <= 0 THEN 2 WHEN (hashint8extended(i, 3) & 1048575) % 100 < 60 THEN ((hashint8extended(i, 4) & 1048575) % 12)::INT END AS pm, \
           CASE WHEN i <= 0 THEN 3 ELSE ((hashint8extended(i, 5) & 1048575) % 13)::INT END AS cm, \
           CASE WHEN i <= 0 OR pin_roll >= 45 THEN NULL WHEN pin_roll < 13 THEN a1 WHEN pin_roll < 26 THEN a2 WHEN pin_roll < 38 THEN a3 ELSE extra_pin END AS pin, \
           CASE WHEN i > 0 AND pin_roll < 45 THEN CASE WHEN (hashint8extended(i, 6) & 1048575) % 100 < 85 THEN 'full' ELSE 'disk' END END AS pk, \
           CASE WHEN i <= 0 OR (hashint8extended(i, 7) & 1) = 0 THEN $1::UUID END AS nid \
           FROM (SELECT k::BIGINT AS i, space_uuid_v7() AS id, space_uuid_v7() AS a1, space_uuid_v7() AS a2, space_uuid_v7() AS a3, CASE WHEN k = -1 THEN 2::BIGINT END AS active_gen, space_uuid_v7() AS extra_pin, 99::BIGINT AS pin_roll FROM (VALUES (-1), (0)) AS seeds(k) UNION ALL SELECT * FROM gen_sb) raw), \
         ins_sb AS (INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by, active_node_id, target_node_id, evacuation_restore_target, placement_changed_at, lifecycle_changed_at, current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin, network_policy_generation) \
           SELECT id, $2, $3, lc, 'unplaced', 'k8s', nid, nid, evac, TIMESTAMPTZ '2026-01-01 00:00:00+00' + pm * INTERVAL '1 minute', TIMESTAMPTZ '2026-01-01 00:00:00+00' + cm * INTERVAL '1 minute', pin, pk, CASE WHEN pin IS NOT NULL THEN 'suspend' END, 1 FROM sb_rows RETURNING id), \
         sn_rows AS (SELECT space_uuid_v7() AS sid, r.id AS sb, CASE WHEN (hashint8extended(r.i * 10 + k, 20) & 1048575) % 10 = 0 THEN 'disk' ELSE 'full' END AS ty, \
           (ARRAY['creating', 'ready', 'ready', 'failed', 'deleting'])[1 + ((hashint8extended(r.i * 10 + k, 21) & 1048575) % 5)] AS st, ((hashint8extended(r.i * 10 + k, 22) & 1048575) % 12)::INT AS m, \
           CASE WHEN (hashint8extended(r.i * 10 + k, 23) & 1048575) % 100 >= 45 THEN 1 + (hashint8extended(r.i * 10 + k, 24) & 3) END AS g, \
           CASE WHEN (hashint8extended(r.i * 10 + k, 25) & 1048575) % 100 >= 29 THEN (ARRAY[r.a1, r.a2, r.a3])[1 + ((hashint8extended(r.i * 10 + k, 26) & 1048575) % 3)] END AS art, \
           CASE WHEN (hashint8extended(r.i * 10 + k, 25) & 1048575) % 100 < 25 THEN NULL WHEN (hashint8extended(r.i * 10 + k, 25) & 1048575) % 100 < 29 THEN 'full' WHEN (hashint8extended(r.i * 10 + k, 27) & 1048575) % 100 < 85 THEN 'full' ELSE 'disk' END AS kd, \
           CASE WHEN (hashint8extended(r.i * 10 + k, 25) & 1048575) % 100 < 25 THEN NULL WHEN (hashint8extended(r.i * 10 + k, 25) & 1048575) % 100 < 29 THEN 'fork' ELSE (ARRAY['suspend', 'suspend', 'suspend', 'snapshot', 'stop'])[1 + ((hashint8extended(r.i * 10 + k, 28) & 1048575) % 5)] END AS orig, \
           CASE WHEN (hashint8extended(r.i * 10 + k, 29) & 1) = 0 THEN $1::UUID END AS src, (hashint8extended(r.i * 10 + k, 30) & 1048575) % 100 < 75 AS has_loc, (hashint8extended(r.i * 10 + k, 31) & 1048575) % 100 < 15 AS orph \
           FROM sb_rows r CROSS JOIN LATERAL generate_series(1::BIGINT, (hashint8extended(r.i, 19) & 1048575) % 5) AS k WHERE r.i > 0 \
           UNION ALL SELECT space_uuid_v7(), r.id, 'full', f.st, f.m, f.g, space_uuid_v7(), 'full', 'suspend', $1::UUID, f.loc, FALSE FROM sb_rows r CROSS JOIN (VALUES (-1, 'ready', 4, 2::BIGINT, TRUE), (0, 'ready', 4, 2::BIGINT, TRUE), (0, 'failed', 6, 3::BIGINT, FALSE)) AS f(si, st, m, g, loc) WHERE r.i = f.si), \
         ins_sn AS (INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, generation, local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, source_node_id) \
           SELECT sid, sb, ty, st, TIMESTAMPTZ '2026-01-01 00:00:00+00' + m * INTERVAL '1 minute', g, art, kd, orig, CASE WHEN orig = 'snapshot' THEN 'named' END, src FROM sn_rows RETURNING id), \
         ins_loc AS (INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, orphaned_at) SELECT space_uuid_v7(), sid, 's3://space-test/durable', CASE WHEN orph THEN NOW() END FROM sn_rows WHERE has_loc), \
         ins_ex AS (INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, created_at) \
           SELECT r.id, g, 'equivalence-' || space_uuid_v7(), 'default', r.active_gen IS NOT DISTINCT FROM g AND r.active_gen IS NOT NULL, \
                  TIMESTAMPTZ '2026-01-01 00:00:00+00' + (CASE WHEN r.i <= 0 THEN (CASE WHEN g = 2 THEN 3 ELSE 5 END) ELSE ((hashint8extended(r.i * 10 + g, 40) & 1048575) % 12)::INT END) * INTERVAL '1 minute' \
             FROM sb_rows r CROSS JOIN generate_series(1::BIGINT, 4::BIGINT) AS g WHERE (r.i = -1 AND g = 2) OR (r.i = 0 AND g IN (2, 3)) OR (r.i > 0 AND (r.active_gen = g OR (hashint8extended(r.i * 10 + g, 41) & 1048575) % 100 < 40))) \
         SELECT id FROM ins_sb"
    ))
    .bind(node_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .fetch_all(pool)
    .await?;
    Ok((node_id, sandboxes))
}
