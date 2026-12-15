use crate::items::{
    STARTED_HOLD_PREFIX, TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX, TARGET_START_SETTLED_PREFIX,
    TARGET_STARTING_PREFIX, UNSTARTED_PREFIX,
};

use super::*;

const LEASE_EXPIRED_MSG: &str = "the lease expired before an outcome was recorded";

async fn seed(db: &TestDb, kind: CampaignKind) -> TestResult<(Db, CampaignId, Uuid, LeasedItem)> {
    let pg = Db::from(db.pool.clone());
    let (lc, n) = match kind {
        CampaignKind::SandboxForceRestarts => {
            (SandboxLifecycle::Started, Some(node(&db.pool).await?))
        }
        _ => (SandboxLifecycle::Suspended, None),
    };
    let c = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let s = insert_sandbox(&db.pool, SubstrateKind::Kubernetes, lc, n).await?;
    insert_pending(&pg, c, SubjectKind::Sandbox, &[s], MAX_ATTEMPTS).await?;
    let item = lease_items(&pg, c, LEASE, SCAN).await?.pop().unwrap();
    Ok((pg, c, s, item))
}

async fn item_state(
    pool: &PgPool,
    c: CampaignId,
    s: Uuid,
) -> TestResult<(String, bool, Option<String>, i64)> {
    let row: (String, bool, Option<String>, i64) = sqlx::query_as(
        "SELECT phase, started, last_error, attempts FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2",
    )
    .bind(c)
    .bind(s)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

async fn expire_lease(pool: &PgPool, c: CampaignId, s: Uuid) -> TestResult {
    sqlx::query(
        "UPDATE runtime_upgrade_items SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE campaign_id = $1 AND subject_id = $2",
    )
    .bind(c)
    .bind(s)
    .execute(pool)
    .await?;
    Ok(())
}

use FrStep::*;

#[derive(Clone, Copy)]
enum FrStep {
    MarkRunStarted,
    MarkStarting,
    ClearStarting,
    MarkStarted,
    MarkFailedCleanupPending(&'static str),
    MarkFailed(&'static str),
}

async fn apply_step(
    pool: &PgPool,
    pg: &Db,
    item: &LeasedItem,
    step: FrStep,
    name: &str,
) -> TestResult {
    match step {
        MarkRunStarted => assert!(mark_run_started(pg, item).await?, "{name}"),
        MarkStarting => {
            let mut tx = pool.begin().await?;
            assert!(
                mark_leased_starting_on_target(&mut *tx, item).await?,
                "{name}"
            );
            tx.commit().await?;
        }
        ClearStarting => {
            assert!(clear_leased_starting_on_target(pg, item).await?, "{name}")
        }
        MarkStarted => assert!(mark_leased_started_on_target(pg, item).await?, "{name}"),
        MarkFailedCleanupPending(m) => {
            assert!(
                mark_leased_target_start_failed_cleanup_pending(pg, item, m).await?,
                "{name}"
            )
        }
        MarkFailed(m) => {
            assert!(
                mark_leased_target_start_failed(pg, item, m).await?,
                "{name}"
            )
        }
    }
    Ok(())
}

#[tokio::test]
async fn force_restart_claim_verbs_and_continuing_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pg, c, s, item) = seed(&db, CampaignKind::SandboxForceRestarts).await?;

    // Unstarted item rejects mark_leased_starting_on_target until mark_run_started runs.
    assert_eq!(starting_on_target(&pg, &item).await?, Some(false));
    assert_eq!(started_on_target(&pg, &item).await?, Some(false));
    assert_eq!(continuing_run(&pg, &item).await?, Some(false));
    let mut tx = db.pool.begin().await?;
    assert!(!mark_leased_starting_on_target(&mut *tx, &item).await?);
    tx.commit().await?;

    assert!(mark_run_started(&pg, &item).await?);
    assert_eq!(continuing_run(&pg, &item).await?, Some(true));
    let mut tx = db.pool.begin().await?;
    assert!(mark_leased_starting_on_target(&mut *tx, &item).await?);
    tx.commit().await?;
    assert_eq!(starting_on_target(&pg, &item).await?, Some(true));
    assert_eq!(continuing_run(&pg, &item).await?, Some(true));
    assert!(clear_leased_starting_on_target(&pg, &item).await?);
    assert_eq!(starting_on_target(&pg, &item).await?, Some(false));

    // Stale lease token is rejected without mutating state.
    let mut wrong = item.clone();
    wrong.lease_token = Uuid::now_v7();
    let mut tx = db.pool.begin().await?;
    assert!(!mark_leased_starting_on_target(&mut *tx, &wrong).await?);
    tx.commit().await?;
    assert!(!mark_leased_started_on_target(&pg, &wrong).await?);
    assert_eq!(starting_on_target(&pg, &wrong).await?, None);

    // Non-leased starting/clear + mark_leased_started_on_target.
    let mut tx = db.pool.begin().await?;
    assert!(mark_starting_on_target(&mut *tx, c, SubjectKind::Sandbox, s).await?);
    assert!(clear_starting_on_target(&mut *tx, c, SubjectKind::Sandbox, s).await?);
    tx.commit().await?;
    assert!(mark_leased_started_on_target(&pg, &item).await?);
    assert_eq!(started_on_target(&pg, &item).await?, Some(true));
    assert_eq!(continuing_run(&pg, &item).await?, Some(true));

    // Failed cleanup pending -> mark_leased_target_start_failed.
    let (_, c2, s2, item2) = seed(&db, CampaignKind::SandboxForceRestarts).await?;
    assert!(mark_run_started(&pg, &item2).await?);
    assert!(mark_leased_target_start_failed_cleanup_pending(&pg, &item2, "stop failed").await?);
    assert_eq!(
        pending_target_start_failure(&pg, &item2).await?,
        Some(Some("stop failed".to_string()))
    );
    assert_eq!(continuing_run(&pg, &item2).await?, Some(true));
    assert!(mark_leased_target_start_failed(&pg, &item2, "cleanup done").await?);
    assert_eq!(
        pending_target_start_failure(&pg, &item2).await?,
        Some(Some("cleanup done".to_string()))
    );
    let (_, _, err, _) = item_state(&db.pool, c2, s2).await?;
    assert!(err.is_some());

    // Non-leased mark_started_on_target settles receipt.
    let (_, c3, s3, item3) = seed(&db, CampaignKind::SandboxForceRestarts).await?;
    assert!(mark_run_started(&pg, &item3).await?);
    let mut tx = db.pool.begin().await?;
    assert!(mark_started_on_target(&mut *tx, c3, SubjectKind::Sandbox, s3).await?);
    tx.commit().await?;
    assert_eq!(started_on_target(&pg, &item3).await?, Some(true));
    Ok(())
}

#[tokio::test]
async fn force_restart_finish_transitions_matrix() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    use ItemOutcome::*;
    let e = ItemError::new;
    let u = |s: &str| format!("{UNSTARTED_PREFIX}{s}");
    let h = |s: &str| format!("{STARTED_HOLD_PREFIX}{s}");
    let st = |s: &str| format!("{TARGET_STARTING_PREFIX}{s}");
    let rc = |s: &str| format!("{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}{s}");

    type FinishCase<'a> = (
        &'a str,
        &'a [FrStep],
        ItemOutcome,
        &'a str,
        bool,
        Option<String>,
        i64,
    );
    let cases: Vec<FinishCase<'_>> = vec![
        (
            "unstarted_retry",
            &[],
            Retry(e("busy")),
            "pending",
            false,
            Some(u("busy")),
            1,
        ),
        (
            "unstarted_release",
            &[],
            Release(e("hold")),
            "pending",
            false,
            Some(u("hold")),
            0,
        ),
        (
            "unstarted_failed",
            &[],
            Failed(e("bad")),
            "failed",
            false,
            Some(u("bad")),
            1,
        ),
        (
            "unstarted_skipped",
            &[],
            Skipped(e("gone")),
            "skipped",
            false,
            Some("gone".to_string()),
            1,
        ),
        (
            "unstarted_forged_prefix_sanitized",
            &[],
            Retry(e(crate::items::TARGET_START_SETTLED)),
            "pending",
            false,
            Some(u("retry")),
            1,
        ),
        (
            "started_retry",
            &[MarkRunStarted],
            Retry(e("rpc")),
            "pending",
            true,
            Some("rpc".to_string()),
            1,
        ),
        (
            "started_failed_keeps_hold_prefix",
            &[MarkRunStarted],
            Failed(e("boom")),
            "failed",
            true,
            Some(h("boom")),
            1,
        ),
        (
            "starting_retry",
            &[MarkRunStarted, MarkStarting],
            Retry(e("wait")),
            "pending",
            true,
            Some(st("wait")),
            1,
        ),
        (
            "starting_failed_holds_pending",
            &[MarkRunStarted, MarkStarting],
            Failed(e("stuck")),
            "pending",
            true,
            Some(st("stuck")),
            1,
        ),
        (
            "starting_cleared_then_failed",
            &[MarkRunStarted, MarkStarting, ClearStarting],
            Failed(e("real fail")),
            "failed",
            true,
            Some(h("real fail")),
            1,
        ),
        (
            "settled_retry_promotes_done",
            &[MarkRunStarted, MarkStarted],
            Retry(e("err")),
            "done",
            true,
            None,
            1,
        ),
        (
            "settled_failed_promotes_done",
            &[MarkRunStarted, MarkStarted],
            Failed(e("err")),
            "done",
            true,
            None,
            1,
        ),
        (
            "cleanup_pending_retry_keeps_recovery_prefix",
            &[MarkRunStarted, MarkFailedCleanupPending("e")],
            Retry(e("r")),
            "pending",
            true,
            Some(rc("e")),
            1,
        ),
        (
            "cleanup_pending_failed_holds_pending",
            &[MarkRunStarted, MarkFailedCleanupPending("e")],
            Failed(e("f")),
            "pending",
            true,
            Some(rc("e")),
            1,
        ),
        (
            "target_start_failed_retry_promotes_to_recovery_cleanup",
            &[MarkRunStarted, MarkFailed("e")],
            Retry(e("r")),
            "pending",
            true,
            Some(rc("e")),
            1,
        ),
        (
            "target_start_failed_failed_unwraps_error",
            &[MarkRunStarted, MarkFailed("e")],
            Failed(e("f")),
            "failed",
            false,
            Some("e".to_string()),
            1,
        ),
    ];

    for (name, steps, outcome, want_phase, want_started, want_err, want_attempts) in cases {
        let (pg, c, s, item) = seed(&db, CampaignKind::SandboxForceRestarts).await?;
        for &step in steps {
            apply_step(&db.pool, &pg, &item, step, name).await?;
        }
        let phase = finish_item_phase(&pg, &item, &outcome).await?;
        assert_eq!(
            phase.map(|p| p.as_str().to_string()).as_deref(),
            Some(want_phase),
            "{name}"
        );
        let (got_phase, got_started, got_err, got_attempts) = item_state(&db.pool, c, s).await?;
        assert_eq!(got_phase, want_phase, "{name}");
        assert_eq!(got_started, want_started, "{name}");
        assert_eq!(got_err, want_err, "{name}");
        assert_eq!(got_attempts, want_attempts, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn force_restart_redrive_and_aborted_release_matrix() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let u = |s: &str| format!("{UNSTARTED_PREFIX}{s}");
    let st = |s: &str| format!("{TARGET_STARTING_PREFIX}{s}");
    let se = |s: &str| format!("{TARGET_START_SETTLED_PREFIX}{s}");
    let rc = |s: &str| format!("{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}{s}");

    let rr = |requeued, failed, done| RedriveReport {
        requeued,
        failed,
        done,
    };
    type RedriveCase<'a> = (
        &'a str,
        &'a [FrStep],
        u64,
        &'a str,
        bool,
        Option<String>,
        RedriveReport,
    );
    let cases: Vec<RedriveCase<'_>> = vec![
        (
            "unstarted_under_budget",
            &[],
            5,
            "pending",
            false,
            Some(u(LEASE_EXPIRED_MSG)),
            rr(1, 0, 0),
        ),
        (
            "unstarted_at_budget",
            &[],
            1,
            "failed",
            false,
            Some(u(LEASE_EXPIRED_MSG)),
            rr(0, 1, 0),
        ),
        (
            "settled_promotes_done",
            &[MarkRunStarted, MarkStarted],
            1,
            "done",
            true,
            None,
            rr(0, 0, 1),
        ),
        (
            "starting_holds_pending_at_budget",
            &[MarkRunStarted, MarkStarting],
            1,
            "pending",
            true,
            Some(st(LEASE_EXPIRED_MSG)),
            rr(1, 0, 0),
        ),
        (
            "cleanup_pending_holds_pending_at_budget",
            &[MarkRunStarted, MarkFailedCleanupPending("stop err")],
            1,
            "pending",
            true,
            Some(rc("stop err")),
            rr(1, 0, 0),
        ),
        (
            "target_start_failed_fails_even_under_budget",
            &[MarkRunStarted, MarkFailed("start err")],
            5,
            "failed",
            false,
            Some("start err".to_string()),
            rr(0, 1, 0),
        ),
    ];

    for (name, steps, max_att, want_phase, want_started, want_err, want_report) in cases {
        let (pg, c, s, item) = seed(&db, CampaignKind::SandboxForceRestarts).await?;
        for &step in steps {
            apply_step(&db.pool, &pg, &item, step, name).await?;
        }
        expire_lease(&db.pool, c, s).await?;
        let report = redrive_expired(&pg, c, max_att).await?;
        assert_eq!(report, want_report, "{name}");
        let (got_phase, got_started, got_err, _) = item_state(&db.pool, c, s).await?;
        assert_eq!(got_phase, want_phase, "{name}");
        assert_eq!(got_started, want_started, "{name}");
        assert_eq!(got_err, want_err, "{name}");
    }

    // Aborted release_lapsed_in_finished preserves unstarted/starting/settled/cleanup claims.
    for (name, steps, want_started, want_err) in [
        ("abort_unstarted", &[][..], false, u(LEASE_EXPIRED_MSG)),
        (
            "abort_starting",
            &[MarkRunStarted, MarkStarting][..],
            true,
            st(LEASE_EXPIRED_MSG),
        ),
        (
            "abort_settled",
            &[MarkRunStarted, MarkStarted][..],
            true,
            se(LEASE_EXPIRED_MSG),
        ),
        (
            "abort_cleanup",
            &[MarkRunStarted, MarkFailedCleanupPending("e")][..],
            true,
            rc("e"),
        ),
    ] {
        let (pg, c, s, item) = seed(&db, CampaignKind::SandboxForceRestarts).await?;
        for &step in steps {
            apply_step(&db.pool, &pg, &item, step, name).await?;
        }
        sqlx::query(
            "UPDATE runtime_upgrade_campaigns SET phase = 'aborted', finished_at = clock_timestamp() WHERE id = $1",
        )
        .bind(c)
        .execute(&db.pool)
        .await?;
        expire_lease(&db.pool, c, s).await?;
        assert!(release_lapsed_in_finished(&pg).await? >= 1, "{name}");
        let (got_phase, got_started, got_err, _) = item_state(&db.pool, c, s).await?;
        assert_eq!(got_phase, "pending", "{name}");
        assert_eq!(got_started, want_started, "{name}");
        assert_eq!(got_err.as_deref(), Some(want_err.as_str()), "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn force_restart_lock_and_memory_drop_receipts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pg = Db::from(db.pool.clone());
    let c = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind: CampaignKind::SandboxForceRestarts,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let mut tx = db.pool.begin().await?;
    assert!(share_lock_leasing_force_restarts(&mut *tx, c).await?);
    tx.commit().await?;

    // Memory drops partial move helpers remain intact.
    let (_pg2, cm, sm, item_m) = seed(&db, CampaignKind::SandboxMemoryDrops).await?;
    assert_eq!(
        leased_partial_move_recorded(&pg, &item_m).await?,
        Some(false)
    );
    let mut tx = db.pool.begin().await?;
    assert!(mark_leased_partial_move(&mut *tx, &item_m).await?);
    tx.commit().await?;
    assert_eq!(
        leased_partial_move_recorded(&pg, &item_m).await?,
        Some(true)
    );
    let phase = finish_item_phase(
        &pg,
        &item_m,
        &ItemOutcome::Failed(ItemError::new("dropped")),
    )
    .await?;
    assert_eq!(phase, Some(ItemPhase::Done));
    let (got_phase, _, _, _) = item_state(&db.pool, cm, sm).await?;
    assert_eq!(got_phase, "done");
    Ok(())
}
