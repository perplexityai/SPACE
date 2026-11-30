//! Durable `sandbox_force_restarts` progress markers (`TARGET_STARTING` and
//! `TARGET_START_SETTLED`) across item-completion, lease-expiry, abort-sweep,
//! and stranded-selection verbs.

use super::*;

async fn item_state(
    pool: &PgPool,
    campaign: CampaignId,
    sandbox: Uuid,
) -> TestResult<(String, Option<String>, i64)> {
    Ok(sqlx::query_as::<_, (String, Option<String>, i64)>(sql!(
        "SELECT phase, last_error, attempts
             FROM runtime_upgrade_items
             WHERE campaign_id = $1
               AND subject_kind = 'sandbox'
               AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(sandbox)
    .fetch_one(pool)
    .await?)
}

async fn item_last_error(
    pool: &PgPool,
    campaign: CampaignId,
    sandbox: Uuid,
) -> TestResult<Option<String>> {
    Ok(item_state(pool, campaign, sandbox).await?.1)
}

async fn expire_item_lease(pool: &PgPool, campaign: CampaignId, sandbox: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - INTERVAL '1 second'
         WHERE campaign_id = $1
           AND subject_kind = 'sandbox'
           AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(sandbox)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn mark_leased_starting_in_tx(db: &Db, item: &LeasedItem) -> TestResult<bool> {
    let mut tx = db.begin().await?;
    let marked = mark_leased_starting_on_target(&mut tx, item).await?;
    tx.commit().await?;
    Ok(marked)
}

#[tokio::test(flavor = "current_thread")]
async fn starting_and_settled_target_markers_preserve_and_clear_across_store_verbs() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let worker = node(&db.pool).await?;
    let phase_change = PhaseChange {
        actor: Some(pplx_space_accounts::UserId::from_uuid(SEED_USER_ID)),
        expected_generation: None,
    };
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind: CampaignKind::SandboxForceRestarts,
            phase: CampaignPhase::Rolling,
            per_node: 12,
            per_cluster: 12,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let sandboxes = pending_on(&db, campaign, Some(worker), 12).await?;
    let [
        sbx_flow,
        sbx_settled_failed,
        sbx_settled_skipped,
        sbx_settled_retry,
        sbx_settled_release,
        sbx_settled_prefixed_done,
        sbx_settled_prefixed_skipped,
        sbx_settled_prefixed_retry,
        sbx_settled_prefixed_release,
        sbx_start_failed,
        sbx_skip,
        sbx_lapsed,
    ] = [
        sandboxes[0],
        sandboxes[1],
        sandboxes[2],
        sandboxes[3],
        sandboxes[4],
        sandboxes[5],
        sandboxes[6],
        sandboxes[7],
        sandboxes[8],
        sandboxes[9],
        sandboxes[10],
        sandboxes[11],
    ];
    let mut conn = db.pool.acquire().await?;
    let store_db = Db::from(db.pool.clone());

    // 1. `mark_leased_starting_on_target` fences expired leases and non-leasing
    //    campaign phases, and `clear_leased_starting_on_target` fences stale
    //    tokens while preserving `continuing_run == true`.
    let leased_flow = lease_selected_items(&store_db, campaign, &[sbx_flow], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_flow leased");
    assert!(mark_run_started(&db.pool, &leased_flow).await?);
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_campaigns SET phase = 'paused' WHERE id = $1"
    ))
    .bind(campaign)
    .execute(&db.pool)
    .await?;
    assert!(
        !mark_leased_starting_in_tx(&store_db, &leased_flow).await?,
        "paused campaign must reject mark_leased_starting_on_target"
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_campaigns SET phase = 'rolling' WHERE id = $1"
    ))
    .bind(campaign)
    .execute(&db.pool)
    .await?;
    expire_item_lease(&db.pool, campaign, sbx_flow).await?;
    assert!(
        !mark_leased_starting_in_tx(&store_db, &leased_flow).await?,
        "expired item lease must reject mark_leased_starting_on_target"
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() + INTERVAL '5 minutes'
         WHERE campaign_id = $1 AND subject_kind = 'sandbox' AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(sbx_flow)
    .execute(&db.pool)
    .await?;
    assert!(mark_leased_starting_in_tx(&store_db, &leased_flow).await?);
    let mut stale_token = leased_flow.clone();
    stale_token.lease_token = Uuid::now_v7();
    assert!(
        !clear_leased_starting_on_target(&db.pool, &stale_token).await?,
        "stale lease token must not clear starting-on-target"
    );
    assert_eq!(
        starting_on_target(&db.pool, &leased_flow).await?,
        Some(true)
    );
    assert!(clear_leased_starting_on_target(&db.pool, &leased_flow).await?);
    assert_eq!(
        starting_on_target(&db.pool, &leased_flow).await?,
        Some(false)
    );
    assert_eq!(continuing_run(&db.pool, &leased_flow).await?, Some(true));

    // 2. `redrive_expired` keeps `TARGET_STARTING` in `pending` even at
    //    `max_attempts` (`1`), refunds attempts on fenced recovery leases, and
    //    `started_pending_target_sandboxes` selects unresolved `TARGET_STARTING`
    //    items across `'starting'` and crashed (`'failed'`) lifecycles until
    //    cleared.
    assert!(mark_leased_starting_in_tx(&store_db, &leased_flow).await?);
    expire_item_lease(&db.pool, campaign, sbx_flow).await?;
    let redrove = redrive_expired(&mut *conn, campaign, 1).await?;
    assert_eq!(
        redrove,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_flow).await?,
        (
            "pending".to_owned(),
            Some(
                "while starting on target: the lease expired before an outcome was recorded"
                    .to_owned()
            ),
            1,
        )
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_flow)
        .bind(SandboxLifecycle::Failed.as_str())
        .execute(&db.pool)
        .await?;
    let crashed_unresolved = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[],
        None,
        5,
    )
    .await?;
    let crashed_entry = crashed_unresolved
        .items
        .iter()
        .find(|entry| entry.sandbox_id == sbx_flow)
        .expect("unresolved crashed starting item must still be selected under Stranded");
    assert!(crashed_entry.starting_on_target);

    // Once `TARGET_STARTING` is cleared, `'failed'` is excluded and an unbound
    // `'stopped'` item matches only the general branch (`starting_on_target == false`).
    let mut tx = db.pool.begin().await?;
    assert!(clear_starting_on_target(&mut *tx, campaign, SubjectKind::Sandbox, sbx_flow).await?);
    tx.commit().await?;
    let crashed_cleared = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[],
        None,
        5,
    )
    .await?;
    assert!(
        crashed_cleared
            .items
            .iter()
            .all(|entry| entry.sandbox_id != sbx_flow),
        "cleared failed item must not be re-selected under Stranded"
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_flow)
        .bind(SandboxLifecycle::Stopped.as_str())
        .execute(&db.pool)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states
         SET execution_metadata = '{}'::jsonb
         WHERE sandbox_id = $1"
    ))
    .bind(sbx_flow)
    .execute(&db.pool)
    .await?;
    let stopped_unbound = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[],
        None,
        5,
    )
    .await?;
    let stopped_entry = stopped_unbound
        .items
        .iter()
        .find(|entry| entry.sandbox_id == sbx_flow)
        .expect("unbound stopped item selected");
    assert!(
        !stopped_entry.starting_on_target,
        "cleared stopped sandbox must not project starting_on_target = true"
    );
    let mut tx = db.pool.begin().await?;
    assert!(mark_starting_on_target(&mut *tx, campaign, SubjectKind::Sandbox, sbx_flow).await?);
    tx.commit().await?;
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_flow)
        .bind(SandboxLifecycle::Starting.as_str())
        .execute(&db.pool)
        .await?;
    let starting_unbound = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[],
        None,
        5,
    )
    .await?;
    let starting_entry = starting_unbound
        .items
        .iter()
        .find(|entry| entry.sandbox_id == sbx_flow)
        .expect("starting item selected");
    assert!(starting_entry.starting_on_target);

    // 3. Fenced recovery of an existing `TARGET_STARTING` claim keeps `pending`
    //    and refunds the recovery lease attempt across both `finish_item(Failed)`
    //    and `redrive_expired`; once `mark_started_on_target` settles the receipt,
    //    both `redrive_expired` and `finish_item(Failed)` complete straight to
    //    `done` (`last_error = NULL`).
    let leased_failed = lease_selected_items(&store_db, campaign, &[sbx_flow], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_flow re-leased");
    assert_eq!(leased_failed.attempts, 2);
    assert_eq!(
        starting_on_target(&db.pool, &leased_failed).await?,
        Some(true)
    );
    assert!(
        finish_item(
            &db.pool,
            &leased_failed,
            &ItemOutcome::Failed(ItemError::new("start rpc timeout")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_flow).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: start rpc timeout".to_owned()),
            1,
        )
    );
    let leased_recovery_expired = lease_selected_items(&store_db, campaign, &[sbx_flow], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_flow leased for expiring recovery check");
    assert_eq!(leased_recovery_expired.attempts, 2);
    // Re-marking an already prefixed `TARGET_STARTING_PREFIX` recovery lease
    // must preserve the prefix so `redrive_expired` and `finish_item` still
    // refund the recovery attempt.
    assert!(mark_leased_starting_in_tx(&store_db, &leased_recovery_expired).await?);
    let mut tx = db.pool.begin().await?;
    assert!(mark_starting_on_target(&mut *tx, campaign, SubjectKind::Sandbox, sbx_flow).await?);
    tx.commit().await?;
    assert_eq!(
        item_last_error(&db.pool, campaign, sbx_flow)
            .await?
            .as_deref(),
        Some("while starting on target: start rpc timeout")
    );
    expire_item_lease(&db.pool, campaign, sbx_flow).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 1).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_flow).await?,
        (
            "pending".to_owned(),
            Some(
                "while starting on target: the lease expired before an outcome was recorded"
                    .to_owned()
            ),
            1,
        )
    );
    // Lease recovery attempt 2 (`in_flight` with `starts_with(last_error,
    // TARGET_STARTING_PREFIX)`) BEFORE `mark_started_on_target` settles the
    // prior lease's receipt: `mark_started_on_target` must still write
    // `TARGET_START_SETTLED_PREFIX` so `redrive_expired` refunds the recovery
    // lease attempt (`2 -> 1`) while completing to `done`.
    let leased_settled_expired = lease_selected_items(&store_db, campaign, &[sbx_flow], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_flow leased before target-start receipt settles");
    assert_eq!(leased_settled_expired.attempts, 2);
    let mut tx = db.pool.begin().await?;
    assert!(mark_started_on_target(&mut *tx, campaign, SubjectKind::Sandbox, sbx_flow).await?);
    tx.commit().await?;
    assert_eq!(
        item_last_error(&db.pool, campaign, sbx_flow)
            .await?
            .as_deref(),
        Some("after target start settled: the lease expired before an outcome was recorded")
    );
    assert_eq!(
        starting_on_target(&db.pool, &leased_settled_expired).await?,
        Some(false)
    );
    assert_eq!(
        started_on_target(&db.pool, &leased_settled_expired).await?,
        Some(true)
    );
    expire_item_lease(&db.pool, campaign, sbx_flow).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 1).await?,
        RedriveReport {
            requeued: 0,
            failed: 0
        },
        "settled target-start receipt must complete to done on redrive_expired"
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_flow).await?,
        ("done".to_owned(), None, 1)
    );

    let leased_settled_failed =
        lease_selected_items(&store_db, campaign, &[sbx_settled_failed], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_settled_failed leased");
    assert!(mark_run_started(&db.pool, &leased_settled_failed).await?);
    assert!(mark_leased_started_on_target(&db.pool, &leased_settled_failed).await?);
    assert!(
        finish_item(
            &db.pool,
            &leased_settled_failed,
            &ItemOutcome::Failed(ItemError::new("the upgrade didn't finish within 30s")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_settled_failed).await?,
        ("done".to_owned(), None, 1),
        "settled target-start receipt must complete to done on finish_item(Failed)"
    );

    let leased_settled_skipped =
        lease_selected_items(&store_db, campaign, &[sbx_settled_skipped], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_settled_skipped leased");
    assert!(mark_run_started(&db.pool, &leased_settled_skipped).await?);
    assert!(mark_leased_started_on_target(&db.pool, &leased_settled_skipped).await?);
    assert!(
        finish_item(
            &db.pool,
            &leased_settled_skipped,
            &ItemOutcome::Skipped(ItemError::new("the sandbox was deleted")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_settled_skipped).await?,
        ("done".to_owned(), None, 1),
        "settled target-start receipt must complete to done on finish_item(Skipped)"
    );

    let leased_prefixed_init = lease_selected_items(
        &store_db,
        campaign,
        &[sbx_settled_prefixed_skipped],
        LEASE,
        1,
    )
    .await?
    .pop()
    .expect("sbx_settled_prefixed_skipped leased");
    assert!(mark_run_started(&db.pool, &leased_prefixed_init).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_prefixed_init).await?);
    expire_item_lease(&db.pool, campaign, sbx_settled_prefixed_skipped).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 1).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    let leased_prefixed_skipped = lease_selected_items(
        &store_db,
        campaign,
        &[sbx_settled_prefixed_skipped],
        LEASE,
        1,
    )
    .await?
    .pop()
    .expect("sbx_settled_prefixed_skipped re-leased");
    assert_eq!(leased_prefixed_skipped.attempts, 2);
    let mut tx = db.pool.begin().await?;
    assert!(
        mark_started_on_target(
            &mut *tx,
            campaign,
            SubjectKind::Sandbox,
            sbx_settled_prefixed_skipped,
        )
        .await?
    );
    tx.commit().await?;
    assert!(
        finish_item(
            &db.pool,
            &leased_prefixed_skipped,
            &ItemOutcome::Skipped(ItemError::new("the sandbox was deleted")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_settled_prefixed_skipped).await?,
        ("done".to_owned(), None, 1),
        "prefixed settled target-start receipt must complete to done on finish_item(Skipped) and refund the recovery lease"
    );

    for (sbx, outcome) in [
        (
            sbx_settled_retry,
            ItemOutcome::Retry(ItemError::new("post-start rpc timed out")),
        ),
        (
            sbx_settled_release,
            ItemOutcome::Release(ItemError::new("worker shutting down")),
        ),
    ] {
        let leased = lease_selected_items(&store_db, campaign, &[sbx], LEASE, 1)
            .await?
            .pop()
            .expect("settled retry/release sandbox leased");
        assert!(mark_run_started(&db.pool, &leased).await?);
        assert!(mark_leased_started_on_target(&db.pool, &leased).await?);
        assert!(finish_item(&db.pool, &leased, &outcome).await?);
        assert_eq!(
            item_state(&db.pool, campaign, sbx).await?,
            ("done".to_owned(), None, 1),
            "settled target-start receipt must complete directly to done on {outcome:?}"
        );
    }

    for (sbx, outcome) in [
        (sbx_settled_prefixed_done, ItemOutcome::Done),
        (
            sbx_settled_prefixed_retry,
            ItemOutcome::Retry(ItemError::new("post-start rpc timed out")),
        ),
        (
            sbx_settled_prefixed_release,
            ItemOutcome::Release(ItemError::new("worker shutting down")),
        ),
    ] {
        let leased_init = lease_selected_items(&store_db, campaign, &[sbx], LEASE, 1)
            .await?
            .pop()
            .expect("prefixed settled retry/release sandbox leased");
        assert!(mark_run_started(&db.pool, &leased_init).await?);
        assert!(mark_leased_starting_in_tx(&store_db, &leased_init).await?);
        expire_item_lease(&db.pool, campaign, sbx).await?;
        assert_eq!(
            redrive_expired(&mut *conn, campaign, 1).await?,
            RedriveReport {
                requeued: 1,
                failed: 0
            }
        );
        let leased_recovery = lease_selected_items(&store_db, campaign, &[sbx], LEASE, 1)
            .await?
            .pop()
            .expect("prefixed settled retry/release sandbox re-leased");
        assert_eq!(leased_recovery.attempts, 2);
        let mut tx = db.pool.begin().await?;
        assert!(mark_started_on_target(&mut *tx, campaign, SubjectKind::Sandbox, sbx).await?);
        tx.commit().await?;
        assert!(finish_item(&db.pool, &leased_recovery, &outcome).await?);
        assert_eq!(
            item_state(&db.pool, campaign, sbx).await?,
            ("done".to_owned(), None, 1),
            "prefixed settled target-start receipt must complete to done and refund the recovery lease on {outcome:?}"
        );
    }

    // 3b. `mark_leased_target_start_failed_cleanup_pending` preserves the
    //     original boot failure reason across `finish_item(Retry)` and
    //     `redrive_expired` while `stopped_at` cleanup is still pending; once
    //     `mark_leased_target_start_failed` promotes the cleaned-up failure,
    //     `redrive_expired` transitions directly to `failed` with recovery
    //     attempt refund and clean `last_error`.
    let leased_fail_init = lease_selected_items(&store_db, campaign, &[sbx_start_failed], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_start_failed leased");
    assert!(mark_run_started(&db.pool, &leased_fail_init).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_fail_init).await?);
    expire_item_lease(&db.pool, campaign, sbx_start_failed).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 3).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    let leased_fail_retry =
        lease_selected_items(&store_db, campaign, &[sbx_start_failed], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_start_failed leased for cleanup-pending retry");
    assert_eq!(leased_fail_retry.attempts, 2);
    assert!(
        mark_leased_target_start_failed_cleanup_pending(
            &db.pool,
            &leased_fail_retry,
            "boot crashed on target",
        )
        .await?
    );
    assert_eq!(
        pending_target_start_failure(&db.pool, &leased_fail_retry).await?,
        Some(Some("boot crashed on target".to_owned())),
    );
    assert!(
        finish_item(
            &db.pool,
            &leased_fail_retry,
            &ItemOutcome::Retry(ItemError::new("clear_stopped_at timed out")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_start_failed).await?,
        (
            "pending".to_owned(),
            Some(
                "while cleaning up failed target start recovery: boot crashed on target".to_owned()
            ),
            1,
        )
    );
    let leased_fail_cleanup_expired =
        lease_selected_items(&store_db, campaign, &[sbx_start_failed], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_start_failed re-leased while cleanup still pending");
    assert_eq!(leased_fail_cleanup_expired.attempts, 2);
    assert_eq!(
        pending_target_start_failure(&db.pool, &leased_fail_cleanup_expired).await?,
        Some(Some("boot crashed on target".to_owned())),
    );
    expire_item_lease(&db.pool, campaign, sbx_start_failed).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 1).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        },
        "cleanup-pending target start failure must stay pending across redrive_expired even at max_attempts = 1"
    );
    let leased_fail_expired =
        lease_selected_items(&store_db, campaign, &[sbx_start_failed], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_start_failed leased to promote cleaned-up target start failure");
    assert_eq!(leased_fail_expired.attempts, 2);
    assert!(
        mark_leased_target_start_failed(&db.pool, &leased_fail_expired, "boot crashed on target")
            .await?
    );
    assert_eq!(
        pending_target_start_failure(&db.pool, &leased_fail_expired).await?,
        Some(Some("boot crashed on target".to_owned())),
    );
    expire_item_lease(&db.pool, campaign, sbx_start_failed).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 3).await?,
        RedriveReport {
            requeued: 0,
            failed: 1
        }
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_start_failed).await?,
        (
            "failed".to_owned(),
            Some("boot crashed on target".to_owned()),
            1,
        )
    );

    // 4. `finish_item(Skipped)` clears `TARGET_STARTING` to the plain skip
    //    message; `release_lapsed_in_finished` preserves `"while starting on
    //    target: lease expired"` on an aborted campaign.
    let leased_skip = lease_selected_items(&store_db, campaign, &[sbx_skip], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_skip leased");
    assert!(mark_run_started(&db.pool, &leased_skip).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_skip).await?);
    assert!(
        finish_item(
            &db.pool,
            &leased_skip,
            &ItemOutcome::Skipped(ItemError::new("external user stop superseded")),
        )
        .await?
    );
    assert_eq!(
        item_state(&db.pool, campaign, sbx_skip).await?,
        (
            "skipped".to_owned(),
            Some("external user stop superseded".to_owned()),
            1,
        )
    );

    let leased_lapsed = lease_selected_items(&store_db, campaign, &[sbx_lapsed], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_lapsed leased");
    assert!(mark_run_started(&db.pool, &leased_lapsed).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_lapsed).await?);
    expire_item_lease(&db.pool, campaign, sbx_lapsed).await?;
    assert_eq!(
        abort_campaign(&store_db, campaign, &phase_change)
            .await?
            .phase,
        CampaignPhase::Aborted
    );
    assert_eq!(release_lapsed_in_finished(&mut *conn).await?, 1);
    assert_eq!(
        item_last_error(&db.pool, campaign, sbx_lapsed)
            .await?
            .as_deref(),
        Some("while starting on target: the lease expired before an outcome was recorded")
    );
    Ok(())
}

async fn single_session_db_and_pid(pool: &PgPool) -> TestResult<(Db, i32)> {
    let single_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await?;
    let pid = sqlx::query_scalar::<_, i32>(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&single_pool)
        .await?;
    Ok((Db::from(single_pool), pid))
}

async fn wait_until_blocked_by(
    conn: &mut sqlx::PgConnection,
    waiter_pid: i32,
    holder_pid: i32,
) -> TestResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked_by_holder =
            sqlx::query_scalar::<_, bool>(sql!("SELECT $2 = ANY(pg_blocking_pids($1))"))
                .bind(waiter_pid)
                .bind(holder_pid)
                .fetch_one(&mut *conn)
                .await?;
        if blocked_by_holder {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for backend {waiter_pid} to be blocked by {holder_pid}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn starting_on_target_and_abort_serialize_on_campaign_lock_in_both_orders() -> TestResult {
    use sqlx::Connection;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut observer = sqlx::PgConnection::connect_with(db.pool.connect_options().as_ref()).await?;
    let mut hold_conn =
        sqlx::PgConnection::connect_with(db.pool.connect_options().as_ref()).await?;
    let hold_pid = sqlx::query_scalar::<_, i32>(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut hold_conn)
        .await?;
    let worker = node(&db.pool).await?;
    let store_db = Db::from(db.pool.clone());
    let phase_change = PhaseChange {
        actor: Some(pplx_space_accounts::UserId::from_uuid(SEED_USER_ID)),
        expected_generation: None,
    };

    // Order A: `mark_leased_starting_on_target` acquires `FOR SHARE` on the
    // campaign row first; a concurrent `abort_campaign` waits until the
    // starting claim commits and then preserves the in-flight item as draining.
    let campaign_a = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind: CampaignKind::SandboxForceRestarts,
            phase: CampaignPhase::Rolling,
            from: environment(10),
            to: environment(11),
            per_node: 2,
            per_cluster: 2,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let sbx_a = pending_on(&db, campaign_a, Some(worker), 1).await?[0];
    let leased_a = lease_selected_items(&store_db, campaign_a, &[sbx_a], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_a leased");
    assert!(mark_run_started(&db.pool, &leased_a).await?);

    let (start_db_a, start_pid_a) = single_session_db_and_pid(&db.pool).await?;
    let mut start_tx_a = start_db_a.begin().await?;
    assert!(mark_leased_starting_on_target(&mut start_tx_a, &leased_a).await?);

    let (abort_db_a, abort_pid_a) = single_session_db_and_pid(&db.pool).await?;
    let abort_a =
        tokio::spawn(async move { abort_campaign(&abort_db_a, campaign_a, &phase_change).await });
    wait_until_blocked_by(&mut observer, abort_pid_a, start_pid_a).await?;

    start_tx_a.commit().await?;
    let aborted_a = abort_a.await??;
    assert_eq!(aborted_a.phase, CampaignPhase::Aborted);
    assert_eq!(aborted_a.draining, 1);
    assert_eq!(
        item_state(&db.pool, campaign_a, sbx_a).await?,
        (
            "in_flight".to_owned(),
            Some(crate::items::TARGET_STARTING.to_owned()),
            1
        )
    );

    // Order B: `abort_campaign` locks the campaign row (`FOR UPDATE`) first and
    // pauses on `runtime_upgrade_items` while counting `in_flight`; a concurrent
    // `mark_leased_starting_on_target` blocks on `share_lock_leasing_force_restarts`
    // before touching `runtime_upgrade_items`, avoiding any lock-order inversion
    // (`40P01`) and returning `Ok(false)` once the abort commits.
    let campaign_b = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind: CampaignKind::SandboxForceRestarts,
            phase: CampaignPhase::Rolling,
            from: environment(12),
            to: environment(13),
            per_node: 2,
            per_cluster: 2,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let sbx_b = pending_on(&db, campaign_b, Some(worker), 1).await?[0];
    let leased_b = lease_selected_items(&store_db, campaign_b, &[sbx_b], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_b leased");
    assert!(mark_run_started(&db.pool, &leased_b).await?);

    let mut hold_tx = hold_conn.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE runtime_upgrade_items IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *hold_tx)
    .await?;

    let (abort_db_b, abort_pid_b) = single_session_db_and_pid(&db.pool).await?;
    let abort_b =
        tokio::spawn(async move { abort_campaign(&abort_db_b, campaign_b, &phase_change).await });
    wait_until_blocked_by(&mut observer, abort_pid_b, hold_pid).await?;

    let (start_db_b, start_pid_b) = single_session_db_and_pid(&db.pool).await?;
    let leased_b_task = leased_b.clone();
    let start_b = tokio::spawn(async move {
        let mut tx = start_db_b.begin().await?;
        let marked = mark_leased_starting_on_target(&mut tx, &leased_b_task).await?;
        tx.commit().await?;
        Ok::<bool, pplx_space_postgres_pool::DbError>(marked)
    });
    wait_until_blocked_by(&mut observer, start_pid_b, abort_pid_b).await?;

    hold_tx.commit().await?;
    let aborted_b = abort_b.await??;
    let marked_b = start_b.await??;
    assert!(
        !marked_b,
        "aborted campaign must fence mark_leased_starting_on_target"
    );
    assert_eq!(aborted_b.phase, CampaignPhase::Aborted);
    assert_eq!(aborted_b.draining, 1);
    assert_eq!(
        item_state(&db.pool, campaign_b, sbx_b).await?,
        (
            "in_flight".to_owned(),
            Some(crate::items::RUN_STARTED.to_owned()),
            1
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_and_cleanup_pending_target_items_bypass_unreachable_node_gates() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let worker = node(&db.pool).await?;
    let store_db = Db::from(db.pool.clone());
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            kind: CampaignKind::SandboxForceRestarts,
            phase: CampaignPhase::Rolling,
            from: environment(0),
            to: environment(1),
            per_node: 1,
            per_cluster: 4,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let mut sandboxes = pending_on(&db, campaign, Some(worker), 4).await?;
    sandboxes.sort_unstable();
    let [
        sbx_failed,
        sbx_quarantined,
        sbx_cleanup_pending,
        sbx_still_starting,
    ] = [sandboxes[0], sandboxes[1], sandboxes[2], sandboxes[3]];

    // Put `sbx_failed` into `failed` with `TARGET_STARTING`, `sbx_quarantined`
    // into `quarantined` with `TARGET_STARTING_PREFIX`, `sbx_cleanup_pending`
    // into `stopped` on `from` with `TARGET_START_FAILED_CLEANUP_PREFIX`, and
    // `sbx_still_starting` into `starting` with `TARGET_STARTING` (which still
    // requires a reachable node and must NOT bypass node readiness).
    let leased_failed = lease_selected_items(&store_db, campaign, &[sbx_failed], LEASE, 1)
        .await?
        .pop()
        .expect("sbx_failed leased");
    assert!(mark_run_started(&db.pool, &leased_failed).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_failed).await?);
    expire_item_lease(&db.pool, campaign, sbx_failed).await?;
    let mut conn = db.pool.acquire().await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 3).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_failed)
        .bind(SandboxLifecycle::Failed.as_str())
        .execute(&db.pool)
        .await?;

    let leased_quarantined =
        lease_selected_items(&store_db, campaign, &[sbx_quarantined], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_quarantined leased");
    assert!(mark_run_started(&db.pool, &leased_quarantined).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_quarantined).await?);
    assert!(
        finish_item(
            &db.pool,
            &leased_quarantined,
            &ItemOutcome::Retry(ItemError::new("node disappeared mid-boot")),
        )
        .await?
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_quarantined)
        .bind(SandboxLifecycle::Quarantined.as_str())
        .execute(&db.pool)
        .await?;

    let leased_cleanup =
        lease_selected_items(&store_db, campaign, &[sbx_cleanup_pending], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_cleanup_pending leased");
    assert!(mark_run_started(&db.pool, &leased_cleanup).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_cleanup).await?);
    assert!(
        mark_leased_target_start_failed_cleanup_pending(
            &db.pool,
            &leased_cleanup,
            "boot crashed on target",
        )
        .await?
    );
    assert!(
        finish_item(
            &db.pool,
            &leased_cleanup,
            &ItemOutcome::Retry(ItemError::new("clear_stopped_at timed out")),
        )
        .await?
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_cleanup_pending)
        .bind(SandboxLifecycle::Stopped.as_str())
        .execute(&db.pool)
        .await?;

    let leased_still_starting =
        lease_selected_items(&store_db, campaign, &[sbx_still_starting], LEASE, 1)
            .await?
            .pop()
            .expect("sbx_still_starting leased");
    assert!(mark_run_started(&db.pool, &leased_still_starting).await?);
    assert!(mark_leased_starting_in_tx(&store_db, &leased_still_starting).await?);
    expire_item_lease(&db.pool, campaign, sbx_still_starting).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 3).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sbx_still_starting)
        .bind(SandboxLifecycle::Starting.as_str())
        .execute(&db.pool)
        .await?;

    // Make `worker` unreachable AND pass `excluded_nodes = &[worker]` with
    // `per_node = 1`: all 3 receipt-only items must still surface together with
    // `node_id = None` and lease together without node-readiness or per-node
    // slot blocking, while `sbx_still_starting` (`lifecycle = starting`) stays
    // gated on `worker` readiness.
    upsert_snapshot(
        &db.pool,
        worker,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;

    let page_first = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[worker],
        None,
        5,
    )
    .await?;
    let first_ids: Vec<Uuid> = page_first.items.iter().map(|i| i.sandbox_id).collect();
    assert_eq!(
        first_ids,
        vec![sbx_failed, sbx_quarantined, sbx_cleanup_pending],
        "sbx_still_starting in lifecycle=starting must stay excluded while worker is unreachable"
    );
    for entry in &page_first.items {
        assert_eq!(entry.node_id, None);
        assert_eq!(entry.remaining_node_slots, None);
        assert!(entry.starting_on_target);
    }

    let page_after = started_pending_target_sandboxes(
        &db.pool,
        campaign,
        SubstrateKind::Kubernetes,
        &[worker],
        Some(sbx_failed),
        5,
    )
    .await?;
    let after_ids: Vec<Uuid> = page_after.items.iter().map(|i| i.sandbox_id).collect();
    assert_eq!(after_ids, vec![sbx_quarantined, sbx_cleanup_pending]);

    // `lease_selected_items` leases only the 3 receipt-only items despite
    // `per_node = 1`, `reachable = false`, and `sbx_still_starting` leading `selected`.
    let selected = lease_selected_items(
        &store_db,
        campaign,
        &[
            sbx_still_starting,
            sbx_failed,
            sbx_quarantined,
            sbx_cleanup_pending,
        ],
        LEASE,
        4,
    )
    .await?;
    assert_eq!(
        selected.iter().map(|i| i.subject_id).collect::<Vec<_>>(),
        vec![sbx_failed, sbx_quarantined, sbx_cleanup_pending]
    );
    for item in &selected {
        assert_eq!(item.node_id, None);
        expire_item_lease(&db.pool, campaign, item.subject_id).await?;
    }
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 5).await?,
        RedriveReport {
            requeued: 3,
            failed: 0
        }
    );

    // `lease_items_after` in `Rolling` (`after = None`, `after = Some(...)` forward,
    // and wrap-around) honors the cursor while still excluding `sbx_still_starting`.
    let mut cursor = None;
    let rolling_first = lease_items_after(&store_db, campaign, &mut cursor, LEASE, 2).await?;
    assert_eq!(
        rolling_first
            .iter()
            .map(|i| i.subject_id)
            .collect::<Vec<_>>(),
        vec![sbx_failed, sbx_quarantined]
    );
    assert_eq!(cursor, Some(sbx_quarantined));
    // Requeue `sbx_failed` before `cursor` so `NODE_BOUND_AFTER` (`scan_limit = 1`)
    // must scan forward past `cursor` to `sbx_cleanup_pending` before wrapping.
    expire_item_lease(&db.pool, campaign, sbx_failed).await?;
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 5).await?,
        RedriveReport {
            requeued: 1,
            failed: 0
        }
    );
    let rolling_after = lease_items_after(&store_db, campaign, &mut cursor, LEASE, 1).await?;
    assert_eq!(
        rolling_after
            .iter()
            .map(|i| i.subject_id)
            .collect::<Vec<_>>(),
        vec![sbx_cleanup_pending],
        "lease_items_after must advance forward from cursor before wrapping to earlier pending items"
    );
    assert_eq!(cursor, Some(sbx_cleanup_pending));
    let rolling_wrap = lease_items_after(&store_db, campaign, &mut cursor, LEASE, 2).await?;
    assert_eq!(
        rolling_wrap
            .iter()
            .map(|i| i.subject_id)
            .collect::<Vec<_>>(),
        vec![sbx_failed],
        "wrap-around leases requeued sbx_failed while sbx_still_starting stays unleased"
    );
    for item in rolling_first
        .iter()
        .skip(1)
        .chain(&rolling_after)
        .chain(&rolling_wrap)
    {
        assert_eq!(item.node_id, None);
        expire_item_lease(&db.pool, campaign, item.subject_id).await?;
    }
    assert_eq!(
        redrive_expired(&mut *conn, campaign, 5).await?,
        RedriveReport {
            requeued: 3,
            failed: 0
        }
    );

    // `lease_items_after` in `Canary` (`per_cluster` capped to 1) also bypasses the unreachable node.
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_campaigns SET phase = 'canary' WHERE id = $1"
    ))
    .bind(campaign)
    .execute(&db.pool)
    .await?;
    let mut canary_cursor = None;
    let canary_leased =
        lease_items_after(&store_db, campaign, &mut canary_cursor, LEASE, 4).await?;
    assert_eq!(canary_leased.len(), 1);
    assert_eq!(canary_leased[0].subject_id, sbx_failed);
    assert_eq!(canary_leased[0].node_id, None);
    Ok(())
}
