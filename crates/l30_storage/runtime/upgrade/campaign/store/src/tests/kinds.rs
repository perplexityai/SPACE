//! The verbs over a campaign kind whose subjects have no node: template
//! releases.

use super::*;

fn templates(seed: CampaignSeed) -> CampaignSeed {
    CampaignSeed {
        kind: CampaignKind::Templates,
        ..seed
    }
}

/// `count` template release ids recorded as pending items of `campaign`.
async fn pending_releases(
    db: &TestDb,
    campaign: CampaignId,
    count: usize,
) -> TestResult<Vec<Uuid>> {
    let releases: Vec<Uuid> = (0..count).map(|_| Uuid::now_v7()).collect();
    let recorded = insert_pending(
        &Db::from(db.pool.clone()),
        campaign,
        SubjectKind::TemplateRelease,
        &releases,
        MAX_ATTEMPTS,
    )
    .await?;
    assert_eq!(recorded, count as u64);
    Ok(releases)
}

#[tokio::test(flavor = "current_thread")]
async fn items_go_only_into_campaigns_of_their_subject_kind() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandboxes = insert_campaign(&db.pool, CampaignSeed::default()).await?;
    let drop_seed = CampaignSeed {
        kind: CampaignKind::SandboxMemoryDrops,
        ..CampaignSeed::default()
    };
    let drops = insert_campaign(&db.pool, drop_seed).await?;
    let force_seed = CampaignSeed {
        kind: CampaignKind::SandboxForceRestarts,
        ..CampaignSeed::default()
    };
    let force_restarts = insert_campaign(&db.pool, force_seed).await?;
    let releases = insert_campaign(&db.pool, templates(CampaignSeed::default())).await?;
    let subjects = [Uuid::now_v7()];
    let sdb = Db::from(db.pool.clone());
    let ins = |c, k| insert_pending(&sdb, c, k, &subjects, MAX_ATTEMPTS);

    for sandbox_campaign in [sandboxes, drops, force_restarts] {
        assert_eq!(
            ins(sandbox_campaign, SubjectKind::TemplateRelease).await?,
            0
        );
    }
    assert_eq!(ins(drops, SubjectKind::Sandbox).await?, 1);
    assert_eq!(ins(force_restarts, SubjectKind::Sandbox).await?, 1);
    assert_eq!(
        insert_pending(
            &Db::from(db.pool.clone()),
            releases,
            SubjectKind::Sandbox,
            &subjects,
            MAX_ATTEMPTS
        )
        .await?,
        0
    );
    assert_eq!(
        insert_pending(
            &Db::from(db.pool.clone()),
            releases,
            SubjectKind::TemplateRelease,
            &subjects,
            MAX_ATTEMPTS
        )
        .await?,
        1
    );
    let kind = sqlx::query_scalar::<_, String>(sql!(
        "SELECT subject_kind FROM runtime_upgrade_items WHERE campaign_id = $1"
    ))
    .bind(releases)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(kind, "template_release");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_items_are_paced_by_the_cluster_cap_alone() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // A per-node cap of 1 would hold a sandbox campaign to one item per
    // node; template releases have no node, so only the cluster cap counts.
    let campaign = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            per_node: 1,
            per_cluster: 3,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    let releases = pending_releases(&db, campaign, 5).await?;

    let first = lease(&db, campaign).await?;
    assert_eq!(first.len(), 3);
    assert!(first.iter().all(|item| item.node_id.is_none()
        && item.subject_kind == SubjectKind::TemplateRelease));
    assert_eq!(
        first.iter().map(|item| item.subject_id).collect::<Vec<_>>(),
        [releases[4], releases[3], releases[2]]
    );
    assert!(
        lease(&db, campaign).await?.is_empty(),
        "the cluster cap is full"
    );

    finish_item(&db.pool, &first[0], &ItemOutcome::Done).await?;
    let second = lease(&db, campaign).await?;
    assert_eq!(
        second
            .iter()
            .map(|item| item.subject_id)
            .collect::<Vec<_>>(),
        [releases[1]]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_template_item_renews_finishes_and_redrives_under_its_own_kind() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(&db.pool, templates(CampaignSeed::default())).await?;
    pending_releases(&db, campaign, 2).await?;
    let leased = lease(&db, campaign).await?;
    assert_eq!(leased.len(), 2);

    assert!(renew_lease(&Db::from(db.pool.clone()), &leased[0], LEASE).await?);
    assert!(finish_item(&db.pool, &leased[0], &ItemOutcome::Done).await?);
    lapse_leases(&db.pool, campaign).await?;
    assert_eq!(
        redrive_expired(&db.pool, campaign, MAX_ATTEMPTS).await?,
        RedriveReport {
            requeued: 1,
            failed: 0,
            done: 0,
        }
    );
    assert!(!finish_item(&db.pool, &leased[1], &ItemOutcome::Done).await?);
    assert_eq!(
        item_counts(&db.pool, campaign).await?,
        ItemCounts {
            pending: 1,
            done: 1,
            ..ItemCounts::default()
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_template_canary_leases_one_release_and_waits() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            phase: CampaignPhase::Canary,
            per_cluster: 5,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    pending_releases(&db, campaign, 3).await?;
    let canary = lease(&db, campaign).await?;
    assert_eq!(canary.len(), 1);
    assert!(lease(&db, campaign).await?.is_empty());
    finish_item(&db.pool, &canary[0], &ItemOutcome::Done).await?;
    assert!(lease(&db, campaign).await?.is_empty(), "the canary waits");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn completion_ignores_skipped_items_and_raises_the_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(&db.pool, templates(CampaignSeed::default())).await?;
    pending_releases(&db, campaign, 2).await?;
    let leased = lease(&db, campaign).await?;
    finish_item(&db.pool, &leased[0], &ItemOutcome::Done).await?;
    finish_item(
        &db.pool,
        &leased[1],
        &ItemOutcome::Skipped(ItemError::new("the release was deleted")),
    )
    .await?;

    assert!(complete_if_drained(&Db::from(db.pool.clone()), campaign).await?);
    let record = get_record(&db.pool, campaign).await?.expect("exists");
    assert_eq!(record.campaign.phase, CampaignPhase::Completed);
    assert_eq!(record.campaign.generation, 1);
    assert!(record.finished_at.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_restarts_creation_and_gated_completion_check_generation() -> TestResult {
    #[derive(Debug, PartialEq)]
    struct GateErr(bool);
    impl From<DbError> for GateErr {
        fn from(_: DbError) -> Self {
            Self(false)
        }
    }
    struct ProbeGate(usize, Result<bool, ()>);
    impl CompletionGate for ProbeGate {
        type Error = GateErr;
        async fn allow_completion<'a, 'tx>(
            &'a mut self,
            _tx: &'a mut pplx_space_postgres_pool::Tx<'tx>,
        ) -> Result<bool, Self::Error> {
            self.0 += 1;
            self.1.map_err(|()| GateErr(true))
        }
    }

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sdb = Db::from(db.pool.clone());
    let base = NewCampaign {
        kind: CampaignKind::SandboxForceRestarts,
        from: environment(0),
        to: environment(1),
        canary: false,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 2,
        failure_budget: 2,
        include_running: false,
        reason: "force restart".to_owned(),
        created_by: None,
    };
    let c = create_campaign(&sdb, &base).await?;
    assert!(matches!(
        create_campaign(&sdb, &base).await,
        Err(CreateCampaignError::AlreadyUnfinished(id)) if id == c
    ));

    let chg = PhaseChange::default();
    assert_eq!(pause_campaign(&sdb, c, &chg).await?.generation, 1);
    assert_eq!(resume_campaign(&sdb, c, &chg, false).await?.generation, 2);
    let mut g = ProbeGate(0, Ok(true));
    let done = async |exp, g: &mut ProbeGate| complete_if_drained_when(&sdb, c, exp, g).await;
    for bad in [0, 1, 3] {
        assert_eq!((done(bad, &mut g).await, g.0), (Ok(false), 0));
    }
    g.1 = Ok(false);
    assert_eq!((done(2, &mut g).await, g.0), (Ok(false), 1));
    g.1 = Err(());
    assert_eq!(done(2, &mut g).await, Err(GateErr(true)));
    let ph = campaign_phase(&db.pool, c).await?;
    assert_eq!(ph, ("canary".to_owned(), false));
    g.1 = Ok(true);
    assert_eq!(done(2, &mut g).await, Ok(true));
    let rec = get_record(&db.pool, c).await?.expect("exists");
    assert_eq!(
        (rec.campaign.phase, rec.campaign.generation),
        (CampaignPhase::Completed, 3)
    );
    Ok(())
}

async fn insert_template(pool: &PgPool, name: &str, desired_state: &str) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO templates (id, name, visibility, desired_state)
         VALUES ($1, $2, 'generic', $3)"
    ))
    .bind(Uuid::now_v7())
    .bind(name)
    .bind(desired_state)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_template_release(
    pool: &PgPool,
    template_name: &str,
    hash: &str,
    env: Option<EnvironmentReference>,
    created_at_secs_ago: i64,
    with_storage: bool,
) -> TestResult<Uuid> {
    let meta = env.map(|e| serde_json::json!({ "environment": e.to_string() }));
    let id = sqlx::query_scalar::<_, Uuid>(sql!(
        "INSERT INTO template_releases (template_name, type, hash, execution_metadata, created_at)
         VALUES ($1, 'fc', $2, $3, now() - make_interval(secs => $4))
         RETURNING id"
    ))
    .bind(template_name)
    .bind(hash)
    .bind(meta)
    .bind(created_at_secs_ago as f64)
    .fetch_one(pool)
    .await?;
    if with_storage {
        sqlx::query(sql!(
            "INSERT INTO template_release_storage_locations
                 (template_release_id, storage_connection_string)
             VALUES ($1, $2)"
        ))
        .bind(id)
        .bind(format!("s3://bucket/{template_name}/{id}"))
        .execute(pool)
        .await?;
    }
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn template_rolling_and_canary_lease_newest_version_created_at_first_with_cursor_wrap()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    sqlx::query(sql!(
        "DROP INDEX IF EXISTS idx_template_releases_template_name_hash_unique"
    ))
    .execute(&db.pool)
    .await?;
    let e0 = environment(0);
    let e1 = environment(1);
    let e2 = environment(2);
    insert_template(&db.pool, "app", "present").await?;

    // Build 1 (oldest digest, 300s ago) has an early original on e2 and a late
    // e0 row registered 10s ago: its version_created_at is 300s ago (matching
    // catalog.rs), so it must rank OLDER than build 2 (200s ago) and build 3
    // (100s ago) even though its own created_at is newer.
    let h1 = format!("sha256:{}", "11".repeat(32));
    let h1_bare = "11".repeat(32);
    let h2 = format!("sha256:{}", "22".repeat(32));
    let h3 = format!("sha256:{}", "33".repeat(32));
    let _orig_h1 = insert_template_release(&db.pool, "app", &h1_bare, Some(e2), 300, true).await?;
    let r_old_digest_late_row =
        insert_template_release(&db.pool, "app", &h1, Some(e0), 10, true).await?;
    let r_mid = insert_template_release(&db.pool, "app", &h2, Some(e0), 200, true).await?;
    let r_newest = insert_template_release(&db.pool, "app", &h3, Some(e0), 100, true).await?;
    let r_missing = Uuid::now_v7();

    let sdb = Db::from(db.pool.clone());
    let rolling = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: e0,
            to: e1,
            phase: CampaignPhase::Rolling,
            per_cluster: 1,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    let subjects = [r_old_digest_late_row, r_mid, r_newest, r_missing];
    assert_eq!(
        insert_pending(
            &sdb,
            rolling,
            SubjectKind::TemplateRelease,
            &subjects,
            MAX_ATTEMPTS
        )
        .await?,
        4
    );

    // Rolling cursor rotation: newest version_created_at first, missing last, then wrap.
    let expected = [r_newest, r_mid, r_old_digest_late_row, r_missing];
    let mut cursor = None;
    for want in expected {
        let leased = lease_items_after(&sdb, rolling, &mut cursor, LEASE, 8).await?;
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].subject_id, want);
        // Release back to pending so the cursor advances through the ring.
        assert!(
            finish_item(
                &db.pool,
                &leased[0],
                &ItemOutcome::Release(ItemError::new("hold"))
            )
            .await?
        );
    }
    // Wrap back to the newest release.
    let wrapped = lease_items_after(&sdb, rolling, &mut cursor, LEASE, 8).await?;
    assert_eq!(wrapped.len(), 1);
    assert_eq!(wrapped[0].subject_id, r_newest);
    assert!(finish_item(&db.pool, &wrapped[0], &ItemOutcome::Done).await?);

    // Canary: leases newest version_created_at first, prioritizes a started
    // pending item over newer untouched items, and preserves single-item pacing.
    let canary = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: e2,
            to: e1,
            phase: CampaignPhase::Canary,
            per_cluster: 4,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    assert_eq!(
        insert_pending(
            &sdb,
            canary,
            SubjectKind::TemplateRelease,
            &subjects,
            MAX_ATTEMPTS
        )
        .await?,
        4
    );
    let mut canary_cur = None;
    let c1 = lease_items_after(&sdb, canary, &mut canary_cur, LEASE, 8).await?;
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0].subject_id, r_newest);
    // Retry keeps r_newest started; even with cursor at r_newest, canary stays
    // pinned on the started item instead of leasing r_mid.
    assert!(
        finish_item(
            &db.pool,
            &c1[0],
            &ItemOutcome::Retry(ItemError::new("transient"))
        )
        .await?
    );
    let c2 = lease_items_after(&sdb, canary, &mut canary_cur, LEASE, 8).await?;
    assert_eq!(c2.len(), 1);
    assert_eq!(c2[0].subject_id, r_newest);
    assert!(finish_item(&db.pool, &c2[0], &ItemOutcome::Done).await?);
    assert!(
        lease_items_after(&sdb, canary, &mut canary_cur, LEASE, 8)
            .await?
            .is_empty(),
        "canary waits after one item is done"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_rolling_fast_completes_already_twinned_items_without_wave_slots() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    sqlx::query(sql!(
        "DROP INDEX IF EXISTS idx_template_releases_template_name_hash_unique"
    ))
    .execute(&db.pool)
    .await?;
    let e0 = environment(0);
    let e1 = environment(1);
    insert_template(&db.pool, "live", "present").await?;
    insert_template(&db.pool, "gone", "deleting").await?;

    let h_same = format!("sha256:{}", "aa".repeat(32));
    let h_alt_prefixed = format!("sha256:{}", "bb".repeat(32));
    let h_alt_bare = "bb".repeat(32);
    let h_untwinned = format!("sha256:{}", "cc".repeat(32));
    let h_slot_taken = format!("sha256:{}", "dd".repeat(32));
    let h_deleting = format!("sha256:{}", "ee".repeat(32));

    let r_same = insert_template_release(&db.pool, "live", &h_same, Some(e0), 100, true).await?;
    let _tw_same = insert_template_release(&db.pool, "live", &h_same, Some(e1), 50, true).await?;

    let r_alt =
        insert_template_release(&db.pool, "live", &h_alt_prefixed, Some(e0), 90, true).await?;
    let _tw_alt =
        insert_template_release(&db.pool, "live", &h_alt_bare, Some(e1), 40, true).await?;

    let r_untwinned =
        insert_template_release(&db.pool, "live", &h_untwinned, Some(e0), 80, true).await?;

    let r_slot_taken =
        insert_template_release(&db.pool, "live", &h_slot_taken, Some(e0), 70, true).await?;
    // Storage-less occupant in e1 must NOT fast-complete r_slot_taken.
    let _empty_tw =
        insert_template_release(&db.pool, "live", &h_slot_taken, Some(e1), 30, false).await?;

    let r_deleting =
        insert_template_release(&db.pool, "gone", &h_deleting, Some(e0), 60, true).await?;
    let _tw_deleting =
        insert_template_release(&db.pool, "gone", &h_deleting, Some(e1), 20, true).await?;

    let sdb = Db::from(db.pool.clone());
    // Canary must NOT fast-complete already-twinned items to done (would stall canary).
    let canary = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: e0,
            to: e1,
            phase: CampaignPhase::Canary,
            per_cluster: 1,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    assert_eq!(
        insert_pending(
            &sdb,
            canary,
            SubjectKind::TemplateRelease,
            &[r_same, r_untwinned],
            MAX_ATTEMPTS
        )
        .await?,
        2
    );
    assert_eq!(
        fast_complete_twinned_template_items(&sdb, canary, e1, false).await?,
        0,
        "canary phase must not fast-complete items"
    );
    let c_leased = lease(&db, canary).await?;
    assert_eq!(c_leased.len(), 1);
    assert_eq!(c_leased[0].subject_id, r_untwinned);
    assert_eq!(item_counts(&db.pool, canary).await?.done, 0);
    abort_campaign(&sdb, canary, &PhaseChange::default()).await?;
    // Clear the aborted canary's in-flight lease so rolling can lease r_untwinned.
    lapse_leases(&db.pool, canary).await?;
    release_lapsed_in_finished(&db.pool).await?;

    // Rolling fast-completes r_same and r_alt to done with attempts = 0 without
    // taking wave slots, and immediately leases the 3 remaining items.
    let rolling = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: e0,
            to: e1,
            phase: CampaignPhase::Rolling,
            per_cluster: 3,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    assert_eq!(
        insert_pending(
            &sdb,
            rolling,
            SubjectKind::TemplateRelease,
            &[r_same, r_alt, r_untwinned, r_slot_taken, r_deleting],
            MAX_ATTEMPTS
        )
        .await?,
        5
    );
    let leased = lease(&db, rolling).await?;
    assert_eq!(
        leased.iter().map(|i| i.subject_id).collect::<Vec<_>>(),
        [r_deleting, r_slot_taken, r_untwinned]
    );
    assert_eq!(
        item_counts(&db.pool, rolling).await?,
        ItemCounts {
            in_flight: 3,
            done: 2,
            ..ItemCounts::default()
        }
    );
    for fast_done in [r_same, r_alt] {
        let row = test_support::item(&db.pool, rolling, fast_done)
            .await?
            .expect("item exists");
        assert_eq!((row.phase.as_str(), row.attempts), ("done", 0));
    }

    // Explicit fast_complete_twinned_template_items with to_includes_unbound=true
    // handles rollback campaigns toward an initial environment with unbound originals.
    let h_unbound = format!("sha256:{}", "ff".repeat(32));
    let _unbound_e0 =
        insert_template_release(&db.pool, "live", &h_unbound, None, 200, true).await?;
    let r_e1 = insert_template_release(&db.pool, "live", &h_unbound, Some(e1), 50, true).await?;
    let rollback = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: e1,
            to: e0,
            phase: CampaignPhase::Rolling,
            per_cluster: 1,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    assert_eq!(
        insert_pending(
            &sdb,
            rollback,
            SubjectKind::TemplateRelease,
            &[r_e1],
            MAX_ATTEMPTS
        )
        .await?,
        1
    );
    // Losing guard: mismatched target environment does nothing.
    assert_eq!(
        fast_complete_twinned_template_items(&sdb, rollback, e1, true).await?,
        0
    );
    assert_eq!(
        test_support::item(&db.pool, rollback, r_e1)
            .await?
            .expect("item exists")
            .phase,
        "pending"
    );
    // Winning case on rolling rollback campaign.
    assert_eq!(
        fast_complete_twinned_template_items(&sdb, rollback, e0, true).await?,
        1
    );
    let row = test_support::item(&db.pool, rollback, r_e1)
        .await?
        .expect("item exists");
    assert_eq!((row.phase.as_str(), row.attempts), ("done", 0));

    // Failure budget reached: neither lease_items nor fast_complete_twinned_template_items
    // mutates pending items.
    let budgeted = insert_campaign(
        &db.pool,
        templates(CampaignSeed {
            from: environment(2),
            to: e1,
            phase: CampaignPhase::Rolling,
            per_cluster: 2,
            failure_budget: 1,
            ..CampaignSeed::default()
        }),
    )
    .await?;
    let failed_id = Uuid::now_v7();
    assert_eq!(
        insert_pending(
            &sdb,
            budgeted,
            SubjectKind::TemplateRelease,
            &[failed_id, r_same],
            MAX_ATTEMPTS
        )
        .await?,
        2
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items SET phase = 'failed', attempts = 1
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(budgeted)
    .bind(failed_id)
    .execute(&db.pool)
    .await?;
    assert!(lease(&db, budgeted).await?.is_empty());
    assert_eq!(
        fast_complete_twinned_template_items(&sdb, budgeted, e1, false).await?,
        0
    );
    assert_eq!(
        test_support::item(&db.pool, budgeted, r_same)
            .await?
            .expect("item exists")
            .phase,
        "pending"
    );
    Ok(())
}
