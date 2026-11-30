//! What each item's upgrade does: which sandboxes are moved, stopped first,
//! skipped or released, and how the dispatcher's answers are recorded.

use super::*;

#[tokio::test(flavor = "current_thread")]
async fn stopped_sandboxes_on_the_source_are_upgraded_within_the_caps_and_the_campaign_completes()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 1,
            per_cluster: 2,
            ..seed()
        },
    )
    .await?;
    let busy = node(&db.pool).await?;
    let quiet = node(&db.pool).await?;
    let mut expected = Vec::new();
    for node in [busy, busy, busy, quiet, quiet] {
        expected.push(stopped_on_source(&db.pool, node).await?);
    }
    expected.sort();
    // Not this campaign's: another environment, a running sandbox it doesn't
    // take, and another substrate's sandbox.
    insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        quiet,
        Published::Bound(environment(7)),
    )
    .await?;
    insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Started,
        quiet,
        Published::Bound(source()),
    )
    .await?;
    insert_sandbox(
        &db.pool,
        SubstrateKind::Space,
        SandboxLifecycle::Stopped,
        quiet,
        Published::Bound(source()),
    )
    .await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    // Each tick waits out its dispatches, so what it leases is the caps'
    // whole effect: two at a time, one per node. The busy node's three
    // sandboxes take a tick each, and the next tick's pass, which starts
    // with nothing open, completes the drained campaign.
    let mut leased = Vec::new();
    for _ in 0..4 {
        leased.push(tick(&reconciler).await.leased);
    }
    assert_eq!(leased, vec![2, 2, 1, 0], "cluster cap 2, node cap 1");

    assert_eq!(campaign_phase(&db.pool, campaign).await?, "completed");
    assert_eq!(dispatcher.upgraded(), expected);
    assert_eq!(
        dispatcher.state().upgrades,
        vec![(source(), target()); 5],
        "every upgrade is guarded on the campaign's source and asked for its target"
    );
    assert_eq!(
        counts(&db.pool, campaign).await?,
        ItemCounts {
            done: 5,
            ..ItemCounts::default()
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn running_and_paused_sandboxes_move_only_when_asked_and_their_source_is_blocked()
-> TestResult {
    for (state, include_running, takes_running) in [
        (RuntimeEnvironmentState::Blocked, true, true),
        (RuntimeEnvironmentState::Blocked, false, false),
        (RuntimeEnvironmentState::Deprecated, true, false),
    ] {
        let Some(db) = test_db().await? else {
            return Ok(());
        };
        seed_policy(&db.pool, state, true).await?;
        let campaign = insert_campaign(
            &db.pool,
            CampaignSeed {
                include_running,
                ..seed()
            },
        )
        .await?;
        let node = node(&db.pool).await?;
        let stopped = stopped_on_source(&db.pool, node).await?;
        let mut residents = Vec::new();
        for lifecycle in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
            residents.push(
                insert_sandbox(&db.pool, K8S, lifecycle, node, Published::Bound(source())).await?,
            );
        }
        let dispatcher = FakeDispatcher::default();
        let reconciler = reconciler(&db.pool, dispatcher.clone());

        tick_until_finished(&reconciler, &db.pool, campaign, 5).await?;

        let calls = dispatcher.calls();
        assert!(
            calls.contains(&Call::Upgrade(stopped)),
            "{state} {include_running}"
        );
        assert!(!calls.contains(&Call::Stop(stopped)));
        for resident in residents {
            let stop = calls.iter().position(|call| *call == Call::Stop(resident));
            let upgrade = calls
                .iter()
                .position(|call| *call == Call::Upgrade(resident));
            if takes_running {
                assert!(stop < upgrade && stop.is_some(), "stopped, then upgraded");
                assert!(
                    dispatcher
                        .state()
                        .stops
                        .iter()
                        .all(|guard| *guard == (source(), target())),
                    "every stop is guarded on the campaign's source and its consent to the target"
                );
            } else {
                assert_eq!((stop, upgrade), (None, None), "{state} {include_running}");
            }
        }
        assert_eq!(campaign_phase(&db.pool, campaign).await?, "completed");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn dispatch_errors_retry_until_the_attempts_run_out_or_fail_the_item() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    let flaky = stopped_on_source(&db.pool, node).await?;
    let recovers = stopped_on_source(&db.pool, node).await?;
    let broken = stopped_on_source(&db.pool, node).await?;
    let dispatcher = FakeDispatcher::default();
    let busy = || {
        Err(DispatchError::Retryable(
            "another upgrade step is running".to_owned(),
        ))
    };
    dispatcher.script(flaky, vec![busy(); MAX_ATTEMPTS as usize]);
    dispatcher.script(recovers, vec![busy(), Ok(StoppedUpgrade::AlreadyOnTarget)]);
    dispatcher.script(
        broken,
        vec![Err(DispatchError::Failed("the boot failed".to_owned()))],
    );
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    for _ in 0..MAX_ATTEMPTS + 1 {
        tick(&reconciler).await;
    }

    assert_eq!(
        item(&db.pool, campaign, flaky).await?,
        (
            "failed".to_owned(),
            Some("another upgrade step is running (gave up after 5 attempts)".to_owned()),
            MAX_ATTEMPTS as i64
        )
    );
    assert_eq!(item(&db.pool, campaign, recovers).await?.0, "done");
    assert_eq!(
        item(&db.pool, campaign, broken).await?,
        ("failed".to_owned(), Some("the boot failed".to_owned()), 1),
        "a failed upgrade isn't retried"
    );
    assert_eq!(
        dispatcher
            .upgraded()
            .iter()
            .filter(|sandbox| **sandbox == flaky)
            .count(),
        MAX_ATTEMPTS as usize
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandboxes_that_changed_since_they_were_found_are_skipped() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    let deleted = stopped_on_source(&db.pool, node).await?;
    let restarted = stopped_on_source(&db.pool, node).await?;
    let starting = stopped_on_source(&db.pool, node).await?;
    let not_moved = stopped_on_source(&db.pool, node).await?;
    // Mid-transition, but no longer on either end of the campaign.
    let elsewhere_stopping = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Bound(environment(9)),
    )
    .await?;
    record(
        &db.pool,
        campaign,
        &[deleted, restarted, starting, not_moved, elsewhere_stopping],
    )
    .await?;
    set_lifecycle(&db.pool, elsewhere_stopping, "stopping").await?;
    // Deleted as the API deletes: the row is kept, marked `deleted`.
    set_lifecycle(&db.pool, deleted, "deleted").await?;
    set_lifecycle(&db.pool, restarted, "started").await?;
    set_lifecycle(&db.pool, starting, "starting").await?;
    let dispatcher = FakeDispatcher::default();
    dispatcher.script(
        not_moved,
        vec![Ok(StoppedUpgrade::NotMoved(
            "the environment is allowed again".to_owned(),
        ))],
    );
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    tick(&reconciler).await;

    assert_eq!(
        item(&db.pool, campaign, deleted).await?,
        (
            "skipped".to_owned(),
            Some("the sandbox was deleted".to_owned()),
            1
        )
    );
    assert_eq!(
        item(&db.pool, campaign, restarted).await?.1.as_deref(),
        Some("the sandbox is started, and this campaign moves only stopped sandboxes")
    );
    assert_eq!(
        item(&db.pool, campaign, starting).await?,
        (
            "skipped".to_owned(),
            Some("the sandbox is starting; a later pass finds it again once it settles".to_owned()),
            1
        ),
        "a sandbox mid-transition spends an attempt and holds no lease"
    );
    assert_eq!(
        item(&db.pool, campaign, elsewhere_stopping).await?.0,
        "skipped"
    );
    assert_eq!(
        item(&db.pool, campaign, not_moved).await?,
        (
            "skipped".to_owned(),
            Some("the environment is allowed again".to_owned()),
            1
        )
    );
    assert_eq!(dispatcher.upgraded(), vec![not_moved]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_running_sandbox_is_stopped_only_while_it_and_the_policy_still_call_for_it() -> TestResult
{
    for (state, published, reason) in [
        // Found running; a restart since has cold-booted it onto the target.
        (
            RuntimeEnvironmentState::Blocked,
            target(),
            NO_LONGER_ON_SOURCE,
        ),
        // Still on the source, but the source is no longer blocked, so
        // nothing consents to losing its memory.
        (
            RuntimeEnvironmentState::Deprecated,
            source(),
            POLICY_STOPPED_MOVING_RUNNING,
        ),
    ] {
        let Some(db) = test_db().await? else {
            return Ok(());
        };
        seed_policy(&db.pool, state, true).await?;
        let campaign = insert_campaign(
            &db.pool,
            CampaignSeed {
                include_running: true,
                ..seed()
            },
        )
        .await?;
        let node = node(&db.pool).await?;
        let sandbox = insert_sandbox(
            &db.pool,
            K8S,
            SandboxLifecycle::Started,
            node,
            Published::Bound(published),
        )
        .await?;
        record(&db.pool, campaign, &[sandbox]).await?;
        let dispatcher = FakeDispatcher::default();
        let reconciler = reconciler(&db.pool, dispatcher.clone());

        tick(&reconciler).await;

        assert_eq!(dispatcher.calls(), Vec::new(), "{state}: nothing stopped");
        assert_eq!(
            item(&db.pool, campaign, sandbox).await?,
            ("skipped".to_owned(), Some(reason.to_owned()), 1),
            "{state}"
        );
    }

    // A temporary campaign hold (`Allowed` or missing catalog edge) between
    // leasing a running item on its final attempt and `may_stop` releases
    // without burning the attempt, so restoring `Blocked` + edge still moves it.
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Blocked, true).await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            include_running: true,
            ..seed()
        },
    )
    .await?;
    let node = node(&db.pool).await?;
    let sandbox = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Started,
        node,
        Published::Bound(source()),
    )
    .await?;
    record(&db.pool, campaign, &[sandbox]).await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = $3
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(sandbox)
    .bind(i64::try_from(super::super::super::MAX_ATTEMPTS - 1)?)
    .execute(&db.pool)
    .await?;
    let leased = store::lease_items(
        &store_db(&db.pool),
        campaign,
        std::time::Duration::from_secs(30),
        1,
    )
    .await?
    .pop()
    .expect("leased final attempt");
    let mut tx = db.pool.begin().await?;
    pplx_space_runtime_environment_policy_store::set_environment_state(
        &mut *tx,
        source(),
        RuntimeEnvironmentState::Allowed,
        &change(),
    )
    .await?;
    tx.commit().await?;
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|row| row.id == campaign)
        .expect("campaign");
    let dispatcher = FakeDispatcher::default().persisting(db.pool.clone());
    let driver = SandboxDriver::new(db.pool.clone(), K8S, dispatcher.clone());
    let outcome = driver.upgrade(&campaign_row, &leased).await;
    assert!(
        dispatcher.calls().is_empty(),
        "releasing while source is re-allowed must not dispatch onto the sandbox"
    );
    assert_eq!(
        outcome,
        super::super::super::ItemOutcome::Release(
            pplx_space_runtime_upgrade_campaign_store::ItemError::new(
                POLICY_STOPPED_MOVING_RUNNING
            )
        )
    );
    assert!(store::finish_item(&db.pool, &leased, &outcome).await?);
    assert_eq!(
        item(&db.pool, campaign, sandbox).await?,
        (
            "pending".to_owned(),
            Some(format!(
                "before fresh run started: {POLICY_STOPPED_MOVING_RUNNING}"
            )),
            i64::try_from(super::super::super::MAX_ATTEMPTS - 1)?
        )
    );
    let mut tx = db.pool.begin().await?;
    pplx_space_runtime_environment_policy_store::set_environment_state(
        &mut *tx,
        source(),
        RuntimeEnvironmentState::Blocked,
        &change(),
    )
    .await?;
    tx.commit().await?;
    let reconciler = reconciler(&db.pool, dispatcher);
    tick(&reconciler).await;
    assert_eq!(
        item(&db.pool, campaign, sandbox).await?,
        (
            "done".to_owned(),
            None,
            i64::try_from(super::super::super::MAX_ATTEMPTS)?
        )
    );

    // Likewise for `upgrade_stopped`: if the certified catalog upgrade edge to
    // `target` disappears between leasing a stopped source item on its final
    // attempt and admitting the stopped upgrade, `StoppedUpgrade::Held`
    // releases without spending that final attempt, so restoring the catalog
    // edge still completes the upgrade.
    let Some(stopped_db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&stopped_db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let stopped_campaign = insert_campaign(&stopped_db.pool, seed()).await?;
    let stopped_node = super::node(&stopped_db.pool).await?;
    let stopped_sandbox = stopped_on_source(&stopped_db.pool, stopped_node).await?;
    record(&stopped_db.pool, stopped_campaign, &[stopped_sandbox]).await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = $3
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(stopped_campaign)
    .bind(stopped_sandbox)
    .bind(i64::try_from(super::super::super::MAX_ATTEMPTS - 1)?)
    .execute(&stopped_db.pool)
    .await?;
    let stopped_leased = store::lease_items(
        &store_db(&stopped_db.pool),
        stopped_campaign,
        std::time::Duration::from_secs(30),
        1,
    )
    .await?
    .pop()
    .expect("leased stopped final attempt");
    sqlx::query(sql!(
        "UPDATE runtime_environments
         SET upgrade_edges = '{}'
         WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .execute(&stopped_db.pool)
    .await?;
    let stopped_campaign_row = store::list_unfinished(&stopped_db.pool)
        .await?
        .into_iter()
        .find(|row| row.id == stopped_campaign)
        .expect("stopped campaign");
    let stopped_dispatcher = FakeDispatcher::default().persisting(stopped_db.pool.clone());
    let stopped_driver =
        SandboxDriver::new(stopped_db.pool.clone(), K8S, stopped_dispatcher.clone());
    let stopped_outcome = stopped_driver
        .upgrade(&stopped_campaign_row, &stopped_leased)
        .await;
    assert!(matches!(
        stopped_outcome,
        super::super::super::ItemOutcome::Release(_)
    ));
    assert!(store::finish_item(&stopped_db.pool, &stopped_leased, &stopped_outcome).await?);
    assert_eq!(
        item(&stopped_db.pool, stopped_campaign, stopped_sandbox)
            .await?
            .2,
        i64::try_from(super::super::super::MAX_ATTEMPTS - 1)?
    );
    let held_env: Option<String> = sqlx::query_scalar(sql!(
        "SELECT execution_metadata ->> 'environment'
         FROM sandbox_observed_states
         WHERE sandbox_id = $1"
    ))
    .bind(stopped_sandbox)
    .fetch_one(&stopped_db.pool)
    .await?;
    assert_eq!(
        held_env,
        Some(source().to_string()),
        "held stopped upgrade must leave persisted execution_metadata on source"
    );
    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = $2 WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .bind(vec![target().to_string()])
    .execute(&stopped_db.pool)
    .await?;
    let stopped_reconciler = super::reconciler(&stopped_db.pool, stopped_dispatcher);
    tick(&stopped_reconciler).await;
    assert_eq!(
        item(&stopped_db.pool, stopped_campaign, stopped_sandbox).await?,
        (
            "done".to_owned(),
            None,
            i64::try_from(super::super::super::MAX_ATTEMPTS)?
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stop_the_substrate_declines_skips_the_item_without_an_upgrade() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Blocked, true).await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            include_running: true,
            ..seed()
        },
    )
    .await?;
    let node = node(&db.pool).await?;
    let sandbox = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Started,
        node,
        Published::Bound(source()),
    )
    .await?;
    let dispatcher = FakeDispatcher::default();
    dispatcher.state().stop_script.insert(
        sandbox,
        GuardedStop::Declined("restarted on another environment".to_owned()),
    );
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    tick(&reconciler).await;

    assert_eq!(dispatcher.calls(), vec![Call::Stop(sandbox)]);
    assert_eq!(
        item(&db.pool, campaign, sandbox).await?,
        (
            "skipped".to_owned(),
            Some("restarted on another environment".to_owned()),
            1
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stopped_sandbox_goes_to_the_upgrade_only_on_the_campaigns_source_or_target() -> TestResult
{
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    // Found on the source; a start and stop since left it elsewhere.
    let elsewhere = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Bound(environment(9)),
    )
    .await?;
    // An earlier lease's upgrade published the target, and the upgrade
    // finishes it.
    let on_target = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Bound(target()),
    )
    .await?;
    record(&db.pool, campaign, &[elsewhere, on_target]).await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    tick(&reconciler).await;

    assert_eq!(dispatcher.calls(), vec![Call::Upgrade(on_target)]);
    assert_eq!(item(&db.pool, campaign, on_target).await?.0, "done");
    assert_eq!(
        item(&db.pool, campaign, elsewhere).await?,
        ("skipped".to_owned(), Some(ON_NEITHER_END.to_owned()), 1)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_publish_without_an_execution_is_attributed_nowhere() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    // The source carries the initial Firecracker versions, which the legacy
    // rule attributes unbound executions to. Keep `canary` phase with one
    // completed canary item so settled scans with zero new subjects wait for
    // `:resume` instead of completing the campaign before both
    // `legacy_unbound_allowed` settings and post-lease `upgrade` run.
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            phase: CampaignPhase::Canary,
            ..seed()
        },
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (
             campaign_id, subject_kind, subject_id, phase, attempts
         )
         VALUES ($1, 'sandbox', $2, 'done', 1)"
    ))
    .bind(campaign)
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;
    let node = node(&db.pool).await?;
    let empty = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Nothing,
    )
    .await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    let mut tx = db.pool.begin().await?;
    pplx_space_runtime_environment_policy_store::set_legacy_unbound_allowed(
        &mut *tx,
        true,
        &change(),
    )
    .await?;
    tx.commit().await?;

    let allowed_scan = tick(&reconciler).await;
    assert_eq!(
        (
            allowed_scan.inserted,
            allowed_scan.leased,
            allowed_scan.completed.is_empty(),
        ),
        (0, 0, true),
        "discovery skips an empty publish when legacy_unbound_allowed is true"
    );

    let mut tx = db.pool.begin().await?;
    pplx_space_runtime_environment_policy_store::set_legacy_unbound_allowed(
        &mut *tx,
        false,
        &change(),
    )
    .await?;
    tx.commit().await?;

    let disallowed_scan = tick(&reconciler).await;
    assert_eq!(
        (
            disallowed_scan.inserted,
            disallowed_scan.leased,
            disallowed_scan.completed.is_empty(),
        ),
        (0, 0, true),
        "discovery skips an empty publish when legacy_unbound_allowed is false"
    );

    // Resume into `rolling` and record `empty` as if found before its publish
    // lost the execution.
    store::resume_campaign(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        campaign,
        &store::PhaseChange::default(),
        false,
    )
    .await?;
    record(&db.pool, campaign, &[empty]).await?;
    let report = tick(&reconciler).await;

    assert_eq!(
        report.inserted, 0,
        "already recorded, so nothing new is inserted"
    );
    assert_eq!(dispatcher.calls(), Vec::new(), "not upgraded");
    assert_eq!(
        item(&db.pool, campaign, empty).await?,
        ("skipped".to_owned(), Some(ON_NEITHER_END.to_owned()), 1)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreachable_node_with_fresh_evidence_gets_no_dispatch() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    upsert_snapshot(
        &db.pool,
        node,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    let sandbox = stopped_on_source(&db.pool, node).await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    for _ in 0..3 {
        tick(&reconciler).await;
    }

    assert_eq!(dispatcher.calls(), Vec::new());
    assert_eq!(item(&db.pool, campaign, sandbox).await?.0, "pending");
    assert_eq!(
        campaign_phase(&db.pool, campaign).await?,
        "rolling",
        "the sandbox still on the source holds the campaign open"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_sandbox_stuck_mid_transition_doesnt_hold_the_canary() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            phase: CampaignPhase::Canary,
            ..seed()
        },
    )
    .await?;
    let node = node(&db.pool).await?;
    let mut sandboxes = vec![
        stopped_on_source(&db.pool, node).await?,
        stopped_on_source(&db.pool, node).await?,
    ];
    sandboxes.sort();
    // Both found while stopped. The canary leases in id order, so the one
    // that gets stuck mid-transition comes first.
    record(&db.pool, campaign, &sandboxes).await?;
    let (stuck, other) = (sandboxes[0], sandboxes[1]);
    set_lifecycle(&db.pool, stuck, "stopping").await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    for _ in 0..3 {
        tick(&reconciler).await;
    }

    assert_eq!(dispatcher.upgraded(), vec![other]);
    assert_eq!(item(&db.pool, campaign, other).await?.0, "done");
    assert_eq!(item(&db.pool, campaign, stuck).await?.0, "skipped");
    assert_eq!(
        campaign_phase(&db.pool, campaign).await?,
        "canary",
        "the canary moved a sandbox and waits for an operator's resume"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_sandbox_settling_on_the_target_is_retried_until_its_upgrade_finishes() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    // An earlier lease's upgrade published the target and is still stopping
    // the sandbox; no pass finds a sandbox on the target again.
    let sandbox = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Bound(target()),
    )
    .await?;
    record(&db.pool, campaign, &[sandbox]).await?;
    set_lifecycle(&db.pool, sandbox, "stopping").await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    tick(&reconciler).await;
    assert_eq!(
        item(&db.pool, campaign, sandbox).await?,
        (
            "pending".to_owned(),
            Some(
                "the sandbox is stopping on the campaign's target; retrying once it settles"
                    .to_owned()
            ),
            1
        ),
        "retried, not skipped"
    );
    assert!(dispatcher.calls().is_empty());

    // Settled, the next lease hands it to the upgrade, which finishes it.
    set_lifecycle(&db.pool, sandbox, "stopped").await?;
    tick_until_finished(&reconciler, &db.pool, campaign, 5).await?;
    assert_eq!(dispatcher.calls(), vec![Call::Upgrade(sandbox)]);
    assert_eq!(item(&db.pool, campaign, sandbox).await?.0, "done");
    assert_eq!(campaign_phase(&db.pool, campaign).await?, "completed");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stranded_sandboxes_campaign_finishes_stopped_items_already_published_on_target()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    // `moves == false`: `source()` is blocked, `target()` is default, and the
    // certified upgrade edge was removed after an earlier lease already
    // published `on_target_stopped` under `target()`.
    seed_policy(&db.pool, RuntimeEnvironmentState::Blocked, false).await?;
    let campaign = insert_campaign(&db.pool, seed()).await?;
    let node = node(&db.pool).await?;
    let still_on_source = stopped_on_source(&db.pool, node).await?;
    let on_target_stopped = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Stopped,
        node,
        Published::Bound(target()),
    )
    .await?;
    record(&db.pool, campaign, &[still_on_source, on_target_stopped]).await?;
    let dispatcher = FakeDispatcher::default();
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    let report = tick(&reconciler).await;
    assert_eq!(
        report.leased, 1,
        "only the target-published stopped item is leased while !plan.moves"
    );
    assert_eq!(dispatcher.calls(), vec![Call::Upgrade(on_target_stopped)]);
    assert_eq!(item(&db.pool, campaign, on_target_stopped).await?.0, "done");
    assert_eq!(
        item(&db.pool, campaign, still_on_source).await?,
        ("pending".to_owned(), None, 0),
        "source-side stopped items remain pending while the campaign is stranded"
    );
    assert_eq!(campaign_phase(&db.pool, campaign).await?, "rolling");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn switching_default_environment_right_before_stop_holds_without_stopping() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Blocked, true).await?;
    let third = environment(3);
    sqlx::query(sql!(
        "INSERT INTO runtime_environments (
             environment_ref, runtime, runtime_version, version_sort_key,
             kernel_version, state_format_name, state_format_version, upgrade_edges
         )
         VALUES ($1, 'firecracker', '1.18.0', '{1}', '6.1.155', 'firecracker-snapshot', '13.0.0', '{}')"
    ))
    .bind(third.to_string())
    .execute(&db.pool)
    .await?;
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            include_running: true,
            ..seed()
        },
    )
    .await?;
    let node = node(&db.pool).await?;
    let running = insert_sandbox(
        &db.pool,
        K8S,
        SandboxLifecycle::Started,
        node,
        Published::Bound(source()),
    )
    .await?;
    record(&db.pool, campaign, &[running]).await?;

    let dispatcher = FakeDispatcher::default().persisting(db.pool.clone());
    dispatcher
        .state()
        .set_default_before_stop
        .insert(running, third);
    let reconciler = reconciler(&db.pool, dispatcher.clone());

    tick(&reconciler).await;
    assert_eq!(dispatcher.calls(), vec![Call::Stop(running)]);
    assert_eq!(
        item(&db.pool, campaign, running).await?,
        (
            "pending".to_owned(),
            Some(POLICY_STOPPED_MOVING_RUNNING.to_owned()),
            0
        ),
        "default shift away from target right before stop holds without charging an attempt"
    );
    let subject = store::subject_sandbox(&db.pool, running)
        .await?
        .expect("running sandbox remains present");
    assert_eq!(subject.lifecycle, SandboxLifecycle::Started.as_str());

    // Restore `default_environment = target()` and exercise the later window
    // between the pre-RPC `stop_claim_refusal` check and node stop admission on
    // a source-bound sandbox: `same_source_episode` still holds, so node
    // admission must recheck `stop_claim_refusal` and hold without admitting or
    // stopping the sandbox.
    {
        let mut tx = db.pool.begin().await?;
        pplx_space_runtime_environment_policy_store::set_default(&mut *tx, target(), &change())
            .await?;
        tx.commit().await?;
    }
    dispatcher
        .state()
        .set_default_before_stop_admission
        .insert(running, third);
    tick(&reconciler).await;
    assert_eq!(
        dispatcher.calls(),
        vec![Call::Stop(running), Call::Stop(running)]
    );
    assert_eq!(
        item(&db.pool, campaign, running).await?,
        (
            "pending".to_owned(),
            Some(POLICY_STOPPED_MOVING_RUNNING.to_owned()),
            0
        ),
        "default shift away from target right before node stop admission holds without charging an attempt"
    );
    assert!(
        !dispatcher
            .state()
            .node_admitted_campaign_stops
            .contains_key(&(campaign, running)),
        "held pre-admission default shift must not admit the campaign stop"
    );
    let after_admission_hold = store::subject_sandbox(&db.pool, running)
        .await?
        .expect("running sandbox remains present after admission hold");
    assert_eq!(
        after_admission_hold.lifecycle,
        SandboxLifecycle::Started.as_str()
    );
    Ok(())
}
