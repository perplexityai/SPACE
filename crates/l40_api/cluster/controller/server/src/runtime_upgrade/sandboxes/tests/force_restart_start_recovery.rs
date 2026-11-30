//! Regression coverage for `sandbox_force_restarts` start-claim recovery,
//! lease-fenced target-start receipts, and `TargetStart::NotOnTarget` vs
//! `TargetStart::Declined` recovery.

use std::collections::HashMap;
use std::time::Duration;

use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_runtime_upgrade_campaign_store::{self as store, SubjectKind};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::super::force_restarts::POLICY_STOPPED_FORCE_RESTARTING;
use super::*;

pub(super) async fn insert_no_canary_force_restart_campaign(
    pool: &PgPool,
) -> TestResult<CampaignId> {
    Ok(store::create_campaign(
        &store_db(pool),
        &store::NewCampaign {
            kind: CampaignKind::SandboxForceRestarts,
            from: source(),
            to: target(),
            canary: false,
            max_in_flight_per_node: 5,
            max_in_flight_per_cluster: 5,
            failure_budget: 5,
            include_running: false,
            reason: "force restart start recovery test".to_owned(),
            created_by: None,
        },
    )
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn undispatched_starting_recovers_and_completes_while_dispatched_starting_waits_for_node()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;
    let node_b = node(&db.pool).await?;

    let canary_done = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let undispatched = resident_on_source(&db.pool, SandboxLifecycle::Created, host).await?;
    let dispatched = resident_on_source(&db.pool, SandboxLifecycle::Created, node_b).await?;
    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;

    let nodes = HashMap::from([
        (canary_done, host),
        (undispatched, host),
        (dispatched, node_b),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());
    dispatcher
        .state()
        .undispatched_start_deadline_advances
        .insert(undispatched, Duration::from_secs(35));
    dispatcher
        .state()
        .post_claim_start_deadline_advances
        .insert(dispatched, Duration::from_secs(35));

    let controller = force_restart_reconciler(&db.pool, dispatcher.clone(), memory.clone());
    tick(&controller).await;
    assert_eq!(item(&db.pool, campaign, canary_done).await?.0, "done");

    let make_deadline_controller = || {
        Reconciler::new(
            db.pool.clone(),
            Drivers::default().with(SandboxForceRestartDriver::new(
                db.pool.clone(),
                K8S,
                dispatcher.clone(),
                memory.clone(),
            )),
            ReconcilerConfig {
                enabled: true,
                lease: Duration::from_secs(300),
                item_deadline: Duration::from_secs(30),
                ..ReconcilerConfig::default()
            },
        )
    };

    // 1. `undispatched` stops, claims `'stopped' -> 'starting'`, records
    //    `StartingOnTarget`, and cancels on deadline BEFORE node dispatch.
    //    `finish_item(Failed)` keeps the item in `pending` so recovery runs
    //    automatically without manual operator intervention.
    set_lifecycle(&db.pool, undispatched, SandboxLifecycle::Started.as_str()).await?;
    tick(&make_deadline_controller()).await;
    assert_eq!(
        item(&db.pool, campaign, undispatched).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: the upgrade didn't finish within 30s".to_owned()),
            1,
        )
    );
    assert!(matches!(
        dispatcher.recorded_stop(campaign, undispatched),
        Some(RecordedStop::StartingOnTarget(_))
    ));
    assert!(
        !dispatcher
            .state()
            .node_dispatched_campaign_starts
            .contains_key(&(campaign, undispatched))
    );
    assert_eq!(
        store::subject_sandbox(&db.pool, undispatched)
            .await?
            .expect("undispatched sandbox")
            .lifecycle,
        "starting"
    );

    // 2. Temporarily mark `host` unreachable while `dispatched` on `node_b`
    //    stops, claims `'stopped' -> 'starting'`, dispatches the node start RPC,
    //    and cancels on deadline while the node boot is in flight.
    upsert_snapshot(
        &db.pool,
        host,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    set_lifecycle(&db.pool, dispatched, SandboxLifecycle::Started.as_str()).await?;
    tick(&make_deadline_controller()).await;
    assert_eq!(
        item(&db.pool, campaign, dispatched).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: the upgrade didn't finish within 30s".to_owned()),
            1,
        )
    );
    assert!(
        dispatcher
            .state()
            .node_dispatched_campaign_starts
            .contains_key(&(campaign, dispatched))
    );
    upsert_snapshot(&db.pool, host, SnapshotSeed::default()).await?;

    // 3. Drop the catalog upgrade edge so the campaign enters `Plan::Stranded`
    //    and mark `node_b` unreachable: `undispatched` (automatically `pending`
    //    and still `'starting'` on `source()` on reachable `host`) is selected
    //    via `starting_on_target`, rolls `'starting'` back to `'stopped'`,
    //    clears `starting_on_target`, and releases without re-spinning on a
    //    second stranded tick, while `dispatched` on unreachable `node_b` waits
    //    without burning attempts. Restoring `node_b` + the catalog edge lets
    //    `undispatched` finish booting onto `target()` (`done`).
    upsert_snapshot(
        &db.pool,
        node_b,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE runtime_environments
         SET upgrade_edges = '{}'
         WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .execute(&db.pool)
    .await?;

    tick(&controller).await;
    assert_eq!(
        store::subject_sandbox(&db.pool, undispatched)
            .await?
            .expect("undispatched sandbox rolled back under stranded plan")
            .lifecycle,
        "stopped"
    );
    assert!(matches!(
        dispatcher.recorded_stop(campaign, undispatched),
        Some(RecordedStop::Stopped(_))
    ));
    let undispatched_after_first_stranded_tick = item(&db.pool, campaign, undispatched).await?;
    assert_eq!(
        undispatched_after_first_stranded_tick.0, "pending",
        "undispatched starting rollback under Stranded must release until catalog edge returns"
    );
    assert_eq!(
        item(&db.pool, campaign, dispatched).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: the upgrade didn't finish within 30s".to_owned()),
            1,
        ),
        "dispatched starting sandbox on unreachable node_b must wait without burning attempts"
    );

    let calls_before_second_stranded_tick = dispatcher.state().calls.len();
    let second_stranded_tick = tick(&controller).await;
    assert_eq!(
        second_stranded_tick.leased, 0,
        "cleared starting_on_target must lease zero items on the second stranded tick"
    );
    assert_eq!(
        dispatcher.state().calls.len(),
        calls_before_second_stranded_tick,
        "cleared starting_on_target must prevent re-selecting rolled-back stopped sandbox while Stranded"
    );
    assert_eq!(
        item(&db.pool, campaign, undispatched).await?,
        undispatched_after_first_stranded_tick,
        "second stranded tick must leave undispatched phase, last_error, and attempts unchanged"
    );

    upsert_snapshot(&db.pool, node_b, SnapshotSeed::default()).await?;
    sqlx::query(sql!(
        "UPDATE runtime_environments
         SET upgrade_edges = ARRAY[$2]
         WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .bind(target().to_string())
    .execute(&db.pool)
    .await?;

    tick(&controller).await;

    assert_eq!(
        item(&db.pool, campaign, undispatched).await?,
        ("done".to_owned(), None, 2),
        "undispatched `'starting'` sandbox must roll back to `'stopped'` and finish booting onto target"
    );
    let undispatched_after = store::subject_sandbox(&db.pool, undispatched)
        .await?
        .expect("undispatched sandbox after recovery");
    assert_eq!(undispatched_after.lifecycle, "started");

    let (dispatched_phase, _, dispatched_attempts) = item(&db.pool, campaign, dispatched).await?;
    assert_eq!(
        (dispatched_phase.as_str(), dispatched_attempts),
        ("pending", 1),
        "node-dispatched `'starting'` sandbox must stay `'starting'` and release without rolling back"
    );
    assert_eq!(
        store::subject_sandbox(&db.pool, dispatched)
            .await?
            .expect("dispatched sandbox still starting")
            .lifecycle,
        "starting"
    );
    assert!(matches!(
        dispatcher.recorded_stop(campaign, dispatched),
        Some(RecordedStop::StartingOnTarget(_))
    ));

    // 4. Node settles `dispatched` onto `target()` via `internal-api`; the next
    //    tick certifies `done` and completes the campaign.
    dispatcher
        .settle_lingering_start(&db.pool, campaign, dispatched, target())
        .await?;
    tick_until_finished(&controller, &db.pool, campaign, 6).await?;
    assert_eq!(campaign_phase(&db.pool, campaign).await?, "completed");
    assert_eq!(
        item(&db.pool, campaign, dispatched).await?,
        ("done".to_owned(), None, 1)
    );

    Ok(())
}

#[tokio::test]
async fn stale_worker_completion_cannot_certify_reopened_run_and_unreachable_settled_receipt_completes()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;
    let unreachable_host = node(&db.pool).await?;

    let reopened_sbx = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let unreachable_settled =
        resident_on_source(&db.pool, SandboxLifecycle::Started, unreachable_host).await?;
    let unreachable_starting_stranded =
        resident_on_source(&db.pool, SandboxLifecycle::Started, unreachable_host).await?;
    let unreachable_starting_moving =
        resident_on_source(&db.pool, SandboxLifecycle::Started, unreachable_host).await?;
    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;
    record(
        &db.pool,
        campaign,
        &[
            reopened_sbx,
            unreachable_settled,
            unreachable_starting_stranded,
            unreachable_starting_moving,
        ],
    )
    .await?;

    let nodes = HashMap::from([
        (reopened_sbx, host),
        (unreachable_settled, unreachable_host),
        (unreachable_starting_stranded, unreachable_host),
        (unreachable_starting_moving, unreachable_host),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());
    let driver =
        SandboxForceRestartDriver::new(db.pool.clone(), K8S, dispatcher.clone(), memory.clone());
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|listed| listed.id == campaign)
        .expect("campaign row");

    // 1. Run 1 on `reopened_sbx`, `unreachable_starting_stranded`, and
    //    `unreachable_starting_moving` stops each sandbox and enters
    //    `StartingOnTarget` (`started_on_target = FALSE`, `starting_on_target = TRUE`),
    //    while `unreachable_settled` completes its target start (`started_on_target = TRUE`)
    //    before its worker crashes.
    for sbx in [
        reopened_sbx,
        unreachable_starting_stranded,
        unreachable_starting_moving,
    ] {
        dispatcher.script_post_claim_start_error(
            sbx,
            DispatchError::Retryable("start RPC timed out".to_owned()),
        );
    }
    let leased_initial = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[
            reopened_sbx,
            unreachable_settled,
            unreachable_starting_stranded,
            unreachable_starting_moving,
        ],
        Duration::from_secs(60),
        4,
    )
    .await?;
    assert_eq!(leased_initial.len(), 4);
    let leased_for = |subject: Uuid| {
        leased_initial
            .iter()
            .find(|leased| leased.subject_id == subject)
            .expect("leased item")
            .clone()
    };
    let leased_reopened_1 = leased_for(reopened_sbx);
    let leased_unreachable = leased_for(unreachable_settled);
    let leased_starting_stranded = leased_for(unreachable_starting_stranded);
    let leased_starting_moving = leased_for(unreachable_starting_moving);
    for leased in [
        &leased_reopened_1,
        &leased_unreachable,
        &leased_starting_stranded,
        &leased_starting_moving,
    ] {
        assert!(store::mark_run_started(&db.pool, leased).await?);
    }

    let retry_outcome =
        crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, &leased_reopened_1)
            .await;
    assert!(matches!(retry_outcome, store::ItemOutcome::Retry(_)));
    let stale_stop_fence = dispatcher
        .recorded_stop(campaign, reopened_sbx)
        .and_then(RecordedStop::into_fence)
        .expect("StartingOnTarget fence from run 1");

    for leased in [&leased_starting_stranded, &leased_starting_moving] {
        let outcome =
            crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, leased).await;
        assert!(matches!(outcome, store::ItemOutcome::Retry(_)));
        assert_eq!(
            store::started_on_target(&db.pool, leased).await?,
            Some(false)
        );
        assert_eq!(
            store::starting_on_target(&db.pool, leased).await?,
            Some(true)
        );
        assert!(store::finish_item(&db.pool, leased, &outcome).await?);
    }
    // `unreachable_starting_stranded` finishes booting onto `target()` on the node
    // (`Started` + published `target()`) before `started_on_target` is stamped,
    // while `unreachable_starting_moving` stays `'starting'` on `source()` until
    // step 4b.
    dispatcher
        .settle_lingering_start(&db.pool, campaign, unreachable_starting_stranded, target())
        .await?;

    let settled_outcome = crate::runtime_upgrade::CampaignDriver::upgrade(
        &driver,
        &campaign_row,
        &leased_unreachable,
    )
    .await;
    assert_eq!(settled_outcome, store::ItemOutcome::Done);
    assert_eq!(
        store::started_on_target(&db.pool, &leased_unreachable).await?,
        Some(true)
    );
    dispatcher
        .state()
        .item_stopped_at
        .remove(&(campaign, unreachable_settled));

    // Simulate `leased_unreachable` failing to persist `Done` (`Retry` keeps its
    // settled receipt in `pending` so step 4 exercises `stranded_lease_candidates`
    // while `unreachable_host` is unreachable), and `leased_reopened_1` losing
    // its lease before `finish_item` runs (`redrive_expired` returns it to `pending`).
    assert!(
        store::finish_item(
            &db.pool,
            &leased_unreachable,
            &store::ItemOutcome::Retry(store::ItemError::new(
                "transient controller error after settled receipt"
            )),
        )
        .await?
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = NOW() - INTERVAL '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(reopened_sbx)
    .execute(&db.pool)
    .await?;
    store::redrive_expired(&db.pool, campaign, MAX_ATTEMPTS).await?;

    // 2. An external stop supersedes run 1 on `reopened_sbx`, so retry 2
    //    finishes `Skipped` (resetting `started_on_target = FALSE` and clearing
    //    `StartingOnTarget`). Then the user restarts `reopened_sbx` back onto
    //    `source()`, and a subject scan reopens `reopened_sbx` as `pending`.
    {
        use pplx_space_public_api::{
            OperationKind, OperationState, OperationTargetType, PublicSandboxId,
        };
        let target_id = PublicSandboxId::from(SandboxId::from_uuid(reopened_sbx)).to_string();
        sqlx::query(sql!(
            "INSERT INTO public_operations (
                 operation_id, org_id, actor_user_id, kind, target_type, target_id,
                 state, requested_at, completed_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW())"
        ))
        .bind(Uuid::now_v7())
        .bind(SEED_ORG_ID)
        .bind(SEED_USER_ID)
        .bind(OperationKind::KillSandbox.as_str())
        .bind(OperationTargetType::Sandbox.as_str())
        .bind(target_id)
        .bind(OperationState::Succeeded.as_str())
        .execute(&db.pool)
        .await?;
    }
    set_lifecycle(&db.pool, reopened_sbx, SandboxLifecycle::Stopped.as_str()).await?;
    let leased_skip = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[reopened_sbx],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_skip[0]).await?);
    let skip_outcome =
        crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, &leased_skip[0])
            .await;
    assert!(matches!(skip_outcome, store::ItemOutcome::Skipped(_)));
    assert!(store::finish_item(&db.pool, &leased_skip[0], &skip_outcome).await?);
    assert_eq!(dispatcher.recorded_stop(campaign, reopened_sbx), None);

    set_lifecycle(&db.pool, reopened_sbx, SandboxLifecycle::Started.as_str()).await?;
    set_bound(&db.pool, reopened_sbx, source()).await?;
    record(&db.pool, campaign, &[reopened_sbx]).await?;

    // 3. Lease `reopened_sbx` for fresh run 2 (`leased_reopened_2`, `in_flight`),
    //    then wake delayed run 1 (`leased_reopened_1`) so it attempts both fake
    //    and store completion writes against the active run 2 row: neither may
    //    certify run 2 as `started_on_target` or `StartedOnTarget`.
    let leased_reopened_2 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[reopened_sbx],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert_eq!(leased_reopened_2.len(), 1);
    dispatcher
        .record_item_started_on_target(
            campaign,
            SubjectKind::Sandbox,
            reopened_sbx,
            stale_stop_fence.clone(),
        )
        .await;
    assert!(!store::mark_leased_started_on_target(&db.pool, &leased_reopened_1).await?);
    assert_eq!(dispatcher.recorded_stop(campaign, reopened_sbx), None);
    assert_eq!(
        store::continuing_run(&db.pool, &leased_reopened_2[0]).await?,
        Some(false)
    );
    assert_eq!(
        store::started_on_target(&db.pool, &leased_reopened_2[0]).await?,
        Some(false),
        "stale worker from run 1 must not certify unstarted reopened run 2 as started_on_target"
    );
    assert!(store::mark_run_started(&db.pool, &leased_reopened_2[0]).await?);
    let run2_claim = StartingClaim::from_stop(StopFence::at(
        stale_stop_fence
            .stopped_at
            .checked_add(jiff::Span::new().seconds(5))
            .expect("newer run 2 stop fence"),
    ));
    {
        let mut tx = store_db(&db.pool).begin().await?;
        assert!(store::mark_leased_starting_on_target(&mut tx, &leased_reopened_2[0]).await?);
        tx.commit().await?;
    }
    dispatcher.state().item_stopped_at.insert(
        (campaign, reopened_sbx),
        RecordedStop::StartingOnTarget(run2_claim.clone()),
    );
    dispatcher
        .record_item_started_on_target(
            campaign,
            SubjectKind::Sandbox,
            reopened_sbx,
            stale_stop_fence,
        )
        .await;
    assert!(
        !store::mark_leased_started_on_target(&db.pool, &leased_reopened_1).await?,
        "stale lease token from run 1 must not certify started run 2 as started_on_target"
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, reopened_sbx),
        Some(RecordedStop::StartingOnTarget(run2_claim)),
        "stale run 1 fence must not overwrite run 2's StartingOnTarget record"
    );
    assert_eq!(
        store::starting_on_target(&db.pool, &leased_reopened_2[0]).await?,
        Some(true)
    );
    assert_eq!(
        store::started_on_target(&db.pool, &leased_reopened_2[0]).await?,
        Some(false)
    );
    assert!(store::clear_leased_starting_on_target(&db.pool, &leased_reopened_2[0]).await?);
    dispatcher
        .state()
        .item_stopped_at
        .remove(&(campaign, reopened_sbx));
    assert!(
        store::finish_item(
            &db.pool,
            &leased_reopened_2[0],
            &store::ItemOutcome::Release(store::ItemError::new("release before stranded check")),
        )
        .await?
    );

    // 4a. Mark `unreachable_host` unreachable and drop the catalog upgrade edge
    //     so the campaign is `Stranded`: both `unreachable_settled`
    //     (`started_on_target = TRUE`) and `unreachable_starting_stranded`
    //     (`starting_on_target = TRUE` + published `Started` on `target()`)
    //     bypass node reachability and finish `done`, while
    //     `unreachable_starting_moving` (still `'starting'` on `source()`) and
    //     `reopened_sbx` stay `pending`.
    upsert_snapshot(
        &db.pool,
        unreachable_host,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE runtime_environments
         SET upgrade_edges = '{}'
         WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .execute(&db.pool)
    .await?;

    let controller = force_restart_reconciler(&db.pool, dispatcher.clone(), memory);
    tick(&controller).await;
    assert_eq!(
        item(&db.pool, campaign, unreachable_settled).await?.0,
        "done",
        "settled target-start receipt must finish `done` even when its publishing node is unreachable"
    );
    assert_eq!(
        item(&db.pool, campaign, unreachable_starting_stranded)
            .await?
            .0,
        "done",
        "StartingOnTarget item already published on target must finish `done` under Stranded even when its publishing node is unreachable"
    );
    assert_eq!(
        item(&db.pool, campaign, unreachable_starting_moving)
            .await?
            .0,
        "pending",
        "unsettled StartingOnTarget item still starting on source must stay pending while its node is unreachable"
    );
    assert_eq!(
        item(&db.pool, campaign, reopened_sbx).await?.0,
        "pending",
        "reopened item on source must stay pending under a stranded plan"
    );

    // 4b. Under a moving plan (`upgrade_edges = [target()]`) while
    //     `unreachable_host` (and `host`) remain unreachable, once
    //     `unreachable_starting_moving` publishes `Started` on `target()`,
    //     `lease_items` also bypasses node reachability for receipt-only
    //     settlement and completes it `done`.
    upsert_snapshot(
        &db.pool,
        host,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    dispatcher
        .settle_lingering_start(&db.pool, campaign, unreachable_starting_moving, target())
        .await?;
    sqlx::query(sql!(
        "UPDATE runtime_environments
         SET upgrade_edges = $2
         WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .bind(vec![target().to_string()])
    .execute(&db.pool)
    .await?;
    tick(&controller).await;
    assert_eq!(
        item(&db.pool, campaign, unreachable_starting_moving)
            .await?
            .0,
        "done",
        "StartingOnTarget item already published on target must finish `done` under a moving plan even when its publishing node is unreachable"
    );
    assert_eq!(item(&db.pool, campaign, reopened_sbx).await?.0, "pending");

    Ok(())
}

#[tokio::test]
async fn not_on_target_runs_admit_start_when_stop_still_owned_while_declined_skips() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;

    let transient_not_on_target =
        resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let held_not_on_target = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let permanent_declined = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;

    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;
    record(
        &db.pool,
        campaign,
        &[
            transient_not_on_target,
            held_not_on_target,
            permanent_declined,
        ],
    )
    .await?;

    let nodes = HashMap::from([
        (transient_not_on_target, host),
        (held_not_on_target, host),
        (permanent_declined, host),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());

    dispatcher.script_start(
        transient_not_on_target,
        vec![Ok(TargetStart::NotOnTarget(
            "transient CAS miss before start claim".to_owned(),
        ))],
    );
    dispatcher.script_start(
        permanent_declined,
        vec![Ok(TargetStart::Declined(
            "template release permanently incompatible".to_owned(),
        ))],
    );

    // Drive `transient_not_on_target` and `permanent_declined` first while `source()`
    // is `Deprecated`.
    let driver =
        SandboxForceRestartDriver::new(db.pool.clone(), K8S, dispatcher.clone(), memory.clone());
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|listed| listed.id == campaign)
        .expect("campaign row");
    let leased_pair = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[transient_not_on_target, permanent_declined],
        Duration::from_secs(60),
        2,
    )
    .await?;
    for leased_item in &leased_pair {
        assert!(store::mark_run_started(&db.pool, leased_item).await?);
        let outcome =
            crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, leased_item)
                .await;
        assert!(store::finish_item(&db.pool, leased_item, &outcome).await?);
    }

    assert_eq!(
        item(&db.pool, campaign, permanent_declined).await?,
        (
            "skipped".to_owned(),
            Some("template release permanently incompatible".to_owned()),
            1,
        )
    );
    assert_eq!(
        dispatcher
            .calls()
            .into_iter()
            .filter(|call| *call == Call::Start(permanent_declined))
            .count(),
        1,
        "permanent_declined must reach dispatcher.start exactly once before skipping"
    );
    assert_eq!(dispatcher.recorded_stop(campaign, permanent_declined), None);

    assert_eq!(
        item(&db.pool, campaign, transient_not_on_target).await?,
        (
            "pending".to_owned(),
            Some("transient CAS miss before start claim".to_owned()),
            0,
        ),
        "TargetStart::NotOnTarget with intact stop ownership must run admit_start and release, not skip"
    );
    assert!(matches!(
        dispatcher.recorded_stop(campaign, transient_not_on_target),
        Some(RecordedStop::Stopped(_))
    ));

    // Now test `held_not_on_target` when `source()` flips to `Allowed` right as
    // `dispatcher.start` returns `TargetStart::NotOnTarget`: `admit_start` sees
    // the temporary policy hold and releases with `POLICY_STOPPED_FORCE_RESTARTING`
    // while keeping stop ownership intact.
    dispatcher
        .state()
        .allow_source_before_start
        .insert(held_not_on_target);
    dispatcher.script_start(
        held_not_on_target,
        vec![Ok(TargetStart::NotOnTarget(
            "stale snapshot before start claim".to_owned(),
        ))],
    );
    let leased_held = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[held_not_on_target],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_held[0]).await?);
    let held_outcome =
        crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, &leased_held[0])
            .await;
    assert_eq!(
        held_outcome,
        store::ItemOutcome::Release(store::ItemError::new(POLICY_STOPPED_FORCE_RESTARTING))
    );
    assert!(store::finish_item(&db.pool, &leased_held[0], &held_outcome).await?);
    assert!(matches!(
        dispatcher.recorded_stop(campaign, held_not_on_target),
        Some(RecordedStop::Stopped(_))
    ));

    // Restore `source()` to `Deprecated`; both released owned-stop items finish `done`.
    let mut tx = db.pool.begin().await?;
    pplx_space_runtime_environment_policy_store::set_environment_state(
        &mut *tx,
        source(),
        RuntimeEnvironmentState::Deprecated,
        &change(),
    )
    .await?;
    tx.commit().await?;

    let controller = force_restart_reconciler(&db.pool, dispatcher, memory);
    tick(&controller).await;
    assert_eq!(
        item(&db.pool, campaign, transient_not_on_target).await?,
        ("done".to_owned(), None, 1)
    );
    assert_eq!(
        item(&db.pool, campaign, held_not_on_target).await?,
        ("done".to_owned(), None, 1)
    );

    Ok(())
}
