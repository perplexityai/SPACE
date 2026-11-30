//! Regression coverage for `sandbox_force_restarts` fake stop settlement
//! execution fences, final-attempt (`MAX_ATTEMPTS`) `StartingOnTarget`
//! recovery, undispatched-rollback late-start admission fences, and
//! pre-dispatch settled stop receipts with evacuated `InitiatedStop` adoption.

use std::collections::HashMap;
use std::time::Duration;

use pplx_space_k8s_ids::PodUid;
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_runtime_upgrade_campaign_store as store;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::super::ItemOutcome;
use super::super::dispatcher::{
    GuardedStop, InitiatedStop, RecordedStop, SandboxUpgradeDispatcher, StartingRecovery,
    StoppedK8sExecution, TargetStart,
};
use super::force_restart_start_recovery::insert_no_canary_force_restart_campaign;
use super::*;

#[tokio::test]
async fn fake_stop_settlement_guards_episode_timestamp_and_k8s_execution_identity() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;

    let direct_replaced = insert_sandbox(
        &db.pool,
        SubstrateKind::Space,
        SandboxLifecycle::Started,
        host,
        Published::Bound(source()),
    )
    .await?;
    let k8s_pod_replaced = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let k8s_pod_uid_updated_in_place =
        resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;

    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;
    record(
        &db.pool,
        campaign,
        &[
            direct_replaced,
            k8s_pod_replaced,
            k8s_pod_uid_updated_in_place,
        ],
    )
    .await?;

    let nodes = HashMap::from([
        (direct_replaced, host),
        (k8s_pod_replaced, host),
        (k8s_pod_uid_updated_in_place, host),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());

    let replacement_pod = StoppedK8sExecution {
        generation: 2,
        pod_uid: PodUid::parse("pod-replacement-2").expect("valid pod uid"),
    };
    let in_place_pod_uid = PodUid::parse("pod-in-place-uid-2").expect("valid pod uid");
    dispatcher
        .state()
        .in_flight_stop_episode_replacements
        .insert(direct_replaced);
    dispatcher
        .state()
        .replace_k8s_pod_during_in_flight_stop
        .insert(k8s_pod_replaced, replacement_pod.clone());
    dispatcher
        .state()
        .update_active_k8s_pod_uid_during_in_flight_stop
        .insert(k8s_pod_uid_updated_in_place, in_place_pod_uid.clone());

    let direct_driver = SandboxForceRestartDriver::new(
        db.pool.clone(),
        SubstrateKind::Space,
        dispatcher.clone(),
        memory.clone(),
    );
    let k8s_driver =
        SandboxForceRestartDriver::new(db.pool.clone(), K8S, dispatcher.clone(), memory.clone());
    let campaigns = store::list_unfinished(&db.pool).await?;
    let campaign_row = campaigns
        .iter()
        .find(|listed| listed.id == campaign)
        .expect("campaign");

    // 1. Direct sandbox whose `lifecycle_changed_at` advanced to a new running
    //    episode while `stop` was in flight must NOT be stopped by the stale
    //    settlement `UPDATE`, and `recover_after_declined_stop` leaves it running
    //    with no recorded `StopFence` (skipping the superseded attempt cleanly).
    let original_direct_changed_at = store::subject_sandbox(&db.pool, direct_replaced)
        .await?
        .expect("direct sandbox seeded")
        .lifecycle_changed_at;
    let leased_direct = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[direct_replaced],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_direct[0]).await?);
    let direct_outcome = crate::runtime_upgrade::CampaignDriver::upgrade(
        &direct_driver,
        campaign_row,
        &leased_direct[0],
    )
    .await;
    assert!(matches!(direct_outcome, store::ItemOutcome::Skipped(_)));
    assert!(store::finish_item(&db.pool, &leased_direct[0], &direct_outcome).await?);
    let settled_direct = store::subject_sandbox(&db.pool, direct_replaced)
        .await?
        .expect("direct sandbox still running");
    assert_eq!(settled_direct.lifecycle, "started");
    assert!(
        settled_direct.lifecycle_changed_at > original_direct_changed_at,
        "in-flight replacement episode must advance lifecycle_changed_at so the stale settlement guard runs"
    );
    assert_eq!(dispatcher.recorded_stop(campaign, direct_replaced), None);

    // 2. Kubernetes sandbox whose active pod switched to `(2, "pod-replacement-2")`
    //    while `stop` was in flight (even at the same `lifecycle_changed_at`) must
    //    NOT be stopped or have `"pod-replacement-2"` adopted into `StopFence`.
    let leased_k8s = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[k8s_pod_replaced],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_k8s[0]).await?);
    let k8s_outcome =
        crate::runtime_upgrade::CampaignDriver::upgrade(&k8s_driver, campaign_row, &leased_k8s[0])
            .await;
    assert!(matches!(k8s_outcome, store::ItemOutcome::Skipped(_)));
    assert!(store::finish_item(&db.pool, &leased_k8s[0], &k8s_outcome).await?);
    assert_eq!(
        store::subject_sandbox(&db.pool, k8s_pod_replaced)
            .await?
            .expect("k8s sandbox still running")
            .lifecycle,
        "started"
    );
    assert_eq!(
        active_k8s_stopped_execution_for_test(&db.pool, k8s_pod_replaced).await,
        Some(replacement_pod)
    );
    assert_eq!(dispatcher.recorded_stop(campaign, k8s_pod_replaced), None);

    // 2b. Kubernetes sandbox whose active `pod_uid` changed in place at unchanged
    //     `generation = 1` and `lifecycle_changed_at` while `stop` was in flight
    //     must also decline without stopping the sandbox or adopting the new UID.
    let leased_in_place = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[k8s_pod_uid_updated_in_place],
        Duration::from_secs(60),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_in_place[0]).await?);
    let in_place_outcome = crate::runtime_upgrade::CampaignDriver::upgrade(
        &k8s_driver,
        campaign_row,
        &leased_in_place[0],
    )
    .await;
    assert!(matches!(in_place_outcome, store::ItemOutcome::Skipped(_)));
    assert!(store::finish_item(&db.pool, &leased_in_place[0], &in_place_outcome).await?);
    assert_eq!(
        store::subject_sandbox(&db.pool, k8s_pod_uid_updated_in_place)
            .await?
            .expect("in-place k8s sandbox still running")
            .lifecycle,
        "started"
    );
    assert_eq!(
        active_k8s_stopped_execution_for_test(&db.pool, k8s_pod_uid_updated_in_place).await,
        Some(StoppedK8sExecution {
            generation: 1,
            pod_uid: in_place_pod_uid,
        })
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, k8s_pod_uid_updated_in_place),
        None
    );

    // 3. Subsequent reconciler passes reopen both Kubernetes sandboxes on `source()`
    //    and cleanly stop+start their current running episodes onto `target()`.
    //    (Delete `direct_replaced` and its item first so the K8S reconciler only
    //    drives K8S subjects.)
    sqlx::query(sql!(
        "DELETE FROM runtime_upgrade_items
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(direct_replaced)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(direct_replaced)
        .execute(&db.pool)
        .await?;
    let k8s_controller = force_restart_reconciler(&db.pool, dispatcher.clone(), memory.clone());
    tick_until_finished(&k8s_controller, &db.pool, campaign, 6).await?;
    assert_eq!(campaign_phase(&db.pool, campaign).await?, "completed");
    for sbx in [k8s_pod_replaced, k8s_pod_uid_updated_in_place] {
        assert_eq!(item(&db.pool, campaign, sbx).await?.0, "done");
        assert_sandbox_on(&db.pool, sbx, SandboxLifecycle::Started, Some(target())).await?;
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn last_attempt_starting_on_target_recovers_without_stranding_starting_and_settled_redrive_completes()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host_a = node(&db.pool).await?;
    let host_b = node(&db.pool).await?;
    let host_c = node(&db.pool).await?;

    let cap_undispatched = resident_on_source(&db.pool, SandboxLifecycle::Started, host_a).await?;
    let cap_dispatched = resident_on_source(&db.pool, SandboxLifecycle::Started, host_b).await?;
    let cap_settled = resident_on_source(&db.pool, SandboxLifecycle::Started, host_c).await?;
    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;
    record(
        &db.pool,
        campaign,
        &[cap_undispatched, cap_dispatched, cap_settled],
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = $2
         WHERE campaign_id = $1"
    ))
    .bind(campaign)
    .bind((crate::runtime_upgrade::MAX_ATTEMPTS - 1) as i64)
    .execute(&db.pool)
    .await?;

    let nodes = HashMap::from([
        (cap_undispatched, host_a),
        (cap_dispatched, host_b),
        (cap_settled, host_c),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());
    dispatcher
        .state()
        .undispatched_start_deadline_advances
        .insert(cap_undispatched, Duration::from_secs(35));
    dispatcher
        .state()
        .post_claim_start_deadline_advances
        .insert(cap_dispatched, Duration::from_secs(35));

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
    let controller = force_restart_reconciler(&db.pool, dispatcher.clone(), memory.clone());

    // 1. On its final attempt (`attempts == MAX_ATTEMPTS == 5`), `cap_settled`
    //    stamps `TARGET_START_SETTLED` before its lease expires: `redrive_expired`
    //    must complete it directly to `done` (`last_error = NULL`), not `failed`.
    let leased_settled = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[cap_settled],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("cap_settled leased on MAX_ATTEMPTS");
    assert_eq!(
        leased_settled.attempts,
        crate::runtime_upgrade::MAX_ATTEMPTS
    );
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|row| row.id == campaign)
        .expect("campaign row");
    let driver =
        SandboxForceRestartDriver::new(db.pool.clone(), K8S, dispatcher.clone(), memory.clone());
    assert!(store::mark_run_started(&db.pool, &leased_settled).await?);
    assert_eq!(
        crate::runtime_upgrade::CampaignDriver::upgrade(&driver, &campaign_row, &leased_settled)
            .await,
        store::ItemOutcome::Done
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(cap_settled)
    .execute(&db.pool)
    .await?;
    let settled_redrive =
        store::redrive_expired(&db.pool, campaign, crate::runtime_upgrade::MAX_ATTEMPTS).await?;
    assert_eq!(
        settled_redrive,
        store::RedriveReport {
            requeued: 0,
            failed: 0
        }
    );
    assert_eq!(
        item(&db.pool, campaign, cap_settled).await?,
        (
            "done".to_owned(),
            None,
            crate::runtime_upgrade::MAX_ATTEMPTS as i64
        )
    );
    assert_sandbox_on(
        &db.pool,
        cap_settled,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;

    // 2. Isolate `cap_undispatched` on its final attempt (`attempts == MAX_ATTEMPTS`): it
    //    stops, claims `'stopped' -> 'starting'`, and fails on deadline before
    //    node dispatch. `finish_item(Failed)` keeps it `pending` (`attempts == MAX_ATTEMPTS`);
    //    the recovery tick leases it (`attempts == MAX_ATTEMPTS + 1`), rolls
    //    `'starting'` back to `'stopped'`, clears `starting_on_target`, issues no
    //    extra `Start`, and marks the item `failed`.
    upsert_snapshot(
        &db.pool,
        host_b,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    tick(&make_deadline_controller()).await;
    assert_eq!(
        item(&db.pool, campaign, cap_undispatched).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: the upgrade didn't finish within 30s".to_owned()),
            crate::runtime_upgrade::MAX_ATTEMPTS as i64,
        )
    );
    let Some(RecordedStop::StartingOnTarget(undispatched_claim)) =
        dispatcher.recorded_stop(campaign, cap_undispatched)
    else {
        panic!("expected StartingOnTarget claim for cap_undispatched before recovery");
    };
    let undispatched_before_recovery = store::subject_sandbox(&db.pool, cap_undispatched)
        .await?
        .expect("cap_undispatched exists before recovery");
    assert_eq!(
        undispatched_before_recovery.lifecycle,
        SandboxLifecycle::Starting.as_str()
    );
    assert_eq!(
        Some(to_jiff(undispatched_before_recovery.lifecycle_changed_at)),
        undispatched_claim.starting_at,
        "cap_undispatched must still hold the claimed starting episode before recovery"
    );
    let starts_before_cap_rollback = dispatcher
        .calls()
        .iter()
        .filter(|call| **call == Call::Start(cap_undispatched))
        .count();
    tick(&controller).await;
    assert_eq!(
        store::subject_sandbox(&db.pool, cap_undispatched)
            .await?
            .expect("cap_undispatched rolled back to stopped")
            .lifecycle,
        "stopped"
    );
    assert_eq!(
        dispatcher
            .calls()
            .iter()
            .filter(|call| **call == Call::Start(cap_undispatched))
            .count(),
        starts_before_cap_rollback,
        "post-attempt-cap recovery must not start another boot after rolling back StartingOnTarget"
    );
    assert_eq!(
        item(&db.pool, campaign, cap_undispatched).await?,
        (
            "failed".to_owned(),
            Some(format!(
                "target start didn't finish within {} attempts",
                crate::runtime_upgrade::MAX_ATTEMPTS
            )),
            crate::runtime_upgrade::MAX_ATTEMPTS as i64,
        )
    );

    // 3. `cap_dispatched` on its final attempt (`attempts == MAX_ATTEMPTS`) dispatches node
    //    start and fails on deadline: it stays `pending` (`attempts == MAX_ATTEMPTS`), waits
    //    across an in-flight recovery tick (`Release` refunds its lease), and once
    //    `settle_lingering_start` lands on `target()`, finishes `done`.
    upsert_snapshot(&db.pool, host_b, SnapshotSeed::default()).await?;
    tick(&make_deadline_controller()).await;
    assert_eq!(
        item(&db.pool, campaign, cap_dispatched).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: the upgrade didn't finish within 30s".to_owned()),
            crate::runtime_upgrade::MAX_ATTEMPTS as i64,
        )
    );
    let dispatched_starts_before_recovery = dispatcher
        .calls()
        .iter()
        .filter(|call| **call == Call::Start(cap_dispatched))
        .count();
    tick(&controller).await;
    assert_eq!(
        dispatcher
            .calls()
            .iter()
            .filter(|call| **call == Call::Start(cap_dispatched))
            .count(),
        dispatched_starts_before_recovery,
        "recovery at MAX_ATTEMPTS must not admit another boot for cap_dispatched"
    );
    assert_eq!(
        item(&db.pool, campaign, cap_dispatched).await?.0,
        "pending",
        "in-flight node start at MAX_ATTEMPTS must stay pending until node settlement"
    );
    dispatcher
        .settle_lingering_start(&db.pool, campaign, cap_dispatched, target())
        .await?;
    tick(&controller).await;
    assert_eq!(
        item(&db.pool, campaign, cap_dispatched).await?,
        (
            "done".to_owned(),
            None,
            crate::runtime_upgrade::MAX_ATTEMPTS as i64,
        )
    );
    assert_sandbox_on(
        &db.pool,
        cap_dispatched,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;

    Ok(())
}

#[tokio::test]
async fn late_start_after_undispatched_rollback_and_lapsed_stop_fences() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;

    let raced_start = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let superseded_start = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let lapsed_stop = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let campaign = insert_no_canary_force_restart_campaign(&db.pool).await?;
    record(
        &db.pool,
        campaign,
        &[raced_start, superseded_start, lapsed_stop],
    )
    .await?;

    let nodes = HashMap::from([
        (raced_start, host),
        (superseded_start, host),
        (lapsed_stop, host),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());

    // 1. A lapsed lease calling `stop` before node admission must be held without
    //    recording `InitiatedStop` or `node_admitted_campaign_stops`.
    let leased_lapsed = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[lapsed_stop],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("lapsed_stop leased");
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(lapsed_stop)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        dispatcher
            .stop(
                &leased_lapsed,
                true,
                SandboxId::from_uuid(lapsed_stop),
                source(),
                target(),
            )
            .await
            .expect("lapsed stop call"),
        GuardedStop::Held("the campaign item lease is no longer active".to_owned())
    );
    assert_eq!(dispatcher.recorded_stop(campaign, lapsed_stop), None);
    assert!(
        !dispatcher
            .state()
            .node_admitted_campaign_stops
            .contains_key(&(campaign, lapsed_stop))
    );

    // 2. Ordering race: lease 1 claims `'stopped' -> 'starting'` + `StartingOnTarget`
    //    and pauses before node admission; lease 1 expires, lease 2 runs
    //    `recover_undispatched_start` (rolling `'starting'` back to `'stopped'`),
    //    and then lease 1 arrives at node admission. Node admission must reject
    //    the rolled-back episode without mutating `sandboxes`, published
    //    `sandbox_observed_states`, or `started_on_target`.
    let lease_1 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[raced_start],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("raced_start lease 1");
    assert!(store::mark_run_started(&db.pool, &lease_1).await?);
    let GuardedStop::Stopped(stop_fence) = dispatcher
        .stop(
            &lease_1,
            true,
            SandboxId::from_uuid(raced_start),
            source(),
            target(),
        )
        .await
        .expect("stopping raced_start")
    else {
        panic!("expected GuardedStop::Stopped for raced_start");
    };
    let (claimed_rx, release_tx) = dispatcher.pause_start_before_admission(raced_start);
    let dispatcher_for_late_start = dispatcher.clone();
    let lease_1_for_task = lease_1.clone();
    let stop_fence_for_task = stop_fence.clone();
    let mut late_start_task = tokio::spawn(async move {
        dispatcher_for_late_start
            .start(
                &lease_1_for_task,
                SandboxId::from_uuid(raced_start),
                stop_fence_for_task,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(&mut late_start_task, claimed_rx, "raced_start lease 1").await;
    let Some(RecordedStop::StartingOnTarget(claim)) =
        dispatcher.recorded_stop(campaign, raced_start)
    else {
        panic!("expected StartingOnTarget claim on raced_start");
    };
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(raced_start)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        store::redrive_expired(&db.pool, campaign, crate::runtime_upgrade::MAX_ATTEMPTS)
            .await?
            .requeued,
        2
    );
    let lease_2 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[raced_start],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("raced_start lease 2");
    let (recover_entered_rx, recover_commit_tx) =
        dispatcher.pause_recover_undispatched_before_commit(raced_start);
    let recover_dispatcher = dispatcher.clone();
    let recover_lease = lease_2.clone();
    let recover_claim = claim.clone();
    let mut recover_task = tokio::spawn(async move {
        recover_dispatcher
            .recover_undispatched_start(
                &recover_lease,
                SandboxId::from_uuid(raced_start),
                recover_claim,
            )
            .await
    });
    await_claimed_start(
        &mut recover_task,
        recover_entered_rx,
        "recover_undispatched_start pre-commit rollback fence",
    )
    .await;
    // Release late `lease_1` while rollback is still in progress (uncommitted):
    // node admission must already reject the rolled-back episode and leave
    // `raced_start`'s published execution on `source()`.
    release_tx
        .send(())
        .expect("releasing late lease 1 start into node admission while rollback is in progress");
    let late_outcome =
        match tokio::time::timeout(Duration::from_secs(5), &mut late_start_task).await {
            Ok(joined) => joined
                .expect("joining late start task")
                .expect("late start result"),
            Err(_) => {
                late_start_task.abort();
                let _ = late_start_task.await;
                recover_task.abort();
                let _ = recover_task.await;
                panic!("late start task timed out while rollback was paused before commit");
            }
        };
    assert!(
        matches!(late_outcome, TargetStart::NotOnTarget(_)),
        "late start arriving while rollback is in progress must be rejected at node admission, got {late_outcome:?}"
    );
    assert!(
        dispatcher
            .node_admitted_starts(campaign, raced_start)
            .is_empty(),
        "late start arriving while rollback is in progress must never pass node admission"
    );
    let raced_exec_before_lease_2_start: serde_json::Value = sqlx::query_scalar(sql!(
        "SELECT execution_metadata FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(raced_start)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        raced_exec_before_lease_2_start,
        serde_json::json!({ "environment": source().to_string() }),
        "rejected late start must leave raced_start's published execution on source()"
    );
    recover_commit_tx
        .send(())
        .expect("allowing recover_undispatched_start to commit rollback");
    let recovery = recover_task
        .await
        .expect("joining recover_undispatched_start task")
        .expect("recovering undispatched start");
    assert!(
        dispatcher.is_rolled_back_start_episode(campaign, raced_start, claim.starting_at),
        "completed rollback must retain the rolled-back start episode fence"
    );
    let StartingRecovery::RestoredStopped(restored_fence) = recovery else {
        panic!("expected RestoredStopped on raced_start, got {recovery:?}");
    };
    let raced_after_rollback = store::subject_sandbox(&db.pool, raced_start)
        .await?
        .expect("raced_start after rollback commit");
    assert_eq!(raced_after_rollback.lifecycle, "stopped");
    assert_eq!(
        raced_after_rollback
            .execution
            .expect("raced_start published execution after rollback")
            .execution_metadata,
        Some(serde_json::json!({ "environment": source().to_string() })),
        "raced_start must still be attributed to source() before lease_2 starts"
    );
    assert_eq!(
        store::started_on_target(&db.pool, &lease_2).await?,
        Some(false)
    );
    assert_eq!(
        dispatcher
            .start(
                &lease_2,
                SandboxId::from_uuid(raced_start),
                restored_fence,
                source(),
                target(),
            )
            .await
            .expect("lease 2 start after rollback"),
        TargetStart::Started
    );
    assert_eq!(
        dispatcher.node_admitted_starts(campaign, raced_start).len(),
        1,
        "lease 2 start after rollback must pass node admission once"
    );
    assert_sandbox_on(
        &db.pool,
        raced_start,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;

    // 2b. Cancelling `recover_undispatched_start` before `COMMIT` must remove its
    //     provisional rollback fence so a paused start whose `'starting'` episode
    //     never rolled back in PostgreSQL still passes node admission and settles
    //     on `target()`, unlike the completed rollback above.
    let lease_cancelled = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[lapsed_stop],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("lapsed_stop re-leased after redrive");
    assert!(store::mark_run_started(&db.pool, &lease_cancelled).await?);
    let GuardedStop::Stopped(cancelled_stop_fence) = dispatcher
        .stop(
            &lease_cancelled,
            true,
            SandboxId::from_uuid(lapsed_stop),
            source(),
            target(),
        )
        .await
        .expect("stopping lapsed_stop on active lease")
    else {
        panic!("expected GuardedStop::Stopped for lapsed_stop");
    };
    let (cancelled_start_rx, cancelled_start_release_tx) =
        dispatcher.pause_start_before_admission(lapsed_stop);
    let dispatcher_for_resumed_start = dispatcher.clone();
    let lease_cancelled_for_start = lease_cancelled.clone();
    let mut resumed_start_task = tokio::spawn(async move {
        dispatcher_for_resumed_start
            .start(
                &lease_cancelled_for_start,
                SandboxId::from_uuid(lapsed_stop),
                cancelled_stop_fence,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(
        &mut resumed_start_task,
        cancelled_start_rx,
        "lapsed_stop paused start before cancelled recovery",
    )
    .await;
    let Some(RecordedStop::StartingOnTarget(cancelled_claim)) =
        dispatcher.recorded_stop(campaign, lapsed_stop)
    else {
        panic!("expected StartingOnTarget claim on lapsed_stop");
    };
    let (cancelled_entered_rx, _cancelled_commit_tx) =
        dispatcher.pause_recover_undispatched_before_commit(lapsed_stop);
    let cancelled_dispatcher = dispatcher.clone();
    let cancelled_lease = lease_cancelled.clone();
    let cancelled_claim_for_recover = cancelled_claim.clone();
    let mut cancelled_recover_task = tokio::spawn(async move {
        cancelled_dispatcher
            .recover_undispatched_start(
                &cancelled_lease,
                SandboxId::from_uuid(lapsed_stop),
                cancelled_claim_for_recover,
            )
            .await
    });
    await_claimed_start(
        &mut cancelled_recover_task,
        cancelled_entered_rx,
        "recover_undispatched_start cancelled pre-commit barrier",
    )
    .await;
    assert!(
        dispatcher
            .is_rolled_back_start_episode(campaign, lapsed_stop, cancelled_claim.starting_at,),
        "provisional rollback fence must be installed while recover_undispatched_start waits before commit"
    );
    cancelled_recover_task.abort();
    let _ = cancelled_recover_task.await;
    assert!(
        !dispatcher.is_rolled_back_start_episode(
            campaign,
            lapsed_stop,
            cancelled_claim.starting_at,
        ),
        "cancelling recover_undispatched_start before commit must clear the provisional rollback fence"
    );
    // Cancelling at the commit boundary (`InFlightCommit`):
    // 1) reading `dispatcher.item_stop` before the old paused start resumes
    //    resolves the committed rollback under row lock and returns the restored
    //    `RecordedStop::Stopped` receipt with preserved stop bounds and refreshed
    //    `settled_stopped_at`;
    // 2) when a resumed start hits the resolver while the backend `COMMIT` is
    //    still in flight, it blocks on `SELECT ... FOR UPDATE`, never admits the
    //    old start onto the node, and returns `TargetStart::NotOnTarget`;
    // 3) when the backend transaction aborts while holding the row lock, the
    //    resumed start blocks on `SELECT ... FOR UPDATE`, clears the fence,
    //    admits the start onto the node, and settles onto `target()`.
    let item_stop_commit_tx = dispatcher
        .cancel_recovery_during_commit(&lease_cancelled, lapsed_stop, cancelled_claim.clone())
        .await;
    item_stop_commit_tx
        .send(true)
        .expect("finishing cancelled commit-boundary transaction before item_stop");
    let Some(RecordedStop::Stopped(restored_via_item_stop)) =
        dispatcher.item_stop(&lease_cancelled).await?
    else {
        panic!("item_stop must resolve committed ambiguous rollback to RecordedStop::Stopped");
    };
    let db_rolled_back_at = to_jiff(
        store::subject_sandbox(&db.pool, lapsed_stop)
            .await?
            .expect("lapsed_stop exists after item_stop rollback resolution")
            .lifecycle_changed_at,
    );
    assert_eq!(
        (
            restored_via_item_stop.initiated_at,
            restored_via_item_stop.dispatched_at,
            restored_via_item_stop.stopped_at,
            restored_via_item_stop.settled_stopped_at,
        ),
        (
            cancelled_claim.stop.initiated_at,
            cancelled_claim.stop.dispatched_at,
            cancelled_claim.stop.stopped_at,
            db_rolled_back_at,
        )
    );
    cancelled_start_release_tx
        .send(())
        .expect("resuming paused start after item_stop resolved committed rollback");
    let fenced_after_item_stop = tokio::time::timeout(Duration::from_secs(5), resumed_start_task)
        .await
        .expect("resumed start task after item_stop timed out")
        .expect("joining resumed start task after item_stop")
        .expect("resumed start result after item_stop");
    assert!(matches!(
        fenced_after_item_stop,
        TargetStart::NotOnTarget(_)
    ));
    assert!(
        dispatcher
            .node_admitted_starts(campaign, lapsed_stop)
            .is_empty()
    );

    let (second_start_rx, second_start_release_tx) =
        dispatcher.pause_start_before_admission(lapsed_stop);
    let dispatcher_for_second_start = dispatcher.clone();
    let lease_for_second_start = lease_cancelled.clone();
    let mut resumed_start_task = tokio::spawn(async move {
        dispatcher_for_second_start
            .start(
                &lease_for_second_start,
                SandboxId::from_uuid(lapsed_stop),
                restored_via_item_stop,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(
        &mut resumed_start_task,
        second_start_rx,
        "lapsed_stop paused start before committing rollback",
    )
    .await;
    let Some(RecordedStop::StartingOnTarget(second_claim)) =
        dispatcher.recorded_stop(campaign, lapsed_stop)
    else {
        panic!("expected second StartingOnTarget claim on lapsed_stop");
    };
    let during_commit_ok_tx = dispatcher
        .cancel_recovery_during_commit(&lease_cancelled, lapsed_stop, second_claim.clone())
        .await;
    second_start_release_tx
        .send(())
        .expect("resuming paused start while committing rollback still holds row lock");
    dispatcher
        .wait_until_resolver_blocked_by_rollback(&db.pool, lapsed_stop, &resumed_start_task)
        .await;
    assert!(
        dispatcher
            .node_admitted_starts(campaign, lapsed_stop)
            .is_empty(),
        "old start must not be admitted while waiting on in-flight rollback commit"
    );
    during_commit_ok_tx
        .send(true)
        .expect("finishing cancelled commit-boundary transaction as committed");
    let fenced_after_commit = tokio::time::timeout(Duration::from_secs(5), resumed_start_task)
        .await
        .expect("resumed start task timed out after in-flight commit finished")
        .expect("joining fenced resumed start task")
        .expect("fenced resumed start result");
    assert!(
        matches!(fenced_after_commit, TargetStart::NotOnTarget(_)),
        "resumed start must be rejected once the cancelled in-flight rollback commits, got {fenced_after_commit:?}"
    );
    assert!(
        dispatcher
            .node_admitted_starts(campaign, lapsed_stop)
            .is_empty(),
        "committed rollback must never admit the old start episode"
    );
    let Some(RecordedStop::Stopped(restored_from_ambiguous)) =
        dispatcher.recorded_stop(campaign, lapsed_stop)
    else {
        panic!("committed ambiguous rollback must restore RecordedStop::Stopped");
    };
    assert_eq!(
        (
            restored_from_ambiguous.initiated_at,
            restored_from_ambiguous.dispatched_at,
            restored_from_ambiguous.stopped_at,
        ),
        (
            second_claim.stop.initiated_at,
            second_claim.stop.dispatched_at,
            second_claim.stop.stopped_at,
        )
    );

    let (aborted_start_rx, aborted_start_release_tx) =
        dispatcher.pause_start_before_admission(lapsed_stop);
    let dispatcher_for_aborted_start = dispatcher.clone();
    let lease_for_aborted_start = lease_cancelled.clone();
    let mut resumed_start_task = tokio::spawn(async move {
        dispatcher_for_aborted_start
            .start(
                &lease_for_aborted_start,
                SandboxId::from_uuid(lapsed_stop),
                restored_from_ambiguous,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(
        &mut resumed_start_task,
        aborted_start_rx,
        "lapsed_stop third paused start before aborted commit-boundary recovery",
    )
    .await;
    let Some(RecordedStop::StartingOnTarget(third_claim)) =
        dispatcher.recorded_stop(campaign, lapsed_stop)
    else {
        panic!("expected third StartingOnTarget claim on lapsed_stop");
    };
    let during_commit_tx = dispatcher
        .cancel_recovery_during_commit(&lease_cancelled, lapsed_stop, third_claim.clone())
        .await;
    aborted_start_release_tx.send(()).expect(
        "resuming paused start while aborting commit-boundary transaction still holds row lock",
    );
    dispatcher
        .wait_until_resolver_blocked_by_rollback(&db.pool, lapsed_stop, &resumed_start_task)
        .await;
    during_commit_tx
        .send(false)
        .expect("finishing cancelled commit-boundary transaction as aborted");
    let resumed_outcome = tokio::time::timeout(Duration::from_secs(5), resumed_start_task)
        .await
        .expect("resumed start task timed out after cancelled recovery")
        .expect("joining resumed start task")
        .expect("resumed start result");
    assert_eq!(
        resumed_outcome,
        TargetStart::Started,
        "resuming paused start after aborted recovery commit must settle onto target"
    );
    assert_eq!(
        dispatcher.node_admitted_starts(campaign, lapsed_stop),
        vec![third_claim.starting_at],
        "aborted rollback must admit the surviving starting episode onto the node"
    );
    assert_sandbox_on(
        &db.pool,
        lapsed_stop,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;
    assert!(store::finish_item(&db.pool, &lease_cancelled, &ItemOutcome::Done).await?);

    // 3. Guarded `settle_started_lifecycle` check: if a claimed `'starting'`
    //    episode leaves `'starting'` before settlement, `FakeDispatcher::start`
    //    returns `NotOnTarget` without publishing target metadata or
    //    `started_on_target`, and clears only its own `StartingClaim` from
    //    `node_dispatched_campaign_starts`.
    let lease_sup = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[superseded_start],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("superseded_start leased");
    assert!(store::mark_run_started(&db.pool, &lease_sup).await?);
    let GuardedStop::Stopped(sup_fence) = dispatcher
        .stop(
            &lease_sup,
            true,
            SandboxId::from_uuid(superseded_start),
            source(),
            target(),
        )
        .await
        .expect("stopping superseded_start")
    else {
        panic!("expected GuardedStop::Stopped for superseded_start");
    };
    let (sup_claimed_rx, sup_release_tx) =
        dispatcher.pause_start_before_admission(superseded_start);
    let dispatcher_for_sup = dispatcher.clone();
    let lease_sup_for_task = lease_sup.clone();
    let mut sup_task = tokio::spawn(async move {
        dispatcher_for_sup
            .start(
                &lease_sup_for_task,
                SandboxId::from_uuid(superseded_start),
                sup_fence,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(&mut sup_task, sup_claimed_rx, "superseded_start").await;
    let newer_starting_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "UPDATE sandboxes
         SET lifecycle_changed_at = GREATEST(clock_timestamp(), lifecycle_changed_at + INTERVAL '1 microsecond')
         WHERE id = $1
         RETURNING lifecycle_changed_at"
    ))
    .bind(superseded_start)
    .fetch_one(&db.pool)
    .await?;
    sup_release_tx
        .send(())
        .expect("releasing superseded_start into settlement");
    let sup_outcome = sup_task
        .await
        .expect("joining superseded_start task")
        .expect("superseded_start result");
    assert!(
        matches!(sup_outcome, TargetStart::NotOnTarget(_)),
        "expected NotOnTarget when sandbox left claimed starting episode, got {sup_outcome:?}"
    );
    assert_eq!(
        dispatcher
            .node_admitted_starts(campaign, superseded_start)
            .len(),
        1,
        "superseded_start must pass node admission and be rejected by the post-admission settlement guard"
    );
    assert!(
        !dispatcher
            .state()
            .node_dispatched_campaign_starts
            .contains_key(&(campaign, superseded_start)),
        "unsettled start claim must remove its own StartingClaim from node_dispatched_campaign_starts"
    );
    let post_sup = store::subject_sandbox(&db.pool, superseded_start)
        .await?
        .expect("superseded_start exists");
    assert_eq!(post_sup.lifecycle, "starting");
    assert_eq!(post_sup.lifecycle_changed_at, newer_starting_at);
    assert_eq!(
        store::started_on_target(&db.pool, &lease_sup).await?,
        Some(false)
    );
    let observed_env: Option<String> = sqlx::query_scalar(sql!(
        "SELECT execution_metadata ->> 'environment' FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(superseded_start)
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(
        observed_env.as_deref(),
        Some(source().to_string().as_str()),
        "failed settlement guard must not overwrite sandbox_observed_states onto target"
    );
    set_lifecycle(
        &db.pool,
        superseded_start,
        SandboxLifecycle::Stopped.as_str(),
    )
    .await?;

    // 4. Settled `'stopped'` recovery after `StartingOnTarget`: when a K8s
    //    pinned-disk sandbox settles from `'starting'` back to `'stopped'`
    //    under its owned stop while `runtime_upgrade_items` still carries
    //    `TARGET_STARTING_PREFIX`, `inspect_subject` must clear that marker so a
    //    subsequent pre-claim `DispatchError::Failed` fails the item cleanly
    //    rather than refunding attempts into an infinite `'pending'` loop.
    let evac_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT GREATEST(clock_timestamp(), lifecycle_changed_at + INTERVAL '5 milliseconds') FROM sandboxes WHERE id = $1"
    ))
    .bind(superseded_start)
    .fetch_one(&db.pool)
    .await?;
    super::force_restart_drain_fences::drain_stopped_sandbox(
        &db.pool,
        superseded_start,
        None,
        Uuid::now_v7(),
        None,
        evac_at,
    )
    .await?;
    assert!(
        store::finish_item(
            &db.pool,
            &lease_sup,
            &ItemOutcome::Failed(ItemError::new("start rpc timeout")),
        )
        .await?
    );
    assert_eq!(
        item(&db.pool, campaign, superseded_start).await?,
        (
            "pending".to_owned(),
            Some("while starting on target: start rpc timeout".to_owned()),
            1,
        )
    );
    dispatcher.script_start(
        superseded_start,
        vec![Err(DispatchError::Failed(
            "fatal target boot failure".to_owned(),
        ))],
    );
    let reconciler = force_restart_reconciler(&db.pool, dispatcher.clone(), memory);
    tick(&reconciler).await;
    assert_eq!(
        item(&db.pool, campaign, superseded_start).await?,
        (
            "failed".to_owned(),
            Some("fatal target boot failure".to_owned()),
            2,
        ),
        "settled stopped sandbox with stale StartingOnTarget marker must fail cleanly on pre-claim start error"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pre_dispatch_settled_stop_receipts_and_converged_evacuated_initiated_stop_finish_cleanly()
-> TestResult {
    use pplx_space_public_api::{
        OperationKind, OperationState, OperationTargetType, PublicSandboxId,
    };

    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let node = node(&db.pool).await?;

    let noop_stop_sbx = resident_on_source(&db.pool, SandboxLifecycle::Started, node).await?;
    let auto_restart_rollback_sbx =
        resident_on_source(&db.pool, SandboxLifecycle::Started, node).await?;
    let stale_real_stop_sbx = resident_on_source(&db.pool, SandboxLifecycle::Started, node).await?;
    let k8s_converged_evac_sbx =
        resident_on_source(&db.pool, SandboxLifecycle::Started, node).await?;

    for (sbx, ops) in [
        (
            noop_stop_sbx,
            vec![(
                OperationKind::StopSandbox,
                serde_json::json!({}),
                Some(serde_json::json!({
                    "controller_response": { "already_completed": true }
                })),
            )],
        ),
        (
            auto_restart_rollback_sbx,
            vec![
                (
                    OperationKind::StopSandbox,
                    serde_json::json!({}),
                    Some(serde_json::json!({
                        "controller_response": { "already_completed": false }
                    })),
                ),
                (
                    OperationKind::RollbackSandbox,
                    serde_json::json!({ "rollback": { "auto_restart": true } }),
                    None,
                ),
            ],
        ),
        (
            stale_real_stop_sbx,
            vec![(
                OperationKind::StopSandbox,
                serde_json::json!({}),
                Some(serde_json::json!({
                    "controller_response": { "already_completed": false }
                })),
            )],
        ),
    ] {
        let started_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
            "UPDATE sandboxes
             SET lifecycle_changed_at = NOW() - INTERVAL '5 seconds'
             WHERE id = $1
             RETURNING lifecycle_changed_at"
        ))
        .bind(sbx)
        .fetch_one(&db.pool)
        .await?;
        let target_id = PublicSandboxId::from(SandboxId::from_uuid(sbx)).to_string();
        for (idx, (kind, payload_json, result_json)) in ops.into_iter().enumerate() {
            let at =
                started_at + time::Duration::seconds(i64::try_from(idx + 1).expect("small offset"));
            sqlx::query(sql!(
                "INSERT INTO public_operations (
                     operation_id, org_id, actor_user_id, kind, target_type, target_id,
                     state, payload_json, result_json, requested_at, completed_at
                 )
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)"
            ))
            .bind(Uuid::now_v7())
            .bind(SEED_ORG_ID)
            .bind(SEED_USER_ID)
            .bind(kind.as_str())
            .bind(OperationTargetType::Sandbox.as_str())
            .bind(&target_id)
            .bind(OperationState::Succeeded.as_str())
            .bind(payload_json)
            .bind(result_json)
            .bind(at)
            .execute(&db.pool)
            .await?;
        }
    }

    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 8,
            per_cluster: 8,
            ..force_restart_seed()
        },
    )
    .await?;
    let retirement = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(HashMap::from([
        (noop_stop_sbx, node),
        (auto_restart_rollback_sbx, node),
        (stale_real_stop_sbx, node),
        (k8s_converged_evac_sbx, node),
    ]))
    .persisting(db.pool.clone())
    .with_memory_retirement(retirement.clone());

    // Pre-seed `k8s_converged_evac_sbx` as a retry (`attempts = 1`) whose prior
    // attempt admitted an `InitiatedStop` on `G1`, converged `'stopped'`, and was
    // then evacuated off-node (`pinned_stop_disk == true`, `lifecycle_changed_at >
    // dispatched_at`).
    record(&db.pool, campaign, &[k8s_converged_evac_sbx]).await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = 1,
             last_error = 'prior stop call timed out'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(k8s_converged_evac_sbx)
    .execute(&db.pool)
    .await?;
    let k8s_exec =
        super::fakes::active_k8s_stopped_execution_for_test(&db.pool, k8s_converged_evac_sbx)
            .await
            .expect("active K8s execution exists");
    let (raw_init, raw_disp): (time::OffsetDateTime, time::OffsetDateTime) = sqlx::query_as(sql!(
        "SELECT lifecycle_changed_at, NOW() FROM sandboxes WHERE id = $1"
    ))
    .bind(k8s_converged_evac_sbx)
    .fetch_one(&db.pool)
    .await?;
    let initiated = InitiatedStop {
        initiated_at: to_jiff(raw_init),
        dispatched_at: to_jiff(raw_disp),
        k8s_stopped_execution: Some(k8s_exec),
    };
    dispatcher.state().item_stopped_at.insert(
        (campaign, k8s_converged_evac_sbx),
        RecordedStop::Initiated(initiated.clone()),
    );
    dispatcher
        .state()
        .node_admitted_campaign_stops
        .insert((campaign, k8s_converged_evac_sbx), initiated.dispatched_at);
    set_lifecycle(
        &db.pool,
        k8s_converged_evac_sbx,
        SandboxLifecycle::Stopped.as_str(),
    )
    .await?;
    super::force_restart_drain_fences::drain_stopped_sandbox(
        &db.pool,
        k8s_converged_evac_sbx,
        None,
        Uuid::now_v7(),
        None,
        sqlx::query_scalar(sql!("SELECT clock_timestamp() + INTERVAL '5 milliseconds'"))
            .fetch_one(&db.pool)
            .await?,
    )
    .await?;
    super::force_restart_edge_fences::advance_stopped_at_past_terminated_execution(
        &db.pool,
        k8s_converged_evac_sbx,
    )
    .await?;
    // Clear execution fields on the drained stop-disk snapshot and published
    // `sandbox_observed_states` row so `subject.effective_execution()` is `None`,
    // exercising metadata-free `RecordedStop::Initiated` recovery onto `target()`.
    sqlx::query(sql!(
        "DELETE FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(k8s_converged_evac_sbx)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE snapshots
         SET runtime = NULL,
             state_format_name = NULL,
             execution_metadata = NULL
         WHERE sandbox_id = $1"
    ))
    .bind(k8s_converged_evac_sbx)
    .execute(&db.pool)
    .await?;
    let pre_tick_evac_subject = store::subject_sandbox(&db.pool, k8s_converged_evac_sbx)
        .await?
        .expect("k8s_converged_evac_sbx exists before tick");
    assert_eq!(
        pre_tick_evac_subject.effective_execution(),
        None,
        "k8s_converged_evac_sbx must have no effective_execution before tick to exercise metadata-free recovery"
    );

    let reconciler = force_restart_reconciler(&db.pool, dispatcher.clone(), retirement);
    tick(&reconciler).await;

    let calls = dispatcher.calls();
    let converged_inputs = Inputs::read(&db.pool).await?;
    assert_eq!(
        item(&db.pool, campaign, noop_stop_sbx).await?,
        ("done".to_owned(), None, 1),
        "standalone already_completed stop receipt must not veto campaign stop"
    );
    assert_eq!(
        item(&db.pool, campaign, auto_restart_rollback_sbx).await?,
        ("done".to_owned(), None, 1),
        "later auto_restart rollback must supersede an earlier real stop receipt"
    );
    for restarted_sbx in [noop_stop_sbx, auto_restart_rollback_sbx] {
        assert!(
            calls.contains(&Call::Stop(restarted_sbx))
                && calls.contains(&Call::Start(restarted_sbx)),
            "restarted sandbox {restarted_sbx} must be stopped and started by the campaign: {calls:?}"
        );
        let subject = store::subject_sandbox(&db.pool, restarted_sbx)
            .await?
            .expect("restarted sandbox still exists");
        assert_eq!(subject.lifecycle, SandboxLifecycle::Started.as_str());
        assert_eq!(
            subject
                .effective_execution()
                .and_then(|exec| converged_inputs.attributed(exec)),
            Some(target()),
            "restarted sandbox {restarted_sbx} must settle started on target()"
        );
    }
    assert_eq!(
        item(&db.pool, campaign, stale_real_stop_sbx).await?,
        (
            "skipped".to_owned(),
            Some(super::super::force_restarts::EXTERNAL_STOP_SUPERSEDED.to_owned()),
            1,
        ),
        "real pre-dispatch stop on stale started row must still veto before stopping"
    );
    assert!(
        !calls.contains(&Call::Start(stale_real_stop_sbx)),
        "pre-dispatch external stop veto in dispatcher.stop must never reach dispatcher.start: {calls:?}"
    );
    let vetoed_subject = store::subject_sandbox(&db.pool, stale_real_stop_sbx)
        .await?
        .expect("stale_real_stop_sbx still exists");
    assert_eq!(vetoed_subject.lifecycle, SandboxLifecycle::Started.as_str());
    assert_eq!(
        vetoed_subject
            .effective_execution()
            .and_then(|exec| converged_inputs.attributed(exec)),
        Some(source()),
        "pre-dispatch external stop veto must leave stale_real_stop_sbx untouched on source()"
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, stale_real_stop_sbx),
        None,
        "pre-dispatch external stop veto must not leave InitiatedStop recorded"
    );
    assert_eq!(
        item(&db.pool, campaign, k8s_converged_evac_sbx).await?,
        ("done".to_owned(), None, 2),
        "converged K8s InitiatedStop with pinned_stop_disk must adopt stop and boot onto target"
    );
    let converged_subject = store::subject_sandbox(&db.pool, k8s_converged_evac_sbx)
        .await?
        .expect("k8s_converged_evac_sbx still exists");
    assert_eq!(
        converged_subject.lifecycle,
        SandboxLifecycle::Started.as_str()
    );
    assert_eq!(
        converged_subject
            .effective_execution()
            .and_then(|exec| converged_inputs.attributed(exec)),
        Some(target()),
        "k8s_converged_evac_sbx must be started with execution bound to target()"
    );
    Ok(())
}
