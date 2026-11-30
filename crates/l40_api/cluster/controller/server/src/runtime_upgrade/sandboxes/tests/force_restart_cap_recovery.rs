//! Post-`MAX_ATTEMPTS` recovery, crashed `StartingOnTarget` failure accounting,
//! retired unpinned Kubernetes stop adoption, and `GuardedStop::Held` target-move
//! skip coverage for `sandbox_force_restarts`.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use pplx_space_public_api::{OperationKind, OperationState, OperationTargetType, PublicSandboxId};
use pplx_space_sandbox_model::SandboxId;

use super::super::dispatcher::{
    GuardedStop, RecordedStop, SandboxUpgradeDispatcher, StartingClaim, TargetStart,
};
use super::super::force_restarts::UNPUBLISHED_EXECUTION;
use super::*;
use crate::runtime_upgrade::CampaignDriver;

#[tokio::test(flavor = "current_thread")]
async fn recovery_edge_cases_fail_crashed_target_start_adopt_retired_k8s_stop_and_skip_migrated_holds()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;
    let crashed_boot = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let retired_unpinned_k8s =
        resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let capped_migrated = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let capped_stopped = resident_on_source(&db.pool, SandboxLifecycle::Stopped, host).await?;
    let held_migrated = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let declined_converged_stop =
        resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;

    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 8,
            per_cluster: 8,
            failure_budget: 5,
            ..force_restart_seed()
        },
    )
    .await?;
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|row| row.id == campaign)
        .expect("campaign unfinished");
    record(
        &db.pool,
        campaign,
        &[
            crashed_boot,
            retired_unpinned_k8s,
            capped_migrated,
            capped_stopped,
            held_migrated,
            declined_converged_stop,
        ],
    )
    .await?;

    let nodes = HashMap::from([
        (crashed_boot, host),
        (retired_unpinned_k8s, host),
        (capped_migrated, host),
        (capped_stopped, host),
        (held_migrated, host),
        (declined_converged_stop, host),
    ]);
    let memory = FakeMemoryRetirement::retired(source());
    let dispatcher = FakeDispatcher::with_nodes(nodes)
        .persisting(db.pool.clone())
        .with_memory_retirement(memory.clone());
    let driver =
        SandboxForceRestartDriver::new(db.pool.clone(), K8S, dispatcher.clone(), memory.clone());

    // 1. Dispatched `StartingOnTarget` that crashes into `'failed'` without
    //    external supersession is selected under `Stranded` and fails against
    //    `failure_budget` (not skipped or left `pending` under `TARGET_STARTING`).
    dispatcher.script_post_claim_start_error(
        crashed_boot,
        DispatchError::Retryable("start RPC timed out after node admission".to_owned()),
    );
    let leased_crashed_1 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[crashed_boot],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let crashed_retry = driver.upgrade(&campaign_row, &leased_crashed_1[0]).await;
    assert!(matches!(crashed_retry, ItemOutcome::Retry(_)));
    assert!(store::finish_item(&db.pool, &leased_crashed_1[0], &crashed_retry).await?);
    set_lifecycle(&db.pool, crashed_boot, "failed").await?;
    let stranded_crashed = driver.stranded_lease_candidates(&campaign_row, 8).await?;
    assert!(
        stranded_crashed.contains(&crashed_boot),
        "stranded selection must surface crashed StartingOnTarget item so it consumes failure_budget"
    );
    let leased_crashed_2 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[crashed_boot],
        Duration::from_secs(30),
        1,
    )
    .await?;
    // A transient `clear_stopped_at` failure during crashed-boot recovery must
    // keep `TARGET_STARTING` intact so `stranded_lease_candidates` re-selects
    // the `'failed'` sandbox and finishes charging `failure_budget`.
    dispatcher
        .state()
        .clear_stopped_at_errors
        .entry(crashed_boot)
        .or_default()
        .push_back(DispatchError::Retryable(
            "clear_stopped_at timed out".to_owned(),
        ));
    let crashed_clear_retry = driver.upgrade(&campaign_row, &leased_crashed_2[0]).await;
    assert!(matches!(crashed_clear_retry, ItemOutcome::Retry(_)));
    assert!(store::finish_item(&db.pool, &leased_crashed_2[0], &crashed_clear_retry).await?);
    assert!(
        driver
            .stranded_lease_candidates(&campaign_row, 8)
            .await?
            .contains(&crashed_boot),
        "crashed StartingOnTarget item must stay stranded-selectable if clear_stopped_at retries"
    );
    let leased_crashed_3 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[crashed_boot],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let expected_crashed_reason =
        "target start after campaign stop settled in failed instead of running on target";
    let crashed_failed = driver.upgrade(&campaign_row, &leased_crashed_3[0]).await;
    assert_eq!(
        crashed_failed,
        ItemOutcome::Failed(ItemError::new(expected_crashed_reason)),
        "expected exact Failed reason when campaign target start settled in failed"
    );
    // Even if the worker loses its lease after `clear_stopped_at` and before
    // `finish_item(Failed)` commits at `attempts < MAX_ATTEMPTS`,
    // `redrive_expired` must transition the item to `failed` rather than
    // returning it to `pending` without its stop record.
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - INTERVAL '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(crashed_boot)
    .execute(&db.pool)
    .await?;
    let mut crashed_redrive_conn = db.pool.acquire().await?;
    let crashed_redrove = store::redrive_expired(
        &mut *crashed_redrive_conn,
        campaign,
        crate::runtime_upgrade::MAX_ATTEMPTS,
    )
    .await?;
    drop(crashed_redrive_conn);
    assert_eq!(
        crashed_redrove,
        store::RedriveReport {
            requeued: 0,
            failed: 1,
        }
    );
    assert_eq!(
        item(&db.pool, campaign, crashed_boot).await?,
        (
            "failed".to_owned(),
            Some(expected_crashed_reason.to_owned()),
            1,
        )
    );
    assert_eq!(dispatcher.recorded_stop(campaign, crashed_boot), None);

    // 2. Unpinned Kubernetes `InitiatedStop` whose `sandbox_k8s_executions` row
    //    retired (`active = false, state = 'stopped'`) between `dispatched_at`
    //    and `sandboxes.lifecycle_changed_at` adopts the converged stop and
    //    cold-boots onto `target()`.
    let leased_unpinned = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[retired_unpinned_k8s],
        Duration::from_secs(30),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_unpinned[0]).await?);
    let pre_unpinned = store::subject_sandbox(&db.pool, retired_unpinned_k8s)
        .await?
        .expect("retired_unpinned_k8s exists");
    assert!(!pre_unpinned.pinned_stop_disk);
    let pre_exec =
        super::fakes::active_k8s_stopped_execution_for_test(&db.pool, retired_unpinned_k8s)
            .await
            .expect("retired_unpinned_k8s must have an active k8s execution");
    let init_ts = to_jiff(pre_unpinned.lifecycle_changed_at);
    let recorded_init = dispatcher
        .record_item_initiated_stop(
            Some(&leased_unpinned[0]),
            retired_unpinned_k8s,
            InitiatedStop {
                initiated_at: init_ts,
                dispatched_at: init_ts,
                k8s_stopped_execution: Some(pre_exec),
            },
        )
        .await
        .expect("active lease records initiated stop");
    dispatcher.state().node_admitted_campaign_stops.insert(
        (campaign, retired_unpinned_k8s),
        recorded_init.dispatched_at,
    );
    let halted_terminated_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "UPDATE sandbox_k8s_executions
         SET active = FALSE,
             state = 'stopped',
             terminated_at = $2 + INTERVAL '5 milliseconds',
             updated_at = $2 + INTERVAL '5 milliseconds'
         WHERE sandbox_id = $1
           AND active
         RETURNING terminated_at"
    ))
    .bind(retired_unpinned_k8s)
    .bind(pre_unpinned.lifecycle_changed_at)
    .fetch_one(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle = 'stopped'
         WHERE id = $1"
    ))
    .bind(retired_unpinned_k8s)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle_changed_at = $2 + INTERVAL '15 milliseconds'
         WHERE id = $1"
    ))
    .bind(retired_unpinned_k8s)
    .bind(halted_terminated_at)
    .execute(&db.pool)
    .await?;
    let unpinned_outcome = driver.upgrade(&campaign_row, &leased_unpinned[0]).await;
    assert_eq!(unpinned_outcome, ItemOutcome::Done);
    assert!(store::finish_item(&db.pool, &leased_unpinned[0], &unpinned_outcome).await?);
    assert_eq!(
        item(&db.pool, campaign, retired_unpinned_k8s).await?.0,
        "done"
    );
    assert_sandbox_on(
        &db.pool,
        retired_unpinned_k8s,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;

    // 3. Post-`MAX_ATTEMPTS` recovery lease whose `StartingOnTarget` saw an
    //    external wake (`public_operations` succeeded) keeps `TARGET_STARTING`
    //    intact while execution state is unpublished (surviving `Release` +
    //    `redrive_expired`), then skips cleanly with `NO_LONGER_ON_SOURCE` once
    //    `target()` publishes.
    sqlx::query(sql!(
        "DELETE FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(capped_migrated)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items SET attempts = $3 WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(capped_migrated)
    .bind(crate::runtime_upgrade::MAX_ATTEMPTS as i64)
    .execute(&db.pool)
    .await?;
    let leased_capped_unpub = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[capped_migrated],
        Duration::from_secs(30),
        1,
    )
    .await?;
    assert_eq!(
        leased_capped_unpub[0].attempts,
        crate::runtime_upgrade::MAX_ATTEMPTS + 1
    );
    assert!(store::mark_run_started(&db.pool, &leased_capped_unpub[0]).await?);
    let stop_odt = time::OffsetDateTime::now_utc();
    let stop_now = to_jiff(stop_odt);
    let stop_fence = StopFence {
        initiated_at: stop_now,
        dispatched_at: stop_now,
        stopped_at: stop_now,
        settled_stopped_at: stop_now,
        k8s_stopped_execution: None,
    };
    dispatcher
        .record_item_stopped_at(
            Some(&leased_capped_unpub[0]),
            capped_migrated,
            None,
            stop_fence.clone(),
        )
        .await;
    let starting_claim = StartingClaim::from_stop(stop_fence);
    dispatcher
        .record_item_starting_on_target(
            campaign,
            SubjectKind::Sandbox,
            capped_migrated,
            starting_claim.clone(),
        )
        .await;
    assert_eq!(
        store::starting_on_target(&db.pool, &leased_capped_unpub[0]).await?,
        Some(true)
    );
    let public_id = PublicSandboxId::from(SandboxId::from_uuid(capped_migrated)).to_string();
    sqlx::query(sql!(
        "INSERT INTO public_operations (
             operation_id, org_id, actor_user_id, kind, target_type, target_id,
             state, requested_at, completed_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
    ))
    .bind(Uuid::now_v7())
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(OperationKind::StartSandbox.as_str())
    .bind(OperationTargetType::Sandbox.as_str())
    .bind(public_id)
    .bind(OperationState::Succeeded.as_str())
    .bind(stop_odt + time::Duration::milliseconds(5))
    .bind(Some(stop_odt + time::Duration::milliseconds(10)))
    .execute(&db.pool)
    .await?;
    let unpub_outcome = driver.upgrade(&campaign_row, &leased_capped_unpub[0]).await;
    assert_eq!(
        unpub_outcome,
        ItemOutcome::Release(ItemError::new(UNPUBLISHED_EXECUTION))
    );
    assert!(store::finish_item(&db.pool, &leased_capped_unpub[0], &unpub_outcome).await?);
    let leased_capped_expired = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[capped_migrated],
        Duration::from_secs(30),
        1,
    )
    .await?;
    assert_eq!(
        leased_capped_expired.len(),
        1,
        "migrating post-cap item must be leased before simulated lease expiry"
    );
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - INTERVAL '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(capped_migrated)
    .execute(&db.pool)
    .await?;
    let mut redrive_conn = db.pool.acquire().await?;
    let redrove = store::redrive_expired(
        &mut *redrive_conn,
        campaign,
        crate::runtime_upgrade::MAX_ATTEMPTS,
    )
    .await?;
    assert_eq!(
        redrove,
        store::RedriveReport {
            requeued: 1,
            failed: 0,
        },
        "migrating post-cap item must requeue to pending rather than failing"
    );
    drop(leased_capped_expired);
    assert_eq!(
        dispatcher.recorded_stop(campaign, capped_migrated),
        Some(RecordedStop::StartingOnTarget(starting_claim)),
        "unpublished Release and post-cap redrive must preserve the dispatcher StartingOnTarget claim until target publication settles"
    );
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, runtime, runtime_version,
             state_format_name, state_format_version, execution_metadata
         )
         VALUES ($1, $2, 'firecracker', '1.14.0', 'firecracker-snapshot', '1',
                 jsonb_build_object('environment', $3::text))"
    ))
    .bind(capped_migrated)
    .bind(host)
    .bind(target().to_string())
    .execute(&db.pool)
    .await?;
    let leased_capped = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[capped_migrated],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let capped_outcome = driver.upgrade(&campaign_row, &leased_capped[0]).await;
    assert_eq!(
        capped_outcome,
        ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE))
    );
    assert_eq!(dispatcher.recorded_stop(campaign, capped_migrated), None);
    // Losing the lease between `clear_stopped_at` and `finish_item(Skipped)` at
    // `attempts > MAX_ATTEMPTS` must keep `TARGET_STARTING` intact so
    // `redrive_expired` re-queues `pending` instead of falsely failing an
    // already-migrated sandbox.
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET lease_expires_at = clock_timestamp() - INTERVAL '1 second'
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(capped_migrated)
    .execute(&db.pool)
    .await?;
    let skip_redrove = store::redrive_expired(
        &mut *redrive_conn,
        campaign,
        crate::runtime_upgrade::MAX_ATTEMPTS,
    )
    .await?;
    assert_eq!(
        skip_redrove,
        store::RedriveReport {
            requeued: 1,
            failed: 0,
        }
    );
    let leased_capped_retry = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[capped_migrated],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let capped_retry_outcome = driver.upgrade(&campaign_row, &leased_capped_retry[0]).await;
    assert_eq!(
        capped_retry_outcome,
        ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE))
    );
    assert!(store::finish_item(&db.pool, &leased_capped_retry[0], &capped_retry_outcome).await?);
    let (capped_migrated_phase, capped_migrated_err, _) =
        item(&db.pool, campaign, capped_migrated).await?;
    assert_eq!(capped_migrated_phase, "skipped");
    assert_eq!(capped_migrated_err.as_deref(), Some(NO_LONGER_ON_SOURCE));
    assert_eq!(dispatcher.recorded_stop(campaign, capped_migrated), None);

    // 3b. When a post-`MAX_ATTEMPTS` item rolls an undispatched `'starting'`
    //     episode back to `'stopped'` under a campaign-owned `StartingOnTarget`
    //     stop, `TARGET_STARTING` clears to `failed` on `runtime_upgrade_items`
    //     while the dispatcher retains the restored `Stopped` receipt so
    //     `resume --retry-failed` can boot the stopped sandbox.
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = $3
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(capped_stopped)
    .bind(crate::runtime_upgrade::MAX_ATTEMPTS as i64)
    .execute(&db.pool)
    .await?;
    let leased_capped_stopped = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[capped_stopped],
        Duration::from_secs(30),
        1,
    )
    .await?;
    assert!(store::mark_run_started(&db.pool, &leased_capped_stopped[0]).await?);
    let pre_stopped = store::subject_sandbox(&db.pool, capped_stopped)
        .await?
        .expect("capped_stopped exists");
    let pre_stopped_exec =
        super::fakes::active_k8s_stopped_execution_for_test(&db.pool, capped_stopped)
            .await
            .expect("capped_stopped must have an active k8s execution");
    let owned_stop_ts = to_jiff(pre_stopped.lifecycle_changed_at);
    let owned_stop_fence = StopFence {
        initiated_at: owned_stop_ts,
        dispatched_at: owned_stop_ts,
        stopped_at: owned_stop_ts,
        settled_stopped_at: owned_stop_ts,
        k8s_stopped_execution: Some(pre_stopped_exec),
    };
    set_lifecycle(&db.pool, capped_stopped, "starting").await?;
    let post_starting = store::subject_sandbox(&db.pool, capped_stopped)
        .await?
        .expect("capped_stopped starting");
    let mut starting_claim = StartingClaim::from_stop(owned_stop_fence.clone());
    starting_claim.starting_at = Some(to_jiff(post_starting.lifecycle_changed_at));
    dispatcher
        .record_item_stopped_at(
            Some(&leased_capped_stopped[0]),
            capped_stopped,
            None,
            starting_claim.stop.clone(),
        )
        .await;
    dispatcher
        .record_item_starting_on_target(
            campaign,
            SubjectKind::Sandbox,
            capped_stopped,
            starting_claim,
        )
        .await;
    let expected_stopped_cap_reason = format!(
        "target start didn't finish within {} attempts",
        crate::runtime_upgrade::MAX_ATTEMPTS
    );
    let stopped_cap_outcome = driver
        .upgrade(&campaign_row, &leased_capped_stopped[0])
        .await;
    assert_eq!(
        stopped_cap_outcome,
        ItemOutcome::Failed(ItemError::new(&expected_stopped_cap_reason)),
        "expected exact non-TARGET_STARTING Failed reason for post-cap undispatched rollback"
    );
    assert!(store::finish_item(&db.pool, &leased_capped_stopped[0], &stopped_cap_outcome).await?);
    let (capped_stopped_phase, capped_stopped_err, _) =
        item(&db.pool, campaign, capped_stopped).await?;
    assert_eq!(capped_stopped_phase, "failed");
    assert_eq!(
        capped_stopped_err.as_deref(),
        Some(expected_stopped_cap_reason.as_str()),
        "settling post-cap rollback to failed must record the exact failure reason in last_error"
    );
    let rolled_back_capped = store::subject_sandbox(&db.pool, capped_stopped)
        .await?
        .expect("capped_stopped rolled back");
    assert_eq!(rolled_back_capped.lifecycle, "stopped");
    assert_eq!(
        dispatcher.recorded_stop(campaign, capped_stopped),
        Some(RecordedStop::Stopped(StopFence {
            settled_stopped_at: to_jiff(rolled_back_capped.lifecycle_changed_at),
            ..owned_stop_fence
        })),
        "post-cap rollback must retire StartingOnTarget to RecordedStop::Stopped preserving full stop ownership and k8s_stopped_execution at the rolled-back timestamp"
    );

    // 4. `GuardedStop::Held` when a concurrent transition already moved the
    //    running sandbox onto `target()` skips rather than spinning in `Release`.
    dispatcher
        .state()
        .move_to_target_after_initiated_stop
        .insert(held_migrated);
    dispatcher.state().stop_script.insert(
        held_migrated,
        GuardedStop::Held("temporary hold after target move".to_owned()),
    );
    let leased_held = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[held_migrated],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let held_outcome = driver.upgrade(&campaign_row, &leased_held[0]).await;
    assert_eq!(
        held_outcome,
        ItemOutcome::Skipped(ItemError::new("temporary hold after target move")),
        "expected Skipped with the hold reason when stop returned Held after sandbox moved onto target"
    );
    assert!(store::finish_item(&db.pool, &leased_held[0], &held_outcome).await?);
    let (held_phase, held_err, _) = item(&db.pool, campaign, held_migrated).await?;
    assert_eq!(held_phase, "skipped");
    assert_eq!(
        held_err.as_deref(),
        Some("temporary hold after target move")
    );
    assert_eq!(dispatcher.recorded_stop(campaign, held_migrated), None);

    // 5. `GuardedStop::Declined` while settling a converged `RecordedStop::Initiated`
    //    that remains eligible for `admit_start` releases the lease preserving
    //    `RecordedStop::Initiated`, so the next lease settles `Initiated -> Stopped`
    //    and cold-boots onto `target()` instead of skipping and stranding `'stopped'`.
    dispatcher.state().admitted_stop_errors.insert(
        declined_converged_stop,
        std::collections::VecDeque::from([DispatchError::Retryable(
            "stop rpc timed out after node admission".to_owned(),
        )]),
    );
    let leased_conv_1 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[declined_converged_stop],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let conv_retry = driver.upgrade(&campaign_row, &leased_conv_1[0]).await;
    assert!(matches!(conv_retry, ItemOutcome::Retry(_)));
    assert!(store::finish_item(&db.pool, &leased_conv_1[0], &conv_retry).await?);
    let Some(RecordedStop::Initiated(expected_conv_init)) =
        dispatcher.recorded_stop(campaign, declined_converged_stop)
    else {
        panic!("expected RecordedStop::Initiated after admitted stop timeout");
    };
    set_lifecycle(
        &db.pool,
        declined_converged_stop,
        SandboxLifecycle::Stopped.as_str(),
    )
    .await?;
    dispatcher.state().stop_script.insert(
        declined_converged_stop,
        GuardedStop::Declined("transient node decline before convergence settled".to_owned()),
    );
    let leased_conv_2 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[declined_converged_stop],
        Duration::from_secs(30),
        1,
    )
    .await?;
    let conv_release = driver.upgrade(&campaign_row, &leased_conv_2[0]).await;
    assert!(
        matches!(conv_release, ItemOutcome::Release(_)),
        "expected Release preserving RecordedStop::Initiated on declined converged stop, got {conv_release:?}"
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, declined_converged_stop),
        Some(RecordedStop::Initiated(expected_conv_init)),
        "Release must preserve RecordedStop::Initiated so the next lease settles it"
    );
    assert!(store::finish_item(&db.pool, &leased_conv_2[0], &conv_release).await?);
    let leased_conv_3 = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[declined_converged_stop],
        Duration::from_secs(30),
        1,
    )
    .await?;
    assert_eq!(
        driver.upgrade(&campaign_row, &leased_conv_3[0]).await,
        ItemOutcome::Done,
        "next lease must settle RecordedStop::Initiated -> Stopped and cold-boot onto target"
    );
    assert!(store::finish_item(&db.pool, &leased_conv_3[0], &ItemOutcome::Done).await?);
    assert_eq!(
        item(&db.pool, campaign, declined_converged_stop).await?.0,
        "done"
    );
    assert_sandbox_on(
        &db.pool,
        declined_converged_stop,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reopened_item_preserves_unstarted_cleanup_across_pre_cleanup_retries() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let campaign = insert_campaign(&db.pool, force_restart_seed()).await?;
    let node = node(&db.pool).await?;
    let sandbox = resident_on_source(&db.pool, SandboxLifecycle::Stopped, node).await?;
    record(&db.pool, campaign, &[sandbox]).await?;

    let dispatcher = FakeDispatcher::default().persisting(db.pool.clone());
    let current_stopped_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox)
    .fetch_one(&db.pool)
    .await?;
    dispatcher.state().item_stopped_at.insert(
        (campaign, sandbox),
        RecordedStop::Stopped(StopFence::at(to_jiff(current_stopped_at))),
    );
    dispatcher.state().stopped_at_read_errors.insert(
        sandbox,
        VecDeque::from([DispatchError::Retryable(
            "transient stopped_at read timeout".to_owned(),
        )]),
    );
    dispatcher.state().clear_stopped_at_errors.insert(
        sandbox,
        VecDeque::from([DispatchError::Retryable(
            "transient clear_stopped_at write timeout".to_owned(),
        )]),
    );

    let driver = SandboxForceRestartDriver::new(
        db.pool.clone(),
        K8S,
        dispatcher.clone(),
        FakeMemoryRetirement::retired(source()),
    );
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|listed| listed.id == campaign)
        .expect("campaign");

    let lease_1 = &lease_one(&db.pool, campaign).await?;
    assert_eq!(store::continuing_run(&db.pool, lease_1).await?, Some(false));
    let retry_1 = driver.upgrade(&campaign_row, lease_1).await;
    assert!(matches!(retry_1, ItemOutcome::Retry(_)));
    assert!(store::finish_item(&db.pool, lease_1, &retry_1).await?);

    let lease_2 = &lease_one(&db.pool, campaign).await?;
    assert_eq!(store::continuing_run(&db.pool, lease_2).await?, Some(false));
    let retry_2 = driver.upgrade(&campaign_row, lease_2).await;
    assert!(matches!(retry_2, ItemOutcome::Retry(_)));
    assert!(store::finish_item(&db.pool, lease_2, &retry_2).await?);
    assert_eq!(
        dispatcher.recorded_stop(campaign, sandbox),
        Some(RecordedStop::Stopped(StopFence::at(to_jiff(
            current_stopped_at
        ))))
    );

    let lease_3 = &lease_one(&db.pool, campaign).await?;
    assert_eq!(store::continuing_run(&db.pool, lease_3).await?, Some(false));
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items \
         SET lease_expires_at = NOW() - INTERVAL '1 second' \
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign.0)
    .bind(sandbox)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        store::redrive_expired(&db.pool, campaign, 10).await?,
        store::RedriveReport {
            requeued: 1,
            failed: 0,
        }
    );

    let lease_4 = &lease_one(&db.pool, campaign).await?;
    assert_eq!(store::continuing_run(&db.pool, lease_4).await?, Some(false));
    assert!(
        store::finish_item(
            &db.pool,
            lease_4,
            &store::ItemOutcome::Failed(store::ItemError::new(
                "the upgrade didn't finish within 60s",
            )),
        )
        .await?
    );
    store::pause_campaign(
        &db_handle(&db.pool),
        campaign,
        &store::PhaseChange::default(),
    )
    .await?;
    store::resume_campaign(
        &db_handle(&db.pool),
        campaign,
        &store::PhaseChange::default(),
        true,
    )
    .await?;
    let resumed_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|listed| listed.id == campaign)
        .expect("resumed campaign");

    let lease_5 = &lease_one(&db.pool, campaign).await?;
    assert_eq!(store::continuing_run(&db.pool, lease_5).await?, Some(false));
    let skipped = driver.upgrade(&resumed_row, lease_5).await;
    assert_eq!(
        skipped,
        store::ItemOutcome::Skipped(store::ItemError::new(
            "the sandbox is stopped, which this campaign doesn't upgrade"
        ))
    );
    assert!(store::finish_item(&db.pool, lease_5, &skipped).await?);
    assert_eq!(dispatcher.recorded_stop(campaign, sandbox), None);
    assert!(dispatcher.calls().is_empty());

    set_lifecycle(&db.pool, sandbox, SandboxLifecycle::Started.as_str()).await?;
    assert_eq!(
        dispatcher
            .stop(
                lease_5,
                true,
                SandboxId::from_uuid(sandbox),
                source(),
                target(),
            )
            .await?,
        GuardedStop::Held("the campaign item lease is no longer active".to_owned())
    );
    let current_lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(current_lifecycle, SandboxLifecycle::Started.as_str());
    assert_eq!(
        dispatcher.recorded_stop(campaign, sandbox),
        None,
        "stale lease stop neither stops the sandbox nor writes a stop receipt"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn crashed_target_start_retries_cleanup_before_failing_and_settles_on_unreachable_node()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let live_node = node(&db.pool).await?;
    let dead_node = node(&db.pool).await?;

    let cleanup_retry = resident_on_source(&db.pool, SandboxLifecycle::Started, live_node).await?;
    let cleanup_deleted =
        resident_on_source(&db.pool, SandboxLifecycle::Started, live_node).await?;
    let unreachable_crashed =
        resident_on_source(&db.pool, SandboxLifecycle::Started, dead_node).await?;

    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 8,
            per_cluster: 8,
            failure_budget: 8,
            ..force_restart_seed()
        },
    )
    .await?;
    record(
        &db.pool,
        campaign,
        &[cleanup_retry, cleanup_deleted, unreachable_crashed],
    )
    .await?;

    let dispatcher = FakeDispatcher::with_nodes(HashMap::from([
        (cleanup_retry, live_node),
        (cleanup_deleted, live_node),
        (unreachable_crashed, dead_node),
    ]))
    .persisting(db.pool.clone());
    for sbx in [cleanup_retry, cleanup_deleted, unreachable_crashed] {
        dispatcher.script_post_claim_start_error(
            sbx,
            DispatchError::Retryable(
                "node status rpc timed out after claiming starting".to_owned(),
            ),
        );
    }
    let retirement = FakeMemoryRetirement::retired(source());
    let driver = SandboxForceRestartDriver::new(
        db.pool.clone(),
        K8S,
        dispatcher.clone(),
        retirement.clone(),
    );
    let campaign_row = store::list_unfinished(&db.pool)
        .await?
        .into_iter()
        .find(|listed| listed.id == campaign)
        .expect("campaign");

    // Attempt 1: stop + claim `StartingOnTarget` on all three sandboxes, then time out.
    let first_batch = store::lease_items(
        &Db::from(db.pool.clone()),
        campaign,
        Duration::from_secs(30),
        8,
    )
    .await?;
    assert_eq!(first_batch.len(), 3);
    for leased in &first_batch {
        let out = driver.upgrade(&campaign_row, leased).await;
        assert!(matches!(out, store::ItemOutcome::Retry(_)), "got {out:?}");
        assert!(store::finish_item(&db.pool, leased, &out).await?);
    }

    // All three target boots crash into `failed` (`quarantined` on the unreachable node).
    set_lifecycle(&db.pool, cleanup_retry, SandboxLifecycle::Failed.as_str()).await?;
    set_lifecycle(&db.pool, cleanup_deleted, SandboxLifecycle::Failed.as_str()).await?;
    set_lifecycle(
        &db.pool,
        unreachable_crashed,
        SandboxLifecycle::Quarantined.as_str(),
    )
    .await?;

    // Inject transient `clear_stopped_at` errors on `cleanup_retry` and `cleanup_deleted`
    // so Attempt 2 records `CLEANUP_PENDING` and returns `Retry` while `stopped_at` stays set.
    for sbx in [cleanup_retry, cleanup_deleted] {
        dispatcher.state().clear_stopped_at_errors.insert(
            sbx,
            VecDeque::from([DispatchError::Retryable(
                "transient clear_stopped_at failure".to_owned(),
            )]),
        );
    }
    // Take `dead_node` offline before Attempt 2: `unreachable_crashed` (`starting_on_target`
    // with terminal `quarantined` lifecycle on an unreachable node) must still be selected
    // by `stranded_lease_candidates`, leased by `lease_selected_items`, and settled as
    // `Failed` while the upgrade edge is absent and `dead_node` remains unreachable.
    upsert_snapshot(
        &db.pool,
        dead_node,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;

    let expected_failed_reason =
        "target start after campaign stop settled in failed instead of running on target";
    let expected_quarantined_reason =
        "target start after campaign stop settled in quarantined instead of running on target";

    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = '{}' WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .execute(&db.pool)
    .await?;
    let stranded_ids = driver
        .stranded_lease_candidates(&campaign_row, 8)
        .await
        .expect("selecting stranded candidates");
    assert!(
        stranded_ids.contains(&unreachable_crashed),
        "crashed StartingOnTarget item on an unreachable node must be selected as a stranded continuation candidate: {stranded_ids:?}"
    );
    let stranded_leased = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[unreachable_crashed],
        Duration::from_secs(30),
        8,
    )
    .await?;
    assert_eq!(
        stranded_leased
            .iter()
            .map(|leased| leased.subject_id)
            .collect::<Vec<_>>(),
        vec![unreachable_crashed],
        "crashed StartingOnTarget item on an unreachable node must lease through lease_selected_items while the upgrade edge is absent"
    );
    let stranded_out = driver.upgrade(&campaign_row, &stranded_leased[0]).await;
    assert_eq!(
        stranded_out,
        store::ItemOutcome::Failed(store::ItemError::new(expected_quarantined_reason))
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, unreachable_crashed),
        None
    );
    assert!(store::finish_item(&db.pool, &stranded_leased[0], &stranded_out).await?);

    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = ARRAY[$2] WHERE environment_ref = $1"
    ))
    .bind(source().to_string())
    .bind(target().to_string())
    .execute(&db.pool)
    .await?;

    let second_batch = store::lease_items(
        &Db::from(db.pool.clone()),
        campaign,
        Duration::from_secs(30),
        8,
    )
    .await?;
    assert_eq!(
        second_batch.len(),
        2,
        "both remaining items on live_node must be leased via ordinary lease_items"
    );

    for leased in &second_batch {
        let out = driver.upgrade(&campaign_row, leased).await;
        assert!(
            matches!(out, store::ItemOutcome::Retry(_)),
            "clear_stopped_at error must keep item in Retry before terminal Failed: {out:?}"
        );
        assert!(
            dispatcher
                .recorded_stop(campaign, leased.subject_id)
                .is_some(),
            "recorded stop remains present until clear_stopped_at succeeds"
        );
        assert!(store::finish_item(&db.pool, leased, &out).await?);
    }
    assert_eq!(
        item(&db.pool, campaign, unreachable_crashed).await?,
        (
            "failed".to_owned(),
            Some(expected_quarantined_reason.to_owned()),
            1
        )
    );
    assert_eq!(item(&db.pool, campaign, cleanup_retry).await?.0, "pending");
    assert_eq!(
        item(&db.pool, campaign, cleanup_deleted).await?.0,
        "pending"
    );

    // Delete `cleanup_deleted` between Attempt 2's failed `clear_stopped_at` and Attempt 3:
    // both `cleanup_retry` (finishing `clear_stopped_at`) and `cleanup_deleted` (nodeless)
    // must promote to `Failed` with the original boot failure reason rather than `Skipped`.
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(cleanup_deleted)
        .execute(&db.pool)
        .await?;
    dispatcher
        .state()
        .item_stopped_at
        .remove(&(campaign, cleanup_deleted));

    let third_batch = store::lease_items(
        &Db::from(db.pool.clone()),
        campaign,
        Duration::from_secs(30),
        8,
    )
    .await?;
    assert_eq!(third_batch.len(), 2);
    for leased in &third_batch {
        let out = driver.upgrade(&campaign_row, leased).await;
        assert_eq!(
            out,
            store::ItemOutcome::Failed(store::ItemError::new(expected_failed_reason)),
            "sandbox {} must finish Failed with the preserved boot failure reason",
            leased.subject_id
        );
        assert!(store::finish_item(&db.pool, leased, &out).await?);
        assert_eq!(dispatcher.recorded_stop(campaign, leased.subject_id), None);
    }
    for sbx in [cleanup_retry, cleanup_deleted] {
        assert_eq!(
            item(&db.pool, campaign, sbx).await?,
            (
                "failed".to_owned(),
                Some(expected_failed_reason.to_owned()),
                1
            )
        );
    }
    Ok(())
}

#[tokio::test]
async fn post_cap_commit_boundary_rollback_fences_superseded_commit_and_admits_intact_abort()
-> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    seed_policy(&db.pool, RuntimeEnvironmentState::Deprecated, true).await?;
    let host = node(&db.pool).await?;
    let superseded_post_cap = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;
    let aborted_post_cap = resident_on_source(&db.pool, SandboxLifecycle::Started, host).await?;

    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 4,
            per_cluster: 4,
            failure_budget: 2,
            ..force_restart_seed()
        },
    )
    .await?;
    record(&db.pool, campaign, &[superseded_post_cap, aborted_post_cap]).await?;
    for sbx in [superseded_post_cap, aborted_post_cap] {
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items
             SET attempts = $3
             WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(campaign)
        .bind(sbx)
        .bind(crate::runtime_upgrade::MAX_ATTEMPTS as i64)
        .execute(&db.pool)
        .await?;
    }

    let dispatcher = FakeDispatcher::with_nodes(HashMap::from([
        (superseded_post_cap, host),
        (aborted_post_cap, host),
    ]))
    .persisting(db.pool.clone());
    // Script `AlreadyOnTarget` on source-resident `aborted_post_cap` to verify
    // that persisting `start` derives `TargetStart::Started` from the locked
    // attribution read rather than letting a scripted success override it.
    dispatcher.script_start(aborted_post_cap, vec![Ok(TargetStart::AlreadyOnTarget)]);

    // 1) Post-cap (`attempts > MAX_ATTEMPTS`, where recovery leaves
    //    `last_error = "while starting on target"` untouched) committed rollback
    //    followed by an independent `sandboxes` write must retain the start
    //    fence and reject node admission with `TargetStart::NotOnTarget`.
    let superseded_lease = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[superseded_post_cap],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("superseded_post_cap leased");
    assert_eq!(
        superseded_lease.attempts,
        crate::runtime_upgrade::MAX_ATTEMPTS + 1
    );
    assert!(store::mark_run_started(&db.pool, &superseded_lease).await?);
    let GuardedStop::Stopped(superseded_stop) = dispatcher
        .stop(
            &superseded_lease,
            true,
            SandboxId::from_uuid(superseded_post_cap),
            source(),
            target(),
        )
        .await?
    else {
        panic!("expected GuardedStop::Stopped for superseded_post_cap");
    };
    let (superseded_rx, superseded_release_tx) =
        dispatcher.pause_start_before_admission(superseded_post_cap);
    let superseded_dispatcher = dispatcher.clone();
    let superseded_lease_for_start = superseded_lease.clone();
    let mut superseded_start_task = tokio::spawn(async move {
        superseded_dispatcher
            .start(
                &superseded_lease_for_start,
                SandboxId::from_uuid(superseded_post_cap),
                superseded_stop,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(
        &mut superseded_start_task,
        superseded_rx,
        "post-cap paused start before superseded committed rollback",
    )
    .await;
    let Some(RecordedStop::StartingOnTarget(superseded_claim)) =
        dispatcher.recorded_stop(campaign, superseded_post_cap)
    else {
        panic!("expected StartingOnTarget claim for superseded_post_cap");
    };
    let superseded_commit_tx = dispatcher
        .cancel_recovery_during_commit(
            &superseded_lease,
            superseded_post_cap,
            superseded_claim.clone(),
        )
        .await;
    superseded_commit_tx
        .send(true)
        .expect("committing cancelled post-cap rollback");
    // Waits on the rollback session's `sandboxes` row lock, verifies the
    // rollback settled the row in `stopped`, then advances
    // `lifecycle_changed_at` so `exact_rollback_owns_stopped` is false while
    // `runtime_upgrade_items.last_error` still has `while starting on target`.
    let mut supersede_tx = db.pool.begin().await?;
    let _locked: Option<i32> =
        sqlx::query_scalar(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(superseded_post_cap)
            .fetch_optional(&mut *supersede_tx)
            .await?;
    let superseded_rows = sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle_changed_at = lifecycle_changed_at + INTERVAL '1 millisecond'
         WHERE id = $1
           AND lifecycle = $2"
    ))
    .bind(superseded_post_cap)
    .bind(SandboxLifecycle::Stopped.as_str())
    .execute(&mut *supersede_tx)
    .await?
    .rows_affected();
    assert_eq!(
        superseded_rows, 1,
        "post-cap rollback commit must settle the sandbox in stopped before superseding lifecycle_changed_at"
    );
    supersede_tx.commit().await?;
    assert_eq!(
        store::starting_on_target(&db.pool, &superseded_lease).await?,
        Some(true),
        "post-cap rollback commit must retain starting_on_target so recovery eligibility survives lease loss"
    );
    superseded_release_tx
        .send(())
        .expect("resuming post-cap start after superseded committed rollback");
    let superseded_outcome = tokio::time::timeout(Duration::from_secs(5), superseded_start_task)
        .await
        .expect("superseded post-cap start timed out")
        .expect("joining superseded post-cap start")
        .expect("superseded post-cap start result");
    assert!(
        matches!(superseded_outcome, TargetStart::NotOnTarget(_)),
        "post-cap committed rollback superseded by an independent write must still fail admission, got {superseded_outcome:?}"
    );
    assert!(
        dispatcher
            .node_admitted_starts(campaign, superseded_post_cap)
            .is_empty(),
        "post-cap committed rollback must never admit the old start episode"
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, superseded_post_cap),
        Some(RecordedStop::StartingOnTarget(superseded_claim)),
        "post-cap committed rollback superseded by an independent write must retain StartingOnTarget rather than restoring Stopped ownership"
    );
    assert_eq!(
        store::starting_on_target(&db.pool, &superseded_lease).await?,
        Some(true),
        "resumed superseded post-cap start must retain durable starting_on_target after returning NotOnTarget"
    );

    // 2) Post-cap aborted rollback with the original `'starting'` episode still
    //    intact must remove the provisional fence, admit onto the node, and
    //    report `TargetStart::Started` on a source-to-target boot.
    let aborted_lease = store::lease_selected_items(
        &Db::from(db.pool.clone()),
        campaign,
        &[aborted_post_cap],
        Duration::from_secs(60),
        1,
    )
    .await?
    .pop()
    .expect("aborted_post_cap leased");
    assert_eq!(
        aborted_lease.attempts,
        crate::runtime_upgrade::MAX_ATTEMPTS + 1
    );
    assert!(store::mark_run_started(&db.pool, &aborted_lease).await?);
    let GuardedStop::Stopped(aborted_stop) = dispatcher
        .stop(
            &aborted_lease,
            true,
            SandboxId::from_uuid(aborted_post_cap),
            source(),
            target(),
        )
        .await?
    else {
        panic!("expected GuardedStop::Stopped for aborted_post_cap");
    };
    let (aborted_rx, aborted_release_tx) =
        dispatcher.pause_start_before_admission(aborted_post_cap);
    let aborted_dispatcher = dispatcher.clone();
    let aborted_lease_for_start = aborted_lease.clone();
    let mut aborted_start_task = tokio::spawn(async move {
        aborted_dispatcher
            .start(
                &aborted_lease_for_start,
                SandboxId::from_uuid(aborted_post_cap),
                aborted_stop,
                source(),
                target(),
            )
            .await
    });
    await_claimed_start(
        &mut aborted_start_task,
        aborted_rx,
        "post-cap paused start before aborted commit-boundary recovery",
    )
    .await;
    let Some(RecordedStop::StartingOnTarget(aborted_claim)) =
        dispatcher.recorded_stop(campaign, aborted_post_cap)
    else {
        panic!("expected StartingOnTarget claim for aborted_post_cap");
    };
    let aborted_commit_tx = dispatcher
        .cancel_recovery_during_commit(&aborted_lease, aborted_post_cap, aborted_claim.clone())
        .await;
    aborted_release_tx
        .send(())
        .expect("resuming post-cap start while aborting rollback still holds row lock");
    dispatcher
        .wait_until_resolver_blocked_by_rollback(&db.pool, aborted_post_cap, &aborted_start_task)
        .await;
    aborted_commit_tx
        .send(false)
        .expect("aborting cancelled post-cap rollback");
    let aborted_outcome = tokio::time::timeout(Duration::from_secs(5), aborted_start_task)
        .await
        .expect("aborted post-cap start timed out")
        .expect("joining aborted post-cap start")
        .expect("aborted post-cap start result");
    assert_eq!(
        aborted_outcome,
        TargetStart::Started,
        "post-cap aborted rollback must admit intact starting episode and report Started on source-to-target boot"
    );
    assert_eq!(
        dispatcher.node_admitted_starts(campaign, aborted_post_cap),
        vec![aborted_claim.starting_at]
    );
    assert_eq!(
        dispatcher.recorded_stop(campaign, aborted_post_cap),
        Some(RecordedStop::StartedOnTarget(aborted_claim.stop)),
        "post-cap aborted rollback must promote recorded_stop to StartedOnTarget once target boot settles"
    );
    assert_eq!(
        store::started_on_target(&db.pool, &aborted_lease).await?,
        Some(true),
        "post-cap aborted rollback must persist durable started_on_target once target boot settles"
    );
    assert_sandbox_on(
        &db.pool,
        aborted_post_cap,
        SandboxLifecycle::Started,
        Some(target()),
    )
    .await?;
    Ok(())
}
