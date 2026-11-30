//! Concurrency, shared-deadline, and template-campaign ordering tests for the
//! runtime-environment policy writes.

use super::*;

/// When a repeated block defers scanning `sandboxes` until `lock_generation`
/// reveals a concurrent unblock, it drops the policy transaction before
/// scanning `sandboxes` so `share_lock_default` callers never wait behind the
/// fleet scan.
#[tokio::test(flavor = "current_thread")]
async fn deferred_block_sandbox_scan_does_not_hold_the_policy_row_lock() -> TestResult {
    let Some(h) = harness_with_connections(6).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let (status, _) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = h
        .set_state(e0, json!({"state": "blocked", "reason": "initial"}))
        .await;
    assert_eq!(status, StatusCode::OK);

    // Hold E0's unblock uncommitted while also holding `sandboxes` in
    // `ACCESS EXCLUSIVE MODE`, so once the unblock commits and the block drops
    // its first transaction to scan `sandboxes`, the scan parks deterministically
    // on `sandboxes`.
    let mut unblock = h.db.pool.begin().await?;
    let change = PolicyChange {
        actor: Some(h.user_id),
        reason: PolicyChangeReason::new("re-allow")?,
    };
    policy_store::set_environment_state(
        &mut *unblock,
        e0,
        RuntimeEnvironmentState::Allowed,
        &change,
    )
    .await?;

    let mut sandbox_lock = h.db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *sandbox_lock)
        .await?;
    let sandbox_holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *sandbox_lock)
        .await?;

    let (app, token) = (h.app.clone(), h.token.clone());
    let block = tokio::spawn(async move {
        call(
            &app,
            &token,
            Method::PUT,
            &state_path(e0),
            Some(json!({"state": "blocked", "reason": "repeat"})),
        )
        .await
    });

    // Wait for `block` to reach `lock_generation` behind `unblock`, then commit
    // `unblock` so `block` enters its deferred `sandboxes` scan.
    let wait_until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(sql!(
            "SELECT COUNT(*) FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event_type = 'Lock'"
        ))
        .fetch_one(&h.db.pool)
        .await?;
        if waiting > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_until,
            "the block never waited on the policy row lock"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    unblock.commit().await?;

    // Wait until the deferred `sandboxes` scan is parked on `sandbox_lock`.
    loop {
        let parked_on_sandboxes: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE $1 = ANY(pg_blocking_pids(pid))
             )",
        )
        .bind(sandbox_holder)
        .fetch_one(&h.db.pool)
        .await?;
        if parked_on_sandboxes {
            break;
        }
        assert!(
            tokio::time::Instant::now() < wait_until,
            "the deferred block scan never parked on sandboxes"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Prove `runtime_environment_policy` is NOT locked during the deferred
    // `sandboxes` scan: `FOR UPDATE NOWAIT` acquires immediately.
    let mut probe = h.db.pool.begin().await?;
    let locked_gen: i64 = sqlx::query_scalar(sql!(
        "SELECT generation FROM runtime_environment_policy FOR UPDATE NOWAIT"
    ))
    .fetch_one(&mut *probe)
    .await?;
    assert!(locked_gen >= 2);
    probe.rollback().await?;

    sandbox_lock.rollback().await?;
    let (status, body) = block.await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}

/// Template tags committed while `sandboxes` is scanning still gate both the
/// first default and an environment block, because `template_release_population`
/// runs on the `READ COMMITTED` write transaction after `lock_generation`.
#[tokio::test(flavor = "current_thread")]
async fn template_tag_committed_during_sandbox_scan_still_refuses_first_default_and_block()
-> TestResult {
    let Some(h) = harness_with_connections(6).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let release =
        insert_template_release(&h.db.pool, "raced-tag", Some(metadata(Some(e0)))).await?;

    // 1. First default (`e1`) while a tag on `e0`'s release commits mid-scan.
    let mut sandbox_lock = h.db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *sandbox_lock)
        .await?;
    let sandbox_holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *sandbox_lock)
        .await?;

    let (app, token) = (h.app.clone(), h.token.clone());
    let first_default = tokio::spawn(async move {
        call(
            &app,
            &token,
            Method::PUT,
            "/admin/api/v1/runtime-environments/default",
            Some(json!({"environment_ref": e1.to_string(), "reason": "roll forward"})),
        )
        .await
    });
    let wait_until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let parked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(sandbox_holder)
        .fetch_one(&h.db.pool)
        .await?;
        if parked {
            break;
        }
        assert!(tokio::time::Instant::now() < wait_until);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tag_release(&h.db.pool, release, "raced-tag", "latest").await?;
    sandbox_lock.rollback().await?;

    let (status, body) = first_default.await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["at_risk"]["environments"], json!([e0.to_string()]));
    assert_eq!(body["at_risk"]["bound"]["template_releases_in_use"], 1);
    assert_eq!(h.generation().await?, 0);

    // 2. Allow `e0`, set default `e1`, clear the tag, then re-tag `e0`'s release
    //    while `PUT .../{e0}/state` (`blocked`) is mid-scan on `sandboxes`.
    sqlx::query(sql!(
        "DELETE FROM template_release_tags WHERE template_release_id = $1"
    ))
    .bind(release)
    .execute(&h.db.pool)
    .await?;
    assert_eq!(
        h.set_state(e0, json!({"state": "allowed", "reason": "keep e0"}))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);

    let mut sandbox_lock = h.db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *sandbox_lock)
        .await?;
    let sandbox_holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *sandbox_lock)
        .await?;

    let (app, token) = (h.app.clone(), h.token.clone());
    let block = tokio::spawn(async move {
        call(
            &app,
            &token,
            Method::PUT,
            &state_path(e0),
            Some(json!({"state": "blocked", "reason": "retire e0"})),
        )
        .await
    });
    loop {
        let parked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(sandbox_holder)
        .fetch_one(&h.db.pool)
        .await?;
        if parked {
            break;
        }
        assert!(tokio::time::Instant::now() < wait_until);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tag_release(&h.db.pool, release, "raced-tag", "latest").await?;
    sandbox_lock.rollback().await?;

    let (status, body) = block.await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["at_risk"]["environments"], json!([e0.to_string()]));
    assert_eq!(body["at_risk"]["bound"]["template_releases_in_use"], 1);
    Ok(())
}

/// When `sandboxes` or policy lock waits exceed the shared request deadline,
/// `population_within`, `set_default_within`, and `set_state_within` answer
/// `503 Service Unavailable` instead of `500` or hanging past the caller's HTTP
/// timeout, and leave the policy generation unchanged.
#[tokio::test(flavor = "current_thread")]
async fn population_and_policy_writes_return_503_when_their_shared_deadline_expires() -> TestResult
{
    let Some(h) = harness_with_connections(5).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let actor: crate::models::User = sqlx::query_as("SELECT * FROM users WHERE id = $1")
        .bind(h.user_id)
        .fetch_one(&h.db.pool)
        .await?;
    let budget = Duration::from_millis(60);

    let mut sandbox_lock = h.db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *sandbox_lock)
        .await?;

    let pop_resp = population_within(&h.state, budget).await;
    assert_eq!(pop_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    let change = PolicyChange {
        actor: Some(h.user_id),
        reason: PolicyChangeReason::new("first-default")?,
    };
    let default_resp = set_default_within(&h.state, &actor, None, e1, change, false, budget).await;
    assert_eq!(default_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(h.generation().await?, 0);

    sandbox_lock.rollback().await?;

    // Set up `e0` allowed under default `e1`, then re-lock `sandboxes` and
    // verify `set_state_within` (`blocked`) also answers `503` without changing
    // generation.
    assert_eq!(
        h.set_state(e0, json!({"state": "allowed", "reason": "allow e0"}))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);
    let generation_before = h.generation().await?;

    let mut sandbox_lock = h.db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *sandbox_lock)
        .await?;
    let block_change = PolicyChange {
        actor: Some(h.user_id),
        reason: PolicyChangeReason::new("block-e0")?,
    };
    let state_resp = set_state_within(
        &h.state,
        &actor,
        None,
        e0,
        RuntimeEnvironmentState::Blocked,
        block_change,
        false,
        budget,
    )
    .await;
    assert_eq!(state_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(h.generation().await?, generation_before);

    sandbox_lock.rollback().await?;
    h.db.pool.close().await;
    Ok(())
}

/// The cluster's first default stops every environment with no state, so it's
/// refused while an unfinished template campaign moves one of them, and the
/// refusal also reports the work it would stop. `strand: true` sets it anyway.
#[tokio::test(flavor = "current_thread")]
async fn the_first_default_is_refused_while_a_template_campaign_moves_an_environment_it_stops()
-> TestResult {
    use pplx_space_runtime_upgrade_campaign_store::test_support::{CampaignSeed, insert_campaign};
    use pplx_space_runtime_upgrade_campaign_store::{CampaignKind, CampaignPhase};

    let Some(h) = harness().await? else {
        return Ok(());
    };
    let (e0, e1, e2) = (environment(0), environment(1), environment(2));
    let campaign = |from, to| CampaignSeed {
        from,
        to,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Paused,
        ..CampaignSeed::default()
    };
    // A campaign from the new default doesn't hold it: the default executes.
    insert_campaign(&h.db.pool, campaign(e1, e2)).await?;
    // One from E0, which has no state, does.
    let holding = insert_campaign(&h.db.pool, campaign(e0, e1)).await?;

    let (status, body) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(
        &body,
        &format!(
            "template runtime upgrade campaign {holding} still moves environment {e0}'s \
             releases, which the cluster's first default stops"
        ),
    );
    // The campaign waits for E1 to be the default, so the refusal names the
    // way through that doesn't stop E0.
    assert_error_contains(&body, &format!("record a state for {e0} first"));
    assert!(body.get("at_risk").is_none(), "nothing else stops: {body}");
    assert_eq!(h.generation().await?, 0, "nothing changed");

    // With work bound to E0 too, the refusal reports it, since strand: true
    // waives both.
    let tagged = insert_template_release(&h.db.pool, "tagged", Some(metadata(Some(e0)))).await?;
    tag_release(&h.db.pool, tagged, "tagged", "latest").await?;
    let (status, body) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, &format!("campaign {holding}"));
    assert_eq!(body["at_risk"]["environments"], json!([e0.to_string()]));
    assert_eq!(body["at_risk"]["bound"]["template_releases_in_use"], 1);
    assert_eq!(h.generation().await?, 0, "nothing changed");

    let (status, body) = h
        .put(
            "/admin/api/v1/runtime-environments/default",
            json!({"environment_ref": e1.to_string(), "reason": "move on", "strand": true}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        policy_store::get(&h.db.pool).await?.default_environment,
        Some(e1)
    );
    Ok(())
}

/// A template campaign whose source keeps executing doesn't hold the first
/// default.
#[tokio::test(flavor = "current_thread")]
async fn the_first_default_passes_a_template_campaign_whose_source_keeps_executing() -> TestResult {
    use pplx_space_runtime_upgrade_campaign_store::test_support::{CampaignSeed, insert_campaign};
    use pplx_space_runtime_upgrade_campaign_store::{CampaignKind, CampaignPhase};

    let Some(h) = harness().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    insert_template_release(&h.db.pool, "seed", Some(metadata(Some(e0)))).await?;
    insert_campaign(
        &h.db.pool,
        CampaignSeed {
            from: e0,
            to: e1,
            kind: CampaignKind::Templates,
            phase: CampaignPhase::Rolling,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let (status, body) = h
        .set_state(
            e0,
            json!({"state": "deprecated", "reason": "keep E0 running"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}

/// A template campaign starting while the first default is written can't slip
/// past it: the default takes the start lock of each environment with
/// template releases that it stops, so it waits for the start to commit and
/// then sees the campaign.
#[tokio::test(flavor = "current_thread")]
async fn the_first_default_waits_for_a_template_campaign_starting_on_an_environment_it_stops()
-> TestResult {
    use pplx_space_runtime_upgrade_campaign_store::test_support::{CampaignSeed, insert_campaign};
    use pplx_space_runtime_upgrade_campaign_store::{
        self as campaign_store, CampaignKind, CampaignPhase,
    };

    // The start's transaction, the default's and the lock poll's.
    let Some(h) = harness_with_connections(4).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    insert_template_release(&h.db.pool, "seed", Some(metadata(Some(e0)))).await?;
    // A start in flight, as `create_campaign` makes one: E0's start lock
    // held, the campaign written but not committed.
    let mut start = h.db.pool.begin().await?;
    assert_eq!(
        campaign_store::unfinished_from_locked(&mut *start, CampaignKind::Templates, e0).await?,
        None
    );
    let starting = insert_campaign(
        &mut *start,
        CampaignSeed {
            from: e0,
            to: e1,
            kind: CampaignKind::Templates,
            phase: CampaignPhase::Canary,
            ..CampaignSeed::default()
        },
    )
    .await?;

    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *start)
        .await?;
    // Commit the start only once the default waits on its lock, so the
    // default can't have read past the start before it committed.
    let ((status, body), committed) = tokio::join!(h.set_default(e1), async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            // Something waits on the start's backend: the default, on its
            // start lock.
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE $1 = ANY(pg_blocking_pids(pid))
                 )",
            )
            .bind(holder)
            .fetch_one(&h.db.pool)
            .await?;
            if waiting {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err("the default never waited on the start lock".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        start.commit().await?;
        TestResult::Ok(())
    });
    committed?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, &format!("campaign {starting}"));
    assert_eq!(h.generation().await?, 0, "nothing changed");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_block_is_refused_while_an_unfinished_template_campaign_moves_the_environment()
-> TestResult {
    use pplx_space_runtime_upgrade_campaign_store::test_support::{CampaignSeed, insert_campaign};
    use pplx_space_runtime_upgrade_campaign_store::{CampaignKind, CampaignPhase};

    let Some(h) = harness().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let (status, _) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::OK);
    // Allowed, so a block stops it and the campaign check runs: with no
    // state under a default it already doesn't execute.
    let (status, body) = h
        .set_state(e0, json!({"state": "allowed", "reason": "keep it"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let campaign = |kind, phase| CampaignSeed {
        from: e0,
        to: e1,
        kind,
        phase,
        ..CampaignSeed::default()
    };
    let block = || h.set_state(e0, json!({"state": "blocked", "reason": "0-day"}));

    // A finished template campaign and an unfinished sandbox campaign don't
    // hold the block.
    insert_campaign(
        &h.db.pool,
        campaign(CampaignKind::Templates, CampaignPhase::Completed),
    )
    .await?;
    insert_campaign(
        &h.db.pool,
        campaign(CampaignKind::Sandboxes, CampaignPhase::Rolling),
    )
    .await?;
    let (status, body) = block().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .set_state(e0, json!({"state": "allowed", "reason": "undo"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // An unfinished template campaign does, and the refusal names it.
    let holding = insert_campaign(
        &h.db.pool,
        campaign(CampaignKind::Templates, CampaignPhase::Paused),
    )
    .await?;
    let generation = h.generation().await?;
    let (status, body) = block().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(
        &body,
        &format!("template runtime upgrade campaign {holding} still moves"),
    );
    assert!(body.get("at_risk").is_none(), "nothing else stops: {body}");
    assert_eq!(h.generation().await?, generation, "nothing changed");

    // With work bound to the environment too, the refusal reports it, since
    // the strand: true that overrides the campaign also waives that work.
    let tagged = insert_template_release(&h.db.pool, "tagged", Some(metadata(Some(e0)))).await?;
    tag_release(&h.db.pool, tagged, "tagged", "latest").await?;
    let (status, body) = block().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, &format!("campaign {holding}"));
    assert_eq!(body["at_risk"]["bound"]["template_releases_in_use"], 1);

    // Deprecating doesn't stop the releases, so it isn't held.
    let (status, body) = h
        .set_state(e0, json!({"state": "deprecated", "reason": "superseded"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .set_state(
            e0,
            json!({"state": "blocked", "reason": "0-day", "strand": true}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Blocking it again, say to update the reason, stops nothing new.
    let (status, body) = h
        .set_state(
            e0,
            json!({"state": "blocked", "reason": "0-day, confirmed"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(())
}
