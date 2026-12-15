//! Phase changes: the failure budget, re-driving lapsed leases, completion
//! and an operator's pause, resume and abort.

use super::*;

/// Lapse every lease of `campaign_id`.
async fn lapse(fixture: &TestDb, campaign_id: CampaignId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE rollout_campaign_items
         SET lease_expires_at = now() - interval '1 second'
         WHERE campaign_id = $1
           AND phase = 'in_flight'"
    ))
    .bind(campaign_id)
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn the_failure_budget_pauses_and_a_retry_resumes() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &nodes_campaign()).await?;
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(node(&fixture, true).await?.as_uuid());
    }
    insert_pending(&db, id, &nodes, MAX_ATTEMPTS).await?;

    let leased = lease_items(&db, id, &mut None, LEASE, SCAN).await?;
    assert_eq!(leased.len(), 3);
    assert!(record_outcome(&db, &leased[0], &ItemOutcome::Retry("busy".to_owned())).await?);
    lapse(&fixture, id).await?;
    // Two lapsed on their first lease of one allowed; the retried one isn't
    // in flight.
    let report = redrive_expired(&db, id, 1).await?;
    assert_eq!((report.requeued, report.failed), (0, 2));

    assert!(pause_if_over_budget(&db, id).await?);
    assert!(
        lease_items(&db, id, &mut None, LEASE, SCAN)
            .await?
            .is_empty()
    );
    assert!(matches!(
        resume_campaign(&db, id, &PhaseChange::default(), false).await,
        Err(ChangePhaseError::AtFailureBudget {
            failed: 2,
            failure_budget: 2
        })
    ));
    let resumed = resume_campaign(&db, id, &PhaseChange::default(), true).await?;
    assert_eq!(resumed.retried, 2);
    // Nothing is done yet, so the campaign proves itself on one item first.
    assert_eq!(resumed.phase, CampaignPhase::Canary);
    assert_eq!(lease_items(&db, id, &mut None, LEASE, SCAN).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_drained_campaign_completes() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &nodes_campaign()).await?;
    let subject = node(&fixture, true).await?.as_uuid();
    insert_pending(&db, id, &[subject], MAX_ATTEMPTS).await?;
    assert!(!complete_if_drained(&db, id).await?);
    let leased = lease_items(&db, id, &mut None, LEASE, SCAN).await?;
    assert!(!complete_if_drained(&db, id).await?);
    let error = "x".repeat(5000);
    assert!(record_outcome(&db, &leased[0], &ItemOutcome::Failed(error)).await?);
    assert!(complete_if_drained(&db, id).await?);

    let (phase, finished, stored) = sqlx::query_as::<_, (String, bool, i32)>(sql!(
        "SELECT c.phase, c.finished_at IS NOT NULL, char_length(i.last_error)
         FROM rollout_campaigns c
         JOIN rollout_campaign_items i ON i.campaign_id = c.id
         WHERE c.id = $1"
    ))
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        (phase.as_str(), finished, stored),
        ("completed", true, 4096)
    );
    assert!(matches!(
        pause_campaign(&db, id, &PhaseChange::default()).await,
        Err(ChangePhaseError::Finished(CampaignPhase::Completed))
    ));
    Ok(())
}

#[tokio::test]
async fn operator_changes_check_phase_before_generation() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &nodes_campaign()).await?;
    let actor = Some(UserId::from_uuid(SEED_USER_ID));
    let stale = PhaseChange {
        actor,
        expected_generation: Some(7),
    };
    assert!(matches!(
        pause_campaign(&db, id, &stale).await,
        Err(ChangePhaseError::Stale {
            generation: 0,
            expected: 7
        })
    ));
    let current = PhaseChange {
        actor,
        expected_generation: Some(0),
    };
    let paused = pause_campaign(&db, id, &current).await?;
    assert_eq!(
        (paused.phase, paused.generation),
        (CampaignPhase::Paused, 1)
    );
    // The refusal wins over the stale generation.
    assert!(matches!(
        pause_campaign(&db, id, &current).await,
        Err(ChangePhaseError::AlreadyPaused)
    ));
    assert!(matches!(pause_if_over_budget(&db, id).await, Ok(false)));
    let aborted = abort_campaign(&db, id, &PhaseChange::default()).await?;
    assert_eq!(aborted.generation, 2);
    assert!(matches!(
        resume_campaign(&db, id, &PhaseChange::default(), false).await,
        Err(ChangePhaseError::Finished(CampaignPhase::Aborted))
    ));
    assert!(matches!(
        abort_campaign(&db, CampaignId(Uuid::now_v7()), &PhaseChange::default()).await,
        Err(ChangePhaseError::NotFound)
    ));

    let by = sqlx::query_scalar::<_, Option<Uuid>>(sql!(
        "SELECT updated_by_user_id FROM rollout_campaigns WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(by, None);
    Ok(())
}

/// Seed an item of `campaign` (a `nodes` campaign) in `phase` directly, so
/// the operator verbs run on items without the leasing verbs.
async fn seed_item(fixture: &TestDb, campaign: CampaignId, phase: ItemPhase) -> TestResult<Uuid> {
    let subject = Uuid::now_v7();
    let leased = phase == ItemPhase::InFlight;
    sqlx::query(sql!(
        "INSERT INTO rollout_campaign_items
             (campaign_id, subject_kind, subject_id, phase, attempts, last_error,
              lease_token, lease_expires_at)
         VALUES ($1, 'node', $2, $3, 2, $4,
                 CASE WHEN $5 THEN gen_random_uuid() END,
                 CASE WHEN $5 THEN now() + interval '10 minutes' END)"
    ))
    .bind(campaign)
    .bind(subject)
    .bind(phase.as_str())
    .bind((phase == ItemPhase::Failed).then_some("boom"))
    .bind(leased)
    .execute(&fixture.pool)
    .await?;
    Ok(subject)
}

#[tokio::test]
async fn a_resume_picks_its_phase_and_retries_failures_only_when_asked() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let mut canary = nodes_campaign();
    canary.canary = true;
    let id = create_campaign(&db, &canary).await?;
    let change = PhaseChange::default();

    // Nothing done yet: a resume goes back to the canary.
    pause_campaign(&db, id, &change).await?;
    let resumed = resume_campaign(&db, id, &change, false).await?;
    assert_eq!((resumed.phase, resumed.retried), (CampaignPhase::Canary, 0));

    // A done item: the canary passed, so a resume rolls.
    seed_item(&fixture, id, ItemPhase::Done).await?;
    pause_campaign(&db, id, &change).await?;
    let resumed = resume_campaign(&db, id, &change, false).await?;
    assert_eq!(resumed.phase, CampaignPhase::Rolling);

    // At the failure budget (2), a resume refuses unless it retries them.
    let failed = [
        seed_item(&fixture, id, ItemPhase::Failed).await?,
        seed_item(&fixture, id, ItemPhase::Failed).await?,
    ];
    pause_campaign(&db, id, &change).await?;
    assert!(matches!(
        resume_campaign(&db, id, &change, false).await,
        Err(ChangePhaseError::AtFailureBudget {
            failed: 2,
            failure_budget: 2
        })
    ));
    let before = read_campaign(&db, id)
        .await?
        .expect("the campaign exists")
        .generation;
    let resumed = resume_campaign(&db, id, &change, true).await?;
    assert_eq!(
        (resumed.phase, resumed.retried, resumed.generation),
        (CampaignPhase::Rolling, 2, before + 1)
    );
    let rows = sqlx::query_as::<_, (String, i64, Option<String>)>(sql!(
        "SELECT phase, attempts, last_error
         FROM rollout_campaign_items
         WHERE campaign_id = $1
           AND subject_id = ANY($2)"
    ))
    .bind(id)
    .bind(failed.as_slice())
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        rows,
        vec![("pending".to_owned(), 0, Some("boom".to_owned())); 2],
        "retried items are pending with fresh attempts and keep their last error"
    );
    Ok(())
}

#[tokio::test]
async fn an_abort_counts_in_flight_items_and_leaves_their_leases() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &nodes_campaign()).await?;
    let subject = seed_item(&fixture, id, ItemPhase::InFlight).await?;
    seed_item(&fixture, id, ItemPhase::Pending).await?;
    let before = sqlx::query_as::<_, (String, Option<Uuid>)>(sql!(
        "SELECT phase, lease_token FROM rollout_campaign_items WHERE subject_id = $1"
    ))
    .bind(subject)
    .fetch_one(&fixture.pool)
    .await?;

    let aborted = abort_campaign(&db, id, &PhaseChange::default()).await?;
    assert_eq!(
        (aborted.phase, aborted.draining),
        (CampaignPhase::Aborted, 1)
    );
    let after = sqlx::query_as::<_, (String, Option<Uuid>)>(sql!(
        "SELECT phase, lease_token FROM rollout_campaign_items WHERE subject_id = $1"
    ))
    .bind(subject)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(after, before, "the lease is left to lapse");
    assert!(before.1.is_some());
    Ok(())
}
