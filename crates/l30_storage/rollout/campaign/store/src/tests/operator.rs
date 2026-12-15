//! An operator's pause, resume and abort.

use super::*;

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
