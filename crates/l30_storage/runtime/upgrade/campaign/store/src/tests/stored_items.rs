//! The test-support item reads, against items the verbs wrote.

use time::OffsetDateTime;

use super::test_support::{StoredItem, item, items, items_of_subject};
use super::*;

async fn database_clock(pool: &PgPool) -> TestResult<OffsetDateTime> {
    Ok(
        sqlx::query_scalar::<_, OffsetDateTime>(sql!("SELECT clock_timestamp()"))
            .fetch_one(pool)
            .await?,
    )
}

/// Each read returns every column as the verbs wrote it: a failed item's
/// error and attempt, a leased item's token and expiry, a pending item of
/// another campaign, and nothing for a subject the campaign doesn't name.
#[tokio::test(flavor = "current_thread")]
async fn the_item_reads_return_what_the_verbs_stored() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let seed = CampaignSeed {
        kind: CampaignKind::Templates,
        per_cluster: 2,
        ..CampaignSeed::default()
    };
    let first = insert_campaign(&db.pool, seed.clone()).await?;
    // Another source's campaign, naming the same subjects.
    let second = insert_campaign(
        &db.pool,
        CampaignSeed {
            from: environment(2),
            ..seed
        },
    )
    .await?;
    // Lease the campaign whose id sorts first: its items are written last,
    // so `items_of_subject`'s campaign order isn't the order the rows were
    // last written in.
    let [campaign, other] = {
        let mut ids = [first, second];
        ids.sort();
        ids
    };
    let mut subjects = [Uuid::now_v7(), Uuid::now_v7()];
    subjects.sort();
    for campaign in [campaign, other] {
        insert_pending(
            &Db::from(db.pool.clone()),
            campaign,
            SubjectKind::TemplateRelease,
            &subjects,
            MAX_ATTEMPTS,
        )
        .await?;
    }
    let before = database_clock(&db.pool).await?;
    let leased = lease(&db, campaign).await?;
    let after = database_clock(&db.pool).await?;
    let [failing, held] = subjects;
    let leased_item = |subject: Uuid| {
        leased
            .iter()
            .find(|item| item.subject_id == subject)
            .ok_or(format!("{subject} was leased"))
    };
    assert!(
        finish_item(
            &db.pool,
            leased_item(failing)?,
            &ItemOutcome::Failed(ItemError::new("the boot failed")),
        )
        .await?
    );

    let stored = |campaign_id: CampaignId, subject_id: Uuid| StoredItem {
        campaign_id,
        subject_kind: SubjectKind::TemplateRelease.as_str().to_owned(),
        subject_id,
        phase: ItemPhase::Pending.as_str().to_owned(),
        attempts: 0,
        last_error: None,
        lease_token: None,
        lease_expires_at: None,
    };
    let failed = StoredItem {
        phase: ItemPhase::Failed.as_str().to_owned(),
        attempts: 1,
        last_error: Some("the boot failed".to_owned()),
        ..stored(campaign, failing)
    };
    let in_flight = item(&db.pool, campaign, held)
        .await?
        .ok_or("the held item is stored")?;
    // The lease runs from its write, on the database clock, between the two
    // reads of it.
    let expires = in_flight
        .lease_expires_at
        .ok_or("a held item has a lease expiry")?;
    assert!(
        (before + LEASE..=after + LEASE).contains(&expires),
        "lease expires at {expires}, not {LEASE:?} after a clock read in [{before}, {after}]"
    );
    assert_eq!(
        in_flight,
        StoredItem {
            phase: ItemPhase::InFlight.as_str().to_owned(),
            attempts: 1,
            lease_token: Some(leased_item(held)?.lease_token),
            lease_expires_at: Some(expires),
            ..stored(campaign, held)
        }
    );
    assert_eq!(
        item(&db.pool, campaign, failing).await?,
        Some(failed.clone())
    );
    assert_eq!(item(&db.pool, campaign, Uuid::now_v7()).await?, None);
    assert_eq!(
        items(&db.pool, campaign).await?,
        vec![failed.clone(), in_flight.clone()]
    );
    assert_eq!(
        items_of_subject(&db.pool, failing).await?,
        vec![failed, stored(other, failing)]
    );
    assert_eq!(
        items_of_subject(&db.pool, held).await?,
        vec![in_flight, stored(other, held)]
    );
    assert_eq!(
        items_of_subject(&db.pool, Uuid::now_v7()).await?,
        Vec::new()
    );
    Ok(())
}
