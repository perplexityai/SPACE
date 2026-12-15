//! Plan costs of the lease's statements, under both plan-cache modes.

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};

use super::*;
use crate::items::{CANDIDATES, HELD_ELSEWHERE};

const LIMIT: u32 = 8;

/// Twenty aborted campaigns of 150 items each; a rolling `nodes` campaign with `pending` pending items, every third
/// started, and two in flight; and an aborted one holding two more. Returns
/// the campaign and its middle pending subject.
async fn seed(fixture: &TestDb, db: &Db, pending: i64) -> TestResult<(CampaignId, Uuid)> {
    let in_flight = |campaign: CampaignId| {
        sqlx::query(sql!(
            "INSERT INTO rollout_campaign_items
                 (campaign_id, subject_kind, subject_id, phase, lease_token, lease_expires_at)
             SELECT $1, 'node', gen_random_uuid(), 'in_flight', gen_random_uuid(),
                    now() + interval '10 minutes'
             FROM generate_series(1, 2)"
        ))
        .bind(campaign)
        .execute(&fixture.pool)
    };
    // A history of finished campaigns, as a store that has run a while
    // holds, with items in every phase that doesn't hold a lease.
    for n in 0..20 {
        let mut finished = nodes_campaign();
        finished.from_ref = format!("release-{n}");
        let finished = create_campaign(db, &finished).await?;
        sqlx::query(sql!(
            "INSERT INTO rollout_campaign_items (campaign_id, subject_kind, subject_id, phase)
             SELECT $1, 'node', gen_random_uuid(),
                    (ARRAY['pending', 'done', 'failed', 'skipped'])[n % 4 + 1]
             FROM generate_series(1, 150) n"
        ))
        .bind(finished)
        .execute(&fixture.pool)
        .await?;
        abort_campaign(db, finished, &PhaseChange::default()).await?;
    }
    // Aborted before the campaign under test: node campaigns are one at a
    // time.
    let mut elsewhere = nodes_campaign();
    elsewhere.from_ref = "release-z".to_owned();
    let other = create_campaign(db, &elsewhere).await?;
    in_flight(other).await?;
    abort_campaign(db, other, &PhaseChange::default()).await?;
    let id = create_campaign(db, &nodes_campaign()).await?;
    in_flight(id).await?;
    sqlx::query(sql!(
        "INSERT INTO rollout_campaign_items (campaign_id, subject_kind, subject_id, phase, started)
         SELECT $1, 'node', gen_random_uuid(), 'pending', n % 3 = 0
         FROM generate_series(1, $2) n"
    ))
    .bind(id)
    .bind(pending)
    .execute(&fixture.pool)
    .await?;
    let middle = sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT subject_id
         FROM rollout_campaign_items
         WHERE campaign_id = $1
           AND phase = 'pending'
         ORDER BY subject_id
         OFFSET $2
         LIMIT 1"
    ))
    .bind(id)
    .bind(pending / 2)
    .fetch_one(&fixture.pool)
    .await?;
    sqlx::query(sql!("ANALYZE rollout_campaigns, rollout_campaign_items"))
        .execute(&fixture.pool)
        .await?;
    Ok((id, middle))
}

#[tokio::test]
async fn the_lease_reads_its_page_not_every_pending_item() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let pending = 3000;
    let (id, middle) = seed(&fixture, &db, pending).await?;
    let candidates =
        format!("PREPARE plan_under_test(uuid, text, text, bigint, boolean, uuid) AS {CANDIDATES}");
    let held = format!("PREPARE plan_under_test(uuid, text, text, text) AS {HELD_ELSEWHERE}");
    let nil = Uuid::nil();
    let cases = [
        (
            "canary from the start",
            &candidates,
            format!("'{id}','in_flight','pending',{LIMIT},true,'{nil}'"),
        ),
        (
            "rolling from the start",
            &candidates,
            format!("'{id}','in_flight','pending',{LIMIT},false,'{nil}'"),
        ),
        (
            "canary mid-ring",
            &candidates,
            format!("'{id}','in_flight','pending',{LIMIT},true,'{middle}'"),
        ),
        (
            "rolling mid-ring",
            &candidates,
            format!("'{id}','in_flight','pending',{LIMIT},false,'{middle}'"),
        ),
        (
            "held elsewhere",
            &held,
            format!("'{id}','node','in_flight','completed'"),
        ),
    ];
    for (label, prepare, arguments) in &cases {
        for mode in PLAN_CACHE_MODES {
            let execute = format!("EXECUTE plan_under_test({arguments})");
            let plan = explain_prepared(&fixture.pool, prepare, &execute, mode).await?;
            let outline = plan.outline();
            // Every node's rows, summed: a page and its plan nodes, far
            // below the pending items a sort or a full scan would read. A
            // sort of a branch a false argument empties handles none.
            let rows = plan.rows_handled();
            assert!(
                rows <= f64::from(LIMIT) * 20.0,
                "{label} ({mode}) handled {rows} rows:{outline}"
            );
        }
    }
    Ok(())
}
