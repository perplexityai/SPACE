//! Leasing: pacing, node eligibility, the publishing-node hook, canaries and
//! leases held across campaigns.

use std::collections::{HashMap, HashSet};

use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_postgres_pool::{DbError, Tx};

use super::*;

fn subjects(leased: &[LeasedItem]) -> HashSet<Uuid> {
    leased.iter().map(|item| item.subject_id).collect()
}

#[tokio::test]
async fn node_items_lease_only_on_eligible_nodes() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let fresh = node(&fixture, true).await?;
    let unreachable = node(&fixture, false).await?;
    upsert_snapshot(
        &fixture.pool,
        unreachable,
        SnapshotSeed {
            reachable: false,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    let stale = node(&fixture, false).await?;
    upsert_snapshot(
        &fixture.pool,
        stale,
        SnapshotSeed {
            stale_in_secs: -1.0,
            observed_secs_ago: 120.0,
            ..SnapshotSeed::default()
        },
    )
    .await?;
    let fenced = node(&fixture, true).await?;
    sqlx::query(sql!(
        "UPDATE nodes
         SET drain_status = jsonb_build_object('terminate_instance', 'instance-1')
         WHERE id = $1"
    ))
    .bind(fenced)
    .execute(&fixture.pool)
    .await?;
    let unreported = node(&fixture, false).await?;
    // No node row names it: it leases for the driver to skip.
    let unregistered = Uuid::now_v7();

    let id = create_campaign(&db, &nodes_campaign()).await?;
    let all = [fresh, unreachable, stale, fenced, unreported].map(|node| node.as_uuid());
    insert_pending(&db, id, &all, MAX_ATTEMPTS).await?;
    insert_pending(&db, id, &[unregistered], MAX_ATTEMPTS).await?;

    let leased = lease_items(&db, id, LEASE, SCAN).await?;
    assert_eq!(
        subjects(&leased),
        HashSet::from([fresh.as_uuid(), unregistered])
    );
    let by_subject: HashMap<Uuid, Option<NodeId>> = leased
        .iter()
        .map(|item| (item.subject_id, item.node_id))
        .collect();
    assert_eq!(by_subject[&fresh.as_uuid()], Some(fresh));
    assert_eq!(by_subject[&unregistered], None);

    // Once its status is fresh and reachable, a node leases.
    upsert_snapshot(&fixture.pool, unreachable, SnapshotSeed::default()).await?;
    let leased = lease_items(&db, id, LEASE, SCAN).await?;
    assert_eq!(subjects(&leased), HashSet::from([unreachable.as_uuid()]));
    Ok(())
}

#[tokio::test]
async fn the_cluster_cap_counts_items_already_in_flight() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let mut campaign = nodes_campaign();
    campaign.max_in_flight_per_cluster = 2;
    let id = create_campaign(&db, &campaign).await?;
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(node(&fixture, true).await?.as_uuid());
    }
    insert_pending(&db, id, &nodes, MAX_ATTEMPTS).await?;

    let first = lease_items(&db, id, LEASE, SCAN).await?;
    assert_eq!(first.len(), 2);
    assert!(lease_items(&db, id, LEASE, SCAN).await?.is_empty());
    assert!(renew_lease(&db, &first[0], LEASE).await?);
    assert!(record_outcome(&db, &first[0], &ItemOutcome::Done).await?);
    // The outcome is recorded once.
    assert!(!record_outcome(&db, &first[0], &ItemOutcome::Done).await?);
    assert!(!renew_lease(&db, &first[0], LEASE).await?);
    assert_eq!(lease_items(&db, id, LEASE, SCAN).await?.len(), 1);
    Ok(())
}

/// Places every subject from a fixed map, as a sandbox driver's reading of
/// publishing nodes would.
struct Fixed(HashMap<Uuid, Placed>);

impl PublishingNodes for Fixed {
    async fn place(
        &mut self,
        _tx: &mut Tx<'_>,
        subjects: &[Uuid],
    ) -> Result<HashMap<Uuid, Placed>, DbError> {
        Ok(subjects
            .iter()
            .filter_map(|subject| self.0.get(subject).map(|placed| (*subject, *placed)))
            .collect())
    }
}

#[tokio::test]
async fn publishing_nodes_pace_sandbox_items() -> TestResult {
    let Some((_fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &runtime_campaign(CampaignKind::Sandboxes)).await?;
    let [first, second, elsewhere, nodeless] = [(); 4].map(|()| Uuid::now_v7());
    insert_pending(&db, id, &[first, second, elsewhere, nodeless], MAX_ATTEMPTS).await?;

    // Without a reading of publishing nodes, leasing refuses rather than
    // dropping the node pacing.
    assert!(matches!(
        lease_items(&db, id, LEASE, SCAN).await,
        Err(LeaseError::NoPublishingNodes(CampaignKind::Sandboxes))
    ));

    let busy = NodeId::new();
    let down = NodeId::new();
    let mut placement = Fixed(HashMap::from([
        (
            first,
            Placed::Node {
                node: busy,
                eligible: true,
            },
        ),
        (
            second,
            Placed::Node {
                node: busy,
                eligible: true,
            },
        ),
        (
            elsewhere,
            Placed::Node {
                node: down,
                eligible: false,
            },
        ),
    ]));
    let leased = lease_items_placed(&db, id, &mut placement, LEASE, SCAN).await?;
    // One per node; a subject with no node counts toward the cluster only.
    assert_eq!(subjects(&leased), HashSet::from([first, nodeless]));
    // The in-flight item still holds its node.
    assert!(
        lease_items_placed(&db, id, &mut placement, LEASE, SCAN)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_canary_leases_one_item_a_started_one_first_and_waits() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let mut campaign = nodes_campaign();
    campaign.canary = true;
    let id = create_campaign(&db, &campaign).await?;
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(node(&fixture, true).await?.as_uuid());
    }
    nodes.sort();
    insert_pending(&db, id, &nodes, MAX_ATTEMPTS).await?;
    sqlx::query(sql!(
        "UPDATE rollout_campaign_items SET started = true WHERE subject_id = $1"
    ))
    .bind(nodes[2])
    .execute(&fixture.pool)
    .await?;

    let leased = lease_items(&db, id, LEASE, SCAN).await?;
    assert_eq!(subjects(&leased), HashSet::from([nodes[2]]));
    assert!(leased[0].started);
    assert!(lease_items(&db, id, LEASE, SCAN).await?.is_empty());

    // A release gives back the attempt.
    assert!(record_outcome(&db, &leased[0], &ItemOutcome::Release(String::new())).await?);
    let again = lease_items(&db, id, LEASE, SCAN).await?;
    assert_eq!((again[0].subject_id, again[0].attempts), (nodes[2], 1));
    assert!(mark_started(&db, &again[0]).await?);
    assert!(record_outcome(&db, &again[0], &ItemOutcome::Done).await?);

    // Done, the canary waits for an operator; resumed, it rolls.
    assert!(lease_items(&db, id, LEASE, SCAN).await?.is_empty());
    assert!(!complete_if_drained(&db, id).await?);
    let resumed = resume_campaign(&db, id, &PhaseChange::default(), false).await?;
    assert_eq!(resumed.phase, CampaignPhase::Rolling);
    assert_eq!(lease_items(&db, id, LEASE, SCAN).await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn an_aborted_campaign_holds_its_live_leases() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let subject = node(&fixture, true).await?.as_uuid();
    let aborted = create_campaign(&db, &nodes_campaign()).await?;
    insert_pending(&db, aborted, &[subject], MAX_ATTEMPTS).await?;
    let leased = lease_items(&db, aborted, LEASE, SCAN).await?;
    let changed = abort_campaign(&db, aborted, &PhaseChange::default()).await?;
    assert_eq!(changed.draining, 1);
    // Its worker can't renew, so it stops before the lease lapses.
    assert!(!renew_lease(&db, &leased[0], LEASE).await?);

    let next = create_campaign(&db, &nodes_campaign()).await?;
    insert_pending(&db, next, &[subject], MAX_ATTEMPTS).await?;
    assert!(lease_items(&db, next, LEASE, SCAN).await?.is_empty());

    sqlx::query(sql!(
        "UPDATE rollout_campaign_items
         SET lease_expires_at = now() - interval '1 second'
         WHERE campaign_id = $1"
    ))
    .bind(aborted)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        subjects(&lease_items(&db, next, LEASE, SCAN).await?),
        HashSet::from([subject])
    );
    Ok(())
}

#[tokio::test]
async fn a_lease_that_lapses_behind_a_row_lock_isnt_marked_started() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let subject = node(&fixture, true).await?.as_uuid();
    let id = create_campaign(&db, &nodes_campaign()).await?;
    insert_pending(&db, id, &[subject], MAX_ATTEMPTS).await?;
    let leased = lease_items(&db, id, LEASE, SCAN).await?;
    sqlx::query(sql!(
        "UPDATE rollout_campaign_items
         SET lease_expires_at = clock_timestamp() + interval '1 second'
         WHERE campaign_id = $1"
    ))
    .bind(id)
    .execute(&fixture.pool)
    .await?;

    // Another transaction holds the row without changing it, as
    // `insert_pending`'s conflict check does, until the lease has lapsed.
    let mut holder = fixture.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM rollout_campaign_items WHERE campaign_id = $1 FOR UPDATE"
    ))
    .bind(id)
    .execute(&mut *holder)
    .await?;
    let release = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        holder.commit().await
    };
    let (marked, released) = tokio::join!(mark_started(&db, &leased[0]), release);
    released?;
    assert!(!marked?);
    Ok(())
}
