//! Postgres-backed tests of the store verbs. Each returns early when no
//! Postgres is available, as the workspace's database tests do.

use std::time::Duration;

use pplx_space_accounts::{NodeId, UserId};
use pplx_space_db_test_fixtures::{SEED_USER_ID, TestDb, try_pg_test_db};
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::kinds::{Exclusivity, Parameters, Placement};
use super::*;

mod create;
mod leasing;
mod operator;
mod plan;

const LEASE: Duration = Duration::from_secs(600);
const MAX_ATTEMPTS: u64 = 3;
const SCAN: u32 = 100;

fn environment(byte: u8) -> String {
    format!("sha256:{}", format!("{byte:02x}").repeat(32))
}

/// A rolling `nodes` campaign from `release-a` to `release-b` with room for
/// ten items at once, one per node, and a failure budget of two.
fn nodes_campaign() -> NewCampaign {
    NewCampaign {
        kind: CampaignKind::Nodes,
        from_ref: "release-a".to_owned(),
        to_ref: "release-b".to_owned(),
        parameters: Parameters::default(),
        canary: false,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 10,
        failure_budget: 2,
        reason: "test".to_owned(),
        created_by: Some(UserId::from_uuid(SEED_USER_ID)),
    }
}

fn runtime_campaign(kind: CampaignKind) -> NewCampaign {
    NewCampaign {
        kind,
        from_ref: environment(0),
        to_ref: environment(1),
        ..nodes_campaign()
    }
}

/// A connected test database and its store handle, or `None` without
/// Postgres.
async fn database() -> TestResult<Option<(TestDb, Db)>> {
    Ok(try_pg_test_db().await?.map(|fixture| {
        let db = Db::from(fixture.pool.clone());
        (fixture, db)
    }))
}

/// A registered node, with a fresh reachable status snapshot when `fresh`.
async fn node(db: &TestDb, fresh: bool) -> TestResult<NodeId> {
    use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};

    let node = NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(&db.pool, node).await?;
    if fresh {
        upsert_snapshot(&db.pool, node, SnapshotSeed::default()).await?;
    }
    Ok(node)
}

#[test]
fn kinds_check_refs_and_parameters() {
    const OPAQUE: &str = "a source or target must be 1 to 1024 characters with no NUL";
    const ENVIRONMENT: &str = "this kind's source and target are execution environment references";
    const RUNNING: &str = "include_running applies only to sandboxes campaigns";
    // Every kind's rules, each written out rather than derived, so a
    // changed rule fails here: subject kind, placement, exclusivity,
    // whether refs are opaque, and whether `include_running` is taken.
    let table = [
        (
            CampaignKind::Templates,
            SubjectKind::TemplateRelease,
            Placement::Cluster,
            Exclusivity::PerSource,
            false,
            false,
        ),
        (
            CampaignKind::Sandboxes,
            SubjectKind::Sandbox,
            Placement::PublishingNode,
            Exclusivity::PerSource,
            false,
            true,
        ),
        (
            CampaignKind::SandboxMemoryDrops,
            SubjectKind::Sandbox,
            Placement::Cluster,
            Exclusivity::PerSource,
            false,
            false,
        ),
        (
            CampaignKind::SandboxForceRestarts,
            SubjectKind::Sandbox,
            Placement::PublishingNode,
            Exclusivity::PerSource,
            false,
            false,
        ),
        (
            CampaignKind::Nodes,
            SubjectKind::Node,
            Placement::SubjectNode,
            Exclusivity::PerKind,
            true,
            false,
        ),
    ];
    assert_eq!(
        table.map(|(kind, ..)| kind).as_slice(),
        CampaignKind::ALL,
        "the table covers every kind, in order"
    );
    let running = Parameters {
        include_running: true,
    };
    for (kind, subject, placement, exclusivity, opaque, takes_running) in table {
        assert_eq!(kind.subject_kind(), subject, "{kind:?}");
        assert_eq!(kind.placement(), placement, "{kind:?}");
        assert_eq!(kind.exclusivity(), exclusivity, "{kind:?}");
        assert_eq!(
            kind.check_parameters(&Parameters::default()),
            Ok(()),
            "{kind:?}"
        );
        assert_eq!(
            kind.check_parameters(&running),
            if takes_running { Ok(()) } else { Err(RUNNING) },
            "{kind:?}"
        );
        if opaque {
            assert_eq!(kind.check_ref("release-a"), Ok(()), "{kind:?}");
            assert_eq!(kind.check_ref(&"x".repeat(1024)), Ok(()), "{kind:?}");
            for refused in ["", "nul\0", "x".repeat(1025).as_str()] {
                assert_eq!(kind.check_ref(refused), Err(OPAQUE), "{kind:?} {refused:?}");
            }
        } else {
            assert_eq!(kind.check_ref(&environment(0)), Ok(()), "{kind:?}");
            assert_eq!(kind.check_ref("release-a"), Err(ENVIRONMENT), "{kind:?}");
        }
    }

    let mut wide_per_node = nodes_campaign();
    wide_per_node.max_in_flight_per_node = 11;
    assert_eq!(
        validate(&wide_per_node),
        Err("max_in_flight_per_node must be at least 1 and at most max_in_flight_per_cluster")
    );
    let mut same = nodes_campaign();
    same.to_ref = same.from_ref.clone();
    assert_eq!(validate(&same), Err("the source and target must differ"));
    assert_eq!(validate(&nodes_campaign()), Ok(()));
}

#[test]
fn vocabularies_round_trip_and_refuse_strangers() {
    for kind in CampaignKind::ALL {
        assert_eq!(kind.as_str().parse::<CampaignKind>(), Ok(*kind));
    }
    for phase in CampaignPhase::ALL {
        assert_eq!(phase.as_str().parse::<CampaignPhase>(), Ok(*phase));
        assert_eq!(CampaignPhase::from_queue(phase.queue_phase()), *phase);
    }
    assert_eq!(
        "warming".parse::<CampaignPhase>().unwrap_err().to_string(),
        "unknown campaign phase \"warming\""
    );
    assert_eq!(
        "node_pool".parse::<SubjectKind>().unwrap_err().to_string(),
        "unknown subject kind \"node_pool\""
    );
}

#[tokio::test]
async fn create_and_read_round_trip_parameters() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let mut campaign = runtime_campaign(CampaignKind::Sandboxes);
    campaign.parameters.include_running = true;
    campaign.canary = true;
    let id = create_campaign(&db, &campaign).await?;
    let read = read_campaign(&db, id).await?.expect("the campaign exists");
    assert_eq!(read.kind, CampaignKind::Sandboxes);
    assert_eq!(read.phase, CampaignPhase::Canary);
    assert_eq!(read.parameters, campaign.parameters);
    assert_eq!(
        (read.from_ref, read.to_ref),
        (campaign.from_ref, campaign.to_ref)
    );
    assert_eq!(read.generation, 0);

    // A key no kind takes is refused on read, not ignored.
    sqlx::query(sql!(
        "UPDATE rollout_campaigns SET parameters = '{\"surge\": 2}' WHERE id = $1"
    ))
    .bind(id)
    .execute(&fixture.pool)
    .await?;
    assert!(matches!(
        read_campaign(&db, id).await,
        Err(ReadCampaignError::Parameters { .. })
    ));
    assert!(
        read_campaign(&db, CampaignId(Uuid::now_v7()))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn create_holds_one_unfinished_campaign_per_kind_or_source() -> TestResult {
    let Some((_fixture, db)) = database().await? else {
        return Ok(());
    };
    // Node rollouts are one at a time, whatever their source.
    let first = create_campaign(&db, &nodes_campaign()).await?;
    let mut other_source = nodes_campaign();
    other_source.from_ref = "release-z".to_owned();
    assert!(matches!(
        create_campaign(&db, &other_source).await,
        Err(CreateCampaignError::AlreadyUnfinished(id)) if id == first
    ));

    // Runtime kinds are one per source.
    let templates = create_campaign(&db, &runtime_campaign(CampaignKind::Templates)).await?;
    assert!(matches!(
        create_campaign(&db, &runtime_campaign(CampaignKind::Templates)).await,
        Err(CreateCampaignError::AlreadyUnfinished(id)) if id == templates
    ));
    let mut elsewhere = runtime_campaign(CampaignKind::Templates);
    elsewhere.from_ref = environment(2);
    create_campaign(&db, &elsewhere).await?;

    // A finished campaign holds nothing.
    abort_campaign(&db, first, &PhaseChange::default()).await?;
    create_campaign(&db, &other_source).await?;
    Ok(())
}

#[tokio::test]
async fn insert_pending_revives_skipped_items_within_their_attempts() -> TestResult {
    let Some((fixture, db)) = database().await? else {
        return Ok(());
    };
    let id = create_campaign(&db, &nodes_campaign()).await?;
    let subject = Uuid::now_v7();
    assert_eq!(
        insert_pending(&db, id, &[subject, subject], MAX_ATTEMPTS).await?,
        1
    );
    let leased = lease_items(&db, id, &mut None, LEASE, SCAN).await?;
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].subject_kind, SubjectKind::Node);
    assert!(record_outcome(&db, &leased[0], &ItemOutcome::Skipped("gone".to_owned())).await?);
    assert_eq!(insert_pending(&db, id, &[subject], MAX_ATTEMPTS).await?, 1);

    // Out of attempts, it stays skipped.
    sqlx::query(sql!(
        "UPDATE rollout_campaign_items SET phase = 'skipped', attempts = 3"
    ))
    .execute(&fixture.pool)
    .await?;
    assert_eq!(insert_pending(&db, id, &[subject], MAX_ATTEMPTS).await?, 0);

    // A finished campaign takes no items.
    abort_campaign(&db, id, &PhaseChange::default()).await?;
    assert_eq!(
        insert_pending(&db, id, &[Uuid::now_v7()], MAX_ATTEMPTS).await?,
        0
    );
    Ok(())
}
