use pplx_space_cluster_trigger_queue::enqueue_triggers_tx;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_state_reconciliation::ReconcileReason;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::tests::online_nodes;
use crate::{
    Acceptance, Census, Issuance, LeasedTarget, Opening, PendingRound, Report, Requeue,
    SlotEvidence, SlotOutcome, Stamp, Wakeup, accept_report, fetch_instructions,
    issue_first_assignment, lease_targets, open_round, read_rollout, requeue,
};

const LEASE: Duration = Duration::from_secs(600);
const FIRST_CHECK_IN: Duration = Duration::from_secs(90);
const EPOCH: u64 = 1;

/// The node's real wakeup, as the controller queues it.
struct Wake;

impl Wakeup for Wake {
    async fn wake<C>(&mut self, tx: &mut C, node: NodeId) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        enqueue_triggers_tx(tx, [node], ReconcileReason::FirewallRulesChanged).await
    }
}

/// Save `nodes` as a new rolling rollout's targets and lease them all.
async fn lease_all(pool: &PgPool, nodes: &[NodeId]) -> TestResult<(RolloutId, Vec<LeasedTarget>)> {
    let rollout = rollout(pool, "rolling").await?;
    save_targets(pool, rollout, nodes).await?;
    let active_limit = u64::try_from(nodes.len())?;
    let mut conn = pool.acquire().await?;
    let leased = lease_targets(&mut conn, rollout, active_limit, LEASE, 100).await?;
    assert_eq!(leased.len(), nodes.len(), "{leased:?}");
    Ok((rollout, leased))
}

async fn issued(pool: &PgPool, target: &LeasedTarget) -> TestResult<Stamp> {
    let mut conn = pool.acquire().await?;
    match issue_first_assignment(&mut conn, target, FIRST_CHECK_IN, &mut Wake).await? {
        Issuance::Issued(stamp) => Ok(stamp),
        other => panic!("{target:?} wasn't issued: {other:?}"),
    }
}

async fn opened(pool: &PgPool, target: &LeasedTarget) -> TestResult<PendingRound> {
    let mut conn = pool.acquire().await?;
    match open_round(&mut conn, target, EPOCH, &mut Wake).await? {
        Opening::Opened(question) => Ok(question),
        other => panic!("{target:?} opened nothing: {other:?}"),
    }
}

async fn revision_of(pool: &PgPool, rollout: RolloutId) -> TestResult<RevisionId> {
    Ok(read_rollout(pool, rollout)
        .await?
        .ok_or("no such rollout")?
        .to_revision_id)
}

fn unleased(node_id: NodeId) -> StoredItem {
    StoredItem {
        node_id,
        phase: ItemPhase::Pending,
        attempts: 0,
        lease_token: None,
        lease_expires_at: None,
        issued_assignment_generation: None,
        issued_at: None,
        next_check_at: None,
    }
}

/// Every column the snapshot reads is the one the verbs wrote: each node's
/// assignment, its item's lease and issuance stamp, and a count of
/// observation rows that differs from the count of assignments. A released
/// lease reads as no lease, its issuance kept.
#[tokio::test]
async fn issue_snapshot_reads_what_issuance_and_opening_wrote() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let nodes = online_nodes(pool, 2).await?;
    let rollout = rollout(pool, "rolling").await?;
    save_targets(pool, rollout, &nodes).await?;
    assert_eq!(
        issue_snapshot(pool).await?,
        IssueSnapshot {
            assignments: Vec::new(),
            items: nodes.iter().copied().map(unleased).collect(),
            observations: 0,
        }
    );

    let mut conn = pool.acquire().await?;
    let leased = lease_targets(&mut conn, rollout, 2, LEASE, 100).await?;
    let leased: Vec<_> = nodes
        .iter()
        .map(|node| leased.iter().find(|target| target.node_id == *node))
        .collect::<Option<_>>()
        .ok_or("a target wasn't leased")?;
    let stamps = [
        issued(pool, leased[0]).await?,
        issued(pool, leased[1]).await?,
    ];
    opened(pool, leased[0]).await?;
    assert!(requeue(pool, leased[1], &Requeue::Release { error: None }).await?);

    let snapshot = issue_snapshot(pool).await?;
    let revision_id = revision_of(pool, rollout).await?;
    let expires = snapshot.items[0]
        .lease_expires_at
        .ok_or("the live lease has no expiry")?;
    assert!(
        stamps[0].issued_at < expires && expires <= stamps[0].issued_at + LEASE,
        "{expires} isn't the lease taken before {:?}",
        stamps[0]
    );
    let stamped = |item: StoredItem, stamp: Stamp| StoredItem {
        issued_assignment_generation: Some(stamp.assignment_generation),
        issued_at: Some(stamp.issued_at),
        next_check_at: stamp.next_check_at,
        ..item
    };
    assert_eq!(
        snapshot,
        IssueSnapshot {
            assignments: nodes
                .iter()
                .zip(stamps)
                .map(|(&node_id, stamp)| StoredAssignment {
                    node_id,
                    assignment_generation: stamp.assignment_generation,
                    revision_id,
                })
                .collect(),
            items: vec![
                stamped(
                    StoredItem {
                        phase: ItemPhase::InFlight,
                        attempts: leased[0].attempts,
                        lease_token: Some(leased[0].lease_token),
                        lease_expires_at: Some(expires),
                        ..unleased(nodes[0])
                    },
                    stamps[0],
                ),
                stamped(unleased(nodes[1]), stamps[1]),
            ],
            observations: 1,
        }
    );
    Ok(())
}

/// Each version moves with a write to its own row only: an accepted report
/// moves the observation's, a later rollout's issuance the assignment's, and
/// a fetch neither. Absent until the node has both rows.
#[tokio::test]
async fn node_row_versions_move_only_with_their_own_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let nodes = online_nodes(pool, 1).await?;
    let node = nodes[0];
    let (first, leased) = lease_all(pool, &nodes).await?;
    issued(pool, &leased[0]).await?;
    assert_eq!(node_row_versions(pool, node).await?, None, "no observation");
    let question = opened(pool, &leased[0]).await?;
    let asked = node_row_versions(pool, node)
        .await?
        .ok_or("no versions once both rows exist")?;

    fetch_instructions(&mut *pool.acquire().await?, node).await?;
    assert_eq!(node_row_versions(pool, node).await?, Some(asked), "fetch");

    let report = Report::new(
        question.round,
        question.assignment_generation,
        revision_of(pool, first).await?,
        EPOCH,
        Census::Complete,
        vec![SlotEvidence {
            slot_id: 0,
            slot_generation: 1,
            outcome: SlotOutcome::Verified,
        }],
    )?;
    assert_eq!(
        accept_report(&Db::from(pool.clone()), node, &report).await?,
        Acceptance::Accepted
    );
    let accepted = node_row_versions(pool, node).await?.ok_or("no versions")?;
    assert_eq!(accepted.assignment, asked.assignment, "report");
    assert_ne!(accepted.observation, asked.observation, "report");

    assert!(requeue(pool, &leased[0], &Requeue::Release { error: None }).await?);
    set_phase(pool, first, "completed").await?;
    let (_, leased) = lease_all(pool, &nodes).await?;
    issued(pool, &leased[0]).await?;
    let reissued = node_row_versions(pool, node).await?.ok_or("no versions")?;
    assert_ne!(reissued.assignment, accepted.assignment, "issuance");
    assert_eq!(reissued.observation, accepted.observation, "issuance");
    Ok(())
}
