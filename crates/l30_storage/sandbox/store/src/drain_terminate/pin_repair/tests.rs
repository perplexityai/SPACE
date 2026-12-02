//! The pin repair against Postgres, on synthetic rows: which rows a batch
//! releases and which it holds, the keyset past more than a batch of held
//! rows, and a batch that can't get its locks or dies part way.

use std::collections::HashMap;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, try_pg_test_db};
use pplx_space_postgres_pool::TxSettings as _;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::super::tests::{
    NODE_NAME, Placement, TTL_SECS, execution_active, insert_execution, insert_node,
    insert_sandbox, placement,
};
use super::super::{node_references, preview_node_references};
use super::*;

const OTHER_NODE_NAME: &str = "worker-drain-terminate-other.synthetic.internal";

fn uri(tag: &str) -> String {
    format!("s3://test-bucket/pin-repair/{tag}?region=us-east-1")
}

/// A full snapshot of the row for `artifact`, in `state`, taken `age_secs`
/// ago, stored at `location`, orphaned or not.
async fn snapshot(
    pool: &PgPool,
    id: SandboxId,
    artifact: Uuid,
    state: &str,
    age_secs: i64,
    location: &str,
    orphaned: bool,
) -> TestResult<Uuid> {
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', $3, NOW() - make_interval(secs => $4::BIGINT), $5, 'full',
                 'suspend', $6::UUID)"
    ))
    .bind(snapshot)
    .bind(id)
    .bind(state)
    .bind(age_secs)
    .bind(artifact)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (id, snapshot_id, storage_connection_string, org_id, orphaned_at)
         VALUES ($1, $2, $3, $4::UUID, CASE WHEN $5 THEN NOW() END)"
    ))
    .bind(Uuid::now_v7())
    .bind(snapshot)
    .bind(location)
    .bind(SEED_ORG_ID)
    .bind(orphaned)
    .execute(pool)
    .await?;
    Ok(snapshot)
}

/// Give snapshot `snapshot` exactly the timestamp of `like`.
async fn same_time(pool: &PgPool, snapshot: Uuid, like: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $2)
          WHERE id = $1"
    ))
    .bind(snapshot)
    .bind(like)
    .execute(pool)
    .await?;
    Ok(())
}

async fn mark(pool: &PgPool, id: SandboxId, artifact: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

/// A suspended row pinned to `node` whose marked capture is ready, newest
/// and taken after its placement: what the repair proves.
async fn proven(pool: &PgPool, node: NodeId) -> TestResult<(SandboxId, Uuid)> {
    let id = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    let artifact = Uuid::now_v7();
    snapshot(pool, id, artifact, "ready", 60, &uri("proven"), false).await?;
    mark(pool, id, artifact).await?;
    Ok((id, artifact))
}

/// A suspended row pinned to `node` with no snapshot: held.
async fn no_copy(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    insert_sandbox(pool, "suspended", None, Some(node)).await
}

async fn execution_on(pool: &PgPool, id: SandboxId, node_name: &str) -> TestResult<Uuid> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         VALUES ($1, 7, $2, 'sandboxes', $3, 'suspended', TRUE)
         RETURNING id"
    ))
    .bind(id)
    .bind(format!("space-sbx-{}-other", id.as_uuid().simple()))
    .bind(node_name)
    .fetch_one(pool)
    .await?)
}

/// One committed batch over every candidate after `after`.
async fn batch(
    pool: &PgPool,
    node: NodeId,
    after: Option<SandboxId>,
    listed: &HashMap<SandboxId, Uuid>,
) -> TestResult<(Vec<SandboxId>, PinRepairBatch)> {
    let mut tx = pool.begin().await?;
    let candidates = pin_repair_candidates(&mut *tx, node, after, MAX_REPAIR_BATCH).await?;
    let done = repair_pins(
        &mut *tx,
        node,
        Some(NODE_NAME),
        &candidates,
        listed,
        TTL_SECS,
    )
    .await?;
    tx.commit().await?;
    Ok((candidates, done))
}

fn unplaced() -> Placement {
    ("suspended".to_owned(), "unplaced".to_owned(), None, None)
}

/// A digest of every sandbox row and execution, to show a read wrote
/// nothing.
async fn table_digest(pool: &PgPool) -> TestResult<(String, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT (SELECT md5(COALESCE(string_agg(s::TEXT, ',' ORDER BY s.id), ''))
                   FROM sandboxes s),
                (SELECT md5(COALESCE(string_agg(e::TEXT, ',' ORDER BY e.id), ''))
                   FROM sandbox_k8s_executions e)"
    ))
    .fetch_one(pool)
    .await?)
}

/// A batch releases a suspended row pinned to the node, marked or not,
/// whose wake loads one ready full capture after its placement, every way
/// it asks, and retires its stale execution on the node's name; it holds,
/// naming why: a row with no copy, an orphaned or unparseable location,
/// two captures at the same time, a capture before the placement with no
/// marker, another node's pointer, a restore or an activation in flight,
/// and a listed capture the catalog's doesn't match. The readiness preview,
/// read first, answers each row the same way and writes nothing. A started
/// row naming the node isn't a candidate. An execution on another node, and a row of
/// another node, stay as they were. A second batch releases nothing more.
#[tokio::test(flavor = "current_thread")]
async fn a_batch_releases_only_the_rows_a_wake_restores_elsewhere() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let mut listed = HashMap::new();

    let (marked, _) = proven(pool, node).await?;
    let stale_source = insert_execution(pool, marked, "suspended", 0).await?;
    // A proven row the node listed with another capture than the catalog's.
    let listed_other = {
        let (id, _) = proven(pool, node).await?;
        listed.insert(id, Uuid::now_v7());
        id
    };
    let markerless = insert_sandbox(pool, "suspended", Some(node), Some(node)).await?;
    snapshot(
        pool,
        markerless,
        Uuid::now_v7(),
        "ready",
        60,
        &uri("markerless"),
        false,
    )
    .await?;
    let (listed_ok, listed_artifact) = proven(pool, node).await?;
    listed.insert(listed_ok, listed_artifact);
    let unrelated = execution_on(pool, listed_ok, OTHER_NODE_NAME).await?;

    let no_copy = no_copy(pool, node).await?;
    let orphaned = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    snapshot(
        pool,
        orphaned,
        Uuid::now_v7(),
        "ready",
        60,
        &uri("orphaned"),
        true,
    )
    .await?;
    let malformed = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    let malformed_artifact = Uuid::now_v7();
    snapshot(
        pool,
        malformed,
        malformed_artifact,
        "ready",
        60,
        "s3://test-bucket/pin-repair/no-region",
        false,
    )
    .await?;
    mark(pool, malformed, malformed_artifact).await?;
    let tied = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    let first = snapshot(pool, tied, Uuid::now_v7(), "ready", 60, &uri("x"), false).await?;
    let second = snapshot(pool, tied, Uuid::now_v7(), "ready", 60, &uri("y"), false).await?;
    same_time(pool, second, first).await?;
    let before_placement = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    snapshot(
        pool,
        before_placement,
        Uuid::now_v7(),
        "ready",
        7200,
        &uri("early"),
        false,
    )
    .await?;
    let foreign = {
        let (id, _) = proven(pool, node).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
        ))
        .bind(id)
        .bind(other)
        .execute(pool)
        .await?;
        id
    };
    let (restoring, _) = proven(pool, node).await?;
    let live_restore = insert_execution(pool, restoring, "running", 0).await?;
    let (activating, _) = proven(pool, node).await?;
    let live_activation = insert_execution(pool, activating, "suspended", 0).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '1 minute',
                activation_attempt_target_state = 'running'
          WHERE id = $1"
    ))
    .bind(live_activation)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    let started = insert_sandbox(pool, "started", Some(node), Some(node)).await?;
    let (other_node_row, _) = proven(pool, other).await?;

    // The readiness preview, read first in a read-only snapshot, answers
    // each row as the batch below does, by the same read and proof, and
    // writes nothing.
    let before = table_digest(pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query(sql!(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    ))
    .execute(&mut *tx)
    .await?;
    let preview =
        preview_node_references(&mut *tx, node, Some(NODE_NAME), &listed, TTL_SECS, 100).await?;
    tx.rollback().await?;
    assert_eq!(
        table_digest(pool).await?,
        before,
        "the preview writes nothing"
    );
    assert!(!preview.overflow);
    let previewed = |id: SandboxId| {
        preview
            .rows
            .iter()
            .find(|row| row.sandbox_id == id)
            .ok_or_else(|| format!("{id} previewed"))
    };
    let marked_row = previewed(marked)?;
    assert_eq!(marked_row.source_execution_id, Some(stale_source));
    assert_eq!(marked_row.executions_on_node, 1);
    let listed_ok_row = previewed(listed_ok)?;
    assert_eq!(listed_ok_row.source_execution_id, None);
    assert_eq!(listed_ok_row.executions_on_other_named_nodes, 1);
    assert!(previewed(restoring)?.restore_in_flight);
    assert!(previewed(activating)?.activation_in_flight);
    assert!(!previewed(started)?.releases_placement);

    let (candidates, done) = batch(pool, node, None, &listed).await?;
    let mut previewed_releases: Vec<SandboxId> = preview
        .rows
        .iter()
        .filter(|row| row.releases_placement)
        .map(|row| row.sandbox_id)
        .collect();
    previewed_releases.sort();
    assert_eq!(previewed_releases, done.released, "preview and batch agree");
    for (id, _) in &done.held {
        assert!(!previewed(*id)?.releases_placement, "{id} held by both");
    }
    assert!(
        !candidates.contains(&started),
        "a started row isn't a candidate"
    );
    assert!(!candidates.contains(&other_node_row));
    let mut released = vec![marked, markerless, listed_ok];
    released.sort();
    assert_eq!(done.released, released);
    for id in &released {
        assert_eq!(placement(pool, *id).await?, unplaced(), "{id}");
    }
    assert!(
        !execution_active(pool, stale_source).await?,
        "stale source retired"
    );
    assert!(
        execution_active(pool, unrelated).await?,
        "another node's execution kept"
    );
    let held: HashMap<SandboxId, String> = done.held.into_iter().collect();
    for (id, why) in [
        (listed_other, "not the capture"),
        (no_copy, "loads no ready full snapshot"),
        (orphaned, "loads no ready full snapshot"),
        (malformed, "storage URI"),
        (tied, "same time"),
        (before_placement, "placement-fresh selection loads no"),
        (foreign, "another node"),
        (restoring, "restore of it may be in flight"),
        (activating, "activation of it is in flight"),
    ] {
        let reason = held.get(&id).ok_or_else(|| format!("{id} ({why}) held"))?;
        assert!(reason.contains(why), "{id}: {reason}");
        assert!(
            placement(pool, id).await?.3 == Some(node),
            "{id} keeps naming the node"
        );
    }
    assert_eq!(held.len(), 9, "{held:?}");
    assert!(execution_active(pool, live_restore).await?);
    assert!(execution_active(pool, live_activation).await?);
    assert_eq!(placement(pool, started).await?.2, Some(node));
    assert_eq!(placement(pool, other_node_row).await?.3, Some(other));

    let (_, again) = batch(pool, node, None, &listed).await?;
    assert!(again.released.is_empty());
    // What still names the node is the held rows and the started one: the
    // terminate's check names them.
    let references = node_references(pool, node, Some(NODE_NAME), 20).await?;
    assert_eq!(references.target.len(), 10, "{references}");
    Ok(())
}

/// More held rows than a batch takes, all with lower ids than the rows the
/// repair can release: the keyset moves past each batch's last candidate,
/// so the second batch reaches the releasable tail, and a batch with fewer
/// candidates than the limit ends the pass. The held rows stay as they were.
#[tokio::test(flavor = "current_thread")]
async fn the_keyset_reaches_a_releasable_tail_past_a_batch_of_held_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let mut held = Vec::new();
    for _ in 0..300 {
        held.push(no_copy(pool, node).await?);
    }
    let mut tail = Vec::new();
    for _ in 0..3 {
        tail.push(proven(pool, node).await?.0);
    }
    assert!(held.iter().all(|hold| tail.iter().all(|id| hold < id)));

    let listed = HashMap::new();
    let mut after = None;
    let mut released = Vec::new();
    let mut batches = 0;
    loop {
        let (candidates, done) = batch(pool, node, after, &listed).await?;
        batches += 1;
        released.extend(done.released);
        if candidates.len() < MAX_REPAIR_BATCH as usize {
            break;
        }
        after = candidates.last().copied();
    }
    assert_eq!(batches, 2);
    assert_eq!(released, tail);
    for id in held {
        assert_eq!(placement(pool, id).await?.3, Some(node), "{id}");
    }
    Ok(())
}

/// A batch whose row lock another writer holds past the batch's
/// `lock_timeout` fails as contention and changes nothing; once the writer
/// lets go, the next batch releases the row.
#[tokio::test(flavor = "current_thread")]
async fn a_contended_batch_changes_nothing_and_the_next_one_resumes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let (id, _) = proven(pool, node).await?;
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *holder)
        .await?;

    let mut tx = pool.begin().await?;
    tx.set_local_lock_timeout(Duration::from_millis(200))
        .await?;
    let candidates = pin_repair_candidates(&mut *tx, node, None, MAX_REPAIR_BATCH).await?;
    let error = repair_pins(
        &mut *tx,
        node,
        Some(NODE_NAME),
        &candidates,
        &HashMap::new(),
        TTL_SECS,
    )
    .await
    .expect_err("the lock wait is cut off");
    assert!(error.is_lock_contention(), "{error}");
    drop(tx);
    assert_eq!(placement(pool, id).await?.3, Some(node));

    holder.rollback().await?;
    let (_, done) = batch(pool, node, None, &HashMap::new()).await?;
    assert_eq!(done.released, [id]);
    Ok(())
}

/// The candidates' read makes the rest of its transaction plan each
/// statement for its bound values, and only that transaction.
#[tokio::test(flavor = "current_thread")]
async fn the_repair_transaction_plans_for_its_bound_values() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let mut tx = pool.begin().await?;
    pin_repair_candidates(&mut *tx, node, None, MAX_REPAIR_BATCH).await?;
    let inside: String = sqlx::query_scalar(sql!("SELECT current_setting('plan_cache_mode')"))
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(inside, "force_custom_plan");
    tx.commit().await?;
    let after: String = sqlx::query_scalar(sql!("SELECT current_setting('plan_cache_mode')"))
        .fetch_one(pool)
        .await?;
    assert_eq!(after, "auto");
    Ok(())
}

/// A batch whose transaction ends without its commit (the controller died
/// part way) leaves every row and execution as it was; the next batch
/// releases them.
#[tokio::test(flavor = "current_thread")]
async fn a_batch_that_dies_before_its_commit_changes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let (id, _) = proven(pool, node).await?;
    let source = insert_execution(pool, id, "suspended", 0).await?;

    let mut tx = pool.begin().await?;
    let candidates = pin_repair_candidates(&mut *tx, node, None, MAX_REPAIR_BATCH).await?;
    let done = repair_pins(
        &mut *tx,
        node,
        Some(NODE_NAME),
        &candidates,
        &HashMap::new(),
        TTL_SECS,
    )
    .await?;
    assert_eq!(done.released, [id]);
    drop(tx);
    assert_eq!(placement(pool, id).await?.3, Some(node));
    assert!(execution_active(pool, source).await?);

    let (_, done) = batch(pool, node, None, &HashMap::new()).await?;
    assert_eq!(done.released, [id]);
    assert!(!execution_active(pool, source).await?);
    Ok(())
}

fn picked(artifact: Uuid) -> Option<WakePick> {
    Some(WakePick {
        artifact_id: Some(artifact),
        artifact_kind: Some("full".to_owned()),
        storage_uri: uri("decide"),
        tied: false,
    })
}

/// Each way the facts fall short of the proof holds the row with its
/// reason, in the order [`decide`] asks; the proof releases it.
#[test]
fn decide_holds_every_row_short_of_the_proof() {
    let node = NodeId::new();
    let other = NodeId::new();
    let capture = Uuid::from_u128(0xc1);
    let base = RepairFacts {
        lifecycle: "suspended".to_owned(),
        active_node_id: None,
        target_node_id: Some(node),
        restore_in_flight: false,
        activation_in_flight: false,
        fresh: picked(capture),
        retry: picked(capture),
        after: picked(capture),
    };
    assert_eq!(decide(node, &base, None), Repair::Release);
    assert_eq!(decide(node, &base, Some(capture)), Repair::Release);
    let hold = |facts: RepairFacts, listed: Option<Uuid>| match decide(node, &facts, listed) {
        Repair::Hold(why) => why,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        decide(
            node,
            &RepairFacts {
                target_node_id: Some(other),
                ..base.clone()
            },
            None
        ),
        Repair::NotNaming
    );
    let cases: Vec<(RepairFacts, Option<Uuid>, &str)> = vec![
        (
            RepairFacts {
                lifecycle: "started".to_owned(),
                ..base.clone()
            },
            None,
            "not suspended",
        ),
        (
            RepairFacts {
                active_node_id: Some(other),
                ..base.clone()
            },
            None,
            "active on another node",
        ),
        (
            RepairFacts {
                restore_in_flight: true,
                ..base.clone()
            },
            None,
            "restore",
        ),
        (
            RepairFacts {
                activation_in_flight: true,
                ..base.clone()
            },
            None,
            "activation",
        ),
        (
            RepairFacts {
                retry: None,
                ..base.clone()
            },
            None,
            "restore-retry selection loads no",
        ),
        (
            RepairFacts {
                after: Some(WakePick {
                    tied: true,
                    ..picked(capture).unwrap()
                }),
                ..base.clone()
            },
            None,
            "same time",
        ),
        (
            RepairFacts {
                after: picked(Uuid::from_u128(0xc2)),
                ..base.clone()
            },
            None,
            "disagree",
        ),
        (base.clone(), Some(Uuid::from_u128(0xc3)), "the node listed"),
        (
            RepairFacts {
                retry: Some(WakePick {
                    storage_uri: "s3://test-bucket/pin-repair/no-region".to_owned(),
                    ..picked(capture).unwrap()
                }),
                ..base.clone()
            },
            None,
            "storage URI",
        ),
        (
            RepairFacts {
                fresh: Some(WakePick {
                    artifact_id: None,
                    ..picked(capture).unwrap()
                }),
                ..base.clone()
            },
            None,
            "no artifact identity",
        ),
    ];
    for (facts, listed, why) in cases {
        let reason = hold(facts, listed);
        assert!(reason.contains(why), "{why}: {reason}");
    }
}

/// Pins the synthetic shape seeds on its node: `suspended` rows pinned by
/// `target_node_id`, each with a marked ready full capture at a parseable
/// location and a stale active execution on the node's name.
pub(crate) const SHAPE_PINS: i64 = 200_000;
/// Rows on the node the repair holds (no capture), spread through the ids.
pub(crate) const SHAPE_HELD: i64 = 2_000;
/// Started rows on another node, each with an active execution there.
pub(crate) const SHAPE_BACKGROUND: i64 = 200_000;

/// Seed the synthetic pin shape on `node` (Kubernetes name [`NODE_NAME`])
/// beside `other` ([`OTHER_NODE_NAME`]), in bulk, and analyze the tables.
/// Synthetic ids, names and locations only.
pub(crate) async fn seed_pin_shape(pool: &PgPool, node: NodeId, other: NodeId) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             target_node_id, network_policy_generation, placement_changed_at,
             current_local_artifact_id, current_local_artifact_kind,
             current_local_artifact_origin)
         SELECT id, $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced', NULL, $3, 1,
                NOW() - INTERVAL '1 hour', id, 'full', 'suspend'
           FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $4)) pins"
    ))
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(SHAPE_PINS)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         SELECT gen_random_uuid(), id, 'full', 'ready', NOW() - INTERVAL '1 minute', id, 'full',
                'suspend', org_id
           FROM sandboxes WHERE target_node_id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         SELECT gen_random_uuid(), sn.id,
                's3://test-bucket/pin-shape/' || sn.sandbox_id || '?region=us-east-1', sn.org_id
           FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE s.target_node_id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $2, 'suspended',
                TRUE
           FROM sandboxes WHERE target_node_id = $1"
    ))
    .bind(node)
    .bind(NODE_NAME)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, target_node_id,
             network_policy_generation, placement_changed_at)
         SELECT gen_random_uuid(), $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced', $3, 1,
                NOW() - INTERVAL '1 hour'
           FROM generate_series(1, $4)"
    ))
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(SHAPE_HELD)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             target_node_id, network_policy_generation, placement_changed_at)
         SELECT gen_random_uuid(), $1::UUID, $2::UUID, 'k8s', 'started', 'on_node', $3, $3, 1,
                NOW() - INTERVAL '1 hour'
           FROM generate_series(1, $4)"
    ))
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(other)
    .bind(SHAPE_BACKGROUND)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $2, 'running',
                TRUE
           FROM sandboxes WHERE active_node_id = $1"
    ))
    .bind(other)
    .bind(OTHER_NODE_NAME)
    .execute(pool)
    .await?;
    for table in [
        "sandboxes",
        "snapshots",
        "snapshot_storage_locations",
        "sandbox_k8s_executions",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("ANALYZE {table}")))
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// One `EXPLAIN (ANALYZE, BUFFERS)` of `statement` with its parameters
/// bound by `bind`, printed under `label`, in the caller's transaction,
/// which rolls back so a write leaves nothing. `generic`: the statement is
/// prepared and executed under `plan_cache_mode = force_generic_plan`, the
/// plan a prepared statement settles on, rather than planned for the bound
/// values. `types` are its parameters' types, in order, and `literals` the
/// same values as SQL literals, since `EXPLAIN EXECUTE` takes no bound
/// parameters (synthetic values only).
async fn explain<'q>(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    label: &str,
    statement: &str,
    generic: bool,
    types: &[&str],
    literals: &[String],
    bind: impl FnOnce(
        sqlx::query::QueryScalar<'q, sqlx::Postgres, String, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::QueryScalar<
        'q,
        sqlx::Postgres,
        String,
        sqlx::postgres::PgArguments,
    >,
) -> TestResult {
    let text = if generic {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PREPARE h3_explained({}) AS {statement}",
            types.join(", ")
        )))
        .execute(&mut **tx)
        .await?;
        sqlx::query(sql!("SET LOCAL plan_cache_mode = force_generic_plan"))
            .execute(&mut **tx)
            .await?;
        format!(
            "EXPLAIN (ANALYZE, BUFFERS) EXECUTE h3_explained({})",
            literals.join(", ")
        )
    } else {
        format!("EXPLAIN (ANALYZE, BUFFERS) {statement}")
    };
    let plan: Vec<String> = if generic {
        sqlx::query_scalar(sqlx::AssertSqlSafe(text))
            .fetch_all(&mut **tx)
            .await?
    } else {
        bind(sqlx::query_scalar(sqlx::AssertSqlSafe(text)))
            .fetch_all(&mut **tx)
            .await?
    };
    if generic {
        sqlx::query(sql!("DEALLOCATE h3_explained"))
            .execute(&mut **tx)
            .await?;
    }
    println!("=== {label}\n{}\n", plan.join("\n"));
    Ok(())
}

/// The pin repair's statements on the synthetic 200,000-pin shape, each as
/// the Rust code issues it, under `EXPLAIN (ANALYZE, BUFFERS)`: the
/// candidates of the first and of a late batch, the lock, the facts, the
/// release and the retire of one full batch, then the final guard
/// ([`node_references`]) once a pass released every proven row; each custom
/// plan, which the repair's transaction forces
/// ([`pin_repair_candidates`]), then, for comparison, the generic plan a
/// prepared statement could otherwise move to. Ignored:
/// run with `--ignored --nocapture` to measure. Synthetic inputs only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "a measurement on a 400,000-row synthetic shape"]
async fn explain_the_repair_on_the_synthetic_pin_shape() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let seeded = std::time::Instant::now();
    seed_pin_shape(pool, node, other).await?;
    println!("seeded in {:?}", seeded.elapsed());
    let late: SandboxId = sqlx::query_scalar(sql!(
        "SELECT id FROM sandboxes WHERE target_node_id = $1 ORDER BY id OFFSET 150000 LIMIT 1"
    ))
    .bind(node)
    .fetch_one(pool)
    .await?;
    for generic in [false, true] {
        let mut tx = pool.begin().await?;
        let mode = if generic { "generic" } else { "custom" };
        for (label, after) in [("first batch", Uuid::nil()), ("late batch", late.as_uuid())] {
            explain(
                &mut tx,
                &format!("{mode}: candidates, {label}"),
                CANDIDATES,
                generic,
                &["UUID", "UUID", "BIGINT"],
                &[
                    format!("'{node}'"),
                    format!("'{after}'"),
                    MAX_REPAIR_BATCH.to_string(),
                ],
                |q| q.bind(node).bind(after).bind(i64::from(MAX_REPAIR_BATCH)),
            )
            .await?;
        }
        let batch = pin_repair_candidates(&mut *tx, node, Some(late), MAX_REPAIR_BATCH).await?;
        let ids: Vec<Uuid> = batch.iter().map(|id| id.as_uuid()).collect();
        let array = format!(
            "'{{{}}}'",
            ids.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        );
        explain(
            &mut tx,
            &format!("{mode}: lock"),
            LOCK,
            generic,
            &["UUID[]"],
            std::slice::from_ref(&array),
            |q| q.bind(ids.clone()),
        )
        .await?;
        explain(
            &mut tx,
            &format!("{mode}: facts"),
            FACTS.as_str(),
            generic,
            &["UUID[]", "BIGINT"],
            &[array.clone(), TTL_SECS.to_string()],
            |q| q.bind(ids.clone()).bind(TTL_SECS),
        )
        .await?;
        explain(
            &mut tx,
            &format!("{mode}: release"),
            RELEASE,
            generic,
            &["UUID[]", "UUID"],
            &[array.clone(), format!("'{node}'")],
            |q| q.bind(ids.clone()).bind(node),
        )
        .await?;
        explain(
            &mut tx,
            &format!("{mode}: retire"),
            RETIRE,
            generic,
            &["UUID[]", "TEXT"],
            &[array.clone(), format!("'{NODE_NAME}'")],
            |q| q.bind(ids.clone()).bind(NODE_NAME),
        )
        .await?;
        tx.rollback().await?;
    }
    // A whole pass, then the final guard on what it left: the held rows.
    let mut after = None;
    loop {
        let (candidates, _) = batch(pool, node, after, &HashMap::new()).await?;
        if candidates.len() < MAX_REPAIR_BATCH as usize {
            break;
        }
        after = candidates.last().copied();
    }
    for generic in [false, true] {
        let mut tx = pool.begin().await?;
        let mode = if generic { "generic" } else { "custom" };
        explain(
            &mut tx,
            &format!("{mode}: final guard (node_references)"),
            &super::super::NODE_REFERENCES,
            generic,
            &["UUID", "TEXT", "BIGINT"],
            &[
                format!("'{node}'"),
                format!("'{NODE_NAME}'"),
                guarded_sample().to_string(),
            ],
            |q| {
                q.bind(node)
                    .bind(NODE_NAME)
                    .bind(i64::from(guarded_sample()))
            },
        )
        .await?;
        tx.rollback().await?;
    }
    Ok(())
}

/// The sample the terminate's guard reads each list up to.
fn guarded_sample() -> u32 {
    10
}

/// Preview holds exactly the terminate union, including PG-only stopped
/// rows and execution-only rows with a proven capture; its prefix cannot
/// claim completeness. Only the row the repair proves releases its
/// placement, as the batch then does.
#[tokio::test(flavor = "current_thread")]
async fn preview_preserves_fence_holders_scope_and_overflow() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let stopped = insert_sandbox(pool, "stopped", Some(node), None).await?;
    let (target, _) = proven(pool, node).await?;
    let (execution_only, _) = proven(pool, other).await?;
    let source = insert_execution(pool, execution_only, "suspended", 0).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                activation_attempt_target_state = 'running'
          WHERE id = $1"
    ))
    .bind(source)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    let terminal = insert_sandbox(pool, "deleted", None, None).await?;
    insert_execution(pool, terminal, "running", 0).await?;
    let other_execution = execution_on(pool, target, "other-worker").await?;
    let unnamed = insert_execution(pool, stopped, "suspended", 0).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET k8s_node_name = NULL WHERE id = $1"
    ))
    .bind(unnamed)
    .execute(pool)
    .await?;

    let mut tx = pool.begin().await?;
    sqlx::query(sql!(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    ))
    .execute(&mut *tx)
    .await?;
    let listed = HashMap::new();
    for name in [Some(NODE_NAME), Some("mismatched-worker"), None] {
        let preview = preview_node_references(&mut *tx, node, name, &listed, TTL_SECS, 100).await?;
        let refs = node_references(&mut *tx, node, name, 100).await?;
        let mut expected = vec![stopped, target];
        if name == Some(NODE_NAME) {
            expected.extend([terminal, execution_only]);
        }
        expected.sort();
        let mut terminate_ids = refs.active;
        terminate_ids.extend(refs.target);
        terminate_ids.extend(refs.executions);
        terminate_ids.sort();
        terminate_ids.dedup();
        assert_eq!(terminate_ids, expected);
        assert_eq!(
            preview
                .rows
                .iter()
                .map(|row| row.sandbox_id)
                .collect::<Vec<_>>(),
            expected
        );
        assert!(!preview.overflow);
        for limit in [0, 1, expected.len() as u32] {
            let bounded =
                preview_node_references(&mut *tx, node, name, &listed, TTL_SECS, limit).await?;
            assert_eq!(bounded.rows, preview.rows[..limit as usize]);
            assert_eq!(bounded.overflow, (limit as usize) < expected.len());
        }
        let stopped_row = preview
            .rows
            .iter()
            .find(|row| row.sandbox_id == stopped)
            .unwrap();
        assert!(!stopped_row.releases_placement);
        assert_eq!(stopped_row.executions_without_node, 1);
        let target_row = preview
            .rows
            .iter()
            .find(|row| row.sandbox_id == target)
            .unwrap();
        assert!(target_row.releases_placement);
        assert_eq!(target_row.source_execution_id, None);
        assert_eq!(target_row.active_executions, 1);
        assert_eq!(
            target_row.executions_on_other_named_nodes,
            i64::from(name.is_some())
        );
        if name == Some(NODE_NAME) {
            let row = preview
                .rows
                .iter()
                .find(|row| row.sandbox_id == execution_only)
                .unwrap();
            assert!(!row.holds_active && !row.holds_target && !row.releases_placement);
            assert_eq!(row.source_execution_id, Some(source));
            assert_eq!(row.executions_on_node, 1);
            assert!(
                row.activation_in_flight,
                "an execution-only holder can be activating"
            );
        }
    }
    tx.rollback().await?;
    let (_, done) = batch(pool, node, None, &listed).await?;
    assert_eq!(done.released, [target]);
    assert!(execution_active(pool, source).await?);
    assert!(execution_active(pool, other_execution).await?);
    assert_eq!(placement(pool, stopped).await?.2, Some(node));
    Ok(())
}
