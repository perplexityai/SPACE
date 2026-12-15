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
    insert_sandbox, insert_sandbox_with_id, placement,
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

pub(super) async fn mark(pool: &PgPool, id: SandboxId, artifact: Uuid) -> TestResult {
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
    proven_with_id(pool, node, SandboxId::new()).await
}

/// [`proven`] under the given `id`.
async fn proven_with_id(
    pool: &PgPool,
    node: NodeId,
    id: SandboxId,
) -> TestResult<(SandboxId, Uuid)> {
    let id = insert_sandbox_with_id(pool, id, "suspended", None, Some(node)).await?;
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

/// One committed batch of the active-only phase after `after`.
async fn active_batch(
    pool: &PgPool,
    node: NodeId,
    after: Option<SandboxId>,
    listed: &HashMap<SandboxId, Uuid>,
) -> TestResult<(Vec<SandboxId>, PinRepairBatch)> {
    let mut tx = pool.begin().await?;
    let candidates = active_only_candidates(&mut *tx, node, after, MAX_REPAIR_BATCH).await?;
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
    let (uploading, _) = proven(pool, node).await?;
    snapshot(
        pool,
        uploading,
        Uuid::now_v7(),
        "creating",
        30,
        &uri("new"),
        false,
    )
    .await?;
    // Both current selections pick the middle capture; the timestamp
    // reader picks the last backup of the older one, even after unplacing.
    let late = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    let older = Uuid::now_v7();
    snapshot(pool, late, older, "ready", 120, &uri("older"), false).await?;
    snapshot(
        pool,
        late,
        Uuid::now_v7(),
        "ready",
        60,
        &uri("latest"),
        false,
    )
    .await?;
    snapshot(pool, late, older, "ready", 30, &uri("retry"), false).await?;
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
        preview_node_references(&mut *tx, node, Some(NODE_NAME), &listed, TTL_SECS, None).await?;
    tx.rollback().await?;
    assert_eq!(
        table_digest(pool).await?,
        before,
        "the preview writes nothing"
    );
    assert_eq!(preview.next, None);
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
        (uploading, "newer suspend upload"),
        (late, "legacy restore reader"),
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
    assert_eq!(held.len(), 11, "{held:?}");
    assert!(execution_active(pool, live_restore).await?);
    assert!(execution_active(pool, live_activation).await?);
    assert_eq!(placement(pool, started).await?.2, Some(node));
    assert_eq!(placement(pool, other_node_row).await?.3, Some(other));

    let (_, again) = batch(pool, node, None, &listed).await?;
    assert!(again.released.is_empty());
    // What still names the node is the held rows and the started one: the
    // terminate's check names them.
    let references = node_references(pool, node, Some(NODE_NAME), 20).await?;
    assert_eq!(references.target.len(), 12, "{references}");
    Ok(())
}

/// An activation attempt that has expired no longer holds the row: a proven
/// row whose only active execution on the node's name carries an attempt
/// that expired a minute ago is released, and that execution retired. The
/// same row with an unexpired attempt holds, with "an activation of it is in
/// flight" ([`a_batch_releases_only_the_rows_a_wake_restores_elsewhere`]).
#[tokio::test(flavor = "current_thread")]
async fn an_expired_activation_attempt_no_longer_holds_the_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let (id, _) = proven(pool, node).await?;
    let execution = insert_execution(pool, id, "suspended", 0).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_expires_at = NOW() - INTERVAL '1 minute',
                activation_attempt_target_state = 'running'
          WHERE id = $1"
    ))
    .bind(execution)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;

    let (_, done) = batch(pool, node, None, &HashMap::new()).await?;
    assert_eq!(done.released, [id], "{done:?}");
    assert!(done.held.is_empty(), "{done:?}");
    assert_eq!(placement(pool, id).await?, unplaced());
    assert!(!execution_active(pool, execution).await?);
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
    // Ids in a known order, so every held row sorts before the tail: ids
    // made one after another needn't sort that way within a millisecond.
    let ordered = |n: u128| {
        SandboxId::from_uuid(Uuid::from_u128(
            0x0000_0000_0000_7000_8c00_0000_0000_0000 + n,
        ))
    };
    let mut held = Vec::new();
    for n in 1..=300 {
        held.push(insert_sandbox_with_id(pool, ordered(n), "suspended", None, Some(node)).await?);
    }
    let mut tail = Vec::new();
    for n in 301..=303 {
        tail.push(proven_with_id(pool, node, ordered(n)).await?.0);
    }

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

/// The race the lock-then-reread design is for: the batch read a
/// candidate while it was `suspended`, then waits on its row lock, which a
/// restore claim holds while it moves the row to `restoring`. Once the claim
/// commits, the batch gets the lock, re-reads the row as committed, and
/// holds it: the release never runs on what the candidate read saw, and the
/// row's placement is the claim's.
#[tokio::test(flavor = "current_thread")]
async fn a_batch_waiting_on_a_claims_row_lock_holds_what_the_claim_committed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let (id, _) = proven(pool, node).await?;

    let mut tx = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx)
        .await?;
    let candidates = pin_repair_candidates(&mut *tx, node, None, MAX_REPAIR_BATCH).await?;
    assert_eq!(candidates, [id]);

    let mut claim = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *claim)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring' WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *claim)
    .await?;

    let repair = tokio::spawn(async move {
        let batch = repair_pins(
            &mut *tx,
            node,
            Some(NODE_NAME),
            &candidates,
            &HashMap::new(),
            TTL_SECS,
        )
        .await;
        (tx, batch)
    });
    // The batch is waiting on the claim's row lock: read on the claim's own
    // connection (the test pool has no third), each time past the
    // transaction's cached activity snapshot.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        sqlx::query(sql!("SELECT pg_stat_clear_snapshot()"))
            .execute(&mut *claim)
            .await?;
        let waiting: Option<String> = sqlx::query_scalar(sql!(
            "SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1"
        ))
        .bind(pid)
        .fetch_optional(&mut *claim)
        .await?
        .flatten();
        if waiting.as_deref() == Some("Lock") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the batch never waited on the row lock"
        );
        tokio::task::yield_now().await;
    }
    claim.commit().await?;

    let (tx, batch) = repair.await?;
    let batch = batch?;
    tx.commit().await?;
    assert!(batch.released.is_empty(), "{batch:?}");
    assert_eq!(batch.held.len(), 1, "{batch:?}");
    assert_eq!(batch.held[0].0, id);
    assert!(batch.held[0].1.contains("not suspended"), "{batch:?}");
    assert_eq!(
        placement(pool, id).await?,
        (
            "restoring".to_owned(),
            "unplaced".to_owned(),
            None,
            Some(node)
        )
    );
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

/// The active-only phase reads, by id, the `suspended` rows that name the
/// node by `active_node_id` and not by `target_node_id` (a row placed for
/// another node or for none), past its cursor and up to its limit, never a
/// both-pointer row (the target keyset's), a started row sharing the
/// pointer, a row the target alone names, or another node's row. The read
/// takes no lock: a row locked by another writer is still read, at once.
/// A batch over what it read releases the proven active-only pin and holds
/// the others.
#[tokio::test(flavor = "current_thread")]
async fn the_active_phase_releases_an_active_only_pin_and_reads_no_other_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let mut active_only = Vec::new();
    for _ in 0..3 {
        active_only.push(insert_sandbox(pool, "suspended", Some(node), None).await?);
    }
    active_only.push(insert_sandbox(pool, "suspended", Some(node), Some(other)).await?);
    let (proven, _) = proven(pool, node).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = target_node_id, target_node_id = NULL,
                placement = 'on_node'
          WHERE id = $1"
    ))
    .bind(proven)
    .execute(pool)
    .await?;
    active_only.push(proven);
    active_only.sort();
    let both = insert_sandbox(pool, "suspended", Some(node), Some(node)).await?;
    let started = insert_sandbox(pool, "started", Some(node), None).await?;
    let target_only = insert_sandbox(pool, "suspended", None, Some(node)).await?;
    let elsewhere = insert_sandbox(pool, "suspended", Some(other), None).await?;

    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(active_only[0])
        .execute(&mut *holder)
        .await?;
    let read = |after: Option<SandboxId>, limit: u32| async move {
        let mut tx = pool.begin().await?;
        tx.set_local_lock_timeout(Duration::from_millis(100))
            .await?;
        let found = active_only_candidates(&mut *tx, node, after, limit).await?;
        tx.commit().await?;
        TestResult::Ok(found)
    };
    let all = read(None, MAX_REPAIR_BATCH).await?;
    assert_eq!(all, active_only);
    for id in [both, started, target_only, elsewhere] {
        assert!(!all.contains(&id), "{id}");
    }
    let first = read(None, 2).await?;
    assert_eq!(first, active_only[..2]);
    let rest = read(first.last().copied(), 2).await?;
    assert_eq!(rest, active_only[2..4]);
    assert_eq!(read(active_only.last().copied(), 2).await?, []);
    holder.rollback().await?;

    let (_, done) = active_batch(pool, node, None, &HashMap::new()).await?;
    assert_eq!(done.released, [proven]);
    assert_eq!(placement(pool, proven).await?, unplaced());
    assert_eq!(done.held.len(), active_only.len() - 1, "{done:?}");
    Ok(())
}

/// More held active-only rows than a batch takes, all with lower ids than
/// the active-only rows the repair can release: the phase's cursor moves
/// past each batch's last candidate, so the second batch reaches the
/// releasable tail, and a batch with fewer candidates than the limit ends
/// the phase. The held rows stay as they were.
#[tokio::test(flavor = "current_thread")]
async fn the_active_phase_resumes_past_a_batch_of_held_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    // Ids in a known order, so every held row sorts before the tail.
    let ordered = |n: u128| {
        SandboxId::from_uuid(Uuid::from_u128(
            0x0000_0000_0000_7000_8d00_0000_0000_0000 + n,
        ))
    };
    let mut held = Vec::new();
    for n in 1..=u128::from(MAX_REPAIR_BATCH) {
        held.push(insert_sandbox_with_id(pool, ordered(n), "suspended", Some(node), None).await?);
    }
    let mut tail = Vec::new();
    for n in 1..=3 {
        let (id, _) = proven_with_id(pool, node, ordered(1000 + n)).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET active_node_id = target_node_id, target_node_id = NULL,
                    placement = 'on_node'
              WHERE id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
        tail.push(id);
    }

    let listed = HashMap::new();
    let mut after = None;
    let mut released = Vec::new();
    let mut batches = 0;
    loop {
        let (candidates, done) = active_batch(pool, node, after, &listed).await?;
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
        assert_eq!(placement(pool, id).await?.2, Some(node), "{id}");
    }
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
        unordered: false,
        newer_upload: false,
        claim_clock_blocked: false,
        legacy_disagrees: false,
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

/// The synthetic mixed shape's `suspended` rows naming its node, each with
/// a marked ready full capture at a parseable location and a stale active
/// execution on the node's name, by the pointers that name the node:
/// `target_node_id` alone, `active_node_id` alone, both. Random ids, so they
/// interleave with each other and with every other row by id. 200,000 in
/// all, with the held prefixes below.
pub(crate) const SHAPE_TARGET_ONLY: i64 = 167_400;
pub(crate) const SHAPE_ACTIVE_ONLY: i64 = 23_400;
pub(crate) const SHAPE_BOTH: i64 = 8_000;
/// Held rows (no capture, an active execution on the node's name) below
/// every other id: by `target_node_id` alone, then by `active_node_id`
/// alone, each more than two batches, so each arm starts with held batches.
pub(crate) const SHAPE_TARGET_HELD: i64 = 600;
pub(crate) const SHAPE_ACTIVE_HELD: i64 = 600;
/// Started rows the node runs (both pointers, a running execution on its
/// name), which share the active pointer's bucket and which neither arm takes.
pub(crate) const SHAPE_RUNNING: i64 = 16_000;
/// Started rows on another node, each with an active execution there,
/// interleaved by id with the node's.
pub(crate) const SHAPE_BACKGROUND: i64 = 200_000;

/// Seed the synthetic mixed shape on `node` (Kubernetes name [`NODE_NAME`])
/// beside `other` ([`OTHER_NODE_NAME`]), in bulk, and analyze the tables.
/// Synthetic ids, names and locations only.
pub(crate) async fn seed_pin_shape(pool: &PgPool, node: NodeId, other: NodeId) -> TestResult {
    // Proven rows: $5 and $6 say which pointers name the node.
    for (count, active, target) in [
        (SHAPE_TARGET_ONLY, false, true),
        (SHAPE_ACTIVE_ONLY, true, false),
        (SHAPE_BOTH, true, true),
    ] {
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                 target_node_id, network_policy_generation, placement_changed_at,
                 current_local_artifact_id, current_local_artifact_kind,
                 current_local_artifact_origin)
             SELECT id, $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced',
                    CASE WHEN $5 THEN $3::UUID END, CASE WHEN $6 THEN $3::UUID END, 1,
                    NOW() - INTERVAL '1 hour', id, 'full', 'suspend'
               FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $4)) pins"
        ))
        .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(node)
        .bind(count)
        .bind(active)
        .bind(target)
        .execute(pool)
        .await?;
    }
    // Held prefixes: ids 00000000-0000-7000-800{1,2}-…, below every random one.
    for (count, arm, active, target) in [
        (SHAPE_TARGET_HELD, 1, false, true),
        (SHAPE_ACTIVE_HELD, 2, true, false),
    ] {
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                 target_node_id, network_policy_generation, placement_changed_at)
             SELECT ('00000000-0000-7000-800' || $5::INT || '-' || lpad(to_hex(n), 12, '0'))::UUID,
                    $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced',
                    CASE WHEN $6 THEN $3::UUID END, CASE WHEN $7 THEN $3::UUID END, 1,
                    NOW() - INTERVAL '1 hour'
               FROM generate_series(1, $4) n"
        ))
        .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(node)
        .bind(count)
        .bind(arm)
        .bind(active)
        .bind(target)
        .execute(pool)
        .await?;
    }
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         SELECT gen_random_uuid(), id, 'full', 'ready', NOW() - INTERVAL '1 minute', id, 'full',
                'suspend', org_id
           FROM sandboxes
          WHERE (target_node_id = $1 OR active_node_id = $1)
            AND current_local_artifact_id IS NOT NULL"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         SELECT gen_random_uuid(), sn.id,
                's3://test-bucket/pin-shape/' || sn.sandbox_id || '?region=us-east-1', sn.org_id
           FROM snapshots sn"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $2, 'suspended',
                TRUE
           FROM sandboxes WHERE target_node_id = $1 OR active_node_id = $1"
    ))
    .bind(node)
    .bind(NODE_NAME)
    .execute(pool)
    .await?;
    for (count, on, name) in [
        (SHAPE_RUNNING, node, NODE_NAME),
        (SHAPE_BACKGROUND, other, OTHER_NODE_NAME),
    ] {
        sqlx::query(sql!(
            "WITH started AS (
                 INSERT INTO sandboxes
                    (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                     target_node_id, network_policy_generation, placement_changed_at)
                 SELECT gen_random_uuid(), $1::UUID, $2::UUID, 'k8s', 'started', 'on_node', $3,
                        $3, 1, NOW() - INTERVAL '1 hour'
                   FROM generate_series(1, $4)
                 RETURNING id
             )
             INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
             SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $5,
                    'running', TRUE
               FROM started"
        ))
        .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(on)
        .bind(count)
        .bind(name)
        .execute(pool)
        .await?;
    }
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

/// The shape's counts, read back: `(label, rows)`.
async fn shape_counts(pool: &PgPool, node: NodeId) -> TestResult<Vec<(String, i64)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT label, count(*) FROM (
             SELECT CASE
                      WHEN lifecycle <> 'suspended' AND active_node_id = $1 THEN 'running on node'
                      WHEN lifecycle <> 'suspended' THEN 'started elsewhere'
                      WHEN target_node_id = $1 AND active_node_id = $1 THEN 'both'
                      WHEN target_node_id = $1 THEN 'target only'
                      WHEN active_node_id = $1 THEN 'active only'
                      ELSE 'other'
                    END
                    || CASE WHEN lifecycle = 'suspended' AND current_local_artifact_id IS NULL
                            THEN ', held' ELSE '' END AS label
               FROM sandboxes
         ) shape GROUP BY label ORDER BY label"
    ))
    .bind(node)
    .fetch_all(pool)
    .await?)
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

/// The pin repair's statements on the synthetic mixed shape
/// ([`seed_pin_shape`]), each as the Rust code issues it, under
/// `EXPLAIN (ANALYZE, BUFFERS)`: the target keyset's candidates at its
/// first, middle and tail cursors; the active-only phase's read
/// ([`active_only_candidates`]) at its first, middle and tail cursors; the
/// lock, the facts, the release and the retire of one full batch of each
/// arm; then the final guard ([`node_references`]) once a whole pass, both
/// arms, went through every row. Each custom plan, which the repair's
/// transactions force, then, for
/// comparison, the generic plan a prepared statement could otherwise move
/// to. Ignored, and an explicit local opt-in: set
/// `SPACE_RUN_PIN_REPAIR_MEASUREMENT` to measure. Synthetic inputs only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "a measurement on a 416,000-row synthetic shape"]
async fn explain_the_repair_on_the_synthetic_pin_shape() -> TestResult {
    // CI runs ignored tests too; the large fixture is an explicit local opt-in.
    if std::env::var_os("SPACE_RUN_PIN_REPAIR_MEASUREMENT").is_none() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let seeded = std::time::Instant::now();
    seed_pin_shape(pool, node, other).await?;
    println!("seeded in {:?}", seeded.elapsed());
    for (label, rows) in shape_counts(pool, node).await? {
        println!("shape: {label}: {rows}");
    }
    // Setup reads, not measured: the id at `offset` of each arm, by id.
    let target_at = |offset: i64| {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "SELECT id FROM sandboxes WHERE target_node_id = $1 AND lifecycle = 'suspended'
              ORDER BY id OFFSET $2 LIMIT 1"
        ))
        .bind(node)
        .bind(offset)
        .fetch_one(pool)
    };
    let active_at = |offset: i64| {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "SELECT id FROM sandboxes
              WHERE active_node_id = $1 AND lifecycle = 'suspended'
                AND target_node_id IS DISTINCT FROM $1
              ORDER BY id OFFSET $2 LIMIT 1"
        ))
        .bind(node)
        .bind(offset)
        .fetch_one(pool)
    };
    let target_rows = SHAPE_TARGET_ONLY + SHAPE_TARGET_HELD + SHAPE_BOTH;
    let active_rows = SHAPE_ACTIVE_ONLY + SHAPE_ACTIVE_HELD;
    let target_cursors = [
        ("first", Uuid::nil()),
        ("middle", target_at(target_rows / 2).await?),
        ("tail", target_at(target_rows - 100).await?),
    ];
    let active_cursors = [
        ("first", Uuid::nil()),
        ("middle", active_at(active_rows / 2).await?),
        ("tail", active_at(active_rows - 100).await?),
    ];
    for generic in [false, true] {
        let mode = if generic { "generic" } else { "custom" };
        let mut tx = pool.begin().await?;
        for (label, after) in target_cursors {
            explain(
                &mut tx,
                &format!("{mode}: target candidates, {label} cursor {after}"),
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
        for (label, after) in active_cursors {
            explain(
                &mut tx,
                &format!("{mode}: active-only candidates, {label} cursor {after}"),
                ACTIVE_ONLY,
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
        let target_batch = pin_repair_candidates(
            &mut *tx,
            node,
            Some(SandboxId::from_uuid(target_cursors[1].1)),
            MAX_REPAIR_BATCH,
        )
        .await?;
        let active_candidates = active_only_candidates(
            &mut *tx,
            node,
            Some(SandboxId::from_uuid(active_cursors[1].1)),
            MAX_REPAIR_BATCH,
        )
        .await?;
        for (arm, batch) in [
            ("target", &target_batch[..]),
            ("active-only", &active_candidates[..]),
        ] {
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
                &format!("{mode}: {arm} batch: lock"),
                LOCK,
                generic,
                &["UUID[]"],
                std::slice::from_ref(&array),
                |q| q.bind(ids.clone()),
            )
            .await?;
            explain(
                &mut tx,
                &format!("{mode}: {arm} batch: facts"),
                FACTS.as_str(),
                generic,
                &["UUID[]", "BIGINT"],
                &[array.clone(), TTL_SECS.to_string()],
                |q| q.bind(ids.clone()).bind(TTL_SECS),
            )
            .await?;
            explain(
                &mut tx,
                &format!("{mode}: {arm} batch: release"),
                RELEASE,
                generic,
                &["UUID[]", "UUID"],
                &[array.clone(), format!("'{node}'")],
                |q| q.bind(ids.clone()).bind(node),
            )
            .await?;
            explain(
                &mut tx,
                &format!("{mode}: {arm} batch: retire"),
                RETIRE,
                generic,
                &["UUID[]", "TEXT"],
                &[array.clone(), format!("'{NODE_NAME}'")],
                |q| q.bind(ids.clone()).bind(NODE_NAME),
            )
            .await?;
        }
        tx.rollback().await?;
    }
    // A whole pass, both arms, then the final guard on what it left: the
    // held rows and the running ones.
    let mut after = None;
    loop {
        let (candidates, _) = batch(pool, node, after, &HashMap::new()).await?;
        if candidates.len() < MAX_REPAIR_BATCH as usize {
            break;
        }
        after = candidates.last().copied();
    }
    let mut after = None;
    loop {
        let (candidates, _) = active_batch(pool, node, after, &HashMap::new()).await?;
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
    for (label, rows) in shape_counts(pool, node).await? {
        println!("after the pass: {label}: {rows}");
    }
    Ok(())
}

/// The sample the terminate's guard reads each list up to.
fn guarded_sample() -> u32 {
    10
}

/// Preview pages cover exactly the terminate union, including PG-only
/// stopped rows and execution-only rows with a proven capture. Only the row
/// the repair proves releases its placement, as the batch then does.
#[tokio::test(flavor = "current_thread")]
async fn preview_node_references_preserves_fence_holders_from_the_cursor() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    // Assign guards in ID order: both placements, active only, execution
    // only, then target only. Each cursor must include a different guard's
    // first ID, and the last page must not repeat the executions.
    let page = MAX_REPAIR_BATCH as usize;
    let mut ids: Vec<_> = (0..3 * page + 2).map(|_| Uuid::now_v7()).collect();
    ids.sort_unstable();
    sqlx::query(sql!(
        "WITH holders AS (
             INSERT INTO sandboxes
                 (id, user_id, org_id, managed_by, lifecycle, placement,
                  active_node_id, target_node_id, network_policy_generation)
             SELECT id, $1, $2, $3, 'stopped', 'on_node',
                    CASE WHEN n <= 2 * $6 THEN $4::UUID END,
                    CASE WHEN n <= $6 OR n > 3 * $6 THEN $4::UUID END, 1
               FROM UNNEST($5::UUID[]) WITH ORDINALITY AS ids(id, n)
             RETURNING id, active_node_id, target_node_id
         )
         INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         SELECT id, 1, 'space-sbx-' || id, 'sandboxes', $7, 'suspended', TRUE
           FROM holders WHERE active_node_id IS NULL AND target_node_id IS NULL"
    ))
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(pplx_space_node_model::SubstrateKind::Kubernetes)
    .bind(node)
    .bind(&ids)
    .bind(i64::from(MAX_REPAIR_BATCH))
    .bind(NODE_NAME)
    .execute(pool)
    .await?;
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
        let refs = node_references(&mut *tx, node, name, 4 * MAX_REPAIR_BATCH).await?;
        let mut expected = refs.active;
        expected.extend(refs.target);
        expected.extend(refs.executions);
        expected.sort_unstable();
        expected.dedup();
        let mut seeded: Vec<_> = ids.iter().copied().map(SandboxId::from_uuid).collect();
        seeded.extend([stopped, target]);
        if name == Some(NODE_NAME) {
            seeded.extend([terminal, execution_only]);
        } else {
            seeded.drain(2 * page..3 * page);
        }
        seeded.sort_unstable();
        assert_eq!(expected, seeded);
        let mut preview = Vec::new();
        let mut from = None;
        loop {
            let page =
                preview_node_references(&mut *tx, node, name, &listed, TTL_SECS, from).await?;
            assert!(!page.rows.is_empty());
            preview.extend(page.rows);
            assert_eq!(page.next, expected.get(preview.len()).copied());
            from = page.next;
            if from.is_none() {
                break;
            }
        }
        assert_eq!(
            preview.iter().map(|row| row.sandbox_id).collect::<Vec<_>>(),
            expected
        );
        let stopped_row = preview
            .iter()
            .find(|row| row.sandbox_id == stopped)
            .unwrap();
        assert!(!stopped_row.releases_placement);
        assert_eq!(stopped_row.executions_without_node, 1);
        let target_row = preview.iter().find(|row| row.sandbox_id == target).unwrap();
        assert!(target_row.releases_placement);
        assert_eq!(target_row.source_execution_id, None);
        assert_eq!(target_row.active_executions, 1);
        assert_eq!(
            target_row.executions_on_other_named_nodes,
            i64::from(name.is_some())
        );
        if name == Some(NODE_NAME) {
            let row = preview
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
