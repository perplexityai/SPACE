use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use std::time::Duration;

use super::{
    CandidateRead, MemoryDropCandidate, MemoryDropHold, MemoryDropRefusal, candidate, commit,
    dropped, pin_held, refusal, release, renew, retained_full_snapshot, seal, share_lock_hold,
};

/// An eligible row: a Kubernetes sandbox suspended off its node and pinned to a
/// full suspend artifact with one ready snapshot. The execution node's name is
/// the fixture's own, so a test that maps it leaves other fixtures isolated.
struct Fixture {
    sandbox_id: SandboxId,
    target_node_id: NodeId,
    exec_node_name: String,
    artifact_id: LocalArtifactId,
    snapshot_id: SnapshotId,
}

impl Fixture {
    async fn insert(pool: &PgPool) -> TestResult<Self> {
        let sandbox_id = SandboxId::new();
        let target_node_id = NodeId::new();
        let exec_node_name = format!("worker-exec-{sandbox_id}");
        let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement,
                 target_node_id, network_policy_generation,
                 current_local_artifact_id, current_local_artifact_kind,
                 current_local_artifact_origin)
             VALUES ($1, $2::UUID, $3::UUID, $4, 'suspended', 'unplaced',
                     $5, 1, $6, 'full', 'suspend')"
        ))
        .bind(sandbox_id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(SubstrateKind::Kubernetes)
        .bind(target_node_id)
        .bind(artifact_id)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name,
                 state, active, terminated_at)
             VALUES ($1, 1, $2, 'space-sandboxes', $3, 'terminated', FALSE,
                     NOW() - INTERVAL '1 hour')"
        ))
        .bind(sandbox_id)
        .bind(format!("sbx-{sandbox_id}"))
        .bind(&exec_node_name)
        .execute(pool)
        .await?;
        let snapshot_id = insert_snapshot(pool, sandbox_id, artifact_id, "1 hour").await?;
        Ok(Self {
            sandbox_id,
            target_node_id,
            exec_node_name,
            artifact_id,
            snapshot_id,
        })
    }

    async fn read(&self, pool: &PgPool) -> TestResult<Option<MemoryDropCandidate>> {
        Ok(candidate(pool, self.sandbox_id, CandidateRead::Plain).await?)
    }

    async fn refusal(&self, pool: &PgPool) -> TestResult<Option<MemoryDropRefusal>> {
        Ok(refusal(pool, self.sandbox_id).await?)
    }
}

/// A ready full suspend snapshot of `artifact_id`, taken `age` ago, with one
/// unorphaned storage location named after it.
async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age: &str,
) -> TestResult<SnapshotId> {
    insert_snapshot_in(pool, sandbox_id, artifact_id, age, "ready").await
}

/// [`insert_snapshot`] in `state`.
async fn insert_snapshot_in(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age: &str,
    state: &str,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', $6, NOW() - $3::INTERVAL, $4, 'full',
                 'suspend', $5::UUID)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(age)
    .bind(artifact_id)
    .bind(SEED_ORG_ID)
    .bind(state)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(snapshot_id)
    .bind(storage_uri(sandbox_id, snapshot_id))
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

fn storage_uri(sandbox_id: SandboxId, snapshot_id: SnapshotId) -> String {
    format!("s3://test-bucket/suspend_snapshots/00/{sandbox_id}/{snapshot_id}?region=us-east-1")
}

async fn insert_node(pool: &PgPool, node_id: NodeId, k8s_node_name: &str) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.40'::INET, 'worker', 'k8s', 'ready')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, $2)"
    ))
    .bind(node_id)
    .bind(k8s_node_name)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn eligible_row_names_its_pinned_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;

    let read = fixture.read(&db.pool).await?.expect("eligible");

    assert_eq!(read.pinned_artifact_id, fixture.artifact_id);
    assert_eq!(read.full_snapshot_id, fixture.snapshot_id);
    assert_eq!(
        read.storage_connection_string,
        storage_uri(fixture.sandbox_id, fixture.snapshot_id)
    );
    Ok(())
}

#[tokio::test]
async fn newest_snapshot_of_the_pin_wins() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let newer = insert_snapshot(
        &db.pool,
        fixture.sandbox_id,
        fixture.artifact_id,
        "1 minute",
    )
    .await?;
    // A failed retry of the same artifact, newer still, doesn't count.
    insert_snapshot_in(
        &db.pool,
        fixture.sandbox_id,
        fixture.artifact_id,
        "1 second",
        "failed",
    )
    .await?;

    let read = fixture.read(&db.pool).await?.expect("eligible");

    assert_eq!(read.full_snapshot_id, newer);
    assert_eq!(fixture.refusal(&db.pool).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_full_snapshot_tied_on_timestamp_with_a_larger_id_refuses_the_drop() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let tied = insert_snapshot(
        &db.pool,
        fixture.sandbox_id,
        LocalArtifactId::from_uuid(Uuid::now_v7()),
        "1 second",
    )
    .await?;
    // Retention ranks by `(timestamp, id)`, so with the timestamps equal it
    // counts the sibling as newer only because its id is larger.
    let sibling_ranks_newer: bool = sqlx::query_scalar(sql!(
        "UPDATE snapshots tied
            SET timestamp = pinned.timestamp
           FROM snapshots pinned
          WHERE tied.id = $1
            AND pinned.id = $2
      RETURNING tied.id > pinned.id"
    ))
    .bind(tied)
    .bind(fixture.snapshot_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(
        sibling_ranks_newer,
        "the later v7 id sorts after the pinned one"
    );

    assert_eq!(fixture.read(&db.pool).await?, None);
    assert_eq!(
        fixture.refusal(&db.pool).await?,
        Some(MemoryDropRefusal::NewerFullSnapshot)
    );
    Ok(())
}

/// Each statement takes the eligible fixture out of eligibility one way.
/// `$1` is the sandbox id, `$2` its pinned snapshot id. The middle value is
/// the reason [`refusal`] gives for it.
const DISQUALIFIERS: &[(&str, MemoryDropRefusal, &str)] = &[
    (
        "not kubernetes",
        MemoryDropRefusal::NotKubernetes,
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "not suspended",
        MemoryDropRefusal::NotSuspended,
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "restore lease",
        MemoryDropRefusal::NotSuspended,
        "UPDATE sandboxes
            SET lifecycle = 'restoring', restore_lease_token = gen_random_uuid(),
                restore_lease_expires_at = NOW() + INTERVAL '1 minute'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "evacuation claim",
        MemoryDropRefusal::Placed,
        "UPDATE sandboxes SET evacuation_restore_target = 'started'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "volume encrypted",
        MemoryDropRefusal::Encrypted,
        "UPDATE sandboxes SET volume_encryption = TRUE WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "pinned to a disk artifact",
        MemoryDropRefusal::AlreadyDropped,
        "UPDATE sandboxes
            SET current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "unpinned",
        MemoryDropRefusal::NotFullSuspendPin,
        "UPDATE sandboxes
            SET current_local_artifact_id = NULL, current_local_artifact_kind = NULL,
                current_local_artifact_origin = NULL
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "snapshot not ready",
        MemoryDropRefusal::NoDurableCopy,
        "UPDATE snapshots SET state = 'creating' WHERE id = $2 AND $1::UUID IS NOT NULL",
    ),
    (
        "location orphaned",
        MemoryDropRefusal::NoDurableCopy,
        "UPDATE snapshot_storage_locations SET snapshot_id = NULL, orphaned_at = NOW()
          WHERE snapshot_id = $2 AND $1::UUID IS NOT NULL",
    ),
    (
        "active execution",
        MemoryDropRefusal::Placed,
        "UPDATE sandbox_k8s_executions SET active = TRUE, terminated_at = NULL
          WHERE sandbox_id = $1 AND $2::UUID IS NOT NULL",
    ),
    (
        "active node",
        MemoryDropRefusal::Placed,
        "UPDATE sandboxes SET active_node_id = target_node_id
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    // Another drop's live seal: a lease on a row that stays `suspended`.
    (
        "sealed",
        MemoryDropRefusal::Sealed,
        "UPDATE sandboxes
            SET restore_lease_token = gen_random_uuid(),
                restore_lease_expires_at = NOW() + INTERVAL '1 minute'
          WHERE id = $1 AND $2::UUID IS NOT NULL",
    ),
    // Retention keeps the newest full snapshot, which wouldn't be the pinned
    // one, so the drop can't promise to retain it.
    (
        "newer full snapshot of another artifact",
        MemoryDropRefusal::NewerFullSnapshot,
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         SELECT gen_random_uuid(), $1, 'full', 'ready', NOW(), gen_random_uuid(),
                'full', 'suspend', org_id
           FROM snapshots WHERE id = $2",
    ),
];

/// The refusal after `refusal` in declaration order, or `None` after the
/// last. The `match` has no wildcard arm, so a new variant doesn't compile
/// until it has an arm here. Wire a predecessor to it too, or the sweep won't
/// check it; once wired, the sweep fails until `DISQUALIFIERS` has a row for
/// it.
fn next_refusal(refusal: MemoryDropRefusal) -> Option<MemoryDropRefusal> {
    use MemoryDropRefusal::*;
    match refusal {
        NotFound => Some(NotKubernetes),
        NotKubernetes => Some(AlreadyDropped),
        AlreadyDropped => Some(NotSuspended),
        NotSuspended => Some(Sealed),
        Sealed => Some(Placed),
        Placed => Some(Encrypted),
        Encrypted => Some(NotFullSuspendPin),
        NotFullSuspendPin => Some(NoDurableCopy),
        NoDurableCopy => Some(NewerFullSnapshot),
        NewerFullSnapshot => None,
    }
}

/// Every [`MemoryDropRefusal`], walked from the first through [`next_refusal`].
/// The walk is capped, so a miswired cycle fails the sweep instead of hanging
/// it.
fn every_refusal() -> Vec<MemoryDropRefusal> {
    const CAP: usize = 64;
    let all: Vec<_> =
        std::iter::successors(Some(MemoryDropRefusal::NotFound), |r| next_refusal(*r))
            .take(CAP)
            .collect();
    assert!(all.len() < CAP, "next_refusal has a cycle");
    all
}

#[tokio::test]
async fn each_disqualifier_makes_the_row_ineligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    assert_eq!(
        refusal(&db.pool, SandboxId::new()).await?,
        Some(MemoryDropRefusal::NotFound)
    );
    for (name, reason, statement) in DISQUALIFIERS {
        let fixture = Fixture::insert(&db.pool).await?;
        // Each row starts from an eligible fixture, so no row passes on a
        // disqualification an earlier row left behind.
        assert!(fixture.read(&db.pool).await?.is_some(), "{name}: eligible");
        assert_eq!(fixture.refusal(&db.pool).await?, None, "{name}: eligible");
        sqlx::query(sqlx::AssertSqlSafe(sql!(*statement)))
            .bind(fixture.sandbox_id)
            .bind(fixture.snapshot_id)
            .execute(&db.pool)
            .await?;
        assert_eq!(fixture.read(&db.pool).await?, None, "{name}");
        assert_eq!(fixture.refusal(&db.pool).await?, Some(*reason), "{name}");
    }
    // `NotFound` is the one refusal without a row to disqualify.
    for refusal in every_refusal() {
        assert!(
            refusal == MemoryDropRefusal::NotFound
                || DISQUALIFIERS
                    .iter()
                    .any(|(_, reason, _)| *reason == refusal),
            "no disqualifier gives {refusal:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn live_target_and_execution_nodes_keep_the_row_eligible_through_commit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    insert_node(
        &db.pool,
        fixture.target_node_id,
        &format!("worker-target-{}", fixture.sandbox_id),
    )
    .await?;
    insert_node(&db.pool, NodeId::new(), &fixture.exec_node_name).await?;

    assert_eq!(fixture.refusal(&db.pool).await?, None);
    let token = Uuid::now_v7();
    let sealed = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible despite registered target and execution nodes");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(commit(&db.pool, fixture.sandbox_id, token, &sealed, disk).await?);
    assert!(dropped(&db.pool, fixture.sandbox_id).await?);

    // A suspended row whose execution history names no node is likewise
    // eligible once node absence isn't required.
    let nameless = Fixture::insert(&db.pool).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET k8s_node_name = NULL WHERE sandbox_id = $1"
    ))
    .bind(nameless.sandbox_id)
    .execute(&db.pool)
    .await?;
    assert_eq!(nameless.refusal(&db.pool).await?, None);
    assert!(nameless.read(&db.pool).await?.is_some());
    Ok(())
}

/// Seal the row with `token` the way the drop does: in a transaction that
/// commits before the copy. Returns the candidate, or `None` when the row
/// can't be sealed.
async fn seal_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    token: Uuid,
    ttl: Duration,
) -> TestResult<Option<MemoryDropCandidate>> {
    let mut tx = pool.begin().await?;
    let sealed = seal(&mut *tx, sandbox_id, token, ttl).await?;
    tx.commit().await?;
    Ok(sealed)
}

/// The row's lifecycle, lifecycle clock and restore lease.
async fn lease_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(String, OffsetDateTime, Option<Uuid>, Option<OffsetDateTime>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_changed_at, restore_lease_token,
                restore_lease_expires_at
           FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

const TTL: Duration = Duration::from_secs(60);

/// A seal's expiry counts from its write's clock, not the transaction's
/// start: a reading of the database clock taken in the transaction after its
/// start, and before the seal, must not be later than the expiry less `TTL`.
/// A seal from `NOW()` comes out before it.
#[tokio::test]
async fn a_seal_expires_ttl_after_its_write_not_its_transaction_start() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let mut tx = db.pool.begin().await?;
    // Stands in for a wait on the fork-source lock: `NOW()` stays at the
    // transaction's start while the clock moves on.
    let (after_start, read_at): (bool, f64) = sqlx::query_as(sql!(
        "SELECT clock_timestamp() > NOW(), EXTRACT(EPOCH FROM clock_timestamp())::float8"
    ))
    .fetch_one(&mut *tx)
    .await?;
    assert!(
        after_start,
        "the reading comes after the transaction's start"
    );

    seal(&mut *tx, fixture.sandbox_id, Uuid::now_v7(), TTL)
        .await?
        .expect("sealed");

    let sealed_at: f64 = sqlx::query_scalar(sql!(
        "SELECT EXTRACT(EPOCH FROM restore_lease_expires_at)::float8
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    let sealed_at = sealed_at - TTL.as_secs_f64();
    assert!(
        sealed_at >= read_at,
        "the seal's expiry counts from {sealed_at}, before the clock read {read_at} ahead of it"
    );
    Ok(())
}

/// A renewal that waits on a row another transaction holds `FOR UPDATE`,
/// without changing it, computes its expiry after the wait: the seal it
/// writes lasts `TTL` from when the lock cleared, not from when it asked.
/// The locker waits until the database reports the renewal blocked on it,
/// then reads the database clock while it still holds the lock; the
/// renewal's expiry, less `TTL`, must not be earlier than that read.
#[tokio::test]
async fn a_renewal_that_waits_on_the_row_lock_expires_ttl_after_the_wait() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("sealed");
    let mut locker = db.pool.begin().await?;
    let locker_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&mut *locker)
    .await?;

    let pool = db.pool.clone();
    let sandbox_id = fixture.sandbox_id;
    let renewal = tokio::spawn(async move { renew(&pool, sandbox_id, token, TTL).await });
    // The locker's own connection asks, since the renewal holds the test
    // pool's other one. `pg_locks` is read afresh on every call, unlike
    // `pg_stat_activity`, which a transaction snapshots on first read and so
    // could miss a renewal backend that connected after it.
    let give_up = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_locks
                  WHERE NOT granted AND $1 = ANY (pg_blocking_pids(pid))
             )"
        ))
        .bind(locker_pid)
        .fetch_one(&mut *locker)
        .await?;
        if blocked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < give_up,
            "the renewal never waited on the row lock"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let held_at: f64 =
        sqlx::query_scalar(sql!("SELECT EXTRACT(EPOCH FROM clock_timestamp())::float8"))
            .fetch_one(&mut *locker)
            .await?;
    locker.commit().await?;
    assert!(renewal.await??);

    let renewed_at: f64 = sqlx::query_scalar(sql!(
        "SELECT EXTRACT(EPOCH FROM restore_lease_expires_at)::float8
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    let renewed_at = renewed_at - TTL.as_secs_f64();
    assert!(
        renewed_at >= held_at,
        "the renewal's expiry counts from {renewed_at}, before {held_at}, when the lock it \
         waited on was still held"
    );
    Ok(())
}

#[tokio::test]
async fn a_seal_takes_the_restore_lease_and_leaves_the_lifecycle_alone() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let (_, changed_before, _, _) = lease_row(&db.pool, fixture.sandbox_id).await?;
    let token = Uuid::now_v7();

    let sealed = seal_row(&db.pool, fixture.sandbox_id, token, TTL).await?;

    assert_eq!(
        sealed.map(|c| c.full_snapshot_id),
        Some(fixture.snapshot_id)
    );
    let (lifecycle, changed_at, lease, expires) = lease_row(&db.pool, fixture.sandbox_id).await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(
        changed_at, changed_before,
        "the lifecycle clock didn't move"
    );
    assert_eq!(lease, Some(token));
    assert!(expires.is_some(), "the seal has an expiry");
    // Live by the database's clock, which wrote the expiry.
    assert!(super::sealed(&db.pool, fixture.sandbox_id).await?);
    assert_eq!(
        fixture.refusal(&db.pool).await?,
        Some(MemoryDropRefusal::Sealed)
    );
    assert_eq!(fixture.read(&db.pool).await?, None);
    // A second drop can't take a live seal.
    assert_eq!(
        seal_row(&db.pool, fixture.sandbox_id, Uuid::now_v7(), TTL).await?,
        None
    );
    assert_eq!(
        lease_row(&db.pool, fixture.sandbox_id).await?.2,
        Some(token)
    );
    Ok(())
}

#[tokio::test]
async fn an_expired_seal_is_taken_over_and_only_the_new_token_renews() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let dead = Uuid::now_v7();
    // A zero TTL expires at once: a drop that died mid-copy.
    assert!(
        seal_row(&db.pool, fixture.sandbox_id, dead, Duration::ZERO)
            .await?
            .is_some()
    );
    assert!(!super::sealed(&db.pool, fixture.sandbox_id).await?);
    assert_eq!(fixture.refusal(&db.pool).await?, None);

    let retry = Uuid::now_v7();
    assert!(
        seal_row(&db.pool, fixture.sandbox_id, retry, TTL)
            .await?
            .is_some()
    );

    assert!(!renew(&db.pool, fixture.sandbox_id, dead, TTL).await?);
    assert!(renew(&db.pool, fixture.sandbox_id, retry, TTL).await?);
    assert!(!release(&db.pool, fixture.sandbox_id, dead).await?);
    assert_eq!(
        lease_row(&db.pool, fixture.sandbox_id).await?.2,
        Some(retry)
    );
    Ok(())
}

#[tokio::test]
async fn an_expired_seal_nothing_replaced_still_renews() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, token, Duration::ZERO).await?;

    assert!(renew(&db.pool, fixture.sandbox_id, token, TTL).await?);
    assert!(super::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

#[tokio::test]
async fn release_lifts_the_seal_and_leaves_the_row_eligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let (_, changed_before, _, _) = lease_row(&db.pool, fixture.sandbox_id).await?;
    let token = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, token, TTL).await?;

    assert!(release(&db.pool, fixture.sandbox_id, token).await?);

    let (lifecycle, changed_at, lease, expires) = lease_row(&db.pool, fixture.sandbox_id).await?;
    assert_eq!(
        (lifecycle.as_str(), changed_at, lease, expires),
        ("suspended", changed_before, None, None)
    );
    assert!(fixture.read(&db.pool).await?.is_some());
    assert!(!release(&db.pool, fixture.sandbox_id, token).await?);
    Ok(())
}

#[tokio::test]
async fn commit_repins_the_row_lifts_the_seal_and_keeps_the_clock() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    assert!(!dropped(&db.pool, fixture.sandbox_id).await?);
    let (_, changed_before, _, _) = lease_row(&db.pool, fixture.sandbox_id).await?;
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());

    assert!(commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);

    let row: (String, String, Uuid, String, String) = sqlx::query_as(sql!(
        "SELECT lifecycle, placement, current_local_artifact_id,
                current_local_artifact_kind, current_local_artifact_origin
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    let (lifecycle, placement, pin, kind, origin) = row;
    assert_eq!(
        (
            lifecycle.as_str(),
            placement.as_str(),
            pin,
            kind.as_str(),
            origin.as_str()
        ),
        ("suspended", "unplaced", disk.as_uuid(), "disk", "stop")
    );
    let (_, changed_at, lease, expires) = lease_row(&db.pool, fixture.sandbox_id).await?;
    assert_eq!(
        changed_at, changed_before,
        "the lifecycle clock didn't move"
    );
    assert_eq!((lease, expires), (None, None), "the seal is lifted");
    assert!(!pin_held(&db.pool, fixture.sandbox_id, &read).await?);
    assert!(dropped(&db.pool, fixture.sandbox_id).await?);
    assert!(super::pinned_to_disk(&db.pool, fixture.sandbox_id).await?);
    assert_eq!(
        fixture.refusal(&db.pool).await?,
        Some(MemoryDropRefusal::AlreadyDropped)
    );

    // `pinned_to_disk` stays true on a VM `restoring` row (`NULL` / `'started'`),
    // and excludes a `stopped` evacuation re-placement (`'stopped'`).
    let stopped_evac_id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, lifecycle, placement, managed_by,
             evacuation_restore_target, current_local_artifact_id,
             current_local_artifact_kind, current_local_artifact_origin,
             network_policy_generation)
         VALUES
            ($1, $2::UUID, $3::UUID, 'restoring',
             'unplaced', $4, 'stopped', $5, 'disk', 'stop', 1)"
    ))
    .bind(stopped_evac_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(disk)
    .execute(&db.pool)
    .await?;
    assert!(!super::pinned_to_disk(&db.pool, stopped_evac_id).await?);
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = NULL WHERE id = $1"
    ))
    .bind(stopped_evac_id)
    .execute(&db.pool)
    .await?;
    assert!(super::pinned_to_disk(&db.pool, stopped_evac_id).await?);

    // The full artifact is retained: still ready, its prefix still attached
    // and not handed to the sweeper.
    let retained: (String, Option<Uuid>, bool) = sqlx::query_as(sql!(
        "SELECT sn.state, ssl.snapshot_id, ssl.orphaned_at IS NOT NULL
           FROM snapshots sn
           JOIN snapshot_storage_locations ssl
             ON ssl.storage_connection_string = $2
          WHERE sn.id = $1"
    ))
    .bind(fixture.snapshot_id)
    .bind(storage_uri(fixture.sandbox_id, fixture.snapshot_id))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        retained,
        (
            "ready".to_string(),
            Some(fixture.snapshot_id.as_uuid()),
            false
        )
    );
    Ok(())
}

#[tokio::test]
async fn commit_requires_the_seal_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let read = fixture.read(&db.pool).await?.expect("eligible");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    // Unsealed: no token matches.
    assert!(!commit(&db.pool, fixture.sandbox_id, Uuid::now_v7(), &read, disk).await?);

    let token = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, token, TTL).await?;
    assert!(!commit(&db.pool, fixture.sandbox_id, Uuid::now_v7(), &read, disk).await?);
    assert!(!dropped(&db.pool, fixture.sandbox_id).await?);
    assert!(pin_held(&db.pool, fixture.sandbox_id, &read).await?);
    Ok(())
}

#[tokio::test]
async fn commit_loses_to_a_wake_that_reverted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");
    // A wake claimed the row and a failed restore put it back: same lifecycle
    // and pin, and the write that left `restoring` cleared the lease.
    for lifecycle in ["restoring", "suspended"] {
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(fixture.sandbox_id)
            .bind(lifecycle)
            .execute(&db.pool)
            .await?;
    }
    assert_eq!(lease_row(&db.pool, fixture.sandbox_id).await?.2, None);

    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(!commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);
    assert!(!renew(&db.pool, fixture.sandbox_id, token, TTL).await?);
    // Still pinned to the same artifact, so a retry reuses the prefix.
    assert!(pin_held(&db.pool, fixture.sandbox_id, &read).await?);
    assert!(fixture.read(&db.pool).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn a_write_that_keeps_the_row_suspended_keeps_the_seal() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, token, TTL).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET preserve_local_artifact_on_restore_failure = TRUE
          WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;

    let (lease, preserve): (Option<Uuid>, bool) = sqlx::query_as(sql!(
        "SELECT restore_lease_token, preserve_local_artifact_on_restore_failure
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(lease, Some(token));
    assert!(!preserve, "the trigger still resets the restore-only flag");
    Ok(())
}

#[tokio::test]
async fn no_restore_claim_takes_a_dropped_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);

    let user = crate::restore_lease::claim_user_restore(
        &db.pool,
        fixture.sandbox_id,
        60,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?;
    assert!(user.is_none(), "user claim");

    // A drain marker doesn't open the evacuation claim either.
    set_drain_marker(&db.pool, fixture.sandbox_id).await?;
    let evacuation =
        crate::restore_lease::claim_evacuation_restore(&db.pool, fixture.sandbox_id, 60, 60, None)
            .await?;
    assert!(evacuation.is_none(), "evacuation claim");

    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(fixture.sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(lifecycle, "suspended");
    Ok(())
}

async fn set_drain_marker(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn no_restore_claim_takes_a_sealed_row_until_the_seal_expires() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");

    let user = crate::restore_lease::claim_user_restore(
        &db.pool,
        fixture.sandbox_id,
        60,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?;
    assert!(user.is_none(), "user claim");
    // The drain marker sits on placed rows only, but the claim refuses a
    // sealed row regardless.
    set_drain_marker(&db.pool, fixture.sandbox_id).await?;
    let evacuation =
        crate::restore_lease::claim_evacuation_restore(&db.pool, fixture.sandbox_id, 60, 60, None)
            .await?;
    assert!(evacuation.is_none(), "evacuation claim");
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = NULL WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;

    // Once the seal lapses, a user claim takes the row, and the drop's commit
    // loses.
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;
    let user = crate::restore_lease::claim_user_restore(
        &db.pool,
        fixture.sandbox_id,
        60,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?;
    assert!(user.is_some(), "user claim after the seal lapsed");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(!commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);
    assert!(!dropped(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

#[tokio::test]
async fn seal_requires_read_committed_and_observes_active_claim_after_row_lock_wait() -> TestResult
{
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(4).await?
    else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;

    // A non-READ-COMMITTED transaction would retain its pre-lock snapshot after
    // waiting on `FOR UPDATE`, so `seal` rejects it up front.
    let mut rr_tx = db.pool.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        .execute(&mut *rr_tx)
        .await?;
    seal(&mut *rr_tx, fixture.sandbox_id, Uuid::now_v7(), TTL)
        .await
        .expect_err("REPEATABLE READ must be rejected");
    rr_tx.rollback().await?;

    // Open claim -> seal: a concurrent execution claim locks `sandboxes`
    // `FOR UPDATE` and inserts an active `sandbox_k8s_executions` row without
    // modifying `sandboxes`. `seal` blocks on the row lock and must re-evaluate
    // `{UNPLACED}` on a fresh post-lock `READ COMMITTED` command snapshot.
    let mut claim_tx = db.pool.begin().await?;
    let claim_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *claim_tx)
        .await?;
    assert!(crate::row_locks::lock_exists(&mut *claim_tx, fixture.sandbox_id).await?);
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active)
         VALUES ($1, 2, $2, 'space-sandboxes', 'creating', TRUE)"
    ))
    .bind(fixture.sandbox_id)
    .bind(format!("sbx-{}-g2", fixture.sandbox_id))
    .execute(&mut *claim_tx)
    .await?;

    let mut seal_tx = db.pool.begin().await?;
    let seal_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *seal_tx)
        .await?;
    let sandbox_id = fixture.sandbox_id;
    let token = Uuid::now_v7();
    let seal_task = tokio::spawn(async move {
        let out = seal(&mut *seal_tx, sandbox_id, token, TTL).await?;
        seal_tx.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(out)
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_locks
                  WHERE pid = $1
                    AND NOT granted
                    AND $2 = ANY(pg_blocking_pids(pid))
             )"
        ))
        .bind(seal_pid)
        .bind(claim_pid)
        .fetch_one(&db.pool)
        .await?;
        if blocked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for seal transaction to block on open execution claim"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    claim_tx.commit().await?;
    let outcome = tokio::time::timeout(Duration::from_secs(5), seal_task).await???;
    assert_eq!(
        outcome, None,
        "seal must refuse once an active execution row committed under the row lock"
    );
    assert!(!super::sealed(&db.pool, fixture.sandbox_id).await?);
    assert_eq!(
        lease_row(&db.pool, fixture.sandbox_id).await?.2,
        None,
        "restore_lease_token must remain unset"
    );
    assert_eq!(
        fixture.refusal(&db.pool).await?,
        Some(MemoryDropRefusal::Placed)
    );
    Ok(())
}

#[tokio::test]
async fn commit_refuses_when_an_active_execution_exists() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");

    // Defense in depth across mixed-version rolling deploys: if an older API
    // replica without the execution-claim seal check inserted an active
    // execution while the copy ran, `commit` must refuse rather than re-pinning
    // an executing sandbox to a disk-only artifact.
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active)
         VALUES ($1, 2, $2, 'space-sandboxes', 'creating', TRUE)"
    ))
    .bind(fixture.sandbox_id)
    .bind(format!("sbx-{}-g2", fixture.sandbox_id))
    .execute(&db.pool)
    .await?;

    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(!commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);
    assert!(!dropped(&db.pool, fixture.sandbox_id).await?);
    let kind: Option<String> = sqlx::query_scalar(sql!(
        "SELECT current_local_artifact_kind FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(kind.as_deref(), Some("full"));
    Ok(())
}

#[path = "restore_tests.rs"]
mod restore_tests;

#[tokio::test]
async fn retained_full_snapshot_checks_newer_siblings_and_retried_pins() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    // A `creating` full snapshot for a newer artifact outranks the pinned one
    // in `retained_full_snapshot`.
    let newer_artifact = LocalArtifactId::from_uuid(Uuid::now_v7());
    insert_snapshot_in(
        &db.pool,
        fixture.sandbox_id,
        newer_artifact,
        "1 minute",
        "creating",
    )
    .await?;
    assert_eq!(
        retained_full_snapshot(&db.pool, fixture.sandbox_id, fixture.artifact_id).await?,
        Err(MemoryDropRefusal::NewerFullSnapshot)
    );

    // By contrast, a newer ready backup of the *same* pinned artifact keeps
    // that artifact as the newest full snapshot and reports the newer snapshot id.
    let same_pin_fixture = Fixture::insert(&db.pool).await?;
    let newer_same_pin = insert_snapshot_in(
        &db.pool,
        same_pin_fixture.sandbox_id,
        same_pin_fixture.artifact_id,
        "1 minute",
        "ready",
    )
    .await?;
    assert_eq!(
        retained_full_snapshot(
            &db.pool,
            same_pin_fixture.sandbox_id,
            same_pin_fixture.artifact_id
        )
        .await?,
        Ok(newer_same_pin)
    );
    Ok(())
}

#[tokio::test]
async fn share_lock_hold_reports_sealed_and_dropped_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let missing = SandboxId::new();
    let mut tx = db.pool.begin().await?;
    assert_eq!(share_lock_hold(&mut *tx, missing).await?, None);
    tx.rollback().await?;

    let fixture = Fixture::insert(&db.pool).await?;
    let mut tx = db.pool.begin().await?;
    assert_eq!(share_lock_hold(&mut *tx, fixture.sandbox_id).await?, None);
    tx.rollback().await?;

    // An expired seal doesn't fence backup registration.
    let expired = Uuid::now_v7();
    seal_row(&db.pool, fixture.sandbox_id, expired, Duration::ZERO).await?;
    let mut tx = db.pool.begin().await?;
    assert_eq!(share_lock_hold(&mut *tx, fixture.sandbox_id).await?, None);
    tx.rollback().await?;

    // A live seal reports `Sealed`.
    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible");
    let mut tx = db.pool.begin().await?;
    assert_eq!(
        share_lock_hold(&mut *tx, fixture.sandbox_id).await?,
        Some(MemoryDropHold::Sealed)
    );
    tx.rollback().await?;

    // Once committed, the row reports `Dropped`.
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);
    let mut tx = db.pool.begin().await?;
    assert_eq!(
        share_lock_hold(&mut *tx, fixture.sandbox_id).await?,
        Some(MemoryDropHold::Dropped)
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn dropped_row_is_durable_for_source_release_only_when_pinned_disk_backup_is_ready()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fixture = Fixture::insert(&db.pool).await?;
    insert_node(&db.pool, fixture.target_node_id, &fixture.exec_node_name).await?;

    let durable_sql = sql!(format!(
        "SELECT ({}) FROM sandboxes s WHERE s.id = $1",
        pplx_space_sandbox_portability::snapshot_durable_for_source_release("s")
    ));
    let durable_before: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(durable_sql.as_str()))
        .bind(fixture.sandbox_id)
        .fetch_one(&db.pool)
        .await?;
    assert!(
        durable_before,
        "pre-drop row with ready full snapshot is durable"
    );

    let token = Uuid::now_v7();
    let read = seal_row(&db.pool, fixture.sandbox_id, token, TTL)
        .await?
        .expect("eligible on live holding node");
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(commit(&db.pool, fixture.sandbox_id, token, &read, disk).await?);

    // The retained `full` snapshot is still `ready`, but the row is now pinned
    // to `(disk, stop)` — without a ready `(disk, stop)` backup in
    // `snapshot_storage_locations`, source release must NOT treat the retained
    // `full` snapshot as satisfying durability.
    let durable_without_disk_backup: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(durable_sql.as_str()))
            .bind(fixture.sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert!(
        !durable_without_disk_backup,
        "retained full snapshot alone must not satisfy source-release durability for a (disk, stop)-pinned row"
    );

    // Registering the ready `(disk, stop)` snapshot makes the dropped row
    // durable for source release so draining or terminating the live holding
    // node neither blocks nor marks the sandbox lost.
    let disk_snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'disk', 'ready', NOW(), $3, 'disk', 'stop', $4::UUID)"
    ))
    .bind(disk_snapshot_id)
    .bind(fixture.sandbox_id)
    .bind(disk)
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(disk_snapshot_id)
    .bind(storage_uri(fixture.sandbox_id, disk_snapshot_id))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;

    let durable_with_disk_backup: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(durable_sql.as_str()))
            .bind(fixture.sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert!(
        durable_with_disk_backup,
        "ready (disk, stop) backup must satisfy source-release durability on a live holding node"
    );
    Ok(())
}
