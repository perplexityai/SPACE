//! Each fixture writes exactly the row it promises, read back through
//! `pplx-space-snapshot-store`'s reads.
//!
//! A dated row is written in the transaction that registers a reference
//! snapshot through the store's `insert`, so both read the same `NOW()` and
//! their difference is exactly the fixture's offset.

use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_byok_model::{KekProvider, MasterKeyIdentifier};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{artifact_marker, row_locks};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::listing::{StoredSnapshot, stored_for_sandbox};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact, SnapshotRecord};
use pplx_space_test_env::TestResult;
use sqlx::PgConnection;
use sqlx::types::Uuid;
use time::OffsetDateTime;

use super::*;

const HOUR: Duration = Duration::from_secs(60 * 60);
const MINUTE: Duration = Duration::from_secs(60);

fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG_ID)
}

async fn sandbox(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    insert_suspended_sandbox(pool, seed_org(), UserId::from_uuid(SEED_USER_ID)).await
}

/// Register a `ready` `full` snapshot of `sandbox_id` through the store's
/// `insert`, stamped with the transaction's `NOW()`, optionally backing
/// `artifact` as a `full`/`suspend` artifact.
async fn register(
    conn: &mut PgConnection,
    sandbox_id: SandboxId,
    artifact: Option<LocalArtifactId>,
) -> TestResult<SnapshotRecord> {
    let snapshot_id = SnapshotId::new();
    let mut snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Ready,
        seed_org(),
        ExactStorageUri::parse(&format!(
            "s3://fixture-bucket/{snapshot_id}?region=us-east-1"
        ))?,
    );
    if let Some(artifact) = artifact {
        snapshot = snapshot.with_artifact(SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?);
    }
    let (record, _) = pplx_space_snapshot_store::insert(conn, &snapshot).await?;
    Ok(record)
}

async fn stored(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult<Vec<StoredSnapshot>> {
    Ok(stored_for_sandbox(pool, sandbox_id).await?)
}

async fn stored_one(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> TestResult<StoredSnapshot> {
    Ok(stored(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|snapshot| snapshot.id == snapshot_id)
        .ok_or("the snapshot is missing")?)
}

async fn record(pool: &sqlx::PgPool, snapshot_id: SnapshotId) -> TestResult<SnapshotRecord> {
    Ok(pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or("the snapshot is missing")?)
}

async fn lifecycle_changed_at(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<OffsetDateTime> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandbox is missing")?
        .lifecycle_changed_at)
}

/// Move `sandbox_id` into `deleting` and back to `suspended` with the
/// sandbox store's delete verbs, in statements after the one that created
/// it, so the `sandboxes_lifecycle_changed_at` trigger stamps
/// `lifecycle_changed_at` after `created_at`: a fixture that measured from
/// the wrong column would land on the wrong time.
async fn change_lifecycle(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::delete::mark_deleting(&mut *pool.acquire().await?, sandbox_id)
        .await?;
    assert!(
        pplx_space_sandbox_store::delete::restore_lifecycle_from_deleting(
            pool,
            sandbox_id,
            SandboxLifecycle::Suspended,
        )
        .await?
    );
    Ok(())
}

fn age(duration: Duration) -> TestResult<time::Duration> {
    Ok(time::Duration::try_from(duration)?)
}

#[test]
fn db_time_converts_to_each_statement_unit() {
    assert_eq!(
        DbTime::seconds_ago(90),
        DbTime::Ago(Duration::from_secs(90))
    );
    assert_eq!(
        DbTime::seconds_ago(-5),
        DbTime::FromNow(Duration::from_secs(5))
    );
    assert_eq!(DbTime::seconds_ago(0), DbTime::Ago(Duration::ZERO));
    assert_eq!(DbTime::Ago(2 * HOUR).hours_before_now(), 2);
    assert_eq!(DbTime::Ago(21 * MINUTE).minutes_before_now(), 21);
    assert_eq!(DbTime::FromNow(MINUTE).secs_before_now(), -60);
    assert_eq!(DbTime::Now.secs_before_now_i32(), 0);
    assert!(
        (DbTime::Ago(Duration::from_millis(1_500)).fractional_secs_before_now() - 1.5).abs() < 1e-9
    );
    assert_eq!(
        DbTime::FromNow(Duration::from_micros(7))
            .interval_before_now()
            .microseconds,
        -7
    );
}

#[test]
#[should_panic(expected = "not a whole number of hours")]
fn db_time_refuses_a_part_of_the_statement_unit() {
    let _ = DbTime::Ago(90 * MINUTE).hours_before_now();
}

#[tokio::test(flavor = "current_thread")]
async fn ready_full_captures_back_each_selected_artifact_in_its_own_org() -> TestResult {
    let db = pg_test_db().await?;
    let source = NodeId::new();
    let bystander = sandbox(&db.pool).await?;
    let other_org = OrgId::from_uuid(Uuid::from_u128(2));
    let other =
        insert_suspended_sandbox(&db.pool, other_org, UserId::from_uuid(SEED_USER_ID)).await?;
    let pins = [
        (sandbox(&db.pool).await?, seed_org(), LocalArtifactId::new()),
        (other, other_org, LocalArtifactId::new()),
    ];
    let mut tx = db.pool.begin().await?;
    for (id, _, artifact) in pins {
        assert!(row_locks::lock_exists(&mut *tx, id).await?);
        artifact_marker::set_current_local_artifact(
            &mut *tx,
            id,
            Some((artifact, ArtifactKind::Full)),
            ArtifactOrigin::Suspend,
        )
        .await?;
    }
    register(&mut tx, bystander, None).await?;

    aged::insert_ready_full_captures_a_minute_ago(&mut *tx, source, &pins.map(|(id, ..)| id))
        .await?;
    tx.commit().await?;

    let reference = stored(&db.pool, bystander).await?;
    assert_eq!(reference.len(), 1);
    for (id, org, artifact) in pins {
        let captures = stored(&db.pool, id).await?;
        assert_eq!(captures.len(), 1);
        assert_eq!(reference[0].timestamp - captures[0].timestamp, age(MINUTE)?);
        let row = record(&db.pool, captures[0].id).await?;
        assert_eq!(row.kind(), SnapshotKind::Full);
        assert_eq!(row.state(), SnapshotState::Ready);
        assert_eq!(row.source_node_id(), Some(source));
        assert_eq!(row.org_id(), Some(org));
        let backed = row.artifact().ok_or("no artifact")?;
        assert_eq!(backed.local_artifact_id(), Some(artifact));
        assert_eq!(backed.kind(), ArtifactKind::Full);
        assert_eq!(backed.origin(), ArtifactOrigin::Suspend);
        let location = row.storage_location().ok_or("no location")?;
        assert_eq!(location.org_id(), Some(org));
        assert_eq!(location.orphaned_at(), None);
        assert_eq!(
            location.storage_connection_string(),
            format!("s3://test-bucket/readiness/{id}?region=us-east-1")
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_snapshot_minutes_after_lifecycle_change_writes_the_seed_org_row() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    change_lifecycle(&db.pool, sandbox_id).await?;
    let (bare, backed) = (SnapshotId::new(), SnapshotId::new());
    let (source, artifact) = (NodeId::new(), LocalArtifactId::new());
    let seed = aged::MinutesAfterLifecycleChange {
        snapshot_id: bare,
        sandbox_id,
        snapshot_type: "full",
        state: "ready",
        source_node_id: source,
        offset_minutes: -3,
        local_artifact_id: None,
        artifact_origin: None,
    };
    aged::insert_snapshot_minutes_after_lifecycle_change(&db.pool, seed).await?;
    aged::insert_snapshot_minutes_after_lifecycle_change(
        &db.pool,
        aged::MinutesAfterLifecycleChange {
            snapshot_id: backed,
            snapshot_type: "disk",
            state: "creating",
            offset_minutes: 2,
            local_artifact_id: Some(artifact),
            artifact_origin: Some("suspend"),
            ..seed
        },
    )
    .await?;

    let changed = lifecycle_changed_at(&db.pool, sandbox_id).await?;
    let bare_row = record(&db.pool, bare).await?;
    assert_eq!(bare_row.kind(), SnapshotKind::Full);
    assert_eq!(bare_row.state(), SnapshotState::Ready);
    assert_eq!(bare_row.source_node_id(), Some(source));
    assert_eq!(bare_row.org_id(), Some(seed_org()));
    assert_eq!(bare_row.artifact(), None);
    assert!(bare_row.storage_location().is_none());
    assert_eq!(
        stored_one(&db.pool, sandbox_id, bare).await?.timestamp,
        changed - time::Duration::minutes(3)
    );
    let backed_row = record(&db.pool, backed).await?;
    assert_eq!(backed_row.kind(), SnapshotKind::Disk);
    assert_eq!(backed_row.state(), SnapshotState::Creating);
    let backed_artifact = backed_row.artifact().ok_or("no artifact")?;
    assert_eq!(backed_artifact.local_artifact_id(), Some(artifact));
    assert_eq!(backed_artifact.kind(), ArtifactKind::Full);
    assert_eq!(backed_artifact.origin(), ArtifactOrigin::Suspend);
    assert_eq!(
        stored_one(&db.pool, sandbox_id, backed).await?.timestamp,
        changed + time::Duration::minutes(2)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_ready_full_snapshot_with_runtime_columns_writes_its_age_and_metadata() -> TestResult
{
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    let (bare, backed) = (SnapshotId::new(), SnapshotId::new());
    let artifact = LocalArtifactId::new();
    let metadata = recorded_metadata("sha256:fixture");
    let mut tx = db.pool.begin().await?;
    let reference = register(&mut tx, sandbox_id, None).await?;
    aged::insert_ready_full_snapshot_with_runtime_columns(
        &mut *tx,
        bare,
        sandbox_id,
        DbTime::Ago(HOUR),
        seed_org(),
        None,
        metadata.clone(),
    )
    .await?;
    aged::insert_ready_full_snapshot_with_runtime_columns(
        &mut *tx,
        backed,
        sandbox_id,
        DbTime::Ago(2 * HOUR),
        seed_org(),
        Some(artifact),
        metadata,
    )
    .await?;
    tx.commit().await?;

    let now = stored_one(&db.pool, sandbox_id, reference.id())
        .await?
        .timestamp;
    let bare_row = stored_one(&db.pool, sandbox_id, bare).await?;
    assert_eq!(
        (bare_row.r#type.as_str(), bare_row.state.as_str()),
        ("full", "ready")
    );
    assert_eq!(bare_row.org_id, Some(seed_org()));
    assert_eq!(now - bare_row.timestamp, age(HOUR)?);
    assert_eq!(
        stored_one(&db.pool, sandbox_id, backed).await?.timestamp,
        now - age(2 * HOUR)?
    );
    assert_eq!(
        pplx_space_snapshot_store::environment::of_snapshot(&db.pool, bare)
            .await?
            .as_deref(),
        Some("sha256:fixture")
    );
    assert_eq!(
        pplx_space_snapshot_store::environment::of_snapshot(&db.pool, backed)
            .await?
            .as_deref(),
        Some("sha256:fixture")
    );
    assert_eq!(stored(&db.pool, sandbox_id).await?.len(), 3);
    // With a location, the backed row is a ready backup of its artifact,
    // which pins its `local_artifact_id` and `artifact_kind`. Its
    // `artifact_origin` and the four runtime columns (`runtime`,
    // `runtime_version`, `state_format_name`, `state_format_version`) stay
    // unpinned.
    assert!(
        pplx_space_snapshot_store::disk_artifact::attach_fork_copy_location(
            &db.pool,
            Uuid::now_v7(),
            backed,
            "s3://fixture-bucket/backed",
            seed_org(),
        )
        .await?
    );
    assert!(
        pplx_space_snapshot_store::artifact_backup_ready(
            &db.pool,
            sandbox_id,
            artifact,
            ArtifactKind::Full
        )
        .await?
    );
    Ok(())
}

/// The document a node records for a snapshot, naming `environment`.
fn recorded_metadata(environment: &str) -> sqlx::types::JsonValue {
    let mut document = sqlx::types::JsonValue::Object(Default::default());
    document["environment"] = environment.into();
    document["components"] = sqlx::types::JsonValue::Array(Vec::new());
    document
}

#[tokio::test(flavor = "current_thread")]
async fn insert_disk_snapshot_writes_its_age_and_artifact() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    let (bare, backed) = (SnapshotId::new(), SnapshotId::new());
    let artifact = LocalArtifactId::new();
    let mut tx = db.pool.begin().await?;
    let reference = register(&mut tx, sandbox_id, None).await?;
    let seed = aged::DiskSnapshot {
        snapshot_id: bare,
        sandbox_id,
        state: "creating",
        taken: DbTime::Ago(MINUTE),
        org_id: seed_org(),
        local_artifact_id: None,
        artifact_kind: None,
        artifact_origin: None,
    };
    aged::insert_disk_snapshot(&mut *tx, seed).await?;
    aged::insert_disk_snapshot(
        &mut *tx,
        aged::DiskSnapshot {
            snapshot_id: backed,
            state: "ready",
            taken: DbTime::Ago(HOUR),
            local_artifact_id: Some(artifact),
            artifact_kind: Some("disk"),
            artifact_origin: Some("stop"),
            ..seed
        },
    )
    .await?;
    tx.commit().await?;

    let now = stored_one(&db.pool, sandbox_id, reference.id())
        .await?
        .timestamp;
    let bare_row = record(&db.pool, bare).await?;
    assert_eq!(bare_row.kind(), SnapshotKind::Disk);
    assert_eq!(bare_row.state(), SnapshotState::Creating);
    assert_eq!(bare_row.org_id(), Some(seed_org()));
    assert_eq!(bare_row.artifact(), None);
    assert!(bare_row.storage_location().is_none());
    assert_eq!(
        stored_one(&db.pool, sandbox_id, bare).await?.timestamp,
        now - age(MINUTE)?
    );
    let backed_row = record(&db.pool, backed).await?;
    assert_eq!(backed_row.state(), SnapshotState::Ready);
    let backed_artifact = backed_row.artifact().ok_or("no artifact")?;
    assert_eq!(backed_artifact.local_artifact_id(), Some(artifact));
    assert_eq!(backed_artifact.kind(), ArtifactKind::Disk);
    assert_eq!(backed_artifact.origin(), ArtifactOrigin::Stop);
    assert_eq!(
        stored_one(&db.pool, sandbox_id, backed).await?.timestamp,
        now - age(HOUR)?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_full_snapshot_with_metadata_and_its_location_write_no_org() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    let artifact = LocalArtifactId::new();
    let mut tx = db.pool.begin().await?;
    let reference = register(&mut tx, sandbox_id, None).await?;
    let backed = aged::insert_full_snapshot_with_metadata(
        &mut *tx,
        sandbox_id,
        "ready",
        Some("suspend"),
        Some(artifact),
        DbTime::Ago(Duration::from_millis(90_500)),
        None,
    )
    .await?;
    let bare = aged::insert_full_snapshot_with_metadata(
        &mut *tx,
        sandbox_id,
        "creating",
        None,
        None,
        DbTime::Now,
        Some(recorded_metadata("sha256:recorded")),
    )
    .await?;
    aged::insert_location_without_org(&mut *tx, backed, "s3://fixture-bucket/no-org").await?;
    tx.commit().await?;

    let now = stored_one(&db.pool, sandbox_id, reference.id())
        .await?
        .timestamp;
    let backed_row = record(&db.pool, backed).await?;
    assert_eq!(backed_row.kind(), SnapshotKind::Full);
    assert_eq!(backed_row.state(), SnapshotState::Ready);
    assert_eq!(backed_row.org_id(), None);
    let backed_artifact = backed_row.artifact().ok_or("no artifact")?;
    assert_eq!(backed_artifact.local_artifact_id(), Some(artifact));
    assert_eq!(backed_artifact.kind(), ArtifactKind::Full);
    assert_eq!(backed_artifact.origin(), ArtifactOrigin::Suspend);
    assert_eq!(
        now - stored_one(&db.pool, sandbox_id, backed).await?.timestamp,
        time::Duration::milliseconds(90_500)
    );
    assert_eq!(backed_row.execution_metadata(), None);
    let location = backed_row.storage_location().ok_or("no location")?;
    assert_eq!(
        location.storage_connection_string(),
        "s3://fixture-bucket/no-org"
    );
    assert_eq!(location.org_id(), None);
    assert_eq!(location.orphaned_at(), None);
    // The recorded document need not parse as typed metadata, so the bare
    // row is read through the unparsed listing and the environment read.
    let bare_row = stored_one(&db.pool, sandbox_id, bare).await?;
    assert_eq!(
        (bare_row.r#type.as_str(), bare_row.state.as_str()),
        ("full", "creating")
    );
    assert_eq!(bare_row.org_id, None);
    assert_eq!(bare_row.timestamp, now);
    assert_eq!(
        pplx_space_snapshot_store::environment::of_snapshot(&db.pool, bare)
            .await?
            .as_deref(),
        Some("sha256:recorded")
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_full_snapshot_after_lifecycle_change_writes_its_offset() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    change_lifecycle(&db.pool, sandbox_id).await?;
    let (before, after) = (SnapshotId::new(), SnapshotId::new());
    let source = NodeId::new();
    aged::insert_full_snapshot_after_lifecycle_change(
        &db.pool, before, sandbox_id, "ready", source, -30,
    )
    .await?;
    aged::insert_full_snapshot_after_lifecycle_change(
        &db.pool, after, sandbox_id, "creating", source, 45,
    )
    .await?;

    let changed = lifecycle_changed_at(&db.pool, sandbox_id).await?;
    let before_row = record(&db.pool, before).await?;
    assert_eq!(before_row.kind(), SnapshotKind::Full);
    assert_eq!(before_row.state(), SnapshotState::Ready);
    assert_eq!(before_row.source_node_id(), Some(source));
    assert_eq!(before_row.org_id(), None);
    assert!(before_row.storage_location().is_none());
    assert_eq!(
        stored_one(&db.pool, sandbox_id, before).await?.timestamp,
        changed - time::Duration::seconds(30)
    );
    assert_eq!(
        record(&db.pool, after).await?.state(),
        SnapshotState::Creating
    );
    assert_eq!(
        stored_one(&db.pool, sandbox_id, after).await?.timestamp,
        changed + time::Duration::seconds(45)
    );
    Ok(())
}

/// The two tie fixtures collapse timestamps onto the oldest row's, of the
/// same sandbox or of another, and leave other sandboxes' rows as they are.
#[tokio::test(flavor = "current_thread")]
async fn tie_fixtures_collapse_timestamps_onto_the_oldest() -> TestResult {
    let db = pg_test_db().await?;
    let (tied, other, bystander) = (
        sandbox(&db.pool).await?,
        sandbox(&db.pool).await?,
        sandbox(&db.pool).await?,
    );
    let mut ids = Vec::new();
    for sandbox_id in [tied, tied, other, other, bystander] {
        let mut conn = db.pool.acquire().await?;
        ids.push(register(&mut conn, sandbox_id, None).await?.id());
    }
    // Distinct ages, read before either tie: `tied`'s oldest row is an hour
    // old, `other`'s two hours (beside one at `NOW()`), and the bystander's
    // three hours, the oldest of all, so a tie onto the newest row, onto
    // `NOW()` or onto every sandbox's oldest lands on the wrong time.
    aged::date_snapshot(&db.pool, ids[0], DbTime::Ago(HOUR)).await?;
    aged::date_snapshot(&db.pool, ids[2], DbTime::Ago(2 * HOUR)).await?;
    aged::date_snapshot(&db.pool, ids[4], DbTime::Ago(3 * HOUR)).await?;
    let oldest = stored_one(&db.pool, tied, ids[0]).await?.timestamp;
    let other_oldest = stored_one(&db.pool, other, ids[2]).await?.timestamp;
    let other_before = stored(&db.pool, other).await?;
    let bystander_before = stored(&db.pool, bystander).await?;

    assert_eq!(aged::tie_sandbox_snapshots(&db.pool, tied).await?, 2);
    let rows = stored(&db.pool, tied).await?;
    assert!(rows.iter().all(|row| row.timestamp == oldest), "{rows:#?}");

    assert_eq!(
        aged::tie_snapshots_to_sandbox(&db.pool, tied, other).await?,
        2
    );
    let rows = stored(&db.pool, tied).await?;
    assert!(
        rows.iter().all(|row| row.timestamp == other_oldest),
        "{rows:#?}"
    );
    assert_eq!(stored(&db.pool, other).await?, other_before);
    assert_eq!(stored(&db.pool, bystander).await?, bystander_before);
    Ok(())
}

/// Every fixture that dates a snapshot from `NOW()` writes the age it is
/// given and returns the rows it changed, touching no other snapshot.
#[tokio::test(flavor = "current_thread")]
async fn dating_fixtures_write_ages_from_now() -> TestResult {
    let db = pg_test_db().await?;
    let (one, many, bystander) = (
        sandbox(&db.pool).await?,
        sandbox(&db.pool).await?,
        sandbox(&db.pool).await?,
    );
    let mut tx = db.pool.begin().await?;
    let reference = register(&mut tx, bystander, None).await?.id();
    let single = register(&mut tx, one, None).await?.id();
    let [a, b] = [
        register(&mut tx, many, None).await?.id(),
        register(&mut tx, many, None).await?.id(),
    ];
    assert_eq!(
        aged::date_snapshot(&mut *tx, single, DbTime::Ago(2 * MINUTE)).await?,
        1
    );
    assert_eq!(
        aged::date_snapshot(&mut *tx, SnapshotId::new(), DbTime::Ago(MINUTE)).await?,
        0
    );
    assert_eq!(
        aged::date_sandbox_snapshots(&mut *tx, many, DbTime::Ago(21 * MINUTE)).await?,
        2
    );
    tx.commit().await?;
    let reference_at = stored_one(&db.pool, bystander, reference).await?.timestamp;
    assert_eq!(
        reference_at - stored_one(&db.pool, one, single).await?.timestamp,
        age(2 * MINUTE)?
    );
    for id in [a, b] {
        assert_eq!(
            reference_at - stored_one(&db.pool, many, id).await?.timestamp,
            age(21 * MINUTE)?
        );
    }

    // The rest each run in their own transaction beside a fresh reference.
    for (case, expected) in [
        ("seconds", Duration::from_secs(90)),
        ("ahead", Duration::ZERO),
        ("minutes", 15 * MINUTE),
        ("hours", 9 * HOUR),
        ("ids", Duration::from_secs(600)),
        ("each", Duration::from_secs(1_209_600)),
    ] {
        let b_before = stored_one(&db.pool, many, b).await?.timestamp;
        let mut tx = db.pool.begin().await?;
        let reference = register(&mut tx, bystander, None).await?.id();
        let updated = match case {
            "seconds" => {
                aged::date_snapshot_in_seconds(&mut *tx, single, DbTime::Ago(expected)).await?
            }
            "ahead" => aged::date_snapshot_a_second_ahead(&mut *tx, single).await?,
            "minutes" => {
                aged::date_sandbox_snapshots_in_minutes(&mut *tx, many, DbTime::Ago(expected))
                    .await?
            }
            "hours" => {
                aged::date_sandbox_snapshots_in_hours(&mut *tx, many, DbTime::Ago(expected)).await?
            }
            "ids" => {
                aged::date_snapshots_in_seconds(&mut *tx, &[a, b], DbTime::Ago(expected)).await?
            }
            _ => {
                aged::date_each_snapshot(
                    &mut *tx,
                    &[
                        (a, DbTime::Ago(expected)),
                        (single, DbTime::seconds_ago(-30)),
                    ],
                )
                .await?
            }
        };
        tx.commit().await?;
        let reference_at = stored_one(&db.pool, bystander, reference).await?.timestamp;
        let single_at = stored_one(&db.pool, one, single).await?.timestamp;
        let many_at = [
            stored_one(&db.pool, many, a).await?.timestamp,
            stored_one(&db.pool, many, b).await?.timestamp,
        ];
        match case {
            "seconds" => {
                assert_eq!(updated, 1);
                assert_eq!(reference_at - single_at, age(expected)?);
            }
            "ahead" => {
                assert_eq!(updated, 1);
                assert_eq!(single_at - reference_at, time::Duration::seconds(1));
            }
            "each" => {
                assert_eq!(updated, 2);
                assert_eq!(reference_at - many_at[0], age(expected)?);
                assert_eq!(single_at - reference_at, time::Duration::seconds(30));
                assert_eq!(
                    many_at[1], b_before,
                    "{case}: an unlisted snapshot keeps its timestamp"
                );
            }
            _ => {
                assert_eq!(updated, 2, "{case}");
                for at in many_at {
                    assert_eq!(reference_at - at, age(expected)?, "{case}");
                }
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn date_sandbox_uploads_unattempted_clears_the_heartbeat() -> TestResult {
    let db = pg_test_db().await?;
    let (uploading, bystander) = (sandbox(&db.pool).await?, sandbox(&db.pool).await?);
    let mut conn = db.pool.acquire().await?;
    let snapshot_id = SnapshotId::new();
    let creating = NewSnapshot::new(
        snapshot_id,
        uploading,
        SnapshotKind::Full,
        SnapshotState::Creating,
        seed_org(),
        ExactStorageUri::parse("s3://fixture-bucket/uploading?region=us-east-1")?,
    );
    pplx_space_snapshot_store::insert(&mut *conn, &creating).await?;
    if !pplx_space_snapshot_store::upload::touch_attempt(&mut *conn, snapshot_id).await? {
        return Err("the upload took no heartbeat".into());
    }
    drop(conn);
    assert!(
        record(&db.pool, snapshot_id)
            .await?
            .last_attempt_at()
            .is_some()
    );

    let mut tx = db.pool.begin().await?;
    let reference = register(&mut tx, bystander, None).await?.id();
    let updated =
        aged::date_sandbox_uploads_unattempted(&mut *tx, uploading, DbTime::Ago(HOUR)).await?;
    tx.commit().await?;

    assert_eq!(updated, 1);
    let row = record(&db.pool, snapshot_id).await?;
    assert_eq!(row.state(), SnapshotState::Creating);
    assert_eq!(row.last_attempt_at(), None);
    assert_eq!(
        stored_one(&db.pool, bystander, reference).await?.timestamp
            - stored_one(&db.pool, uploading, snapshot_id)
                .await?
                .timestamp,
        age(HOUR)?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_relative_dating_writes_offsets_from_the_last_change() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    change_lifecycle(&db.pool, sandbox_id).await?;
    let artifact = LocalArtifactId::new();
    let mut conn = db.pool.acquire().await?;
    let plain = register(&mut conn, sandbox_id, None).await?.id();
    let marked = register(&mut conn, sandbox_id, Some(artifact)).await?.id();
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *conn,
        sandbox_id,
        Some((artifact, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    drop(conn);
    let changed = lifecycle_changed_at(&db.pool, sandbox_id).await?;

    assert_eq!(
        aged::date_snapshot_after_lifecycle_change(&db.pool, plain, sandbox_id, -120).await?,
        1
    );
    assert_eq!(
        aged::date_marked_snapshot_a_second_after_lifecycle_change(&db.pool, sandbox_id).await?,
        1
    );

    assert_eq!(
        stored_one(&db.pool, sandbox_id, plain).await?.timestamp,
        changed - time::Duration::minutes(2)
    );
    assert_eq!(
        stored_one(&db.pool, sandbox_id, marked).await?.timestamp,
        changed + time::Duration::seconds(1)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn other_release_writes_an_orphaned_encrypted_location() -> TestResult {
    let db = pg_test_db().await?;
    let master_key_id = pplx_space_byok_store::insert_active_master_key(
        &db.pool,
        seed_org(),
        KekProvider::InMemory,
        &MasterKeyIdentifier::parse("fixture-key")?,
    )
    .await?
    .ok_or("the org already has an active master key")?;
    let plain = other_release::insert_orphaned_encrypted_location(&db.pool, seed_org()).await?;
    let encrypted = other_release::insert_orphaned_encrypted_location(&db.pool, seed_org()).await?;
    other_release::insert_location_encrypted_fields(&db.pool, encrypted, seed_org(), master_key_id)
        .await?;

    let orphans =
        pplx_space_snapshot_store::orphan_locations::page(&db.pool, None, 10, None).await?;
    let listed = |id| orphans.iter().find(|orphan| orphan.id == id);
    let plain_row = listed(plain).ok_or("the base row is no orphan")?;
    assert_eq!(plain_row.storage_connection_string, "");
    assert!(!plain_row.has_encrypted_fields);
    let encrypted_row = listed(encrypted).ok_or("the encrypted row is no orphan")?;
    assert_eq!(encrypted_row.storage_connection_string, "");
    assert!(encrypted_row.has_encrypted_fields);
    // Orphaned at the statement's `NOW()`: none is older than a minute.
    let aged_orphans =
        pplx_space_snapshot_store::orphan_locations::page(&db.pool, None, 10, Some(MINUTE)).await?;
    assert!(aged_orphans.is_empty(), "{aged_orphans:#?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn corrupt_orphans_a_location_it_leaves_attached() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = sandbox(&db.pool).await?;
    let artifact = LocalArtifactId::new();
    let (kept, orphaned) = {
        let mut conn = db.pool.acquire().await?;
        (
            register(&mut conn, sandbox_id, None).await?,
            register(&mut conn, sandbox_id, Some(artifact)).await?,
        )
    };
    assert!(
        pplx_space_snapshot_store::artifact_backup_ready(
            &db.pool,
            sandbox_id,
            artifact,
            ArtifactKind::Full
        )
        .await?
    );

    assert_eq!(
        corrupt::orphan_attached_location(&db.pool, orphaned.id()).await?,
        1
    );
    assert_eq!(
        corrupt::orphan_attached_location(&db.pool, SnapshotId::new()).await?,
        0
    );

    let row = record(&db.pool, orphaned.id()).await?;
    let location = row.storage_location().ok_or("the location was detached")?;
    assert_eq!(location.snapshot_id(), orphaned.id());
    assert!(location.orphaned_at().is_some());
    assert_eq!(
        location.id(),
        orphaned.storage_location().ok_or("no location")?.id()
    );
    assert_eq!(
        record(&db.pool, kept.id()).await?.storage_location(),
        kept.storage_location()
    );
    assert!(
        !pplx_space_snapshot_store::artifact_backup_ready(
            &db.pool,
            sandbox_id,
            artifact,
            ArtifactKind::Full
        )
        .await?,
        "the readiness read refuses the stamped location"
    );
    let orphans =
        pplx_space_snapshot_store::orphan_locations::page(&db.pool, None, 10, None).await?;
    assert!(
        orphans.is_empty(),
        "an attached location is no orphan: {orphans:#?}"
    );
    Ok(())
}
