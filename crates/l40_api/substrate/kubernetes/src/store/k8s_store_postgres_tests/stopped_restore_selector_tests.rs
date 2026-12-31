//! Postgres behaviors for the disk-only restore-source selector an evacuated
//! `stopped` sandbox resolves through
//! (`K8sStore::selected_stopped_restore_storage_uri`).
//!
//! A sibling module rather than more lines in the parent: the parent is
//! already very large, and these behaviors share nothing with it but the
//! fixture. They take `&PostgresStore` and are driven from
//! `k8s_store_postgres_behaviors`, so they run against the same database and
//! mint no second container.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_test_fixtures::matrix;
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotState};

use super::*;
use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_sandbox_portability::snapshot_is_live_restore_source;
use pplx_space_snapshot_store::disk_artifact;

/// Register a `disk` snapshot with a usable storage location, mirroring what
/// `BeginArtifactBackup(ArtifactKind::Disk)` plus a `READY`
/// `FinalizeArtifactBackup` leave in the catalog. `local_artifact_id` carries
/// the artifact identity the node minted; `None` models a row that predates the
/// identity columns.
///
/// `age_seconds` counts *backwards* from `NOW()`, so a larger value is older.
/// Note that the sibling `insert_ready_full_snapshot_relative_to_lifecycle`
/// takes an offset *forward* from `lifecycle_changed_at`, where larger is
/// newer — the same argument position runs in opposite directions between the
/// two helpers.
///
/// The shared `pplx_space_db_test_fixtures::publish_ready_disk_artifact` covers
/// the "artifact is durable" shape; this one exists because these behaviors
/// have to vary `state`, the timestamp, and the identity *independently of the
/// pin* — which is the whole subject matter.
async fn insert_disk_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    uri: &str,
    state: &str,
    age_seconds: i32,
    local_artifact_id: Option<LocalArtifactId>,
) -> TestResult<SnapshotId> {
    insert_disk_snapshot_with_id(
        pool,
        sandbox_id,
        SnapshotId::new(),
        uri,
        state,
        age_seconds,
        local_artifact_id,
    )
    .await
}

/// As [`insert_disk_snapshot`], with the `snapshots.id` chosen by the caller.
/// Only the tiebreak assertion needs that: it seeds two rows at one timestamp
/// and has to know which id is the larger.
#[allow(
    clippy::too_many_arguments,
    reason = "a test helper takes one argument per column it sets"
)]
async fn insert_disk_snapshot_with_id(
    pool: &PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    uri: &str,
    state: &str,
    age_seconds: i32,
    local_artifact_id: Option<LocalArtifactId>,
) -> TestResult<SnapshotId> {
    let artifact_kind = local_artifact_id.map(|_| "disk");
    let artifact_origin = local_artifact_id.map(|_| "stop");
    let org_id = pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID);
    pplx_space_snapshot_test_fixtures::aged::insert_disk_snapshot(
        pool,
        pplx_space_snapshot_test_fixtures::aged::DiskSnapshot {
            snapshot_id,
            sandbox_id,
            state,
            taken: pplx_space_snapshot_test_fixtures::DbTime::seconds_ago(age_seconds.into()),
            org_id,
            local_artifact_id,
            artifact_kind,
            artifact_origin,
        },
    )
    .await?;
    // The snapshot stays raw for its age; its location goes through the
    // snapshot store's attach, which writes the row `insert` would for a new
    // id.
    if !pplx_space_snapshot_store::disk_artifact::attach_fork_copy_location(
        pool,
        uuid::Uuid::now_v7(),
        snapshot_id,
        uri,
        org_id,
    )
    .await?
    {
        return Err(format!("{snapshot_id}: the location attached nothing").into());
    }
    Ok(snapshot_id)
}

/// Pin `artifact` as the row's current local artifact through the marker
/// writer, or clear the pin. The origin tracks the kind:
/// `publish_stopped_artifact` mints `disk`/`stop`, and the suspend writers mint
/// `full`/`suspend`. Fails unless the row then reads the pinned id.
pub(super) async fn set_artifact_pin(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact: Option<(LocalArtifactId, ArtifactKind)>,
) -> TestResult {
    let origin = match artifact {
        Some((_, ArtifactKind::Disk)) => ArtifactOrigin::Stop,
        Some((_, ArtifactKind::Full)) | None => ArtifactOrigin::Suspend,
    };
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx, sandbox_id, artifact, origin,
    )
    .await?;
    let pinned = pplx_space_sandbox_store::get(&mut *tx, sandbox_id)
        .await?
        .ok_or("the pinned sandbox row exists")?
        .current_local_artifact_id;
    tx.commit().await?;
    if pinned != artifact.map(|(id, _)| id) {
        return Err(format!("{sandbox_id}: the pin reads {pinned:?}, not {artifact:?}").into());
    }
    Ok(())
}

async fn set_lifecycle(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
    matrix::stored_lifecycle(pool, sandbox_id, lifecycle).await?;
    Ok(())
}

async fn selected_stopped_uri(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult<Option<String>> {
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    Ok(fixture
        .store
        .selected_stopped_restore_storage_uri(&sandbox)
        .await?)
}

/// The operator-visible property: a stopped sandbox is restartable off its
/// node exactly when the bytes that *are* its current rootfs are durable and
/// reachable. Not "an upload for it started", not "some disk image of it
/// exists" — the pinned one, finished, with a live location.
///
/// Every negative below is one mutation away from the positive, so none of
/// them can pass because the fixture was incomplete.
pub(super) async fn stopped_disk_selector_requires_the_pinned_ready_disk_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    let uri = "s3://space-test/stopped-disk-evacuated?region=us-east-1";
    insert_sandbox(&fixture.pool, sandbox_id, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        sandbox_id,
        Some((artifact_id, ArtifactKind::Disk)),
    )
    .await?;
    let snapshot_id = insert_disk_snapshot(
        &fixture.pool,
        sandbox_id,
        uri,
        "creating",
        60,
        Some(artifact_id),
    )
    .await?;

    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?,
        None,
        "an in-flight disk upload is not yet a restore source"
    );

    pplx_space_snapshot_store::upload::finalize_attempt(
        &fixture.pool,
        snapshot_id,
        SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the in-flight disk upload finalizes")?;
    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?.as_deref(),
        Some(uri),
        "a ready pinned disk artifact with a live location is the restore source"
    );

    // The lifecycle filter is load-bearing, not decoration. `suspended` /
    // `restoring` belong to the suspend selector, and for `started` / `paused`
    // the live copy on the source node is canonical — the reason the
    // portability module gives for treating any published snapshot of them as
    // stale. The selector is handed the row its caller read while it was
    // `stopped`; a lifecycle write that commits before the selector's
    // statement (the evacuation restore claim, a restore's `started`
    // projection, a pause, a suspend) still keeps the row off this selector.
    let read_while_stopped = fixture.store.require_sandbox(sandbox_id).await?;
    for foreign_lifecycle in ["suspended", "restoring", "started", "paused"] {
        set_lifecycle(&fixture.pool, sandbox_id, foreign_lifecycle).await?;
        assert_eq!(
            fixture
                .store
                .selected_stopped_restore_storage_uri(&read_while_stopped)
                .await?,
            None,
            "{foreign_lifecycle} must not resolve through the stopped disk selector"
        );
    }
    set_lifecycle(&fixture.pool, sandbox_id, "stopped").await?;

    // No markerless legacy branch. A sandbox that lost its pin, and a
    // snapshot that carries no artifact identity, are each unselectable —
    // there is no timestamp rule that would substitute for the identity.
    set_artifact_pin(&fixture.pool, sandbox_id, None).await?;
    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?,
        None,
        "a sandbox with no artifact pin has nothing to resolve the artifact by"
    );
    set_artifact_pin(
        &fixture.pool,
        sandbox_id,
        Some((artifact_id, ArtifactKind::Disk)),
    )
    .await?;
    // A disk snapshot with no artifact identity at all (`local_artifact_id`,
    // `artifact_kind` and `artifact_origin` all NULL), the shape rows from
    // before the identity columns hold and the identity CHECK's first arm
    // admits: a pinned sandbox whose only ready disk snapshot is one has
    // nothing that names its rootfs.
    let unidentified = SandboxId::new();
    insert_sandbox(&fixture.pool, unidentified, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        unidentified,
        Some((LocalArtifactId::new(), ArtifactKind::Disk)),
    )
    .await?;
    insert_disk_snapshot(
        &fixture.pool,
        unidentified,
        "s3://space-test/stopped-disk-unidentified?region=us-east-1",
        "ready",
        60,
        None,
    )
    .await?;
    assert_eq!(
        selected_stopped_uri(fixture, unidentified).await?,
        None,
        "a disk snapshot with no artifact identity is not proof it holds this sandbox's current rootfs"
    );
    // A fork copy is the disk snapshot a current writer registers with no
    // artifact identity: a pinned sandbox whose only ready disk snapshot is
    // one has nothing that names its rootfs.
    let forked = SandboxId::new();
    insert_sandbox(&fixture.pool, forked, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        forked,
        Some((LocalArtifactId::new(), ArtifactKind::Disk)),
    )
    .await?;
    let fork_copy = SnapshotId::new();
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    disk_artifact::insert_creating_fork_copy(&fixture.pool, fork_copy, forked, org_id).await?;
    let attached = disk_artifact::attach_fork_copy_location(
        &fixture.pool,
        Uuid::now_v7(),
        fork_copy,
        "s3://space-test/stopped-disk-fork-copy?region=us-east-1",
        org_id,
    )
    .await?;
    let ready = disk_artifact::mark_fork_copy_ready(&fixture.pool, fork_copy, forked, 1).await?;
    if !(attached && ready) {
        return Err(format!("the fork copy did not land: {attached}, {ready}").into());
    }
    assert_eq!(
        selected_stopped_uri(fixture, forked).await?,
        None,
        "a markerless disk snapshot is not proof it holds this sandbox's current rootfs"
    );

    // Identity, not freshness. Re-placement bumps `placement_changed_at`,
    // which is what makes a *suspend* snapshot stale; the evacuated rootfs is
    // the same bytes regardless of where the sandbox is placed next.
    let mut placement = fixture.pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(
        &mut *placement,
        sandbox_id,
        NodeId::new(),
    )
    .await?;
    placement.commit().await?;
    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?.as_deref(),
        Some(uri),
        "a re-placement must not strand the evacuated rootfs the pin names"
    );

    // A retried backup of one artifact mints a fresh `snapshots` row per
    // attempt under the same identity, so the pin can match several rows.
    // Newest registered location wins.
    let newer_uri = "s3://space-test/stopped-disk-retry?region=us-east-1";
    insert_disk_snapshot(
        &fixture.pool,
        sandbox_id,
        newer_uri,
        "ready",
        1,
        Some(artifact_id),
    )
    .await?;
    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?.as_deref(),
        Some(newer_uri),
        "the newest registered copy of the pinned artifact is the one to load"
    );

    // `ORDER BY sn.timestamp DESC` alone leaves the pick unspecified when two
    // attempts of one artifact register within a single statement timestamp,
    // which is why the selector adds `sn.id DESC`. Seeding both rows at the
    // *same* instant is the only way that clause decides anything at all: with
    // the distinct timestamps used above, it is inert.
    //
    // What this establishes, precisely: inverting the clause to `sn.id ASC`
    // fails here, so the ordering is read and honored. It does **not** prove
    // the clause is load-bearing against deletion — measured, removing it
    // entirely still passes, because Postgres's unspecified order for a tie
    // happens to return the same row for this plan. No test can close that
    // gap; "unspecified" is free to coincide with the intended answer. The
    // clause is what makes the choice guaranteed rather than incidental, and
    // that guarantee is a property of the SQL, not of any fixture.
    //
    // UUIDv7 is time-ordered, so `Uuid::now_v7()` twice gives a known
    // low/high pair.
    let tie_sandbox = SandboxId::new();
    let tie_artifact_id = LocalArtifactId::new();
    let low_id = SnapshotId::new();
    let high_id = SnapshotId::new();
    assert!(low_id < high_id, "UUIDv7 must order by mint time");
    insert_sandbox(&fixture.pool, tie_sandbox, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        tie_sandbox,
        Some((tie_artifact_id, ArtifactKind::Disk)),
    )
    .await?;
    // Inserted high-id first so insertion order cannot stand in for the
    // ordering under test.
    insert_disk_snapshot_with_id(
        &fixture.pool,
        tie_sandbox,
        high_id,
        "s3://space-test/stopped-disk-tie-high?region=us-east-1",
        "ready",
        30,
        Some(tie_artifact_id),
    )
    .await?;
    insert_disk_snapshot_with_id(
        &fixture.pool,
        tie_sandbox,
        low_id,
        "s3://space-test/stopped-disk-tie-low?region=us-east-1",
        "ready",
        30,
        Some(tie_artifact_id),
    )
    .await?;
    // Each insert commits separately, so their `NOW()` values differ by
    // microseconds — enough for `timestamp DESC` to decide and leave the
    // tiebreak untested. Collapse them onto one instant explicitly; the guard
    // below is what caught this when the fixture relied on `NOW()`.
    pplx_space_snapshot_test_fixtures::aged::tie_sandbox_snapshots(&fixture.pool, tie_sandbox)
        .await?;
    let tied = pplx_space_snapshot_store::listing::stored_for_sandbox(&fixture.pool, tie_sandbox)
        .await?
        .into_iter()
        .map(|snapshot| snapshot.timestamp)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    assert_eq!(
        tied, 1,
        "the two rows must share one timestamp, or this asserts the timestamp \
         ordering again rather than the tiebreak"
    );
    assert_eq!(
        selected_stopped_uri(fixture, tie_sandbox).await?.as_deref(),
        Some("s3://space-test/stopped-disk-tie-high?region=us-east-1"),
        "on a timestamp tie the higher snapshot id must win, deterministically"
    );

    Ok(())
}

/// The two exclusions the suspend selector could not express, from the other
/// side: a `full` artifact carries VM memory a stopped sandbox does not have,
/// and a disk image belonging to some *other* artifact of the same sandbox is
/// not its current rootfs.
pub(super) async fn stopped_disk_selector_ignores_a_full_artifact_and_a_foreign_disk_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    // Only a `full` artifact: a suspended-shaped catalog on a stopped row.
    // Everything else about it selects — the pin matches the snapshot's
    // identity, the row is ready, its location is live.
    let full_only = SandboxId::new();
    let full_artifact_id = LocalArtifactId::new();
    insert_sandbox(&fixture.pool, full_only, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        full_only,
        Some((full_artifact_id, ArtifactKind::Full)),
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        full_only,
        "s3://space-test/stopped-with-full-artifact?region=us-east-1",
        1,
        Some(full_artifact_id),
    )
    .await?;
    assert_eq!(
        selected_stopped_uri(fixture, full_only).await?,
        None,
        "a full artifact cannot restore a sandbox that has no VM memory to restore"
    );

    // A disk artifact of this sandbox that the pin has moved past — the shape
    // a superseded stop artifact and a user-taken disk snapshot both leave.
    // The selector rejects it on the pin alone, never on `artifact_origin`, so
    // one rule covers both and loading stale bytes needs no origin allowlist
    // to prevent.
    let foreign = SandboxId::new();
    let pinned_artifact_id = Uuid::now_v7();
    let foreign_artifact_id = LocalArtifactId::new();
    let foreign_uri = "s3://space-test/stopped-foreign-disk?region=us-east-1";
    insert_sandbox(&fixture.pool, foreign, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        foreign,
        Some((
            LocalArtifactId::from_uuid(pinned_artifact_id),
            ArtifactKind::Disk,
        )),
    )
    .await?;
    insert_disk_snapshot(
        &fixture.pool,
        foreign,
        foreign_uri,
        "ready",
        1,
        Some(foreign_artifact_id),
    )
    .await?;
    assert_eq!(
        selected_stopped_uri(fixture, foreign).await?,
        None,
        "a disk artifact the sandbox does not pin is not its current rootfs"
    );
    set_artifact_pin(
        &fixture.pool,
        foreign,
        Some((foreign_artifact_id, ArtifactKind::Disk)),
    )
    .await?;
    assert_eq!(
        selected_stopped_uri(fixture, foreign).await?.as_deref(),
        Some(foreign_uri),
        "moving the pin onto that artifact is what makes it selectable"
    );

    Ok(())
}

/// The selector and the retention sweeper's never-prune-a-live-restore-source
/// guard agree on which row is the live restore source, because both are built
/// from `snapshot_is_current_local_artifact`.
///
/// Read what this does and does not establish. It evaluates the **guard
/// expression** against the row the selector picked; it does not exercise
/// `list_candidates` or `claim_prune`; the retention crate's own tests sweep
/// pinned and unpinned disk rows end to end. What this pins is the agreement
/// itself: the sweep reaches `stop` disk rows, and this guard is what keeps the
/// row this selector loads out of it.
///
/// The second assertion is the non-vacuity control: a guard that answered TRUE
/// for every row would satisfy the first one on its own.
pub(super) async fn stopped_disk_selector_agrees_with_the_retention_never_prune_guard(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let pinned_artifact_id = LocalArtifactId::new();
    let stale_artifact_id = LocalArtifactId::new();
    let pinned_uri = "s3://space-test/stopped-guard-pinned?region=us-east-1";
    let stale_uri = "s3://space-test/stopped-guard-stale?region=us-east-1";
    insert_sandbox(&fixture.pool, sandbox_id, "stopped").await?;
    set_artifact_pin(
        &fixture.pool,
        sandbox_id,
        Some((pinned_artifact_id, ArtifactKind::Disk)),
    )
    .await?;
    // The stale row is *newer*, so ordering alone would pick it. Only the pin
    // separates them, which is exactly the agreement under test.
    let pinned_snapshot_id = insert_disk_snapshot(
        &fixture.pool,
        sandbox_id,
        pinned_uri,
        "ready",
        60,
        Some(pinned_artifact_id),
    )
    .await?;
    let stale_snapshot_id = insert_disk_snapshot(
        &fixture.pool,
        sandbox_id,
        stale_uri,
        "ready",
        1,
        Some(stale_artifact_id),
    )
    .await?;

    assert_eq!(
        selected_stopped_uri(fixture, sandbox_id).await?.as_deref(),
        Some(pinned_uri),
        "the pin, not the timestamp, decides which disk artifact restore loads"
    );

    let guard = snapshot_is_live_restore_source("s", "sn");
    let guard_query = format!(
        "SELECT {guard}
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
          WHERE s.id = $1
            AND sn.id = $2"
    );
    let guards_pinned: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(guard_query.as_str())))
        .bind(sandbox_id)
        .bind(pinned_snapshot_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert!(
        guards_pinned,
        "the retention guard must shield the disk row the stopped selector loads"
    );
    let guards_stale: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(guard_query.as_str())))
        .bind(sandbox_id)
        .bind(stale_snapshot_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert!(
        !guards_stale,
        "the guard must not shield every disk row, or agreeing with it proves nothing"
    );

    Ok(())
}
