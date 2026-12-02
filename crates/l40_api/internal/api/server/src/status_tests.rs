use super::*;
use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db, pg_test_db_with_max_connections, try_pg_test_db,
};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor as _, Tx};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::action_stamp::{
    ActionStamp, stamp_action_lifecycle, stamp_pooled_post_wake,
};
use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_sandbox_store::{
    SandboxCreate, SandboxDesiredStatePatch, debug_reads, insert_pooled, insert_unplaced,
    update_desired_state,
};
use pplx_space_sandbox_teardown::direct::observed_publication::{
    DegradedObservedState, write_degraded_observed_states,
};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

use pplx_space_test_env::TestResult;

async fn prune_empty_census(mut tx: Tx<'_>, node_id: NodeId) -> TestResult {
    let ids =
        pplx_space_sandbox_store::ingest::census_prune_candidates(&mut tx, node_id, &[]).await?;
    pplx_space_sandbox_store::orphan::lock_published_sandbox_observations(&mut tx, &ids).await?;
    prune_absent_node_sandboxes(&mut tx, node_id, &ids).await?;
    tx.commit().await?;
    Ok(())
}

/// A sandbox of `managed_by`, claimed from a pool onto `node_id`: `paused`,
/// placed on the node, `placement_changed_at` stamped.
async fn insert_pooled_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    managed_by: SubstrateKind,
) -> TestResult {
    insert_pooled(
        &mut *pool.acquire().await?,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: managed_by.as_str(),
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        Some(node_id),
    )
    .await?;
    Ok(())
}

/// Move a pooled sandbox to `lifecycle` through the stamps production
/// writes: the pooled create's wake, then a stop for `stopped`.
async fn stamp_placed_lifecycle(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: SandboxLifecycle,
) -> TestResult {
    let stop = match lifecycle {
        SandboxLifecycle::Started => false,
        SandboxLifecycle::Stopped => true,
        other => return Err(format!("no seed chain reaches {other:?}").into()),
    };
    if !stamp_pooled_post_wake(pool, sandbox_id, Some(node_id)).await? {
        return Err(format!("sandbox {sandbox_id}: the wake stamp was refused").into());
    }
    if stop && !stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Stop).await? {
        return Err(format!("sandbox {sandbox_id}: the stop stamp was refused").into());
    }
    Ok(())
}

/// A `sandboxes` row placed on `node_id` and labelled with `managed_by`.
/// `SubstrateKind::Space` is what puts it inside the prune's `marked_deleted`
/// arm at all — a Kubernetes-managed row never reaches that arm.
async fn insert_placed_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: SandboxLifecycle,
    managed_by: SubstrateKind,
) -> TestResult {
    insert_pooled_sandbox(pool, sandbox_id, node_id, managed_by).await?;
    stamp_placed_lifecycle(pool, sandbox_id, node_id, lifecycle).await
}

/// What the cluster knows about a sandbox's durable bytes when the node stops
/// reporting it — the axis the prune's exemption turns on.
///
/// One variant rather than a `(kind, origin)` plus `(state, location)` pair of
/// tuples: those are two same-shaped tuples whose slots mean different things,
/// so a case can be misassembled at the call site without failing to compile.
/// Mirrors `SnapshotSetup` in sandbox-portability's `portable_predicate_tests`.
#[derive(Debug, Clone, Copy)]
enum ArtifactPin {
    /// No `current_local_artifact_*` marker and no catalog row.
    None,
    /// No marker, but the sandbox owns a durable `ready` artifact anyway.
    ///
    /// Covers the fragment's NULL-safety claim behaviorally: with the identity
    /// match gone, `current_local_artifact_origin = 'stop'` evaluates to NULL
    /// for a markerless row while the `EXISTS` goes TRUE, the conjunction
    /// yields NULL, and `AND NOT NULL` filters the row out — sparing it. The
    /// row must be reaped.
    NoMarkerForeignArtifactDurable,
    /// A stop-origin disk pin whose `ready` snapshot's storage location was
    /// detached, so the `JOIN` finds nothing.
    StopDiskUnlocated,
    /// A stop-origin disk pin whose exact artifact is `ready` on a live
    /// storage location.
    StopDiskDurable,
    /// As [`Self::StopDiskDurable`], but the snapshot predates the row's
    /// `placement_changed_at`. Re-placing a sandbox does not invalidate the
    /// artifact its own pin names, so this must be spared exactly like a fresh
    /// one. `lifecycle_changed_at` defaults to the insert time, which is also
    /// after the backdated snapshot, so this pins that clock too: a producer
    /// that later wants a per-stop-cycle anchor on it has to change this case.
    StopDiskDurableBackdated,
    /// A stop-origin **full**-kind pin, durable. No producer mints this —
    /// sbx-mgr's stopped-artifact publish hard-codes `Disk` + `Stop`, so
    /// `origin = 'stop'` already implies the kind. The case exists because the
    /// predicate deliberately does not *duplicate* that producer invariant: it
    /// follows the pin, and a hard-coded `sn.type = 'disk'` would reap this row
    /// while claiming to. Sparing a shape no producer creates is the harmless
    /// direction for an exemption; reaping one it does create is not.
    StopFullDurable,
    /// A stop-origin disk pin with no catalog row at all — where a stop sits
    /// between minting the artifact id and registering its backup, and where a
    /// half-finished one stops.
    StopDiskUnregistered,
    /// A stop-origin disk pin with no catalog row of its own, alongside a
    /// **different** artifact of the same sandbox that *is* `ready` on a live
    /// location — a prior stop cycle's leftovers.
    ///
    /// The case that catches removing the artifact-id half of the identity
    /// match: another artifact of the same sandbox is durable under the pinned
    /// kind, just not under the pinned id.
    StopDiskForeignArtifactDurable,
    /// A stop-origin disk pin whose artifact id has a durable catalog row of
    /// a **different** kind. The identity match is on `(id, kind)`, and this
    /// is the only case where the kind half alone decides.
    StopDiskKindMismatchDurable,
    /// A stop-origin disk pin with no catalog row of its own, while a
    /// **different** sandbox owns a durable row under the pinned artifact id
    /// and kind. Only the fragment's sandbox correlation rejects it.
    StopDiskPinnedIdOnAnotherSandbox,
    /// A stop-origin disk pin whose upload has not terminalized.
    StopDiskCreating,
    /// A prior suspend's full artifact, durable — the wrong origin.
    SuspendFullDurable,
}

impl ArtifactPin {
    /// `(kind, origin)` of the `sandboxes` marker, or `None` for no marker.
    const fn marker(self) -> Option<(ArtifactKind, ArtifactOrigin)> {
        match self {
            Self::None | Self::NoMarkerForeignArtifactDurable => None,
            Self::StopDiskDurable
            | Self::StopDiskDurableBackdated
            | Self::StopDiskUnlocated
            | Self::StopDiskUnregistered
            | Self::StopDiskForeignArtifactDurable
            | Self::StopDiskKindMismatchDurable
            | Self::StopDiskPinnedIdOnAnotherSandbox
            | Self::StopDiskCreating => Some((ArtifactKind::Disk, ArtifactOrigin::Stop)),
            Self::StopFullDurable => Some((ArtifactKind::Full, ArtifactOrigin::Stop)),
            Self::SuspendFullDurable => Some((ArtifactKind::Full, ArtifactOrigin::Suspend)),
        }
    }

    /// `(snapshot state, storage location)` for the pinned artifact's catalog
    /// row, or `None` for a marker with no catalog row at all.
    const fn backup(self) -> Option<(SnapshotState, Location)> {
        match self {
            Self::None
            | Self::NoMarkerForeignArtifactDurable
            | Self::StopDiskUnregistered
            | Self::StopDiskForeignArtifactDurable
            | Self::StopDiskPinnedIdOnAnotherSandbox => None,
            Self::StopDiskDurable
            | Self::StopDiskDurableBackdated
            | Self::StopFullDurable
            | Self::StopDiskKindMismatchDurable
            | Self::SuspendFullDurable => Some((SnapshotState::Ready, Location::Live)),
            Self::StopDiskUnlocated => Some((SnapshotState::Ready, Location::Absent)),
            Self::StopDiskCreating => Some((SnapshotState::Creating, Location::Live)),
        }
    }

    /// Whether to register the snapshot before the row's wake stamps
    /// `placement_changed_at`, so its `timestamp` predates the placement
    /// clock. Every other case registers it after.
    const fn backdates_snapshot_before_placement(self) -> bool {
        matches!(self, Self::StopDiskDurableBackdated)
    }

    /// The kind to register the pinned artifact's catalog row under, when it
    /// must differ from the marker's.
    const fn catalog_kind_override(self) -> Option<ArtifactKind> {
        match self {
            Self::StopDiskKindMismatchDurable => Some(ArtifactKind::Full),
            _ => None,
        }
    }

    /// Whether to register the pinned artifact id, durable, under another
    /// sandbox.
    const fn seeds_pinned_id_on_another_sandbox(self) -> bool {
        matches!(self, Self::StopDiskPinnedIdOnAnotherSandbox)
    }

    /// Whether to register a durable artifact that the marker does **not**
    /// name, so the identity match has something to reject.
    const fn seeds_foreign_durable_artifact(self) -> bool {
        matches!(
            self,
            Self::StopDiskForeignArtifactDurable | Self::NoMarkerForeignArtifactDurable
        )
    }
}

/// The `snapshot_storage_locations` row registered for a catalog snapshot.
#[derive(Debug, Clone, Copy)]
enum Location {
    /// A usable location.
    Live,
    /// A location detached from the snapshot, leaving the fragment's `JOIN`
    /// nothing to match.
    Absent,
}

/// Register `sandbox_id`'s snapshot of `artifact` in `state`, with the
/// storage location every snapshot is inserted with, detached for
/// [`Location::Absent`].
async fn insert_catalog_snapshot(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    state: SnapshotState,
    artifact: SnapshotArtifact,
    location: Location,
) -> TestResult {
    let snapshot_id = SnapshotId::new();
    let kind = match artifact.kind() {
        ArtifactKind::Disk => SnapshotKind::Disk,
        ArtifactKind::Full => SnapshotKind::Full,
    };
    let (record, _) = pplx_space_snapshot_store::insert(
        &mut *pool.acquire().await?,
        &NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            kind,
            state,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!("s3://space-test/{snapshot_id}?region=us-east-1"))?,
        )
        .with_artifact(artifact),
    )
    .await?;
    if matches!(location, Location::Absent) {
        let location_id = record
            .storage_location()
            .ok_or_else(|| format!("snapshot {snapshot_id}: no storage location"))?
            .id();
        let detached = pplx_space_snapshot_store::disk_artifact::orphan_fork_copy_location(
            pool,
            snapshot_id,
            location_id,
        )
        .await?;
        if !detached {
            return Err(format!("snapshot {snapshot_id}: its location was not detached").into());
        }
    }
    Ok(())
}

/// Point the sandbox's `current_local_artifact_*` marker at a fresh artifact
/// id and, when the variant calls for one, register that artifact's catalog
/// row plus the storage location that makes it durable.
///
/// The catalog row is registered under the identity the marker was given, so
/// the pin and the backup cannot describe different artifacts.
async fn seed_artifact_pin(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    pin: ArtifactPin,
) -> TestResult {
    if pin.seeds_foreign_durable_artifact() {
        insert_foreign_durable_artifact(pool, sandbox_id).await?;
    }
    let Some((kind, origin)) = pin.marker() else {
        return Ok(());
    };
    let artifact = LocalArtifactId::new();
    set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((artifact, kind)),
        origin,
    )
    .await?;

    if pin.seeds_pinned_id_on_another_sandbox() {
        insert_pinned_id_on_another_sandbox(pool, artifact, kind, origin).await?;
    }
    let Some((state, location)) = pin.backup() else {
        return Ok(());
    };
    insert_catalog_snapshot(
        pool,
        sandbox_id,
        state,
        SnapshotArtifact::new(
            Some(artifact),
            pin.catalog_kind_override().unwrap_or(kind),
            origin,
            None,
        )?,
        location,
    )
    .await
}

/// Register a `ready`, live-located artifact for `sandbox_id` under an
/// artifact id the sandbox's marker does not name.
///
/// Deliberately does not read the identity back out of `sandboxes`, unlike
/// [`seed_artifact_pin`]: the point is a row the pin cannot match.
async fn insert_foreign_durable_artifact(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult {
    insert_ready_stop_disk(&mut *pool.acquire().await?, sandbox_id).await?;
    Ok(())
}

/// Register a `ready` stop-origin disk snapshot of `sandbox_id` on a live
/// location, under a fresh artifact id, and return that id.
async fn insert_ready_stop_disk(
    conn: &mut sqlx::PgConnection,
    sandbox_id: SandboxId,
) -> TestResult<LocalArtifactId> {
    let snapshot_id = SnapshotId::new();
    let artifact = LocalArtifactId::new();
    pplx_space_snapshot_store::insert(
        conn,
        &NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Disk,
            SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!("s3://space-test/{snapshot_id}?region=us-east-1"))?,
        )
        .with_artifact(SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            None,
        )?),
    )
    .await?;
    Ok(artifact)
}

/// Register a sandbox's pinned artifact identity, `ready` on a live
/// location, as a snapshot of a different, unplaced sandbox.
async fn insert_pinned_id_on_another_sandbox(
    pool: &sqlx::PgPool,
    artifact: LocalArtifactId,
    kind: ArtifactKind,
    origin: ArtifactOrigin,
) -> TestResult {
    let other_id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: other_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !stamp_action_lifecycle(pool, other_id, ActionStamp::Stop).await? {
        return Err(format!("sandbox {other_id}: the stop stamp was refused").into());
    }
    insert_catalog_snapshot(
        pool,
        other_id,
        SnapshotState::Ready,
        SnapshotArtifact::new(Some(artifact), kind, origin, None)?,
        Location::Live,
    )
    .await
}

/// The census observation the node publishes while it still holds the
/// sandbox. Every case seeds one so the prune has something to remove.
async fn observe_sandbox_on_node(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let written = write_degraded_observed_states(
        pool,
        node_id,
        &[DegradedObservedState {
            sandbox_id,
            status: Some("running".to_owned()),
        }],
    )
    .await?;
    if written != [sandbox_id] {
        return Err(format!("sandbox {sandbox_id}: node {node_id} may not observe it").into());
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct PrunedSandboxRow {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
}

impl PrunedSandboxRow {
    /// A row the prune left alone: still `lifecycle`, still placed on `node_id`.
    fn placed(lifecycle: &str, node_id: NodeId) -> Self {
        Self {
            lifecycle: lifecycle.to_owned(),
            placement: "on_node".to_owned(),
            active_node_id: Some(node_id),
            target_node_id: Some(node_id),
        }
    }

    /// A row the `marked_deleted` arm tombstoned.
    fn tombstoned() -> Self {
        Self {
            lifecycle: "deleted".to_owned(),
            placement: "unplaced".to_owned(),
            active_node_id: None,
            target_node_id: None,
        }
    }
}

async fn pruned_sandbox_row(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<PrunedSandboxRow> {
    let record = debug_reads::record(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?;
    Ok(PrunedSandboxRow {
        lifecycle: record.lifecycle,
        placement: record.placement,
        active_node_id: record.active_node_id,
        target_node_id: record.target_node_id,
    })
}

async fn sandbox_is_observed(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(
        pplx_space_sandbox_teardown::observed_states::get_with_node(pool, sandbox_id)
            .await?
            .is_some(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn complete_inventory_prunes_only_captured_missing_space_sandboxes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new(); // Direct, but no observation yet.
    // Otherwise identical, but Kubernetes-managed: the census does not own it.
    let k8s_sandbox_id = SandboxId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_placed_sandbox(
        &db.pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
        SubstrateKind::Space,
    )
    .await?;
    insert_placed_sandbox(
        &db.pool,
        k8s_sandbox_id,
        node_id,
        SandboxLifecycle::Started,
        SubstrateKind::Kubernetes,
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let ids =
        pplx_space_sandbox_store::ingest::census_prune_candidates(&mut tx, node_id, &[]).await?;
    assert_eq!(ids, vec![sandbox_id]);
    pplx_space_sandbox_store::orphan::lock_published_sandbox_observations(&mut tx, &ids).await?;

    // A different connection commits a new placement and observation after
    // capture. It matches the prune predicates but was not captured or locked.
    let late_sandbox_id = SandboxId::new();
    insert_placed_sandbox(
        &db.pool,
        late_sandbox_id,
        node_id,
        SandboxLifecycle::Started,
        SubstrateKind::Space,
    )
    .await?;
    observe_sandbox_on_node(&db.pool, late_sandbox_id, node_id).await?;
    prune_absent_node_sandboxes(&mut tx, node_id, &ids).await?;
    tx.commit().await?;

    assert_eq!(
        pruned_sandbox_row(&db.pool, sandbox_id).await?,
        PrunedSandboxRow::tombstoned()
    );
    assert_eq!(
        pruned_sandbox_row(&db.pool, k8s_sandbox_id).await?,
        PrunedSandboxRow::placed("started", node_id)
    );
    assert_eq!(
        pruned_sandbox_row(&db.pool, late_sandbox_id).await?,
        PrunedSandboxRow::placed("started", node_id)
    );
    assert!(sandbox_is_observed(&db.pool, late_sandbox_id).await?);
    Ok(())
}

/// The census tombstones a Direct row its node stopped reporting out of every
/// stored lifecycle but `deleting` and `deleted`, including values outside
/// the vocabulary, since its guard is an exact exclusion list; those two keep
/// their lifecycle and placement. Every row is active on the node with no durable artifact,
/// so the lifecycle is the only variable. `A`: tombstoned; `.`: left placed.
#[tokio::test(flavor = "current_thread")]
async fn complete_inventory_tombstones_every_stored_lifecycle_but_the_delete_states() -> TestResult
{
    const EXPECTED: &[&str] = &[
        "created           A",
        "creating          A",
        "starting          A",
        "started           A",
        "restoring         A",
        "pausing           A",
        "paused            A",
        "resuming          A",
        "suspending        A",
        "suspended         A",
        "stopping          A",
        "stopped           A",
        "deleting          .",
        "checkpointing     A",
        "quarantined       A",
        "failed            A",
        "deleted           .",
        "bogus             A",
        "_Suspended_       A",
    ];
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let mut rows = Vec::new();
    for (stored, [(_, tombstoned)]) in stored_lifecycle_matrix(["census"], EXPECTED) {
        let tombstoned = tombstoned.applies();
        let sandbox_id = SandboxId::new();
        sqlx::query(
            "INSERT INTO sandboxes (
                 id, user_id, org_id, lifecycle, placement, active_node_id,
                 target_node_id, managed_by, network_policy_generation
             )
             VALUES ($1, $2, $3, $4, 'on_node', $5, $5, $6, 1)",
        )
        .bind(sandbox_id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(stored)
        .bind(node_id)
        .bind(SubstrateKind::Space)
        .execute(&db.pool)
        .await?;
        rows.push((stored, sandbox_id, tombstoned));
    }

    prune_empty_census(Db::from(db.pool.clone()).begin().await?, node_id).await?;

    let mut mismatches = Vec::new();
    for (stored, sandbox_id, tombstoned) in rows {
        let expected = if tombstoned {
            PrunedSandboxRow::tombstoned()
        } else {
            PrunedSandboxRow::placed(stored, node_id)
        };
        let actual = pruned_sandbox_row(&db.pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{stored}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A stopped sandbox the cluster deliberately released from its node — its
/// disk is in S3 under the artifact identity the cluster itself pinned — must
/// survive the node dropping it from the census, while a stopped sandbox
/// whose bytes were never made durable there is still reaped.
///
/// Both halves live in one fixture on purpose. Asserting only the survivor
/// would hold just as well against a prune that had stopped reaping anything,
/// and asserting only a reaped row would hold against a guard that never
/// matched.
///
/// Each conjunct a writer can leave failing has a reaped row that fails it
/// alone, so **widening** any such term breaks a nameable case: a
/// still-`creating` upload and a detached storage location for durability, a
/// prior suspend's artifact for the origin, a woken row for the lifecycle.
/// `ssl.orphaned_at IS NULL` has no case of its own: every writer that sets
/// `orphaned_at` also clears `snapshot_id`, so the `JOIN` already drops such a
/// location.
///
/// The spared rows cover the opposite direction — a term the predicate must
/// never **acquire**. A full-kind pin fails if a hard-coded `sn.type` is ever
/// added, and a snapshot backdated behind `placement_changed_at` fails if a
/// freshness anchor is. Both would otherwise be invisible here, because every
/// other case is disk-kind and freshly stamped.
#[tokio::test(flavor = "current_thread")]
async fn complete_inventory_spares_only_a_stopped_sandbox_with_a_durable_pinned_disk() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;

    struct Case {
        /// What the guard's terms see, and why the outcome follows.
        reason: &'static str,
        lifecycle: SandboxLifecycle,
        pin: ArtifactPin,
        preserved: bool,
    }

    let cases = [
        Case {
            reason: "stopped, disk pinned, exact artifact durable in S3",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskDurable,
            preserved: true,
        },
        Case {
            reason: "durable, but the snapshot predates the row's placement clock",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskDurableBackdated,
            preserved: true,
        },
        Case {
            reason: "durable under a full-kind pin: the exemption follows the pin's kind",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopFullDurable,
            preserved: true,
        },
        Case {
            reason: "no marker at all, but the sandbox owns a durable artifact",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::NoMarkerForeignArtifactDurable,
            preserved: false,
        },
        Case {
            reason: "pinned and ready, but the artifact's storage location was detached",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskUnlocated,
            preserved: false,
        },
        Case {
            reason: "another artifact of the same sandbox is durable, but not the pinned one",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskForeignArtifactDurable,
            preserved: false,
        },
        Case {
            reason: "the pinned artifact id is durable, but under a different kind",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskKindMismatchDurable,
            preserved: false,
        },
        Case {
            reason: "the pinned identity is durable, but on another sandbox's snapshot",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskPinnedIdOnAnotherSandbox,
            preserved: false,
        },
        Case {
            reason: "pinned, but the artifact was never registered in the catalog",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskUnregistered,
            preserved: false,
        },
        Case {
            reason: "registered and located, but the upload has not terminalized",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::StopDiskCreating,
            preserved: false,
        },
        Case {
            reason: "genuinely lost: a stopped sandbox with no artifact anywhere",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::None,
            preserved: false,
        },
        Case {
            reason: "stopped, but the durable artifact is a prior suspend's, not this disk",
            lifecycle: SandboxLifecycle::Stopped,
            pin: ArtifactPin::SuspendFullDurable,
            preserved: false,
        },
        Case {
            reason: "woken past the release: a started row carrying a stale stop pin",
            lifecycle: SandboxLifecycle::Started,
            pin: ArtifactPin::StopDiskDurable,
            preserved: false,
        },
    ];

    // Spared rows keep the whole `SET` list skipped, not just the lifecycle:
    // the row stays placed on the node it was released from. Releasing that
    // node is the census discount's job, not this arm's — and that discount
    // is `ResidencyEvidence::LifecycleOnly` by default, so an environment that
    // has not enabled it holds the node at the terminator's gate.
    let expected = |case: &Case| {
        if case.preserved {
            PrunedSandboxRow::placed(case.lifecycle.as_str(), node_id)
        } else {
            PrunedSandboxRow::tombstoned()
        }
    };

    let mut seeded = Vec::new();
    for case in &cases {
        let sandbox_id = SandboxId::new();
        insert_pooled_sandbox(&db.pool, sandbox_id, node_id, SubstrateKind::Space).await?;
        let before_placement = case.pin.backdates_snapshot_before_placement();
        if before_placement {
            seed_artifact_pin(&db.pool, sandbox_id, case.pin).await?;
        }
        stamp_placed_lifecycle(&db.pool, sandbox_id, node_id, case.lifecycle).await?;
        observe_sandbox_on_node(&db.pool, sandbox_id, node_id).await?;
        if !before_placement {
            seed_artifact_pin(&db.pool, sandbox_id, case.pin).await?;
        }
        seeded.push((case, sandbox_id));
    }

    prune_empty_census(Db::from(db.pool.clone()).begin().await?, node_id).await?;

    for &(case, sandbox_id) in &seeded {
        assert_eq!(
            pruned_sandbox_row(&db.pool, sandbox_id).await?,
            expected(case),
            "{}",
            case.reason
        );
        // Every case loses its observation, spared or not. For a spared row
        // this shows the observation prune still runs for it, and that is what
        // a census-aware drain reads to discount the row: a guard that held
        // `sandbox_observed_states` too would keep the node held. For the
        // reaped rows it shows the two halves stay independent.
        assert!(
            !sandbox_is_observed(&db.pool, sandbox_id).await?,
            "{}",
            case.reason
        );
    }

    // The node keeps publishing full censuses that omit every one of these
    // rows, and from here on none of them has an observation left to prune.
    // A released row has to survive that steady state, not just the first
    // census after its release: if the arm ever came to read "absent and
    // unobserved" as lost, every exemption above would be revoked one tick
    // later.
    prune_empty_census(Db::from(db.pool.clone()).begin().await?, node_id).await?;
    for &(case, sandbox_id) in &seeded {
        assert_eq!(
            pruned_sandbox_row(&db.pool, sandbox_id).await?,
            expected(case),
            "second census: {}",
            case.reason
        );
    }
    Ok(())
}

/// Bounds both the wait for the prune to block and its completion.
const RACE_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

/// The concurrent writer that commits while the census prune waits on a row.
#[derive(Clone, Copy, Debug)]
enum CensusRace {
    /// The row was released from its node: the stop pin naming its
    /// already-durable disk is committed.
    Release,
    /// The release commits its catalog rows and its pin together, in the
    /// transaction the prune waits on: the violation of the second producer
    /// obligation the predicate's doc warns about. Its tombstone expectation
    /// records that hazard, not a desired outcome.
    ReleaseWithCatalog,
    /// An unrelated write: the row is still an unpinned stopped sandbox.
    Touch,
}

/// A census omitting a stopped row reaches it while another writer holds it.
/// The `marked_deleted` arm decides on what that writer commits: a row whose
/// stop pin was committed over catalog rows committed before the census is
/// spared, while a row whose catalog rows were committed with the pin, after
/// the census's snapshot, is tombstoned like a row that is still unpinned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_inventory_decides_on_the_row_committed_while_it_waits() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    let cases = [
        (
            CensusRace::Release,
            PrunedSandboxRow::placed(SandboxLifecycle::Stopped.as_str(), node_id),
        ),
        (
            CensusRace::ReleaseWithCatalog,
            PrunedSandboxRow::tombstoned(),
        ),
        (CensusRace::Touch, PrunedSandboxRow::tombstoned()),
    ];
    let mut mismatches = Vec::new();
    for (race, expected) in cases {
        let sandbox_id = SandboxId::new();
        insert_placed_sandbox(
            pool,
            sandbox_id,
            node_id,
            SandboxLifecycle::Stopped,
            SubstrateKind::Space,
        )
        .await?;
        // The catalog a release commits before its pin, under an artifact
        // id nothing pins yet.
        let committed_catalog = if matches!(race, CensusRace::ReleaseWithCatalog) {
            None
        } else {
            Some(insert_ready_stop_disk(&mut *pool.acquire().await?, sandbox_id).await?)
        };

        let mut holder = pool.begin().await?;
        let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *holder)
            .await?;
        let artifact = match committed_catalog {
            Some(artifact) => artifact,
            None => insert_ready_stop_disk(&mut holder, sandbox_id).await?,
        };
        match race {
            CensusRace::Release | CensusRace::ReleaseWithCatalog => {
                set_current_local_artifact(
                    &mut *holder,
                    sandbox_id,
                    Some((artifact, ArtifactKind::Disk)),
                    ArtifactOrigin::Stop,
                )
                .await?;
            }
            CensusRace::Touch => {
                if !update_desired_state(
                    &mut *holder,
                    sandbox_id,
                    SandboxDesiredStatePatch::default(),
                )
                .await?
                {
                    return Err(format!("{race:?}: the sandbox has no row").into());
                }
            }
        }

        let mut prune_tx = Db::from(pool.clone()).begin().await?;
        let waiter_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one((&mut prune_tx).into_sqlx())
            .await?;
        let prune = tokio::spawn(async move {
            prune_empty_census(prune_tx, node_id).await?;
            TestResult::Ok(())
        });
        tokio::time::timeout(RACE_BUDGET, async {
            loop {
                let blocked: bool = sqlx::query_scalar("SELECT $1 = ANY(pg_blocking_pids($2))")
                    .bind(holder_pid)
                    .bind(waiter_pid)
                    .fetch_one(pool)
                    .await?;
                if blocked {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            TestResult::Ok(())
        })
        .await
        .map_err(|_| format!("{race:?}: the prune never waited on the holder"))??;
        holder.commit().await?;
        tokio::time::timeout(RACE_BUDGET, prune)
            .await
            .map_err(|_| format!("{race:?}: the prune did not finish"))???;

        let actual = pruned_sandbox_row(pool, sandbox_id).await?;
        if actual != expected {
            mismatches.push(format!("{race:?}: {actual:?}, expected {expected:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}
