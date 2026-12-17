use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeDrainMode, NodeRole};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{SandboxCreate, insert_pooled};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sandbox_residency::ResidencyEvidence;
use sqlx::PgPool;
use uuid::Uuid;

use super::AdminNodeStore;
use pplx_space_sandbox_store::admin_occupancy::{pinned_local_only_sandboxes, terminate_occupancy};

use pplx_space_test_env::TestResult;

// Seeds shared with the sibling occupancy test modules: each reaches its
// state through the writes production makes, in the order it makes them.

/// Adopt `id` from a warm pool onto `node`, as a pooled create does: `paused`
/// and `on_node`, with `node` as both its active and target node and its
/// placement stamped now.
pub(super) async fn adopt_pooled(pool: &PgPool, id: SandboxId, node: NodeId) -> TestResult {
    let env = BTreeMap::new();
    let metadata = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let mut tx = pool.begin().await?;
    insert_pooled(
        &mut *tx,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Finish `id`'s suspend after its pod went missing, keeping its current
/// local artifact marker: `suspended` and unplaced, its target node kept.
pub(super) async fn finish_suspend_off_node(pool: &PgPool, id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::suspend::finalize_missing_pod_from_current_snapshot(
        &mut *tx, id, false,
    )
    .await?;
    tx.commit().await?;
    let row = pplx_space_sandbox_store::get(pool, id)
        .await?
        .ok_or("the suspended sandbox's row is gone")?;
    if (row.lifecycle.as_str(), row.placement.as_str()) != ("suspended", "unplaced") {
        return Err(format!(
            "{id} is {} and {}, not suspended",
            row.lifecycle, row.placement
        )
        .into());
    }
    Ok(())
}

/// A pod for `id` placed on `node`, as a restore's pod placement records it:
/// `on_node` there, with its placement stamped now.
pub(super) async fn place_pod(pool: &PgPool, id: SandboxId, node: NodeId) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx, id, node).await?;
    tx.commit().await?;
    let row = pplx_space_sandbox_store::get(pool, id)
        .await?
        .ok_or("the placed sandbox's row is gone")?;
    if (
        row.placement.as_str(),
        row.active_node_id,
        row.target_node_id,
    ) != ("on_node", Some(node), Some(node))
    {
        return Err(format!("{id}'s pod placement on {node} wasn't recorded").into());
    }
    Ok(())
}

/// A sandbox suspended off its node: adopted onto `target_node_id`, then
/// suspended there, so only `target_node_id` names the node. Its placement
/// is stamped when it was adopted.
pub(super) async fn suspend_off_node(
    pool: &PgPool,
    id: SandboxId,
    target_node_id: NodeId,
) -> TestResult {
    adopt_pooled(pool, id, target_node_id).await?;
    finish_suspend_off_node(pool, id).await
}

/// Put registered node `node` in a forced (legacy) drain, which evacuates its
/// residents.
pub(super) async fn force_drain(pool: &PgPool, node: NodeId) -> TestResult {
    let drained = update_drain_columns(
        pool,
        node,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(NodeDrainMode::Forced),
        },
    )
    .await?;
    if !drained {
        return Err(format!("node {node} wasn't put in a forced drain").into());
    }
    Ok(())
}

/// A sandbox adopted onto `node` in `lifecycle` (`paused`, or `started`
/// once its wake completes), then suspended off `node` by its forced drain's
/// evacuation, which marks the row with that lifecycle to restore. `node`
/// must be registered and force-draining ([`force_drain`]).
pub(super) async fn evacuate_off_node(
    pool: &PgPool,
    id: SandboxId,
    node: NodeId,
    lifecycle: SandboxLifecycle,
) -> TestResult {
    adopt_pooled(pool, id, node).await?;
    if lifecycle == SandboxLifecycle::Started
        && !pplx_space_sandbox_store::action_stamp::stamp_pooled_post_wake(pool, id, Some(node))
            .await?
    {
        return Err(format!("the wake stamp was refused for {id}").into());
    }
    let claimed =
        pplx_space_sandbox_store::drain::claim_evacuation_suspend(pool, id, node, lifecycle)
            .await?;
    if !claimed {
        return Err(format!("the evacuation didn't claim {id}").into());
    }
    finish_suspend_off_node(pool, id).await
}

/// Claim a user restore of suspended `id`: `restoring` under a restore
/// lease, still unplaced.
pub(super) async fn claim_user_restore(pool: &PgPool, id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        pool,
        id,
        300,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?
    .ok_or_else(|| format!("the user restore didn't claim {id}"))?;
    Ok(())
}

/// Claim the evacuation restore of evacuated `id`: `restoring`, its marker
/// kept.
pub(super) async fn claim_evacuation_restore(pool: &PgPool, id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(pool, id, 300, 60, None)
        .await?
        .ok_or_else(|| format!("the evacuation restore didn't claim {id}"))?;
    Ok(())
}

/// A full snapshot of `sandbox` uploaded from `source_node` in `state`, with
/// its storage location, registered as a node registers its backup attempt
/// and stamped now.
pub(super) async fn insert_snapshot(
    pool: &PgPool,
    sandbox: Uuid,
    source_node: NodeId,
    state: SnapshotState,
    artifact: Option<SnapshotArtifact>,
) -> TestResult {
    let id = Uuid::now_v7();
    let mut snapshot = NewSnapshot::new(
        SnapshotId::from_uuid(id),
        SandboxId::from_uuid(sandbox),
        SnapshotKind::Full,
        state,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(&format!("s3://test-bucket/{id}?region=us-east-1"))?,
    )
    .with_source_node_id(Some(source_node));
    if let Some(artifact) = artifact {
        snapshot = snapshot.with_artifact(artifact);
    }
    crate::test_support::insert_snapshot(pool, &snapshot).await?;
    Ok(())
}

/// A full snapshot of `sandbox` still uploading (`creating`) from
/// `source_node`, stamped now.
pub(super) async fn insert_inflight_upload(
    pool: &PgPool,
    sandbox: Uuid,
    source_node: NodeId,
) -> TestResult {
    insert_snapshot(pool, sandbox, source_node, SnapshotState::Creating, None).await
}

/// A suspended sandbox off `target_node_id`; see [`suspend_off_node`].
async fn insert_sandbox(pool: &PgPool, id: SandboxId, target_node_id: NodeId) -> TestResult {
    suspend_off_node(pool, id, target_node_id).await
}

/// Register Kubernetes worker `node_id` as the node controller does: its
/// `nodes` row in `state` and its `node_k8s` row, named after the node.
pub(super) async fn register_k8s_worker(
    pool: &PgPool,
    node_id: NodeId,
    address: &str,
    state: &str,
) -> TestResult {
    let mut conn = pool.acquire().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *conn,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &format!("node-{node_id}"),
            uid: &format!("uid-{node_id}"),
            role: NodeRole::Worker,
            address: Some(address),
            state,
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err(format!("{node_id} wasn't registered").into());
    }
    Ok(())
}

/// [`evacuate_off_node`] off a node it registers and force-drains first.
async fn insert_evacuated_sandbox(pool: &PgPool, id: SandboxId, node: NodeId) -> TestResult {
    register_k8s_worker(pool, node, "10.0.0.13", "ready").await?;
    force_drain(pool, node).await?;
    evacuate_off_node(pool, id, node, SandboxLifecycle::Started).await
}

/// A `ready` full snapshot of `sandbox` uploaded from `source_node`, with its
/// storage location: durable.
async fn insert_ready_snapshot(pool: &PgPool, sandbox: Uuid, source_node: NodeId) -> TestResult {
    insert_snapshot(pool, sandbox, source_node, SnapshotState::Ready, None).await
}

async fn in_tx_local_snapshots(pool: &PgPool, node: NodeId) -> TestResult<i64> {
    let mut tx = pool.begin().await?;
    let occ = terminate_occupancy(&mut *tx, node, ResidencyEvidence::LifecycleOnly).await?;
    tx.commit().await?;
    Ok(occ.drain_blockers)
}

/// `target_node_id` drifted to another node, but the suspend upload is
/// still in flight from the source node. The strand risk must be reported
/// so `:terminate` is refused — and crucially the single-node `:terminate`
/// guard and the multi-node admin listing must **agree** per node, so an
/// operator never sees `0` in the listing for a node the guard then 409s.
#[tokio::test(flavor = "current_thread")]
async fn inflight_upload_strand_risk_is_consistent_across_guard_and_listing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let source = NodeId::new();
    let target = NodeId::new();
    let sandbox = Uuid::now_v7();
    // Suspended, target drifted to `target`, upload still in flight from
    // `source` (`source != target`).
    insert_sandbox(pool, SandboxId::from_uuid(sandbox), target).await?;
    insert_inflight_upload(pool, sandbox, source).await?;

    // In-tx `:terminate` guard: source blocked (in-flight disjunct),
    // target blocked (suspended+target disjunct — pre-existing behavior).
    assert_eq!(
        in_tx_local_snapshots(pool, source).await?,
        1,
        "guard(source)"
    );
    assert_eq!(
        in_tx_local_snapshots(pool, target).await?,
        1,
        "guard(target)"
    );

    // Admin listing must report the same per-node counts (no drift).
    let store = AdminNodeStore::new(pool.clone());
    let listing = store
        .occupancy_for_nodes(&[source, target], None, ResidencyEvidence::default())
        .await?;
    assert_eq!(
        listing.get(&source).map(|o| o.occupancy.local_snapshots),
        Some(1),
        "listing(source) must match guard(source)"
    );
    assert_eq!(
        listing.get(&target).map(|o| o.occupancy.local_snapshots),
        Some(1),
        "listing(target) must match guard(target)"
    );
    Ok(())
}

/// A **stale** prior-cycle `creating` remnant (timestamp before the
/// sandbox's last placement) must NOT count as strand risk — the source no
/// longer blocks on it (freshness-gated out in guard and listing alike),
/// while the target still blocks via the suspended-not-durable path.
/// The `creating` row predates a pod placement that came after it, so it is
/// stale.
#[tokio::test(flavor = "current_thread")]
async fn stale_inflight_remnant_is_not_strand_risk_across_guard_and_listing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let source = NodeId::new();
    let target = NodeId::new();
    let sandbox = Uuid::now_v7();
    let id = SandboxId::from_uuid(sandbox);
    insert_sandbox(pool, id, target).await?;
    // A `creating` upload from `source`, then a restore's pod placed on
    // `target` and suspended again: the upload is older than the placement.
    insert_inflight_upload(pool, sandbox, source).await?;
    place_pod(pool, id, target).await?;
    finish_suspend_off_node(pool, id).await?;

    // Source no longer blocks (stale remnant freshness-gated out)...
    assert_eq!(
        in_tx_local_snapshots(pool, source).await?,
        0,
        "guard(source)"
    );
    // ...target still blocks via the suspended-not-durable path.
    assert_eq!(
        in_tx_local_snapshots(pool, target).await?,
        1,
        "guard(target)"
    );

    let store = AdminNodeStore::new(pool.clone());
    let listing = store
        .occupancy_for_nodes(&[source, target], None, ResidencyEvidence::default())
        .await?;
    assert_eq!(
        listing
            .get(&source)
            .map(|o| o.occupancy.local_snapshots)
            .unwrap_or(0),
        0,
        "listing(source) must match guard(source) — stale remnant ignored"
    );
    assert_eq!(
        listing.get(&target).map(|o| o.occupancy.local_snapshots),
        Some(1),
        "listing(target) must match guard(target)"
    );
    Ok(())
}

/// A sandbox already portable via a fresh `ready` snapshot must NOT count
/// as strand risk in either the guard or the listing, even if an earlier
/// `creating` row from the same node lingers.
#[tokio::test(flavor = "current_thread")]
async fn portable_sandbox_is_not_strand_risk_despite_leftover_creating() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let sandbox = Uuid::now_v7();
    insert_sandbox(pool, SandboxId::from_uuid(sandbox), node).await?;
    // Lingering `creating` row + a finalized fresh `ready` snapshot (with
    // its storage-location row) from the same node → portable.
    insert_inflight_upload(pool, sandbox, node).await?;
    insert_ready_snapshot(pool, sandbox, node).await?;

    assert_eq!(
        in_tx_local_snapshots(pool, node).await?,
        0,
        "guard: portable sandbox must not be strand risk"
    );
    let store = AdminNodeStore::new(pool.clone());
    let listing = store
        .occupancy_for_nodes(&[node], None, ResidencyEvidence::default())
        .await?;
    assert_eq!(
        listing
            .get(&node)
            .map(|o| o.occupancy.local_snapshots)
            .unwrap_or(0),
        0,
        "listing: portable sandbox must not be strand risk"
    );
    Ok(())
}

/// The `:force-upload-local-snapshots` enumeration must skip sandboxes
/// whose durable upload is already in flight (force-reuploading them is
/// redundant and racy — a resulting newer `failed` snapshot could strand an
/// evacuation restore via `latest_full_snapshot_ready`), mirroring the
/// node-drain reupload queue. A genuinely local-only suspended sandbox is
/// still enumerated.
#[tokio::test(flavor = "current_thread")]
async fn force_upload_enumeration_excludes_inflight_uploads() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();

    // Genuinely local-only: suspended, no snapshot at all → needs upload.
    let needs_upload = SandboxId::new();
    insert_sandbox(pool, needs_upload, node).await?;

    // Upload already in flight (creating) from this node → must be skipped.
    let inflight = Uuid::now_v7();
    insert_sandbox(pool, SandboxId::from_uuid(inflight), node).await?;
    insert_inflight_upload(pool, inflight, node).await?;

    let listed = pinned_local_only_sandboxes(pool, node).await?;
    assert_eq!(
        listed,
        vec![needs_upload],
        "only the genuinely local-only sandbox is enumerated; the in-flight upload is skipped"
    );
    Ok(())
}

/// The admin `:terminate` strand-risk guard + listing are marker-aware,
/// matching the node-drain source-release guards. For an evacuation-marked
/// sandbox the question is "is the **newest** full snapshot ready?", not
/// placement-freshness:
///
/// * A marked sandbox whose newest snapshot is `ready` but is NOT
///   placement-fresh (a failed restore bumped `placement_changed_at`) is
///   durably restorable → **not** strand risk. The old freshness gate would
///   over-count it and wrongly 409 a legitimate `:terminate`.
/// * A marked sandbox whose current upload is still `creating` is **not**
///   yet restorable → strand risk (terminating kills the only copy).
///
/// Guard and listing must agree per node in both cases.
#[tokio::test(flavor = "current_thread")]
async fn evacuation_marked_strand_risk_tracks_newest_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let store = AdminNodeStore::new(pool.clone());

    // Node A: marked sandbox, newest snapshot ready but placement bumped
    // past it (not placement-fresh) → durably restorable → NOT strand risk.
    let node_durable = NodeId::new();
    let durable_sb = Uuid::now_v7();
    insert_evacuated_sandbox(pool, SandboxId::from_uuid(durable_sb), node_durable).await?;
    insert_ready_snapshot(pool, durable_sb, node_durable).await?;
    // A restore's pod placement bumps placement past the snapshot before the
    // restore fails back to suspended, so the freshness gate would (wrongly)
    // treat it as stale; the newest-snapshot gate still sees it ready.
    place_pod(pool, SandboxId::from_uuid(durable_sb), node_durable).await?;
    finish_suspend_off_node(pool, SandboxId::from_uuid(durable_sb)).await?;
    assert_eq!(
        in_tx_local_snapshots(pool, node_durable).await?,
        0,
        "guard: marked durable-but-not-fresh sandbox must not be strand risk"
    );

    // Node B: marked sandbox, current upload still creating → strand risk.
    let node_uploading = NodeId::new();
    let uploading_sb = Uuid::now_v7();
    insert_evacuated_sandbox(pool, SandboxId::from_uuid(uploading_sb), node_uploading).await?;
    insert_inflight_upload(pool, uploading_sb, node_uploading).await?;
    assert_eq!(
        in_tx_local_snapshots(pool, node_uploading).await?,
        1,
        "guard: marked sandbox mid-upload must be strand risk"
    );

    // Guard and listing agree per node.
    let listing = store
        .occupancy_for_nodes(
            &[node_durable, node_uploading],
            None,
            ResidencyEvidence::default(),
        )
        .await?;
    assert_eq!(
        listing
            .get(&node_durable)
            .map(|o| o.occupancy.local_snapshots)
            .unwrap_or(0),
        0,
        "listing(durable) must match guard"
    );
    assert_eq!(
        listing
            .get(&node_uploading)
            .map(|o| o.occupancy.local_snapshots)
            .unwrap_or(0),
        1,
        "listing(uploading) must match guard"
    );
    Ok(())
}

/// The **non-drift** case: the suspend upload is in flight from the same node
/// the sandbox is still targeted at (`source_node_id == target_node_id`). Two
/// of the occupancy statement's UNION branches describe this one sandbox on
/// this one node. Deduplication must preserve a single strand-risk count.
///
/// Left undeduplicated it reads 2, and `local_snapshots` stops being a count of
/// sandboxes: an operator reading "2 pinned snapshots" on a node holding one
/// would over-estimate the strand risk of draining it, and the figure would no
/// longer agree with the in-transaction `:terminate` guard that actually
/// refuses the termination.
///
/// The drifted case (`source != target`, both nodes counting 1) is covered by
/// `inflight_upload_strand_risk_is_consistent_across_guard_and_listing`; this
/// is the collapsing case, which that test cannot reach.
#[tokio::test(flavor = "current_thread")]
async fn inflight_upload_from_the_target_node_counts_once_not_twice() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let sandbox = Uuid::now_v7();

    // Suspended and targeted at `node`, with the upload in flight from that
    // same node — the two branches now collide on one (node, sandbox) pair.
    insert_sandbox(pool, SandboxId::from_uuid(sandbox), node).await?;
    insert_inflight_upload(pool, sandbox, node).await?;

    let store = AdminNodeStore::new(pool.clone());
    let listing = store
        .occupancy_for_nodes(&[node], None, ResidencyEvidence::default())
        .await?;
    assert_eq!(
        listing.get(&node).map(|o| o.occupancy.local_snapshots),
        Some(1),
        "one sandbox on one node must count once, however many branches \
         describe it"
    );

    // And the in-transaction guard has to agree, or the listing tells an
    // operator one thing and the `:terminate` refusal another.
    assert_eq!(
        in_tx_local_snapshots(pool, node).await?,
        1,
        "guard must match the listing"
    );

    // The enumeration operators read to decide what to do about it excludes
    // in-flight uploads, so the sandbox is counted but not offered for a
    // force-upload — those are different questions about the same row.
    let pinned = pinned_local_only_sandboxes(pool, node).await?;
    assert!(
        !pinned.contains(&SandboxId::from_uuid(sandbox)),
        "an upload already in flight is not a force-upload candidate"
    );
    Ok(())
}

/// Exact artifact identity keeps an upload relevant even after placement has
/// advanced. The legacy upload branch's freshness filter must not hide the
/// target's only copy by excluding it from the suspended branch as well.
#[tokio::test(flavor = "current_thread")]
async fn exact_inflight_artifact_older_than_placement_still_counts_on_target() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let sandbox = Uuid::now_v7();
    let artifact = LocalArtifactId::from_uuid(Uuid::now_v7());
    let id = SandboxId::from_uuid(sandbox);
    insert_sandbox(pool, id, node).await?;
    // The suspend's upload of `artifact` starts, a restore's pod placement
    // advances placement past it, and the next suspend commits the same
    // artifact as the row's current one.
    insert_snapshot(
        pool,
        sandbox,
        node,
        SnapshotState::Creating,
        Some(SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    place_pod(pool, id, node).await?;
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::suspend::finalize_with_committed_artifact(
        &mut *tx,
        id,
        artifact,
        ArtifactKind::Full,
    )
    .await?;
    tx.commit().await?;

    let store = AdminNodeStore::new(pool.clone());
    for ranking in [None, Some(std::time::Duration::from_secs(3600))] {
        let listing = store
            .occupancy_for_nodes(&[node], ranking, ResidencyEvidence::default())
            .await?;
        assert_eq!(listing[&node].occupancy.local_snapshots, 1);
        assert_eq!(listing[&node].occupancy.active, 0);
    }
    assert_eq!(in_tx_local_snapshots(pool, node).await?, 1);
    Ok(())
}
