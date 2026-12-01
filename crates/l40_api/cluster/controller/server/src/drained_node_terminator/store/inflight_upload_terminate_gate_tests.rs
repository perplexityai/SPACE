use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase, NodeRole};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{
    ArtifactKind, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    DEAD_UPLOAD_SETTLE, DrainedNodeTerminatorSink, NodeDbStore, OrphanDeleteOutcome,
    OrphanDeleteRefusal, PHASE_DRAINED, ResidencyEvidence,
};
use crate::drained_node_terminator::PHASE_TERMINATING;
use pplx_space_node_registration_store::direct::admin_node;
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_registration_store::{K8sNodeRegistration, drained_node, register_k8s_node};
use pplx_space_sandbox_store::create::{
    SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
};
use pplx_space_sandbox_store::debug_reads::{executions, record};
use pplx_space_sandbox_store::drain::claim_evacuation_suspend;
use pplx_space_sandbox_store::drain_gate_blockers;
use pplx_space_sandbox_store::ingest::{
    SuspendedFinalizationCandidate, finalize_suspended, mark_published_failed,
};
use pplx_space_sandbox_store::k8s_executions::claim::{insert_creating_claim, mint_generation};
use pplx_space_sandbox_store::lost::{
    lock_unrecoverable_candidates, mark_unrecoverable_sandboxes_lost,
};
use pplx_space_sandbox_store::node_local_backup_pending;
use pplx_space_sandbox_store::restore_lease::{
    claim_evacuation_restore, claim_user_restore, lock_restore_claim,
    revert_restore_claim_lifecycle,
};
use pplx_space_sandbox_store::wake::record_pod_node_placement;
use pplx_space_snapshot_store::listing::{StoredSnapshot, stored_for_sandbox};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_snapshot_store::{NewSnapshot, SnapshotRecord};

use pplx_space_test_env::TestResult;

/// The `node_k8s.k8s_node_uid` `insert_drained_node` registers for a node —
/// the identity the KubeNodeGone reap's `$2` guard checks against.
fn node_uid(node_id: NodeId) -> String {
    format!("uid-{node_id}")
}

async fn insert_drained_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    insert_node_in_phase(pool, node_id, "10.0.0.5", PHASE_DRAINED).await
}

/// A Kubernetes worker at `address` whose drain started now in `phase`.
async fn insert_node_in_phase(
    pool: &PgPool,
    node_id: NodeId,
    address: &str,
    phase: &'static str,
) -> TestResult {
    // The reap's identity guard reads the node_k8s row; register one with
    // a deterministic uid so the delete test can bind a matching (or
    // deliberately mismatched) `$2`.
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: &format!("ip-test-{node_id}"),
            uid: &node_uid(node_id),
            role: NodeRole::Worker,
            address: Some(address),
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some(phase),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the node row is gone".into());
    }
    Ok(())
}

/// The organization every sandbox here belongs to.
fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG_ID)
}

/// A Kubernetes sandbox `started` on `node_id` through the api's create:
/// inserted unplaced, its node recorded, then finalized `started`. The
/// placement is an hour old, older than any snapshot a test registers or
/// backdates, which the snapshot freshness checks compare against.
async fn insert_started_sandbox(pool: &PgPool, node_id: NodeId) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: seed_org(),
            managed_by: "k8s",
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
    record_created_placement(pool, sandbox_id, node_id).await?;
    if !finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err(format!("the create of {sandbox_id} did not finalize").into());
    }
    // Time passes after the placement.
    let aged = sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement_changed_at = NOW() - INTERVAL '1 hour'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err(format!("the sandbox {sandbox_id} row is gone").into());
    }
    Ok(sandbox_id)
}

/// The node's `suspended` report, projected onto `sandbox_id`: the row is
/// left `suspended` and unplaced, its node kept as the target.
async fn project_suspended(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    let finalized = finalize_suspended(
        &mut *tx,
        &[SuspendedFinalizationCandidate {
            sandbox_id,
            clear_marker: false,
            published_artifact: None,
            published_execution_identity: None,
        }],
    )
    .await?;
    if finalized != [(sandbox_id, false)] {
        return Err(format!("the suspend projection finalized {finalized:?}").into());
    }
    tx.commit().await?;
    Ok(())
}

/// A drained node whose forced drain evacuated one resident: a sandbox
/// started on the node, claimed for the evacuation suspend while the node
/// force-drained, and projected `suspended`, so it keeps the
/// `evacuation_restore_target` marker. The node then finished draining.
async fn insert_drained_node_with_evacuated_sandbox(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<SandboxId> {
    let draining = NodeDrainPhase::Draining.as_str();
    insert_node_in_phase(pool, node_id, "10.0.0.5", draining).await?;
    set_drain_columns(pool, node_id, draining, Some(NodeDrainMode::Forced)).await?;
    let sandbox_id = insert_started_sandbox(pool, node_id).await?;
    if !claim_evacuation_suspend(pool, sandbox_id, node_id, SandboxLifecycle::Started).await? {
        return Err(format!("the evacuation claim of {sandbox_id} was refused").into());
    }
    project_suspended(pool, sandbox_id).await?;
    set_drain_columns(pool, node_id, PHASE_DRAINED, None).await?;
    Ok(sandbox_id)
}

/// Write `node_id`'s drain phase and mode (`None` keeps the mode).
async fn set_drain_columns(
    pool: &PgPool,
    node_id: NodeId,
    phase: &'static str,
    drain_mode: Option<NodeDrainMode>,
) -> TestResult {
    if !update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some(phase),
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode,
        },
    )
    .await?
    {
        return Err("the node row is gone".into());
    }
    Ok(())
}

/// The gone-node mark-lost flip of `claimed` on `node`, guarded by
/// `expected_uid`, run on its own connection.
async fn mark_lost(
    pool: &PgPool,
    node: NodeId,
    expected_uid: &str,
    claimed: &[SandboxId],
) -> TestResult<Vec<SandboxId>> {
    let mut conn = pool.acquire().await?;
    Ok(mark_unrecoverable_sandboxes_lost(
        &mut *conn,
        node,
        Some(expected_uid),
        claimed,
        DEAD_UPLOAD_SETTLE,
    )
    .await?)
}

/// `sandbox_id`'s only snapshot; an error unless it has exactly one.
async fn only_snapshot(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<StoredSnapshot> {
    let [snapshot]: [StoredSnapshot; 1] = stored_for_sandbox(pool, sandbox_id)
        .await?
        .try_into()
        .map_err(|rows: Vec<StoredSnapshot>| {
            format!("expected one snapshot, found {}", rows.len())
        })?;
    Ok(snapshot)
}

async fn insert_suspended_sandbox_with_creating_snapshot(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<SandboxId> {
    insert_suspended_with_creating_upload_from(pool, node_id, node_id).await
}

/// `None` means either the row is gone (the recovery delete reaped it) or
/// it exists with a NULL `drain_phase`. The delete tests only
/// ever assert `None` for the reaped-row case, so the two readings don't
/// collide here.
async fn drain_phase(pool: &PgPool, node_id: NodeId) -> TestResult<Option<String>> {
    Ok(
        admin_node::<serde_json::Value, serde_json::Value>(pool, node_id)
            .await?
            .and_then(|node| node.drain_phase),
    )
}

/// An in-flight upload from the node both counts as a local snapshot and
/// blocks the atomic `drained → terminating` flip; once no upload is in
/// flight the flip proceeds.
#[tokio::test(flavor = "current_thread")]
async fn inflight_upload_blocks_terminate_until_finalized() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_sandbox_with_creating_snapshot(pool, node).await?;

    let count: i64 = drain_gate_blockers::count_on_node(pool, node).await?;
    assert_eq!(
        count, 1,
        "in-flight upload must count as a blocking snapshot"
    );

    let flipped =
        u64::from(drained_node::mark_terminating(pool, node, ResidencyEvidence::default()).await?);
    assert_eq!(flipped, 0, "must not terminate while upload is in flight");
    assert_eq!(
        drain_phase(pool, node).await?.as_deref(),
        Some(PHASE_DRAINED)
    );

    // Finalize the upload (creating → ready; its storage location was
    // registered with the attempt), then the flip proceeds.
    let snapshot_id = only_snapshot(pool, sandbox).await?.id;
    finalize_attempt(pool, snapshot_id, SnapshotState::Ready, None, None)
        .await?
        .ok_or("the upload is no longer creating")?;

    let flipped =
        u64::from(drained_node::mark_terminating(pool, node, ResidencyEvidence::default()).await?);
    assert_eq!(
        flipped, 1,
        "terminate proceeds once the snapshot is durable"
    );
    assert_eq!(
        drain_phase(pool, node).await?.as_deref(),
        Some(PHASE_TERMINATING)
    );
    Ok(())
}

/// The restore lease and execution-ownership window the restore claims here
/// bind, in seconds.
const RESTORE_TTL_SECS: i64 = 300;

/// The node drain's restore claim on an evacuated sandbox: `restoring`,
/// still carrying its `evacuation_restore_target` marker.
async fn claim_evacuation_restoring(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    claim_evacuation_restore(pool, sandbox_id, RESTORE_TTL_SECS, RESTORE_TTL_SECS, None)
        .await?
        .ok_or_else(|| format!("the evacuation restore claim of {sandbox_id} lost"))?;
    Ok(())
}

/// A user's restore claim on a suspended sandbox, `restoring` with no marker.
/// Returns the claim's lease token.
async fn claim_user_restoring(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Uuid> {
    let token = Uuid::now_v7();
    claim_user_restore(
        pool,
        sandbox_id,
        RESTORE_TTL_SECS,
        token,
        RESTORE_TTL_SECS,
        None,
    )
    .await?
    .ok_or_else(|| format!("the user restore claim of {sandbox_id} lost"))?;
    Ok(token)
}

/// Put suspended `sandbox_id` back `suspended` the way an abandoned restore's
/// lifecycle-only revert leaves it: the restore claimed an execution, its pod
/// landed on `node_id`, and the revert kept both, so the row is `suspended`
/// yet `on_node` with an active execution, a writer that skips the
/// suspended-execution bookkeeping.
async fn leave_placed_by_reverted_restore(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let token = claim_user_restoring(pool, sandbox_id).await?;
    let mut tx = pool.begin().await?;
    let generation = mint_generation(&mut *tx, sandbox_id).await?;
    insert_creating_claim(
        &mut *tx,
        sandbox_id,
        generation,
        &format!("sbx-test-{sandbox_id}"),
        "space-sandboxes",
    )
    .await?
    .ok_or("the restore's execution claim conflicted")?;
    record_pod_node_placement(&mut *tx, sandbox_id, node_id).await?;
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    if !lock_restore_claim(&mut *tx, sandbox_id, Some(token)).await? {
        return Err(format!("{sandbox_id} is no longer restoring under its claim").into());
    }
    revert_restore_claim_lifecycle(&mut *tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(())
}

/// An **evacuation** restore (`restoring` with the marker set, target still
/// equal to the source) must NOT block `drained → terminating`: it reads
/// from the durable S3 snapshot, so terminating the source loses nothing.
/// A non-evacuation `restoring` row (NULL marker) still blocks. Mirrors
/// `node_drain::store`'s `evacuation_restoring_does_not_recouple_source_drain`
/// so the two guards stay in lockstep.
#[tokio::test(flavor = "current_thread")]
async fn evacuation_restoring_does_not_block_terminate() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    // Node A: only an evacuation restore in flight → must not block.
    let node_a = NodeId::new();
    let evacuated = insert_drained_node_with_evacuated_sandbox(pool, node_a).await?;
    claim_evacuation_restoring(pool, evacuated).await?;
    let count_a: i64 = drain_gate_blockers::count_on_node(pool, node_a).await?;
    assert_eq!(
        count_a, 0,
        "an evacuation restore must not block termination"
    );
    let flipped_a = u64::from(
        drained_node::mark_terminating(pool, node_a, ResidencyEvidence::default()).await?,
    );
    assert_eq!(
        flipped_a, 1,
        "terminate proceeds past an evacuation restore"
    );

    // Node B: a non-evacuation restore (NULL marker) still blocks.
    let node_b = NodeId::new();
    insert_drained_node(pool, node_b).await?;
    let suspended = insert_suspended_without_snapshots(pool, node_b).await?;
    claim_user_restoring(pool, suspended).await?;
    let count_b: i64 = drain_gate_blockers::count_on_node(pool, node_b).await?;
    assert_eq!(
        count_b, 1,
        "a non-evacuation restore still blocks termination"
    );
    let flipped_b = u64::from(
        drained_node::mark_terminating(pool, node_b, ResidencyEvidence::default()).await?,
    );
    assert_eq!(
        flipped_b, 0,
        "must not terminate past a non-evacuation restore"
    );
    Ok(())
}

/// Regression (mirrors `node_drain::store`'s
/// `drain_blocks_marked_sandbox_until_current_upload_ready`): a marked,
/// suspended sandbox whose **current** evacuation upload is still
/// `creating` must keep blocking `drained → terminating` even when an older
/// placement-fresh `ready` snapshot exists — otherwise the node terminates
/// and kills the only in-flight copy, stranding the sandbox (the cohort
/// restore refuses the stale prior snapshot). The shared
/// `snapshot_durable_for_source_release` predicate gates on the newest
/// snapshot being ready for marked rows, so the terminator releases on
/// exactly the condition the restore waits on.
#[tokio::test(flavor = "current_thread")]
async fn terminate_blocks_marked_sandbox_until_current_upload_ready() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let sandbox = insert_drained_node_with_evacuated_sandbox(pool, node).await?;
    // Older, placement-fresh ready snapshot (would look portable to the old
    // freshness gate) + the current upload still creating (newest full).
    // Both register after the placement, the ready one first.
    insert_full_snapshot(pool, sandbox, SnapshotState::Ready, node).await?;
    let current = insert_full_snapshot(pool, sandbox, SnapshotState::Creating, node)
        .await?
        .id();

    let count: i64 = drain_gate_blockers::count_on_node(pool, node).await?;
    assert_eq!(count, 1, "current upload in flight must block terminate");
    let flipped =
        u64::from(drained_node::mark_terminating(pool, node, ResidencyEvidence::default()).await?);
    assert_eq!(
        flipped, 0,
        "must not terminate while the current upload is creating"
    );

    // Finalize the current upload → newest is ready → terminate proceeds.
    finalize_attempt(pool, current, SnapshotState::Ready, None, None)
        .await?
        .ok_or("the upload is no longer creating")?;
    let flipped =
        u64::from(drained_node::mark_terminating(pool, node, ResidencyEvidence::default()).await?);
    assert_eq!(
        flipped, 1,
        "terminate proceeds once the current upload is ready"
    );
    assert_eq!(
        drain_phase(pool, node).await?.as_deref(),
        Some(PHASE_TERMINATING)
    );
    Ok(())
}

/// Insert a `suspended` sandbox pinned to `node_id` via `target_node_id`
/// whose newest full snapshot is `ready` and has an S3 storage location —
/// i.e. durably restorable. Such a sandbox drops out of
/// `snapshot_blocking_predicate`, so it must NOT block termination/reaping.
async fn insert_suspended_with_durable_snapshot(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<SandboxId> {
    let sandbox_id = insert_suspended_without_snapshots(pool, node_id).await?;
    insert_full_snapshot(pool, sandbox_id, SnapshotState::Ready, node_id).await?;
    Ok(sandbox_id)
}

/// Register a full snapshot of `sandbox_id` in `state`, uploaded from
/// `source_node_id`, with its S3 storage location, as a backup attempt
/// registers one. Its `timestamp` is the registration's.
async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: SnapshotState,
    source_node_id: NodeId,
) -> TestResult<SnapshotRecord> {
    let snapshot = new_full_snapshot(sandbox_id, state, source_node_id)?;
    let mut tx = pool.begin().await?;
    let (inserted, _) = pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    Ok(inserted)
}

fn new_full_snapshot(
    sandbox_id: SandboxId,
    state: SnapshotState,
    source_node_id: NodeId,
) -> TestResult<NewSnapshot> {
    let snapshot_id = SnapshotId::new();
    Ok(NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        state,
        seed_org(),
        ExactStorageUri::parse(&format!("s3://test-bucket/{snapshot_id}?region=us-east-1"))?,
    )
    .with_source_node_id(Some(source_node_id)))
}

/// The KubeNodeGone recovery delete reaps a clean `drained` row, refuses
/// while a genuinely-resident active sandbox or a local-only suspended
/// snapshot still pins the node, lets a durably-portable suspended sandbox
/// through (the regression codex flagged — same source-release rule as the
/// normal drain path), refuses when the row is not in `drained`, and
/// refuses when the observed kube uid no longer matches (a same-name kube
/// Node replacement landed after the EC2 cross-check).
#[tokio::test(flavor = "current_thread")]
async fn delete_drained_orphan_guards() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    // Clean drained row, no sandbox references, matching uid → deleted.
    let clean = NodeId::new();
    insert_drained_node(pool, clean).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            clean,
            Some(node_uid(clean)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(deleted, 1, "a clean drained orphan must be reaped");
    assert_eq!(drain_phase(pool, clean).await?, None, "row must be gone");

    // Drained row with a genuinely-resident active sandbox (active_node_id,
    // non-suspended) → refused by the resident guard.
    let pinned = NodeId::new();
    insert_drained_node(pool, pinned).await?;
    insert_started_sandbox(pool, pinned).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            pinned,
            Some(node_uid(pinned)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(
        deleted, 0,
        "must not reap a node a resident active sandbox still references"
    );
    assert_eq!(
        drain_phase(pool, pinned).await?.as_deref(),
        Some(PHASE_DRAINED)
    );

    // Drained row with a local-only suspended sandbox (in-flight `creating`
    // snapshot pinned via target_node_id) → refused by the snapshot guard.
    let local_only = NodeId::new();
    insert_drained_node(pool, local_only).await?;
    insert_suspended_sandbox_with_creating_snapshot(pool, local_only).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            local_only,
            Some(node_uid(local_only)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(
        deleted, 0,
        "must not reap a node whose suspended snapshot is still local-only"
    );
    assert_eq!(
        drain_phase(pool, local_only).await?.as_deref(),
        Some(PHASE_DRAINED)
    );

    // Drained row with a durably-portable suspended sandbox (ready + S3
    // snapshot, target_node_id pin lingers) → reaped. This is the codex
    // regression: the prior guard parked such rows forever.
    let durable = NodeId::new();
    insert_drained_node(pool, durable).await?;
    insert_suspended_with_durable_snapshot(pool, durable).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            durable,
            Some(node_uid(durable)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(
        deleted, 1,
        "a durably-portable suspended sandbox must not block the reap"
    );
    assert_eq!(drain_phase(pool, durable).await?, None, "row must be gone");

    // A terminal (failed) sandbox still pinned via active_node_id does NOT
    // block the reap: the node reported it failed, which keeps its node.
    let terminal_ref = NodeId::new();
    insert_drained_node(pool, terminal_ref).await?;
    let terminal = insert_started_sandbox(pool, terminal_ref).await?;
    let failed = mark_published_failed(
        pool,
        terminal_ref,
        serde_json::json!([{ "sandbox_id": terminal, "published_lifecycle": "failed" }]),
    )
    .await?;
    if failed != [(terminal, "started".to_owned())] {
        return Err(format!("the failure projection moved {failed:?}, not {terminal}").into());
    }
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            terminal_ref,
            Some(node_uid(terminal_ref)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(
        deleted, 1,
        "a terminal sandbox reference must not block the reap"
    );

    // Identity guard: a same-name kube Node replacement bumped
    // node_k8s.k8s_node_uid since the EC2 cross-check observed it → the
    // reap must refuse (the row now belongs to the fresh node).
    let replaced = NodeId::new();
    insert_drained_node(pool, replaced).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            replaced,
            Some("stale-observed-uid".to_string()).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(
        deleted, 0,
        "must not reap when the observed kube uid no longer matches node_k8s"
    );
    assert_eq!(
        drain_phase(pool, replaced).await?.as_deref(),
        Some(PHASE_DRAINED)
    );

    // A row not in `drained` (e.g. already terminating) → refused by the
    // drain_phase guard (node_k8s present + matching uid, so the refusal is
    // unambiguously the phase, not the identity guard).
    let terminating = NodeId::new();
    insert_node_in_phase(pool, terminating, "10.0.0.6", PHASE_TERMINATING).await?;
    let deleted = u64::from(
        drained_node::delete_if_orphan(
            pool,
            terminating,
            Some(node_uid(terminating)).as_deref(),
            ResidencyEvidence::default(),
        )
        .await?,
    );
    assert_eq!(deleted, 0, "only `drained` rows are eligible for this reap");
    assert_eq!(
        drain_phase(pool, terminating).await?.as_deref(),
        Some(PHASE_TERMINATING)
    );

    Ok(())
}

/// Insert a `suspended` sandbox pinned to `node_id` via `target_node_id`
/// with **zero** snapshot rows ever — the legacy shape that motivated the
/// gone-node mark-lost give-up: its only copy was the local artifact on
/// the node, so it can never become portable. Started on the node, then the
/// node's `suspended` report projected, with no backup ever registered.
async fn insert_suspended_without_snapshots(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<SandboxId> {
    let sandbox_id = insert_started_sandbox(pool, node_id).await?;
    project_suspended(pool, sandbox_id).await?;
    Ok(sandbox_id)
}

/// Insert a `suspended` sandbox pinned to `target_node_id` whose suspend
/// upload is still `creating` from `source_node_id` (which may differ
/// from the pin — the in-flight-from-*which*-node distinction the
/// mark-lost veto keys on).
async fn insert_suspended_with_creating_upload_from(
    pool: &PgPool,
    target_node_id: NodeId,
    source_node_id: NodeId,
) -> TestResult<SandboxId> {
    let sandbox_id = insert_suspended_without_snapshots(pool, target_node_id).await?;
    insert_full_snapshot(pool, sandbox_id, SnapshotState::Creating, source_node_id).await?;
    Ok(sandbox_id)
}

/// Backdate a sandbox's snapshot heartbeats past [`DEAD_UPLOAD_SETTLE`]
/// so the settle guard treats its `creating` rows as provably dead.
async fn age_snapshots_past_dead_upload_settle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = NOW() - make_interval(secs => $2),
                last_attempt_at = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(DEAD_UPLOAD_SETTLE.as_secs() as i64 + 60)
    .execute(pool)
    .await?;
    Ok(())
}

async fn lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(record(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?
        .lifecycle)
}

/// The gone-node mark-lost CAS flips exactly the provably-unrecoverable
/// pinned suspended sandboxes and nothing else: a zero-snapshot legacy row
/// and a row whose only `creating` upload is from the (terminated) node
/// itself are marked; a durably-portable row and a row with an upload
/// still in flight from a *different* (live) node are spared; a stale
/// observed kube uid or a non-`drained` phase makes the whole UPDATE
/// match nothing.
#[tokio::test(flavor = "current_thread")]
async fn mark_unrecoverable_sandboxes_lost_guards() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    // One gone node carrying all four sandbox shapes at once, so the
    // RETURNING set must discriminate between them.
    let node = NodeId::new();
    let live_node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let lost_zero_snapshots = insert_suspended_without_snapshots(pool, node).await?;
    let lost_dead_upload = insert_suspended_with_creating_upload_from(pool, node, node).await?;
    // Quiet past the settle window — provably dead, eligible for the flip.
    age_snapshots_past_dead_upload_settle(pool, lost_dead_upload).await?;
    // Suspended with a ready + S3-registered snapshot: durably portable,
    // so the give-up must spare it.
    let spared_durable = insert_suspended_with_durable_snapshot(pool, node).await?;
    let spared_live_upload =
        insert_suspended_with_creating_upload_from(pool, node, live_node).await?;

    let all_candidates = vec![
        lost_zero_snapshots,
        lost_dead_upload,
        spared_durable,
        spared_live_upload,
    ];

    // Stale observed uid → identity guard refuses the whole flip.
    let marked = mark_lost(pool, node, "stale-observed-uid", &all_candidates).await?;
    assert!(
        marked.is_empty(),
        "a stale observed kube uid must refuse the mark-lost flip"
    );

    // Matching uid → exactly the two unrecoverable rows flip.
    let mut marked = mark_lost(pool, node, &node_uid(node), &all_candidates).await?;
    marked.sort();
    let mut expected = vec![lost_zero_snapshots, lost_dead_upload];
    expected.sort();
    assert_eq!(
        marked, expected,
        "exactly the zero-snapshot row and the dead-upload row are unrecoverable"
    );
    assert_eq!(lifecycle(pool, lost_zero_snapshots).await?, "failed");
    assert_eq!(lifecycle(pool, lost_dead_upload).await?, "failed");
    assert_eq!(
        lifecycle(pool, spared_durable).await?,
        "suspended",
        "a durably-portable suspended sandbox must not be marked lost"
    );
    assert_eq!(
        lifecycle(pool, spared_live_upload).await?,
        "suspended",
        "an upload still in flight from a live node must veto the flip"
    );

    // Claim restriction: a row matching the broad predicate but absent
    // from the caller's `$3` claim set must not flip — under READ
    // COMMITTED the claim only fences rows that matched at its own
    // snapshot, so a late arrival flipping un-fenced would re-open the
    // FK-lock race with a concurrent BeginArtifactBackup insert. It
    // waits for the next tick's claim instead.
    let late_arrival = insert_suspended_without_snapshots(pool, node).await?;
    let marked = mark_lost(pool, node, &node_uid(node), &[spared_durable]).await?;
    assert!(
        marked.is_empty(),
        "an unclaimed candidate must not flip even when it matches the predicate"
    );
    assert_eq!(
        lifecycle(pool, late_arrival).await?,
        "suspended",
        "the unclaimed late arrival waits for the next tick's claim"
    );

    // A node not in `drained` (e.g. terminating) → phase guard refuses
    // even for an otherwise-unrecoverable sandbox.
    let terminating = NodeId::new();
    insert_node_in_phase(pool, terminating, "10.0.0.7", PHASE_TERMINATING).await?;
    let parked = insert_suspended_without_snapshots(pool, terminating).await?;
    let marked = mark_lost(pool, terminating, &node_uid(terminating), &[parked]).await?;
    assert!(
        marked.is_empty(),
        "only `drained` nodes are eligible for the gone-node give-up"
    );
    assert_eq!(lifecycle(pool, parked).await?, "suspended");

    Ok(())
}

/// The post-refusal diagnosis names the guard(s) that refused: each
/// refusal shape produces exactly its own flags/counts through the real
/// [`NodeDbStore`] sink.
#[tokio::test(flavor = "current_thread")]
async fn delete_refusal_diagnostics_classify_guards() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    // Resident guard: a started sandbox still pinned via active_node_id.
    let pinned = NodeId::new();
    insert_drained_node(pool, pinned).await?;
    insert_started_sandbox(pool, pinned).await?;
    let outcome = sink
        .delete_drained_node_if_orphan(pinned, Some(node_uid(pinned)))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            active_residents: 1,
            ..OrphanDeleteRefusal::default()
        })
    );

    // Snapshot guard: a local-only suspended sandbox pinned via
    // target_node_id.
    let local_only = NodeId::new();
    insert_drained_node(pool, local_only).await?;
    insert_suspended_without_snapshots(pool, local_only).await?;
    let outcome = sink
        .delete_drained_node_if_orphan(local_only, Some(node_uid(local_only)))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            snapshot_blockers: 1,
            ..OrphanDeleteRefusal::default()
        })
    );

    // Identity guard: the observed uid no longer matches node_k8s.
    let replaced = NodeId::new();
    insert_drained_node(pool, replaced).await?;
    let outcome = sink
        .delete_drained_node_if_orphan(replaced, Some("stale-observed-uid".to_string()))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            uid_mismatch: true,
            ..OrphanDeleteRefusal::default()
        })
    );

    // Phase guard: a row that drifted out of `drained`.
    let terminating = NodeId::new();
    insert_node_in_phase(pool, terminating, "10.0.0.8", PHASE_TERMINATING).await?;
    let outcome = sink
        .delete_drained_node_if_orphan(terminating, Some(node_uid(terminating)))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            phase_drifted: true,
            ..OrphanDeleteRefusal::default()
        })
    );

    // And a clean orphan still reports Deleted through the same method.
    let clean = NodeId::new();
    insert_drained_node(pool, clean).await?;
    let outcome = sink
        .delete_drained_node_if_orphan(clean, Some(node_uid(clean)))
        .await?;
    assert_eq!(outcome, OrphanDeleteOutcome::Deleted);

    Ok(())
}

/// Regression for an interaction with the suspended-execution reaper: a
/// `suspended` sandbox can still carry an `active = TRUE` execution row plus
/// `placement = 'on_node'` / `active_node_id` bookkeeping, as an abandoned
/// restore's lifecycle-only revert leaves it. The reaper that
/// retires those scans `lifecycle = 'suspended'` only, so if the
/// mark-lost flip ran first and left the bookkeeping behind, the sandbox
/// would be `failed` with a phantom active execution pinned to a node
/// row the next tick hard-deletes. The flip must therefore retire the
/// stale execution (`'forgotten'`, the pod-tracking write-off state) and
/// unplace the sandbox in the same transaction.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_retires_stale_execution_and_placement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    // An abandoned restore's lifecycle-only revert: suspended, but still
    // placed with an active execution.
    let sandbox = insert_suspended_without_snapshots(pool, node).await?;
    leave_placed_by_reverted_restore(pool, sandbox, node).await?;

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    assert_eq!(lifecycle(pool, sandbox).await?, "failed");

    let execution = executions(pool, sandbox)
        .await?
        .into_iter()
        .next()
        .ok_or("the sandbox has no execution")?;
    let (active, state, terminated) = (
        execution.active,
        execution.state,
        execution.terminated_at.is_some(),
    );
    assert!(
        !active,
        "the stale execution must be retired in the same transaction"
    );
    assert_eq!(state, "forgotten");
    assert!(terminated, "terminated_at must be stamped");

    let row = record(pool, sandbox)
        .await?
        .ok_or("the sandbox row is gone")?;
    let (placement, active_node_id) = (row.placement, row.active_node_id);
    assert_eq!(
        placement, "unplaced",
        "stale placement must not survive the flip"
    );
    assert_eq!(
        active_node_id, None,
        "active_node_id must not dangle at the about-to-be-deleted node row"
    );
    Ok(())
}

/// Regression for the reviewer-requested settle guard on same-node
/// `creating` uploads: EC2 `terminated` proves the upload *worker* is
/// dead, but a `FinalizeArtifactBackup(READY)` RPC that left the node
/// before it died can still be in the API path. A `creating` row whose
/// heartbeat (`COALESCE(last_attempt_at, timestamp)`) is still fresh
/// must therefore veto the flip — the sandbox stays parked until the
/// row has been quiet for the settle window, after which any in-flight
/// finalize has long since landed and the row is provably dead.
#[tokio::test(flavor = "current_thread")]
async fn fresh_same_node_creating_upload_defers_mark_lost() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    // Same-node creating upload registered moments ago (timestamp NOW,
    // no heartbeat yet): a finalize for it could still be in flight.
    let sandbox = insert_suspended_with_creating_upload_from(pool, node, node).await?;

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(
        marked,
        Vec::<SandboxId>::new(),
        "a fresh same-node creating upload must defer the give-up"
    );
    assert_eq!(lifecycle(pool, sandbox).await?, "suspended");
    let snapshot_state = only_snapshot(pool, sandbox).await?.state;
    assert_eq!(
        snapshot_state, "creating",
        "a fresh creating row must not be finalized failed"
    );

    // Once the row has been quiet past the settle window the worker's
    // death is conclusive and the give-up proceeds.
    age_snapshots_past_dead_upload_settle(pool, sandbox).await?;
    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    assert_eq!(lifecycle(pool, sandbox).await?, "failed");
    Ok(())
}

/// Regression for a codex-flagged convergence gap: marking a sandbox
/// lost while its dead `creating` upload row (sourced from the gone
/// node) survives does NOT unblock the reap — the snapshot guard's
/// in-flight arm (`inflight_suspend_upload_from_node_exists`) is
/// lifecycle-agnostic, so the now-`failed` sandbox keeps refusing the
/// delete forever, and nothing else terminalizes the row (the upload
/// worker died with the box). The give-up must finalize those same-node
/// `creating` rows to `'failed'` in the same transaction so the next
/// tick's delete converges.
#[tokio::test(flavor = "current_thread")]
async fn gone_node_dead_upload_converges() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_with_creating_upload_from(pool, node, node).await?;
    age_snapshots_past_dead_upload_settle(pool, sandbox).await?;

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    let snapshot_state = only_snapshot(pool, sandbox).await?.state;
    assert_eq!(
        snapshot_state, "failed",
        "the dead same-node creating upload must be finalized failed"
    );

    let outcome = sink
        .delete_drained_node_if_orphan(node, Some(node_uid(node)))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Deleted,
        "the reap must converge once the dead upload row is terminal"
    );
    Ok(())
}

/// Regression for a codex-flagged finalize race: the upload may have
/// durably completed with its `FinalizeArtifactBackup(READY)` still in
/// flight when the node's EC2 instance is confirmed terminated. The
/// finalizer only touches `snapshots`, so nothing in the flip's sandbox
/// row locks serializes it — without locking the same-node `creating`
/// rows first, the flip can evaluate against the pre-finalize snapshot
/// and terminally fail a sandbox that just became recoverable. With the
/// locks, a finalize that commits first is seen by the flip's durable
/// check (sandbox spared); one that arrives later blocks and then
/// refuses on its own `state IN ('creating', …)` guard.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_yields_to_concurrent_snapshot_finalize() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_with_creating_upload_from(pool, node, node).await?;
    // Aged past the settle so the quiet-period guard does not veto:
    // the lock serialization is the mechanism under test here.
    age_snapshots_past_dead_upload_settle(pool, sandbox).await?;
    let snapshot_id = only_snapshot(pool, sandbox).await?.id;

    // FinalizeArtifactBackup(READY) in flight: the upload completed and
    // the finalizer's transaction holds the snapshot row, not yet
    // committed.
    let mut finalize_tx = pool.begin().await?;
    finalize_attempt(
        &mut *finalize_tx,
        snapshot_id,
        SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the upload is no longer creating")?;

    let racing_sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());
    let racer = tokio::spawn(async move {
        racing_sink
            .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    finalize_tx.commit().await?;

    let marked = racer.await.expect("racer must not panic")?;
    assert_eq!(
        marked,
        Vec::<SandboxId>::new(),
        "a finalize that commits before the flip must spare the sandbox"
    );
    assert_eq!(
        lifecycle(pool, sandbox).await?,
        "suspended",
        "the just-became-durable sandbox must survive the raced give-up"
    );
    let snapshot_state = pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or("the snapshot is gone")?
        .state()
        .as_str();
    assert_eq!(
        snapshot_state, "ready",
        "the finalized snapshot must not be clobbered to failed"
    );
    Ok(())
}

/// Regression for a codex-flagged veto race: a `BeginArtifactBackup`
/// INSERT from a still-live node takes only a `KEY SHARE` FK lock on the
/// sandbox row, which does not conflict with the flip UPDATE's
/// `NO KEY UPDATE` row lock — so without an explicit `FOR UPDATE` claim
/// (which `KEY SHARE` *does* conflict with) the in-flight veto can
/// evaluate before the insert commits and terminally fail a sandbox
/// whose durable copy is about to start uploading. The sink must claim
/// the candidate rows `FOR UPDATE` before evaluating the guard, so the
/// insert either commits first (veto sees it) or blocks until the flip
/// decides.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_refuses_when_concurrent_upload_insert_commits_first() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node = NodeId::new();
    let live_node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_without_snapshots(pool, node).await?;

    // BeginArtifactBackup from a live node, transaction still open: the
    // creating row is inserted (FK KEY SHARE held on the sandbox row)
    // but not yet committed.
    let mut upload_tx = pool.begin().await?;
    pplx_space_snapshot_store::insert(
        &mut *upload_tx,
        &new_full_snapshot(sandbox, SnapshotState::Creating, live_node)?,
    )
    .await?;

    let racing_sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());
    let racer = tokio::spawn(async move {
        racing_sink
            .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    upload_tx.commit().await?;

    let marked = racer.await.expect("racer must not panic")?;
    assert_eq!(
        marked,
        Vec::<SandboxId>::new(),
        "an upload insert that commits before the flip must veto the give-up"
    );
    assert_eq!(
        lifecycle(pool, sandbox).await?,
        "suspended",
        "the sandbox must survive the raced give-up"
    );
    Ok(())
}

/// Regression for a codex-flagged guard race: the mark-lost UPDATE's
/// `EXISTS` guards on `nodes` / `node_k8s` read the statement snapshot,
/// so without explicit locks an admin undrain (or reflector uid bump)
/// committing concurrently is not observed — the flip would terminally
/// fail sandboxes in exactly the replacement/undrain cases the guards
/// exist to protect. The sink must lock the guard rows inside its
/// transaction (the suspended-execution reaper's `FOR UPDATE` +
/// re-check pattern), so a concurrent undrain serializes: whichever
/// commits first, the flip never survives a node that is no longer
/// `drained`.
#[tokio::test(flavor = "current_thread")]
async fn mark_lost_refuses_when_concurrent_undrain_commits_first() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_without_snapshots(pool, node).await?;

    // Admin undrain in an open transaction: the row lock is held, the
    // change not yet committed.
    let mut undrain_tx = pool.begin().await?;
    if !update_drain_columns(
        &mut *undrain_tx,
        node,
        DrainColumnsUpdate {
            phase: None,
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the node row is gone".into());
    }

    // The give-up runs concurrently. Locked guards block it behind the
    // undrain's row lock; snapshot-only guards would sail past and flip.
    let racing_sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());
    let racer = tokio::spawn(async move {
        racing_sink
            .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
            .await
    });
    // Give the racer time to reach the guard before the undrain lands.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    undrain_tx.commit().await?;

    let marked = racer.await.expect("racer must not panic")?;
    assert_eq!(
        marked,
        Vec::<SandboxId>::new(),
        "an undrain that commits before the flip must refuse the give-up"
    );
    assert_eq!(
        lifecycle(pool, sandbox).await?,
        "suspended",
        "the sandbox must survive the raced give-up"
    );
    Ok(())
}

/// End-to-end convergence through the real sink: a gone-node `drained` row
/// blocked by a zero-snapshot legacy suspended sandbox is refused, the mark-lost give-up flips the
/// sandbox, and the next delete reaps the row.
#[tokio::test(flavor = "current_thread")]
async fn gone_node_mark_lost_then_reap_converges() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_without_snapshots(pool, node).await?;

    // Tick 1: the snapshot guard refuses the reap...
    let outcome = sink
        .delete_drained_node_if_orphan(node, Some(node_uid(node)))
        .await?;
    assert_eq!(
        outcome,
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            snapshot_blockers: 1,
            ..OrphanDeleteRefusal::default()
        })
    );
    // ...and the give-up marks the unrecoverable sandbox lost.
    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    assert_eq!(lifecycle(pool, sandbox).await?, "failed");

    // Tick 2: the reap converges.
    let outcome = sink
        .delete_drained_node_if_orphan(node, Some(node_uid(node)))
        .await?;
    assert_eq!(outcome, OrphanDeleteOutcome::Deleted);
    assert_eq!(drain_phase(pool, node).await?, None, "row must be gone");

    Ok(())
}

/// One row whose flip another node's in-flight upload vetoes doesn't keep the
/// give-up from a different casualty on the same node.
///
/// Stated as what one tick does to the node's rows: the vetoed row stays
/// `suspended` and the other undurable row is marked lost. The vetoed row is
/// also queued on this node, so a claim that read the queue first and stopped
/// there would return it alone, defer it, and leave the casualty for a later
/// tick that never comes while the upload runs.
#[tokio::test(flavor = "current_thread")]
async fn a_vetoed_row_does_not_hold_back_another_casualty() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    let other_node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let vetoed = insert_suspended_with_creating_upload_from(pool, node, other_node).await?;
    enqueue_for(pool, node, vetoed).await?;
    let casualty = insert_suspended_without_snapshots(pool, node).await?;

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(
        marked,
        vec![casualty],
        "the casualty must be given up on this tick, whatever the vetoed row does"
    );
    assert_eq!(lifecycle(pool, casualty).await?, "failed");
    assert_eq!(
        lifecycle(pool, vetoed).await?,
        "suspended",
        "control: the other node's live upload still defers its own row"
    );
    Ok(())
}

/// A sandbox whose durable copy stops counting after the node is gone is
/// still given up, on a later tick.
///
/// The claim skips rows that are durable when it runs, so a row that loses
/// durability afterwards isn't claimed on that tick. What keeps that from
/// stranding it is that it now blocks the reap, so the next tick's give-up
/// claims it. Here an evacuated row is durable through its ready backup
/// until a later full upload from the node registers and fails, so its
/// newest full snapshot is no longer ready.
#[tokio::test(flavor = "current_thread")]
async fn a_row_that_loses_durability_is_given_up_on_the_next_tick() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    let sandbox = insert_drained_node_with_evacuated_sandbox(pool, node).await?;
    insert_full_snapshot(pool, sandbox, SnapshotState::Ready, node).await?;

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert!(
        marked.is_empty(),
        "premise: a durable row is not given up, got {marked:?}"
    );

    let later = insert_full_snapshot(pool, sandbox, SnapshotState::Creating, node)
        .await?
        .id();
    finalize_attempt(
        pool,
        later,
        SnapshotState::Failed,
        None,
        Some("synthetic upload failure"),
    )
    .await?
    .ok_or("the later upload is no longer creating")?;
    let OrphanDeleteOutcome::Refused(refusal) = sink
        .delete_drained_node_if_orphan(node, Some(node_uid(node)))
        .await?
    else {
        panic!("the row with no durable copy left must refuse the reap");
    };
    assert_eq!(
        refusal.snapshot_blockers, 1,
        "the row now blocks the reap, which is what runs the give-up again"
    );

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    assert_eq!(lifecycle(pool, sandbox).await?, "failed");
    Ok(())
}

/// The claim locks the rows the flip could act on and leaves the node's
/// durable history alone, including the snapshot and storage-location rows its
/// durability check reads.
///
/// Asserted by contention rather than by counting, because `FOR UPDATE` row
/// locks are recorded in the tuple header and don't appear in `pg_locks`. A
/// second connection reaches for each row with `NOWAIT`, which succeeds iff
/// the claim left that row unlocked. The historical claim, every pinned
/// `suspended` row, is the control: it does lock the durable row, so the probe
/// can see the lock this test asserts is absent.
#[tokio::test(flavor = "current_thread")]
async fn the_claim_locks_only_rows_without_a_durable_copy() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let durable = insert_suspended_with_durable_snapshot(pool, node).await?;
    let casualty = insert_suspended_without_snapshots(pool, node).await?;

    /// A claim to hold while probing: a control statement, or the give-up's
    /// own lock verb.
    #[derive(Clone, Copy)]
    enum Claim<'a> {
        Control(&'a str),
        GiveUp,
    }

    /// Is the row `probe` selects for `$1 = id` free while `claim` holds its
    /// locks?
    async fn free_under(
        pool: &PgPool,
        claim: Claim<'_>,
        node: NodeId,
        probe: &str,
        id: SandboxId,
    ) -> TestResult<bool> {
        let mut claim_tx = pool.begin().await?;
        match claim {
            Claim::Control(statement) => {
                sqlx::query_scalar::<_, Uuid>(sqlx::AssertSqlSafe(sql!(statement)))
                    .bind(node)
                    .fetch_all(&mut *claim_tx)
                    .await?;
            }
            Claim::GiveUp => {
                lock_unrecoverable_candidates(&mut *claim_tx, node).await?;
            }
        }
        let mut probe_tx = pool.begin().await?;
        // Only `lock_not_available` (55P03) means "locked"; any other error
        // fails the test rather than reading as a lock.
        let free = match sqlx::query_scalar::<_, Uuid>(sqlx::AssertSqlSafe(sql!(probe)))
            .bind(id)
            .fetch_one(&mut *probe_tx)
            .await
        {
            Ok(_) => true,
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("55P03") => false,
            Err(err) => return Err(err.into()),
        };
        probe_tx.rollback().await?;
        claim_tx.rollback().await?;
        Ok(free)
    }
    const SANDBOX_PROBE: &str = "SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE NOWAIT";
    const SNAPSHOT_PROBE: &str = "SELECT id FROM snapshots WHERE sandbox_id = $1 FOR UPDATE NOWAIT";
    const STORAGE_LOCATION_PROBE: &str = "SELECT sn.id
           FROM snapshot_storage_locations ssl
           JOIN snapshots sn ON sn.id = ssl.snapshot_id
          WHERE sn.sandbox_id = $1
            FOR UPDATE OF ssl NOWAIT";

    let historical = "SELECT id FROM sandboxes
                       WHERE lifecycle = 'suspended' AND target_node_id = $1
                       ORDER BY id
                       FOR UPDATE";
    assert!(
        !free_under(
            pool,
            Claim::Control(historical),
            node,
            SANDBOX_PROBE,
            durable
        )
        .await?,
        "control: the historical claim locks the durable row, so the probe can \
         tell the two claims apart"
    );

    // A claim that joins the durability tables locks their rows too, so the
    // two probes below can see a lock there when one is taken.
    let joined = "SELECT s.id
                    FROM sandboxes s
                    JOIN snapshots sn ON sn.sandbox_id = s.id
                    JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                   WHERE s.lifecycle = 'suspended' AND s.target_node_id = $1
                     FOR UPDATE";
    for probe in [SNAPSHOT_PROBE, STORAGE_LOCATION_PROBE] {
        assert!(
            !free_under(pool, Claim::Control(joined), node, probe, durable).await?,
            "control: a claim joining the durability tables locks their rows, \
             so {probe:?} can see such a lock"
        );
    }

    let claim = Claim::GiveUp;
    assert!(
        free_under(pool, claim, node, SANDBOX_PROBE, durable).await?,
        "the claim must not lock a row with a durable copy"
    );
    assert!(
        free_under(pool, claim, node, SNAPSHOT_PROBE, durable).await?,
        "the claim must not lock the snapshot rows its durability check reads"
    );
    assert!(
        free_under(pool, claim, node, STORAGE_LOCATION_PROBE, durable).await?,
        "...nor the storage-location rows it reads"
    );
    assert!(
        !free_under(pool, claim, node, SANDBOX_PROBE, casualty).await?,
        "...but it must lock the row it claims, or the flip races the \
         concurrent BeginArtifactBackup insert the lock serializes against"
    );
    Ok(())
}

async fn enqueue_for(pool: &PgPool, node: NodeId, sandbox: SandboxId) -> TestResult {
    let written = node_local_backup_pending::upsert_reported(
        pool,
        node,
        &[sandbox],
        &[LocalArtifactId::new()],
        &[ArtifactKind::Full],
    )
    .await?;
    if written != 1 {
        return Err(format!("the backup-pending row was not written ({written} rows)").into());
    }
    Ok(())
}

/// The give-up drops a given-up sandbox's queue row on this node, and leaves
/// the same sandbox's row on another node, which is that node's inventory.
#[tokio::test(flavor = "current_thread")]
async fn the_give_up_drops_its_queue_row_on_this_node_only() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = NodeDbStore::new(pool.clone(), ResidencyEvidence::default());

    let node = NodeId::new();
    let other_node = NodeId::new();
    insert_drained_node(pool, node).await?;
    let sandbox = insert_suspended_without_snapshots(pool, node).await?;
    enqueue_for(pool, node, sandbox).await?;
    enqueue_for(pool, other_node, sandbox).await?;
    // The node's rows less those of other sandboxes: this sandbox's row.
    let queue_rows = |node: NodeId| async move {
        node_local_backup_pending::depth(pool, node, &[sandbox])
            .await
            .map(|rows| rows.depth - rows.retained_absent)
    };

    let marked = sink
        .mark_unrecoverable_sandboxes_lost(node, Some(node_uid(node)))
        .await?;
    assert_eq!(marked, vec![sandbox]);
    assert_eq!(
        queue_rows(node).await?,
        0,
        "the given-up sandbox's queue row on this node is dropped"
    );
    assert_eq!(
        queue_rows(other_node).await?,
        1,
        "its row on another node belongs to that node's inventory and survives"
    );
    Ok(())
}
