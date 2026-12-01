//! # Test matrix
//!
//! - C1 `c1_default_is_enabled`
//! - C3 `c3_tick_defaults_to_a_minute_and_the_test_hook_takes_whole_seconds`
//! - F1 `f1_lists_the_wedge_shape_and_defers_everything_else` — the
//!   repairable fixture's snapshot predates `lifecycle_changed_at` /
//!   `placement_changed_at` (the wedge itself); every unsafe variant is
//!   excluded. This is the regression guard for the whole loop: any
//!   lifecycle/placement-anchored eligibility fails it.
//! - F2b `f2_repair_flips_row_and_preserves_marker`
//! - F3 `f3_markerless_repair_readmits_snapshot_for_wake_selection`
//! - F4 `f4_authoritative_state_races_skip`
//! - F4b `f4b_repair_reverts_only_a_row_still_failed` — the apply's
//!   lifecycle guard over every stored lifecycle.
//! - F4c `f4c_apply_rechecks_snapshot_eligibility` — activity recorded
//!   between scan and apply makes the apply refuse.
//! - F5 `f5_marker_stale_with_newer_suspend_snapshot_clears_marker`
//! - F6 `f6_unassigned_frozen_failed_projection_repaired_and_purged` — a
//!   `failed`, pid-less observed record on an unassigned sandbox (the fossil
//!   the failed adoption wrote in its brief assignment window) no longer
//!   defers; the repair purges it in the same transaction. Live-looking
//!   projections and still-assigned sandboxes keep deferring.
//! - F7 `f7_direct_rows_are_neither_listed_nor_repaired` — the scan and the
//!   apply both bind the Kubernetes substrate: the repairable fixture with
//!   `managed_by = 'space'` is not listed and its apply refuses.
//! - T2 `t2_live_tick_repairs`

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotKind, SnapshotState,
};

use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_accounts::UserId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db, try_pg_test_db};
use pplx_space_durations::PositiveDuration;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_sandbox_portability::fresh_ready_snapshot_exists;
use pplx_space_sandbox_store as sandbox_store;
use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
use pplx_space_sandbox_store::create::{
    SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
};
use pplx_space_sandbox_store::debug_reads::record;
use pplx_space_sandbox_store::delete::mark_deleting;
use pplx_space_sandbox_store::ingest::advance_published_activity;
use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata;
use pplx_space_sandbox_store::k8s_executions::retire::finish_generation;
use pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown_preserving_placement_clock;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_sandbox_store::wake::record_pod_node_placement;
use pplx_space_sandbox_teardown::direct::observed_publication::{
    PublishedObservedState, write_published_observed_states,
};
use pplx_space_sandbox_teardown::observed_states;
use pplx_space_snapshot_store as snapshot_store;
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use sqlx::PgPool;

use super::store::RepairDbStore;
use super::*;
use crate::lifecycle_writer_test_support::{relabel, relabel_keeping_lifecycle_age};

use pplx_space_test_env::TestResult;

const MIN_AGE: i64 = MIN_AGE_SECS as i64;

struct FailedSandboxSpec {
    sandbox_id: SandboxId,
    lifecycle: &'static str,
    lifecycle_age_secs: i64,
    execution_active: bool,
    managed_by: SubstrateKind,
    observed_status: Option<&'static str>,
    observed_pid: Option<i32>,
    /// Strip the node assignment after insert (`active_node_id` /
    /// `target_node_id` NULL, placement `unplaced`) — the shape the failed
    /// wake's cleanup leaves behind, and the state in which the publish
    /// fence orphans any observed row written during the assignment window.
    unassigned: bool,
    /// Ready full suspend snapshot for the marker's artifact, timestamped
    /// **before** `lifecycle_changed_at` — the wedge shape: the canonical
    /// snapshot predates the failed transition, and `placement_changed_at`
    /// (bumped by the failed restore placement) postdates the snapshot.
    snapshot: bool,
    current_marker: bool,
    /// Ready full `stop`-origin snapshot newer than the suspend snapshot;
    /// the markerless selector would load it, so recovery must refuse.
    newer_nonsuspend_snapshot: bool,
    /// `last_command_at`/`last_access_at` after the snapshot — restoring
    /// would provably roll back user activity.
    activity_after_snapshot: bool,
    /// Additional ready suspend snapshot with a different artifact id,
    /// newer than the marker's (absent) own snapshot.
    newer_distinct_snapshot: bool,
}

impl FailedSandboxSpec {
    fn repairable(sandbox_id: SandboxId) -> Self {
        Self {
            sandbox_id,
            lifecycle: "failed",
            lifecycle_age_secs: MIN_AGE + 300,
            execution_active: false,
            managed_by: SubstrateKind::Kubernetes,
            observed_status: None,
            observed_pid: None,
            unassigned: false,
            snapshot: true,
            current_marker: true,
            newer_nonsuspend_snapshot: false,
            activity_after_snapshot: false,
            newer_distinct_snapshot: false,
        }
    }

    /// Snapshot creation time, strictly before `lifecycle_changed_at`.
    fn snapshot_age_secs(&self) -> i64 {
        self.lifecycle_age_secs + 60
    }
}

/// What [`insert_failed_sandbox`] seeded that a test needs again.
struct Seeded {
    /// The node the row was placed on.
    node_id: NodeId,
    /// The suspend artifact the row's marker names.
    artifact_id: LocalArtifactId,
}

/// Insert `spec`'s row through production store verbs: a create placed on a
/// node, the suspend artifact it published, its lifecycle as a failed
/// delete's compensation puts it back, and the create's execution, retired
/// unless the spec keeps it active. Only the clocks are moved back by hand:
/// that much time has passed. The row holds no restore lease, which no
/// writer leaves on a `failed` row, and no `command_ready_pending`, which
/// `sandboxes_clear_command_ready_pending` clears when the delete mark moves
/// the row off `started`.
async fn insert_failed_sandbox(pool: &PgPool, spec: &FailedSandboxSpec) -> TestResult<Seeded> {
    let artifact_id = LocalArtifactId::new();
    let node_id = NodeId::new();
    let sandbox_id = spec.sandbox_id;
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: spec.managed_by.as_str(),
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
        false,
        None,
    )
    .await?
    {
        return Err("the create's finalize was refused".into());
    }
    record_pod_node_placement(&mut *pool.acquire().await?, sandbox_id, node_id).await?;
    set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        spec.current_marker
            .then_some((artifact_id, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    relabel(pool, sandbox_id, spec.lifecycle.parse()?).await?;
    // Both clocks postdate the canonical snapshot (inserted below, 60s older).
    sqlx::query(
        "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
                placement_changed_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE id = $1",
    )
    .bind(sandbox_id)
    .bind(spec.lifecycle_age_secs)
    .execute(pool)
    .await?;

    // Only the Kubernetes substrate writes executions: a Direct row has none.
    if matches!(spec.managed_by, SubstrateKind::Kubernetes) {
        let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
        insert_creating_claim(pool, sandbox_id, 1, &pod_name, "sandboxes")
            .await?
            .ok_or("the creating claim was refused")?;
        if !record_pod_metadata(pool, sandbox_id, 1, Some("uid-1"), None).await? {
            return Err("the pod UID matched no execution".into());
        }
        if !spec.execution_active && !finish_generation(pool, sandbox_id, 1, "forgotten").await? {
            return Err("the retire matched no execution".into());
        }
    }

    if let Some(status) = spec.observed_status {
        register_ready_node(pool, node_id, "10.1.0.1").await?;
        publish_observed(pool, node_id, sandbox_id, status, spec.observed_pid).await?;
    }

    if spec.unassigned {
        unplace_after_pod_teardown_preserving_placement_clock(
            &mut *pool.acquire().await?,
            sandbox_id,
        )
        .await?;
    }

    let canonical_snapshot = if spec.snapshot {
        Some(
            insert_ready_snapshot(
                pool,
                sandbox_id,
                artifact_id,
                spec.snapshot_age_secs(),
                ArtifactOrigin::Suspend,
            )
            .await?,
        )
    } else {
        None
    };
    if spec.newer_distinct_snapshot {
        insert_ready_snapshot(
            pool,
            sandbox_id,
            LocalArtifactId::new(),
            spec.snapshot_age_secs().saturating_sub(30),
            ArtifactOrigin::Suspend,
        )
        .await?;
    }
    if spec.newer_nonsuspend_snapshot {
        insert_ready_snapshot(
            pool,
            sandbox_id,
            LocalArtifactId::new(),
            spec.snapshot_age_secs().saturating_sub(45),
            ArtifactOrigin::Stop,
        )
        .await?;
    }
    if spec.activity_after_snapshot {
        // 30 s after the canonical snapshot, by the database clock that
        // stamped it.
        let snapshot_id =
            canonical_snapshot.expect("activity after the snapshot needs the snapshot");
        let at = snapshot_store::get(pool, snapshot_id)
            .await?
            .expect("snapshot row")
            .timestamp()
            + jiff::SignedDuration::from_secs(30);
        publish_activity(pool, node_id, sandbox_id, Some(at), at).await?;
    }
    Ok(Seeded {
        node_id,
        artifact_id,
    })
}

/// Publish `status` (and `pid`) for `sandbox_id` from `node_id`, the node it
/// is placed on, as a node's state publication does.
async fn publish_observed(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    status: &str,
    pid: Option<i32>,
) -> TestResult {
    let accepted = write_published_observed_states(
        pool,
        node_id,
        &[PublishedObservedState {
            sandbox_id,
            status: Some(status),
            state_changed_at: None,
            template: None,
            runtime: None,
            spaced_version: None,
            runtime_version: None,
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: None,
            pid,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: None,
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
        }],
    )
    .await?;
    if accepted.len() != 1 {
        return Err("the publication was refused".into());
    }
    Ok(())
}

/// Publish `sandbox_id`'s activity from `node_id`, the node it is placed on,
/// as a node's state publication does: its last access (when given) and its
/// last command.
async fn publish_activity(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    last_access_at: Option<jiff::Timestamp>,
    last_command_at: jiff::Timestamp,
) -> TestResult {
    advance_published_activity(
        pool,
        node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id.as_uuid(),
            "last_access_at": last_access_at.map(|at| at.to_string()),
            "last_command_at": last_command_at.to_string(),
        }]),
    )
    .await?;
    Ok(())
}

/// Register a `ready` Kubernetes worker at `address` as `node_id`, as the
/// Kubernetes node sync does.
async fn register_ready_node(pool: &PgPool, node_id: NodeId, address: &str) -> TestResult {
    let name = format!("node-{}", node_id.as_uuid().simple());
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &format!("{name}-uid"),
            role: NodeRole::Worker,
            address: Some(address),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(())
}

/// Register a `ready` full snapshot of `artifact_id` with its storage
/// location, as a snapshot upload does, taken `age_secs` ago.
async fn insert_ready_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age_secs: i64,
    origin: ArtifactOrigin,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Ready,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(&format!(
            "s3://bucket/snapshot-{snapshot_id}?region=us-east-1"
        ))?,
    )
    .with_artifact(SnapshotArtifact::new(
        Some(artifact_id),
        ArtifactKind::Full,
        origin,
        None,
    )?);
    snapshot_store::insert(&mut *pool.acquire().await?, &snapshot).await?;
    sqlx::query(
        "UPDATE snapshots
            SET timestamp = NOW() - make_interval(secs => $2::BIGINT)
          WHERE id = $1",
    )
    .bind(snapshot_id)
    .bind(age_secs)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(record(pool, sandbox_id)
        .await?
        .expect("sandbox row")
        .lifecycle)
}

fn min_age() -> PositiveDuration {
    PositiveDuration::new(Duration::from_secs(MIN_AGE_SECS)).unwrap()
}

async fn wake_selector_admits(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    let fresh = fresh_ready_snapshot_exists("s");
    let query = format!("SELECT {fresh} FROM sandboxes s WHERE s.id = $1");
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?)
}

#[test]
fn c1_default_is_enabled() {
    let config = ReconcilerConfig::default();
    assert!(config.enabled);
}

/// The repair writes, so only an unset or explicitly truthy switch leaves it
/// running; a misspelled one must stop it.
#[test]
fn c2_malformed_kill_switch_disables_the_repair() {
    let env = pplx_space_test_env::TestEnv::default();
    assert!(ReconcilerConfig::from_environment(&env).enabled);
    for value in ["true", "1"] {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("SPACE_FAILED_RESTORABLE_REPAIR_ENABLED", value);
        assert!(ReconcilerConfig::from_environment(&env).enabled, "{value}");
    }
    for value in ["false", "0", "off", " false  ", "fasle", ""] {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("SPACE_FAILED_RESTORABLE_REPAIR_ENABLED", value);
        assert!(
            !ReconcilerConfig::from_environment(&env).enabled,
            "{value:?}"
        );
    }
}

/// The scan interval is a whole-second test hook: Kind shortens it so a smoke
/// waits less for a tick. Anything but a positive count keeps the default.
#[test]
fn c3_tick_defaults_to_a_minute_and_the_test_hook_takes_whole_seconds() {
    const TICK_ENV: &str = "SPACE_FAILED_RESTORABLE_REPAIR_TICK_SECS";
    let tick = |env: &pplx_space_test_env::TestEnv| ReconcilerConfig::from_environment(env).tick;
    let mut env = pplx_space_test_env::TestEnv::default();
    assert_eq!(tick(&env), Duration::from_secs(60));
    assert_eq!(ReconcilerConfig::default().tick, TICK);
    env.set(TICK_ENV, "15");
    assert_eq!(tick(&env), Duration::from_secs(15));
    for invalid in ["0", "abc", ""] {
        env.set(TICK_ENV, invalid);
        assert_eq!(tick(&env), TICK, "{invalid:?}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn f1_lists_the_wedge_shape_and_defers_everything_else() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let repairable = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &repairable).await?;

    let excluded = [
        FailedSandboxSpec {
            lifecycle: "suspended",
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            lifecycle: "quarantined",
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            lifecycle_age_secs: 60,
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            snapshot: false,
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            execution_active: true,
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            observed_status: Some("failed"),
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            observed_status: Some("started"),
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            activity_after_snapshot: true,
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
        FailedSandboxSpec {
            current_marker: false,
            newer_nonsuspend_snapshot: true,
            ..FailedSandboxSpec::repairable(SandboxId::new())
        },
    ];
    for spec in &excluded {
        insert_failed_sandbox(&db.pool, spec).await?;
    }

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sandbox_id, repairable.sandbox_id);
    assert!(!candidates[0].clear_marker);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f2_repair_flips_row_and_preserves_marker() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let spec = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &spec).await?;

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1);
    let outcome = store
        .revert_failed_to_suspended(&candidates[0], min_age())
        .await?;
    assert_eq!(outcome, ApplyOutcome::RevertedToSuspended);

    let row = record(&db.pool, spec.sandbox_id)
        .await?
        .expect("sandbox row");
    let (lifecycle, placement, node, placement_cleared) = (
        row.lifecycle,
        row.placement,
        row.active_node_id,
        row.placement_changed_at.is_none(),
    );
    let stored = sandbox_store::get(&db.pool, spec.sandbox_id)
        .await?
        .expect("sandbox row");
    let (lease_cleared, marker) = (
        stored.restore_lease_expires_at.is_none(),
        stored.current_local_artifact_id,
    );
    assert_eq!(
        (lifecycle.as_str(), placement.as_str()),
        ("suspended", "unplaced")
    );
    assert_eq!(node, None);
    assert!(placement_cleared, "placement_changed_at must be cleared");
    // A `failed` row never holds a restore lease:
    // `sandboxes_clear_restore_lease` clears it on every write that leaves a
    // row outside `restoring` (or `suspended` staying `suspended`). So this
    // holds before the repair runs, and the repair's own clearing of the lease
    // columns has no case here.
    assert!(lease_cleared, "stale restore lease must be cleared");
    assert_eq!(
        marker, candidates[0].current_local_artifact_id,
        "the exact pre-repair marker must be preserved"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f3_markerless_repair_readmits_snapshot_for_wake_selection() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let spec = FailedSandboxSpec {
        current_marker: false,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    insert_failed_sandbox(&db.pool, &spec).await?;

    // Before repair, the wake selector's placement-freshness gate rejects the
    // snapshot: the failed restore's placement bump postdates it.
    assert!(!wake_selector_admits(&db.pool, spec.sandbox_id).await?);

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1);
    assert!(
        !candidates[0].clear_marker,
        "markerless rows have nothing to clear"
    );
    let outcome = store
        .revert_failed_to_suspended(&candidates[0], min_age())
        .await?;
    assert_eq!(outcome, ApplyOutcome::RevertedToSuspended);

    // After repair, placement_changed_at is NULL and the same gate admits the
    // snapshot — the sandbox is wake-eligible end to end.
    assert!(wake_selector_admits(&db.pool, spec.sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f4_authoritative_state_races_skip() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let active_execution = FailedSandboxSpec::repairable(SandboxId::new());
    let observed_state = FailedSandboxSpec::repairable(SandboxId::new());
    let foreign_observed = FailedSandboxSpec::repairable(SandboxId::new());
    let moved_control = FailedSandboxSpec::repairable(SandboxId::new());
    let lifecycle_change = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &active_execution).await?;
    let observed_node_id = insert_failed_sandbox(&db.pool, &observed_state)
        .await?
        .node_id;
    let foreign_node_id = insert_failed_sandbox(&db.pool, &foreign_observed)
        .await?
        .node_id;
    insert_failed_sandbox(&db.pool, &moved_control).await?;
    insert_failed_sandbox(&db.pool, &lifecycle_change).await?;

    let store = RepairDbStore::new(db.pool.clone());
    let all = store.list_candidates(100, None, min_age()).await?;
    let (controls, candidates): (Vec<_>, Vec<_>) = all
        .into_iter()
        .partition(|candidate| candidate.sandbox_id == moved_control.sandbox_id);
    assert_eq!(candidates.len(), 4);

    // A wake claims a new execution generation after the listing.
    insert_creating_claim(
        &db.pool,
        active_execution.sandbox_id,
        2,
        &format!(
            "space-sbx-{}-g2",
            active_execution.sandbox_id.as_uuid().simple()
        ),
        "sandboxes",
    )
    .await?
    .ok_or("the creating claim was refused")?;
    // The sandbox's node publishes it `started`.
    register_ready_node(&db.pool, observed_node_id, "10.1.0.200").await?;
    publish_observed(
        &db.pool,
        observed_node_id,
        observed_state.sandbox_id,
        "started",
        None,
    )
    .await?;
    // The sandbox's node publishes it `started`, then its pod lands on
    // another node: the old node's observation stays until the publish fence
    // and the observed-state GC catch up, so the assigned sandbox carries a
    // live observation from a node it is no longer on.
    register_ready_node(&db.pool, foreign_node_id, "10.1.0.201").await?;
    publish_observed(
        &db.pool,
        foreign_node_id,
        foreign_observed.sandbox_id,
        "started",
        None,
    )
    .await?;
    for (sandbox_id, address) in [
        (foreign_observed.sandbox_id, "10.1.0.202"),
        (moved_control.sandbox_id, "10.1.0.203"),
    ] {
        let new_node_id = NodeId::new();
        register_ready_node(&db.pool, new_node_id, address).await?;
        record_pod_node_placement(&mut *db.pool.acquire().await?, sandbox_id, new_node_id).await?;
    }
    mark_deleting(&mut *db.pool.acquire().await?, lifecycle_change.sandbox_id).await?;

    // The same move with no observation leaves the row repairable, so the
    // foreign observation is what refuses it.
    let [control] = controls.as_slice() else {
        return Err("the moved control is listed once".into());
    };
    assert_eq!(
        store.revert_failed_to_suspended(control, min_age()).await?,
        ApplyOutcome::RevertedToSuspended
    );

    for candidate in &candidates {
        let outcome = store
            .revert_failed_to_suspended(candidate, min_age())
            .await?;
        assert_eq!(
            outcome,
            ApplyOutcome::SkippedRaced,
            "sandbox {} bypassed an apply-time authority guard",
            candidate.sandbox_id
        );
    }
    Ok(())
}

/// The revert moves a row to `suspended` only while it is still `failed`: a
/// candidate listed while `failed` whose row now stores any other lifecycle,
/// with every other guard and its age unchanged, is refused and keeps that
/// lifecycle. `A`: reverted; `.`: refused.
#[tokio::test(flavor = "current_thread")]
async fn f4b_repair_reverts_only_a_row_still_failed() -> TestResult {
    const EXPECTED: &[&str] = &[
        "created           .",
        "creating          .",
        "starting          .",
        "started           .",
        "restoring         .",
        "pausing           .",
        "paused            .",
        "resuming          .",
        "suspending        .",
        "suspended         .",
        "stopping          .",
        "stopped           .",
        "deleting          .",
        "checkpointing     .",
        "quarantined       .",
        "failed            A",
        "deleted           .",
        "bogus             .",
        "_Suspended_       .",
    ];
    let db = pg_test_db().await?;
    let store = RepairDbStore::new(db.pool.clone());

    let mut mismatches = Vec::new();
    for (stored, [(_, reverts)]) in stored_lifecycle_matrix(["revert"], EXPECTED) {
        let reverts = reverts.applies();
        let spec = FailedSandboxSpec::repairable(SandboxId::new());
        insert_failed_sandbox(&db.pool, &spec).await?;
        let candidate = store
            .list_candidates(100, None, min_age())
            .await?
            .into_iter()
            .find(|candidate| candidate.sandbox_id == spec.sandbox_id)
            .expect("the repairable row is listed");
        relabel_keeping_lifecycle_age(&db.pool, spec.sandbox_id, stored).await?;

        let outcome = store
            .revert_failed_to_suspended(&candidate, min_age())
            .await?;

        let lifecycle = lifecycle_of(&db.pool, spec.sandbox_id).await?;
        let (expected_outcome, expected_lifecycle) = if reverts {
            (ApplyOutcome::RevertedToSuspended, "suspended")
        } else {
            (ApplyOutcome::SkippedRaced, stored)
        };
        if outcome != expected_outcome || lifecycle != expected_lifecycle {
            mismatches.push(format!("from {stored}: {outcome:?}, row now {lifecycle}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The apply re-checks the snapshot eligibility, not only the row state: a
/// command recorded after the listed candidate's snapshot means a markerless
/// restore would lose it, so the apply refuses although every row-state guard
/// still holds.
#[tokio::test(flavor = "current_thread")]
async fn f4c_apply_rechecks_snapshot_eligibility() -> TestResult {
    let db = pg_test_db().await?;
    let spec = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &spec).await?;
    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1, "the repairable row is listed");

    let node_id = record(&db.pool, spec.sandbox_id)
        .await?
        .expect("sandbox row")
        .active_node_id
        .expect("placed on a node");
    publish_activity(
        &db.pool,
        node_id,
        spec.sandbox_id,
        None,
        jiff::Timestamp::now(),
    )
    .await?;
    let outcome = store
        .revert_failed_to_suspended(&candidates[0], min_age())
        .await?;

    assert_eq!(outcome, ApplyOutcome::SkippedRaced);
    let lifecycle = lifecycle_of(&db.pool, spec.sandbox_id).await?;
    assert_eq!(lifecycle, "failed");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f5_marker_stale_with_newer_suspend_snapshot_clears_marker() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // Marker present but with no backing snapshot; a distinct newer durable
    // suspend snapshot exists. Recovery clears the marker so the restore
    // selector picks that newest snapshot.
    let spec = FailedSandboxSpec {
        snapshot: false,
        newer_distinct_snapshot: true,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    insert_failed_sandbox(&db.pool, &spec).await?;

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1);
    assert!(candidates[0].clear_marker);
    let outcome = store
        .revert_failed_to_suspended(&candidates[0], min_age())
        .await?;
    assert_eq!(outcome, ApplyOutcome::RevertedToSuspendedMarkerCleared);

    let marker = sandbox_store::get(&db.pool, spec.sandbox_id)
        .await?
        .expect("sandbox row")
        .current_local_artifact_id;
    assert_eq!(marker, None, "stale marker must be cleared");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f6_unassigned_frozen_failed_projection_repaired_and_purged() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // The frozen-projection wedge: the failed adoption wrote the observed row
    // while the failing restore briefly held the node assignment; the release
    // then closed the publish fence, leaving a `failed`, pid-less record no
    // publisher can update or delete — deferring the repair forever.
    let frozen = FailedSandboxSpec {
        observed_status: Some("failed"),
        unassigned: true,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    insert_failed_sandbox(&db.pool, &frozen).await?;
    // Boundary shapes that must keep deferring: a live-looking projection on
    // an unassigned sandbox, and a failed record on a still-assigned sandbox
    // (its fence is open — the node's next publish could race the purge).
    let observed_live_unassigned = FailedSandboxSpec {
        observed_status: Some("restoring"),
        unassigned: true,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    let observed_pid_unassigned = FailedSandboxSpec {
        observed_status: Some("failed"),
        observed_pid: Some(42),
        unassigned: true,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    let observed_failed_assigned = FailedSandboxSpec {
        observed_status: Some("failed"),
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    insert_failed_sandbox(&db.pool, &observed_live_unassigned).await?;
    insert_failed_sandbox(&db.pool, &observed_pid_unassigned).await?;
    insert_failed_sandbox(&db.pool, &observed_failed_assigned).await?;

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(
        candidates.len(),
        1,
        "only the frozen unassigned shape may list"
    );
    assert_eq!(candidates[0].sandbox_id, frozen.sandbox_id);

    let outcome = store
        .revert_failed_to_suspended(&candidates[0], min_age())
        .await?;
    assert_eq!(outcome, ApplyOutcome::RevertedToSuspended);

    let row = record(&db.pool, frozen.sandbox_id)
        .await?
        .expect("sandbox row");
    let (lifecycle, placement) = (row.lifecycle, row.placement);
    let command_ready_pending = sandbox_store::get(&db.pool, frozen.sandbox_id)
        .await?
        .expect("sandbox row")
        .command_ready_pending;
    assert_eq!(
        (lifecycle.as_str(), placement.as_str()),
        ("suspended", "unplaced")
    );
    // `command_ready_pending` exists only on `started` rows:
    // `sandboxes_clear_command_ready_pending` clears it on every move off
    // `started`, and only a create's finalize to `started` sets it. So this
    // holds before the repair runs, and the repair's own clearing of the flag
    // has no case here.
    assert!(
        !command_ready_pending,
        "suspended finalization must still clear observed readiness"
    );

    let projection_rows = i64::from(
        observed_states::get_with_node(&db.pool, frozen.sandbox_id)
            .await?
            .is_some(),
    );
    assert_eq!(
        projection_rows, 0,
        "the fossil projection must be purged with the flip, or the API \
         overlay keeps reporting the sandbox failed"
    );

    // The repaired row left the cohort; the deferred shapes still block.
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert!(candidates.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn t2_live_tick_repairs() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let spec = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &spec).await?;

    let mut reconciler = Reconciler::new(RepairDbStore::new(db.pool.clone()));
    let report = reconciler.tick().await;
    assert_eq!((report.reverted, report.raced, report.errors), (1, 0, 0));

    let lifecycle = lifecycle_of(&db.pool, spec.sandbox_id).await?;
    assert_eq!(lifecycle, "suspended");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn f7_direct_rows_are_neither_listed_nor_repaired() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // The same fixture twice, once managed by each substrate. A row's
    // substrate never changes, so the direct one is its own row.
    let spec = FailedSandboxSpec::repairable(SandboxId::new());
    insert_failed_sandbox(&db.pool, &spec).await?;
    let direct = FailedSandboxSpec {
        managed_by: SubstrateKind::Space,
        ..FailedSandboxSpec::repairable(SandboxId::new())
    };
    let direct_marker = insert_failed_sandbox(&db.pool, &direct).await?.artifact_id;

    let store = RepairDbStore::new(db.pool.clone());
    let candidates = store.list_candidates(100, None, min_age()).await?;
    assert_eq!(candidates.len(), 1, "the k8s fixture is listed");
    assert!(
        candidates
            .iter()
            .all(|candidate| candidate.sandbox_id != direct.sandbox_id),
        "a direct row is not listed"
    );
    // What the listing would report for the direct row, were it listed.
    let direct_candidate = RepairCandidate {
        sandbox_id: direct.sandbox_id,
        current_local_artifact_id: Some(direct_marker),
        clear_marker: false,
    };
    assert_eq!(
        store
            .revert_failed_to_suspended(&direct_candidate, min_age())
            .await?,
        ApplyOutcome::SkippedRaced,
        "the apply refuses a direct row"
    );

    assert_eq!(
        store
            .revert_failed_to_suspended(&candidates[0], min_age())
            .await?,
        ApplyOutcome::RevertedToSuspended
    );
    Ok(())
}
