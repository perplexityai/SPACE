//! Postgres-backed coverage for the census term on the resident guard shared
//! by `drained_node::mark_terminating` and `drained_node::delete_if_orphan`.
//!
//! The pairing with node-drain is the point. Node-drain's `draining → drained`
//! gate discounts rows a node's own census proves absent; if this guard did not
//! discount the same rows, a node would clear that gate and then never leave
//! `drained` — the UPDATE here would match nothing on every tick, and
//! node-drain stops looking at a node once it is no longer `draining`. The
//! fail-closed direction is unchanged: a node the control plane cannot see
//! keeps every row blocking.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_status_store::{
    EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, status_summaries,
    upsert_from_publish,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::create::{
    SandboxCreate, finalize_created, insert_unplaced, record_created_placement,
};
use pplx_space_sandbox_teardown::direct::observed_publication::{
    DegradedObservedState, write_degraded_observed_states,
};

use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_residency::{CENSUS_INVENTORY_MAX_AGE, CENSUS_PLACEMENT_SETTLE};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use pplx_space_node_registration_store::{
    K8sNodeRegistration, drained_node, orphan_reap_refusal, register_k8s_node,
};

use super::ResidencyEvidence;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// How current the node's last **accepted** sandbox census is —
/// `node_status_snapshots.sandbox_inventory_pruned_at`. Separate from heartbeat
/// freshness: a node can still answer while its inventory publisher is wedged.
#[derive(Debug, Clone, Copy)]
enum Census {
    /// A complete inventory was pruned against just now.
    Fresh,
    /// Published, but older than [`CENSUS_INVENTORY_MAX_AGE`] — wedged publisher.
    Stale,
    /// NULL: no complete inventory has ever been accepted from this node, which
    /// is every row's state at rollout.
    Never,
}

impl Census {
    fn secs_ago(self) -> Option<f64> {
        match self {
            Self::Fresh => Some(0.0),
            Self::Stale => Some((CENSUS_INVENTORY_MAX_AGE * 2).as_secs() as f64),
            Self::Never => None,
        }
    }
}

/// A drained node publishing complete inventories normally, so the census is
/// never what a test is varying. Census-age cases call
/// [`insert_drained_node_with_census`].
async fn insert_drained_node(pool: &PgPool, reachable_and_fresh: bool) -> TestResult<NodeId> {
    insert_drained_node_with_census(pool, reachable_and_fresh, Census::Fresh).await
}

async fn insert_drained_node_with_census(
    pool: &PgPool,
    reachable_and_fresh: bool,
    census: Census,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: &format!("ip-test-{node_id}"),
            uid: &format!("uid-{node_id}"),
            role: NodeRole::Worker,
            address: Some("10.0.0.7"),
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
            phase: Some("drained"),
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
    // The node publishes a status fresh for 30 s, and with it the census
    // unless no complete inventory was ever accepted from it.
    upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id,
            reported_window_secs: Some(30.0),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: census.secs_ago().is_some(),
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: 30.0,
            environment_refs: EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    // The publication writes nothing for a node that isn't registered.
    let published =
        status_summaries::<serde_json::Value, serde_json::Value>(pool, &[node_id]).await?;
    if !published.iter().any(|status| status.reachable) {
        return Err(format!("node {node_id} has no published status").into());
    }
    if let Some(secs_ago) = census.secs_ago().filter(|secs| *secs > 0.0) {
        age_census(pool, node_id, secs_ago).await?;
    }
    if !reachable_and_fresh {
        expire_heartbeat(pool, node_id).await?;
    }
    Ok(node_id)
}

/// Time passes with no further publication: `node_id`'s heartbeat expired
/// 30 s ago.
async fn expire_heartbeat(pool: &PgPool, node_id: NodeId) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE node_status_snapshots
            SET stale_after = NOW() - make_interval(secs => 30)
          WHERE node_id = $1"
    ))
    .bind(node_id)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err(format!("node {node_id} has no status row").into());
    }
    Ok(())
}

/// Time passes with no further complete inventory: `node_id`'s census was
/// last accepted `secs_ago`.
async fn age_census(pool: &PgPool, node_id: NodeId, secs_ago: f64) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE node_status_snapshots
            SET sandbox_inventory_pruned_at = NOW() - make_interval(secs => $2)
          WHERE node_id = $1"
    ))
    .bind(node_id)
    .bind(secs_ago)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err(format!("node {node_id} has no status row").into());
    }
    Ok(())
}

/// Placed outside `CENSUS_PLACEMENT_SETTLE` so the census term is what most of
/// these tests exercise. `None` leaves `placement_changed_at` NULL — the
/// legacy-row shape whose blocking behavior this gate has to preserve, which
/// a create that restores a snapshot still leaves.
async fn insert_started_sandbox(pool: &PgPool, node_id: NodeId) -> TestResult<SandboxId> {
    insert_started_sandbox_placed(pool, node_id, Some(CENSUS_PLACEMENT_SETTLE * 2)).await
}

async fn insert_started_sandbox_placed(
    pool: &PgPool,
    node_id: NodeId,
    placed_ago: Option<Duration>,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    // A create that restores a snapshot finalizes `started` on its node
    // without stamping `placement_changed_at`; a plain create records its
    // node, and with it the placement clock, first.
    let restore_lease_token = placed_ago.is_none().then(Uuid::now_v7);
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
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
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        restore_lease_token,
        300,
    )
    .await?;
    if restore_lease_token.is_none() {
        record_created_placement(pool, sandbox_id, node_id).await?;
    }
    if !finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        restore_lease_token,
    )
    .await?
    {
        return Err(format!("the create of {sandbox_id} did not finalize").into());
    }
    if let Some(ago) = placed_ago {
        // Time passes after the placement.
        let aged = sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement_changed_at = NOW() - make_interval(secs => $2)
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(ago.as_secs() as f64)
        .execute(pool)
        .await?
        .rows_affected();
        if aged != 1 {
            return Err(format!("the sandbox {sandbox_id} row is gone").into());
        }
    }
    Ok(sandbox_id)
}

/// `node_id` reports `sandbox_id` `started`. The sandbox must be placed on
/// `node_id`: the publication skips one placed elsewhere.
async fn observe_sandbox(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
    let written = write_degraded_observed_states(
        pool,
        node_id,
        &[DegradedObservedState {
            sandbox_id,
            status: Some("started".to_owned()),
        }],
    )
    .await?;
    if written != [sandbox_id] {
        return Err(format!("the publication wrote {written:?}, not {sandbox_id}").into());
    }
    Ok(())
}

async fn try_mark_terminating(
    pool: &PgPool,
    node_id: NodeId,
    residency: ResidencyEvidence,
) -> TestResult<u64> {
    Ok(u64::from(
        drained_node::mark_terminating(pool, node_id, residency).await?,
    ))
}

/// A phantom `started` row on a node whose census does not list it must not
/// hold the node in `drained`. Under the kill switch the same row blocks, which
/// is the behavior that predates the census join.
#[tokio::test(flavor = "current_thread")]
async fn a_census_absent_row_no_longer_parks_the_node_in_drained() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let blocked = insert_drained_node(pool, true).await?;
    insert_started_sandbox(pool, blocked).await?;
    assert_eq!(
        try_mark_terminating(pool, blocked, ResidencyEvidence::LifecycleOnly).await?,
        0,
        "without the census term the phantom row blocks — the pre-change behavior"
    );

    assert_eq!(
        try_mark_terminating(pool, blocked, ResidencyEvidence::NodeCensusAware).await?,
        1,
        "a fresh node that does not report the sandbox must release the node"
    );
    Ok(())
}

/// The row the node *does* report still blocks: this guard is what catches a
/// sandbox that landed on a drained node after a lost cordon.
#[tokio::test(flavor = "current_thread")]
async fn a_reported_row_still_blocks_termination() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node_id = insert_drained_node(pool, true).await?;
    let sandbox_id = insert_started_sandbox(pool, node_id).await?;
    observe_sandbox(pool, sandbox_id, node_id).await?;

    assert_eq!(
        try_mark_terminating(pool, node_id, ResidencyEvidence::NodeCensusAware).await?,
        0,
        "a sandbox the node reports holding must block termination"
    );
    Ok(())
}

/// Fail-closed: an expired heartbeat means the census cannot be trusted to be
/// current, so every row keeps blocking — the direction that costs a stalled
/// node rather than a terminated one.
#[tokio::test(flavor = "current_thread")]
async fn an_unseen_node_keeps_blocking_even_with_an_empty_census() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node_id = insert_drained_node(pool, false).await?;
    insert_started_sandbox(pool, node_id).await?;

    assert_eq!(
        try_mark_terminating(pool, node_id, ResidencyEvidence::NodeCensusAware).await?,
        0,
        "a stale heartbeat must not let an empty census release the node"
    );
    Ok(())
}

/// The refusal diagnostics count residents through the same predicate, so the
/// reason an operator is shown matches the guard that actually refused. A
/// diagnostic that still counted phantoms would report `active_resident` on
/// every refusal and send the operator hunting for sandboxes that do not exist.
#[tokio::test(flavor = "current_thread")]
async fn refusal_diagnostics_count_residents_through_the_same_predicate() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node_id = insert_drained_node(pool, true).await?;
    insert_started_sandbox(pool, node_id).await?;

    let orphan_reap_refusal::OrphanReapRefusal {
        active_residents, ..
    } = orphan_reap_refusal::diagnose(
        pool,
        node_id,
        None,
        SubstrateKind::Kubernetes,
        ResidencyEvidence::NodeCensusAware,
    )
    .await?;
    assert_eq!(
        active_residents, 0,
        "the diagnosis must discount the same rows the guard does"
    );
    Ok(())
}

/// Fail-closed on the legacy-row shape, through the termination UPDATE rather
/// than through the generated SQL string: a NULL `placement_changed_at` means
/// the row's placement age is unknown, which is not evidence of absence, so it
/// must keep holding the node in `drained` even with an empty census and a
/// fresh heartbeat.
#[tokio::test(flavor = "current_thread")]
async fn a_null_placement_age_keeps_blocking_termination() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let node_id = insert_drained_node(pool, true).await?;
    insert_started_sandbox_placed(pool, node_id, None).await?;

    assert_eq!(
        try_mark_terminating(pool, node_id, ResidencyEvidence::NodeCensusAware).await?,
        0,
        "unknown placement age must never be read as census-proven absence"
    );
    Ok(())
}

/// The terminator half of the census-freshness gate, and the gate that actually
/// destroys the node: a fresh heartbeat on a node whose complete-inventory
/// publisher has wedged must not release `drained → terminating`. Every other
/// facet keeps that heartbeat fresh while the census ages, so on the heartbeat
/// alone this UPDATE would fire and terminate a node still holding the VM.
///
/// Paired with node-drain's `a_fresh_heartbeat_with_no_current_census_discounts_nothing`
/// on purpose — the two gates read one predicate from one env var, and a census
/// term present in only one of them is how a node either loses a live sandbox or
/// parks in `drained` forever.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_census_keeps_blocking_termination_however_fresh_the_heartbeat() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    for census in [Census::Stale, Census::Never] {
        let node_id = insert_drained_node_with_census(pool, true, census).await?;
        // The shape that IS released on a node with a current census: settled
        // placement, empty census, fresh heartbeat.
        insert_started_sandbox(pool, node_id).await?;

        assert_eq!(
            try_mark_terminating(pool, node_id, ResidencyEvidence::NodeCensusAware).await?,
            0,
            "{census:?}: an empty census that nobody is updating must not release \
             the node for termination"
        );
    }
    Ok(())
}
