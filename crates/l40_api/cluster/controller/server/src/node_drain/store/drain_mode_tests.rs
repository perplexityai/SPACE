//! Postgres-backed coverage for how this reconciler reads and re-checks
//! `nodes.drain_mode`.
//!
//! What is pinned here:
//!
//! - The **draining listing** keeps returning a node whatever its column says,
//!   and resolves NULL and unrecognized values to gentle. A typed decode would
//!   fail the row and drop the node out of the work list entirely, so a typo
//!   would stop the node being drained at all rather than draining it gently.
//! - The listing is scoped to Kubernetes-managed nodes: a direct node in the
//!   same phase is never handed to this pipeline.
//! - The **evacuation claim** re-asserts `drain_phase = 'draining' AND
//!   drain_mode = 'forced'` inside its own UPDATE, so a tick holding a stale
//!   `Forced` cannot suspend a resident of a drain that has since gone gentle.
//!
//! Scoped to the *suspend* claim deliberately: it is not a general mid-tick
//! guarantee for the tick. `abandon_stale_resident_sandboxes_query` runs earlier
//! in the same `handle_draining_node` and is gated only on the tick's in-memory
//! `mode.evacuates_residents()` — its SQL re-asserts `drain_phase = 'draining'`
//! with no `drain_mode` conjunct — so a stale `Forced` can still flip an aged
//! transient to `lifecycle = 'failed'` on a node that is now gentle. In-place
//! escalation does not widen that gap: reaching `forced → gentle` still takes
//! `:undrain` plus a fresh `:drain`, because the admin endpoint refuses the
//! in-place downgrade. It is called out here so the claim above is not read as
//! covering the whole tick.

use pplx_space_accounts::NodeId;

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};

use super::tests::seed;
use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Register a node of `managed_by` and start its drain in `drain_phase` with
/// the given mode. `mode = None` leaves the column NULL — the shape of a row
/// whose writer set no mode.
async fn insert_drained_node(
    pool: &PgPool,
    node_id: NodeId,
    managed_by: SubstrateKind,
    drain_phase: &'static str,
    mode: Option<NodeDrainMode>,
) -> TestResult {
    match managed_by {
        SubstrateKind::Kubernetes => {
            let name = format!("worker-{}.synthetic.internal", node_id.as_uuid().simple());
            seed::register_node(
                pool,
                node_id,
                &name,
                "uid-synthetic",
                "10.0.0.77",
                "registered",
            )
            .await?;
        }
        SubstrateKind::Space => {
            register_node(
                pool,
                node_id,
                &RegistryNodeWrite {
                    address: Some("10.0.0.77"),
                    role: NodeRole::Worker,
                    managed_by,
                    state: None,
                    stamp_heartbeat: false,
                },
            )
            .await?;
        }
    }
    seed::start_drain(pool, node_id, drain_phase, mode).await
}

/// Store an arbitrary string in `drain_mode`, bypassing [`NodeDrainMode`]
/// entirely. Possible because the column carries no `CHECK` constraint — the
/// closed set is enforced in application code — which is exactly the condition
/// the lenient column read exists for: a mode a newer release writes is such
/// a string to this one after a rollback.
async fn write_raw_mode(pool: &PgPool, node_id: NodeId, raw: &str) -> TestResult {
    sqlx::query(sql!("UPDATE nodes SET drain_mode = $2 WHERE id = $1"))
        .bind(node_id)
        .bind(raw)
        .execute(pool)
        .await?;
    Ok(())
}

/// The evacuation claim refuses a node that is no longer force-draining.
///
/// The reconciler resolves a node's mode when it lists draining nodes and then
/// works through that node's residents. An operator who lands `:undrain` followed
/// by a gentle `:drain` inside that window leaves the tick holding a stale
/// `Forced`, and without the claim re-asserting the node's state it would suspend
/// and migrate residents of a drain that is now explicitly gentle. Checking it in
/// the claim makes the decision atomic with the write.
#[tokio::test(flavor = "current_thread")]
async fn evacuation_claim_refuses_a_node_that_turned_gentle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_drained_node(
        &db.pool,
        node_id,
        SubstrateKind::Kubernetes,
        PHASE_DRAINING,
        Some(NodeDrainMode::Forced),
    )
    .await?;
    let sandbox_id = seed::started_on(&db.pool, node_id).await?;

    // While the node is still forced, the claim takes the sandbox.
    assert!(
        claim_evacuation_suspend(&db.pool, sandbox_id, node_id, SandboxLifecycle::Started,).await?,
        "a forced drain must be claimable"
    );

    // Reset the sandbox as a failed evacuation suspend does, then model the
    // operator's undrain + gentle re-drain.
    if !revert_evacuation_suspend_claim(&db.pool, sandbox_id, SandboxLifecycle::Started).await? {
        return Err("the claim's revert must put the sandbox back".into());
    }
    let regentled = update_drain_columns(
        &db.pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(NodeDrainMode::Gentle),
        },
    )
    .await?;
    if !regentled {
        return Err("the gentle re-drain must write the node's row".into());
    }

    assert!(
        !claim_evacuation_suspend(&db.pool, sandbox_id, node_id, SandboxLifecycle::Started,)
            .await?,
        "a gentle drain must not be claimable, even from a tick that listed it as forced"
    );
    let lifecycle = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?
        .lifecycle;
    assert_eq!(
        lifecycle, "started",
        "and the sandbox must be left running, not moved to suspending"
    );
    Ok(())
}

/// A typo stored in `drain_mode` must not break the drain work list.
///
/// With no `CHECK` on the column, `'gently'` is a value Postgres will accept
/// from any writer, so this is reachable in production rather than hypothetical.
/// The listing has to keep returning the node (a typed `Option<NodeDrainMode>`
/// decode would fail the row and drop it out of the reconciler's work list
/// entirely, so the node would stop being drained at all) and has to resolve it
/// to gentle rather than to the evacuating mode.
#[tokio::test(flavor = "current_thread")]
async fn unrecognized_column_value_still_lists_the_node_as_a_gentle_drain() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_drained_node(
        &db.pool,
        node_id,
        SubstrateKind::Kubernetes,
        PHASE_DRAINING,
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    write_raw_mode(&db.pool, node_id, "gently").await?;

    let rows: Vec<(NodeId, Option<String>)> = drain_reads::nodes_in_drain_phase_with_mode(
        &db.pool,
        NodeDrainPhase::Draining,
        SubstrateKind::Kubernetes,
    )
    .await?
    .into_iter()
    .map(|row| (row.id, row.drain_mode))
    .collect();
    let raw = rows
        .iter()
        .find(|(id, _)| *id == node_id)
        .map(|(_, mode)| mode.clone())
        .ok_or("the node must still appear in the draining listing")?;
    assert_eq!(raw.as_deref(), Some("gently"));
    assert_eq!(
        NodeDrainMode::from_column_str(raw.as_deref()),
        NodeDrainMode::Gentle,
        "an unrecognized mode must not select the evacuating branch"
    );
    Ok(())
}

/// The listing carries the mode, and a NULL column reads as gentle — the
/// reconciler must not evacuate a node's residents on the strength of a mode
/// nobody set.
#[tokio::test(flavor = "current_thread")]
async fn draining_listing_reports_mode_with_null_reading_as_gentle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let gentle = NodeId::new();
    let forced = NodeId::new();
    let null_mode = NodeId::new();
    insert_drained_node(
        &db.pool,
        gentle,
        SubstrateKind::Kubernetes,
        PHASE_DRAINING,
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_drained_node(
        &db.pool,
        forced,
        SubstrateKind::Kubernetes,
        PHASE_DRAINING,
        Some(NodeDrainMode::Forced),
    )
    .await?;
    insert_drained_node(
        &db.pool,
        null_mode,
        SubstrateKind::Kubernetes,
        PHASE_DRAINING,
        None,
    )
    .await?;

    let rows: Vec<(NodeId, Option<String>)> = drain_reads::nodes_in_drain_phase_with_mode(
        &db.pool,
        NodeDrainPhase::Draining,
        SubstrateKind::Kubernetes,
    )
    .await?
    .into_iter()
    .map(|row| (row.id, row.drain_mode))
    .collect();
    let observed: HashMap<NodeId, NodeDrainMode> = rows
        .into_iter()
        .map(|(id, mode)| (id, NodeDrainMode::from_column_str(mode.as_deref())))
        .collect();

    assert_eq!(observed.get(&gentle), Some(&NodeDrainMode::Gentle));
    assert_eq!(observed.get(&forced), Some(&NodeDrainMode::Forced));
    assert_eq!(observed.get(&null_mode), Some(&NodeDrainMode::Gentle));
    Ok(())
}

/// The draining work list binds the Kubernetes substrate: a direct node in
/// the same phase is never handed to the Kubernetes drain pipeline.
#[tokio::test(flavor = "current_thread")]
async fn draining_listing_skips_direct_nodes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let k8s_node = NodeId::new();
    let direct_node = NodeId::new();
    for (node_id, managed_by) in [
        (k8s_node, SubstrateKind::Kubernetes),
        (direct_node, SubstrateKind::Space),
    ] {
        insert_drained_node(&db.pool, node_id, managed_by, PHASE_DRAINING, None).await?;
    }

    let rows: Vec<(NodeId, Option<String>)> = drain_reads::nodes_in_drain_phase_with_mode(
        &db.pool,
        NodeDrainPhase::Draining,
        SubstrateKind::Kubernetes,
    )
    .await?
    .into_iter()
    .map(|row| (row.id, row.drain_mode))
    .collect();
    let listed: Vec<NodeId> = rows.into_iter().map(|(id, _)| id).collect();
    assert_eq!(listed, vec![k8s_node]);
    Ok(())
}
