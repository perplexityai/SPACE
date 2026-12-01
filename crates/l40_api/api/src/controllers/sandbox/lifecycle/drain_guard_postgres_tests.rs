use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;

use super::*;
use axum::{http::StatusCode, response::IntoResponse};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase, NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::drain_v2::finish_v2_cancel;
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};

use pplx_space_test_env::TestResult;

/// Insert a node draining in **forced** mode, which is the mode every gate
/// assertion in this file is about: the 409s exist to stop users racing the
/// evacuation pipeline, and only a forced drain has one. The gentle and NULL
/// cases state their mode through [`insert_node_with_mode`], and
/// [`set_drain`] re-phases a node already inserted.
async fn insert_node(
    pool: &PgPool,
    node_id: NodeId,
    drain_phase: Option<&'static str>,
) -> TestResult {
    insert_node_with_mode(pool, node_id, drain_phase, Some(NodeDrainMode::Forced)).await
}

async fn insert_node_with_mode(
    pool: &PgPool,
    node_id: NodeId,
    drain_phase: Option<&'static str>,
    drain_mode: Option<NodeDrainMode>,
) -> TestResult {
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.1"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Kubernetes,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    set_drain(pool, node_id, drain_phase, drain_mode).await
}

/// Write `node_id`'s drain phase and mode, a NULL mode included. No node here
/// records a drain start, so clearing it, which a NULL mode needs, changes
/// nothing else.
async fn set_drain(
    pool: &PgPool,
    node_id: NodeId,
    drain_phase: Option<&'static str>,
    drain_mode: Option<NodeDrainMode>,
) -> TestResult {
    let written = update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: drain_phase,
            set_started_at: false,
            clear_started_at: drain_mode.is_none(),
            terminate_decrement_capacity: None,
            drain_mode,
        },
    )
    .await?;
    if !written {
        return Err(format!("node {node_id} has no row to drain").into());
    }
    Ok(())
}

/// The Kubernetes Node UID [`map_k8s_node`] registers `node_id` under.
fn k8s_node_uid(node_id: NodeId) -> String {
    format!("uid-{node_id}")
}

/// Map `node_id`, already inserted, to the Kubernetes node `k8s_node_name`.
async fn map_k8s_node(pool: &PgPool, node_id: NodeId, k8s_node_name: &str) -> TestResult {
    let uid = k8s_node_uid(node_id);
    let mut conn = pool.acquire().await?;
    let registered = register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id,
            name: k8s_node_name,
            uid: &uid,
            role: NodeRole::Worker,
            address: None,
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err(format!("node {node_id} takes the mapping to {k8s_node_name}").into());
    }
    Ok(())
}

async fn insert_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, target_node_id,
             network_policy_override_json, network_policy_generation
         )
         VALUES (
             $1,
             '00000000-0000-0000-0000-000000000010',
             '00000000-0000-0000-0000-000000000001',
             $2, 'unplaced', 'k8s',
             $3, $4,
             $5, 1
         )"
    ))
    .bind(sandbox_id)
    .bind(lifecycle)
    .bind(active_node_id)
    .bind(target_node_id)
    .bind(sqlx::types::Json(
        &pplx_space_net_common::NetworkPolicyV1::default(),
    ))
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ensure_resolved_node_not_draining_blocks_via_active_node_id() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "suspended",
        Some(node_id),
        Some(node_id),
    )
    .await?;

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake)
        .await
        .expect_err("expected drain to block placement");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    assert!(err.to_string().contains("draining"));
    Ok(())
}

// Failing test for the iter-2 codex finding: when `finish_suspended_execution`
// clears `active_node_id` but leaves `target_node_id` pointing at the
// draining node, a guard that only inspects `active_node_id` would let the
// doomed restore through. The query must `COALESCE(target_node_id,
// active_node_id)` and still see the drain phase.
#[tokio::test(flavor = "current_thread")]
async fn ensure_resolved_node_not_draining_blocks_via_target_node_id_when_active_is_null()
-> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    // `active_node_id = NULL` mirrors `finish_suspended_execution`'s state;
    // `target_node_id` still pins the restore pod to the source node.
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, Some(node_id)).await?;

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("post-suspend restore must still 409 because target_node_id is draining");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ensure_resolved_node_not_draining_passes_when_both_columns_null() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, None).await?;

    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Start)
        .await
        .expect("truly unplaced sandbox has no draining node to race");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ensure_resolved_node_not_draining_passes_when_node_drain_phase_is_null() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, None).await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "suspended",
        Some(node_id),
        Some(node_id),
    )
    .await?;

    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake)
        .await
        .expect("non-draining node must pass the guard");
    Ok(())
}

// Pairing dormant lifecycle with a draining target_node_id is the
// post-suspend "restore via auto-wake on connect" race: ECW envd connects
// to a paused sandbox, substrate auto-wakes, and `target_node_id` pins
// the new pod back to the cordoned source node.
#[tokio::test(flavor = "current_thread")]
async fn drain_gate_blocks_dormant_sandbox_on_draining_target_node() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, Some(node_id)).await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    assert_eq!(sandbox.lifecycle, "suspended");

    let err = ensure_access_path_not_blocked_by_drain(&db.pool, &sandbox, SandboxAction::Spaced)
        .await
        .expect_err("dormant + draining-target should 409");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// Regression: a *gentle* primary must not mask a blocking fallback.
//
// `preferred_restore_node_name` falls back to the latest execution's k8s node
// when the primary placement column has no `node_k8s` mapping, so that fallback
// is the node placement actually lands on. A non-blocking primary therefore
// cannot end the search: returning it would skip a fallback that is
// mid-evacuation, and the sandbox would be re-placed onto the node being
// evacuated.
#[tokio::test(flavor = "current_thread")]
async fn gentle_primary_does_not_mask_a_forced_fallback() -> TestResult {
    let db = pg_test_db().await?;
    let primary_id = NodeId::new();
    let fallback_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let fallback_k8s_name = format!("forced-fallback-{}", sandbox_id.as_uuid().simple());
    // Primary: gentle-draining, deliberately WITHOUT a `node_k8s` mapping, which
    // is what makes the substrate fall back to the executions node.
    insert_node_with_mode(
        &db.pool,
        primary_id,
        Some("draining"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_node_with_mode(
        &db.pool,
        fallback_id,
        Some("draining"),
        Some(NodeDrainMode::Forced),
    )
    .await?;
    map_k8s_node(&db.pool, fallback_id, &fallback_k8s_name).await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "suspended",
        Some(primary_id),
        Some(primary_id),
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-gentle-mask', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&fallback_k8s_name)
    .execute(&db.pool)
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::mode),
        Some(NodeDrainMode::Forced),
        "the blocking fallback must win over the non-blocking primary"
    );

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("a forced-draining fallback must 409 even behind a gentle primary");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// The other side of the masking fix: a *mapped* gentle primary is the whole
// answer, and a stale execution row must not 409 against it.
//
// The substrate consults the executions fallback only when the primary can't be
// resolved to a k8s node. So when the primary is mapped and gently draining,
// that is where placement lands — an older execution naming some since-drained
// node is history, and blocking on it would deny a sandbox sitting on a
// perfectly serviceable node.
#[tokio::test(flavor = "current_thread")]
async fn mapped_gentle_primary_ignores_a_stale_blocking_execution() -> TestResult {
    let db = pg_test_db().await?;
    let primary_id = NodeId::new();
    let stale_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let primary_k8s_name = format!("mapped-gentle-{}", sandbox_id.as_uuid().simple());
    let stale_k8s_name = format!("stale-drained-{}", sandbox_id.as_uuid().simple());
    insert_node_with_mode(
        &db.pool,
        primary_id,
        Some("draining"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    // The primary IS mapped — that is what makes the fallback unreachable.
    map_k8s_node(&db.pool, primary_id, &primary_k8s_name).await?;
    // A node the sandbox used to run on, now terminating.
    insert_node_with_mode(
        &db.pool,
        stale_id,
        Some("terminating"),
        Some(NodeDrainMode::Forced),
    )
    .await?;
    map_k8s_node(&db.pool, stale_id, &stale_k8s_name).await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "started",
        Some(primary_id),
        Some(primary_id),
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-stale-history', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&stale_k8s_name)
    .execute(&db.pool)
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::mode),
        Some(NodeDrainMode::Gentle),
        "the mapped primary is the answer; the stale execution must not win"
    );
    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake).await?;
    Ok(())
}

// Same shape among multi-role siblings: one physical k8s node can map to several
// SPACE `nodes` rows, and they can now differ in mode. An arbitrary `LIMIT 1`
// pick would decide whether the gate fires, so every sibling is resolved and any
// blocking one wins.
#[tokio::test(flavor = "current_thread")]
async fn forced_sibling_wins_over_gentle_sibling_on_the_same_k8s_node() -> TestResult {
    let db = pg_test_db().await?;
    let gentle_id = NodeId::new();
    let forced_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let shared_k8s_name = format!("shared-mixed-{}", sandbox_id.as_uuid().simple());
    insert_node_with_mode(
        &db.pool,
        gentle_id,
        Some("draining"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_node_with_mode(
        &db.pool,
        forced_id,
        Some("draining"),
        Some(NodeDrainMode::Forced),
    )
    .await?;
    for node_id in [gentle_id, forced_id] {
        map_k8s_node(&db.pool, node_id, &shared_k8s_name).await?;
    }
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-mixed-siblings', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&shared_k8s_name)
    .execute(&db.pool)
    .await?;

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("a forced sibling must 409 regardless of sibling ordering");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// A gentle drain is the mode where a resident sandbox keeps working. Both
// gates must stay open for the whole `draining` window — the reconciler is not
// migrating anything, so there is no pipeline for the user to race, and a 409
// here would be the disruption the operator declined by choosing gentle.
#[tokio::test(flavor = "current_thread")]
async fn gentle_drain_does_not_block_access_or_placement_while_draining() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node_with_mode(
        &db.pool,
        node_id,
        Some("draining"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "started",
        Some(node_id),
        Some(node_id),
    )
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state,
        Some(NodeDrain::V1 {
            phase: NodeDrainPhase::Draining,
            mode: NodeDrainMode::Gentle,
        }),
        "the gate must read the mode off the node row, not assume forced"
    );

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    ensure_access_path_not_blocked_by_drain(&db.pool, &sandbox, SandboxAction::Spaced).await?;
    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake).await?;
    Ok(())
}

// Gentle mode opens the gate for `draining` only. Once the node reaches
// `drained` it is waiting to be terminated, so re-placing a sandbox on it is
// wrong in either mode — this is the phase where the same node that just
// allowed traffic has to start refusing it.
#[tokio::test(flavor = "current_thread")]
async fn gentle_drain_still_blocks_once_the_node_is_drained() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node_with_mode(
        &db.pool,
        node_id,
        Some("drained"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, Some(node_id)).await?;

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("a drained node must 409 regardless of drain mode");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    assert!(err.to_string().contains("drained"));
    Ok(())
}

// The operator-visible property: once a gently-draining node's `drain_mode`
// becomes `forced`, the gate treats it exactly as one drained forced from the
// start. Nothing on this path reads how the mode came to be `forced` — the gate
// re-reads the column per request — so the same sandbox that was served a moment
// ago starts 409ing with no api-server state to invalidate and no coordination
// with whoever wrote the column.
//
// The mode is moved here through `set_drain` (the store's
// `update_drain_columns`) rather than through the admin endpoint: this file's
// subject is the gate, and driving `:drain` would need the whole handler. The
// endpoint-to-column wiring is covered elsewhere rather than here —
// `node_store::in_flight_drain_tests` covers the write,
// `routes::admin::nodes::tests` covers the transition table, and
// `routes::admin::nodes::drain_handler_tests` drives a real `:drain` against an
// already-draining row. So writing the column without the endpoint is a
// scoping choice, not a gap.
#[tokio::test(flavor = "current_thread")]
async fn escalating_a_gentle_drain_to_forced_closes_the_gate() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node_with_mode(
        &db.pool,
        node_id,
        Some("draining"),
        Some(NodeDrainMode::Gentle),
    )
    .await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "started",
        Some(node_id),
        Some(node_id),
    )
    .await?;
    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake).await?;

    set_drain(
        &db.pool,
        node_id,
        Some("draining"),
        Some(NodeDrainMode::Forced),
    )
    .await?;

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake)
        .await
        .expect_err("an escalated drain must start blocking immediately");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// The substrate's `access_runtime_client` calls `ensure_pod_exists` for
// **any** recoverable-live lifecycle when the pod IP disappears or the
// node-api is unreachable; that recovery re-pins the pod to
// `target_node_id`. So a `started` sandbox on a draining node whose
// runtime momentarily goes unreachable will be re-placed on the cordoned
// source node unless the gate fires unconditionally. The earlier
// dormant-only gate let this case through; this test pins the contract
// down at "any drain phase, any lifecycle, blocks the access path".
#[tokio::test(flavor = "current_thread")]
async fn drain_gate_blocks_running_sandbox_on_draining_node() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "started",
        Some(node_id),
        Some(node_id),
    )
    .await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    assert_eq!(sandbox.lifecycle, "started");

    let err = ensure_access_path_not_blocked_by_drain(&db.pool, &sandbox, SandboxAction::Spaced)
        .await
        .expect_err(
            "running sandbox on draining node must 409 — substrate recovery would re-pin \
         the pod to target_node_id otherwise",
        );
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// Companion to `..._via_sandbox_k8s_executions_fallback` below: the
// substrate also falls back to the executions table when **primary**
// placement (`target_node_id` / `active_node_id`) is set but the
// corresponding `node_k8s` mapping is missing. In that case
// `preferred_restore_node_name` logs a warning and uses the executions
// node, so the guard has to consult the fallback path even when the
// primary node row exists.
#[tokio::test(flavor = "current_thread")]
async fn drain_gate_blocks_when_primary_node_lacks_k8s_mapping_and_fallback_is_draining()
-> TestResult {
    let db = pg_test_db().await?;
    let primary_id = NodeId::new();
    let fallback_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let fallback_k8s_name = format!("draining-fallback-{}", sandbox_id.as_uuid().simple());
    // Primary node row exists with NO drain phase and (critically) no
    // `node_k8s` mapping — the substrate cannot use it for the restore
    // pod's affinity, so it falls back to the executions table.
    insert_node(&db.pool, primary_id, None).await?;
    insert_node(&db.pool, fallback_id, Some("draining")).await?;
    map_k8s_node(&db.pool, fallback_id, &fallback_k8s_name).await?;
    // Sandbox placement points at the unmapped primary; the executions
    // fallback row points at a different, draining node.
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "suspended",
        Some(primary_id),
        Some(primary_id),
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-B', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&fallback_k8s_name)
    .execute(&db.pool)
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::phase),
        Some(NodeDrainPhase::Draining),
        "fallback executions node must surface the drain when primary's node_k8s mapping is missing"
    );

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("primary-unmapped + draining-fallback must 409");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// `node_k8s.k8s_node_name` has no unique constraint, so a single
// physical k8s node can have multiple SPACE `nodes` rows mapped to it
// (e.g. worker + builder role rows sharing the same node name). The
// fallback path must check every such row for a non-NULL drain_phase,
// otherwise a sibling non-draining row could mask a draining sibling
// and let the gate pass on a node that's actually being drained.
#[tokio::test(flavor = "current_thread")]
async fn drain_gate_fallback_finds_draining_row_among_multi_role_node_k8s_siblings() -> TestResult {
    let db = pg_test_db().await?;
    let healthy_id = NodeId::new();
    let draining_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let shared_k8s_name = format!("shared-node-{}", sandbox_id.as_uuid().simple());
    insert_node(&db.pool, healthy_id, None).await?;
    insert_node(&db.pool, draining_id, Some("draining")).await?;
    // Two `node_k8s` rows pointing at the same physical k8s node name —
    // the same shape worker + builder duplication produces. The healthy
    // row would be picked first by the old `LIMIT 1`-before-filter SQL.
    map_k8s_node(&db.pool, healthy_id, &shared_k8s_name).await?;
    map_k8s_node(&db.pool, draining_id, &shared_k8s_name).await?;
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-multi', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&shared_k8s_name)
    .execute(&db.pool)
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::phase),
        Some(NodeDrainPhase::Draining),
        "fallback must surface the draining sibling even when a healthy sibling shares the k8s node name"
    );

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("multi-role-row fallback with a draining sibling must 409");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

// `forget_pod_tracking` clears both `active_node_id` and `target_node_id`
// after a tracked pod disappears but leaves the most recent
// `sandbox_k8s_executions.k8s_node_name` behind, and
// `preferred_restore_node_name` falls back to that name. A guard that
// only joined the two placement columns would pass here and let the
// substrate create a pod pinned to the draining source node. This test
// pins that fallback into the drain SQL.
#[tokio::test(flavor = "current_thread")]
async fn drain_gate_blocks_via_sandbox_k8s_executions_fallback() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let k8s_node_name = format!("draining-node-{}", sandbox_id.as_uuid().simple());
    insert_node(&db.pool, node_id, Some("draining")).await?;
    map_k8s_node(&db.pool, node_id, &k8s_node_name).await?;
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-A', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&k8s_node_name)
    .execute(&db.pool)
    .await?;

    let state = fetch_active_node_drain_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::phase),
        Some(NodeDrainPhase::Draining),
        "executions fallback must surface the draining node when both placement columns are NULL"
    );

    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Restore)
        .await
        .expect_err("executions-fallback to a draining node must 409");
    assert_eq!(err.clone().into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

/// A fresh ready full snapshot with a storage location, which makes a
/// `suspended` / `restoring` row portable for restore affinity.
async fn insert_fresh_ready_snapshot(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp)
         VALUES ($1, $2, 'full', 'ready', NOW())"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
         VALUES ($1, $2)"
    ))
    .bind(snapshot_id)
    .bind(format!("s3://test-bucket/{snapshot_id}"))
    .execute(pool)
    .await?;
    Ok(())
}

/// Keep `sqlx::query` events enabled for the whole test process.
///
/// Scoped subscribers on other test threads come and go concurrently, and a
/// callsite-interest rebuild racing ours can compute the global max level (and
/// cached interest) from a dispatcher set that no longer includes ours, which
/// silently drops every event we meant to count. One process-lifetime
/// dispatcher that accepts everything keeps each rebuild's answer "enabled";
/// events still reach only the subscriber in scope on this thread.
fn keep_query_events_enabled() {
    static ALWAYS_ENABLED: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    ALWAYS_ENABLED.get_or_init(|| tracing::Dispatch::new(tracing_subscriber::registry()));
    tracing::callsite::rebuild_interest_cache();
}

/// The `sql!` locators of every statement `fetch_active_node_drain_state`
/// sends for `sandbox_id`.
async fn drain_gate_statements(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(Option<NodeDrain>, Vec<String>)> {
    let (state, statements) = statements_of(fetch_active_node_drain_state(pool, sandbox_id)).await;
    Ok((state?, statements))
}

/// What `call` answers, and the `sql!` locators of every statement it sends.
async fn statements_of<T>(call: impl std::future::Future<Output = T>) -> (T, Vec<String>) {
    use pplx_space_observability::test_capture::{CapturedEventsLayer, field_value};
    use tracing_subscriber::layer::SubscriberExt;

    let layer = CapturedEventsLayer::new().with_target("sqlx::query");
    let events = layer.events();
    let state = {
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        keep_query_events_enabled();
        call.await
    };
    let statements = events
        .events()
        .iter()
        .map(|event| {
            let summary = field_value(event, "summary").unwrap_or_default();
            let statement = field_value(event, "db.statement").unwrap_or_default();
            let sql = if statement.is_empty() {
                summary
            } else {
                statement
            };
            sql.trim_start()
                .strip_prefix("/*")
                .and_then(|rest| rest.split_once("*/"))
                .map_or_else(|| sql.to_string(), |(locator, _)| locator.to_string())
        })
        .collect();
    (state, statements)
}

#[tokio::test(flavor = "current_thread")]
async fn portable_suspended_sandbox_bypasses_a_forced_drain_in_one_read() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("terminating")).await?;
    insert_sandbox(&db.pool, sandbox_id, "suspended", None, Some(node_id)).await?;
    insert_fresh_ready_snapshot(&db.pool, sandbox_id).await?;

    let (state, statements) = drain_gate_statements(&db.pool, sandbox_id).await?;
    assert_eq!(state, None);
    assert_eq!(statements.len(), 1, "{statements:#?}");
    ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake).await?;

    // The same snapshot does not release a live sandbox: its VM memory on the
    // node, not the snapshot, is canonical.
    let started = sandbox_store::action_stamp::stamp_action_lifecycle(
        &db.pool,
        sandbox_id,
        sandbox_store::action_stamp::ActionStamp::Start(
            sandbox_store::action_stamp::StartSubstrate::LeavesSuspended,
        ),
    )
    .await?;
    if !started {
        return Err("the suspended row takes a start's stamp".into());
    }
    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake)
        .await
        .expect_err("a live sandbox on a terminating node is blocked");
    assert_eq!(err.into_response().status(), StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn mapped_primary_drain_state_is_one_read() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, None).await?;
    map_k8s_node(&db.pool, node_id, "worker-a").await?;
    insert_sandbox(&db.pool, sandbox_id, "started", Some(node_id), None).await?;

    let (state, statements) = drain_gate_statements(&db.pool, sandbox_id).await?;
    assert_eq!(state, None);
    assert_eq!(statements.len(), 1, "{statements:#?}");

    set_drain(
        &db.pool,
        node_id,
        Some("drained"),
        Some(NodeDrainMode::Forced),
    )
    .await?;
    let (state, statements) = drain_gate_statements(&db.pool, sandbox_id).await?;
    assert_eq!(
        state.and_then(NodeDrain::phase),
        Some(NodeDrainPhase::Drained)
    );
    assert_eq!(statements.len(), 1, "{statements:#?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn missing_sandbox_has_no_drain_state() -> TestResult {
    let db = pg_test_db().await?;
    let (state, statements) = drain_gate_statements(&db.pool, SandboxId::new()).await?;
    assert_eq!(state, None);
    // No row, so no primary; the executions fallback still runs, as before.
    assert_eq!(statements.len(), 2, "{statements:#?}");
    Ok(())
}

/// Make `node_id`'s drain a v2 one in `phase` (`None`: its cancel pending),
/// as the admin route writes it: no mode, and `drain_status` with a deadline
/// `deadline` seconds from now and, as a node would have reported, every
/// sandbox of `pending` pending. The gates read none of the status.
async fn set_v2_drain(
    pool: &PgPool,
    node_id: NodeId,
    phase: Option<&str>,
    deadline: i64,
    pending: &[SandboxId],
) -> TestResult {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let status = serde_json::json!({
        "generation": 1,
        "deadline_at": now + deadline,
        "report": {
            "reported_at": now,
            "evacuated_grew_at": now,
            "pending": pending.iter().map(|sandbox_id| serde_json::json!({
                "sandbox_id": sandbox_id.to_string(), "wait": "moving", "running": true,
            })).collect::<Vec<_>>(),
        },
    });
    sqlx::query(sql!(
        "UPDATE nodes SET drain_engine = 'v2', drain_phase = $2, drain_mode = NULL,
                          drain_status = $3
          WHERE id = $1"
    ))
    .bind(node_id)
    .bind(phase)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(())
}

/// The refusal a v2 drain gives: a 503 with `Retry-After`.
fn assert_retryable(err: ControllerError, case: &str) {
    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{case}");
    assert!(
        response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "{case}"
    );
}

/// The sandboxes of one node, in each lifecycle the v2 tests ask about.
struct V2Residents {
    running: SandboxId,
    paused: SandboxId,
    stopped: SandboxId,
}

async fn v2_residents(pool: &PgPool, node_id: NodeId) -> TestResult<V2Residents> {
    let residents = V2Residents {
        running: SandboxId::new(),
        paused: SandboxId::new(),
        stopped: SandboxId::new(),
    };
    for (sandbox_id, lifecycle) in [
        (residents.running, "started"),
        (residents.paused, "paused"),
        (residents.stopped, "stopped"),
    ] {
        insert_sandbox(pool, sandbox_id, lifecycle, Some(node_id), Some(node_id)).await?;
    }
    Ok(residents)
}

/// While a v2 drain is `draining`, before its deadline or past it, and with
/// its cancel pending, its node is sealed: a started sandbox's calls go
/// through, its wake included, and so does every sandbox's suspend, stop,
/// pause, kill and stats read; every activation of a sandbox that isn't
/// running is refused with a 503 and `Retry-After`: a start, wake, restore,
/// resume or implicit wake. The gate reads the shared columns only: what
/// the stored status says of the deadline or of a sandbox changes nothing.
/// Once the cancel finished, nothing is refused.
#[tokio::test(flavor = "current_thread")]
async fn a_draining_v2_drain_refuses_only_activations_with_a_503() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    let V2Residents {
        running,
        paused,
        stopped,
    } = v2_residents(&db.pool, node_id).await?;
    let open = [
        (running, SandboxAction::Spaced),
        (running, SandboxAction::Stats),
        (running, SandboxAction::Wake),
        (running, SandboxAction::Start),
        (running, SandboxAction::Suspend),
        (running, SandboxAction::Pause),
        (running, SandboxAction::Stop),
        (paused, SandboxAction::Suspend),
        (paused, SandboxAction::Kill),
        (paused, SandboxAction::Stats),
        (stopped, SandboxAction::Kill),
        (stopped, SandboxAction::Stats),
    ];
    let refused = [
        (paused, SandboxAction::Wake),
        (paused, SandboxAction::Resume),
        (
            paused,
            SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
        ),
        (paused, SandboxAction::Spaced),
        (stopped, SandboxAction::Start),
        (stopped, SandboxAction::Restore),
    ];
    for (case, phase, deadline) in [
        ("draining, holding", Some("draining"), 600),
        ("draining, evacuating", Some("draining"), -60),
        ("cancel pending", None, -60),
    ] {
        set_v2_drain(&db.pool, node_id, phase, deadline, &[running, paused]).await?;
        for (sandbox_id, action) in open {
            ensure_resolved_node_not_draining(&db.pool, sandbox_id, action)
                .await
                .unwrap_or_else(|err| panic!("{case}: {action:?} on {sandbox_id}: {err:?}"));
        }
        for (sandbox_id, action) in refused {
            let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, action)
                .await
                .expect_err("the sealed node refuses it");
            // The gate's refusal of a paused sandbox's activation, its resume
            // included, waits for the drain, deferred: the sealed node's own
            // refusal of a resume, which spends the budget, comes only past
            // this gate.
            if sandbox_id == paused {
                assert_eq!(
                    err.retry_after_cause(),
                    Some(crate::controllers::ControllerRetryAfterCause::NodeDrain),
                    "{case}: {action:?}"
                );
            }
            assert_retryable(err, &format!("{case}: {action:?} on {sandbox_id}"));
        }
    }
    if !finish_v2_cancel(&db.pool, node_id, 1, None).await? {
        return Err("the pending cancel of generation 1 finishes".into());
    }
    for (sandbox_id, action) in refused {
        ensure_resolved_node_not_draining(&db.pool, sandbox_id, action).await?;
    }
    Ok(())
}

/// A v2 drain `drained` or `terminating` blocks everything, a running
/// sandbox's calls included, as v1 does in those phases, and every refusal
/// is a 503 with `Retry-After`. So does a drain under an engine this build
/// doesn't know, which fails closed.
#[tokio::test(flavor = "current_thread")]
async fn a_drained_or_unknown_v2_drain_blocks_everything_with_a_503() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    let V2Residents {
        running, stopped, ..
    } = v2_residents(&db.pool, node_id).await?;
    for (case, engine, phase) in [
        ("drained", "v2", "drained"),
        ("terminating", "v2", "terminating"),
        ("an unknown engine", "v3", "draining"),
    ] {
        set_v2_drain(&db.pool, node_id, Some(phase), -60, &[]).await?;
        sqlx::query(sql!("UPDATE nodes SET drain_engine = $2 WHERE id = $1"))
            .bind(node_id)
            .bind(engine)
            .execute(&db.pool)
            .await?;
        for (sandbox_id, action) in [
            (running, SandboxAction::Spaced),
            (running, SandboxAction::Wake),
            (stopped, SandboxAction::Start),
        ] {
            let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, action)
                .await
                .expect_err("the drain blocks it");
            assert_retryable(err, &format!("{case}: {action:?}"));
        }
    }
    Ok(())
}

/// A drain phase this build doesn't know fails the gate's read with a decode
/// error, as before v2, under either engine: only an engine it doesn't know
/// reads as a drain that fails closed.
#[tokio::test(flavor = "current_thread")]
async fn an_unknown_drain_phase_fails_the_gate_read_under_either_engine() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    let V2Residents { running, .. } = v2_residents(&db.pool, node_id).await?;
    sqlx::query(sql!(
        "ALTER TABLE nodes DROP CONSTRAINT nodes_drain_phase_check"
    ))
    .execute(&db.pool)
    .await?;
    for engine in [None, Some("v2")] {
        sqlx::query(sql!(
            "UPDATE nodes SET drain_engine = $2, drain_phase = 'unrecognized-phase'
              WHERE id = $1"
        ))
        .bind(node_id)
        .bind(engine)
        .execute(&db.pool)
        .await?;
        let err = fetch_node_drain_gate(&db.pool, running)
            .await
            .err()
            .expect("an unknown phase fails the read");
        assert!(
            err.kind() == pplx_space_postgres_pool::DbErrorKind::Decode,
            "engine {engine:?}: {err:?}"
        );
    }
    Ok(())
}

/// A v1 drain's refusal stays its 409, whatever its `drain_status` reads,
/// and its gate is still one read.
#[tokio::test(flavor = "current_thread")]
async fn a_v1_drains_refusal_stays_a_409() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(&db.pool, node_id, Some("draining")).await?;
    map_k8s_node(&db.pool, node_id, "worker-v1").await?;
    insert_sandbox(
        &db.pool,
        sandbox_id,
        "started",
        Some(node_id),
        Some(node_id),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_status = '{\"generation\": 1, \"deadline_at\": 0}'::JSONB
          WHERE id = $1"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;
    let err = ensure_resolved_node_not_draining(&db.pool, sandbox_id, SandboxAction::Wake)
        .await
        .expect_err("a forced v1 drain blocks it");
    assert_eq!(err.into_response().status(), StatusCode::CONFLICT);
    set_v2_drain(&db.pool, node_id, Some("draining"), 600, &[]).await?;
    let (state, statements) = drain_gate_statements(&db.pool, sandbox_id).await?;
    assert!(state.is_some_and(NodeDrain::is_v2));
    assert_eq!(
        statements.len(),
        1,
        "a v2 drain's gate is one read: {statements:#?}"
    );
    Ok(())
}

/// Under a draining v2 drain, an access path whose runtime client would wake
/// a dormant sandbox is refused on a suspended row whose snapshot isn't
/// durable elsewhere, with the caller's own action in the 503: a `spaced`
/// connect with an activity and a port open. A started sandbox's access
/// passes that gate; with no pod to reach, its `spaced` fallback and the port
/// open then try to recover its runtime, and the recovery gate refuses that
/// with the same retryable 503 instead of booting it elsewhere.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_refuses_access_that_would_wake_a_dormant_sandbox() -> TestResult {
    use crate::controllers::substrate::Substrate;
    use crate::controllers::substrate::kubernetes::tests::substrate_with_store;

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let suspended = SandboxId::new();
    let running = SandboxId::new();
    insert_node(pool, node_id, Some("draining")).await?;
    insert_sandbox(pool, suspended, "suspended", Some(node_id), Some(node_id)).await?;
    insert_sandbox(pool, running, "started", Some(node_id), Some(node_id)).await?;
    set_v2_drain(pool, node_id, Some("draining"), 600, &[running]).await?;
    let controller = SandboxController::new(Substrate::from_kubernetes(substrate_with_store(
        pool.clone(),
    )));

    for (sandbox_id, refused) in [(suspended, true), (running, false)] {
        let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
            .await?
            .expect("inserted sandbox must be visible");
        // Both rows answer at once: the suspended one at the drain gate, the
        // started one at the recovery gate.
        let wait = std::time::Duration::from_secs(10);
        let spaced = tokio::time::timeout(
            wait,
            crate::controllers::sandbox::spaced::connect_spaced_runtime_client(
                &controller.substrate,
                None,
                true,
                pool,
                &sandbox,
                SandboxApiMetricIdentity::ecw("test"),
                Some(ExecutionActivityKind::Access),
            ),
        )
        .await
        .map(|result| result.err());
        let port = tokio::time::timeout(
            wait,
            controller.ensure_sandbox_port_exposure_applied(pool, &sandbox, 8080, "test"),
        )
        .await
        .map(|result| result.err());
        for (call, error, action) in [("spaced", spaced, "spaced"), ("port", port, "open_port")] {
            let drain_refusal = error
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .filter(|error| {
                    error.status() == 503 && error.to_string().contains("under a node drain")
                });
            if refused {
                let error = drain_refusal.unwrap_or_else(|| {
                    panic!("{call} on the suspended row must be refused: {error:?}")
                });
                assert!(
                    error.to_string().contains(&format!("cannot {action} yet")),
                    "{call}: {error}"
                );
            } else {
                assert!(
                    drain_refusal.is_none(),
                    "{call} on the started row must pass the drain gate: {error:?}"
                );
                let recovery = error
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .filter(|error| {
                        error.status() == 503
                            && error.to_string().contains("is not recovered elsewhere")
                    });
                assert!(
                    recovery.is_some(),
                    "{call} on the started row must stop at the recovery gate: {error:?}"
                );
            }
        }
    }
    Ok(())
}

/// The v2 stop gate's answer for `sandbox_id`, for each action that ends a
/// sandbox stopped: `:stop`/`:force-stop` ([`SandboxAction::Stop`]),
/// `:kill`/`:force-kill` ([`SandboxAction::Kill`]) and a rollback without
/// restart, `:force-rollback`'s included ([`SandboxAction::Rollback`]).
async fn stop_gate(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Vec<Result<(), ControllerError>>> {
    let mut answers = Vec::new();
    for action in [
        SandboxAction::Stop,
        SandboxAction::Kill,
        SandboxAction::Rollback,
    ] {
        answers.push(
            ensure_stop_admitted_by_v2_drain(pool, sandbox_id, action)
                .await
                .map(|_| ()),
        );
    }
    Ok(answers)
}

/// Point `sandbox_id`'s latest execution at `node_id`'s Kubernetes node, the
/// executions fallback the gate reads when both placement columns are NULL.
async fn insert_fallback_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let k8s_node_name = format!("fallback-node-{node_id}");
    map_k8s_node(pool, node_id, &k8s_node_name).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-A', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&k8s_node_name)
    .execute(pool)
    .await?;
    Ok(())
}

/// A stop, a kill or a rollback without restart of a sandbox on a node with
/// a v2 drain recorded is refused with a 503 and `Retry-After` in every
/// phase, the cancel pending included, whether the node is the sandbox's
/// active or its target node and whatever its lifecycle, a portable
/// suspended row included: a v2 drain doesn't move a stopped sandbox. So is
/// one whose placement columns are both NULL and whose latest execution
/// names the node: the gate's drain state comes from the executions
/// fallback. A drain engine this build doesn't know, with no phase, is
/// refused the same way: the gate fails closed. Each refusal waits for the
/// undrain, not for the drain to make the sandbox durable. It follows the
/// node's persisted drain, so it holds on a replica whose
/// `SPACE_DRAIN_V2_ENABLED` is off: the gate reads no switch.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_on_a_v2_drained_node_is_refused_with_a_503() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_node_with_mode(pool, node_id, None, None).await?;
    let residents = v2_residents(pool, node_id).await?;
    let suspended = SandboxId::new();
    insert_sandbox(pool, suspended, "suspended", Some(node_id), None).await?;
    insert_fresh_ready_snapshot(pool, suspended).await?;
    let targeting = SandboxId::new();
    insert_sandbox(pool, targeting, "started", None, Some(node_id)).await?;
    let unplaced = SandboxId::new();
    insert_sandbox(pool, unplaced, "started", None, None).await?;
    insert_fallback_execution(pool, unplaced, node_id).await?;
    let sandboxes = [
        residents.running,
        residents.paused,
        residents.stopped,
        suspended,
        targeting,
        unplaced,
    ];
    for (case, engine, phase, deadline) in [
        ("draining, holding", "v2", Some("draining"), 600),
        ("draining, evacuating", "v2", Some("draining"), -60),
        ("drained", "v2", Some("drained"), -60),
        ("terminating", "v2", Some("terminating"), -60),
        ("cancel pending", "v2", None, -60),
        ("an unknown engine", "v9", None, -60),
    ] {
        set_v2_drain(pool, node_id, phase, deadline, &[residents.running]).await?;
        sqlx::query(sql!("UPDATE nodes SET drain_engine = $2 WHERE id = $1"))
            .bind(node_id)
            .bind(engine)
            .execute(pool)
            .await?;
        for sandbox_id in sandboxes {
            let mut answers = stop_gate(pool, sandbox_id).await?;
            // A rollback without restart's production gate, whose activation
            // check may refuse it first: it waits for the undrain all the same.
            answers.push(
                ensure_stop_admitted_by_drain(pool, sandbox_id, SandboxAction::Rollback).await,
            );
            for err in answers {
                let err = err.expect_err("a stop on a v2 drained node is refused");
                let case = format!("{case}: {sandbox_id}");
                assert_eq!(
                    err.retry_after_cause(),
                    Some(crate::controllers::ControllerRetryAfterCause::NodeDrainUntilUndrained),
                    "{case}: {err}"
                );
                assert_retryable(err, &case);
            }
        }
    }
    Ok(())
}

/// With both placement columns NULL, the gate reads the drain from every
/// node row of the latest execution's Kubernetes node. A forced v1 drain on
/// one of them wins the drain state, which blocks placement, but a v2 drain,
/// or an engine this build doesn't know, on another still seals the node: a
/// stop or a kill is refused with the drain's 503. A rollback without
/// restart, through its own gate, is refused first by the forced v1 drain's
/// placement block, with v1's 409. Under two v1 siblings, forced and gentle,
/// the stop and the kill pass, and the rollback gets the same 409, as on
/// main.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_is_refused_when_any_fallback_sibling_has_a_v2_drain() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let forced = NodeId::new();
    let sibling = NodeId::new();
    let sandbox_id = SandboxId::new();
    let shared_k8s_name = format!("shared-node-{}", sandbox_id.as_uuid().simple());
    insert_node(pool, forced, Some("draining")).await?;
    insert_node_with_mode(pool, sibling, None, None).await?;
    for node_id in [forced, sibling] {
        map_k8s_node(pool, node_id, &shared_k8s_name).await?;
    }
    insert_sandbox(pool, sandbox_id, "started", None, None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace,
             k8s_node_name, state, active
         )
         VALUES ($1, 1, 'pod-A', 'space', $2, 'terminated', false)"
    ))
    .bind(sandbox_id)
    .bind(&shared_k8s_name)
    .execute(pool)
    .await?;

    for (case, engine, phase, unknown) in [
        ("a v2 drain draining", "v2", Some("draining"), false),
        ("a v2 cancel pending", "v2", None, false),
        ("an unknown engine", "v9", None, true),
    ] {
        set_v2_drain(pool, sibling, phase, 600, &[sandbox_id]).await?;
        sqlx::query(sql!("UPDATE nodes SET drain_engine = $2 WHERE id = $1"))
            .bind(sibling)
            .bind(engine)
            .execute(pool)
            .await?;
        assert!(
            fetch_active_node_drain_state(pool, sandbox_id)
                .await?
                .is_some_and(NodeDrain::blocks_placement),
            "{case}: the forced v1 sibling wins the drain state"
        );
        for action in [SandboxAction::Stop, SandboxAction::Kill] {
            let err = ensure_stop_admitted_by_v2_drain(pool, sandbox_id, action)
                .await
                .expect_err(case);
            assert_eq!(
                err.to_string().contains("doesn't know"),
                unknown,
                "{case}: {action}: {err}"
            );
            assert_retryable(err, &format!("{case}: {action}"));
        }
        assert_rollback_refused_by_the_v1_drain(pool, sandbox_id, case).await;
    }

    sqlx::query(sql!(
        "UPDATE nodes SET drain_engine = NULL, drain_status = NULL WHERE id = $1"
    ))
    .bind(sibling)
    .execute(pool)
    .await?;
    set_drain(pool, sibling, Some("draining"), Some(NodeDrainMode::Gentle)).await?;
    for action in [SandboxAction::Stop, SandboxAction::Kill] {
        ensure_stop_admitted_by_v2_drain(pool, sandbox_id, action)
            .await
            .unwrap_or_else(|err| panic!("two v1 siblings: {action}: {err:?}"));
    }
    assert_rollback_refused_by_the_v1_drain(pool, sandbox_id, "two v1 siblings").await;
    Ok(())
}

/// A rollback without restart's production gate refuses `sandbox_id` with a
/// v1 drain's 409, which carries no `Retry-After`.
async fn assert_rollback_refused_by_the_v1_drain(pool: &PgPool, sandbox_id: SandboxId, case: &str) {
    let err = ensure_stop_admitted_by_drain(pool, sandbox_id, SandboxAction::Rollback)
        .await
        .expect_err(case);
    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT, "{case}: rollback");
    assert!(
        !response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "{case}: rollback"
    );
}

/// The v2 stop gate refuses nothing on an undrained node, on a node whose v2
/// drain's cancel finished, or under a v1 drain in any phase and mode,
/// whether the gate reads it from the sandbox's node or from its latest
/// execution's, and nothing for a sandbox placed nowhere. A v1 drain's own
/// refusal of a stop is [`ensure_resolved_node_not_draining`]'s, as on main.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_off_a_v2_drain_passes_the_stop_gate() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_node_with_mode(pool, node_id, None, None).await?;
    let residents = v2_residents(pool, node_id).await?;
    let unplaced = SandboxId::new();
    insert_sandbox(pool, unplaced, "stopped", None, None).await?;
    let fallback = SandboxId::new();
    insert_sandbox(pool, fallback, "started", None, None).await?;
    insert_fallback_execution(pool, fallback, node_id).await?;
    let mut cases = vec![("undrained", None, None)];
    for phase in ["draining", "drained", "terminating"] {
        for mode in [
            Some(NodeDrainMode::Gentle),
            Some(NodeDrainMode::Forced),
            None,
        ] {
            cases.push(("a v1 drain", Some(phase), mode));
        }
    }
    for (case, phase, mode) in cases {
        set_drain(pool, node_id, phase, mode).await?;
        for sandbox_id in [
            residents.running,
            residents.paused,
            residents.stopped,
            unplaced,
            fallback,
        ] {
            for answer in stop_gate(pool, sandbox_id).await? {
                answer.unwrap_or_else(|err| {
                    panic!("{case} {phase:?} {mode:?}: {sandbox_id}: {err:?}")
                });
            }
        }
    }
    // A v2 drain whose cancel finished leaves no engine.
    set_v2_drain(pool, node_id, None, -60, &[]).await?;
    if !finish_v2_cancel(pool, node_id, 1, Some(&k8s_node_uid(node_id))).await? {
        return Err("the pending cancel of generation 1 finishes".into());
    }
    for answer in stop_gate(pool, residents.running).await? {
        answer.unwrap_or_else(|err| panic!("cancel finished: {err:?}"));
    }
    Ok(())
}

/// With no v2 drain recorded, which with drain v2 off is every node, a stop
/// reads the drain gate once, as it did: its stop gate sends the statements
/// of the read its Stop arm made (`fetch_active_node_drain_state`), which now
/// reuses the gate's answer. A rollback without restart sends what every
/// rollback's drain gate sends. The v2 check is two columns of that read.
#[tokio::test(flavor = "current_thread")]
async fn the_stop_gate_adds_no_statement() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    insert_node(pool, node_id, None).await?;
    map_k8s_node(pool, node_id, "worker-a").await?;
    insert_sandbox(pool, sandbox_id, "started", Some(node_id), None).await?;

    let (_, arm_statements) = drain_gate_statements(pool, sandbox_id).await?;
    for action in [SandboxAction::Stop, SandboxAction::Kill] {
        let (stop, statements) =
            statements_of(ensure_stop_admitted_by_v2_drain(pool, sandbox_id, action)).await;
        assert_eq!(stop?, None, "{action}");
        assert_eq!(statements, arm_statements, "{action}");
    }
    let (plain, rollback_statements) = statements_of(ensure_resolved_node_not_draining(
        pool,
        sandbox_id,
        SandboxAction::Rollback,
    ))
    .await;
    plain?;
    let (rollback, statements) = statements_of(ensure_stop_admitted_by_drain(
        pool,
        sandbox_id,
        SandboxAction::Rollback,
    ))
    .await;
    rollback?;
    assert_eq!(statements, rollback_statements);
    assert_eq!(arm_statements.len(), 1, "{arm_statements:#?}");
    Ok(())
}
