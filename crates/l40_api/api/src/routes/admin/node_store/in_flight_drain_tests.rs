//! Postgres-backed contract for the in-place `gentle → forced` escalation
//! write.
//!
//! [`update_in_flight_drain`]'s doc states what the edge must leave alone, and who
//! reads each column. What matters here is that both ways of getting it wrong
//! are **silent** — neither a re-stamped `drain_started_at` nor a re-persisted
//! `terminate_decrement_capacity` fails the request — which is why they are
//! asserted against the columns of a real row rather than against the flags the
//! wrapper passes. The flags are the mechanism; the surviving values are the
//! property.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase, NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::admin_node;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::drain_write;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::update_in_flight_drain;

/// The state a `:drain` has left on the row, as the escalation finds it.
#[derive(Debug, PartialEq, Eq)]
struct DrainColumns {
    phase: Option<String>,
    mode: Option<String>,
    started_at: Option<OffsetDateTime>,
    last_error: Option<String>,
    decrement_capacity: bool,
}

/// A node already draining, as a `:drain` leaves it, with a
/// `drain_last_error` left over from a failed cordon.
///
/// `mode` is the mode the `:drain` asked for. `replace_after_terminate`
/// mirrors the request flag: `false` is what
/// `space-admin-cli drain-node --no-replace-after-terminate` persists as
/// `terminate_decrement_capacity = true`, the value a blue-green shrink depends
/// on.
async fn insert_draining_node(
    pool: &PgPool,
    mode: NodeDrainMode,
    replace_after_terminate: bool,
) -> TestResult<NodeId> {
    let node_id = register_draining_candidate(pool).await?;
    let drained = drain_write::update_drain_columns(
        pool,
        node_id,
        drain_write::DrainColumnsUpdate {
            phase: Some(NodeDrainPhase::Draining.as_str()),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: Some(!replace_after_terminate),
            drain_mode: Some(mode),
        },
    )
    .await?;
    if !drained {
        return Err(format!("{node_id}'s drain wasn't recorded").into());
    }
    record_cordon_failure(pool, node_id).await?;
    Ok(node_id)
}

/// A node draining with no `drain_mode`, as a node drained before drain
/// modes existed would be (no writer in this history makes one): no writer
/// in this build starts a legacy drain without a mode.
async fn insert_modeless_draining_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = register_draining_candidate(pool).await?;
    sqlx::query(sql!(
        "UPDATE nodes
         SET drain_phase = 'draining', drain_mode = NULL, drain_started_at = NOW(),
             terminate_decrement_capacity = FALSE
         WHERE id = $1"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    record_cordon_failure(pool, node_id).await?;
    Ok(node_id)
}

/// A node draining under a `drain_mode` this build can't parse, as a newer
/// build's mode is left when a rollback brings this build back mid-drain.
async fn insert_unparseable_draining_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = register_draining_candidate(pool).await?;
    sqlx::query(sql!(
        "UPDATE nodes
         SET drain_phase = 'draining', drain_mode = 'forced_fast', drain_started_at = NOW(),
             terminate_decrement_capacity = FALSE
         WHERE id = $1"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    record_cordon_failure(pool, node_id).await?;
    Ok(node_id)
}

async fn register_draining_candidate(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.21"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(node_id)
}

/// Record a failed cordon, as the drain reconciler does, and check the drain
/// was stamped: an unstamped `drain_started_at` would let the age checks
/// below compare `None` with `None`.
async fn record_cordon_failure(pool: &PgPool, node_id: NodeId) -> TestResult {
    if !drain_write::set_drain_last_error(pool, node_id, "cordon patch failed").await? {
        return Err(format!("{node_id} has no row to record the error on").into());
    }
    if drain_columns(pool, node_id).await?.started_at.is_none() {
        return Err(format!("{node_id}'s drain has no start time").into());
    }
    Ok(())
}

async fn drain_columns(pool: &PgPool, node_id: NodeId) -> TestResult<DrainColumns> {
    let node = admin_node::<serde_json::Value, serde_json::Value>(pool, node_id)
        .await?
        .ok_or("no nodes row")?;
    Ok(DrainColumns {
        phase: node.drain_phase,
        mode: node.drain_mode,
        started_at: node.drain_started_at,
        last_error: node.drain_last_error,
        decrement_capacity: node.terminate_decrement_capacity,
    })
}

/// The whole point: the mode becomes `forced` and the drain keeps its age.
///
/// The `started_at` assertion is an equality against the value read *before* the
/// write, not a "still in the past" bound — `NOW()` is also in the past by the
/// time the row is re-read, so a bound would pass on the re-stamp this test
/// exists to catch.
#[tokio::test(flavor = "current_thread")]
async fn escalation_rewrites_the_mode_and_keeps_the_drains_age() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_draining_node(pool, NodeDrainMode::Gentle, true).await?;
    let before = drain_columns(pool, node_id).await?;
    // The `last_error` assertion below is an assertion of absence, so the
    // fixture has to make a presence possible first — otherwise it would hold
    // on a write that never touched the column.
    assert_eq!(
        before.last_error.as_deref(),
        Some("cordon patch failed"),
        "fixture must start with an error for the clear to be observable"
    );
    assert_eq!(before.mode.as_deref(), Some("gentle"));

    let mut tx = Db::from(pool.clone()).begin().await?;
    update_in_flight_drain(&mut tx, node_id, Some(NodeDrainMode::Forced)).await?;
    tx.commit().await?;

    let after = drain_columns(pool, node_id).await?;
    assert_eq!(after.mode.as_deref(), Some("forced"));
    assert_eq!(
        after.started_at, before.started_at,
        "an escalation must not restart the drain's clock"
    );
    assert_eq!(
        after.phase.as_deref(),
        Some("draining"),
        "the node stays draining; escalation is a mode change, not a phase move"
    );
    assert_eq!(
        after.last_error, None,
        "a fresh operator intent clears the previous substrate failure"
    );
    Ok(())
}

/// The write is unconditional on the prior `drain_mode`: `COALESCE($6,
/// drain_mode)` overwrites whatever is there. Asserted over every starting
/// value a live row can hold, because the two that are not `gentle` are the ones
/// a reader might expect the CASE to skip — and a skip would answer 200 while
/// leaving the node gentle forever.
///
/// The `forced` prior is not a defensive extra: it pins that the `CASE` does not
/// skip a row whose stored mode is already the destructive one. Note the
/// validator reaches this function with `None`, not `Some(Forced)`, when the mode
/// matches (`nodes::validate_drain_transition`'s same-mode arm) — the
/// `Some(Forced)`-over-`forced` combination here is the store contract, not a
/// shape the handler produces. The handler's own path for that case — forwarding
/// the transition's `None` rather than the request's mode — is covered by
/// `nodes::drain_handler_tests::a_same_mode_repeat_leaves_an_unparseable_mode_alone`,
/// which drives `apply_drain_action`.
/// `a_same_mode_drain_preserves_an_unparseable_mode_column`, further down in
/// this file, is a store test and cannot reach that join — it was once credited
/// with covering it.
#[tokio::test(flavor = "current_thread")]
async fn escalation_overwrites_any_prior_mode_and_keeps_the_age() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for prior in [Some("gentle"), Some("forced"), None] {
        let node_id = match prior {
            Some("gentle") => insert_draining_node(pool, NodeDrainMode::Gentle, true).await?,
            Some("forced") => insert_draining_node(pool, NodeDrainMode::Forced, true).await?,
            _ => insert_modeless_draining_node(pool).await?,
        };
        let before = drain_columns(pool, node_id).await?;
        assert_eq!(before.mode.as_deref(), prior, "fixture must seed {prior:?}");

        let mut tx = Db::from(pool.clone()).begin().await?;
        update_in_flight_drain(&mut tx, node_id, Some(NodeDrainMode::Forced)).await?;
        tx.commit().await?;

        // One struct compare rather than five field compares: it also pins the
        // columns nobody thought to name, so a future write that touches one is
        // caught here instead of in production.
        assert_eq!(
            drain_columns(pool, node_id).await?,
            DrainColumns {
                mode: Some("forced".to_string()),
                last_error: None,
                ..before
            },
            "{prior:?}: only drain_mode and drain_last_error may move"
        );
    }
    Ok(())
}

/// The write never moves the replacement intent, whatever the request carried.
///
/// The handler refuses a conflicting expressed intent before reaching here
/// (`nodes::in_flight_replace_conflict`), so this function's job is simply to
/// have no path that writes the column — the guard cannot be the only defence,
/// because a future caller that forgot it would then silently overwrite. Both
/// starting values are driven so the assertion proves preservation rather than
/// matching a constant.
#[tokio::test(flavor = "current_thread")]
async fn the_in_flight_write_never_moves_the_replacement_intent() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for replace_after_terminate in [true, false] {
        let node_id =
            insert_draining_node(pool, NodeDrainMode::Gentle, replace_after_terminate).await?;
        let before = drain_columns(pool, node_id).await?;
        assert_eq!(before.decrement_capacity, !replace_after_terminate);

        let mut tx = Db::from(pool.clone()).begin().await?;
        update_in_flight_drain(&mut tx, node_id, Some(NodeDrainMode::Forced)).await?;
        tx.commit().await?;

        let after = drain_columns(pool, node_id).await?;
        assert_eq!(
            after.decrement_capacity, before.decrement_capacity,
            "replace_after_terminate={replace_after_terminate}: the intent must survive"
        );
        // Pins that the write happened at all — without this the assertion
        // above is satisfied by a function that executes nothing.
        assert_eq!(after.mode.as_deref(), Some("forced"));
        assert_eq!(after.last_error, None);
    }
    Ok(())
}

/// A same-mode `:drain` must leave a raw `drain_mode` this build cannot parse
/// exactly as it found it.
///
/// `from_column_str` absorbs an unrecognized token into `Gentle`, so writing the
/// *resolved* mode back would replace a newer build's value with `'gentle'`.
/// Nothing in this build behaves differently as a result — it already treated
/// the node as gentle — but the pod that wrote the token treats it as
/// destructive, so an older pod answering 200 to a bodiless repeat would disarm
/// that drain with no error and nothing in the audit trail naming the lost value.
///
/// The escalation direction is asserted alongside it: an unrecognized column is
/// still escalatable, so this cannot be satisfied by never writing the mode.
#[tokio::test(flavor = "current_thread")]
async fn a_same_mode_drain_preserves_an_unparseable_mode_column() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let preserved = insert_unparseable_draining_node(pool).await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    update_in_flight_drain(&mut tx, preserved, None).await?;
    tx.commit().await?;
    assert_eq!(
        drain_columns(pool, preserved).await?.mode.as_deref(),
        Some("forced_fast"),
        "a same-mode repeat must not normalize a mode this build cannot parse"
    );

    let escalated = insert_unparseable_draining_node(pool).await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    update_in_flight_drain(&mut tx, escalated, Some(NodeDrainMode::Forced)).await?;
    tx.commit().await?;
    assert_eq!(
        drain_columns(pool, escalated).await?.mode.as_deref(),
        Some("forced"),
        "an escalation must still overwrite it, or the node could never be escalated"
    );
    Ok(())
}
