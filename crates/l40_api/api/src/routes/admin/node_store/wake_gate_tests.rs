//! Postgres-backed contract for [`read_node_drain`]'s decoding of the drain
//! columns: a gate-closing state reads closed, and an engine or a phase this
//! build does not know fails the read, never reading as open.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_postgres_pool::Db;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use pplx_space_node_model::{NodeDrain, NodeDrainMode, NodeRole};

use super::{WakeGateError, read_node_drain};
use crate::routes::admin::test_fixtures::seed_k8s_node;

/// Whether the drain [`read_node_drain`] reads refuses activations.
async fn is_node_wake_gate_closed(pool: &PgPool, node_id: NodeId) -> Result<bool, WakeGateError> {
    Ok(read_node_drain(&Db::from(pool.clone()), node_id)
        .await?
        .is_some_and(NodeDrain::refuses_activations))
}

/// Write `phase` and `mode` into `node_id`'s drain columns through the
/// write the admin drain edges make (`update_drain_phase`). No mode leaves
/// `drain_mode` NULL, as a drain that started before the column existed
/// left it, which drain decisions read as gentle. The verb's clear flag
/// NULLs it in the same statement that sets the phase.
async fn set_drain(
    pool: &PgPool,
    node_id: NodeId,
    phase: Option<&'static str>,
    mode: Option<NodeDrainMode>,
) -> TestResult {
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    if !update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase,
            set_started_at: true,
            clear_started_at: mode.is_none(),
            terminate_decrement_capacity: None,
            drain_mode: mode,
        },
    )
    .await?
    {
        return Err(format!("node {node_id} takes the drain write").into());
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wake_gate_reads_the_drain_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    assert!(!is_node_wake_gate_closed(&db.pool, node_id).await?);
    seed_k8s_node(&db.pool, node_id, "127.0.0.1", NodeRole::Worker).await?;
    assert!(!is_node_wake_gate_closed(&db.pool, node_id).await?);

    for (phase, mode, closed) in [
        ("draining", Some(NodeDrainMode::Gentle), false),
        ("draining", None, false),
        ("draining", Some(NodeDrainMode::Forced), true),
        ("drained", None, true),
        ("drained", Some(NodeDrainMode::Gentle), true),
        ("drained", Some(NodeDrainMode::Forced), true),
        ("terminating", None, true),
        ("terminating", Some(NodeDrainMode::Gentle), true),
        ("terminating", Some(NodeDrainMode::Forced), true),
    ] {
        set_drain(&db.pool, node_id, Some(phase), mode).await?;
        assert_eq!(
            is_node_wake_gate_closed(&db.pool, node_id).await?,
            closed,
            "phase {phase} mode {mode:?}"
        );
    }
    Ok(())
}

/// An unknown phase is state this build cannot interpret: the check fails with
/// a column-decode error on the phase column, so the fan-out aborts instead of
/// treating the gate as open.
#[tokio::test(flavor = "current_thread")]
async fn unrecognized_drain_phase_fails_the_wake_gate_check() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    seed_k8s_node(&db.pool, node_id, "127.0.0.1", NodeRole::Worker).await?;

    // Normal writes cannot create this state because the schema constraint
    // rejects unknown phases. Drop it in this isolated database to model
    // corruption or a newer writer whose vocabulary this server cannot parse.
    sqlx::query("ALTER TABLE nodes DROP CONSTRAINT nodes_drain_phase_check")
        .execute(&db.pool)
        .await?;
    set_drain(
        &db.pool,
        node_id,
        Some("unrecognized-phase"),
        Some(NodeDrainMode::Forced),
    )
    .await?;

    let err = read_node_drain(&Db::from(db.pool.clone()), node_id)
        .await
        .expect_err("an unrecognized drain phase must fail the check");
    assert!(matches!(&err, WakeGateError::UnknownPhase(_)), "{err:?}");
    // The fan-out renders this into `failed[]`, as it rendered the driver's
    // `ColumnDecode` error this used to be.
    assert_eq!(
        err.to_string(),
        "error occurred while decoding column 0: unsupported node drain phase \
         'unrecognized-phase'; expected 'draining', 'drained' or 'terminating'"
    );
    Ok(())
}

/// A drain under an engine this build cannot interpret fails the check the
/// same way: an unknown phase under the v2 engine on column 0, before the
/// engine is read, and an engine a newer build writes, which no constraint
/// limits, on column 2, the engine's position. This build is the old replica
/// relative to any newer engine.
#[tokio::test(flavor = "current_thread")]
async fn an_unrecognized_engine_or_v2_phase_fails_the_wake_gate_check() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    seed_k8s_node(&db.pool, node_id, "127.0.0.1", NodeRole::Worker).await?;
    sqlx::query("ALTER TABLE nodes DROP CONSTRAINT nodes_drain_phase_check")
        .execute(&db.pool)
        .await?;

    for (engine, phase, column, expected) in [
        (
            "v2",
            "unrecognized-phase",
            "0",
            "error occurred while decoding column 0: unsupported node drain phase \
             'unrecognized-phase'; expected 'draining', 'drained' or 'terminating'",
        ),
        (
            "v9",
            "drained",
            "2",
            "error occurred while decoding column 2: unrecognized drain engine Some(\"v9\")",
        ),
    ] {
        set_drain(&db.pool, node_id, Some(phase), None).await?;
        sqlx::query("UPDATE nodes SET drain_engine = $2 WHERE id = $1")
            .bind(node_id)
            .bind(engine)
            .execute(&db.pool)
            .await?;
        let err = read_node_drain(&Db::from(db.pool.clone()), node_id)
            .await
            .expect_err("an unrecognized drain must fail the check");
        assert!(
            matches!(
                (&err, column),
                (WakeGateError::UnknownPhase(_), "0") | (WakeGateError::UnknownEngine(_), "2")
            ),
            "engine {engine} phase {phase}: {err:?}"
        );
        assert_eq!(err.to_string(), expected, "engine {engine} phase {phase}");
    }
    Ok(())
}
