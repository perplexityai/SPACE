//! Every v1 writer keyed on drain phase skips a v2 drain's node, and a node
//! under an engine this build doesn't know: the node drain's draining,
//! drained and terminating lists and its phase write, the drained-node
//! terminator's list, its reap and its orphan delete, the terminating delete
//! with its tombstone, the forced drain's suspend claim, the record of a
//! stopped evacuation's artifact, and the give-ups keyed on the node's
//! phase: the stale-resident sweep, the gone node's bulk fail, mark-lost,
//! remote-snapshot adoption and in-flight upload fail, and the drained gone
//! node's mark-lost. Each writer runs against a v1 row and
//! a row under each other engine in the same phase: the v1 row is the
//! control the writer still takes.
//!
//! One more writer carries the same `drain_engine IS NULL` guard and isn't
//! driven here: the pod-less give-up's row check
//! (`pplx_space_sandbox_store::pod_less_giveup::read_guards`), a read whose
//! `row_matches` carries the guard. The stopped evacuation's claim
//! (`pplx_space_sandbox_store::drain::claim_stopped_evacuation`) is checked
//! only as the stopped-artifact writer's seed, which requires it to claim
//! the v1 row and to refuse the row under each other engine.

use std::str::FromStr;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, try_pg_test_db};
use pplx_space_node_model::{NodeDrainPhase, NodeRole};
use pplx_space_node_registration_store::direct::admin_node;
use pplx_space_node_registration_store::drain_reads;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_residency::ResidencyEvidence;
use pplx_space_snapshot_model::{SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::{InsertOutcome, NewSnapshot};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::Value;
use sqlx::PgPool;

use super::tests::seed;
use super::{
    DRAIN_RECONCILER_SUBSTRATE, NodeDrainSink, PHASE_DRAINED, PHASE_DRAINING, SubstrateSink,
    delete_terminating_node_and_record_tombstone,
};
use crate::drained_node_terminator::DrainedNodeTerminatorSink as _;
use crate::drained_node_terminator::store::NodeDbStore;
use pplx_space_node_registration_store::drained_node;

const UID: &str = "uid-1";
/// A `nodes.drain_engine` value this build doesn't know.
const UNKNOWN_ENGINE: &str = "v9";

/// A sandbox `started` on `node_id` as its active node: created, then
/// finalized there.
async fn started_active_only_on(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<pplx_space_sandbox_model::SandboxId> {
    let id = pplx_space_sandbox_model::SandboxId::new();
    seed::create(pool, id).await?;
    seed::finish_create_on(pool, id, Some(node_id)).await?;
    Ok(id)
}

/// A sandbox still `creating` whose create recorded `node_id` as its active
/// node, its create begun an hour ago (`lifecycle_changed_at` backdated):
/// what the stale-resident sweep ages out.
async fn stale_creating_on(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<pplx_space_sandbox_model::SandboxId> {
    let id = pplx_space_sandbox_model::SandboxId::new();
    seed::create(pool, id).await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, id, node_id).await?;
    age_lifecycle(pool, id).await?;
    Ok(id)
}

/// Backdate `id`'s last lifecycle change by an hour.
async fn age_lifecycle(pool: &PgPool, id: pplx_space_sandbox_model::SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour'
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A `stopped` sandbox active on `node_id` that carries a stopped
/// evacuation's marker: created on the node, stopped, then claimed for a
/// stopped evacuation. The claim's guard (`drain_engine IS NULL`) refuses a
/// node under any engine but v1, so the seed requires the claim on the v1
/// node (`engine` `None`) and its refusal under any other engine, where it
/// writes the marker directly: the fixture holds the same row under every
/// engine.
async fn marked_stopped_on(
    pool: &PgPool,
    node_id: NodeId,
    engine: Option<&str>,
) -> TestResult<pplx_space_sandbox_model::SandboxId> {
    let id = started_active_only_on(pool, node_id).await?;
    seed::stamp(
        pool,
        id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
    )
    .await?;
    let claim =
        pplx_space_sandbox_store::drain::claim_stopped_evacuation(pool, id, node_id, true, None)
            .await?;
    match (engine, claim.holds()) {
        (None, true) => {}
        (None, false) => return Err("the v1 node's stopped-evacuation claim refused".into()),
        (Some(engine), true) => {
            return Err(format!("the stopped-evacuation claim took a node under {engine}").into());
        }
        (Some(_), false) => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET evacuation_restore_target = 'stopped' WHERE id = $1"
            ))
            .bind(id)
            .execute(pool)
            .await?;
        }
    }
    Ok(id)
}

/// A Kubernetes node in `phase` under `engine` (`nodes.drain_engine`, NULL
/// for v1), with its `node_k8s` row. Written directly so the rows differ in
/// their engine alone: an engine this build doesn't know is what a newer
/// release's drain reads as after a rollback, and the v2 verbs can't leave
/// a v2 drain in `drained` or `terminating` with the v1 row's mode.
async fn node(pool: &PgPool, phase: &str, engine: Option<&str>) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_mode,
                            drain_started_at, drain_engine, drain_status)
         VALUES ($1, '10.0.0.60', 'worker', 'k8s', 'registered', $2, 'forced', NOW(), $3,
                 CASE WHEN $3::TEXT IS NULL THEN NULL ELSE '{\"generation\": 1, \"deadline_at\": 0}'::JSONB END)"
    ))
    .bind(node_id)
    .bind(phase)
    .bind(engine)
    .execute(pool)
    .await?;
    // Its Kubernetes Node, registered insert-only (`manage_state: false`, no
    // address): the `node_k8s` row, with the `nodes` row and its drain as they are.
    admin_node::<Value, Value>(pool, node_id)
        .await?
        .ok_or("node must exist before its Kubernetes identity")?;
    let name = format!("node-{node_id}");
    let registered = register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: UID,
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
        return Err(format!("node {node_id} must gain its node_k8s row").into());
    }
    Ok(node_id)
}

/// A `suspended` sandbox pinned to `node_id` (its target node) with no
/// snapshot and no current local artifact: started there, then suspended
/// through the Kubernetes suspend's missing-pod finalize.
async fn suspended_on(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<pplx_space_sandbox_model::SandboxId> {
    seed::suspended_markerless(pool, node_id).await
}

/// A full snapshot of `sandbox_id` from `node_id` in `state`, taken now,
/// registered with its storage location as an upload registers it.
async fn snapshot_of(
    pool: &PgPool,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
    node_id: NodeId,
    state: &str,
) -> TestResult {
    let snapshot_id = SnapshotId::new();
    let state = SnapshotState::from_str(state).map_err(|_| format!("unknown state {state}"))?;
    let snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        state,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(&format!(
            "s3://synthetic-bucket/{snapshot_id}?region=us-east-1"
        ))?,
    )
    .with_source_node_id(Some(node_id));
    let (_, outcome) =
        pplx_space_snapshot_store::insert(&mut *pool.acquire().await?, &snapshot).await?;
    if outcome != InsertOutcome::Created {
        return Err(format!("snapshot {snapshot_id} was already registered").into());
    }
    Ok(())
}

async fn phase(pool: &PgPool, node_id: NodeId) -> TestResult<Option<String>> {
    Ok(admin_node::<Value, Value>(pool, node_id)
        .await?
        .and_then(|node| node.drain_phase))
}

/// A v1 writer keyed on drain phase.
#[derive(Clone, Copy, Debug)]
enum Writer {
    DrainingList,
    DrainingIds,
    PhaseWrite,
    SuspendClaim,
    StoppedArtifact,
    TerminatingList,
    DrainedIds,
    DrainedList,
    Reap,
    OrphanDelete,
    TerminatingDelete,
    AbandonStale,
    GoneNodeFail,
    GoneNodeLost,
    GoneNodeAdopt,
    GoneNodeUploads,
    UnrecoverableLost,
}

impl Writer {
    const ALL: [Self; 17] = [
        Self::DrainingList,
        Self::DrainingIds,
        Self::PhaseWrite,
        Self::SuspendClaim,
        Self::StoppedArtifact,
        Self::TerminatingList,
        Self::DrainedIds,
        Self::DrainedList,
        Self::Reap,
        Self::OrphanDelete,
        Self::TerminatingDelete,
        Self::AbandonStale,
        Self::GoneNodeFail,
        Self::GoneNodeLost,
        Self::GoneNodeAdopt,
        Self::GoneNodeUploads,
        Self::UnrecoverableLost,
    ];

    /// The phase the writer reads its node in.
    fn phase(self) -> &'static str {
        match self {
            Self::DrainingList
            | Self::DrainingIds
            | Self::PhaseWrite
            | Self::SuspendClaim
            | Self::StoppedArtifact
            | Self::AbandonStale
            | Self::GoneNodeFail
            | Self::GoneNodeLost
            | Self::GoneNodeAdopt
            | Self::GoneNodeUploads => "draining",
            Self::TerminatingList | Self::TerminatingDelete => "terminating",
            Self::DrainedIds
            | Self::DrainedList
            | Self::Reap
            | Self::OrphanDelete
            | Self::UnrecoverableLost => "drained",
        }
    }

    /// Run the writer over the node, which is under `engine` (`None` for
    /// v1); whether it took it.
    async fn takes(self, pool: &PgPool, node_id: NodeId, engine: Option<&str>) -> TestResult<bool> {
        Ok(match self {
            Self::DrainingList => drain_reads::nodes_in_drain_phase_with_mode(
                pool,
                NodeDrainPhase::Draining,
                DRAIN_RECONCILER_SUBSTRATE,
            )
            .await?
            .iter()
            .any(|row| row.id == node_id),
            Self::DrainingIds | Self::DrainedIds => drain_reads::nodes_in_drain_phase(
                pool,
                if matches!(self, Self::DrainingIds) {
                    NodeDrainPhase::Draining
                } else {
                    NodeDrainPhase::Drained
                },
                DRAIN_RECONCILER_SUBSTRATE,
            )
            .await?
            .contains(&node_id),
            Self::SuspendClaim => {
                let id = started_active_only_on(pool, node_id).await?;
                pplx_space_sandbox_store::drain::claim_evacuation_suspend(
                    pool,
                    id,
                    node_id,
                    pplx_space_sandbox_model::SandboxLifecycle::Started,
                )
                .await?
            }
            Self::StoppedArtifact => {
                let id = marked_stopped_on(pool, node_id, engine).await?;
                pplx_space_sandbox_store::drain::record_stopped_evacuation_artifact(
                    pool,
                    id,
                    node_id,
                    pplx_space_snapshot_model::LocalArtifactId::from_uuid(uuid::Uuid::now_v7()),
                )
                .await?
            }
            Self::PhaseWrite => {
                let mut sink =
                    SubstrateSink::with_suspend_execution(pool.clone(), |_| async move {
                        unreachable!("the phase write never suspends");
                    });
                sink.residency_evidence = ResidencyEvidence::LifecycleOnly;
                NodeDrainSink::set_drain_phase(&sink, node_id, PHASE_DRAINING, PHASE_DRAINED, None)
                    .await?;
                phase(pool, node_id).await?.as_deref() == Some("drained")
            }
            Self::TerminatingList => drain_reads::nodes_in_drain_phase(
                pool,
                NodeDrainPhase::Terminating,
                DRAIN_RECONCILER_SUBSTRATE,
            )
            .await?
            .contains(&node_id),
            Self::DrainedList => NodeDbStore::new(pool.clone(), ResidencyEvidence::default())
                .list_drained_nodes()
                .await?
                .contains(&node_id),
            Self::Reap => {
                drained_node::mark_terminating(pool, node_id, ResidencyEvidence::default()).await?;
                phase(pool, node_id).await?.as_deref() == Some("terminating")
            }
            Self::OrphanDelete => {
                drained_node::delete_if_orphan(
                    pool,
                    node_id,
                    Some(UID),
                    ResidencyEvidence::default(),
                )
                .await?;
                phase(pool, node_id).await?.is_none()
            }
            Self::TerminatingDelete => {
                let deleted = delete_terminating_node_and_record_tombstone(pool, node_id).await?;
                let tombstoned = seed::tombstoned(pool, node_id).await?;
                deleted || tombstoned || phase(pool, node_id).await?.is_none()
            }
            Self::AbandonStale => {
                stale_creating_on(pool, node_id).await?;
                !pplx_space_sandbox_store::drain::abandon_stale_resident_sandboxes(
                    pool,
                    node_id,
                    pplx_space_durations::PositiveDuration::new(std::time::Duration::from_secs(60))
                        .expect("non-zero"),
                    &["creating"],
                )
                .await?
                .is_empty()
            }
            Self::GoneNodeFail => {
                started_active_only_on(pool, node_id).await?;
                !crate::gone_node_write_off::fail_gone_node_residents_tx(
                    pool,
                    node_id,
                    "draining",
                    &["started"],
                    Some(UID),
                )
                .await?
                .is_empty()
            }
            Self::GoneNodeLost => {
                let id = suspended_on(pool, node_id).await?;
                pplx_space_sandbox_store::drain::mark_sandbox_lost_on_gone_node(
                    pool,
                    id,
                    node_id,
                    Some(UID),
                )
                .await?
                    > 0
            }
            Self::GoneNodeAdopt => {
                let id = suspended_on(pool, node_id).await?;
                // Suspended an hour ago, with a ready snapshot of this cycle.
                age_lifecycle(pool, id).await?;
                snapshot_of(pool, id, node_id, "ready").await?;
                pplx_space_sandbox_store::drain::adopt_remote_snapshot_on_gone_node(
                    pool,
                    id,
                    node_id,
                    pplx_space_durations::PositiveDuration::new(std::time::Duration::from_secs(60))
                        .expect("non-zero"),
                    Some(UID),
                )
                .await?
                    > 0
            }
            Self::GoneNodeUploads => {
                let id = suspended_on(pool, node_id).await?;
                snapshot_of(pool, id, node_id, "creating").await?;
                !pplx_space_snapshot_store::lost::fail_inflight_uploads_from_gone_node(
                    pool,
                    node_id,
                    Some(UID),
                    "the node is gone",
                    std::time::Duration::ZERO,
                )
                .await?
                .is_empty()
            }
            Self::UnrecoverableLost => {
                suspended_on(pool, node_id).await?;
                !NodeDbStore::new(pool.clone(), ResidencyEvidence::default())
                    .mark_unrecoverable_sandboxes_lost(node_id, Some(UID.to_owned()))
                    .await?
                    .is_empty()
            }
        })
    }
}

/// Each v1 writer takes the v1 node and leaves the node under any other
/// engine in the same phase: a v2 node's row stays, with no tombstone and no
/// sandbox written off, for the v2 loop, and so does a row under an engine
/// this build doesn't know.
#[tokio::test(flavor = "current_thread")]
async fn every_v1_writer_skips_a_node_under_another_engine() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for writer in Writer::ALL {
        for engine in ["v2", UNKNOWN_ENGINE] {
            let other = node(&db.pool, writer.phase(), Some(engine)).await?;
            assert!(
                !writer.takes(&db.pool, other, Some(engine)).await?,
                "{writer:?} took the {engine} node"
            );
        }
        let v1 = node(&db.pool, writer.phase(), None).await?;
        assert!(
            writer.takes(&db.pool, v1, None).await?,
            "{writer:?} left the v1 control"
        );
    }
    Ok(())
}
