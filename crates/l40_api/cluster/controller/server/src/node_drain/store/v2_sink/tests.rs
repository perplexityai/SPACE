//! The v2 loop's statements against Postgres: the evacuation record, the
//! report, the `drained` edge, the cancel, the terminate transaction and
//! the listing.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::{SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::direct::{AdminNodeRow, admin_node};
use pplx_space_node_registration_store::drain_v2::{self, StoredV2Status};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_status_store::{
    EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
};
use pplx_space_sandbox_store::action_stamp::ActionStamp;
use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;
use pplx_space_sandbox_store::test_support::reads::{SandboxRowVersion, sandbox_row_version};
use pplx_space_sandbox_store::{SandboxCreate, artifact_marker, insert_unplaced};
use pplx_space_sandbox_test_fixtures::aged;
use pplx_space_snapshot_model::{ArtifactOrigin, SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_snapshot_store::{InsertOutcome, NewSnapshot, SnapshotArtifact};
use pplx_space_test_env::TestResult;
use serde_json::Value;

use super::*;
use crate::node_drain::store::tests::seed;

const ORG: &str = "00000000-0000-0000-0000-000000000001";

fn org() -> TestResult<OrgId> {
    Ok(OrgId::from_uuid(Uuid::parse_str(ORG)?))
}

/// Register `node_id`'s Kubernetes Node as kube node sync does: named
/// `worker-<id>.synthetic.internal`, under `uid`, reporting `instance` (none
/// yet when `None`). Returns the Node's name.
async fn register(
    pool: &PgPool,
    node_id: NodeId,
    uid: &str,
    instance: Option<&str>,
) -> TestResult<String> {
    let name = format!("worker-{}.synthetic.internal", node_id.as_uuid().simple());
    let instance = instance
        .map(|instance| Ec2InstanceId::parse(instance).ok_or("a synthetic instance id"))
        .transpose()?;
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid,
            role: NodeRole::Worker,
            address: Some("10.0.0.70"),
            state: "registered",
            manage_state: true,
            instance_id: instance.as_ref(),
        },
        |_| {},
    )
    .await?;
    Ok(name)
}

/// A Kubernetes worker whose Node reports no instance yet, under UID `uid`.
async fn worker(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    register(pool, node_id, "uid", None).await?;
    node_row(pool, node_id).await?;
    Ok(node_id)
}

/// Write `node_id`'s drain phase as the admin route does: a drain's start
/// stamps `drain_started_at`, `:undrain` (`None`) clears it and the mode,
/// and `:terminate` keeps them.
async fn move_phase(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    node_id: NodeId,
    phase: Option<&'static str>,
) -> TestResult {
    let written = update_drain_columns(
        executor,
        node_id,
        DrainColumnsUpdate {
            phase,
            set_started_at: phase == Some("draining"),
            clear_started_at: phase.is_none(),
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?;
    if !written {
        return Err(format!("node {node_id} must exist to move to {phase:?}").into());
    }
    Ok(())
}

/// Start a v2 drain of `node_id` as the admin `:drain` does: move it to
/// `draining`, then write its v2 columns, holding `hold_seconds`, in one
/// transaction. Returns the drain's generation.
async fn start_v2(pool: &PgPool, node_id: NodeId, hold_seconds: i64) -> TestResult<i64> {
    let mut tx = pool.begin().await?;
    move_phase(&mut *tx, node_id, Some("draining")).await?;
    drain_v2::start_v2_drain(&mut *tx, node_id, hold_seconds).await?;
    tx.commit().await?;
    generation(pool, node_id).await
}

/// The generation of `node_id`'s v2 drain.
async fn generation(pool: &PgPool, node_id: NodeId) -> TestResult<i64> {
    let status = drain_v2::drain_v2_columns(pool, node_id)
        .await?
        .and_then(|columns| columns.status)
        .ok_or_else(|| format!("node {node_id} must carry a v2 status"))?;
    Ok(i64::try_from(status.generation)?)
}

/// A worker under a v2 drain past its hold, so it evacuates.
async fn draining(pool: &PgPool) -> TestResult<(NodeId, i64)> {
    let node_id = worker(pool).await?;
    let generation = start_v2(pool, node_id, 0).await?;
    Ok((node_id, generation))
}

/// A v2 drain the operator undrained: its cancel is pending.
async fn cancelled(pool: &PgPool) -> TestResult<(NodeId, i64)> {
    let (node_id, generation) = draining(pool).await?;
    move_phase(pool, node_id, None).await?;
    Ok((node_id, generation))
}

/// A finished report: nothing pending, blocked or unrecorded.
fn finished() -> StoredV2Report {
    StoredV2Report {
        reported_at: 1,
        evacuated_grew_at: 1,
        ..StoredV2Report::default()
    }
}

/// Where [`done`] leaves a drain whose finished report is stored.
#[derive(Clone, Copy, Debug)]
enum Reached {
    Draining,
    /// The loop's `draining -> drained` edge.
    Drained,
    /// `:terminate` after it.
    Terminating,
    /// `:undrain`: the cancel is pending.
    Cancelled,
}

/// A v2 drain past its hold whose generation's finished report is stored,
/// with `evacuated` recorded, then moved on to `reached`. Returns the node
/// and the drain's generation.
async fn done(pool: &PgPool, reached: Reached, evacuated: &[String]) -> TestResult<(NodeId, i64)> {
    done_with_mode(pool, reached, evacuated, false).await
}

/// [`done`], with the drain escalated to `forced` while it was `draining`
/// when `escalated`: the admin's in-place `gentle → forced` escalation of a
/// `:drain` against a node already draining, which writes `drain_mode` and
/// keeps the phase, the start and the v2 status (so the generation).
async fn done_with_mode(
    pool: &PgPool,
    reached: Reached,
    evacuated: &[String],
    escalated: bool,
) -> TestResult<(NodeId, i64)> {
    let (node_id, generation) = draining(pool).await?;
    if escalated {
        let written = update_drain_columns(
            pool,
            node_id,
            DrainColumnsUpdate {
                phase: Some("draining"),
                set_started_at: false,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: Some(NodeDrainMode::Forced),
            },
        )
        .await?;
        if !written {
            return Err(format!("node {node_id} must take the escalation").into());
        }
    }
    if !record_v2_report(pool, node_id, generation, &finished(), &[], evacuated).await? {
        return Err(format!("node {node_id} must take its own generation's report").into());
    }
    match reached {
        Reached::Draining => {}
        Reached::Cancelled => move_phase(pool, node_id, None).await?,
        Reached::Drained | Reached::Terminating => {
            if !advance_v2_drained(pool, node_id, generation).await? {
                return Err(format!("node {node_id} must reach drained").into());
            }
            if matches!(reached, Reached::Terminating) {
                move_phase(pool, node_id, Some("terminating")).await?;
                // The terminating tick stores its own fresh report before
                // either pin repair or the fence can consume it.
                let report = StoredV2Report {
                    terminate_attempt: listed(pool, node_id).await?.terminate_attempt,
                    ..finished()
                };
                assert!(record_v2_report(pool, node_id, generation, &report, &[], &[]).await?);
            }
        }
    }
    Ok((node_id, generation))
}

/// Fence `instance` on `node_id`, as the terminate transaction does.
async fn fence(pool: &PgPool, node_id: NodeId, instance: &str) -> TestResult {
    write_fence(&mut *pool.acquire().await?, node_id, instance).await?;
    Ok(())
}

/// Record that Auto Scaling accepted the termination of the fenced `instance`.
async fn dispatch(pool: &PgPool, node_id: NodeId, generation: i64, instance: &str) -> TestResult {
    if !record_v2_dispatched(pool, node_id, generation, instance).await? {
        return Err(format!("node {node_id} must take the dispatch").into());
    }
    Ok(())
}

/// Record that EC2 listed `instance`, the one the drain asks about,
/// `terminated`.
async fn observe(pool: &PgPool, node_id: NodeId, generation: i64, instance: &str) -> TestResult {
    if !record_v2_terminated_observed(pool, node_id, generation, instance).await? {
        return Err(format!("node {node_id} must take the terminated record").into());
    }
    Ok(())
}

/// A re-drain of `node_id`: a fresh `:drain` after the last one, which
/// starts another generation.
async fn redrain(conn: &mut sqlx::PgConnection, node_id: NodeId) -> Result<(), String> {
    move_phase(&mut *conn, node_id, Some("draining"))
        .await
        .map_err(|error| error.to_string())?;
    drain_v2::start_v2_drain(&mut *conn, node_id, 0)
        .await
        .map_err(|error| error.to_string())
}

/// How a listed row moves on before the effect that re-reads it.
#[derive(Clone, Copy, Debug)]
enum MoveOn {
    /// A fresh `:drain`: another generation.
    Redrained,
    /// A registration of the same machine under a new Kubernetes UID.
    Replaced,
    /// A registration under the same UID that reports another instance.
    InstanceCorrected,
    /// `:undrain`.
    Undrained,
    /// The let-go cleared the drain.
    Cleared,
}

async fn move_on(pool: &PgPool, node_id: NodeId, how: MoveOn) -> TestResult {
    match how {
        MoveOn::Redrained => redrain(&mut *pool.acquire().await?, node_id).await?,
        MoveOn::Replaced => {
            register(pool, node_id, "uid-replacement", Some(INSTANCE)).await?;
        }
        MoveOn::InstanceCorrected => {
            register(pool, node_id, "uid", Some("i-0000000000000f0f0")).await?;
        }
        MoveOn::Undrained => move_phase(pool, node_id, None).await?,
        MoveOn::Cleared => {
            let generation = generation(pool, node_id).await?;
            if !let_go_v2_node(pool, node_id, generation, Some("draining"), None, "let go").await? {
                return Err(format!("node {node_id} must be let go").into());
            }
        }
    }
    Ok(())
}

/// Insert a Kubernetes sandbox of [`ORG`] as the API's create does, restoring
/// a snapshot under a lease (`restoring`) when `restore` says so, else
/// `creating`; unplaced either way.
async fn create(pool: &PgPool, id: SandboxId, restore: bool) -> TestResult {
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: org()?,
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
        restore.then(Uuid::now_v7),
        300,
    )
    .await?;
    Ok(())
}

/// A sandbox of [`ORG`] started on `node` (its pod scheduled there, its
/// active and target node), or started with no node.
async fn started(pool: &PgPool, node: Option<NodeId>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    create(pool, id, false).await?;
    if let Some(node) = node {
        seed::place_pod(pool, id, node).await?;
    }
    seed::finish_create_on(pool, id, node).await?;
    Ok(id)
}

/// A [`started`] sandbox on `node` that `stamp`'s action then left there.
async fn stamped(pool: &PgPool, node: NodeId, stamp: ActionStamp) -> TestResult<SandboxId> {
    let id = started(pool, Some(node)).await?;
    seed::stamp(pool, id, stamp).await?;
    Ok(id)
}

/// `id`, suspended on `node` as a restore that failed leaves it: a create
/// restoring a snapshot, its pod scheduled on `node`, then its restore claim
/// reverted. `suspended`, still `on_node` with `node` its active and target
/// node, no artifact pinned, no execution.
async fn suspended_with_id(pool: &PgPool, id: SandboxId, node: NodeId) -> TestResult {
    create(pool, id, true).await?;
    seed::place_pod(pool, id, node).await?;
    let mut tx = pool.begin().await?;
    if sandbox_store::row_locks::lock_id(&mut *tx, id)
        .await?
        .is_none()
    {
        return Err(format!("sandbox {id} must exist").into());
    }
    sandbox_store::restore_lease::revert_restore_claim_lifecycle(&mut *tx, id).await?;
    tx.commit().await?;
    Ok(())
}

/// [`suspended_with_id`] under a new id.
async fn suspended(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    suspended_with_id(pool, id, node).await?;
    Ok(id)
}

/// A [`suspended`] sandbox released from every node, as a teardown that
/// keeps it recoverable releases it.
async fn released(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    let id = suspended(pool, node).await?;
    home(pool, id, None).await?;
    Ok(id)
}

/// A catalog snapshot of `kind` for `artifact`, in `state`, stored.
async fn catalog(
    pool: &PgPool,
    id: SandboxId,
    artifact: Uuid,
    kind: &str,
    state: &str,
) -> TestResult<Uuid> {
    catalog_typed(pool, id, artifact, kind, kind, state).await
}

/// A catalog snapshot of type `snapshot_type` for `artifact`, an artifact of
/// `kind`, in `state`, stored.
async fn catalog_typed(
    pool: &PgPool,
    id: SandboxId,
    artifact: Uuid,
    snapshot_type: &str,
    kind: &str,
    state: &str,
) -> TestResult<Uuid> {
    let snapshot = SnapshotId::new();
    let origin = if kind == "disk" {
        ArtifactOrigin::Stop
    } else {
        ArtifactOrigin::Suspend
    };
    let new = NewSnapshot::new(
        snapshot,
        id,
        SnapshotKind::from_str(snapshot_type)?,
        SnapshotState::from_str(state)?,
        OrgId::from_uuid(Uuid::parse_str(ORG)?),
        ExactStorageUri::parse("s3://test-bucket/drain-v2?region=us-east-1")?,
    )
    .with_artifact(SnapshotArtifact::new(
        Some(LocalArtifactId::from_uuid(artifact)),
        ArtifactKind::from_str(kind)?,
        origin,
        None,
    )?);
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut *pool.acquire().await?, &new).await?;
    if outcome != InsertOutcome::Created {
        return Err(format!("snapshot {snapshot} was already registered").into());
    }
    Ok(snapshot.as_uuid())
}

/// Move the row to `node`, active and target, as the pod placement records a
/// pod Kubernetes scheduled there; or release it from every node, keeping
/// its placement clock, as a teardown that keeps it recoverable does.
async fn home(pool: &PgPool, id: SandboxId, node: Option<NodeId>) -> TestResult {
    match node {
        Some(node) => seed::place_pod(pool, id, node).await,
        None => {
            let mut tx = pool.begin().await?;
            if sandbox_store::row_locks::lock_id(&mut *tx, id)
                .await?
                .is_none()
            {
                return Err(format!("sandbox {id} must exist").into());
            }
            if !sandbox_store::pod_tracking::unplace_after_pod_teardown_preserving_placement_clock(
                &mut *tx, id,
            )
            .await?
            {
                return Err(format!("sandbox {id} must be released").into());
            }
            tx.commit().await?;
            Ok(())
        }
    }
}

/// Pin `artifact` as the row's current full artifact, as a suspend does.
async fn pin_full(pool: &PgPool, id: SandboxId, artifact: Uuid) -> TestResult {
    let artifact = LocalArtifactId::from_uuid(artifact);
    artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        id,
        Some((artifact, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    // The write checks only the id: read it back so a missing row fails here.
    let pinned = sandbox_store::get(pool, id)
        .await?
        .and_then(|row| row.current_local_artifact_id);
    if pinned != Some(artifact) {
        return Err(format!("sandbox {id} must carry the pin, found {pinned:?}").into());
    }
    Ok(())
}

/// Generation 1 of `id`, active and `running` on `node_name`, tracking a pod
/// with no UID yet.
async fn first_generation(
    pool: &PgPool,
    id: SandboxId,
    pod_name: &str,
    pod_namespace: &str,
    node_name: &str,
) -> TestResult {
    insert_first_generation(
        &mut *pool.acquire().await?,
        id,
        &ClaimedSlotBindSource {
            pod_name: pod_name.to_string(),
            pod_namespace: pod_namespace.to_string(),
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: Some(node_name.to_string()),
        },
        Uuid::now_v7(),
    )
    .await?;
    Ok(())
}

/// The node's admin row; a missing row fails.
async fn node_row(pool: &PgPool, node_id: NodeId) -> TestResult<AdminNodeRow<Value, Value>> {
    Ok(admin_node(pool, node_id)
        .await?
        .ok_or_else(|| format!("node {node_id} must exist"))?)
}

/// The row's `(active_node_id, target_node_id)`; a missing row fails.
async fn homes(pool: &PgPool, id: SandboxId) -> TestResult<(Option<NodeId>, Option<NodeId>)> {
    let record = sandbox_store::get(pool, id)
        .await?
        .ok_or_else(|| format!("sandbox {id} must exist"))?;
    Ok((record.active_node_id, record.target_node_id))
}

/// One reported evacuation of `id`'s artifact `artifact`, of `kind`.
fn evacuated(
    id: SandboxId,
    kind: pplx_space_sbx_mgr_client::proto::ArtifactKind,
    artifact: Uuid,
) -> DrainEvacuated {
    DrainEvacuated {
        sandbox_id: id.to_string(),
        artifact_kind: kind as i32,
        artifact_id: artifact.to_string(),
    }
}

/// The row's version: equal before and after iff nothing wrote it, a write
/// that changes no value included.
async fn row_version(pool: &PgPool, id: SandboxId) -> TestResult<SandboxRowVersion> {
    Ok(sandbox_row_version(pool, id)
        .await?
        .ok_or("the sandboxes row is missing")?)
}

/// A report's evacuations are recorded in one call, one answer per entry in
/// order: a suspended sandbox is recorded once a wake would restore the
/// full artifact the node names for it, and is not yet while that artifact
/// uploads (then is, once its upload finalizes), is ready only as another
/// kind, or while the row marks another artifact. A row the node's suspend
/// isn't projected onto yet holds; a started row an active execution on a
/// named other node runs is recorded; a restoring row placed nowhere holds;
/// a gone row is recorded. Each hold gives its own reason, naming the
/// reported artifact. Recording writes no row, however often it runs.
#[tokio::test(flavor = "current_thread")]
async fn a_finished_sandbox_is_recorded_once_a_wake_restores_its_reported_artifact() -> TestResult {
    use pplx_space_sbx_mgr_client::proto::ArtifactKind as Kind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node, _) = draining(pool).await?;
    // The draining node's Kubernetes name, which an execution on another
    // node is told apart from.
    identity(pool, node, Some(INSTANCE)).await?;
    let elsewhere = NodeId::new();
    let artifact = Uuid::now_v7();
    let durable = suspended(pool, node).await?;
    catalog(pool, durable, artifact, "full", "ready").await?;
    let unprojected = started(pool, Some(node)).await?;
    catalog(pool, unprojected, artifact, "full", "ready").await?;
    let uploading = suspended(pool, node).await?;
    let upload = catalog(pool, uploading, artifact, "full", "creating").await?;
    // A ready, stored snapshot of type full whose artifact's kind isn't full:
    // nothing in the schema ties the two, and a wake restores only a full
    // artifact.
    let other_kind = suspended(pool, node).await?;
    catalog_typed(pool, other_kind, artifact, "full", "disk", "ready").await?;
    let marks_another = released(pool, node).await?;
    let marked = Uuid::now_v7();
    catalog(pool, marks_another, marked, "full", "ready").await?;
    pin_full(pool, marks_another, marked).await?;
    let woken = started(pool, Some(elsewhere)).await?;
    catalog(pool, woken, artifact, "full", "ready").await?;
    first_generation(pool, woken, &format!("pod-{woken}"), "space", "elsewhere").await?;
    let restoring = SandboxId::new();
    create(pool, restoring, true).await?;
    catalog(pool, restoring, artifact, "full", "ready").await?;
    let gone = SandboxId::new();

    let rows = [
        durable,
        unprojected,
        uploading,
        other_kind,
        marks_another,
        woken,
        restoring,
    ];
    let mut before = Vec::new();
    for id in rows {
        before.push(row_version(pool, id).await?);
    }
    let report: Vec<DrainEvacuated> = rows
        .iter()
        .chain([&gone])
        .map(|id| evacuated(*id, Kind::Full, artifact))
        .collect();
    let no_ready_full = format!(
        "the catalog holds no ready full snapshot of the reported artifact {artifact} with a \
         live storage location yet"
    );
    let no_listed_copy = format!(
        "the catalog holds no ready full copy of the reported artifact {artifact} at a live \
         storage location"
    );
    let expected = [
        ("durable", EvacuationRecord::Recorded),
        (
            "unprojected",
            EvacuationRecord::NotYet(format!(
                "the node's suspend isn't projected onto the row yet (reported artifact \
                 {artifact})"
            )),
        ),
        ("uploading", EvacuationRecord::NotYet(no_ready_full.clone())),
        // A stop-origin disk artifact cannot supply an unpinned suspend
        // restore, even when the snapshot row says full.
        ("other kind", EvacuationRecord::NotYet(no_ready_full)),
        (
            "marks another",
            EvacuationRecord::NotYet(format!(
                "a wake would restore artifact {marked}, not the reported artifact {artifact}, \
                 and {no_listed_copy}"
            )),
        ),
        ("runs on a named other node", EvacuationRecord::Recorded),
        (
            "restoring, placed nowhere",
            EvacuationRecord::NotYet(format!(
                "the row is restoring with no active execution bound to another node: it may \
                 still need the node (reported artifact {artifact})"
            )),
        ),
        ("gone", EvacuationRecord::Recorded),
    ];
    for _ in 0..2 {
        let records = record_v2_evacuations(pool, node, &report).await?;
        assert_eq!(records.len(), expected.len());
        for (record, (entry, want)) in records.iter().zip(&expected) {
            assert_eq!(record, want, "{entry}");
        }
    }
    // The upload finalizes: the same report records the uploading entry,
    // and every other entry's answer stays as it was.
    finalize_attempt(
        pool,
        SnapshotId::from_uuid(upload),
        SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the reported artifact's upload must be open")?;
    let records = record_v2_evacuations(pool, node, &report).await?;
    assert_eq!(records.len(), expected.len());
    for (record, (entry, want)) in records.iter().zip(&expected) {
        if *entry == "uploading" {
            assert_eq!(record, &EvacuationRecord::Recorded, "{entry}, finalized");
        } else {
            assert_eq!(record, want, "{entry}, after the upload finalized");
        }
    }
    // Finalizing wrote the snapshot row only.
    for (id, before) in rows.iter().zip(before) {
        assert_eq!(
            row_version(pool, *id).await?,
            before,
            "{id}: nothing written"
        );
    }
    Ok(())
}

/// A v2 drain doesn't move a stopped sandbox: a stopped sandbox's disk the
/// node reports evacuated is never recorded, even with the disk ready and
/// stored since the stop, and the row isn't written; a full snapshot
/// reported for it holds too, wherever the row is homed. Stored unrecorded,
/// it keeps the drain from `drained`. An entry of an unknown kind, or whose
/// ids don't parse, isn't recorded either, and its reason names what it
/// reported; the rest of the report is still answered.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_disk_or_an_unreadable_entry_is_never_recorded() -> TestResult {
    use pplx_space_node_registration_store::drain_v2::StoredV2Unrecorded;
    use pplx_space_sandbox_store::drain_terminate::evacuation_verdict::STOPPED_HELD;
    use pplx_space_sbx_mgr_client::proto::ArtifactKind as Kind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node, generation) = draining(pool).await?;
    let id = stamped(pool, node, ActionStamp::Stop).await?;
    let disk = Uuid::now_v7();
    catalog(pool, id, disk, "disk", "ready").await?;
    let before = row_version(pool, id).await?;
    let durable = suspended(pool, node).await?;
    let full = Uuid::now_v7();
    catalog(pool, durable, full, "full", "ready").await?;
    let unreadable = DrainEvacuated {
        artifact_id: "not-an-artifact".to_owned(),
        ..evacuated(durable, Kind::Full, full)
    };
    let records = record_v2_evacuations(
        pool,
        node,
        &[
            evacuated(id, Kind::Disk, disk),
            evacuated(id, Kind::Unspecified, disk),
            unreadable,
            evacuated(id, Kind::Full, disk),
            evacuated(durable, Kind::Full, full),
        ],
    )
    .await?;
    assert_eq!(
        records[0],
        EvacuationRecord::NotYet(DISK_NOT_RECORDED.to_owned())
    );
    assert_eq!(
        records[1],
        EvacuationRecord::NotYet(format!(
            "unknown artifact kind {} of reported artifact {disk}",
            Kind::Unspecified as i32
        )),
        "an entry of an unknown kind"
    );
    assert_eq!(
        records[2],
        EvacuationRecord::NotYet(format!(
            "invalid artifact id not-an-artifact: {}",
            Uuid::from_str("not-an-artifact")
                .err()
                .ok_or("not-an-artifact must not parse")?
        )),
        "an entry whose artifact id doesn't parse"
    );
    assert_eq!(
        records[3],
        EvacuationRecord::NotYet(format!("{STOPPED_HELD} (reported artifact {disk})")),
        "the stopped row reported as a full artifact"
    );
    assert_eq!(records[4], EvacuationRecord::Recorded);
    assert_eq!(
        row_version(pool, id).await?,
        before,
        "the row isn't written"
    );
    let (elsewhere, _) = draining(pool).await?;
    home(pool, id, Some(elsewhere)).await?;
    assert!(
        matches!(
            record_v2_evacuations(pool, node, &[evacuated(id, Kind::Full, disk)]).await?[..],
            [EvacuationRecord::NotYet(_)]
        ),
        "a home elsewhere alone doesn't move a stopped sandbox on"
    );

    let unrecorded = StoredV2Report {
        reported_at: 1,
        evacuated_grew_at: 1,
        unrecorded: vec![StoredV2Unrecorded {
            sandbox_id: id.to_string(),
            reason: DISK_NOT_RECORDED.to_owned(),
            since: 1,
        }],
        ..StoredV2Report::default()
    };
    assert!(record_v2_report(pool, node, generation, &unrecorded, &[], &[]).await?);
    assert!(
        !advance_v2_drained(pool, node, generation).await?,
        "an unrecorded disk keeps the drain unfinished"
    );
    Ok(())
}

/// The report is stored only under the row's own generation, and `drained`
/// needs a stored report under that same generation with nothing pending,
/// blocked or unrecorded.
#[tokio::test(flavor = "current_thread")]
async fn the_report_and_the_drained_edge_need_the_rows_own_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node, generation) = draining(pool).await?;
    let report = |pending: &[&str]| StoredV2Report {
        reported_at: 1,
        evacuated_grew_at: 1,
        pending: pending
            .iter()
            .map(
                |id| pplx_space_node_registration_store::drain_v2::StoredV2Pending {
                    sandbox_id: (*id).to_owned(),
                    wait: pplx_space_node_registration_store::drain_v2::StoredV2Wait::Moving,
                    running: false,
                    reason: String::new(),
                    since: None,
                    pool_member: false,
                },
            )
            .collect(),
        ..StoredV2Report::default()
    };

    let earlier = generation - 1;
    assert!(
        !record_v2_report(pool, node, earlier, &report(&[]), &[], &[]).await?,
        "another generation's report"
    );
    assert!(
        !advance_v2_drained(pool, node, generation).await?,
        "no report"
    );
    assert!(record_v2_report(pool, node, generation, &report(&["p"]), &[], &[]).await?);
    assert!(
        !advance_v2_drained(pool, node, generation).await?,
        "a pending entry"
    );
    assert!(record_v2_report(pool, node, generation, &report(&[]), &[], &[]).await?);
    assert!(
        !advance_v2_drained(pool, node, earlier).await?,
        "another generation's edge"
    );
    assert!(advance_v2_drained(pool, node, generation).await?);
    let row = node_row(pool, node).await?;
    let (phase, status) = (row.drain_phase, row.drain_status.ok_or("a status")?);
    assert_eq!(phase.as_deref(), Some("drained"));
    assert_eq!(
        status["generation"], generation,
        "the generation stays with the report"
    );
    Ok(())
}

/// The cancel's finish lifts the cordon first, with no row lock held, and
/// clears the v2 columns only after a lift that succeeded, while the row is
/// still the listed generation's cancel. The lift is asked for with the
/// Node's name and the uid the tick listed. A row that moved on since the
/// listing (re-drained, or taken by a registration for another machine) is
/// neither uncordoned nor cleared, nor is a listing that isn't a cancel. A
/// failed lift clears nothing; a lift during which the row moved on, which a
/// row lock would have blocked, clears nothing and reports false.
#[tokio::test(flavor = "current_thread")]
async fn the_cancel_clears_only_after_its_lift_and_only_its_generations_cancel() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let uncordoned = std::sync::Mutex::new(Vec::new());
    let uncordon = |name: String, uid: Option<String>| {
        uncordoned.lock().unwrap().push((name, uid));
        async { Ok::<_, String>(()) }
    };
    let cleared = |pool: PgPool, node: NodeId| async move {
        let engine = node_row(&pool, node).await?.drain_engine;
        TestResult::Ok(engine.is_none())
    };
    // A cancel listed, then moved on by `moved_on` before the finish.
    let cancel_moved_on = |moved_on: MoveOn| async move {
        let (node_id, _) = cancelled(pool).await?;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let node = listed(pool, node_id).await?;
        move_on(pool, node_id, moved_on).await?;
        TestResult::Ok(node)
    };
    for (case, moved_on) in [
        ("re-drained", MoveOn::Redrained),
        ("replaced by a registration", MoveOn::Replaced),
    ] {
        let node = cancel_moved_on(moved_on).await?;
        assert!(
            !finish_v2_cancel_after_lift(pool, &node, uncordon).await?,
            "{case}"
        );
        assert!(!cleared(pool.clone(), node.id).await?, "{case}");
    }
    let (still_draining, _) = draining(pool).await?;
    identity(pool, still_draining, Some(INSTANCE)).await?;
    let still_draining = listed(pool, still_draining).await?;
    assert!(!finish_v2_cancel_after_lift(pool, &still_draining, uncordon).await?);
    assert!(!cleared(pool.clone(), still_draining.id).await?);
    assert!(uncordoned.lock().unwrap().is_empty());

    let (undrained, _) = cancelled(pool).await?;
    let name = identity(pool, undrained, Some(INSTANCE)).await?;
    let undrained = listed(pool, undrained).await?;
    let failing = |_: String, _: Option<String>| async { Err::<(), _>("refused".to_owned()) };
    assert_eq!(
        finish_v2_cancel_after_lift(pool, &undrained, failing).await,
        Err("refused".to_owned())
    );
    assert!(!cleared(pool.clone(), undrained.id).await?, "a failed lift");

    // The row moves on while the lift runs, from another connection, which
    // a row lock held across the lift would block past its lock timeout.
    let (racing, _) = cancelled(pool).await?;
    identity(pool, racing, Some(INSTANCE)).await?;
    let racing = listed(pool, racing).await?;
    let racing_id = racing.id;
    let moves_on = |_: String, _: Option<String>| async move {
        let mut conn = pool.acquire().await.map_err(|error| error.to_string())?;
        sqlx::query(sql!("SET lock_timeout = '2s'"))
            .execute(&mut *conn)
            .await
            .map_err(|error| error.to_string())?;
        // An operator's `:drain`, then `:undrain`, while the lift runs: the
        // row becomes a newer generation's cancel, so only the finish's
        // generation compare refuses it.
        redrain(&mut conn, racing_id).await?;
        move_phase(&mut *conn, racing_id, None)
            .await
            .map_err(|error| error.to_string())?;
        Ok::<_, String>(())
    };
    assert_eq!(
        finish_v2_cancel_after_lift(pool, &racing, moves_on).await,
        Ok(false)
    );
    assert!(
        !cleared(pool.clone(), racing_id).await?,
        "moved on during the lift"
    );

    assert!(finish_v2_cancel_after_lift(pool, &undrained, uncordon).await?);
    assert!(cleared(pool.clone(), undrained.id).await?);
    assert_eq!(
        *uncordoned.lock().unwrap(),
        [(name, Some("uid".to_owned()))]
    );
    Ok(())
}

const INSTANCE: &str = "i-0000000000000d0d0";

/// The node's Kubernetes identity: name, uid `uid`, and [`INSTANCE`] unless
/// `instance` says otherwise.
/// A registration of the same machine under a new Kubernetes UID that holds
/// the node's row lock, its new UID written and not yet committed, while
/// the cancel finishes: the lift goes through, the clear waits for the row
/// lock, and once the registration commits the clear reads the new UID and
/// clears nothing. The cancel stays pending for the next tick. The clear's
/// compare reads `node_k8s`, another table than the row it updates, so it
/// holds only because the clear runs after the row lock, in a statement of
/// its own: an `UPDATE` that waits for a row lock goes on reading other
/// tables from the snapshot it started with.
#[tokio::test(flavor = "current_thread")]
async fn the_cancel_clears_nothing_once_a_registration_waiting_on_the_row_commits_a_new_uid()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, _) = cancelled(pool).await?;
    let name = identity(pool, node_id, Some(INSTANCE)).await?;
    let node = listed(pool, node_id).await?;

    // The registration's transaction: its `nodes` upsert locks the node row
    // first, then it writes the new UID, and holds both uncommitted.
    let instance = Ec2InstanceId::parse(INSTANCE).ok_or("a synthetic instance id")?;
    let mut registration = pool.begin().await?;
    register_k8s_node(
        &mut *registration,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: "uid-replacement",
            role: NodeRole::Worker,
            address: None,
            state: "registered",
            manage_state: false,
            instance_id: Some(&instance),
        },
        |_| {},
    )
    .await?;

    let finishing = {
        let pool = pool.clone();
        let node = node.clone();
        tokio::spawn(async move {
            finish_v2_cancel_after_lift(&pool, &node, |_, _| async { Ok::<_, String>(()) }).await
        })
    };
    let blocked =
        super::super::termination_gate_tests::wait_until_blocked(&mut registration).await?;
    assert!(
        blocked,
        "the cancel's clear never blocked on the node's row lock, so this test would pass \
         without the lock"
    );
    registration.commit().await?;

    assert_eq!(
        finishing.await.expect("the finish doesn't panic"),
        Ok(false),
        "a clear that waited for the registration must read its new UID"
    );
    let engine = node_row(pool, node_id).await?.drain_engine;
    assert_eq!(engine.as_deref(), Some("v2"), "the cancel stays pending");
    Ok(())
}

/// Register the worker's Kubernetes Node again under UID `uid`, naming
/// `instance`, as an insert-only registration does (`manage_state: false`, no
/// address): its `node_k8s` row records the instance, with the `nodes` row and
/// its drain as they are. `None` reports no instance, which keeps none.
async fn identity(pool: &PgPool, node_id: NodeId, instance: Option<&str>) -> TestResult<String> {
    node_row(pool, node_id).await?;
    let name = format!("worker-{}.synthetic.internal", node_id.as_uuid().simple());
    let instance = instance
        .map(|instance| Ec2InstanceId::parse(instance).ok_or("a synthetic instance id"))
        .transpose()?;
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: "uid",
            role: NodeRole::Worker,
            address: None,
            state: "registered",
            manage_state: false,
            instance_id: instance.as_ref(),
        },
        |_| {},
    )
    .await?;
    let recorded = pplx_space_node_registration_store::lookup::k8s_node_identity(pool, node_id)
        .await?
        .ok_or_else(|| format!("node {node_id} must have its node_k8s row"))?;
    if recorded.k8s_node_name != name || recorded.k8s_node_uid.as_deref() != Some("uid") {
        return Err(format!("node {node_id} must be registered as {name} under uid").into());
    }
    Ok(name)
}

/// A publication fresh for a minute.
async fn heartbeat(pool: &PgPool, node_id: NodeId) -> TestResult {
    upsert_from_publish(
        pool,
        &NodeStatusPublication {
            node_id,
            reported_window_secs: Some(60.0),
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at: LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: 60.0,
            environment_refs: EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    // The publication writes nothing for a node it doesn't find.
    node_row(pool, node_id)
        .await?
        .status_observed_at
        .ok_or("the heartbeat must have written a snapshot")?;
    Ok(())
}

/// A durable full snapshot of the row, taken now.
async fn durable(pool: &PgPool, id: SandboxId) -> TestResult {
    catalog(pool, id, Uuid::now_v7(), "full", "ready").await?;
    aged::placement_changed_an_hour_ago(pool, id).await?;
    Ok(())
}

/// `count` [`suspended`] rows of `node`, each with a [`durable`] capture the
/// repair proves, by id. The first is made through the store's verbs; the
/// rest are copied from it, every column as those verbs wrote it, under new
/// ids, a few statements per table, so many rows cost a few statements. The
/// rows and snapshots are copied through temporary tables on one
/// connection: rebuilding each from JSON costs about a millisecond a row.
async fn durable_pins(pool: &PgPool, node: NodeId, count: usize) -> TestResult<Vec<SandboxId>> {
    let Some(copies) = count.checked_sub(1) else {
        return Ok(Vec::new());
    };
    let template = suspended(pool, node).await?;
    durable(pool, template).await?;
    let copies: Vec<SandboxId> = (0..copies).map(|_| SandboxId::new()).collect();
    let mut conn = pool.acquire().await?;
    sqlx::query(sql!("CREATE TEMPORARY TABLE pin_rows (LIKE sandboxes)"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(sql!(
        "INSERT INTO pin_rows
         SELECT t.* FROM sandboxes t, UNNEST($2::UUID[]) AS copy(id) WHERE t.id = $1"
    ))
    .bind(template)
    .bind(&copies)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "UPDATE pin_rows p SET id = copy.id
           FROM (SELECT ctid AS row_at, row_number() OVER () AS n FROM pin_rows) r
           JOIN UNNEST($1::UUID[]) WITH ORDINALITY AS copy(id, n) USING (n)
          WHERE p.ctid = r.row_at"
    ))
    .bind(&copies)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "CREATE TEMPORARY TABLE pin_snapshots (LIKE snapshots)"
    ))
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO pin_snapshots
         SELECT sn.* FROM snapshots sn, UNNEST($2::UUID[]) AS copy(id) WHERE sn.sandbox_id = $1"
    ))
    .bind(template)
    .bind(&copies)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "UPDATE pin_snapshots p
            SET id = gen_random_uuid(), sandbox_id = copy.id, local_artifact_id = gen_random_uuid()
           FROM (SELECT ctid AS row_at, row_number() OVER () AS n FROM pin_snapshots) r
           JOIN UNNEST($1::UUID[]) WITH ORDINALITY AS copy(id, n) USING (n)
          WHERE p.ctid = r.row_at"
    ))
    .bind(&copies)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!("INSERT INTO sandboxes SELECT * FROM pin_rows"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(sql!("INSERT INTO snapshots SELECT * FROM pin_snapshots"))
        .execute(&mut *conn)
        .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
         SELECT (jsonb_populate_record(NULL::snapshot_storage_locations,
                                       to_jsonb(l) || jsonb_build_object(
                                           'id', gen_random_uuid(),
                                           'snapshot_id', sn.id))).*
           FROM snapshot_storage_locations l
           JOIN snapshots t ON t.id = l.snapshot_id AND t.sandbox_id = $1
           JOIN pin_snapshots sn ON TRUE"
    ))
    .bind(template)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!("DROP TABLE pin_rows, pin_snapshots"))
        .execute(&mut *conn)
        .await?;
    let mut ids = copies;
    ids.push(template);
    ids.sort();
    Ok(ids)
}

async fn columns(pool: &PgPool, node_id: NodeId) -> TestResult<NodeColumns> {
    let row = node_row(pool, node_id).await?;
    Ok((
        row.drain_phase,
        row.drain_engine,
        row.drain_status,
        row.drain_last_error,
    ))
}

/// `(drain_phase, drain_engine, drain_status, drain_last_error)`.
type NodeColumns = (
    Option<String>,
    Option<String>,
    Option<serde_json::Value>,
    Option<String>,
);

async fn listed(pool: &PgPool, node_id: NodeId) -> TestResult<V2Node> {
    Ok(list_v2_nodes(pool)
        .await?
        .into_iter()
        .find(|node| node.id == node_id)
        .ok_or("listed")?)
}

/// A tick paused after recording a clean report resumes after another
/// tick refused the request and the operator retried the same drain.
#[tokio::test(flavor = "current_thread")]
async fn a_retry_cannot_consume_the_previous_terminate_attempts_clean_report() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (id, generation) = done(pool, Reached::Terminating, &[]).await?;
    identity(pool, id, Some(INSTANCE)).await?;
    let pin = suspended(pool, id).await?;
    durable(pool, pin).await?;
    let old = listed(pool, id).await?;
    let mut clean = old.report.clone().ok_or("clean report")?;
    let at = clean.reported_at;
    let attempt = old.terminate_attempt;
    assert_eq!(attempt, Some(1));
    assert!(return_v2_drained(pool, id, generation, attempt, "call failed").await?);
    move_phase(pool, id, Some("terminating")).await?;
    let retry = listed(pool, id).await?;
    assert_eq!(retry.terminate_attempt, Some(2));
    assert_eq!(retry.report, old.report);

    let repair = repair_v2_pins(pool, &old, generation, at, &HashMap::new(), TARGET_START).await?;
    let fence = fence_v2_node(pool, &old, generation, at, &[]).await?;
    assert_eq!((repair, fence), (PinRepair::Moved, Fence::Moved));
    assert_eq!(homes(pool, pin).await?, (Some(id), Some(id)));
    assert_eq!(
        fence_v2_node(pool, &retry, generation, at, &[]).await?,
        Fence::Moved
    );

    // Even if the retry's new report has the same timestamp, it belongs
    // only to the tick that listed the new attempt.
    clean.terminate_attempt = retry.terminate_attempt;
    assert!(record_v2_report(pool, id, generation, &clean, &[], &[]).await?);
    assert_eq!(
        fence_v2_node(pool, &old, generation, at, &[]).await?,
        Fence::Moved
    );
    let repair =
        repair_v2_pins(pool, &retry, generation, at, &HashMap::new(), TARGET_START).await?;
    assert!(matches!(repair, PinRepair::Batch(batch) if batch.released == [pin]));
    assert_eq!(
        fence_v2_node(pool, &retry, generation, at, &[]).await?,
        Fence::Fenced(INSTANCE.to_owned())
    );
    Ok(())
}

/// The terminate transaction fences only its generation's unfenced
/// `terminating` node with a recorded instance, holding the clean report the
/// tick stored, once nothing names it. It releases nothing: a durable
/// suspended row the pin repair left still names the node and holds the
/// fence, and no `evacuated_total` is written. A row or execution that names
/// it holds the fence, recorded in `drain_last_error` with the rows the
/// repair held: a pin, a stopped row, a row placed on the node by
/// `active_node_id` alone, an active execution on its Kubernetes name. The
/// fence is refused as moved when the row no longer carries the Kubernetes
/// UID, or the instance, the tick listed and its `DrainNode` call was made
/// against, or another report than the tick's clean one, older or newer
/// than the stored one; an instance recorded since a listing that had none,
/// under the same UID, is fenced.
#[tokio::test(flavor = "current_thread")]
async fn the_terminate_transaction_fences_only_an_empty_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in [
        "fenced",
        "legacy request and report",
        "a durable pin the repair left holds",
        "another generation",
        "already fenced",
        "drained",
        "no instance",
        "held by a row",
        "held by a stopped row",
        "held by a placed row",
        "held by an execution",
        "listed under another uid",
        "listed with another instance",
        "an instance recorded since a listing with none",
        "another report stored since",
        "a newer clean report stored since",
        "a report with an entry pending",
    ] {
        let reached = if matches!(case, "drained" | "legacy request and report") {
            Reached::Drained
        } else {
            Reached::Terminating
        };
        let (node_id, drain) = done(pool, reached, &[]).await?;
        if case == "legacy request and report" {
            // Older admission changed the phase without numbering it.
            sqlx::query(sql!(
                "UPDATE nodes SET drain_phase = 'terminating' WHERE id = $1"
            ))
            .bind(node_id)
            .execute(pool)
            .await?;
            assert!(record_v2_report(pool, node_id, drain, &finished(), &[], &[]).await?);
        }
        if case == "already fenced" {
            fence(pool, node_id, "i-0000000000000e0e0").await?;
        }
        let name = identity(pool, node_id, (case != "no instance").then_some(INSTANCE)).await?;
        if case == "a report with an entry pending" {
            let mut pending = finished();
            pending.terminate_attempt = listed(pool, node_id).await?.terminate_attempt;
            pending.pending.push(drain_v2::StoredV2Pending {
                sandbox_id: SandboxId::new().to_string(),
                wait: drain_v2::StoredV2Wait::Moving,
                running: false,
                reason: String::new(),
                since: None,
                pool_member: false,
            });
            record_v2_report(pool, node_id, drain, &pending, &[], &[]).await?;
        }
        if case == "a newer clean report stored since" {
            let newer = StoredV2Report {
                terminate_attempt: listed(pool, node_id).await?.terminate_attempt,
                reported_at: finished().reported_at + 1,
                ..finished()
            };
            assert!(
                record_v2_report(pool, node_id, drain, &newer, &[], &[]).await?,
                "{case}: the newer report is stored"
            );
        }
        let status = columns(pool, node_id).await?.2.ok_or("a status")?;
        let generation = if case == "another generation" {
            drain + 1
        } else {
            drain
        };
        let mut left = None;
        let mut holder = None;
        match case {
            "a durable pin the repair left holds" | "held by a row" => {
                let id = suspended(pool, node_id).await?;
                durable(pool, id).await?;
                left = Some(id);
                holder = Some(id);
            }
            "held by a stopped row" => {
                holder = Some(stamped(pool, node_id, ActionStamp::Stop).await?);
            }
            "held by a placed row" => {
                // Only `active_node_id` names the node: no pod placement
                // writes the target pointer.
                let id = SandboxId::new();
                create(pool, id, false).await?;
                seed::finish_create_on(pool, id, Some(node_id)).await?;
                assert_eq!(homes(pool, id).await?, (Some(node_id), None), "{case}");
                holder = Some(id);
            }
            "held by an execution" => {
                let id = started(pool, None).await?;
                first_generation(pool, id, "space-sbx-synthetic", "sandboxes", &name).await?;
                holder = Some(id);
            }
            _ => {}
        }
        let mut node = listed(pool, node_id).await?;
        match case {
            "listed under another uid" => node.k8s_node_uid = Some("uid-before".to_owned()),
            "listed with another instance" => {
                node.instance_id = Some("i-0000000000000b0b0".to_owned());
            }
            "an instance recorded since a listing with none" => node.instance_id = None,
            _ => {}
        }
        let reported_at = if case == "another report stored since" {
            finished().reported_at + 1
        } else {
            finished().reported_at
        };
        let repair_held = holder
            .map(|id| vec![(id, "a synthetic hold".to_owned())])
            .unwrap_or_default();
        let fence = fence_v2_node(pool, &node, generation, reported_at, &repair_held).await?;
        let (_, _, stored, last_error) = columns(pool, node_id).await?;
        let fenced = stored
            .as_ref()
            .and_then(|status| status.get("terminate_instance"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        match case {
            "fenced"
            | "legacy request and report"
            | "an instance recorded since a listing with none" => {
                assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
                assert_eq!(fenced.as_deref(), Some(INSTANCE), "{case}");
                assert_eq!(
                    listed(pool, node_id).await?.fence.as_deref(),
                    Some(INSTANCE)
                );
            }
            "no instance" => {
                assert_eq!(fence, Fence::NoInstance, "{case}");
                assert_eq!(stored.as_ref(), Some(&status), "{case}");
            }
            "a durable pin the repair left holds"
            | "held by a row"
            | "held by a stopped row"
            | "held by a placed row"
            | "held by an execution" => {
                let Fence::Held(held) = fence else {
                    panic!("{case}: {fence:?}");
                };
                let holder = holder.ok_or("holder")?;
                // The repair's reason names the holder too: look past it.
                let (_, references) = held
                    .split_once("; references: ")
                    .ok_or_else(|| format!("{case}: no references: {held}"))?;
                assert!(
                    references.contains(&holder.to_string()),
                    "{case}: the references name the holder: {held}"
                );
                assert!(
                    held.starts_with(&format!(
                        "terminate held: {holder}: a synthetic hold; references: "
                    )),
                    "{case}: the repair's reason leads, then the references: {held}"
                );
                assert_eq!(last_error.as_deref(), Some(held.as_str()), "{case}");
                assert_eq!(fenced, None, "{case}");
            }
            _ => {
                assert_eq!(fence, Fence::Moved, "{case}");
                assert_eq!(stored.as_ref(), Some(&status), "{case}");
            }
        }
        if let Some(id) = left {
            assert_eq!(
                homes(pool, id).await?,
                (Some(node_id), Some(node_id)),
                "{case}: the fence releases nothing"
            );
            let status = StoredV2Status::from_column(stored.as_ref())?.ok_or("status")?;
            assert!(status.evacuated_total.is_empty(), "{case}: nothing counted");
        }
    }
    Ok(())
}

/// One pin repair batch, under the node's lock: on the unfenced
/// `terminating` drain the tick listed, holding the clean report it stored,
/// it releases a durable suspended row naming the node that the node never
/// listed, retires its execution on the node's name, and writes no
/// `evacuated_total`; a row the node listed with another capture than the
/// catalog's is held, named. Nothing is released, nothing retired, and the
/// batch is moved, on a `draining` or a `drained` node, listed so or found so
/// under the lock by a batch that listed it `terminating`, a fenced row,
/// another report than the tick's, older or newer than the stored one, a
/// report with an entry pending, or a registration that moved the machine:
/// both rows, their executions and snapshots are byte for byte as they were.
#[tokio::test(flavor = "current_thread")]
async fn a_repair_batch_releases_only_under_the_listed_unfenced_clean_drain() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in [
        "terminating",
        "draining",
        "drained",
        "listed terminating, row draining",
        "listed terminating, row drained",
        "fenced",
        "another report",
        "a newer clean report",
        "pending",
        "another uid",
    ] {
        let reached = match case {
            "draining" | "listed terminating, row draining" => Reached::Draining,
            "drained" | "listed terminating, row drained" => Reached::Drained,
            _ => Reached::Terminating,
        };
        let (node_id, generation) = done(pool, reached, &[]).await?;
        let name = identity(pool, node_id, Some(INSTANCE)).await?;
        let unlisted = suspended(pool, node_id).await?;
        durable(pool, unlisted).await?;
        let pod = format!("space-sbx-lock-{}", unlisted.as_uuid().simple());
        first_generation(pool, unlisted, &pod, "sandboxes", &name).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET state = 'running', updated_at = NOW() - INTERVAL '1 day'
              WHERE sandbox_id = $1"
        ))
        .bind(unlisted)
        .execute(pool)
        .await?;
        let listed_other = suspended(pool, node_id).await?;
        durable(pool, listed_other).await?;
        let before = holds_fingerprint(pool, &[unlisted, listed_other]).await?;
        if case == "fenced" {
            fence(pool, node_id, INSTANCE).await?;
        }
        if case == "pending" {
            let mut pending = finished();
            pending.terminate_attempt = listed(pool, node_id).await?.terminate_attempt;
            pending.pending.push(drain_v2::StoredV2Pending {
                sandbox_id: SandboxId::new().to_string(),
                wait: drain_v2::StoredV2Wait::Moving,
                running: false,
                reason: String::new(),
                since: None,
                pool_member: false,
            });
            record_v2_report(pool, node_id, generation, &pending, &[], &[]).await?;
        }
        if case == "a newer clean report" {
            let newer = StoredV2Report {
                terminate_attempt: listed(pool, node_id).await?.terminate_attempt,
                reported_at: finished().reported_at + 1,
                ..finished()
            };
            assert!(
                record_v2_report(pool, node_id, generation, &newer, &[], &[]).await?,
                "{case}: the newer report is stored"
            );
        }
        let mut node = listed(pool, node_id).await?;
        if case == "another uid" {
            node.k8s_node_uid = Some("uid-before".to_owned());
        }
        if case.starts_with("listed terminating") {
            node.phase = Some("terminating".to_owned());
        }
        let reported_at = if case == "another report" {
            finished().reported_at + 1
        } else {
            finished().reported_at
        };
        let listed_captures = HashMap::from([(listed_other, Uuid::now_v7())]);
        let batch = repair_v2_pins(
            pool,
            &node,
            generation,
            reported_at,
            &listed_captures,
            TARGET_START,
        )
        .await?;
        let status = StoredV2Status::from_column(columns(pool, node_id).await?.2.as_ref())?
            .ok_or("status")?;
        assert!(status.evacuated_total.is_empty(), "{case}: nothing counted");
        match case {
            "terminating" => {
                let PinRepair::Batch(batch) = batch else {
                    panic!("{case}: {batch:?}");
                };
                assert_eq!(batch.released, [unlisted], "{case}");
                assert!(batch.end, "{case}");
                let (held, why) = batch.held.first().ok_or("one held")?;
                assert_eq!(*held, listed_other, "{case}");
                assert!(why.contains("the node listed"), "{case}: {why}");
                assert_eq!(homes(pool, unlisted).await?, (None, None), "{case}");
                let executions = executions_of(pool, unlisted).await?;
                let [(_, _, _, _, state, active, _)] = executions.as_slice() else {
                    return Err(format!("{case}: one execution").into());
                };
                assert_eq!((state.as_str(), *active), ("forgotten", false), "{case}");
                assert_eq!(
                    homes(pool, listed_other).await?,
                    (Some(node_id), Some(node_id)),
                    "{case}"
                );
            }
            _ => {
                assert_eq!(batch, PinRepair::Moved, "{case}");
                assert_eq!(
                    homes(pool, unlisted).await?,
                    (Some(node_id), Some(node_id)),
                    "{case}: nothing released"
                );
                assert_eq!(
                    holds_fingerprint(pool, &[unlisted, listed_other]).await?,
                    before,
                    "{case}: rows, executions and snapshots as they were"
                );
            }
        }
    }
    Ok(())
}

/// A repair batch that finds a candidate's lock held by another writer past
/// its bound is contended and changes nothing; the next batch, once the
/// writer let go, releases the row.
#[tokio::test(flavor = "current_thread")]
async fn a_contended_repair_batch_changes_nothing_and_the_next_resumes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let id = suspended(pool, node_id).await?;
    durable(pool, id).await?;
    let node = listed(pool, node_id).await?;
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *holder)
        .await?;
    let reported_at = finished().reported_at;
    let batch = repair_v2_pins(
        pool,
        &node,
        generation,
        reported_at,
        &HashMap::new(),
        TARGET_START,
    )
    .await?;
    assert_eq!(batch, PinRepair::Contended);
    assert_eq!(homes(pool, id).await?, (Some(node_id), Some(node_id)));
    holder.rollback().await?;
    let PinRepair::Batch(batch) = repair_v2_pins(
        pool,
        &node,
        generation,
        reported_at,
        &HashMap::new(),
        TARGET_START,
    )
    .await?
    else {
        panic!("a batch");
    };
    assert_eq!(batch.released, [id]);
    Ok(())
}

/// The dispatch is recorded once, on the fenced instance of its generation's
/// `terminating` node, by the database clock; listing reads it back.
#[tokio::test(flavor = "current_thread")]
async fn the_dispatch_is_recorded_once_on_the_fenced_instance() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    fence(pool, node_id, INSTANCE).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    assert!(!record_v2_dispatched(pool, node_id, generation, "i-0000000000000e0e0").await?);
    assert!(!record_v2_dispatched(pool, node_id, generation + 1, INSTANCE).await?);
    assert!(record_v2_dispatched(pool, node_id, generation, INSTANCE).await?);
    assert!(!record_v2_dispatched(pool, node_id, generation, INSTANCE).await?);
    let node = listed(pool, node_id).await?;
    assert_eq!(node.fence.as_deref(), Some(INSTANCE));
    assert!(node.dispatched_at.is_some_and(|at| at > 0));

    let (unfenced, generation) = done(pool, Reached::Terminating, &[]).await?;
    assert!(!record_v2_dispatched(pool, unfenced, generation, INSTANCE).await?);
    let node = listed(pool, unfenced).await?;
    assert_eq!((node.fence, node.dispatched_at), (None, None));
    Ok(())
}

/// The first time EC2 lists the drain's instance `terminated` is recorded
/// by the database clock, on any v2 row of its generation asking about that
/// instance: the fenced one once written, else the recorded one. A second
/// record keeps the first time, and any other row is left as it was.
#[tokio::test(flavor = "current_thread")]
async fn the_first_terminated_is_recorded_on_the_asked_instance() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    const OTHER: &str = "i-0000000000000e0e0";
    for (case, reached, fenced, later, instance, records) in [
        (
            "fenced",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            INSTANCE,
            true,
        ),
        (
            "fenced, asked about another",
            Reached::Terminating,
            Some(OTHER),
            0,
            INSTANCE,
            false,
        ),
        (
            "another instance",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            OTHER,
            false,
        ),
        (
            "another generation",
            Reached::Terminating,
            Some(INSTANCE),
            1,
            INSTANCE,
            false,
        ),
        (
            "unfenced terminating",
            Reached::Terminating,
            None,
            0,
            INSTANCE,
            true,
        ),
        ("draining", Reached::Draining, None, 0, INSTANCE, true),
        ("drained", Reached::Drained, None, 0, INSTANCE, true),
        (
            "a cancel pending",
            Reached::Cancelled,
            None,
            0,
            INSTANCE,
            true,
        ),
    ] {
        let (node_id, drain) = done(pool, reached, &[]).await?;
        if let Some(instance) = fenced {
            fence(pool, node_id, instance).await?;
        }
        let generation = drain + later;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let status = columns(pool, node_id).await?.2.ok_or("a status")?;
        assert_eq!(
            record_v2_terminated_observed(pool, node_id, generation, instance).await?,
            records,
            "{case}"
        );
        let stored = columns(pool, node_id).await?.2.ok_or("a status")?;
        let node = listed(pool, node_id).await?;
        assert_eq!(
            node.terminated_observed_instance.as_deref(),
            records.then_some(instance),
            "{case}"
        );
        if !records {
            assert_eq!(stored, status, "{case}");
            continue;
        }
        let first = stored["terminated_observed_at"]
            .as_i64()
            .ok_or("an observation time")?;
        assert!(first > 0, "{case}");
        sqlx::query(sql!(
            "UPDATE nodes
                SET drain_status = drain_status || '{\"terminated_observed_at\": 1}'::JSONB
              WHERE id = $1"
        ))
        .bind(node_id)
        .execute(pool)
        .await?;
        assert!(record_v2_terminated_observed(pool, node_id, generation, instance).await?);
        assert_eq!(
            listed(pool, node_id).await?.terminated_observed_at,
            Some(1),
            "{case}"
        );
    }
    Ok(())
}

/// The delete of a terminated node's row needs the row to still carry the
/// fence with a dispatch, the record that EC2 listed the fenced instance
/// terminated (one about another instance doesn't count; one without an
/// instance does), the identity the tick read, a stale heartbeat and
/// nothing naming the node; it leaves no tombstone. A row a registration
/// took has no fence left; a fresh heartbeat or a moved identity waits; a
/// row that names the node lets it go instead, with the trace, writing no
/// sandbox row.
#[tokio::test(flavor = "current_thread")]
async fn the_terminated_delete_holds_its_guards_and_lets_go_on_a_reference() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    const OTHER: &str = "i-0000000000000e0e0";
    for case in [
        "deleted",
        "unfenced",
        "not dispatched",
        "terminated not recorded",
        "terminated recorded for another instance",
        "terminated recorded for the fence",
        "heartbeat fresh",
        "uid moved",
        "instance moved",
        "referenced",
    ] {
        let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
        match case {
            "unfenced" => {}
            "not dispatched" => {
                fence(pool, node_id, INSTANCE).await?;
                observe(pool, node_id, generation, INSTANCE).await?;
            }
            "terminated not recorded" => {
                fence(pool, node_id, INSTANCE).await?;
                dispatch(pool, node_id, generation, INSTANCE).await?;
            }
            "terminated recorded for another instance" => {
                // EC2 listed the instance registration recorded then, before
                // registration recorded the one the drain fenced.
                identity(pool, node_id, Some(OTHER)).await?;
                observe(pool, node_id, generation, OTHER).await?;
                identity(pool, node_id, Some(INSTANCE)).await?;
                fence(pool, node_id, INSTANCE).await?;
                dispatch(pool, node_id, generation, INSTANCE).await?;
            }
            _ => {
                fence(pool, node_id, INSTANCE).await?;
                dispatch(pool, node_id, generation, INSTANCE).await?;
                observe(pool, node_id, generation, INSTANCE).await?;
            }
        }
        if case == "deleted" {
            // The stamp as the drain loop wrote it before it recorded the
            // instance the stamp is about.
            sqlx::query(sql!(
                "UPDATE nodes SET drain_status = drain_status - 'terminated_observed_instance'
                  WHERE id = $1"
            ))
            .bind(node_id)
            .execute(pool)
            .await?;
        }
        let recorded = if case == "instance moved" {
            "i-0000000000000e0e0"
        } else {
            INSTANCE
        };
        identity(pool, node_id, Some(recorded)).await?;
        if case == "heartbeat fresh" {
            heartbeat(pool, node_id).await?;
        }
        let holder = if case == "referenced" {
            Some(suspended(pool, node_id).await?)
        } else {
            None
        };
        let status = columns(pool, node_id).await?.2.ok_or("a status")?;
        let mut node = listed(pool, node_id).await?;
        if case == "uid moved" {
            node.k8s_node_uid = Some("uid-before".to_owned());
        }
        let outcome = delete_v2_terminated(pool, &node, generation, INSTANCE).await?;
        let exists = admin_node::<Value, Value>(pool, node_id).await?.is_some();
        match case {
            "deleted" | "terminated recorded for the fence" => {
                assert_eq!(outcome, TerminatedDelete::Deleted, "{case}");
                assert!(!exists, "{case}");
                assert!(!seed::tombstoned(pool, node_id).await?);
            }
            "unfenced" => {
                assert_eq!(outcome, TerminatedDelete::Unfenced);
                assert!(exists);
            }
            "referenced" => {
                let holder = holder.ok_or("holder")?;
                let trace = format!(
                    "v2 drain let go after terminating {INSTANCE}: target_node_id held by {holder}; \
                     active_node_id held by {holder}"
                );
                let TerminatedDelete::LetGo(got) = &outcome else {
                    panic!("{case}: {outcome:?}");
                };
                assert!(
                    got.starts_with(&format!("v2 drain let go after terminating {INSTANCE}: "))
                        && got.contains(&format!("held by {holder}")),
                    "{got} vs {trace}"
                );
                assert_eq!(
                    columns(pool, node_id).await?,
                    (None, None, None, Some(got.clone()))
                );
                let (active, target) = homes(pool, holder).await?;
                assert_eq!((active, target), (Some(node_id), Some(node_id)));
            }
            _ => {
                assert!(
                    matches!(outcome, TerminatedDelete::Wait(_)),
                    "{case}: {outcome:?}"
                );
                assert!(exists, "{case}");
                assert_eq!(columns(pool, node_id).await?.2, Some(status), "{case}");
            }
        }
    }
    Ok(())
}

/// The let-go clears the phase and the v2 columns of the node in the generation,
/// phase and fence the tick read, records the trace, and writes no sandbox
/// row; a row that moved on is left as it was.
#[tokio::test(flavor = "current_thread")]
async fn the_let_go_clears_only_the_row_the_tick_read() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    const OTHER: &str = "i-0000000000000e0e0";
    for (case, reached, fenced, later, read_phase, read_fence, clears) in [
        (
            "drained",
            Reached::Drained,
            None,
            0,
            Some("drained"),
            None,
            true,
        ),
        (
            "cancel pending",
            Reached::Cancelled,
            None,
            0,
            None,
            None,
            true,
        ),
        (
            "fenced",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            Some("terminating"),
            Some(INSTANCE),
            true,
        ),
        (
            "another generation",
            Reached::Drained,
            None,
            1,
            Some("drained"),
            None,
            false,
        ),
        (
            "phase moved",
            Reached::Terminating,
            None,
            0,
            Some("drained"),
            None,
            false,
        ),
        (
            "another fence",
            Reached::Terminating,
            Some(OTHER),
            0,
            Some("terminating"),
            Some(INSTANCE),
            false,
        ),
        (
            "fenced since the tick read it",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            Some("terminating"),
            None,
            false,
        ),
        (
            "draining",
            Reached::Draining,
            None,
            0,
            Some("draining"),
            None,
            true,
        ),
        (
            "draining, another generation",
            Reached::Draining,
            None,
            1,
            Some("draining"),
            None,
            false,
        ),
    ] {
        // Escalated, so the let-go has a mode to clear; the undrain of the
        // cancelled row clears it first.
        let (node_id, drain) = done_with_mode(pool, reached, &[], true).await?;
        if let Some(instance) = fenced {
            fence(pool, node_id, instance).await?;
        }
        let generation = drain + later;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let status = columns(pool, node_id).await?.2.ok_or("a status")?;
        let pinned = started(pool, Some(node_id)).await?;
        let cleared = let_go_v2(
            pool,
            node_id,
            generation,
            read_phase,
            read_fence,
            "the trace",
        )
        .await?;
        assert_eq!(cleared, clears, "{case}");
        let (stored_phase, engine, stored, last_error) = columns(pool, node_id).await?;
        if clears {
            assert_eq!(
                (stored_phase, engine, stored, last_error),
                (None, None, None, Some("the trace".to_owned())),
                "{case}"
            );
            let mode = node_row(pool, node_id).await?.drain_mode;
            assert_eq!(mode, None, "{case}");
        } else {
            assert_eq!(stored, Some(status), "{case}");
        }
        let record = sandbox_store::get(pool, pinned)
            .await?
            .ok_or("the pinned row must exist")?;
        let lifecycle = (record.lifecycle, record.active_node_id);
        assert_eq!(lifecycle, ("started".to_owned(), Some(node_id)), "{case}");
    }
    Ok(())
}

/// The listing reads whether each drain evacuates, from its deadline by
/// the database clock, and the database clock itself; and it carries the
/// stored report, typed: the unrecorded clocks and the sandboxes it lists
/// evacuated with the stall clock. A report that doesn't read is none.
#[tokio::test(flavor = "current_thread")]
async fn the_listing_reads_the_deadline_by_the_database_clock_and_the_report() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let db_now: i64 = sqlx::query_scalar(sql!("SELECT FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT"))
        .fetch_one(pool)
        .await?;
    for (case, hold_seconds, evacuate) in [("ahead", 600, false), ("passed", 0, true)] {
        let node = worker(pool).await?;
        let generation = start_v2(pool, node, hold_seconds).await?;
        let deadline_at = drain_v2::drain_v2_columns(pool, node)
            .await?
            .and_then(|columns| columns.status)
            .map(|status| status.deadline_at);
        let listed_node = listed(pool, node).await?;
        assert_eq!(listed_node.deadline_at, deadline_at, "{case}");
        assert_eq!(listed_node.evacuate, evacuate, "{case}");
        assert_eq!(
            listed_node.generation,
            Some(u64::try_from(generation)?),
            "{case}"
        );
        assert!(
            (db_now..=db_now + 5).contains(&listed_node.db_now),
            "{case}"
        );
    }
    // A v2 drain whose status has no deadline, a shape no writer in this
    // release stores and the listing reads by design ("a drain without a
    // deadline holds nothing"): it evacuates, though the deadline it started
    // with was still ahead.
    let node = worker(pool).await?;
    let generation = start_v2(pool, node, 600).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_status = drain_status - 'deadline_at' WHERE id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    let listed_node = listed(pool, node).await?;
    assert_eq!(listed_node.deadline_at, None, "none");
    assert!(listed_node.evacuate, "none");
    assert_eq!(
        listed_node.generation,
        Some(u64::try_from(generation)?),
        "none"
    );
    let report = StoredV2Report {
        reported_at: 350,
        evacuated_grew_at: 300,
        evacuated: vec![
            pplx_space_node_registration_store::drain_v2::StoredV2Evacuated {
                sandbox_id: "e".to_owned(),
                artifact_kind:
                    pplx_space_node_registration_store::drain_v2::StoredV2ArtifactKind::Full,
                artifact_id: "x".to_owned(),
            },
        ],
        pending: vec![
            pplx_space_node_registration_store::drain_v2::StoredV2Pending {
                sandbox_id: "p".to_owned(),
                wait: pplx_space_node_registration_store::drain_v2::StoredV2Wait::Moving,
                running: false,
                reason: String::new(),
                since: Some(200),
                pool_member: false,
            },
        ],
        unrecorded: vec![
            pplx_space_node_registration_store::drain_v2::StoredV2Unrecorded {
                sandbox_id: "a".to_owned(),
                reason: "not projected".to_owned(),
                since: 100,
            },
        ],
        ..StoredV2Report::default()
    };
    let (node, generation) = draining(pool).await?;
    if !record_v2_report(pool, node, generation, &report, &[], &[]).await? {
        return Err("the drain must take its own generation's report".into());
    }
    let stored = listed(pool, node).await?.report.ok_or("a report")?;
    assert_eq!(stored.evacuated_grew_at, 300);
    assert_eq!(stored.unrecorded[0].since, 100);
    assert_eq!(stored.evacuated[0].sandbox_id, "e");
    // A report this build doesn't read, as a release that stores another
    // report shape leaves one behind after a rollback.
    let (unreadable, _) = draining(pool).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_status = drain_status || '{\"report\": {\"pending\": 3}}'::JSONB
          WHERE id = $1"
    ))
    .bind(unreadable)
    .execute(pool)
    .await?;
    assert_eq!(listed(pool, unreadable).await?.report, None);
    Ok(())
}

/// A cordon or its lift patches the Node a GET found only while its UID is
/// the one the tick listed, and names that UID in the patch, so the API
/// server refuses the patch once the Node under the name is another one. A
/// Node that is gone is left alone; a listing without a UID names the UID
/// the GET read.
#[test]
fn a_cordon_patch_names_the_listed_nodes_uid() {
    let node = |uid: &str| Node {
        metadata: kube::api::ObjectMeta {
            uid: Some(uid.to_owned()),
            ..kube::api::ObjectMeta::default()
        },
        ..Node::default()
    };
    let patch = |uid: &str, unschedulable: bool| {
        NodePatch::Patch(serde_json::json!({
            "metadata": {"uid": uid},
            "spec": {"unschedulable": unschedulable},
        }))
    };
    for (case, listed, found, unschedulable, expected) in [
        ("gone", Some("uid"), None, true, NodePatch::Gone),
        (
            "cordon",
            Some("uid"),
            Some(node("uid")),
            true,
            patch("uid", true),
        ),
        (
            "lift",
            Some("uid"),
            Some(node("uid")),
            false,
            patch("uid", false),
        ),
        (
            "another node, cordon",
            Some("uid"),
            Some(node("uid-replacement")),
            true,
            NodePatch::AnotherNode,
        ),
        (
            "another node, lift",
            Some("uid"),
            Some(node("uid-replacement")),
            false,
            NodePatch::AnotherNode,
        ),
        (
            "listed without a uid",
            None,
            Some(node("uid-found")),
            true,
            patch("uid-found", true),
        ),
    ] {
        assert_eq!(
            node_patch(listed, found.as_ref(), unschedulable),
            expected,
            "{case}"
        );
    }
}

/// Every effect of the production sink re-reads the row first: a row that
/// moved on since the tick listed it (a registration that replaced the
/// machine, a corrected instance, a new generation, an undrain of a listed
/// drain, a cleared drain) gets no
/// Kubernetes request, no `DrainNode` call and no lift, and nothing is
/// cleared. A row that still reads as listed is looked up.
#[tokio::test(flavor = "current_thread")]
async fn the_sink_makes_no_call_for_a_row_that_moved_on() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (substrate, requests) =
        crate::lifecycle_writer_test_support::kubernetes_substrate_recording_requests(
            pool,
            Vec::new(),
            crate::lifecycle_writer_test_support::CLOSED_PORT,
        )?;
    let sink = V2Sink::new(pool.clone(), Arc::new(substrate));
    let (current, _) = draining(pool).await?;
    let name = identity(pool, current, Some(INSTANCE)).await?;
    // The double holds no Node, so the GET finds it gone: nothing to cordon.
    assert_eq!(
        sink.ensure_cordon(&listed(pool, current).await?).await,
        Ok(())
    );
    assert_eq!(
        std::mem::take(&mut *requests.lock().unwrap()),
        [format!("GET /api/v1/nodes/{name}")]
    );

    for (case, phase, moved_on) in [
        (
            "replaced by a registration",
            Some("draining"),
            MoveOn::Replaced,
        ),
        (
            "instance corrected",
            Some("draining"),
            MoveOn::InstanceCorrected,
        ),
        ("another generation", Some("draining"), MoveOn::Redrained),
        ("drain cleared", Some("draining"), MoveOn::Cleared),
        (
            "listed draining, then undrained",
            Some("draining"),
            MoveOn::Undrained,
        ),
        ("cancel, replaced by a registration", None, MoveOn::Replaced),
    ] {
        let (node_id, _) = if phase.is_some() {
            draining(pool).await?
        } else {
            cancelled(pool).await?
        };
        identity(pool, node_id, Some(INSTANCE)).await?;
        let node = listed(pool, node_id).await?;
        move_on(pool, node_id, moved_on).await?;
        let before = columns(pool, node_id).await?;
        assert_eq!(
            sink.ensure_cordon(&node).await,
            Err(CordonFailure::Moved),
            "{case}"
        );
        let call = sink
            .drain_node(&node, crate::node_drain::v2::drain_request(5, true))
            .await;
        assert!(
            call.as_ref().is_err_and(DrainCallError::is_moved),
            "{case}: {call:?}"
        );
        if phase.is_none() {
            assert_eq!(sink.finish_cancel(&node).await, Ok(false), "{case}");
        }
        assert!(requests.lock().unwrap().is_empty(), "{case}");
        assert_eq!(columns(pool, node_id).await?, before, "{case}");
    }
    Ok(())
}

/// A patch the API server refuses because the UID it names isn't the Node's
/// is another Node under the name, as the Kubernetes API server answers it:
/// a 422 with a cause on `metadata.uid`. Any other refusal, a conflict or a
/// 404 included, is not another Node.
#[test]
fn a_patch_refused_for_its_uid_is_another_node() {
    // The API server's `Status` bodies, as it answers a refused patch.
    let invalid_on = |field: &str| {
        serde_json::json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure",
            "message": "Node \"worker\" is invalid", "reason": "Invalid", "code": 422,
            "details": {"name": "worker", "kind": "Node", "causes": [{
                "reason": "FieldValueInvalid", "message": "field is immutable", "field": field,
            }]},
        })
    };
    let refused = |reason: &str, code: u16| {
        serde_json::json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure",
            "message": "refused", "reason": reason, "code": code,
        })
    };
    for (case, body, another) in [
        ("immutable uid", invalid_on("metadata.uid"), true),
        ("conflict", refused("Conflict", 409), false),
        ("another field", invalid_on("spec.taints"), false),
        ("invalid without causes", refused("Invalid", 422), false),
        ("not found", refused("NotFound", 404), false),
        ("unavailable", refused("ServiceUnavailable", 503), false),
    ] {
        let status: kube::core::Status = serde_json::from_value(body).expect("a Status");
        assert_eq!(
            refused_for_another_uid(&kube::Error::Api(status.boxed())),
            another,
            "{case}"
        );
    }
}

/// Between the fence and the termination, ordinary snapshot retention keeps
/// the source the evacuation verdict accepted: once a suspended sandbox's
/// reported artifact is recorded (a user wake would restore exactly it), its
/// snapshot is the row's current artifact, so retention's discovery never
/// offers it, even once a newer ready full snapshot of the sandbox puts it
/// past the keep-count floor, while an older, superseded snapshot of the
/// same sandbox stays prunable. This is retention's own guard, not a promise
/// that nothing else deletes the snapshot's storage.
#[tokio::test(flavor = "current_thread")]
async fn retention_keeps_the_source_the_verdict_accepted() -> TestResult {
    use pplx_space_sbx_mgr_client::proto::ArtifactKind as Kind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node, _) = draining(pool).await?;
    let id = suspended(pool, node).await?;
    let older = catalog(pool, id, Uuid::now_v7(), "full", "ready").await?;
    let reported = Uuid::now_v7();
    let reported_snapshot = catalog(pool, id, reported, "full", "ready").await?;
    pin_full(pool, id, reported).await?;
    assert_eq!(
        record_v2_evacuations(pool, node, &[evacuated(id, Kind::Full, reported)]).await?,
        [EvacuationRecord::Recorded]
    );
    // A newer ready full snapshot, the mark kept on the reported one: the
    // keep-count floor alone no longer keeps the reported snapshot.
    let newer = catalog(pool, id, Uuid::now_v7(), "full", "ready").await?;
    let mut ids = vec![
        SnapshotId::from_uuid(older),
        SnapshotId::from_uuid(reported_snapshot),
        SnapshotId::from_uuid(newer),
    ];
    ids.sort();
    let candidates: Vec<Uuid> =
        pplx_space_snapshot_store::retention::candidates(pool, &ids, 1, 10, None)
            .await?
            .into_iter()
            .map(|candidate| candidate.snapshot_id.as_uuid())
            .collect();
    assert_eq!(candidates, [older]);
    Ok(())
}

/// The pin repair's pass on a synthetic mixed shape of 200,000 `suspended`
/// rows naming the node: 167,400 by `target_node_id` alone, 23,400 by
/// `active_node_id` alone and 8,000 by both, each with a marked ready full
/// capture at a parseable location and a stale active execution on the
/// node's name, random ids; below every other id, 600 held rows (no
/// capture) by `target_node_id` alone, then 600 by `active_node_id` alone;
/// 16,000 started rows the node runs, sharing its active pointer's bucket;
/// 200,000 started rows on another node, interleaved by id. The production
/// batch transaction ([`repair_v2_pins`]) paced as the loop paces a step
/// ([`crate::node_drain::v2`]'s 3 s budget), each batch timed; then the
/// fence on what the pass held. A target batch's time bounds how long it
/// holds the node's row lock, which it takes first and keeps to its commit;
/// an active-only batch reads its candidates before the lock, so its time
/// is an upper bound.
/// Ignored, and an explicit local opt-in: set
/// `SPACE_RUN_PIN_REPAIR_MEASUREMENT` to measure. Synthetic inputs only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "a measurement on a 416,000-row synthetic shape"]
async fn the_repair_pass_on_the_synthetic_pin_shape() -> TestResult {
    const TARGET_ONLY: i64 = 167_400;
    const ACTIVE_ONLY: i64 = 23_400;
    const BOTH: i64 = 8_000;
    const TARGET_HELD: i64 = 600;
    const ACTIVE_HELD: i64 = 600;
    const RUNNING: i64 = 16_000;
    const BACKGROUND: i64 = 200_000;
    const BUDGET: Duration = Duration::from_secs(3);
    // CI runs ignored tests too; the large fixture is an explicit local opt-in.
    if std::env::var_os("SPACE_RUN_PIN_REPAIR_MEASUREMENT").is_none() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    let name = identity(pool, node_id, Some(INSTANCE)).await?;
    let other = worker(pool).await?;
    let other_name = identity(pool, other, Some("i-0000000000000b0b0")).await?;
    let org = Uuid::parse_str(ORG)?;
    let seeded = std::time::Instant::now();
    for (count, active, target) in [
        (TARGET_ONLY, false, true),
        (ACTIVE_ONLY, true, false),
        (BOTH, true, true),
    ] {
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                 target_node_id, network_policy_generation, placement_changed_at,
                 current_local_artifact_id, current_local_artifact_kind,
                 current_local_artifact_origin)
             SELECT id, $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced',
                    CASE WHEN $5 THEN $3::UUID END, CASE WHEN $6 THEN $3::UUID END, 1,
                    NOW() - INTERVAL '1 hour', id, 'full', 'suspend'
               FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $4)) pins"
        ))
        .bind(SEED_USER_ID)
        .bind(org)
        .bind(node_id)
        .bind(count)
        .bind(active)
        .bind(target)
        .execute(pool)
        .await?;
    }
    for (count, arm, active, target) in
        [(TARGET_HELD, 1, false, true), (ACTIVE_HELD, 2, true, false)]
    {
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                 target_node_id, network_policy_generation, placement_changed_at)
             SELECT ('00000000-0000-7000-800' || $5::INT || '-' || lpad(to_hex(n), 12, '0'))::UUID,
                    $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced',
                    CASE WHEN $6 THEN $3::UUID END, CASE WHEN $7 THEN $3::UUID END, 1,
                    NOW() - INTERVAL '1 hour'
               FROM generate_series(1, $4) n"
        ))
        .bind(SEED_USER_ID)
        .bind(org)
        .bind(node_id)
        .bind(count)
        .bind(arm)
        .bind(active)
        .bind(target)
        .execute(pool)
        .await?;
    }
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         SELECT gen_random_uuid(), id, 'full', 'ready', NOW() - INTERVAL '1 minute', id,
                'full', 'suspend', org_id
           FROM sandboxes
          WHERE (target_node_id = $1 OR active_node_id = $1)
            AND current_local_artifact_id IS NOT NULL"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         SELECT gen_random_uuid(), sn.id,
                's3://test-bucket/pin-shape/' || sn.sandbox_id || '?region=us-east-1', sn.org_id
           FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE s.target_node_id = $1 OR s.active_node_id = $1"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $2, 'suspended',
                TRUE
           FROM sandboxes WHERE target_node_id = $1 OR active_node_id = $1"
    ))
    .bind(node_id)
    .bind(&name)
    .execute(pool)
    .await?;
    for (count, on, on_name) in [(RUNNING, node_id, &name), (BACKGROUND, other, &other_name)] {
        sqlx::query(sql!(
            "WITH started AS (
                 INSERT INTO sandboxes
                    (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                     target_node_id, network_policy_generation, placement_changed_at)
                 SELECT gen_random_uuid(), $1::UUID, $2::UUID, 'k8s', 'started', 'on_node', $3,
                        $3, 1, NOW() - INTERVAL '1 hour'
                   FROM generate_series(1, $4)
                 RETURNING id
             )
             INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
             SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $5,
                    'running', TRUE
               FROM started"
        ))
        .bind(SEED_USER_ID)
        .bind(org)
        .bind(on)
        .bind(count)
        .bind(on_name)
        .execute(pool)
        .await?;
    }
    for table in [
        "sandboxes",
        "snapshots",
        "snapshot_storage_locations",
        "sandbox_k8s_executions",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("ANALYZE {table}")))
            .execute(pool)
            .await?;
    }
    println!("seeded in {:?}", seeded.elapsed());
    let shape: Vec<(String, i64)> = sqlx::query_as(sql!(
        "SELECT label, count(*) FROM (
             SELECT CASE
                      WHEN lifecycle <> 'suspended' AND active_node_id = $1 THEN 'running on node'
                      WHEN lifecycle <> 'suspended' THEN 'started elsewhere'
                      WHEN target_node_id = $1 AND active_node_id = $1 THEN 'both'
                      WHEN target_node_id = $1 THEN 'target only'
                      WHEN active_node_id = $1 THEN 'active only'
                      ELSE 'naming no node'
                    END
                    || CASE WHEN lifecycle = 'suspended' AND current_local_artifact_id IS NULL
                            THEN ', held' ELSE '' END AS label
               FROM sandboxes
         ) shape GROUP BY label ORDER BY label"
    ))
    .bind(node_id)
    .fetch_all(pool)
    .await?;
    for (label, rows) in &shape {
        println!("shape: {label}: {rows}");
    }

    let node = listed(pool, node_id).await?;
    let reported_at = finished().reported_at;
    let listed_captures = HashMap::new();
    // The node's lock and the drain's re-check alone, uncontended, as each
    // batch takes them first.
    let mut lock_times = Vec::new();
    for _ in 0..20 {
        let started = std::time::Instant::now();
        let mut tx = pool.begin().await?;
        tx.set_local_lock_timeout(REPAIR_LOCK_TIMEOUT).await?;
        let locked = lock_v2_node(&mut tx, node_id).await?.ok_or("locked")?;
        assert!(locked_as_listed(
            &locked,
            &node,
            "terminating",
            generation,
            reported_at
        ));
        tx.commit().await?;
        lock_times.push(started.elapsed());
    }

    let mut target_times = Vec::new();
    let mut active_times = Vec::new();
    let mut steps = Vec::new();
    let mut released = Vec::new();
    let mut held = Vec::new();
    let mut after_target = None;
    let mut after_active = None;
    let mut active_phase = false;
    let pass = std::time::Instant::now();
    'pass: loop {
        let step = std::time::Instant::now();
        let deadline = step + BUDGET;
        let (mut target_batches, mut active_batches) = (0, 0);
        let mut ended = false;
        loop {
            let work = if active_phase {
                RepairWork::Active {
                    after: after_active,
                }
            } else {
                RepairWork::Target {
                    after: after_target,
                }
            };
            let started = std::time::Instant::now();
            let PinRepair::Batch(batch) =
                repair_v2_pins(pool, &node, generation, reported_at, &listed_captures, work)
                    .await?
            else {
                return Err("a batch".into());
            };
            let took = started.elapsed();
            released.extend(batch.released);
            held.extend(batch.held);
            if active_phase {
                active_times.push(took);
                active_batches += 1;
                if batch.end {
                    ended = true;
                    break;
                }
                after_active = batch.last;
            } else {
                target_times.push(took);
                target_batches += 1;
                if batch.end {
                    active_phase = true;
                } else {
                    after_target = batch.last;
                }
            }
            if std::time::Instant::now() >= deadline {
                break;
            }
        }
        steps.push((target_batches, active_batches, step.elapsed()));
        if ended {
            break 'pass;
        }
    }
    let total = pass.elapsed();

    let stats = |label: &str, times: &[Duration]| {
        let mut sorted = times.to_vec();
        sorted.sort();
        let at = |percent: usize| {
            sorted
                .get((sorted.len() * percent / 100).min(sorted.len().saturating_sub(1)))
                .copied()
                .unwrap_or_default()
        };
        println!(
            "=== {label}: {} calls, p50 {:?} p95 {:?} max {:?}, first {:?}, last {:?}, sum {:?}",
            times.len(),
            at(50),
            at(95),
            sorted.last().copied().unwrap_or_default(),
            times.first().copied().unwrap_or_default(),
            times.last().copied().unwrap_or_default(),
            times.iter().sum::<Duration>(),
        );
    };
    stats("node lock + re-check (uncontended, alone)", &lock_times);
    stats("target batches (node lock held)", &target_times);
    stats(
        "active-only batches (read, then node lock held)",
        &active_times,
    );
    for (n, chunk) in target_times.chunks(100).enumerate() {
        let sum: Duration = chunk.iter().sum();
        println!(
            "target batches {}..{}: mean {:?}",
            n * 100,
            n * 100 + chunk.len(),
            sum / u32::try_from(chunk.len())?
        );
    }
    for (n, chunk) in active_times.chunks(16).enumerate() {
        let sum: Duration = chunk.iter().sum();
        println!(
            "active-only batches {}..{}: mean {:?}",
            n * 16,
            n * 16 + chunk.len(),
            sum / u32::try_from(chunk.len())?
        );
    }
    for (n, (target, active, wall)) in steps.iter().enumerate() {
        println!("step {n}: {target} target batches, {active} active-only batches, {wall:?}");
    }
    let held_target = held
        .iter()
        .filter(|(id, _)| id.to_string().starts_with("00000000-0000-7000-8001-"))
        .count();
    let held_active = held
        .iter()
        .filter(|(id, _)| id.to_string().starts_with("00000000-0000-7000-8002-"))
        .count();
    println!(
        "=== pass: {} steps, {} target + {} active-only batches, {} released, {} held \
         ({held_target} target prefix, {held_active} active-only prefix), total {total:?}",
        steps.len(),
        target_times.len(),
        active_times.len(),
        released.len(),
        held.len(),
    );
    println!("first held: {:?}", held.first());
    let sample: Vec<_> = held.iter().take(3).cloned().collect();
    let started = std::time::Instant::now();
    let fence = fence_v2_node(pool, &node, generation, reported_at, &sample).await?;
    let text = match &fence {
        Fence::Held(text) => text.chars().take(600).collect::<String>(),
        other => format!("{other:?}"),
    };
    println!("=== fence {:?}: {text}", started.elapsed());
    let left: i64 = sqlx::query_scalar(sql!(
        "SELECT count(*) FROM sandboxes
          WHERE lifecycle = 'suspended' AND (target_node_id = $1 OR active_node_id = $1)"
    ))
    .bind(node_id)
    .fetch_one(pool)
    .await?;
    println!("suspended rows still naming the node: {left}");
    assert!(matches!(fence, Fence::Held(_)));
    assert_eq!(
        released.len(),
        usize::try_from(TARGET_ONLY + ACTIVE_ONLY + BOTH)?
    );
    assert_eq!(held_target, usize::try_from(TARGET_HELD)?);
    assert_eq!(held_active, usize::try_from(ACTIVE_HELD)?);
    assert_eq!(held.len(), held_target + held_active);
    assert_eq!(left, TARGET_HELD + ACTIVE_HELD);
    Ok(())
}

/// Seed `count` holds on `node` (Kubernetes name `node_name`) with ids below
/// every generated one (`prefix` keeps each case's apart): `suspended`,
/// pinned to the node by `target_node_id`, no observed-state row, an active
/// execution in `execution_state` on the node's name last updated a day ago
/// (no pod tracks it), and `snapshot`: none, or a full snapshot in that state
/// with a live location. Returns their ids, by id.
async fn stale_no_copy_holds(
    pool: &PgPool,
    node: NodeId,
    node_name: &str,
    prefix: u16,
    count: i64,
    execution_state: &str,
    snapshot: Option<&str>,
) -> TestResult<Vec<SandboxId>> {
    let ids: Vec<SandboxId> = sqlx::query_scalar(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, target_node_id,
             network_policy_generation, placement_changed_at)
         SELECT ('00000000-0000-7000-8' || lpad(to_hex($5::INT), 3, '0') || '-'
                 || lpad(to_hex(n), 12, '0'))::UUID,
                $1::UUID, $2::UUID, 'k8s', 'suspended', 'unplaced', $3, 1,
                NOW() - INTERVAL '1 hour'
           FROM generate_series(1, $4) n
         RETURNING id"
    ))
    .bind(SEED_USER_ID)
    .bind(Uuid::parse_str(ORG)?)
    .bind(node)
    .bind(count)
    .bind(i32::from(prefix))
    .fetch_all(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active,
             updated_at)
         SELECT id, 1, 'space-sbx-' || replace(id::TEXT, '-', ''), 'sandboxes', $2, $3, TRUE,
                NOW() - INTERVAL '1 day'
           FROM UNNEST($1::UUID[]) AS hold(id)"
    ))
    .bind(&ids)
    .bind(node_name)
    .bind(execution_state)
    .execute(pool)
    .await?;
    if let Some(state) = snapshot {
        sqlx::query(sql!(
            "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                    artifact_kind, artifact_origin, org_id)
             SELECT gen_random_uuid(), id, 'full', $2, NOW() - INTERVAL '1 minute',
                    gen_random_uuid(), 'full', 'suspend', $3::UUID
               FROM UNNEST($1::UUID[]) AS hold(id)"
        ))
        .bind(&ids)
        .bind(state)
        .bind(Uuid::parse_str(ORG)?)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO snapshot_storage_locations
                (id, snapshot_id, storage_connection_string, org_id)
             SELECT gen_random_uuid(), sn.id,
                    's3://test-bucket/stale-hold/' || sn.sandbox_id || '?region=us-east-1',
                    sn.org_id
               FROM snapshots sn WHERE sn.sandbox_id = ANY($1)"
        ))
        .bind(&ids)
        .execute(pool)
        .await?;
    }
    let mut ids = ids;
    ids.sort();
    Ok(ids)
}

/// A digest of every row, execution and snapshot of `ids`: what a repair
/// that holds them must leave byte for byte.
async fn holds_fingerprint(
    pool: impl sqlx::Executor<'_, Database = sqlx::Postgres>,
    ids: &[SandboxId],
) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT md5(string_agg(row_text, '|' ORDER BY row_text)) FROM (
             SELECT s::TEXT AS row_text FROM sandboxes s WHERE s.id = ANY($1)
             UNION ALL
             SELECT e::TEXT FROM sandbox_k8s_executions e WHERE e.sandbox_id = ANY($1)
             UNION ALL
             SELECT sn::TEXT FROM snapshots sn WHERE sn.sandbox_id = ANY($1)
         ) rows"
    ))
    .bind(ids)
    .fetch_one(pool)
    .await?)
}

/// The target keyset's first batch.
const TARGET_START: RepairWork = RepairWork::Target { after: None };

async fn fence_v2_node(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    reported_at: i64,
    held: &[(SandboxId, String)],
) -> Result<Fence, sqlx::Error> {
    fence_with_disposals(pool, node, generation, reported_at, held, None).await
}

/// One whole repair pass of `node`, both phases, as the loop runs them:
/// every target batch until the keyset's last, then every active-only batch
/// until the phase's last, each after the last candidate of the one before.
/// `listed`: the captures the node listed. Returns what it released and what
/// it held, each in batch order, and how many batches the target phase took.
async fn repair_pass_listing(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
    listed: &HashMap<SandboxId, Uuid>,
) -> TestResult<PassOutcome> {
    let mut outcome = PassOutcome::default();
    for active in [false, true] {
        let mut after = None;
        loop {
            let work = if active {
                RepairWork::Active { after }
            } else {
                RepairWork::Target { after }
            };
            let PinRepair::Batch(batch) =
                repair_v2_pins(pool, node, generation, finished().reported_at, listed, work)
                    .await?
            else {
                return Err(format!("a batch of {work:?}").into());
            };
            outcome.add(active, batch.released, batch.held);
            if batch.end {
                break;
            }
            after = batch.last;
        }
    }
    Ok(outcome)
}

/// What [`repair_pass_listing`] did.
#[derive(Debug, Default)]
struct PassOutcome {
    released: Vec<SandboxId>,
    held: Vec<(SandboxId, String)>,
    /// The target phase's batches.
    target_batches: usize,
}

impl PassOutcome {
    fn add(&mut self, active: bool, released: Vec<SandboxId>, held: Vec<(SandboxId, String)>) {
        if !active {
            self.target_batches += 1;
        }
        self.released.extend(released);
        self.held.extend(held);
    }
}

/// [`repair_pass_listing`] with nothing listed: what it released, what it held
/// and the target phase's batches.
async fn repair_pass(
    pool: &PgPool,
    node: &V2Node,
    generation: i64,
) -> TestResult<(Vec<SandboxId>, Vec<(SandboxId, String)>, usize)> {
    let outcome = repair_pass_listing(pool, node, generation, &HashMap::new()).await?;
    Ok((outcome.released, outcome.held, outcome.target_batches))
}

/// A rollback left a Created row pointing at the worker. Its only route
/// was retired and the worker has since completed that exact disposal.
#[tokio::test(flavor = "current_thread")]
async fn a_completed_rollback_can_release_the_machine_not_the_sandbox() -> TestResult {
    use crate::lifecycle_writer_test_support::{KUBERNETES_NAMESPACE, kubernetes_substrate};
    use pplx_space_sbx_mgr_client::proto::drain_node_response::{RetiredPod, SealedEmpty};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let (worker, generation) = done(pool, Reached::Terminating, &[]).await?;
    let name = identity(pool, worker, Some(INSTANCE)).await?;
    let id = SandboxId::new();
    create(pool, id, false).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'created', target_node_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(worker)
    .execute(pool)
    .await?;
    let pod = format!("sandbox-{id}");
    first_generation(pool, id, &pod, KUBERNETES_NAMESPACE, &name).await?;
    let uid = Uuid::now_v7().to_string();
    let route: Uuid = sqlx::query_scalar(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced',
             pod_uid = $2, terminated_at = NOW() WHERE sandbox_id = $1 RETURNING route_activation_id"
    ))
    .bind(id)
    .bind(&uid)
    .fetch_one(pool)
    .await?;
    let node = listed(pool, worker).await?;
    let empty = SealedEmpty {
        worker_id: worker.to_string(),
        boot_id: Uuid::now_v7().to_string(),
        completed_disposals: vec![RetiredPod {
            sandbox_id: id.to_string(),
            execution_generation: 1,
            pod_uid: uid,
            route_activation_id: route.to_string(),
        }],
    };
    let before = holds_fingerprint(pool, &[id]).await?;
    let (released, held, _) = repair_pass(pool, &node, generation).await?;
    assert!(released.is_empty() && held.is_empty());
    let mut live = Node::default();
    live.metadata.name = Some(name);
    live.metadata.uid = node.k8s_node_uid.clone();
    let spec = live.spec.get_or_insert_default();
    spec.unschedulable = Some(true);
    spec.provider_id = Some(format!("aws:///zone/{INSTANCE}"));
    live.status
        .get_or_insert_default()
        .node_info
        .get_or_insert_default()
        .boot_id = empty.boot_id.clone();
    let bind = |live| CallIdentity::bind(&node, live, "10.0.0.1:1234".into(), "api-uid".into());
    let mut legacy = node.clone();
    legacy.terminate_requested_at = None;
    assert!(CallIdentity::bind(&legacy, &live, "10.0.0.1:1234".into(), "api-uid".into()).is_none());
    legacy.terminate_attempt = None;
    assert!(CallIdentity::bind(&legacy, &live, "10.0.0.1:1234".into(), "api-uid".into()).is_none());
    let reply = DrainNodeResponse {
        generation: node.generation.ok_or("generation")?,
        result: Some(Reply::Drain(Default::default())),
        retired_pods: empty.completed_disposals.clone(),
        sealed_empty: Some(empty),
    };
    let fresh = || bind(&live).ok_or("live worker");
    let mut hint_only = reply.clone();
    hint_only.sealed_empty = None;
    assert!(fresh()?.completed(&hint_only).is_none());
    let mut pruned = reply.clone();
    pruned
        .sealed_empty
        .as_mut()
        .ok_or("empty")?
        .completed_disposals
        .clear();
    assert!(fresh()?.completed(&pruned).is_none());
    let mut duplicate = reply.clone();
    let proofs = &mut duplicate
        .sealed_empty
        .as_mut()
        .ok_or("empty")?
        .completed_disposals;
    proofs.push(proofs[0].clone());
    assert!(fresh()?.completed(&duplicate).is_none());
    let mut wrong = reply.clone();
    wrong.sealed_empty.as_mut().ok_or("empty")?.worker_id = NodeId::new().to_string();
    assert!(fresh()?.completed(&wrong).is_none());
    wrong = reply.clone();
    wrong.generation += 1;
    assert!(fresh()?.completed(&wrong).is_none());
    let mut blocked = reply.clone();
    blocked.result = Some(Reply::Drain(
        pplx_space_sbx_mgr_client::proto::DrainReport {
            blocked: vec![Default::default()],
            ..Default::default()
        },
    ));
    assert!(fresh()?.completed(&blocked).is_none());
    let mut changed = live.clone();
    changed.metadata.uid = Some("replacement".to_owned());
    assert!(bind(&changed).is_none());
    let mut changed = live.clone();
    changed.spec.as_mut().ok_or("spec")?.provider_id = None;
    assert!(bind(&changed).is_none());
    let mut reboot = live.clone();
    reboot
        .status
        .as_mut()
        .ok_or("status")?
        .node_info
        .as_mut()
        .ok_or("info")?
        .boot_id = Uuid::now_v7().to_string();
    assert!(bind(&reboot).ok_or("reboot")?.completed(&reply).is_none());
    let pass = fresh()?.completed(&reply).ok_or("completed")?;
    let sink = V2Sink::new(pool.clone(), Arc::new(kubernetes_substrate(pool)?));
    let target = sink
        .disposed_target(worker, id, pass.completed.get(&id))
        .await
        .ok_or("retired target")?;
    let mut checked = CheckedDisposals {
        identity: pass.identity,
        targets: vec![target],
    };
    assert!(matches!(
        fence_v2_node(pool, &node, generation, finished().reported_at, &held).await?,
        Fence::Held(_)
    ));
    let check = async |checked: &CheckedDisposals| {
        fence_with_disposals(
            pool,
            &node,
            generation,
            finished().reported_at,
            &held,
            Some(checked),
        )
        .await
    };
    checked.identity.attempt += 1;
    assert!(matches!(check(&checked).await?, Fence::Held(_)));
    checked.identity.attempt -= 1;
    checked.targets[0].route = Uuid::now_v7();
    assert!(matches!(check(&checked).await?, Fence::Held(_)));
    checked.targets[0].route = route;
    // The old call cannot cover even one additional target, or a claim
    // that has not yet bound an execution and appears in no reference arm.
    let late = SandboxId::new();
    create(pool, late, false).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
    ))
    .bind(late)
    .bind(worker)
    .execute(pool)
    .await?;
    assert!(matches!(check(&checked).await?, Fence::Held(_)));
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = NULL WHERE id = $1"
    ))
    .bind(late)
    .execute(pool)
    .await?;
    let reserved = SandboxId::new();
    pplx_space_db_test_fixtures::insert_pool_slot_receipt(pool, reserved, "claimed").await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots SET k8s_node_name = $2 WHERE reserved_sandbox_id = $1"
    ))
    .bind(reserved)
    .bind(&checked.identity.name)
    .execute(pool)
    .await?;
    assert!(matches!(check(&checked).await?, Fence::Held(_)));
    sqlx::query(sql!(
        "DELETE FROM kubernetes_pool_slots WHERE reserved_sandbox_id = $1"
    ))
    .bind(reserved)
    .execute(pool)
    .await?;
    let operation = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
         VALUES ($1, $2, 'wake_sandbox', 'sandbox', $3, 'queued')"
    ))
    .bind(operation)
    .bind(org()?)
    .bind(format!("sbx_{id}"))
    .execute(pool)
    .await?;
    assert!(matches!(check(&checked).await?, Fence::Held(_)));
    sqlx::query(sql!(
        "UPDATE public_operations SET state = 'canceled' WHERE operation_id = $1"
    ))
    .bind(operation)
    .execute(pool)
    .await?;
    // A writer can commit a new generation while the fence is waiting
    // for the sandbox lock. Force a transaction-wide session default so
    // relying on the server's usual READ COMMITTED fails this control.
    let waiter = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    sqlx::query(sql!(
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    ))
    .execute(&waiter)
    .await?;
    let mut owner = pool.begin().await?;
    assert_eq!(
        sandbox_store::row_locks::lock_id(&mut *owner, id).await?,
        Some(id)
    );
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         VALUES ($1, 2, $2, $3, $4, 'creating', TRUE)"
    ))
    .bind(id)
    .bind(format!("{pod}-g2"))
    .bind(KUBERNETES_NAMESPACE)
    .bind(&checked.identity.name)
    .execute(&mut *owner)
    .await?;
    let claimed = holds_fingerprint(&mut *owner, &[id]).await?;
    let (outcome, committed) = tokio::join!(
        fence_with_disposals(
            &waiter,
            &node,
            generation,
            finished().reported_at,
            &held,
            Some(&checked)
        ),
        async {
            assert!(super::super::termination_gate_tests::wait_until_blocked(&mut owner).await?);
            owner.commit().await?;
            TestResult::Ok(())
        }
    );
    committed?;
    assert!(matches!(outcome?, Fence::Held(_)));
    assert!(listed(pool, worker).await?.fence.is_none());
    assert_eq!(holds_fingerprint(pool, &[id]).await?, claimed);
    sqlx::query(sql!(
        "DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 2"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let fence = check(&checked).await?;
    assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()));
    assert_eq!(holds_fingerprint(pool, &[id]).await?, before);
    assert_eq!(homes(pool, id).await?, (None, Some(worker)));
    Ok(())
}

/// More than a batch of the lowest-id rows naming the node are stale holds:
/// suspended, pinned by `target_node_id`, no observed state, an active
/// execution on the node's name in `running` or `created` last updated a day
/// ago with no pod, and no usable ready full remote copy (no snapshot at
/// all, or a full snapshot still `creating` or `failed`). The pass holds
/// every one of them, each row, execution and snapshot byte for byte, for
/// the lack of a ready remote copy, the first reason the proof finds (age
/// alone doesn't make the stale execution a restore in flight), and reaches
/// the releasable tail above them. With no work left the fence is held, and
/// the node shows a named hold, not a progress line: the reference check
/// names the pins and, separately, their active executions, and the repair's
/// reason. A hold whose execution was updated just now is a restore in
/// flight instead, the reason the proof finds before any snapshot's.
#[tokio::test(flavor = "current_thread")]
async fn stale_holds_below_a_releasable_tail_stay_pinned_and_named() -> TestResult {
    const HOLDS: i64 = 260;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let mut prefix = 0;
    for execution_state in ["running", "created"] {
        for snapshot in [None, Some("creating"), Some("failed")] {
            prefix += 1;
            let case = format!("{execution_state} execution, snapshot {snapshot:?}");
            let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
            let name = identity(pool, node_id, Some(INSTANCE)).await?;
            let holds = stale_no_copy_holds(
                pool,
                node_id,
                &name,
                prefix,
                HOLDS,
                execution_state,
                snapshot,
            )
            .await?;
            let tail = durable_pins(pool, node_id, 3).await?;
            assert!(holds.last() < tail.first(), "{case}: the holds come first");
            let in_flight = suspended(pool, node_id).await?;
            durable(pool, in_flight).await?;
            first_generation(
                pool,
                in_flight,
                &format!("space-sbx-in-flight-{prefix}"),
                "sandboxes",
                &name,
            )
            .await?;
            let before = holds_fingerprint(pool, &holds).await?;

            let node = listed(pool, node_id).await?;
            let (released, held, target_batches) = repair_pass(pool, &node, generation).await?;
            assert!(
                target_batches >= 2,
                "{case}: {target_batches} target batches"
            );
            assert_eq!(released, tail, "{case}: the tail is released");
            let reasons: HashMap<SandboxId, String> = held.iter().cloned().collect();
            for id in &holds {
                let why = reasons
                    .get(id)
                    .ok_or_else(|| format!("{case}: {id} held"))?;
                assert!(
                    why.contains("the placement-fresh selection loads no ready full snapshot"),
                    "{case}: {id}: {why}"
                );
            }
            let why = reasons.get(&in_flight).ok_or("the in-flight row held")?;
            assert!(
                why.contains("a restore of it may be in flight"),
                "{case}: {why}"
            );
            assert_eq!(reasons.len(), holds.len() + 1, "{case}");
            assert_eq!(
                holds_fingerprint(pool, &holds).await?,
                before,
                "{case}: each hold's row, execution and snapshot are as they were"
            );

            let sample: Vec<_> = held.iter().take(3).cloned().collect();
            let fence =
                fence_v2_node(pool, &node, generation, finished().reported_at, &sample).await?;
            let Fence::Held(text) = fence else {
                panic!("{case}: {fence:?}");
            };
            let lowest = holds.first().ok_or("a hold")?;
            let reason = format!(
                "terminate held: {lowest}: the placement-fresh selection loads no ready full \
                 snapshot with a live location; "
            );
            assert!(
                text.starts_with(&reason),
                "{case}: the reason leads: {text}"
            );
            let references = text
                .find("; references: ")
                .ok_or_else(|| format!("{case}: references follow: {text}"))?;
            for named in [
                format!("target_node_id held by {lowest}"),
                format!("active execution held by {lowest}"),
            ] {
                let at = text
                    .find(&named)
                    .ok_or_else(|| format!("{case}: {named}: {text}"))?;
                assert!(at > references, "{case}: {named} after the reason: {text}");
            }
            let last_error = columns(pool, node_id).await?.3;
            assert_eq!(last_error.as_deref(), Some(text.as_str()), "{case}");
            assert!(!text.contains("pin repair in progress"), "{case}");
        }
    }
    Ok(())
}

/// Rows of another worker B don't enter A's repair or verdict, nor does B's
/// heartbeat or status. A row whose pin and active execution both name B is
/// no candidate of A's and isn't among what names A, so A's pass releases
/// its own tail and leaves the row as it was. A row whose pin moved to B
/// while its active execution still names A is no candidate of A's either:
/// A's pass leaves its placement on B as it is, and the reference check,
/// unchanged, still names and holds A for its active execution.
#[tokio::test(flavor = "current_thread")]
async fn another_workers_rows_neither_repair_nor_unblock_a_drain() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in ["pin and execution on B", "pin on B, execution on A"] {
        let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
        let name = identity(pool, node_id, Some(INSTANCE)).await?;
        let other = worker(pool).await?;
        let other_name = identity(pool, other, Some("i-0000000000000b0b0")).await?;
        let status_rows: i64 = sqlx::query_scalar(sql!(
            "SELECT count(*) FROM node_status_snapshots WHERE node_id = $1"
        ))
        .bind(other)
        .fetch_one(pool)
        .await?;
        assert_eq!(
            status_rows, 0,
            "{case}: B has no status record, live or stale"
        );
        let foreign = suspended(pool, other).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET active_node_id = NULL, target_node_id = $2 WHERE id = $1"
        ))
        .bind(foreign)
        .bind(other)
        .execute(pool)
        .await?;
        let execution_on = if case == "pin and execution on B" {
            &other_name
        } else {
            &name
        };
        first_generation(
            pool,
            foreign,
            &format!("space-sbx-foreign-{}", foreign.as_uuid().simple()),
            "sandboxes",
            execution_on,
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = NOW() - INTERVAL '1 day'
              WHERE sandbox_id = $1"
        ))
        .bind(foreign)
        .execute(pool)
        .await?;
        let tail = suspended(pool, node_id).await?;
        durable(pool, tail).await?;
        let before = holds_fingerprint(pool, &[foreign]).await?;

        let node = listed(pool, node_id).await?;
        let (released, held, _) = repair_pass(pool, &node, generation).await?;
        assert_eq!(released, [tail], "{case}");
        assert!(held.is_empty(), "{case}: {held:?}");
        assert_eq!(holds_fingerprint(pool, &[foreign]).await?, before, "{case}");
        assert_eq!(homes(pool, foreign).await?, (None, Some(other)), "{case}");
        let fence = fence_v2_node(pool, &node, generation, finished().reported_at, &[]).await?;
        match case {
            "pin and execution on B" => {
                assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
            }
            _ => {
                let Fence::Held(text) = fence else {
                    panic!("{case}: {fence:?}");
                };
                assert!(
                    text.contains(&format!("active execution held by {foreign}")),
                    "{case}: {text}"
                );
                assert!(!text.contains("target_node_id"), "{case}: {text}");
            }
        }
    }
    Ok(())
}

/// The row's `(lifecycle, placement, current_local_artifact_id,
/// current_local_artifact_kind, current_local_artifact_origin)`.
async fn lifecycle_and_marker(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<(String, String, Option<Uuid>, Option<String>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, placement, current_local_artifact_id, current_local_artifact_kind,
                current_local_artifact_origin
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Every execution of `id`, by id: `(id, generation, pod_name,
/// k8s_node_name, state, active, terminated)`.
async fn executions_of(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<Vec<(Uuid, i64, String, Option<String>, String, bool, bool)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, generation::BIGINT, pod_name, k8s_node_name, state, active,
                terminated_at IS NOT NULL
           FROM sandbox_k8s_executions WHERE sandbox_id = $1 ORDER BY id"
    ))
    .bind(id)
    .fetch_all(pool)
    .await?)
}

/// The mandatory positive case, on each arm of the pass. Seeded, per case:
/// a `terminating` drain whose stored clean report lists no evacuation (so
/// the row is absent from it); a `suspended` row ([`suspended`]: both
/// pointers name the drained node), its `target_node_id` cleared for the
/// active-only case; one ready full capture in the catalog
/// ([`catalog`]) marked as the row's current artifact ([`pin_full`]),
/// placement an hour before it; an active `running` execution of the row on
/// the node's Kubernetes name ([`first_generation`]) last updated a day ago,
/// which no pod tracks. Beside it, untouched: a row of another worker with
/// its own capture and stale execution there. Exercised: the production
/// batch transaction ([`repair_v2_pins`]: lock timeout, node lock, drain
/// re-check, candidates, row locks, proof, release, retire), in the target
/// phase or the active-only one, whichever owns the row. Before any fence:
/// both pointers are clear, the row is still `suspended` with its marker,
/// placed nowhere; its execution on the node's name is the same row,
/// generation, pod and node name, now inactive, `forgotten` and terminated;
/// nothing is counted; the other worker's row and execution are byte for
/// byte as they were. Then the fence goes through.
#[tokio::test(flavor = "current_thread")]
async fn an_unlisted_both_or_active_pointer_row_with_a_stale_execution_is_released() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in ["both pointers", "active pointer only"] {
        let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
        let name = identity(pool, node_id, Some(INSTANCE)).await?;
        let other = worker(pool).await?;
        let other_name = identity(pool, other, Some("i-0000000000000b0b0")).await?;

        let row = suspended(pool, node_id).await?;
        if case == "active pointer only" {
            sqlx::query(sql!(
                "UPDATE sandboxes SET target_node_id = NULL WHERE id = $1"
            ))
            .bind(row)
            .execute(pool)
            .await?;
        }
        let artifact = Uuid::now_v7();
        catalog(pool, row, artifact, "full", "ready").await?;
        pin_full(pool, row, artifact).await?;
        let pod = format!("space-sbx-stale-{}", row.as_uuid().simple());
        first_generation(pool, row, &pod, "sandboxes", &name).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(row)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = NOW() - INTERVAL '1 day'
              WHERE sandbox_id = $1"
        ))
        .bind(row)
        .execute(pool)
        .await?;
        let expected_homes = match case {
            "both pointers" => (Some(node_id), Some(node_id)),
            _ => (Some(node_id), None),
        };
        assert_eq!(homes(pool, row).await?, expected_homes, "{case}: seeded");
        let [(execution, 1, seeded_pod, Some(seeded_on), state, true, false)] =
            &executions_of(pool, row).await?[..]
        else {
            panic!("{case}: one active execution seeded");
        };
        assert_eq!(
            (seeded_pod, seeded_on, state.as_str()),
            (&pod, &name, "running"),
            "{case}: seeded"
        );

        let unrelated = suspended(pool, other).await?;
        durable(pool, unrelated).await?;
        first_generation(
            pool,
            unrelated,
            &format!("space-sbx-other-{}", unrelated.as_uuid().simple()),
            "sandboxes",
            &other_name,
        )
        .await?;
        let unrelated_before = holds_fingerprint(pool, &[unrelated]).await?;

        let node = listed(pool, node_id).await?;
        let reported_at = finished().reported_at;
        assert!(
            node.report.as_ref().is_some_and(|report| report
                .evacuated
                .iter()
                .all(|entry| entry.sandbox_id != row.to_string())),
            "{case}: the stored report doesn't list the row"
        );
        let listed_captures = HashMap::new();
        let PinRepair::Batch(target) = repair_v2_pins(
            pool,
            &node,
            generation,
            reported_at,
            &listed_captures,
            TARGET_START,
        )
        .await?
        else {
            panic!("{case}: a target batch");
        };
        assert!(target.end, "{case}");
        assert!(target.held.is_empty(), "{case}: {:?}", target.held);
        let PinRepair::Batch(active) = repair_v2_pins(
            pool,
            &node,
            generation,
            reported_at,
            &listed_captures,
            RepairWork::Active { after: None },
        )
        .await?
        else {
            panic!("{case}: an active-only batch");
        };
        assert!(active.end, "{case}");
        assert!(active.held.is_empty(), "{case}: {:?}", active.held);
        match case {
            "both pointers" => {
                assert_eq!(target.released, [row], "{case}: the target keyset's");
                assert!(active.released.is_empty(), "{case}: {:?}", active.released);
            }
            _ => {
                assert!(target.released.is_empty(), "{case}");
                assert_eq!(active.released, [row], "{case}: the active-only phase's");
            }
        }

        assert_eq!(homes(pool, row).await?, (None, None), "{case}");
        assert_eq!(
            lifecycle_and_marker(pool, row).await?,
            (
                "suspended".to_owned(),
                "unplaced".to_owned(),
                Some(artifact),
                Some("full".to_owned()),
                Some("suspend".to_owned()),
            ),
            "{case}: lifecycle and marker as they were, placed nowhere"
        );
        assert_eq!(
            executions_of(pool, row).await?,
            [(
                *execution,
                1,
                pod.clone(),
                Some(name.clone()),
                "forgotten".to_owned(),
                false,
                true
            )],
            "{case}: the same execution, inactive and forgotten, its history kept"
        );
        let status = StoredV2Status::from_column(columns(pool, node_id).await?.2.as_ref())?
            .ok_or("status")?;
        assert!(status.evacuated_total.is_empty(), "{case}: nothing counted");
        assert_eq!(
            holds_fingerprint(pool, &[unrelated]).await?,
            unrelated_before,
            "{case}: the other worker's row and execution as they were"
        );
        assert_eq!(
            homes(pool, unrelated).await?,
            (Some(other), Some(other)),
            "{case}"
        );

        let fence = fence_v2_node(pool, &node, generation, reported_at, &[]).await?;
        assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
    }
    Ok(())
}

/// A row that comes to name the node behind the pass's cursor, here once
/// the target keyset's pass is over, is no batch's: the pass ends without
/// it, and the fence's reference check, unchanged, refuses the node and
/// names it. The next pass, from the first row, releases it, and the fence
/// goes through.
#[tokio::test(flavor = "current_thread")]
async fn a_row_behind_the_cursor_holds_the_fence_until_the_next_pass() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let early = suspended(pool, node_id).await?;
    durable(pool, early).await?;
    let node = listed(pool, node_id).await?;
    let (released, held, _) = repair_pass(pool, &node, generation).await?;
    assert_eq!(released, [early]);
    assert!(held.is_empty(), "{held:?}");

    let late = SandboxId::from_uuid(Uuid::from_u128(0x0000_0000_0000_7000_8b00_0000_0000_0001));
    suspended_with_id(pool, late, node_id).await?;
    durable(pool, late).await?;
    assert!(late < early, "the late row sorts behind the cursor");
    let fence = fence_v2_node(pool, &node, generation, finished().reported_at, &[]).await?;
    let Fence::Held(text) = fence else {
        panic!("{fence:?}");
    };
    assert!(
        text.contains(&format!("target_node_id held by {late}")),
        "{text}"
    );
    assert_eq!(homes(pool, late).await?, (Some(node_id), Some(node_id)));

    let (released, held, _) = repair_pass(pool, &node, generation).await?;
    assert_eq!(released, [late]);
    assert!(held.is_empty(), "{held:?}");
    let fence = fence_v2_node(pool, &node, generation, finished().reported_at, &[]).await?;
    assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()));
    Ok(())
}

/// A sandbox the report lists twice, with different captures, is recorded
/// for neither entry, even where each entry alone would be: a `suspended`
/// row on another worker, its execution there inactive, X and Y both ready
/// full captures, Y marked and newest so both wake selectors pick it. Alone,
/// (S, Y) is the capture a wake loads and (S, X) is a durable older copy of
/// a row on another node; together they contradict each other, also with
/// another sandbox T's recordable entry between them, which is recorded,
/// each answer in report order. A sandbox listed twice with the same
/// capture is recorded as before.
#[tokio::test(flavor = "current_thread")]
async fn a_sandbox_listed_with_two_captures_is_recorded_for_neither() -> TestResult {
    use pplx_space_sbx_mgr_client::proto::ArtifactKind as Kind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, _) = done(pool, Reached::Terminating, &[]).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let other = worker(pool).await?;
    let other_name = identity(pool, other, Some("i-0000000000000b0b0")).await?;
    let id = suspended(pool, other).await?;
    let x = Uuid::now_v7();
    let y = Uuid::now_v7();
    catalog(pool, id, x, "full", "ready").await?;
    catalog(pool, id, y, "full", "ready").await?;
    pin_full(pool, id, y).await?;
    // T, another such row on the same worker, listed once with its own
    // marked capture Z.
    let t = suspended(pool, other).await?;
    let z = Uuid::now_v7();
    catalog(pool, t, z, "full", "ready").await?;
    pin_full(pool, t, z).await?;
    for row in [id, t] {
        let pod = format!("space-sbx-twice-{}", row.as_uuid().simple());
        first_generation(pool, row, &pod, "sandboxes", &other_name).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'suspended'
              WHERE sandbox_id = $1"
        ))
        .bind(row)
        .execute(pool)
        .await?;
    }
    let before = holds_fingerprint(pool, &[id, t]).await?;

    for alone in [x, y] {
        assert_eq!(
            record_v2_evacuations(pool, node_id, &[evacuated(id, Kind::Full, alone)]).await?,
            [EvacuationRecord::Recorded],
            "{alone} alone"
        );
    }
    let conflict = EvacuationRecord::NotYet(CONFLICTING_REPORTED_ARTIFACTS.to_owned());
    assert_eq!(
        record_v2_evacuations(
            pool,
            node_id,
            &[evacuated(id, Kind::Full, x), evacuated(id, Kind::Full, y)],
        )
        .await?,
        [conflict.clone(), conflict.clone()],
    );
    assert_eq!(
        record_v2_evacuations(
            pool,
            node_id,
            &[
                evacuated(id, Kind::Full, x),
                evacuated(t, Kind::Full, z),
                evacuated(id, Kind::Full, y),
            ],
        )
        .await?,
        [conflict.clone(), EvacuationRecord::Recorded, conflict],
        "interleaved with another sandbox's entry"
    );
    assert_eq!(
        record_v2_evacuations(
            pool,
            node_id,
            &[evacuated(id, Kind::Full, y), evacuated(id, Kind::Full, y)],
        )
        .await?,
        [EvacuationRecord::Recorded, EvacuationRecord::Recorded],
        "the same capture twice"
    );
    assert_eq!(
        holds_fingerprint(pool, &[id, t]).await?,
        before,
        "nothing written"
    );
    Ok(())
}

/// The listed older-copy release, end to end in the sink. Seeded, per case:
/// a `terminating` drain of A whose stored report is fresh and clean, and on
/// another worker B a `suspended` row (both pointers on B, `on_node`) with
/// its generation-1 execution on B's name inactive, the reported X ready and
/// Y ready after it, marked, which both wake selectors load. The node
/// reports X: the record ([`record_v2_evacuations`]) accepts it and writes
/// nothing. With no reference to A, the terminate transaction
/// ([`fence_v2_node`]) fences, the row, its executions and its snapshots as
/// they were. After the record, a user wake claims the row
/// (`claim_user_restore`, the real claim) and its pod is placed on A (the
/// real `record_pod_node_placement`; its generation-2 execution on A's name
/// is seeded, as the claim's execution insert would write it): the fence's
/// unchanged reference check refuses A and names the row.
#[tokio::test(flavor = "current_thread")]
async fn a_listed_older_capture_is_recorded_and_the_fence_still_checks_references() -> TestResult {
    use pplx_space_sbx_mgr_client::proto::ArtifactKind as Kind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in ["no reference to A", "a wake placed on A after the record"] {
        let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
        let name = identity(pool, node_id, Some(INSTANCE)).await?;
        let other = worker(pool).await?;
        let other_name = identity(pool, other, Some("i-0000000000000b0b0")).await?;
        let id = suspended(pool, other).await?;
        let x = Uuid::now_v7();
        let y = Uuid::now_v7();
        catalog(pool, id, x, "full", "ready").await?;
        catalog(pool, id, y, "full", "ready").await?;
        pin_full(pool, id, y).await?;
        let pod = format!("space-sbx-listed-{}", id.as_uuid().simple());
        first_generation(pool, id, &pod, "sandboxes", &other_name).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'suspended'
              WHERE sandbox_id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
        let before = holds_fingerprint(pool, &[id]).await?;

        let records = record_v2_evacuations(pool, node_id, &[evacuated(id, Kind::Full, x)]).await?;
        assert_eq!(records, [EvacuationRecord::Recorded], "{case}");
        assert_eq!(
            holds_fingerprint(pool, &[id]).await?,
            before,
            "{case}: recorded, unwritten"
        );
        assert_eq!(homes(pool, id).await?, (Some(other), Some(other)), "{case}");

        if case == "a wake placed on A after the record" {
            let mut tx = pool.begin().await?;
            let claimed = sandbox_store::restore_lease::claim_user_restore(
                &mut *tx,
                id,
                300,
                Uuid::now_v7(),
                120,
                None,
            )
            .await?;
            assert!(claimed.is_some(), "{case}: the user claim");
            tx.commit().await?;
            sqlx::query(sql!(
                "INSERT INTO sandbox_k8s_executions
                    (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
                 VALUES ($1, 2, $2, 'sandboxes', $3, 'creating', TRUE)"
            ))
            .bind(id)
            .bind(format!("{pod}-g2"))
            .bind(&name)
            .execute(pool)
            .await?;
            seed::place_pod(pool, id, node_id).await?;
        }

        let node = listed(pool, node_id).await?;
        let fence = fence_v2_node(pool, &node, generation, finished().reported_at, &[]).await?;
        match case {
            "no reference to A" => {
                assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
                assert_eq!(holds_fingerprint(pool, &[id]).await?, before, "{case}");
            }
            _ => {
                let Fence::Held(text) = fence else {
                    panic!("{case}: {fence:?}");
                };
                assert!(
                    text.contains(&format!("target_node_id held by {id}")),
                    "{case}: {text}"
                );
                assert_eq!(
                    columns(pool, node_id).await?.3.as_deref(),
                    Some(text.as_str())
                );
            }
        }
    }
    Ok(())
}

/// That each of `released` is placed nowhere, still `suspended`, and each
/// of `retired`'s one execution is `forgotten`, inactive and terminated;
/// then the rows' [`holds_fingerprint`].
async fn released_and_retired(
    pool: &PgPool,
    released: &[SandboxId],
    retired: &[SandboxId],
) -> TestResult<String> {
    let not_released: Vec<SandboxId> = sqlx::query_scalar(sql!(
        "SELECT r.id FROM UNNEST($1::UUID[]) AS r(id)
           LEFT JOIN sandboxes s ON s.id = r.id
          WHERE s.id IS NULL
             OR s.active_node_id IS NOT NULL OR s.target_node_id IS NOT NULL
             OR s.lifecycle <> 'suspended' OR s.placement <> 'unplaced'
          ORDER BY r.id"
    ))
    .bind(released)
    .fetch_all(pool)
    .await?;
    assert!(
        not_released.is_empty(),
        "placed somewhere, missing or not suspended: {not_released:?}"
    );
    for id in retired {
        let executions = executions_of(pool, *id).await?;
        let [(_, _, _, _, state, active, terminated)] = executions.as_slice() else {
            return Err(format!("{id}: one execution").into());
        };
        assert_eq!(
            (state.as_str(), *active, *terminated),
            ("forgotten", false, true),
            "{id}"
        );
    }
    holds_fingerprint(pool, released).await
}

/// An undrain between committed repair batches and the fence. Seeded: a
/// `terminating` drain whose stored report is clean, and more than two
/// batches of `suspended` rows pinned to it, each with a capture the repair
/// proves; the first row of each of the first two batches has a stale
/// execution on the node's name. Two target-keyset batches
/// ([`repair_v2_pins`]) commit: their rows are placed nowhere and their
/// executions retired. Then the operator undrains the node, with the drain
/// write `:undrain` makes (a terminating v2 node before its fence). A third
/// batch from the stale listing is refused as moved and leaves the rows it
/// would have taken byte for byte as they were; so is the fence. The
/// committed releases stay: nothing rolls them back.
#[tokio::test(flavor = "current_thread")]
async fn an_undrain_before_the_fence_refuses_the_next_batch_and_keeps_the_committed_ones()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    let name = identity(pool, node_id, Some(INSTANCE)).await?;
    let page = MAX_REPAIR_BATCH as usize;
    let ids = durable_pins(pool, node_id, 2 * page + 3).await?;
    let (first, rest) = ids.split_at(page);
    let (second, untouched) = rest.split_at(page);
    let mut stale = Vec::new();
    for id in [first[0], second[0]] {
        let pod = format!("space-sbx-undrain-{}", id.as_uuid().simple());
        first_generation(pool, id, &pod, "sandboxes", &name).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET state = 'running', updated_at = NOW() - INTERVAL '1 day'
              WHERE sandbox_id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
        stale.push(id);
    }
    let node = listed(pool, node_id).await?;
    let reported_at = finished().reported_at;
    let none = HashMap::new();

    let mut after = None;
    for expected in [first, second] {
        let PinRepair::Batch(batch) = repair_v2_pins(
            pool,
            &node,
            generation,
            reported_at,
            &none,
            RepairWork::Target { after },
        )
        .await?
        else {
            return Err("a committed batch".into());
        };
        assert_eq!(batch.released, expected);
        assert!(batch.held.is_empty(), "{:?}", batch.held);
        assert!(!batch.end);
        after = batch.last;
    }
    let committed: Vec<SandboxId> = first.iter().chain(second).copied().collect();
    let committed_image = released_and_retired(pool, &committed, &stale).await?;
    let untouched_image = holds_fingerprint(pool, untouched).await?;

    move_on(pool, node_id, MoveOn::Undrained).await?;
    let stale_batch = repair_v2_pins(
        pool,
        &node,
        generation,
        reported_at,
        &none,
        RepairWork::Target { after },
    )
    .await?;
    assert_eq!(stale_batch, PinRepair::Moved);
    assert_eq!(holds_fingerprint(pool, untouched).await?, untouched_image);
    for id in untouched {
        assert_eq!(homes(pool, *id).await?, (Some(node_id), Some(node_id)));
    }
    let fence = fence_v2_node(pool, &node, generation, reported_at, &[]).await?;
    assert_eq!(fence, Fence::Moved);
    let (phase, _, status, _) = columns(pool, node_id).await?;
    assert_eq!(phase, None, "undrained");
    let status = StoredV2Status::from_column(status.as_ref())?.ok_or("status")?;
    assert!(!status.fenced(), "nothing fenced");
    assert!(status.evacuated_total.is_empty(), "nothing counted");
    assert_eq!(
        released_and_retired(pool, &committed, &stale).await?,
        committed_image,
        "the committed releases stay"
    );
    Ok(())
}

/// A drain undrained before `:terminate` leaves every pin and execution as it
/// was. Seeded: a `draining` drain whose stored report is clean, three
/// `suspended` rows pinned to it, each with a capture the repair would prove,
/// the first with a stale execution on the node's name, all fingerprinted.
/// Then what the drain's ticks write, through the production calls: a repair
/// batch for the `draining` listing is refused as moved; the node advances to
/// `drained` ([`advance_v2_drained`]); a batch for the `drained` listing is
/// refused as moved, and so is one that listed it `terminating` and finds it
/// `drained` under the lock. The operator undrains, and the cancel's clear
/// runs after its lift ([`finish_v2_cancel_after_lift`]). The rows, their
/// executions and snapshots are byte for byte as before the drain, still
/// pinned to the node.
#[tokio::test(flavor = "current_thread")]
async fn an_undrain_before_terminate_leaves_every_pin_as_it_was() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Draining, &[]).await?;
    let name = identity(pool, node_id, Some(INSTANCE)).await?;
    let pins = durable_pins(pool, node_id, 3).await?;
    let pod = format!("space-sbx-kept-{}", pins[0].as_uuid().simple());
    first_generation(pool, pins[0], &pod, "sandboxes", &name).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'running', updated_at = NOW() - INTERVAL '1 day'
          WHERE sandbox_id = $1"
    ))
    .bind(pins[0])
    .execute(pool)
    .await?;
    let before = holds_fingerprint(pool, &pins).await?;
    let reported_at = finished().reported_at;
    let none = HashMap::new();

    let draining = listed(pool, node_id).await?;
    assert_eq!(draining.phase.as_deref(), Some("draining"));
    let batch = repair_v2_pins(
        pool,
        &draining,
        generation,
        reported_at,
        &none,
        TARGET_START,
    )
    .await?;
    assert_eq!(batch, PinRepair::Moved, "draining");
    assert!(advance_v2_drained(pool, node_id, generation).await?);
    let drained = listed(pool, node_id).await?;
    assert_eq!(drained.phase.as_deref(), Some("drained"));
    let batch =
        repair_v2_pins(pool, &drained, generation, reported_at, &none, TARGET_START).await?;
    assert_eq!(batch, PinRepair::Moved, "drained");
    let mut as_terminating = drained.clone();
    as_terminating.phase = Some("terminating".to_owned());
    let batch = repair_v2_pins(
        pool,
        &as_terminating,
        generation,
        reported_at,
        &none,
        TARGET_START,
    )
    .await?;
    assert_eq!(batch, PinRepair::Moved, "drained under the lock");
    assert_eq!(holds_fingerprint(pool, &pins).await?, before, "drained");

    move_on(pool, node_id, MoveOn::Undrained).await?;
    let cancel = listed(pool, node_id).await?;
    let lifted = |_: String, _: Option<String>| async { Ok::<_, String>(()) };
    assert!(finish_v2_cancel_after_lift(pool, &cancel, lifted).await?);
    assert_eq!(node_row(pool, node_id).await?.drain_engine, None);
    assert_eq!(
        holds_fingerprint(pool, &pins).await?,
        before,
        "every row, execution and snapshot as before the drain"
    );
    for id in &pins {
        assert_eq!(homes(pool, *id).await?, (Some(node_id), Some(node_id)));
    }
    Ok(())
}

/// A restart-state simulation, not a process restart: the repair pass keeps
/// its cursor in memory only, so a restarted or new leader starts it again
/// from an empty cursor. Seeded: a `terminating` drain whose stored report
/// is clean and more than a batch of `suspended` rows pinned to it, each
/// with a capture the repair proves. One target-keyset batch
/// ([`repair_v2_pins`]) commits; then more such rows are seeded, the work
/// left, one of them under an id that sorts below the batch's cursor, so a
/// pass that resumed from that cursor would skip it and the fence would
/// hold. A pass from the empty cursor ([`repair_pass`], as the loop runs it
/// after a restart) releases exactly the rows left, never takes a row the
/// first batch released (byte for byte as the commit left it), and the
/// normal fence follows.
#[tokio::test(flavor = "current_thread")]
async fn a_pass_from_an_empty_cursor_after_a_committed_batch_releases_only_what_is_left()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, generation) = done(pool, Reached::Terminating, &[]).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let page = MAX_REPAIR_BATCH as usize;
    // Taken before every pin's id, so it sorts below the first batch's
    // cursor; its row is seeded only once that batch has committed.
    let below = SandboxId::from_uuid(Uuid::now_v7());
    let ids = durable_pins(pool, node_id, page + 5).await?;
    let (first, left) = ids.split_at(page);
    let node = listed(pool, node_id).await?;
    let PinRepair::Batch(batch) = repair_v2_pins(
        pool,
        &node,
        generation,
        finished().reported_at,
        &HashMap::new(),
        TARGET_START,
    )
    .await?
    else {
        return Err("a committed batch".into());
    };
    assert_eq!(batch.released, first);
    assert!(!batch.end);
    let committed_image = holds_fingerprint(pool, first).await?;

    let cursor = batch.last.ok_or("the batch's cursor")?;
    assert!(below < cursor, "{below} sorts below the cursor {cursor}");
    let mut remaining = left.to_vec();
    remaining.extend(durable_pins(pool, node_id, 3).await?);
    suspended_with_id(pool, below, node_id).await?;
    durable(pool, below).await?;
    remaining.push(below);
    remaining.sort();
    let (released, held, _) = repair_pass(pool, &node, generation).await?;
    assert_eq!(released, remaining, "only the work left");
    assert!(held.is_empty(), "{held:?}");
    assert!(
        released.iter().all(|id| !first.contains(id)),
        "no released row again"
    );
    assert_eq!(holds_fingerprint(pool, first).await?, committed_image);
    let fence = fence_v2_node(pool, &node, generation, finished().reported_at, &[]).await?;
    assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()));
    Ok(())
}
