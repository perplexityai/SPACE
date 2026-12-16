//! The v2 loop's statements against Postgres: the evacuation record, the
//! report, the `drained` edge, the cancel, the terminate transaction and
//! the listing.

use std::collections::BTreeMap;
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
                // the fence can consume it.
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

/// `count` [`suspended`] rows of `node`, each with a [`durable`] capture, by
/// id. The first is made through the store's verbs; the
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
    let seeded = holds_fingerprint(pool, &[pin]).await?;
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

    assert_eq!(
        fence_v2_node(pool, &old, generation, at).await?,
        Fence::Moved
    );
    assert_eq!(
        fence_v2_node(pool, &retry, generation, at).await?,
        Fence::Moved
    );

    // Even if the retry's new report has the same timestamp, it belongs
    // only to the tick that listed the new attempt.
    clean.terminate_attempt = retry.terminate_attempt;
    assert!(record_v2_report(pool, id, generation, &clean, &[], &[]).await?);
    assert_eq!(
        fence_v2_node(pool, &old, generation, at).await?,
        Fence::Moved
    );
    assert_eq!(
        fence_v2_node(pool, &retry, generation, at).await?,
        Fence::Fenced(INSTANCE.to_owned())
    );
    // The fence writes no sandbox row: the pin is exactly as seeded.
    assert_eq!(homes(pool, pin).await?, (Some(id), Some(id)));
    assert_eq!(holds_fingerprint(pool, &[pin]).await?, seeded);
    Ok(())
}

/// The terminate transaction fences its generation's unfenced `terminating`
/// node with a recorded instance on the clean report the tick stored alone.
/// A row or execution that still names the node doesn't hold the fence: a
/// durable suspended pin, a stopped row, a row placed on the node by
/// `active_node_id` alone, an active execution on its Kubernetes name. The
/// fence writes none of them, byte for byte, and no `evacuated_total`. The
/// fence is refused as moved when the row no longer carries the Kubernetes
/// UID, or the instance, the tick listed and its `DrainNode` call was made
/// against, or another report than the tick's clean one, older or newer
/// than the stored one; an instance recorded since a listing that had none,
/// under the same UID, is fenced.
#[tokio::test(flavor = "current_thread")]
async fn the_terminate_transaction_fences_on_the_clean_report_alone() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in [
        "fenced",
        "legacy request and report",
        "fenced past a durable pin",
        "another generation",
        "already fenced",
        "drained",
        "no instance",
        "fenced past a stopped row",
        "fenced past a placed row",
        "fenced past an execution",
        "listed under another uid",
        "listed with another instance",
        "an instance recorded since a listing with none",
        "another report stored since",
        "a newer clean report stored since",
        "a report with an entry pending",
        "undrained since the listing",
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
        let mut holder = None;
        match case {
            "fenced past a durable pin" => {
                let id = suspended(pool, node_id).await?;
                durable(pool, id).await?;
                holder = Some(id);
            }
            "fenced past a stopped row" => {
                holder = Some(stamped(pool, node_id, ActionStamp::Stop).await?);
            }
            "fenced past a placed row" => {
                // Only `active_node_id` names the node: no pod placement
                // writes the target pointer.
                let id = SandboxId::new();
                create(pool, id, false).await?;
                seed::finish_create_on(pool, id, Some(node_id)).await?;
                assert_eq!(homes(pool, id).await?, (Some(node_id), None), "{case}");
                holder = Some(id);
            }
            "fenced past an execution" => {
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
            // `:undrain` clears the phase after the tick listed `terminating`.
            "undrained since the listing" => move_on(pool, node_id, MoveOn::Undrained).await?,
            _ => {}
        }
        let reported_at = if case == "another report stored since" {
            finished().reported_at + 1
        } else {
            finished().reported_at
        };
        let before = match holder {
            Some(id) => Some(holds_fingerprint(pool, &[id]).await?),
            None => None,
        };
        let fence = fence_v2_node(pool, &node, generation, reported_at).await?;
        let (_, _, stored, _) = columns(pool, node_id).await?;
        let fenced = stored
            .as_ref()
            .and_then(|status| status.get("terminate_instance"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        match case {
            "fenced"
            | "legacy request and report"
            | "an instance recorded since a listing with none"
            | "fenced past a durable pin"
            | "fenced past a stopped row"
            | "fenced past a placed row"
            | "fenced past an execution" => {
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
            "undrained since the listing" => {
                assert_eq!(fence, Fence::Moved, "{case}");
                assert_eq!(fenced, None, "{case}");
                assert_eq!(listed(pool, node_id).await?.phase, None, "{case}");
            }
            _ => {
                assert_eq!(fence, Fence::Moved, "{case}");
                assert_eq!(stored.as_ref(), Some(&status), "{case}");
            }
        }
        if let Some(id) = holder {
            assert_eq!(
                Some(holds_fingerprint(pool, &[id]).await?),
                before,
                "{case}: the fence writes no row or execution"
            );
            let status = StoredV2Status::from_column(stored.as_ref())?.ok_or("status")?;
            assert!(status.evacuated_total.is_empty(), "{case}: nothing counted");
        }
    }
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
/// sandbox row and retiring the active executions of suspended rows on the
/// node's name, not a started row's nor one on another name.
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
        let name = identity(pool, node_id, Some(recorded)).await?;
        if case == "heartbeat fresh" {
            heartbeat(pool, node_id).await?;
        }
        let holder = if case == "referenced" {
            Some(suspended(pool, node_id).await?)
        } else {
            None
        };
        let executions = if case == "referenced" {
            Some(SeededExecutions::seed(pool, node_id, &name).await?)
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
                let executions = executions.ok_or("the executions")?;
                executions.assert(pool, true, case).await?;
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
/// row; a row that moved on is left as it was. The let-go of a fenced node
/// also retires the active executions of suspended rows on its name, not a
/// started row's nor one on another name, and only while the row still
/// records the fenced instance: another machine registered under the name
/// since keeps its executions. No other let-go writes an execution.
#[tokio::test(flavor = "current_thread")]
async fn the_let_go_clears_only_the_row_the_tick_read() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    const OTHER: &str = "i-0000000000000e0e0";
    for (case, reached, fenced, later, read_phase, read_fence, clears, registered) in [
        (
            "drained",
            Reached::Drained,
            None,
            0,
            Some("drained"),
            None,
            true,
            INSTANCE,
        ),
        (
            "cancel pending",
            Reached::Cancelled,
            None,
            0,
            None,
            None,
            true,
            INSTANCE,
        ),
        (
            "fenced",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            Some("terminating"),
            Some(INSTANCE),
            true,
            INSTANCE,
        ),
        (
            "fenced, another machine registered since",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            Some("terminating"),
            Some(INSTANCE),
            true,
            OTHER,
        ),
        (
            "another generation",
            Reached::Drained,
            None,
            1,
            Some("drained"),
            None,
            false,
            INSTANCE,
        ),
        (
            "phase moved",
            Reached::Terminating,
            None,
            0,
            Some("drained"),
            None,
            false,
            INSTANCE,
        ),
        (
            "another fence",
            Reached::Terminating,
            Some(OTHER),
            0,
            Some("terminating"),
            Some(INSTANCE),
            false,
            INSTANCE,
        ),
        (
            "fenced since the tick read it",
            Reached::Terminating,
            Some(INSTANCE),
            0,
            Some("terminating"),
            None,
            false,
            INSTANCE,
        ),
        (
            "draining",
            Reached::Draining,
            None,
            0,
            Some("draining"),
            None,
            true,
            INSTANCE,
        ),
        (
            "draining, another generation",
            Reached::Draining,
            None,
            1,
            Some("draining"),
            None,
            false,
            INSTANCE,
        ),
    ] {
        // Escalated, so the let-go has a mode to clear; the undrain of the
        // cancelled row clears it first.
        let (node_id, drain) = done_with_mode(pool, reached, &[], true).await?;
        if let Some(instance) = fenced {
            fence(pool, node_id, instance).await?;
        }
        let generation = drain + later;
        let name = identity(pool, node_id, Some(registered)).await?;
        let status = columns(pool, node_id).await?.2.ok_or("a status")?;
        let pinned = started(pool, Some(node_id)).await?;
        let executions = SeededExecutions::seed(pool, node_id, &name).await?;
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
        executions
            .assert(
                pool,
                clears && read_fence.is_some() && registered == INSTANCE,
                case,
            )
            .await?;
    }
    Ok(())
}

/// A sandbox's active execution, seeded to check what a let-go writes of
/// it, with its executions as seeded.
struct SeededExecution {
    id: SandboxId,
    before: Vec<ExecutionRow>,
}

impl SeededExecution {
    /// An active first-generation execution of `id` on `node_name`.
    async fn of(pool: &PgPool, id: SandboxId, node_name: &str) -> TestResult<Self> {
        let pod = format!("space-sbx-seeded-{}", id.as_uuid().simple());
        first_generation(pool, id, &pod, "sandboxes", node_name).await?;
        let before = executions_of(pool, id).await?;
        assert!(
            !before.is_empty() && before.iter().all(|execution| execution.5),
            "seeded active"
        );
        Ok(Self { id, before })
    }

    /// The same executions, retired: inactive, `forgotten`, terminated.
    async fn assert_retired(&self, pool: &PgPool, case: &str) -> TestResult {
        let retired: Vec<_> = self
            .before
            .iter()
            .cloned()
            .map(|(id, generation, pod, name, _, _, _)| {
                (
                    id,
                    generation,
                    pod,
                    name,
                    "forgotten".to_owned(),
                    false,
                    true,
                )
            })
            .collect();
        assert_eq!(executions_of(pool, self.id).await?, retired, "{case}");
        Ok(())
    }

    async fn assert_unchanged(&self, pool: &PgPool, case: &str) -> TestResult {
        assert_eq!(executions_of(pool, self.id).await?, self.before, "{case}");
        Ok(())
    }
}

/// The executions a let-go of `node` may retire and the ones it must not.
struct SeededExecutions {
    /// A suspended row's active execution on the node's name.
    suspended_on: SeededExecution,
    /// The same, of a suspended row still pinned to the node: `on_node`,
    /// the node its active and target node. The fence keeps pins, so the
    /// retirement must not depend on the row being released.
    suspended_pinned: SeededExecution,
    /// A started row's active execution on the node's name.
    started_on: SeededExecution,
    /// A suspended row's active execution on another name.
    suspended_off: SeededExecution,
}

impl SeededExecutions {
    async fn seed(pool: &PgPool, node: NodeId, node_name: &str) -> TestResult<Self> {
        let elsewhere = "worker-elsewhere.synthetic.internal";
        Ok(Self {
            suspended_on: SeededExecution::of(pool, released(pool, node).await?, node_name).await?,
            suspended_pinned: SeededExecution::of(
                pool,
                pinned_suspended(pool, node).await?,
                node_name,
            )
            .await?,
            started_on: SeededExecution::of(pool, started(pool, None).await?, node_name).await?,
            suspended_off: SeededExecution::of(pool, released(pool, node).await?, elsewhere)
                .await?,
        })
    }

    /// Only the suspended rows' executions on the name retired, or none.
    async fn assert(&self, pool: &PgPool, retired: bool, case: &str) -> TestResult {
        for suspended in [&self.suspended_on, &self.suspended_pinned] {
            if retired {
                suspended.assert_retired(pool, case).await?;
            } else {
                suspended.assert_unchanged(pool, case).await?;
            }
        }
        self.started_on.assert_unchanged(pool, case).await?;
        self.suspended_off.assert_unchanged(pool, case).await?;
        Ok(())
    }
}

/// A [`suspended`] sandbox still pinned to `node`, checked: `on_node`, with
/// `node` its active and target node.
async fn pinned_suspended(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    let id = suspended(pool, node).await?;
    let pinned: (String, String, Option<NodeId>, Option<NodeId>) = sqlx::query_as(sql!(
        "SELECT lifecycle, placement, active_node_id, target_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    let expected = (
        "suspended".to_owned(),
        "on_node".to_owned(),
        Some(node),
        Some(node),
    );
    assert_eq!(pinned, expected, "the pinned suspended row");
    Ok(id)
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

/// A digest of every row, execution and snapshot of `ids`: what a step that
/// must not write them leaves byte for byte.
async fn holds_fingerprint(pool: &PgPool, ids: &[SandboxId]) -> TestResult<String> {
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

/// Rows of another worker B don't enter A's verdict, nor does B's heartbeat
/// or status. Neither a row whose pin and active execution both name B nor
/// one whose pin moved to B while its active execution still names A holds
/// A's fence, which leaves the row as it was.
#[tokio::test(flavor = "current_thread")]
async fn another_workers_rows_neither_hold_nor_change_at_a_drains_fence() -> TestResult {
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
        let fence = fence_v2_node(pool, &node, generation, finished().reported_at).await?;
        assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
        assert_eq!(holds_fingerprint(pool, &[foreign]).await?, before, "{case}");
    }
    Ok(())
}

/// One execution as [`executions_of`] reads it: `(id, generation, pod_name,
/// k8s_node_name, state, active, terminated)`.
type ExecutionRow = (Uuid, i64, String, Option<String>, String, bool, bool);

/// Every execution of `id`, by id ([`ExecutionRow`]).
async fn executions_of(pool: &PgPool, id: SandboxId) -> TestResult<Vec<ExecutionRow>> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, generation::BIGINT, pod_name, k8s_node_name, state, active,
                terminated_at IS NOT NULL
           FROM sandbox_k8s_executions WHERE sandbox_id = $1 ORDER BY id"
    ))
    .bind(id)
    .fetch_all(pool)
    .await?)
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
/// is seeded, as the claim's execution insert would write it): the fence,
/// on the clean report alone, still fences A.
#[tokio::test(flavor = "current_thread")]
async fn a_listed_older_capture_is_recorded_and_the_fence_follows_the_report() -> TestResult {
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
        let fence = fence_v2_node(pool, &node, generation, finished().reported_at).await?;
        assert_eq!(fence, Fence::Fenced(INSTANCE.to_owned()), "{case}");
        if case == "no reference to A" {
            assert_eq!(holds_fingerprint(pool, &[id]).await?, before, "{case}");
        }
    }
    Ok(())
}

/// A drain undrained before `:terminate` leaves every pin and execution as it
/// was. Seeded: a `draining` drain whose stored report is clean, three
/// `suspended` rows pinned to it, each with a full capture, the first with a
/// stale execution on the node's name, all fingerprinted. Then what the
/// drain's ticks write, through the production calls: the node advances to
/// `drained` ([`advance_v2_drained`]). The operator undrains, and the cancel's clear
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

    assert!(advance_v2_drained(pool, node_id, generation).await?);
    let drained = listed(pool, node_id).await?;
    assert_eq!(drained.phase.as_deref(), Some("drained"));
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
