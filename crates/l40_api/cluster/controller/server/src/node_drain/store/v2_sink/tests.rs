//! The v2 loop's statements against Postgres: the evacuation record, the
//! report, the `drained` edge, the cancel, the terminate transaction and
//! the listing.

use std::str::FromStr;

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::direct::{AdminNodeRow, admin_node};
use pplx_space_node_registration_store::drain_v2::StoredV2Status;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_status_store::{
    EnvironmentRefsWrite, LocalBackupReportedAt, NodeStatusPublication, upsert_from_publish,
};
use pplx_space_sandbox_store::artifact_marker;
use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;
use pplx_space_snapshot_model::{ArtifactOrigin, SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_snapshot_store::{InsertOutcome, NewSnapshot, SnapshotArtifact};
use pplx_space_test_env::TestResult;
use serde_json::Value;

use super::*;

const ORG: &str = "00000000-0000-0000-0000-000000000001";

async fn v2_node(
    pool: &PgPool,
    phase: Option<&str>,
    status: serde_json::Value,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_mode,
                            drain_started_at, drain_engine, drain_status)
         VALUES ($1, '10.0.0.70', 'worker', 'k8s', 'registered', $2, NULL, NOW(), 'v2', $3)"
    ))
    .bind(node_id)
    .bind(phase)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(node_id)
}

async fn sandbox(pool: &PgPool, lifecycle: &str, node: Option<NodeId>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, target_node_id, network_policy_generation
         ) VALUES ($1, '00000000-0000-0000-0000-000000000010', $2::UUID, $3,
                   CASE WHEN $4::UUID IS NULL THEN 'unplaced' ELSE 'on_node' END,
                   'k8s', $4, $4, 1)"
    ))
    .bind(id)
    .bind(ORG)
    .bind(lifecycle)
    .bind(node)
    .execute(pool)
    .await?;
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
    let snapshot = SnapshotId::new();
    let origin = if kind == "disk" {
        ArtifactOrigin::Stop
    } else {
        ArtifactOrigin::Suspend
    };
    let new = NewSnapshot::new(
        snapshot,
        id,
        SnapshotKind::from_str(kind)?,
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

/// The row's pinned artifact and its kind.
async fn pin(pool: &PgPool, id: SandboxId) -> TestResult<(Option<Uuid>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT current_local_artifact_id, current_local_artifact_kind
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Move the row to `node`, active and target, or off every node.
async fn home(pool: &PgPool, id: SandboxId, node: Option<NodeId>) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $2, target_node_id = $2,
                placement = CASE WHEN $2::UUID IS NULL THEN 'unplaced' ELSE 'on_node' END
          WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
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

async fn read(
    pool: &PgPool,
    node: NodeId,
    id: SandboxId,
    artifact: Uuid,
) -> TestResult<&'static str> {
    Ok(
        match record_v2_evacuation(pool, node, id, artifact).await? {
            EvacuationRecord::Recorded => "recorded",
            EvacuationRecord::NotYet(_) => "not yet",
        },
    )
}

/// A full-snapshot evacuation writes nothing: it is recorded once the row,
/// pinning the reported artifact, reads `suspended` and the catalog holds
/// that artifact ready and stored, and waits before; the row stays
/// `suspended` for its next call. A row not yet projected, or a snapshot
/// not yet ready, is not yet recorded.
#[tokio::test(flavor = "current_thread")]
async fn a_full_evacuation_is_recorded_once_durable_and_writes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
    let artifact = Uuid::now_v7();
    let durable = sandbox(pool, "suspended", Some(node)).await?;
    pin_full(pool, durable, artifact).await?;
    catalog(pool, durable, artifact, "full", "ready").await?;
    let uploading = sandbox(pool, "suspended", Some(node)).await?;
    pin_full(pool, uploading, artifact).await?;
    catalog(pool, uploading, artifact, "full", "creating").await?;
    let unprojected = sandbox(pool, "paused", Some(node)).await?;
    catalog(pool, unprojected, artifact, "full", "ready").await?;
    // A ready, stored snapshot of type full whose artifact's kind isn't full:
    // nothing in the schema ties the two, and durable is the artifact's.
    let other_kind = sandbox(pool, "suspended", Some(node)).await?;
    pin_full(pool, other_kind, artifact).await?;
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', 'ready', NOW(), $3, 'disk', 'stop', $4::UUID)"
    ))
    .bind(snapshot)
    .bind(other_kind)
    .bind(artifact)
    .bind(ORG)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, 's3://test-bucket/drain-v2?region=us-east-1', $3::UUID)"
    ))
    .bind(Uuid::now_v7())
    .bind(snapshot)
    .bind(ORG)
    .execute(pool)
    .await?;
    for (case, id, expected) in [
        ("durable", durable, "recorded"),
        ("uploading", uploading, "not yet"),
        ("unprojected", unprojected, "not yet"),
        ("another artifact kind", other_kind, "not yet"),
    ] {
        let before: String = sqlx::query_scalar(sql!(
            "SELECT row_to_json(s)::TEXT FROM sandboxes s WHERE s.id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        for _ in 0..2 {
            assert_eq!(read(pool, node, id, artifact).await?, expected, "{case}");
        }
        let after: String = sqlx::query_scalar(sql!(
            "SELECT row_to_json(s)::TEXT FROM sandboxes s WHERE s.id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        assert_eq!(after, before, "{case}: nothing written");
    }
    Ok(())
}

/// A node keeps a suspended sandbox's cache after the sandbox was restored
/// elsewhere, so it can report an artifact the row no longer pins: a
/// sandbox suspended on A, restored on B and suspended again on B is
/// reported by A with A's old artifact, which the catalog may hold retired.
/// That evacuation is recorded, so A's drain can finish: the row is homed
/// on B, or, released from every node, pins B's artifact, durable. A's own
/// fresh suspend, whose artifact the row still pins, waits for it, and so
/// does a row that pins an artifact not yet durable on no other node.
#[tokio::test(flavor = "current_thread")]
async fn a_row_that_moved_on_from_the_reported_artifact_is_recorded() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let a = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
    let b = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.71', 'worker', 'k8s', 'registered')"
    ))
    .bind(b)
    .execute(pool)
    .await?;
    let on_a = Uuid::now_v7();
    let on_b = Uuid::now_v7();

    let homed_on_b = sandbox(pool, "suspended", Some(b)).await?;
    catalog(pool, homed_on_b, on_a, "full", "failed").await?;
    pin_full(pool, homed_on_b, on_b).await?;
    assert_eq!(
        read(pool, a, homed_on_b, on_a).await?,
        "recorded",
        "homed on B"
    );

    let released = sandbox(pool, "suspended", None).await?;
    catalog(pool, released, on_a, "full", "failed").await?;
    pin_full(pool, released, on_b).await?;
    catalog(pool, released, on_b, "full", "ready").await?;
    assert_eq!(
        read(pool, a, released, on_a).await?,
        "recorded",
        "released, B's artifact durable"
    );

    let not_yet_durable = sandbox(pool, "suspended", None).await?;
    pin_full(pool, not_yet_durable, on_b).await?;
    catalog(pool, not_yet_durable, on_b, "full", "creating").await?;
    assert_eq!(
        read(pool, a, not_yet_durable, on_a).await?,
        "not yet",
        "another artifact, not yet durable, on no other node"
    );

    let fresh_on_a = sandbox(pool, "suspended", Some(a)).await?;
    pin_full(pool, fresh_on_a, on_a).await?;
    catalog(pool, fresh_on_a, on_a, "full", "creating").await?;
    assert_eq!(
        read(pool, a, fresh_on_a, on_a).await?,
        "not yet",
        "A's own suspend, uploading"
    );
    home(pool, fresh_on_a, Some(b)).await?;
    assert_eq!(
        read(pool, a, fresh_on_a, on_a).await?,
        "not yet",
        "a row still pinning A's artifact waits for it wherever it is homed"
    );
    Ok(())
}

/// A node-initiated suspend projects the row `suspended` on the node without
/// pinning its artifact. That evacuation is recorded once the catalog holds
/// the reported artifact ready and stored and the terminate's source-release
/// test holds for the row (for an unmarked row, a ready full snapshot since
/// its placement changed, which a markerless restore takes); without either
/// it waits, and says which is missing. So is one the fence already
/// unplaced.
#[tokio::test(flavor = "current_thread")]
async fn a_markerless_suspended_row_is_recorded_once_its_artifact_and_a_fresh_snapshot_are_ready()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
    let artifact = Uuid::now_v7();
    let record = |id| record_v2_evacuation(pool, node, id, artifact);

    let durable = sandbox(pool, "suspended", Some(node)).await?;
    catalog(pool, durable, artifact, "full", "ready").await?;
    assert_eq!(pin(pool, durable).await?, (None, None));
    assert_eq!(record(durable).await?, EvacuationRecord::Recorded);

    // Another artifact's snapshot is fresh, so only the reported one's
    // readiness is missing.
    let uploading = sandbox(pool, "suspended", Some(node)).await?;
    catalog(pool, uploading, artifact, "full", "creating").await?;
    catalog(pool, uploading, Uuid::now_v7(), "full", "ready").await?;
    let EvacuationRecord::NotYet(reason) = record(uploading).await? else {
        panic!("the reported artifact isn't ready");
    };
    assert!(reason.contains("reported one as ready"), "{reason}");

    let stale = sandbox(pool, "suspended", Some(node)).await?;
    let snapshot = catalog(pool, stale, artifact, "full", "ready").await?;
    sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(snapshot)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() WHERE id = $1"
    ))
    .bind(stale)
    .execute(pool)
    .await?;
    let EvacuationRecord::NotYet(reason) = record(stale).await? else {
        panic!("the ready artifact predates the placement");
    };
    assert!(reason.contains("durable enough to release"), "{reason}");

    // A row marked for an evacuation restore waits for its newest full
    // snapshot, which that restore takes, though the reported one is ready
    // and newer than its placement.
    let marked = sandbox(pool, "suspended", Some(node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET evacuation_restore_target = 'started',
                placement_changed_at = NOW() - INTERVAL '1 hour'
          WHERE id = $1"
    ))
    .bind(marked)
    .execute(pool)
    .await?;
    let reported = catalog(pool, marked, artifact, "full", "ready").await?;
    let newer = catalog(pool, marked, Uuid::now_v7(), "full", "creating").await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = NOW() - CASE WHEN id = $1 THEN INTERVAL '10 minutes'
                                         ELSE INTERVAL '1 minute' END
          WHERE id IN ($1, $2)"
    ))
    .bind(reported)
    .bind(newer)
    .execute(pool)
    .await?;
    let EvacuationRecord::NotYet(reason) = record(marked).await? else {
        panic!("the newest full snapshot is uploading");
    };
    assert!(reason.contains("durable enough to release"), "{reason}");

    // A row the fence already unplaced, homed nowhere, is read the same way:
    // it waits for the reported artifact, then is recorded.
    let unplaced = sandbox(pool, "suspended", Some(node)).await?;
    home(pool, unplaced, None).await?;
    let snapshot = catalog(pool, unplaced, artifact, "full", "creating").await?;
    let EvacuationRecord::NotYet(reason) = record(unplaced).await? else {
        panic!("the reported artifact isn't ready");
    };
    assert!(reason.contains("reported one as ready"), "{reason}");
    // The upload finalizes.
    finalize_attempt(
        pool,
        SnapshotId::from_uuid(snapshot),
        SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the reported artifact's upload must be open")?;
    assert_eq!(record(unplaced).await?, EvacuationRecord::Recorded);
    Ok(())
}

/// The whole row as JSON text: equal before and after iff nothing wrote it.
async fn row_image(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(s)::TEXT FROM sandboxes s WHERE s.id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A v2 drain doesn't move a stopped sandbox: a stopped sandbox's disk the
/// node reports evacuated is never recorded, even with the disk ready and
/// stored since the stop, and the row isn't written. Stored unrecorded, it
/// keeps the drain from `drained`. A full snapshot reported for a row that
/// reads stopped and is still homed on the node isn't recorded either, with
/// its own reason; homed on another node, it has moved on and is.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_disk_evacuation_is_never_recorded() -> TestResult {
    use pplx_space_node_registration_store::drain_v2::StoredV2Unrecorded;
    use pplx_space_sbx_mgr_client::proto::ArtifactKind;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
    let id = sandbox(pool, "stopped", Some(node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let disk = Uuid::now_v7();
    catalog(pool, id, disk, "disk", "ready").await?;
    let before = row_image(pool, id).await?;
    let entry = |kind: ArtifactKind| DrainEvacuated {
        sandbox_id: id.to_string(),
        artifact_kind: kind as i32,
        artifact_id: disk.to_string(),
    };
    assert_eq!(
        record_v2_evacuated(pool, node, &entry(ArtifactKind::Disk)).await?,
        EvacuationRecord::NotYet(DISK_NOT_RECORDED.to_owned())
    );
    assert_eq!(row_image(pool, id).await?, before, "the row isn't written");
    // A stopped row reported with a full snapshot stays on the node.
    assert_eq!(
        record_v2_evacuated(pool, node, &entry(ArtifactKind::Full)).await?,
        EvacuationRecord::NotYet(
            pplx_space_sandbox_store::drain_terminate::evacuation_verdict::STOPPED_HELD.to_owned()
        )
    );
    let elsewhere = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 6, "deadline_at": 0}),
    )
    .await?;
    home(pool, id, Some(elsewhere)).await?;
    assert_eq!(
        record_v2_evacuated(pool, node, &entry(ArtifactKind::Full)).await?,
        EvacuationRecord::Recorded,
        "homed on another node, it has moved on"
    );
    home(pool, id, Some(node)).await?;
    record_v2_evacuated(pool, node, &entry(ArtifactKind::Unspecified))
        .await
        .expect_err("an unknown artifact kind is refused");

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
    assert!(record_v2_report(pool, node, 5, &unrecorded, &[], &[]).await?);
    assert!(
        !advance_v2_drained(pool, node, 5).await?,
        "an unrecorded disk keeps the drain unfinished"
    );
    Ok(())
}

/// An evacuation waits while the catalog doesn't hold its artifact ready, or
/// while the node's suspend isn't projected onto a row still on the node, or
/// while a running row has no execution bound to another node (one bound to
/// no node yet runs nowhere known), or while a row in a transient lifecycle
/// is homed on no other node; a sandbox a user woke on another node, or
/// deleted, has moved on.
#[tokio::test(flavor = "current_thread")]
async fn an_evacuation_waits_for_its_catalog_and_projection_and_skips_what_moved_on() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
    identity(pool, node, Some(INSTANCE)).await?;
    let elsewhere = NodeId::new();
    let artifact = Uuid::now_v7();

    let uploading = sandbox(pool, "suspended", None).await?;
    pin_full(pool, uploading, artifact).await?;
    catalog(pool, uploading, artifact, "full", "creating").await?;
    let unprojected = sandbox(pool, "started", Some(node)).await?;
    catalog(pool, unprojected, artifact, "full", "ready").await?;
    let woken = sandbox(pool, "started", Some(elsewhere)).await?;
    catalog(pool, woken, artifact, "full", "ready").await?;
    first_generation(pool, woken, &format!("pod-{woken}"), "space", "elsewhere").await?;
    let stale = sandbox(pool, "started", Some(elsewhere)).await?;
    catalog(pool, stale, artifact, "full", "ready").await?;
    let unbound = sandbox(pool, "started", None).await?;
    catalog(pool, unbound, artifact, "full", "ready").await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, state, k8s_node_name)
         VALUES ($1, 1, $2, 'space', 'creating', NULL)"
    ))
    .bind(unbound)
    .bind(format!("pod-{unbound}"))
    .execute(pool)
    .await?;
    let restoring = sandbox(pool, "restoring", None).await?;
    catalog(pool, restoring, artifact, "full", "ready").await?;
    let control = sandbox(pool, "suspended", None).await?;
    pin_full(pool, control, artifact).await?;
    catalog(pool, control, artifact, "full", "ready").await?;
    for (case, id, expected) in [
        ("uploading", uploading, "not yet"),
        ("unprojected", unprojected, "not yet"),
        ("woken elsewhere", woken, "recorded"),
        ("placed elsewhere, running nowhere", stale, "not yet"),
        (
            "running on an execution bound to no node",
            unbound,
            "not yet",
        ),
        ("restoring, placed nowhere", restoring, "not yet"),
        ("deleted", SandboxId::new(), "recorded"),
        ("control", control, "recorded"),
    ] {
        assert_eq!(read(pool, node, id, artifact).await?, expected, "{case}");
    }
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
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0}),
    )
    .await?;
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

    assert!(
        !record_v2_report(pool, node, 4, &report(&[]), &[], &[]).await?,
        "another generation's report"
    );
    assert!(!advance_v2_drained(pool, node, 5).await?, "no report");
    assert!(record_v2_report(pool, node, 5, &report(&["p"]), &[], &[]).await?);
    assert!(!advance_v2_drained(pool, node, 5).await?, "a pending entry");
    assert!(record_v2_report(pool, node, 5, &report(&[]), &[], &[]).await?);
    assert!(
        !advance_v2_drained(pool, node, 4).await?,
        "another generation's edge"
    );
    assert!(advance_v2_drained(pool, node, 5).await?);
    let row = node_row(pool, node).await?;
    let (phase, status) = (row.drain_phase, row.drain_status.ok_or("a status")?);
    assert_eq!(phase.as_deref(), Some("drained"));
    assert_eq!(
        status["generation"], 5,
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
    let status = serde_json::json!({"generation": 5, "deadline_at": 0});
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
    let cancel_status = &status;
    let cancel_moved_on = |moved_on: &'static str| async move {
        let node_id = v2_node(pool, None, cancel_status.clone()).await?;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let node = listed(pool, node_id).await?;
        sqlx::query(sqlx::AssertSqlSafe(moved_on))
            .bind(node_id)
            .execute(pool)
            .await?;
        TestResult::Ok(node)
    };
    for (case, moved_on) in [
        (
            "re-drained",
            "UPDATE nodes SET drain_phase = 'draining',
                              drain_status = '{\"generation\": 6, \"deadline_at\": 0}'::JSONB
              WHERE id = $1",
        ),
        (
            "replaced by a registration",
            "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement' WHERE node_id = $1",
        ),
    ] {
        let node = cancel_moved_on(moved_on).await?;
        assert!(
            !finish_v2_cancel_after_lift(pool, &node, uncordon).await?,
            "{case}"
        );
        assert!(!cleared(pool.clone(), node.id).await?, "{case}");
    }
    let still_draining = v2_node(pool, Some("draining"), status.clone()).await?;
    identity(pool, still_draining, Some(INSTANCE)).await?;
    let still_draining = listed(pool, still_draining).await?;
    assert!(!finish_v2_cancel_after_lift(pool, &still_draining, uncordon).await?);
    assert!(!cleared(pool.clone(), still_draining.id).await?);
    assert!(uncordoned.lock().unwrap().is_empty());

    let undrained = v2_node(pool, None, status.clone()).await?;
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
    let racing = v2_node(pool, None, status.clone()).await?;
    identity(pool, racing, Some(INSTANCE)).await?;
    let racing = listed(pool, racing).await?;
    let racing_id = racing.id;
    let moves_on = |_: String, _: Option<String>| async move {
        let mut conn = pool.acquire().await.map_err(|error| error.to_string())?;
        sqlx::query(sql!("SET lock_timeout = '2s'"))
            .execute(&mut *conn)
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(sql!(
            "UPDATE nodes SET drain_status = drain_status || '{\"generation\": 6}'::JSONB
              WHERE id = $1"
        ))
        .bind(racing_id)
        .execute(&mut *conn)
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
    let status = serde_json::json!({"generation": 5, "deadline_at": 0});
    let node_id = v2_node(pool, None, status).await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let node = listed(pool, node_id).await?;

    // The registration's transaction: it locks the node row first, then
    // writes the new UID, and holds both uncommitted.
    let mut registration = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM nodes WHERE id = $1 FOR UPDATE"))
        .bind(node_id)
        .execute(&mut *registration)
        .await?;
    sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement' WHERE node_id = $1"
    ))
    .bind(node_id)
    .execute(&mut *registration)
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

/// Register the worker's Kubernetes Node under UID `uid`, naming `instance`,
/// as an insert-only registration does (`manage_state: false`, no address): its
/// `node_k8s` row, with the `nodes` row and its drain as they are.
async fn identity(pool: &PgPool, node_id: NodeId, instance: Option<&str>) -> TestResult<String> {
    node_row(pool, node_id).await?;
    let name = format!("worker-{}.synthetic.internal", node_id.as_uuid().simple());
    let instance = instance
        .map(|instance| Ec2InstanceId::parse(instance).ok_or("a synthetic instance id"))
        .transpose()?;
    let registered = register_k8s_node(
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
    if !registered {
        return Err(format!("node {node_id} must gain its node_k8s row").into());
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

/// A drain under `generation` with a finished report, and anything else in
/// `extra`.
fn done(generation: i64, extra: serde_json::Value) -> serde_json::Value {
    let mut status = serde_json::json!({
        "generation": generation,
        "deadline_at": 0,
        "report": {"reported_at": 1, "evacuated_grew_at": 1},
    });
    if let (Some(status), Some(extra)) = (status.as_object_mut(), extra.as_object()) {
        status.extend(extra.clone());
    }
    status
}

/// A durable full snapshot of the row, taken now.
async fn durable(pool: &PgPool, id: SandboxId) -> TestResult {
    catalog(pool, id, Uuid::now_v7(), "full", "ready").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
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

/// The drained tick adds every row still naming its generation's `drained`
/// node that the terminate would release (suspended, durable, no restore or
/// activation in flight) to the drain's `evacuated_total`, writing no
/// sandbox row, the first one the node evicted before any report named it
/// evacuated. One a report already recorded isn't counted twice, and ids
/// already in the set stay, sorted. A v2 drain never moves a stopped
/// sandbox, so a stopped row isn't counted, even with its disk durable since
/// its stop; nor is a suspended row that isn't durable. The count takes no
/// row lock, so its write re-checks the row: a node of another generation,
/// or one that left `drained` (`:terminate` moved it on, or it was
/// undrained), has nothing written.
#[tokio::test(flavor = "current_thread")]
async fn the_drained_tick_counts_each_durable_suspended_row_once_and_writes_no_sandbox_row()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let recorded = SandboxId::new();
    let node_id = v2_node(
        pool,
        Some("drained"),
        done(
            7,
            serde_json::json!({"evacuated_total": [recorded.to_string()]}),
        ),
    )
    .await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    let unreported = sandbox(pool, "suspended", Some(node_id)).await?;
    durable(pool, unreported).await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, target_node_id, network_policy_generation
         ) VALUES ($1, '00000000-0000-0000-0000-000000000010', $2::UUID, 'suspended',
                   'on_node', 'k8s', $3, $3, 1)"
    ))
    .bind(recorded)
    .bind(ORG)
    .bind(node_id)
    .execute(pool)
    .await?;
    durable(pool, recorded).await?;
    let stopped = sandbox(pool, "stopped", Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(stopped)
    .execute(pool)
    .await?;
    catalog(pool, stopped, Uuid::now_v7(), "disk", "ready").await?;
    // Suspended on the node with no ready snapshot: only durability keeps it
    // out of the count.
    let not_durable = sandbox(pool, "suspended", Some(node_id)).await?;
    let images = |ids: Vec<SandboxId>| async move {
        let mut images = Vec::new();
        for id in ids {
            images.push(row_image(pool, id).await?);
        }
        TestResult::Ok(images)
    };
    let all = vec![unreported, recorded, stopped, not_durable];
    let before = images(all.clone()).await?;

    let total = || async {
        let (_, _, status, _) = columns(pool, node_id).await?;
        let status = StoredV2Status::from_column(status.as_ref())?.ok_or("status")?;
        TestResult::Ok(status.evacuated_total)
    };
    let mut counted = count_v2_drained_evacuations(pool, node_id, 7).await?;
    counted.sort();
    let mut durable_rows = vec![unreported, recorded];
    durable_rows.sort();
    assert_eq!(counted, durable_rows);
    let mut expected: Vec<String> = durable_rows.iter().map(ToString::to_string).collect();
    expected.sort();
    assert_eq!(total().await?, expected, "each durable row counted once");
    assert_eq!(
        images(all.clone()).await?,
        before,
        "a sandbox row was written"
    );

    count_v2_drained_evacuations(pool, node_id, 7).await?;
    assert_eq!(total().await?, expected, "counted again, added nothing");
    for (generation, phase) in [(8, Some("drained")), (7, Some("terminating")), (7, None)] {
        let other = v2_node(pool, phase, done(7, serde_json::json!({}))).await?;
        let row = sandbox(pool, "suspended", Some(other)).await?;
        durable(pool, row).await?;
        let before = columns(pool, other).await?;
        count_v2_drained_evacuations(pool, other, generation).await?;
        assert_eq!(
            columns(pool, other).await?,
            before,
            "{phase:?} under {generation}: nothing written"
        );
    }
    Ok(())
}

/// The terminate transaction fences only its generation's unfenced
/// `terminating` node with a recorded instance, after its reference
/// cleanup: the durably suspended rows naming it released, their executions
/// retired, and counted in `evacuated_total`, though no drained tick ran
/// before the terminate. A row or execution that still names it holds the
/// fence, recorded in `drain_last_error`, while the cleanup it ran commits,
/// its count included.
#[tokio::test(flavor = "current_thread")]
async fn the_terminate_transaction_fences_only_an_empty_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for case in [
        "fenced",
        "released then fenced",
        "another generation",
        "already fenced",
        "drained",
        "no instance",
        "held by a row",
        "held by a stopped row",
        "held by an execution",
    ] {
        let (phase, status) = match case {
            "already fenced" => (
                "terminating",
                done(
                    7,
                    serde_json::json!({"terminate_instance": "i-0000000000000e0e0"}),
                ),
            ),
            "drained" => ("drained", done(7, serde_json::json!({}))),
            _ => ("terminating", done(7, serde_json::json!({}))),
        };
        let node_id = v2_node(pool, Some(phase), status.clone()).await?;
        let name = identity(pool, node_id, (case != "no instance").then_some(INSTANCE)).await?;
        let generation = if case == "another generation" { 8 } else { 7 };
        let mut releasable = None;
        let mut holder = None;
        match case {
            "released then fenced" | "held by a row" => {
                let id = sandbox(pool, "suspended", Some(node_id)).await?;
                durable(pool, id).await?;
                releasable = Some(id);
                if case == "held by a row" {
                    holder = Some(sandbox(pool, "suspended", Some(node_id)).await?);
                }
            }
            "held by a stopped row" => {
                holder = Some(sandbox(pool, "stopped", Some(node_id)).await?);
            }
            "held by an execution" => {
                let id = sandbox(pool, "started", None).await?;
                first_generation(pool, id, "space-sbx-synthetic", "sandboxes", &name).await?;
                holder = Some(id);
            }
            _ => {}
        }
        let fence = fence_v2_node(pool, node_id, generation).await?;
        let (_, _, stored, last_error) = columns(pool, node_id).await?;
        let fenced = stored
            .as_ref()
            .and_then(|status| status.get("terminate_instance"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        match case {
            "fenced" | "released then fenced" => {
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
            "held by a row" | "held by a stopped row" | "held by an execution" => {
                let Fence::Held(held) = fence else {
                    panic!("{case}: {fence:?}");
                };
                let holder = holder.ok_or("holder")?;
                assert!(held.contains(&holder.to_string()), "{case}: {held}");
                assert_eq!(last_error.as_deref(), Some(held.as_str()), "{case}");
                assert_eq!(fenced, None, "{case}");
            }
            _ => {
                assert_eq!(fence, Fence::Moved, "{case}");
                assert_eq!(stored.as_ref(), Some(&status), "{case}");
            }
        }
        if let Some(id) = releasable {
            let (active, target) = homes(pool, id).await?;
            assert_eq!((active, target), (None, None), "{case}: released");
            let status = StoredV2Status::from_column(stored.as_ref())?.ok_or("status")?;
            assert_eq!(status.evacuated_total, [id.to_string()], "{case}: counted");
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
    let node_id = v2_node(
        pool,
        Some("terminating"),
        done(7, serde_json::json!({"terminate_instance": INSTANCE})),
    )
    .await?;
    identity(pool, node_id, Some(INSTANCE)).await?;
    assert!(!record_v2_dispatched(pool, node_id, 7, "i-0000000000000e0e0").await?);
    assert!(!record_v2_dispatched(pool, node_id, 8, INSTANCE).await?);
    assert!(record_v2_dispatched(pool, node_id, 7, INSTANCE).await?);
    assert!(!record_v2_dispatched(pool, node_id, 7, INSTANCE).await?);
    let node = listed(pool, node_id).await?;
    assert_eq!(node.fence.as_deref(), Some(INSTANCE));
    assert!(node.dispatched_at.is_some_and(|at| at > 0));

    let unfenced = v2_node(pool, Some("terminating"), done(7, serde_json::json!({}))).await?;
    assert!(!record_v2_dispatched(pool, unfenced, 7, INSTANCE).await?);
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
    for (case, phase, extra, generation, instance, records) in [
        (
            "fenced",
            Some("terminating"),
            serde_json::json!({"terminate_instance": INSTANCE}),
            7,
            INSTANCE,
            true,
        ),
        (
            "fenced, asked about another",
            Some("terminating"),
            serde_json::json!({"terminate_instance": OTHER}),
            7,
            INSTANCE,
            false,
        ),
        (
            "another instance",
            Some("terminating"),
            serde_json::json!({"terminate_instance": INSTANCE}),
            7,
            OTHER,
            false,
        ),
        (
            "another generation",
            Some("terminating"),
            serde_json::json!({"terminate_instance": INSTANCE}),
            8,
            INSTANCE,
            false,
        ),
        (
            "unfenced terminating",
            Some("terminating"),
            serde_json::json!({}),
            7,
            INSTANCE,
            true,
        ),
        (
            "draining",
            Some("draining"),
            serde_json::json!({}),
            7,
            INSTANCE,
            true,
        ),
        (
            "drained",
            Some("drained"),
            serde_json::json!({}),
            7,
            INSTANCE,
            true,
        ),
        (
            "a cancel pending",
            None,
            serde_json::json!({}),
            7,
            INSTANCE,
            true,
        ),
    ] {
        let status = done(7, extra);
        let node_id = v2_node(pool, phase, status.clone()).await?;
        identity(pool, node_id, Some(INSTANCE)).await?;
        assert_eq!(
            record_v2_terminated_observed(pool, node_id, generation, instance).await?,
            records,
            "{case}"
        );
        let stored = columns(pool, node_id).await?.2.ok_or("a status")?;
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
    let dispatched = || {
        done(
            7,
            serde_json::json!({
                "terminate_instance": INSTANCE,
                "dispatched_at": 1,
                "terminated_observed_at": 2,
            }),
        )
    };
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
        let status = match case {
            "unfenced" => done(7, serde_json::json!({})),
            "not dispatched" => done(
                7,
                serde_json::json!({"terminate_instance": INSTANCE, "terminated_observed_at": 2}),
            ),
            "terminated not recorded" => done(
                7,
                serde_json::json!({"terminate_instance": INSTANCE, "dispatched_at": 1}),
            ),
            "terminated recorded for another instance" | "terminated recorded for the fence" => {
                let about = if case.ends_with("the fence") {
                    INSTANCE
                } else {
                    "i-0000000000000e0e0"
                };
                done(
                    7,
                    serde_json::json!({
                        "terminate_instance": INSTANCE,
                        "dispatched_at": 1,
                        "terminated_observed_at": 2,
                        "terminated_observed_instance": about,
                    }),
                )
            }
            _ => dispatched(),
        };
        let node_id = v2_node(pool, Some("terminating"), status.clone()).await?;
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
            Some(sandbox(pool, "suspended", Some(node_id)).await?)
        } else {
            None
        };
        let mut node = listed(pool, node_id).await?;
        if case == "uid moved" {
            node.k8s_node_uid = Some("uid-before".to_owned());
        }
        let outcome = delete_v2_terminated(pool, &node, 7, INSTANCE).await?;
        let exists = admin_node::<Value, Value>(pool, node_id).await?.is_some();
        match case {
            "deleted" | "terminated recorded for the fence" => {
                assert_eq!(outcome, TerminatedDelete::Deleted, "{case}");
                assert!(!exists, "{case}");
                let tombstoned: bool = sqlx::query_scalar(sql!(
                    "SELECT EXISTS (SELECT 1 FROM node_k8s_tombstones WHERE node_id = $1)"
                ))
                .bind(node_id)
                .fetch_one(pool)
                .await?;
                assert!(!tombstoned);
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
    for (case, phase, fence, generation, read_phase, read_fence, clears) in [
        (
            "drained",
            Some("drained"),
            None,
            7,
            Some("drained"),
            None,
            true,
        ),
        ("cancel pending", None, None, 7, None, None, true),
        (
            "fenced",
            Some("terminating"),
            Some(INSTANCE),
            7,
            Some("terminating"),
            Some(INSTANCE),
            true,
        ),
        (
            "another generation",
            Some("drained"),
            None,
            8,
            Some("drained"),
            None,
            false,
        ),
        (
            "phase moved",
            Some("terminating"),
            None,
            7,
            Some("drained"),
            None,
            false,
        ),
        (
            "another fence",
            Some("terminating"),
            Some(OTHER),
            7,
            Some("terminating"),
            Some(INSTANCE),
            false,
        ),
        (
            "fenced since the tick read it",
            Some("terminating"),
            Some(INSTANCE),
            7,
            Some("terminating"),
            None,
            false,
        ),
        (
            "draining",
            Some("draining"),
            None,
            7,
            Some("draining"),
            None,
            true,
        ),
        (
            "draining, another generation",
            Some("draining"),
            None,
            8,
            Some("draining"),
            None,
            false,
        ),
    ] {
        let mut status = done(7, serde_json::json!({}));
        if let Some(fence) = fence {
            status["terminate_instance"] = serde_json::json!(fence);
        }
        let node_id = v2_node(pool, phase, status.clone()).await?;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let pinned = sandbox(pool, "started", Some(node_id)).await?;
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
    for (case, deadline_at, evacuate) in [
        ("ahead", Some(db_now + 600), false),
        ("passed", Some(db_now - 60), true),
        ("none", None, true),
    ] {
        let mut status = serde_json::json!({"generation": 5});
        if let Some(deadline_at) = deadline_at {
            status["deadline_at"] = serde_json::json!(deadline_at);
        }
        let node = v2_node(pool, Some("draining"), status).await?;
        let listed_node = listed(pool, node).await?;
        assert_eq!(listed_node.deadline_at, deadline_at, "{case}");
        assert_eq!(listed_node.evacuate, evacuate, "{case}");
        assert_eq!(listed_node.generation, Some(5), "{case}");
        assert!(
            (db_now..=db_now + 5).contains(&listed_node.db_now),
            "{case}"
        );
    }
    let report = serde_json::json!({
        "reported_at": 350,
        "evacuated_grew_at": 300,
        "evacuated": [{"sandbox_id": "e", "artifact_kind": "full", "artifact_id": "x"}],
        "pending": [{"sandbox_id": "p", "wait": "moving", "running": false, "since": 200}],
        "unrecorded": [{"sandbox_id": "a", "reason": "not projected", "since": 100}],
    });
    let node = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0, "report": report}),
    )
    .await?;
    let stored = listed(pool, node).await?.report.ok_or("a report")?;
    assert_eq!(stored.evacuated_grew_at, 300);
    assert_eq!(stored.unrecorded[0].since, 100);
    assert_eq!(stored.evacuated[0].sandbox_id, "e");
    let unreadable = v2_node(
        pool,
        Some("draining"),
        serde_json::json!({"generation": 5, "deadline_at": 0, "report": {"pending": 3}}),
    )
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
    let status = serde_json::json!({"generation": 5, "deadline_at": 0});

    let current = v2_node(pool, Some("draining"), status.clone()).await?;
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
            "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement' WHERE node_id = $1",
        ),
        (
            "instance corrected",
            Some("draining"),
            "UPDATE node_k8s SET instance_id = 'i-0000000000000f0f0' WHERE node_id = $1",
        ),
        (
            "another generation",
            Some("draining"),
            "UPDATE nodes SET drain_status = drain_status || '{\"generation\": 6}'::JSONB
              WHERE id = $1",
        ),
        (
            "drain cleared",
            Some("draining"),
            "UPDATE nodes SET drain_phase = NULL, drain_engine = NULL, drain_status = NULL
              WHERE id = $1",
        ),
        (
            "listed draining, then undrained",
            Some("draining"),
            "UPDATE nodes SET drain_phase = NULL WHERE id = $1",
        ),
        (
            "cancel, replaced by a registration",
            None,
            "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement' WHERE node_id = $1",
        ),
    ] {
        let node_id = v2_node(pool, phase, status.clone()).await?;
        identity(pool, node_id, Some(INSTANCE)).await?;
        let node = listed(pool, node_id).await?;
        sqlx::query(sqlx::AssertSqlSafe(moved_on))
            .bind(node_id)
            .execute(pool)
            .await?;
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
