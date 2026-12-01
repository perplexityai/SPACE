//! Route test for `GET /runtime-environments/population`: which record
//! binds each sandbox, on each substrate.

use super::*;
use pplx_space_node_model::NodeRole;
use pplx_space_sandbox_store::action_stamp::ActionStamp;

use crate::routes::admin::test_fixtures::seed_k8s_node;

#[tokio::test(flavor = "current_thread")]
async fn population_counts_each_sandbox_by_the_record_it_runs_from() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    h.set_default(e1).await;
    let node = NodeId::new();
    seed_k8s_node(&h.db.pool, node, "127.0.0.1", NodeRole::Worker).await?;
    // A Direct node for the Direct sandboxes, and a Kubernetes node a forced
    // drain evacuates.
    let direct_node = NodeId::new();
    seed_node(
        &h.db.pool,
        direct_node,
        "127.0.0.2",
        NodeRole::Worker,
        SubstrateKind::Space,
        "ready",
    )
    .await?;
    let draining_node = NodeId::new();
    seed_k8s_node(&h.db.pool, draining_node, "127.0.0.3", NodeRole::Worker).await?;

    // Running on E1, as its node reports.
    let started = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, started, node, Some(metadata(Some(e1)))).await?;
    // Legacy: observed, but the record carries no environment.
    let legacy = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, legacy, node, Some(metadata(None))).await?;
    stamp(&h.db.pool, legacy, ActionStamp::Stop).await?;
    // Pre-metadata observation: no metadata at all, still a record.
    let pre_metadata = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, pre_metadata, node, None).await?;
    stamp(&h.db.pool, pre_metadata, ActionStamp::Pause).await?;
    // Not reported by its node yet.
    insert_creating(&h.db.pool, SubstrateKind::Kubernetes).await?;
    // Suspended with no artifact marker: the newest ready snapshot with a
    // storage location decides (E0), not an older one, a newer one with no
    // location, one still uploading, or a stale observation left behind.
    let suspended = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, suspended, node, Some(metadata(Some(e1)))).await?;
    finalize_suspended(&h.db.pool, suspended).await?;
    for (snapshot, environment) in [
        (("ready", Some("suspend"), 300, true), e1),
        (("ready", None, 200, true), e0),
        (("ready", Some("suspend"), 100, false), e1),
        (("creating", Some("suspend"), 10, true), e1),
    ] {
        insert_snapshot(
            &h.db.pool,
            suspended,
            snapshot,
            Some(metadata(Some(environment))),
        )
        .await?;
    }
    // Marked: restore uses the snapshot holding the current local artifact
    // (E0), even with a newer ready one (E1) beside it.
    let marked = suspended_sandbox(&h.db.pool, node).await?;
    let artifact = insert_snapshot(
        &h.db.pool,
        marked,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    insert_snapshot(
        &h.db.pool,
        marked,
        ("ready", Some("suspend"), 10, true),
        Some(metadata(Some(e1))),
    )
    .await?;
    mark_current_artifact(
        &h.db.pool,
        marked,
        artifact.ok_or("the snapshot has no local artifact")?,
    )
    .await?;
    // Marked, but the marked snapshot's location is gone (orphaned, which
    // detaches it): restore has no source, so its environment can't be told.
    let orphaned = suspended_sandbox(&h.db.pool, node).await?;
    let artifact = insert_snapshot(
        &h.db.pool,
        orphaned,
        ("ready", Some("suspend"), 300, false),
        Some(metadata(Some(e1))),
    )
    .await?;
    mark_current_artifact(
        &h.db.pool,
        orphaned,
        artifact.ok_or("the snapshot has no local artifact")?,
    )
    .await?;
    // Unmarked, with only a snapshot from before its last placement: a
    // previous cycle's bytes, which restore won't use.
    let stale_cycle = suspended_sandbox(&h.db.pool, node).await?;
    insert_snapshot(
        &h.db.pool,
        stale_cycle,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e1))),
    )
    .await?;
    placed_a_minute_ago(&h.db.pool, stale_cycle).await?;
    // Restoring: bound by the snapshot a retry restores from (E0), the newest
    // from before the restore began, not by one a failed branch published
    // since (E1) or by the observation its node published before the suspend.
    let restoring = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, restoring, node, Some(metadata(Some(e1)))).await?;
    finalize_suspended(&h.db.pool, restoring).await?;
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &h.db.pool,
        restoring,
        3600,
        Uuid::now_v7(),
        0,
        None,
    )
    .await?
    .ok_or("the user restore was not claimed")?;
    lifecycle_changed_100_seconds_ago(&h.db.pool, restoring).await?;
    for (snapshot, environment) in [
        (("ready", Some("suspend"), 300, true), e0),
        (("ready", Some("suspend"), 50, true), e1),
    ] {
        insert_snapshot(
            &h.db.pool,
            restoring,
            snapshot,
            Some(metadata(Some(environment))),
        )
        .await?;
    }
    // Evacuated by a node drain: restore takes the newest full snapshot (E1),
    // even though it predates the last placement.
    pplx_space_node_registration_store::drain_write::update_drain_columns(
        &h.db.pool,
        draining_node,
        pplx_space_node_registration_store::drain_write::DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(pplx_space_node_model::NodeDrainMode::Forced),
        },
    )
    .await?
    .then_some(())
    .ok_or("the node's drain was not started")?;
    let evacuated = evacuated_sandbox(&h.db.pool, draining_node).await?;
    insert_snapshot(
        &h.db.pool,
        evacuated,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e1))),
    )
    .await?;
    placed_a_minute_ago(&h.db.pool, evacuated).await?;
    // Restoring under an evacuation: the newest full snapshot decides (E0),
    // not the pre-restore source a retry would use (E1).
    let evacuating = evacuated_sandbox(&h.db.pool, draining_node).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        &h.db.pool, evacuating, 0, 0, None,
    )
    .await?
    .ok_or("the evacuation restore was not claimed")?;
    lifecycle_changed_100_seconds_ago(&h.db.pool, evacuating).await?;
    for (snapshot, environment) in [
        (("ready", Some("suspend"), 300, true), e1),
        (("ready", Some("suspend"), 50, true), e0),
    ] {
        insert_snapshot(
            &h.db.pool,
            evacuating,
            snapshot,
            Some(metadata(Some(environment))),
        )
        .await?;
    }
    // Direct restores from its source node's artifact: the newest full
    // snapshot in any upload state decides (E0), even over an older ready one.
    let direct = create_started_on(&h.db.pool, SubstrateKind::Space, direct_node).await?;
    stamp(&h.db.pool, direct, ActionStamp::Suspend).await?;
    for (snapshot, environment) in [
        (("ready", Some("suspend"), 300, true), e1),
        (("failed", Some("suspend"), 10, false), e0),
    ] {
        insert_snapshot(
            &h.db.pool,
            direct,
            snapshot,
            Some(metadata(Some(environment))),
        )
        .await?;
    }
    // A Direct retry uses the pre-restore source (E0), not a later attempt.
    let direct_restoring = create_started_on(&h.db.pool, SubstrateKind::Space, direct_node).await?;
    stamp(&h.db.pool, direct_restoring, ActionStamp::Suspend).await?;
    pplx_space_sandbox_store::direct::claim_restore_lease(
        &h.db.pool,
        direct_restoring,
        3600,
        Uuid::now_v7(),
    )
    .await?
    .ok_or("the Direct restore lease was not claimed")?;
    lifecycle_changed_100_seconds_ago(&h.db.pool, direct_restoring).await?;
    for (snapshot, environment) in [
        (("creating", Some("suspend"), 300, false), e0),
        (("ready", Some("suspend"), 50, true), e1),
    ] {
        insert_snapshot(
            &h.db.pool,
            direct_restoring,
            snapshot,
            Some(metadata(Some(environment))),
        )
        .await?;
    }
    // Failed with a durable suspend snapshot: the repair loop can revert it,
    // so it can run again, restored from that snapshot (E0) rather than as its
    // last observation (E1) says. Failed with nothing to revert to can't.
    let repairable =
        failed_and_written_off(&h.db.pool, node, None, Some(metadata(Some(e1)))).await?;
    insert_snapshot(
        &h.db.pool,
        repairable,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    // Its observation predates the failure, so it's no evidence: unrecorded.
    failed_and_written_off(&h.db.pool, node, None, Some(metadata(Some(e1)))).await?;
    // Its node reported it live (E1) after the failure, then the node was
    // written off: that last observation is still evidence, so it's bound by
    // it and can run. A durable snapshot (E0) beside it doesn't decide: the
    // VM may still be running.
    let live = create_started_sandbox(&h.db.pool, node).await?;
    publish_failed(&h.db.pool, live, node, None, Some(metadata(Some(e1)))).await?;
    publish_running(&h.db.pool, live, node, Some(metadata(Some(e1)))).await?;
    write_off(&h.db.pool, node, live).await?;
    insert_snapshot(
        &h.db.pool,
        live,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    // Observed as failed but with a pid: the repair loop reads that as live,
    // so it's bound by the observation (E1) and can run.
    failed_and_written_off(&h.db.pool, node, Some(4242), Some(metadata(Some(e1)))).await?;
    // No observation, but an execution still active: may be running, on an
    // environment nothing here records, so unrecorded and it can run.
    let live_execution = create_failed(&h.db.pool, SubstrateKind::Kubernetes).await?;
    insert_snapshot(
        &h.db.pool,
        live_execution,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        &h.db.pool,
        live_execution,
        1,
        "synthetic-pod",
        "synthetic",
    )
    .await?
    .ok_or("the sandbox already has an execution")?;
    // Direct runs no repair loop, so a durable snapshot doesn't bring it back.
    let direct_failed = create_failed(&h.db.pool, SubstrateKind::Space).await?;
    insert_snapshot(
        &h.db.pool,
        direct_failed,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    // Repairable with a marker no backup holds: repair clears the marker and
    // restores from the eligible snapshot (E0).
    let stale_marker = create_failed(&h.db.pool, SubstrateKind::Kubernetes).await?;
    insert_snapshot(
        &h.db.pool,
        stale_marker,
        ("ready", Some("suspend"), 300, true),
        Some(metadata(Some(e0))),
    )
    .await?;
    mark_current_artifact(&h.db.pool, stale_marker, Uuid::now_v7()).await?;
    // Repairable, but its snapshot predates recorded metadata: the snapshot
    // still decides, as unbound, not the observation (E0) left beside it.
    let legacy_snapshot =
        failed_and_written_off(&h.db.pool, node, None, Some(metadata(Some(e0)))).await?;
    insert_snapshot(
        &h.db.pool,
        legacy_snapshot,
        ("ready", Some("suspend"), 300, true),
        None,
    )
    .await?;
    // Quarantined can be recovered, so it can run; it's bound by the
    // observation of the execution that recovery would resume (E1).
    let quarantined = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(&h.db.pool, quarantined, node, Some(metadata(Some(e1)))).await?;
    let held = pplx_space_sandbox_store::ingest::mark_published_quarantined(
        &h.db.pool,
        node,
        json!([{"sandbox_id": quarantined, "from_lifecycle": "started"}]),
    )
    .await?;
    if held != [quarantined] {
        return Err("the node's quarantine hold was not projected".into());
    }
    // Mid-delete: reported, but it doesn't run again.
    let deleting = create_started_sandbox(&h.db.pool, node).await?;
    let mut tx = h.db.pool.begin().await?;
    pplx_space_sandbox_store::delete::mark_deleting(&mut *tx, deleting).await?;
    tx.commit().await?;
    // Metadata that isn't an object: unreadable, not legacy, though it has
    // no `environment` key to read.
    let malformed = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(
        &h.db.pool,
        malformed,
        node,
        Some(json!(["not", "metadata"])),
    )
    .await?;
    // An explicit null environment is unbound, as an absent one is.
    let null_environment = create_started_sandbox(&h.db.pool, node).await?;
    publish_running(
        &h.db.pool,
        null_environment,
        node,
        Some(json!({"environment": null})),
    )
    .await?;
    // A deletion tombstone isn't work: a Direct sandbox its node's complete
    // census omitted, which the census prune leaves unplaced, with that
    // node's observation of it removed.
    let tombstone = create_started_on(&h.db.pool, SubstrateKind::Space, direct_node).await?;
    let mut tx = h.db.pool.begin().await?;
    pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
        &mut *tx,
        direct_node,
        &[tombstone],
        pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
    )
    .await?;
    tx.commit().await?;

    insert_template_release(&h.db.pool, "bound", Some(metadata(Some(e1)))).await?;
    insert_template_release(&h.db.pool, "bound", Some(metadata(Some(e1)))).await?;
    insert_template_release(&h.db.pool, "legacy", None).await?;
    insert_template_release(&h.db.pool, "unreadable", Some(json!(["not", "metadata"]))).await?;

    let (status, body) = h.get("/admin/api/v1/runtime-environments/population").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "generation": 1,
            "environments": [
                {
                    "environment_ref": e0.to_string(),
                    "state": null,
                    "is_default": false,
                    "sandboxes": 8,
                    "sandboxes_by_lifecycle": {"failed": 2, "restoring": 3, "suspended": 3},
                    "sandboxes_not_runnable": 0,
                    "template_releases": 0, "template_releases_in_use": 0,
                },
                {
                    "environment_ref": e1.to_string(),
                    "state": "allowed",
                    "is_default": true,
                    "sandboxes": 5,
                    "sandboxes_by_lifecycle": {"failed": 2, "quarantined": 1, "started": 1, "suspended": 1},
                    "sandboxes_not_runnable": 0,
                    "template_releases": 2, "template_releases_in_use": 0,
                },
            ],
            "unbound": {
                "sandboxes": 4,
                "sandboxes_by_lifecycle": {"failed": 1, "paused": 1, "started": 1, "stopped": 1},
                    "sandboxes_not_runnable": 0,
                "template_releases": 1, "template_releases_in_use": 0,
            },
            "unrecorded": {
                "sandboxes": 7,
                "sandboxes_by_lifecycle": {"creating": 1, "deleting": 1, "failed": 3, "suspended": 2},
                    "sandboxes_not_runnable": 3,
                "template_releases": 0, "template_releases_in_use": 0,
            },
            "invalid": {"sandboxes": 1, "sandboxes_by_lifecycle": {"started": 1},
                    "sandboxes_not_runnable": 0, "template_releases": 1, "template_releases_in_use": 0},
        })
    );
    Ok(())
}

/// A Kubernetes sandbox created and started on `node`, then reported
/// suspended there.
async fn suspended_sandbox(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    let sandbox_id = create_started_sandbox(pool, node).await?;
    finalize_suspended(pool, sandbox_id).await?;
    Ok(sandbox_id)
}

/// Finalize `sandbox_id` as `suspended`, as a node's suspended report does:
/// the row is left unplaced, with its marker kept.
async fn finalize_suspended(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(
        &mut *tx,
        &[
            pplx_space_sandbox_store::ingest::SuspendedFinalizationCandidate {
                sandbox_id,
                clear_marker: false,
                published_artifact: None,
                published_execution_identity: None,
            },
        ],
    )
    .await?;
    tx.commit().await?;
    if finalized.len() != 1 {
        return Err(format!("sandbox {sandbox_id} was not finalized suspended").into());
    }
    Ok(())
}

/// A Kubernetes sandbox started on force-draining `node` and suspended by
/// the drain's evacuation, which marks it to restore as `started`.
async fn evacuated_sandbox(pool: &PgPool, node: NodeId) -> TestResult<SandboxId> {
    use pplx_space_sandbox_store::drain::{claim_evacuation_suspend, commit_evacuation_suspend};

    let sandbox_id = create_started_sandbox(pool, node).await?;
    if !claim_evacuation_suspend(
        pool,
        sandbox_id,
        node,
        pplx_space_sandbox_model::SandboxLifecycle::Started,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}: the evacuation claim was refused").into());
    }
    commit_evacuation_suspend(pool, sandbox_id).await?;
    Ok(sandbox_id)
}

/// `node`'s report that `sandbox_id` failed: its publication of the failure,
/// with `pid`, and the projection that moves the row `failed`.
async fn publish_failed(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node: NodeId,
    pid: Option<i32>,
    execution_metadata: Option<Value>,
) -> TestResult {
    publish(pool, sandbox_id, node, "failed", pid, execution_metadata).await?;
    let failed = pplx_space_sandbox_store::ingest::mark_published_failed(
        pool,
        node,
        json!([{"sandbox_id": sandbox_id, "published_lifecycle": "failed"}]),
    )
    .await?;
    if failed.len() != 1 {
        return Err(
            format!("sandbox {sandbox_id}: the published failure was not projected").into(),
        );
    }
    Ok(())
}

/// Write `sandbox_id` off with its gone `node`, as the controller does after
/// its lost flip: the placement is released and the last observation stays.
async fn write_off(pool: &PgPool, node: NodeId, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::lost::write_off_lost_sandboxes(&mut *tx, node, &[sandbox_id]).await?;
    tx.commit().await?;
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the written-off sandbox is gone")?;
    if row.active_node_id.is_some() {
        return Err(format!("sandbox {sandbox_id}: the write-off kept its node").into());
    }
    Ok(())
}

/// A Kubernetes sandbox started on `node`, reported failed there (with
/// `pid`), then written off with its node as lost, which releases its
/// placement: its last observation stays behind.
async fn failed_and_written_off(
    pool: &PgPool,
    node: NodeId,
    pid: Option<i32>,
    execution_metadata: Option<Value>,
) -> TestResult<SandboxId> {
    let sandbox_id = create_started_sandbox(pool, node).await?;
    publish_failed(pool, sandbox_id, node, pid, execution_metadata).await?;
    write_off(pool, node, sandbox_id).await?;
    Ok(sandbox_id)
}

/// A `substrate` sandbox whose create failed: `failed` and unplaced.
async fn create_failed(pool: &PgPool, substrate: SubstrateKind) -> TestResult<SandboxId> {
    let sandbox_id = insert_creating(pool, substrate).await?;
    finalize_create(pool, sandbox_id, "failed", "unplaced", None).await?;
    Ok(sandbox_id)
}

/// Move `sandbox_id`'s last placement a minute into the past. No writer
/// stamps a past placement, and the population read compares it with
/// snapshot ages.
async fn placed_a_minute_ago(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let moved = sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 minute' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if moved != 1 {
        return Err(format!("sandbox {sandbox_id} is gone").into());
    }
    Ok(())
}

/// Move `sandbox_id`'s last lifecycle change 100 seconds into the past, so a
/// restore began between two snapshots. The lifecycle trigger stamps the
/// change's own time, and the population read compares it with snapshot
/// ages.
async fn lifecycle_changed_100_seconds_ago(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let moved = sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '100 seconds' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if moved != 1 {
        return Err(format!("sandbox {sandbox_id} is gone").into());
    }
    Ok(())
}
