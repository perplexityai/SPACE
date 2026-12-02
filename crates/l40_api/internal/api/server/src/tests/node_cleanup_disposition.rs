//! `CheckNodeCleanupDisposition` for abandoned remote restores: `DROP` only
//! when the sandbox is deleted or failed, runs on another registered node, or
//! a wake would restore it from a remote snapshot now; `KEEP` otherwise.

use super::*;

use super::execution_currency::{insert_execution_on, seed_sandbox_on_named_nodes};
use crate::proto::{
    AbandonedRemoteRestoreCandidate, CheckNodeCleanupDispositionRequest, NodeCleanupCandidate,
    NodeCleanupDisposition, node_cleanup_candidate,
};
use pplx_space_sandbox_store::k8s_executions;

/// An abandoned remote restore of `sandbox_id` that loaded `snapshot_id`,
/// named `candidate_id`.
fn abandoned_restore(
    candidate_id: &str,
    sandbox_id: impl ToString,
    snapshot_id: impl ToString,
) -> NodeCleanupCandidate {
    NodeCleanupCandidate {
        candidate_id: candidate_id.to_string(),
        sandbox_id: sandbox_id.to_string(),
        kind: Some(node_cleanup_candidate::Kind::AbandonedRemoteRestore(
            AbandonedRemoteRestoreCandidate {
                snapshot_id: snapshot_id.to_string(),
            },
        )),
    }
}

/// Ask from `node_ip` about `candidates`, returning each decision in order.
async fn ask(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    candidates: Vec<NodeCleanupCandidate>,
) -> Result<Vec<(String, NodeCleanupDisposition)>, tonic::Status> {
    Ok(service
        .check_node_cleanup_disposition(request_from_node(
            CheckNodeCleanupDispositionRequest { candidates },
            node_ip,
        ))
        .await?
        .into_inner()
        .decisions
        .into_iter()
        .map(|decision| {
            let disposition = decision.disposition();
            (decision.candidate_id, disposition)
        })
        .collect())
}

/// The one decision for one candidate asked from `node_ip`.
async fn disposition(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    candidate: NodeCleanupCandidate,
) -> TestResult<NodeCleanupDisposition> {
    let candidate_id = candidate.candidate_id.clone();
    let decisions = ask(service, node_ip, vec![candidate]).await?;
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(decisions[0].0, candidate_id);
    Ok(decisions[0].1)
}

/// Another sandbox started on the node registered at `node_ip`.
async fn another_sandbox_at(
    pool: &sqlx::PgPool,
    node_ip: std::net::IpAddr,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let node_id = super::backup_generation_fence::node_at(pool, node_ip).await?;
    seed_active_k8s_sandbox(pool, sandbox_id, node_id).await?;
    Ok(sandbox_id)
}

/// A ready full snapshot of `sandbox_id` with no artifact identity, taken now.
async fn ready_snapshot(
    service: &ClusterApiService,
    sandbox_id: SandboxId,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    seed_suspend_snapshot(service, sandbox_id, snapshot_id).await?;
    snapshot_store::upload::finalize_attempt(
        &service.db,
        snapshot_id,
        SnapshotState::Ready,
        Some(1),
        None,
    )
    .await?
    .ok_or("the snapshot was not creating")?;
    Ok(snapshot_id)
}

/// Started `sandbox_id`, running on `worker-a`, suspended with no artifact
/// identity after `snapshot_id` was taken: the source of the restore that
/// failed on `worker-a`.
async fn suspend_after_snapshot(
    fixture: &ClusterFixture,
    sandbox_id: SandboxId,
) -> TestResult<SnapshotId> {
    let pool = &fixture.db.pool;
    insert_execution_on(pool, sandbox_id, 1, true, "worker-a").await?;
    k8s_executions::retire::finish_generation(pool, sandbox_id, 1, "suspended")
        .await?
        .then_some(())
        .ok_or("the running execution was not retired")?;
    suspend_sandbox(pool, sandbox_id).await?;
    ready_snapshot(&fixture.service, sandbox_id).await
}

/// The required regression. A restore of a markerless sandbox failed on
/// `worker-a` with abandoned-restore retirement off, so its execution stays
/// active there, and the row was then re-placed on `worker-b`. The
/// re-placement makes the snapshot the restore loaded stale for a wake, so no
/// wake has a remote source, and nothing runs on `worker-b`: `worker-a` keeps
/// its leftover despite the new placement. Once a fresh snapshot exists, a
/// wake has a remote source and the leftover drops.
#[tokio::test(flavor = "current_thread")]
async fn a_replaced_markerless_restore_with_no_wake_source_keeps() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, worker_a, _) = seed_sandbox_on_named_nodes(pool).await?;
    let loaded = suspend_after_snapshot(&fixture, sandbox_id).await?;
    assert_eq!(
        disposition(
            &fixture.service,
            worker_a,
            abandoned_restore("fresh", sandbox_id, loaded)
        )
        .await?,
        NodeCleanupDisposition::Drop,
        "a placement-fresh snapshot is a wake's remote source"
    );

    // The restore's execution, left active on `worker-a` by the failed
    // restore with retirement off.
    let pod_name = format!("space-sbx-{}-g2", sandbox_id.as_uuid().simple());
    k8s_executions::claim::insert_creating_claim(pool, sandbox_id, 2, &pod_name, "space")
        .await?
        .ok_or("the restore's execution claim conflicted")?;
    k8s_executions::materialize::record_node_name(pool, sandbox_id, "worker-a").await?;
    // Re-placed on `worker-b`.
    let worker_b = super::backup_generation_fence::node_at(
        pool,
        std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 41)),
    )
    .await?;
    move_sandbox_to(pool, sandbox_id, worker_b).await?;
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?;
    assert_eq!(
        (row.lifecycle.as_str(), row.active_node_id),
        ("suspended", Some(worker_b)),
        "the row is re-placed on worker-b and nothing restored it"
    );

    assert_eq!(
        disposition(
            &fixture.service,
            worker_a,
            abandoned_restore("replaced", sandbox_id, loaded)
        )
        .await?,
        NodeCleanupDisposition::Keep
    );

    ready_snapshot(&fixture.service, sandbox_id).await?;
    assert_eq!(
        disposition(
            &fixture.service,
            worker_a,
            abandoned_restore("resnapshotted", sandbox_id, loaded)
        )
        .await?,
        NodeCleanupDisposition::Drop,
        "a snapshot taken after the re-placement is a wake's remote source"
    );
    Ok(())
}

/// A deleted or failed sandbox's leftover drops, even with no wake source.
#[tokio::test(flavor = "current_thread")]
async fn a_deleted_or_failed_sandbox_drops() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (first, worker_a, _) = seed_sandbox_on_named_nodes(pool).await?;
    let second = another_sandbox_at(pool, worker_a).await?;
    for (sandbox_id, terminal) in [(first, "deleted"), (second, "failed")] {
        let snapshot_id = ready_snapshot(&fixture.service, sandbox_id).await?;
        assert_eq!(
            disposition(
                &fixture.service,
                worker_a,
                abandoned_restore(terminal, sandbox_id, snapshot_id)
            )
            .await?,
            NodeCleanupDisposition::Keep,
            "a started sandbox with nothing running has no wake source"
        );
        sqlx::query("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1")
            .bind(sandbox_id)
            .bind(terminal)
            .execute(pool)
            .await?;
        assert_eq!(
            disposition(
                &fixture.service,
                worker_a,
                abandoned_restore(terminal, sandbox_id, snapshot_id)
            )
            .await?,
            NodeCleanupDisposition::Drop,
            "{terminal}"
        );
    }
    Ok(())
}

/// A sandbox running on `worker-a` drops `worker-b`'s leftover, and keeps
/// `worker-a`'s own: a node's record of a failed restore of a sandbox that
/// runs there is wrong somewhere. An execution that hasn't reached a running
/// pod proves nothing.
#[tokio::test(flavor = "current_thread")]
async fn an_execution_running_elsewhere_drops_and_on_the_caller_keeps() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, worker_a, worker_b) = seed_sandbox_on_named_nodes(pool).await?;
    let snapshot_id = ready_snapshot(&fixture.service, sandbox_id).await?;
    let candidate = || abandoned_restore("leftover", sandbox_id, snapshot_id);

    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    k8s_executions::claim::insert_creating_claim(pool, sandbox_id, 1, &pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    k8s_executions::materialize::record_node_name(pool, sandbox_id, "worker-a").await?;
    assert_eq!(
        disposition(&fixture.service, worker_b, candidate()).await?,
        NodeCleanupDisposition::Keep,
        "a claimed execution with no pod runs nothing"
    );
    k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        1,
        Some("leftover-pod-uid"),
        None,
    )
    .await?
    .then_some(())
    .ok_or("the pod was not recorded")?;
    assert_eq!(
        disposition(&fixture.service, worker_b, candidate()).await?,
        NodeCleanupDisposition::Keep,
        "a pod that isn't serving yet runs nothing"
    );

    k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        1,
        Some("leftover-pod-uid"),
        Some("10.80.0.40"),
    )
    .await?
    .then_some(())
    .ok_or("the pod was not recorded")?;
    assert_eq!(
        disposition(&fixture.service, worker_b, candidate()).await?,
        NodeCleanupDisposition::Drop
    );
    assert_eq!(
        disposition(&fixture.service, worker_a, candidate()).await?,
        NodeCleanupDisposition::Keep
    );

    // The row names `worker-b` while the pod runs on `worker-a`: the two
    // disagree, so neither proves where the sandbox runs.
    let worker_b_id = super::backup_generation_fence::node_at(pool, worker_b).await?;
    sqlx::query("UPDATE sandboxes SET active_node_id = $2 WHERE id = $1")
        .bind(sandbox_id)
        .bind(worker_b_id)
        .execute(pool)
        .await?;
    assert_eq!(
        disposition(&fixture.service, worker_b, candidate()).await?,
        NodeCleanupDisposition::Keep
    );
    Ok(())
}

/// A deleted sandbox started on `node_ip`, and a ready full snapshot of it:
/// a leftover of it drops unless something else about the candidate keeps
/// it.
async fn deleted_sandbox_at(
    fixture: &ClusterFixture,
    node_ip: std::net::IpAddr,
) -> TestResult<(SandboxId, SnapshotId)> {
    let pool = &fixture.db.pool;
    let sandbox_id = another_sandbox_at(pool, node_ip).await?;
    let snapshot_id = ready_snapshot(&fixture.service, sandbox_id).await?;
    sqlx::query("UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1")
        .bind(sandbox_id)
        .execute(pool)
        .await?;
    Ok((sandbox_id, snapshot_id))
}

/// A candidate the server can't tie to one sandbox and its snapshot keeps,
/// even for a deleted sandbox: malformed ids, no kind, an empty candidate
/// id, a snapshot of another sandbox, a disk snapshot or none at all, and a
/// candidate id or
/// sandbox named twice. Each still gets its decision.
#[tokio::test(flavor = "current_thread")]
async fn unprovable_candidates_keep() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let (_, worker_a, _) = seed_sandbox_on_named_nodes(&fixture.db.pool).await?;
    let deleted = || deleted_sandbox_at(&fixture, worker_a);
    let (dropped, dropped_snapshot) = deleted().await?;
    let (bad_snapshot, _) = deleted().await?;
    let (no_kind, _) = deleted().await?;
    let (empty_id, empty_id_snapshot) = deleted().await?;
    let (wrong_sandbox, _) = deleted().await?;
    let (no_snapshot, _) = deleted().await?;
    let (disk, disk_snapshot) = deleted().await?;
    sqlx::query("UPDATE snapshots SET type = 'disk' WHERE id = $1")
        .bind(disk_snapshot)
        .execute(&fixture.db.pool)
        .await?;
    let (first_named, first_named_snapshot) = deleted().await?;
    let (second_named, second_named_snapshot) = deleted().await?;
    let (twice, twice_snapshot) = deleted().await?;

    let decisions = ask(
        &fixture.service,
        worker_a,
        vec![
            abandoned_restore("dropped", dropped, dropped_snapshot),
            abandoned_restore("bad-sandbox", "not-a-sandbox", dropped_snapshot),
            abandoned_restore("bad-snapshot", bad_snapshot, "not-a-snapshot"),
            NodeCleanupCandidate {
                candidate_id: "no-kind".to_string(),
                sandbox_id: no_kind.to_string(),
                kind: None,
            },
            abandoned_restore("", empty_id, empty_id_snapshot),
            abandoned_restore("wrong-sandbox", wrong_sandbox, dropped_snapshot),
            abandoned_restore("no-snapshot", no_snapshot, SnapshotId::new()),
            abandoned_restore("disk-snapshot", disk, disk_snapshot),
            abandoned_restore("named-twice", first_named, first_named_snapshot),
            abandoned_restore("named-twice", second_named, second_named_snapshot),
            abandoned_restore("sandbox-once", twice, twice_snapshot),
            abandoned_restore("sandbox-twice", twice, twice_snapshot),
        ],
    )
    .await?;
    let keep = NodeCleanupDisposition::Keep;
    assert_eq!(
        decisions,
        [
            ("dropped".to_string(), NodeCleanupDisposition::Drop),
            ("bad-sandbox".to_string(), keep),
            ("bad-snapshot".to_string(), keep),
            ("no-kind".to_string(), keep),
            (String::new(), keep),
            ("wrong-sandbox".to_string(), keep),
            ("no-snapshot".to_string(), keep),
            ("disk-snapshot".to_string(), keep),
            ("named-twice".to_string(), keep),
            ("named-twice".to_string(), keep),
            ("sandbox-once".to_string(), keep),
            ("sandbox-twice".to_string(), keep),
        ]
    );
    Ok(())
}

/// The caller is the registered node at the request's address: a request
/// from an address with no registered node learns nothing, and one with no
/// address is refused. More than 64 candidates is a malformed request.
#[tokio::test(flavor = "current_thread")]
async fn the_caller_is_a_registered_node_asking_at_most_64() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, worker_a, _) = seed_sandbox_on_named_nodes(pool).await?;
    let snapshot_id = ready_snapshot(&fixture.service, sandbox_id).await?;
    sqlx::query("UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1")
        .bind(sandbox_id)
        .execute(pool)
        .await?;
    let candidate = || abandoned_restore("leftover", sandbox_id, snapshot_id);

    assert_eq!(
        disposition(&fixture.service, worker_a, candidate()).await?,
        NodeCleanupDisposition::Drop
    );
    let unregistered = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 99));
    assert_eq!(
        disposition(&fixture.service, unregistered, candidate()).await?,
        NodeCleanupDisposition::Keep
    );
    let error = fixture
        .service
        .check_node_cleanup_disposition(Request::new(CheckNodeCleanupDispositionRequest {
            candidates: vec![candidate()],
        }))
        .await
        .expect_err("a request with no address names no node");
    assert_eq!(error.code(), tonic::Code::PermissionDenied, "{error:?}");

    let at_limit = (0..64)
        .map(|n| abandoned_restore(&format!("c{n}"), SandboxId::new(), snapshot_id))
        .collect::<Vec<_>>();
    assert_eq!(ask(&fixture.service, worker_a, at_limit).await?.len(), 64);
    let over_limit = (0..65)
        .map(|n| abandoned_restore(&format!("c{n}"), SandboxId::new(), snapshot_id))
        .collect::<Vec<_>>();
    let error = ask(&fixture.service, worker_a, over_limit)
        .await
        .expect_err("65 candidates is too many");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");
    Ok(())
}
