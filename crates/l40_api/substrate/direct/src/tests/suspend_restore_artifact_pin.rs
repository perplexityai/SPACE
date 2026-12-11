//! Direct suspend-restore artifact-pin candidate selection and mixed-version
//! worker capability negotiation.

use super::*;

async fn pin_sandbox_and_snapshot_to_full_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    artifact_id: LocalArtifactId,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(artifact_id.as_uuid())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET local_artifact_id = $2,
                artifact_kind = 'full',
                artifact_origin = 'suspend',
                artifact_snapshot_name = NULL
          WHERE id = $1"
    ))
    .bind(snapshot_id.as_uuid())
    .bind(artifact_id.as_uuid())
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_restore_candidates_pin_full_artifact_and_skip_disk_pinned_source_node() -> TestResult
{
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    let full_artifact_id = LocalArtifactId::new();

    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    let snapshot_id = insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/full?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        source_node_id,
        "rootfs",
        "system",
        Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        None,
        None,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "system",
        Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        None,
        None,
    )
    .await?;
    pin_sandbox_and_snapshot_to_full_artifact(
        &fixture.pool,
        sandbox_id,
        snapshot_id,
        full_artifact_id,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0].kind, DirectRestoreCandidateKind::SourceNode);
    assert_eq!(candidates[0].node.id, source_node_id);
    assert_eq!(
        candidates[0].expected_local_artifact_id,
        Some(full_artifact_id)
    );
    assert_eq!(
        candidates[1].kind,
        DirectRestoreCandidateKind::RemoteSnapshot
    );
    assert_eq!(candidates[1].node.id, alternate_node_id);
    assert_eq!(
        candidates[1].expected_local_artifact_id,
        Some(full_artifact_id)
    );

    // Memory drop repins the suspended row to `('disk', 'stop')` while keeping
    // the retained `full` snapshot row ready in `snapshots`. Direct must skip
    // both `SourceNode` and `RemoteSnapshot` rather than resuming or staging the
    // retained `full` checkpoint.
    let disk_artifact_id = LocalArtifactId::new();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(disk_artifact_id.as_uuid())
    .execute(&fixture.pool)
    .await?;

    let candidates_after_drop = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;
    assert!(
        candidates_after_drop.is_empty(),
        "disk-pinned suspended sandbox must select neither SourceNode nor retained full RemoteSnapshot, got {candidates_after_drop:?}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::upgraded_worker(true)]
#[case::pre_upgrade_worker(false)]
#[tokio::test(flavor = "current_thread")]
async fn direct_restore_forwards_or_strips_artifact_pin_per_worker_capability(
    #[case] worker_supports_pin: bool,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let pinned_artifact_id = LocalArtifactId::new();

    let mut builder = SimWorkerHarness::builder(source_node_id.to_string()).with_internal_api();
    if !worker_supports_pin {
        builder = builder.without_suspend_restore_artifact_pin_support();
    }
    let worker = builder.start().await?;
    let worker_state = worker.state().clone();
    let mut record = creating_record(sandbox_id);
    record.status = "suspended".to_owned();
    worker_state
        .insert_new(record)
        .await
        .map_err(|err| format!("seed suspended sim sandbox: {err}"))?;

    insert_ready_worker(&fixture.pool, source_node_id, worker.endpoint(), "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_direct_route_provenance(&fixture.pool, sandbox_id, 1).await?;
    let snapshot_id = insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/full?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        source_node_id,
        "rootfs",
        "system",
        Some("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        None,
        None,
    )
    .await?;
    pin_sandbox_and_snapshot_to_full_artifact(
        &fixture.pool,
        sandbox_id,
        snapshot_id,
        pinned_artifact_id,
    )
    .await?;

    fixture
        .substrate
        .restore_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                "restore",
            ),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await?;

    let expected_wire_pin = worker_supports_pin.then(|| pinned_artifact_id.to_string());
    assert_eq!(
        worker_state.last_expected_local_artifact_id().await,
        expected_wire_pin
    );
    assert_eq!(
        worker_state.get(&sandbox_id.to_string()).await?.status,
        "running"
    );
    Ok(())
}
