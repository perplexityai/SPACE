//! Fixtures shared by public publication behavior tests and private unit tests.

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::ExecutionMetadata;
use pplx_space_node_api_client::proto::PublishedSandboxState;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::debug_reads::{self, ExecutionRow};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

/// The org every sandbox and snapshot these fixtures write belongs to.
pub(super) const TEST_ORG_ID: Uuid = Uuid::from_u128(1);

pub(super) async fn insert_active_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult {
    insert_active_sandbox_with_managed_by(pool, sandbox_id, node_id, lifecycle, "k8s").await
}

pub(super) async fn insert_active_sandbox_with_managed_by(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: &str,
    managed_by: &str,
) -> TestResult {
    sqlx::query(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, active_node_id,
             target_node_id, managed_by, network_policy_override_json,
             network_policy_generation
         )
         VALUES (
             $1,
             '00000000-0000-0000-0000-000000000010',
             '00000000-0000-0000-0000-000000000001',
             $2,
             'on_node',
             $3,
             $3,
             $4,
             $5,
             1
         )",
    )
    .bind(sandbox_id)
    .bind(lifecycle)
    .bind(node_id)
    .bind(managed_by)
    .bind(sqlx::types::Json(
        &pplx_space_net_common::NetworkPolicyV1::default(),
    ))
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn insert_k8s_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    pod_ip: Option<&str>,
) -> TestResult {
    let pod_name = format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple());
    sqlx::query(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, pod_uid,
             pod_ip, state, active
         )
         VALUES ($1, $2, $3, 'sandboxes', $4, $5::INET, $6, TRUE)",
    )
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_name)
    .bind(format!("pod-uid-{generation}"))
    .bind(pod_ip)
    .bind(state)
    .execute(pool)
    .await?;
    Ok(())
}

/// Typed reader pairing a sandbox's row with its only Kubernetes execution,
/// covering the publish-outcome columns the
/// `publish_sandbox_states` behavior suite checks most often. Deliberately
/// excludes `active_node_id` and `current_local_artifact_id`: both are set
/// to run-varying UUIDs by most fixtures here, and most of these call sites
/// never asserted on them, so including them would make the snapshot flap
/// across runs without pinning any signal the old probes actually checked.
/// The two sites that do care about those columns use their own readers
/// below with an explicit redaction (or a deterministic-`None` assertion)
/// instead.
#[derive(Debug, serde::Serialize)]
pub(super) struct SandboxExecutionRow {
    pub(super) lifecycle: String,
    pub(super) active: bool,
    pub(super) state: String,
}

pub(super) async fn sandbox_execution_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<SandboxExecutionRow> {
    let record = sandbox_row(pool, sandbox_id).await?;
    let execution = sole_execution(pool, sandbox_id).await?;
    Ok(SandboxExecutionRow {
        lifecycle: record.lifecycle,
        active: execution.active,
        state: execution.state,
    })
}

/// The sandbox's row as `sandbox_store::get` reads it; a missing row is a
/// fixture error.
pub(super) async fn sandbox_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::SandboxRecord> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?)
}

/// The sandbox's only Kubernetes execution: these readers pair the row with
/// it, so a sandbox with none, or with several, is a fixture error.
pub(super) async fn sole_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<ExecutionRow> {
    let mut executions = debug_reads::executions(pool, sandbox_id).await?;
    match executions.len() {
        1 => Ok(executions.remove(0)),
        count => Err(format!("sandbox {sandbox_id} has {count} executions, expected one").into()),
    }
}

/// Typed reader adding the current local artifact id to
/// [`SandboxExecutionRow`], for the behaviors that assert the current local
/// artifact id exactly: a finalized suspend's run-varying id, or no marker at
/// all.
#[derive(Debug, serde::Serialize)]
pub(super) struct SandboxExecutionArtifactRow {
    pub(super) lifecycle: String,
    pub(super) active: bool,
    pub(super) state: String,
    pub(super) current_local_artifact_id: Option<LocalArtifactId>,
}

pub(super) async fn sandbox_execution_artifact_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<SandboxExecutionArtifactRow> {
    let record = sandbox_row(pool, sandbox_id).await?;
    let execution = sole_execution(pool, sandbox_id).await?;
    Ok(SandboxExecutionArtifactRow {
        lifecycle: record.lifecycle,
        active: execution.active,
        state: execution.state,
        current_local_artifact_id: record.current_local_artifact_id,
    })
}

pub(super) async fn insert_ready_suspend_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let artifact = SnapshotArtifact::new(
        Some(LocalArtifactId::new()),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?;
    register_snapshot(
        pool,
        NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Ready,
            OrgId::from_uuid(TEST_ORG_ID),
            ExactStorageUri::parse("s3://space-test/suspend-snapshot?region=us-east-1")?,
        )
        .with_source_node_id(Some(node_id))
        .with_artifact(artifact),
    )
    .await?;
    Ok(snapshot_id)
}

/// Register `snapshot` and its storage location in one transaction.
pub(super) async fn register_snapshot(pool: &PgPool, snapshot: NewSnapshot) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    pplx_space_snapshot_store::insert(&mut tx, &snapshot).await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn snapshot_local_artifact_id(
    pool: &PgPool,
    snapshot_id: SnapshotId,
) -> TestResult<Uuid> {
    let snapshot = pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or_else(|| format!("snapshot {snapshot_id} has no row"))?;
    let local_artifact_id = snapshot
        .artifact()
        .and_then(SnapshotArtifact::local_artifact_id)
        .ok_or_else(|| format!("snapshot {snapshot_id} has no local artifact id"))?;
    Ok(local_artifact_id.as_uuid())
}

pub(super) fn published_sandbox_state(
    sandbox_id: SandboxId,
    status: &str,
) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some(status.to_string()),
        template: Some("app-runtime".to_string()),
        content_hash: Some("sha256:test".to_string()),
        runtime: Some("fc".to_string()),
        snapshots_enabled: true,
        ..PublishedSandboxState::default()
    }
}

pub(super) fn test_execution() -> ExecutionMetadata {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::{ArtifactComponentKind, ArtifactComponentMetadata};
    use pplx_space_execution_spec::{ArtifactFormat, ArtifactVersion};

    ExecutionMetadata::initial_firecracker(
        Arch::X86_64,
        vec![ArtifactComponentMetadata {
            kind: ArtifactComponentKind::Kernel,
            role: None,
            version: Some(ArtifactVersion::parse("6.10.14").unwrap()),
            digest: Some(Digest::sha256([0x42; 32])),
            format: Some(ArtifactFormat::parse("vmlinux").unwrap()),
        }],
    )
}

pub(super) fn timestamp(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}
