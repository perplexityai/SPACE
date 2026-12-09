//! Postgres behaviors for the evidence the resume- and start-time runtime
//! upgrade is decided from (`store/runtime_upgrade.rs`).

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ArtifactVersion, EnvironmentReference,
    ExecutionMetadata, GuestOperatingSystem, GuestPlatform, RuntimeIdentity, RuntimeKind,
    RuntimeVersion,
};
use pplx_space_internal_api_server::{proto::PublishedSandboxState, publish_sandbox_states};
use pplx_space_node_model::SubstrateKind;
use pplx_space_runtime_environment_catalog_store::{
    CatalogIdentity, CertificationOutcome, CertifiedEnvironment, record_node_certifications,
};
use std::collections::BTreeSet;

use super::node_registration_tests::insert_node_row;
use super::stopped_restore_selector_tests::set_artifact_pin;
use super::*;
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate, stamp_action_lifecycle};

const E0: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// A `full` snapshot recording `execution_metadata` and the legacy columns,
/// stored at `uri`, `age_seconds` old.
async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    uri: &str,
    age_seconds: i32,
    local_artifact_id: Option<LocalArtifactId>,
    execution_metadata: serde_json::Value,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let org_id = pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID);
    pplx_space_snapshot_test_fixtures::aged::insert_ready_full_snapshot_with_runtime_columns(
        pool,
        snapshot_id,
        sandbox_id,
        pplx_space_snapshot_test_fixtures::DbTime::seconds_ago(age_seconds.into()),
        org_id,
        local_artifact_id,
        execution_metadata,
    )
    .await?;
    // The snapshot stays raw for its age; its location goes through the
    // snapshot store's attach, which writes the row `insert` would for a new
    // id.
    if !pplx_space_snapshot_store::disk_artifact::attach_fork_copy_location(
        pool,
        uuid::Uuid::now_v7(),
        snapshot_id,
        uri,
        org_id,
    )
    .await?
    {
        return Err(format!("{snapshot_id}: the location attached nothing").into());
    }
    Ok(snapshot_id)
}

fn bound(environment: &str, kernel: &str) -> serde_json::Value {
    serde_json::json!({
        "environment": environment,
        "components": [
            {"kind": "rootfs", "version": "1"},
            {"kind": "kernel", "version": kernel},
        ],
    })
}

/// What a node publishes for an execution in `environment` with `kernel`,
/// under Firecracker `1.15.1` and no state format.
fn published(environment: &str, kernel: &str) -> TestResult<ExecutionMetadata> {
    let component = |kind, version: &str| -> TestResult<ArtifactComponentMetadata> {
        Ok(ArtifactComponentMetadata {
            kind,
            role: None,
            version: Some(ArtifactVersion::parse(version)?),
            digest: None,
            format: None,
        })
    };
    Ok(ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: RuntimeVersion::parse("1.15.1")?,
        },
        GuestPlatform {
            os: GuestOperatingSystem::Linux,
            architecture: Arch::X86_64,
        },
        None,
        vec![
            component(ArtifactComponentKind::Rootfs, "1")?,
            component(ArtifactComponentKind::Kernel, kernel)?,
        ],
    )?
    .with_environment(environment.parse()?))
}

#[tokio::test]
async fn a_restore_reads_the_checkpoint_it_loads() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "suspended").await?;
    let pinned = LocalArtifactId::new();
    let older = insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        "s3://bucket/older",
        60,
        Some(pinned),
        bound(E0, "6.1.155"),
    )
    .await?;
    let newer = insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        "s3://bucket/newer",
        10,
        None,
        serde_json::json!({"components": []}),
    )
    .await?;

    // The restore's selected URI names its snapshot.
    let selected = fixture
        .store
        .restore_checkpoint_execution(sandbox_id, Some("s3://bucket/older"))
        .await?
        .unwrap();
    assert_eq!(selected.subject, older.to_string());
    assert_eq!(selected.local_artifact_id, Some(pinned));
    assert_eq!(selected.execution.environment.as_deref(), Some(E0));
    assert_eq!(
        selected.execution.kernel_version.as_deref(),
        Some("6.1.155")
    );
    assert_eq!(
        selected.execution.runtime_version.as_deref(),
        Some("1.15.1")
    );
    assert_eq!(
        selected.execution.state_format_version.as_deref(),
        Some("9.0.0")
    );

    let unbound = fixture
        .store
        .restore_checkpoint_execution(sandbox_id, Some("s3://bucket/newer"))
        .await?
        .unwrap();
    assert_eq!(unbound.subject, newer.to_string());
    assert_eq!(unbound.execution.environment, None);
    assert_eq!(unbound.execution.kernel_version, None);

    // Without a URI the restore loads the local checkpoint, which is the
    // sandbox's current local artifact; with none pinned there's no record.
    assert_eq!(
        fixture
            .store
            .restore_checkpoint_execution(sandbox_id, None)
            .await?,
        None
    );
    set_artifact_pin(
        &fixture.pool,
        sandbox_id,
        Some((pinned, ArtifactKind::Full)),
    )
    .await?;
    let pinned_read = fixture
        .store
        .restore_checkpoint_execution(sandbox_id, None)
        .await?
        .unwrap();
    assert_eq!(pinned_read.subject, older.to_string());

    // A disk artifact holds no checkpoint: a stopped sandbox pinned to the disk
    // artifact its stop published, with a ready snapshot of that artifact, has
    // nothing for a restore to load, by its pin or by its URI.
    let stopped = SandboxId::new();
    insert_sandbox(&fixture.pool, stopped, "stopped").await?;
    let disk = LocalArtifactId::new();
    let disk_uri = "s3://space-test/stopped-disk-checkpoint?region=us-east-1";
    let mut backup = fixture.pool.begin().await?;
    let (_, registered) = pplx_space_snapshot_store::insert(
        &mut *backup,
        &pplx_space_snapshot_store::NewSnapshot::new(
            SnapshotId::new(),
            stopped,
            pplx_space_snapshot_model::SnapshotKind::Disk,
            pplx_space_snapshot_model::SnapshotState::Ready,
            pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(disk_uri)?,
        )
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(disk),
            pplx_space_snapshot_model::ArtifactKind::Disk,
            pplx_space_snapshot_model::ArtifactOrigin::Stop,
            None,
        )?),
    )
    .await?;
    backup.commit().await?;
    if registered != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the stopped sandbox's disk snapshot was already registered".into());
    }
    set_artifact_pin(&fixture.pool, stopped, Some((disk, ArtifactKind::Disk))).await?;
    for storage_uri in [None, Some(disk_uri)] {
        assert_eq!(
            fixture
                .store
                .restore_checkpoint_execution(stopped, storage_uri)
                .await?,
            None,
            "{storage_uri:?}"
        );
    }

    // A URI no snapshot of this sandbox has, and a sandbox with no snapshot,
    // record nothing.
    assert_eq!(
        fixture
            .store
            .restore_checkpoint_execution(sandbox_id, Some("s3://bucket/other"))
            .await?,
        None
    );
    let empty = SandboxId::new();
    insert_sandbox(&fixture.pool, empty, "suspended").await?;
    assert_eq!(
        fixture
            .store
            .restore_checkpoint_execution(empty, None)
            .await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn a_start_reads_the_published_execution_and_names_it_by_what_it_records() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "stopped").await?;
    assert_eq!(
        fixture.store.last_published_execution(sandbox_id).await?,
        None
    );

    // The node the sandbox's pod runs on publishes what it observes.
    let node_id = NodeId::new();
    insert_node_row(
        &fixture.pool,
        node_id,
        "10.0.0.91",
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    let mut placement = fixture.pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *placement, sandbox_id, node_id)
        .await?;
    placement.commit().await?;
    let publish = |execution: Option<ExecutionMetadata>, disk_usage_bytes: u64| {
        let pool = fixture.pool.clone();
        async move {
            let report = PublishedSandboxState {
                sandbox_id: sandbox_id.to_string(),
                present: true,
                status: Some("stopped".to_owned()),
                runtime: execution.as_ref().map(|_| "firecracker".to_owned()),
                execution: execution.as_ref().map(Into::into),
                disk_usage_bytes: Some(disk_usage_bytes),
                ..Default::default()
            };
            let mut publisher = pplx_space_postgres_pool::Db::from(pool).begin().await?;
            publish_sandbox_states(&mut publisher, node_id, &[report]).await?;
            publisher.commit().await?;
            TestResult::Ok(())
        }
    };
    // A publish that carried no execution is no evidence, rather than a
    // record from before execution metadata.
    publish(None, 1).await?;
    assert_eq!(
        fixture.store.last_published_execution(sandbox_id).await?,
        None
    );
    publish(Some(published(E0, "6.1.155")?), 1).await?;
    let first = fixture
        .store
        .last_published_execution(sandbox_id)
        .await?
        .unwrap();
    assert_eq!(first.execution.environment.as_deref(), Some(E0));
    assert_eq!(first.execution.kernel_version.as_deref(), Some("6.1.155"));
    assert_eq!(first.execution.runtime_version.as_deref(), Some("1.15.1"));
    assert_eq!(first.execution.state_format_version, None);

    // A republish of the same execution names the same subject, so a retry
    // reuses its upgrade; another execution names a new one. The republish
    // carries a new disk-usage reading, so the writer rewrites the row (and
    // its `observed_at`) as a node's later publish does.
    publish(Some(published(E0, "6.1.155")?), 2).await?;
    assert_eq!(
        fixture
            .store
            .last_published_execution(sandbox_id)
            .await?
            .unwrap()
            .subject,
        first.subject
    );
    // A later stop names a new upgrade even with the same execution, so a
    // sandbox that returns to an execution it was once upgraded from isn't
    // taken for a replay of that upgrade.
    for stamp in [
        ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        ActionStamp::Stop,
    ] {
        if !stamp_action_lifecycle(&fixture.pool, sandbox_id, stamp).await? {
            return Err(format!("the {stamp:?} stamp must move the row").into());
        }
    }
    let restopped = fixture
        .store
        .last_published_execution(sandbox_id)
        .await?
        .unwrap();
    assert_ne!(restopped.subject, first.subject);
    assert_eq!(restopped.execution, first.execution);

    publish(Some(published(E1, "6.1.155")?), 2).await?;
    let second = fixture
        .store
        .last_published_execution(sandbox_id)
        .await?
        .unwrap();
    assert_ne!(second.subject, restopped.subject);
    assert_eq!(second.execution.environment.as_deref(), Some(E1));
    Ok(())
}

#[tokio::test]
async fn the_catalog_lists_unretired_environments_with_their_edges() -> TestResult {
    let fixture = postgres_store().await?;
    let e2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    // One node's build certifies all three environments and their edges, which
    // makes them the catalog's; an operator then retires e2.
    let node_id = NodeId::new();
    insert_node_row(
        &fixture.pool,
        node_id,
        "10.0.0.92",
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    let references = |values: &[&str]| -> TestResult<BTreeSet<EnvironmentReference>> {
        values
            .iter()
            .map(|value| Ok(value.parse::<EnvironmentReference>()?))
            .collect()
    };
    let mut certified = Vec::new();
    for (reference, version, format, upgrade, memory) in [
        (E0, "1.15.1", "9.0.0", vec![E1], vec![]),
        (E1, "1.17.0", "12.0.0", vec![E0], vec![]),
        (e2, "1.17.1", "12.0.0", vec![E1], vec![E1]),
    ] {
        certified.push(CertifiedEnvironment {
            reference: reference.parse()?,
            identity: Some(CatalogIdentity {
                runtime: "firecracker".to_owned(),
                runtime_version: version.to_owned(),
                kernel_version: "6.1.155".to_owned(),
                state_format_name: "firecracker-snapshot".to_owned(),
                state_format_version: format.to_owned(),
            }),
            version_sort_key: None,
            upgrade_edges: references(&upgrade)?,
            memory_edges: references(&memory)?,
        });
    }
    let mut publication = fixture.pool.begin().await?;
    let outcome = record_node_certifications(&mut *publication, node_id, &certified).await?;
    publication.commit().await?;
    if outcome != CertificationOutcome::Recorded {
        return Err(format!("the certification recorded nothing: {outcome:?}").into());
    }
    // Retire e2 in runtime_environment_states.
    sqlx::query(sql!(
        "INSERT INTO runtime_environment_states (
             environment_ref, state, reason, memory_retired, memory_updated_at,
             memory_reason, retired_at, retired_reason
         )
         VALUES ($1, 'blocked', 'test', TRUE, NOW(), 'test', NOW(), 'test')
         ON CONFLICT (environment_ref) DO UPDATE
         SET state = 'blocked',
             memory_retired = TRUE,
             memory_updated_at = COALESCE(runtime_environment_states.memory_updated_at, NOW()),
             memory_reason = COALESCE(runtime_environment_states.memory_reason, 'test'),
             retired_at = NOW(),
             retired_reason = 'test'"
    ))
    .bind(e2)
    .execute(&fixture.pool)
    .await?;
    let catalog = fixture.store.unretired_runtime_environments().await?;
    let e0: pplx_space_execution_spec::EnvironmentReference = E0.parse().unwrap();
    let e1: pplx_space_execution_spec::EnvironmentReference = E1.parse().unwrap();
    assert_eq!(
        catalog
            .iter()
            .map(|environment| environment.reference)
            .collect::<Vec<_>>(),
        [e0, e1]
    );
    assert_eq!(catalog[0].runtime_version, "1.15.1");
    assert_eq!(catalog[0].kernel_version, "6.1.155");
    assert_eq!(catalog[0].state_format_version, "9.0.0");
    assert_eq!(
        catalog[0].upgrade_edges,
        std::collections::BTreeSet::from([e1])
    );
    assert!(catalog[0].memory_edges.is_empty());
    assert_eq!(
        catalog[1].upgrade_edges,
        std::collections::BTreeSet::from([e0])
    );
    Ok(())
}

/// The node publishes the legacy runtime column under the runtime's alias
/// (`fc`), while execution metadata and the catalog name it by its identifier
/// (`firecracker`). An unbound record attributes by that column, so it must
/// match the catalog whichever spelling either side holds, for a start's
/// published execution and a restore's checkpoint alike: a guard that never
/// attributes an unbound sandbox never moves it.
#[tokio::test]
async fn an_unbound_record_attributes_whichever_runtime_spelling_it_holds() -> TestResult {
    use pplx_space_substrate::runtime_upgrade::attribute;
    let fixture = postgres_store().await?;
    let node_id = NodeId::new();
    pplx_space_node_test_fixtures::insert_ready_worker_node(&fixture.pool, node_id).await?;
    let e0: pplx_space_execution_spec::EnvironmentReference = E0.parse().unwrap();
    // Unbound: the identity columns and the kernel component, no environment.
    let unbound = serde_json::json!({"components": [{"kind": "kernel", "version": "6.1.155"}]});
    for catalog_runtime in ["fc", "firecracker"] {
        sqlx::query(sql!("DELETE FROM runtime_environments"))
            .execute(&fixture.pool)
            .await?;
        for (reference, version, format) in [(E0, "1.15.1", "9.0.0"), (E1, "1.17.0", "12.0.0")] {
            sqlx::query(sql!(
                "INSERT INTO runtime_environments
                     (environment_ref, runtime, runtime_version, kernel_version,
                      state_format_name, state_format_version)
                 VALUES ($1, $2, $3, '6.1.155', 'firecracker-snapshot', $4)"
            ))
            .bind(reference)
            .bind(catalog_runtime)
            .bind(version)
            .bind(format)
            .execute(&fixture.pool)
            .await?;
        }
        let catalog = fixture.store.unretired_runtime_environments().await?;
        for recorded_runtime in ["fc", "firecracker"] {
            let case = format!("catalog {catalog_runtime}, recorded {recorded_runtime}");
            let sandbox_id = SandboxId::new();
            insert_sandbox(&fixture.pool, sandbox_id, "stopped").await?;
            sqlx::query(sql!(
                "INSERT INTO sandbox_observed_states
                     (sandbox_id, node_id, status, runtime, runtime_version, state_format_name,
                      state_format_version, execution_metadata)
                 VALUES ($1, $2, 'stopped', $3, '1.15.1', 'firecracker-snapshot', '9.0.0', $4)"
            ))
            .bind(sandbox_id)
            .bind(node_id)
            .bind(recorded_runtime)
            .bind(sqlx::types::Json(&unbound))
            .execute(&fixture.pool)
            .await?;
            let uri = format!("s3://bucket/{sandbox_id}");
            let snapshot_id = insert_full_snapshot(
                &fixture.pool,
                sandbox_id,
                &uri,
                0,
                Some(LocalArtifactId::new()),
                unbound.clone(),
            )
            .await?;
            sqlx::query(sql!("UPDATE snapshots SET runtime = $2 WHERE id = $1"))
                .bind(snapshot_id)
                .bind(recorded_runtime)
                .execute(&fixture.pool)
                .await?;

            let published = fixture
                .store
                .last_published_execution(sandbox_id)
                .await?
                .unwrap();
            assert_eq!(
                attribute(&published.execution, &catalog, None),
                Some(e0),
                "start, {case}"
            );
            let checkpoint = fixture
                .store
                .restore_checkpoint_execution(sandbox_id, Some(&uri))
                .await?
                .unwrap();
            assert_eq!(
                attribute(&checkpoint.execution, &catalog, None),
                Some(e0),
                "restore, {case}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_policy_reads_through_the_policy_store() -> TestResult {
    let fixture = postgres_store().await?;
    // The migration's bootstrap: generation 0 with no default.
    let policy = fixture.store.runtime_environment_policy().await?;
    assert_eq!(policy.default_environment, None);
    assert!(policy.environments.is_empty());
    Ok(())
}
