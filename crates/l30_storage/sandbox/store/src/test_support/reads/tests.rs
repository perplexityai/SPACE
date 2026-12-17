//! Each read returns what the production writer stored.

use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    PendingLocalBackupRow, node_local_backup_rows, sandbox_row_version, stored_pod_uid,
    stored_restore_dispatch_fence_token,
};
use crate::k8s_executions::{claim, materialize};
use crate::{
    SandboxCreate, SandboxMetadata, debug_reads, insert_unplaced, restore_dispatch_fence, row_locks,
};

/// A sandbox as the create path inserts it, with `policy` as its lifecycle
/// policy.
async fn create(pool: &PgPool, policy: &AutoLifecyclePolicy) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "tmpl-test-support-reads",
            content_hash: "sha256:synthetic",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &SandboxMetadata::new(),
            auto_lifecycle: policy,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(id)
}

/// The sandbox's first execution, claimed as the create path claims it.
async fn claim_first_execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    let db = Db::from(pool.clone());
    let mut tx = db.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    let generation = claim::mint_generation(&mut tx, sandbox_id).await?;
    claim::insert_creating_claim(
        &mut tx,
        sandbox_id,
        generation,
        &format!("pod-{}", sandbox_id.as_uuid().simple()),
        "space-sandboxes",
    )
    .await?
    .ok_or("the first claim must insert")?;
    tx.commit().await?;
    Ok(generation)
}

/// The UID reads as the pod metadata write stored it, padding and a blank
/// included, where the debug read trims it; a cleared UID reads as NULL, a
/// generation the sandbox never had reads as no execution, and another
/// sandbox's execution at the same generation reads as its own.
#[tokio::test(flavor = "current_thread")]
async fn stored_pod_uid_reads_the_uid_as_written() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = create(pool, &AutoLifecyclePolicy::default()).await?;
    let generation = claim_first_execution(pool, sandbox_id).await?;
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(None),
        "a claim stores no UID"
    );

    let (id, g) = (sandbox_id, generation);
    let q = pplx_space_sql_locator::sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid=$1 WHERE sandbox_id=$2 AND generation=$3"
    );
    let set = |u| sqlx::query(q).bind(u).bind(id).bind(g).execute(pool);
    set(" uid-a ").await?;
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(Some(" uid-a ".to_owned()))
    );
    let debug = debug_reads::executions(pool, sandbox_id).await?;
    assert_eq!(
        debug
            .iter()
            .map(|execution| execution.pod_uid.as_ref().map(PodUid::as_str))
            .collect::<Vec<_>>(),
        [Some("uid-a")],
        "the debug read trims what this read keeps"
    );
    set("").await?;
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(Some(String::new())),
        "a blank UID reads as written, not as NULL"
    );

    assert!(materialize::record_pod_metadata(pool, sandbox_id, generation, Some(""), None).await?);
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(None)
    );
    set("").await?;
    assert!(materialize::record_pod_metadata(pool, sandbox_id, generation, None, None).await?);
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(None)
    );
    assert!(!materialize::record_pod_metadata(pool, sandbox_id, generation, None, None).await?);
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation + 1).await?,
        None
    );

    // Another sandbox's execution at the same generation reads as its own.
    let other = create(pool, &AutoLifecyclePolicy::default()).await?;
    let other_generation = claim_first_execution(pool, other).await?;
    assert_eq!(other_generation, generation);
    assert!(
        materialize::record_pod_metadata(pool, other, other_generation, Some("uid-b"), None)
            .await?
    );
    assert_eq!(
        stored_pod_uid(pool, other, other_generation).await?,
        Some(Some("uid-b".to_owned()))
    );
    assert_eq!(
        stored_pod_uid(pool, sandbox_id, generation).await?,
        Some(None)
    );
    Ok(())
}

/// The token reads as the fence write stored it and as NULL once the
/// Wake's dispatch clears it; a generation the sandbox never had reads
/// as no execution, and another sandbox's execution at the same
/// generation reads as its own.
#[tokio::test(flavor = "current_thread")]
async fn stored_restore_dispatch_fence_token_reads_the_fence_as_written() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = create(pool, &AutoLifecyclePolicy::default()).await?;
    let generation = claim_first_execution(pool, sandbox_id).await?;
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, sandbox_id, generation).await?,
        Some(None),
        "a claim leaves no fence"
    );

    let handle = Db::from(pool.clone());
    let token = Uuid::now_v7();
    let mut tx = handle.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    assert!(
        restore_dispatch_fence::fence_unsent_user_restore(&mut tx, sandbox_id, token, 60).await?
    );
    tx.commit().await?;
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, sandbox_id, generation).await?,
        Some(Some(token))
    );

    let mut tx = handle.begin().await?;
    restore_dispatch_fence::clear_for_dispatch(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, sandbox_id, generation).await?,
        Some(None)
    );
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, sandbox_id, generation + 1).await?,
        None
    );

    // Another sandbox's execution at the same generation reads as its own.
    let other = create(pool, &AutoLifecyclePolicy::default()).await?;
    let other_generation = claim_first_execution(pool, other).await?;
    assert_eq!(other_generation, generation);
    let other_token = Uuid::now_v7();
    let mut tx = handle.begin().await?;
    row_locks::lock_id(&mut tx, other)
        .await?
        .ok_or("the other sandbox row must exist")?;
    assert!(
        restore_dispatch_fence::fence_unsent_user_restore(&mut tx, other, other_token, 60).await?
    );
    tx.commit().await?;
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, other, other_generation).await?,
        Some(Some(other_token))
    );
    assert_eq!(
        stored_restore_dispatch_fence_token(pool, sandbox_id, generation).await?,
        Some(None)
    );
    Ok(())
}

/// A write that changes no value still changes the version; a row lock and
/// a read do not; an absent row has none.
#[tokio::test(flavor = "current_thread")]
async fn sandbox_row_version_changes_with_every_write_and_only_then() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let policy = AutoLifecyclePolicy::default();
    let sandbox_id = create(pool, &policy).await?;
    let created = sandbox_row_version(pool, sandbox_id)
        .await?
        .ok_or("the row must exist")?;
    let before = crate::get(pool, sandbox_id)
        .await?
        .ok_or("the row must exist")?;
    assert_eq!(sandbox_row_version(pool, sandbox_id).await?, Some(created));

    let db_handle = Db::from(pool.clone());
    let mut tx = db_handle.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("the row must exist")?;
    tx.commit().await?;
    assert_eq!(
        sandbox_row_version(pool, sandbox_id).await?,
        Some(created),
        "a row lock writes no version"
    );

    // The policy the create stored, written again: no column changes, and the
    // updated_at trigger keeps its stamp.
    assert!(crate::set_auto_lifecycle_policy(pool, sandbox_id, &policy).await?);
    let after = crate::get(pool, sandbox_id)
        .await?
        .ok_or("the row must exist")?;
    assert_eq!(after.updated_at, before.updated_at);
    assert_ne!(
        sandbox_row_version(pool, sandbox_id).await?,
        Some(created),
        "a write that changes no value is still a write"
    );

    assert_eq!(sandbox_row_version(pool, SandboxId::new()).await?, None);
    Ok(())
}

/// Every row the census mirror stored for the node, in sandbox order, with
/// the reported artifact and its kind as stored; another node's rows are not
/// among them.
#[tokio::test(flavor = "current_thread")]
async fn node_local_backup_rows_reads_every_row_of_the_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let policy = AutoLifecyclePolicy::default();
    let node = NodeId::new();
    let other_node = NodeId::new();
    let mut sandboxes = Vec::new();
    for _ in 0..3 {
        sandboxes.push(create(pool, &policy).await?);
    }
    let artifacts: Vec<LocalArtifactId> = (0..3).map(|_| LocalArtifactId::new()).collect();
    let (Some(first), Some(second), Some(third)) =
        (sandboxes.first(), sandboxes.get(1), sandboxes.get(2))
    else {
        return Err("three sandboxes".into());
    };
    let (Some(first_artifact), Some(second_artifact), Some(third_artifact)) =
        (artifacts.first(), artifacts.get(1), artifacts.get(2))
    else {
        return Err("three artifacts".into());
    };
    // Reported in reverse sandbox order, so the read's order is its own.
    let written = crate::node_local_backup_pending::upsert_reported(
        pool,
        node,
        &[*second, *first],
        &[*second_artifact, *first_artifact],
        &[ArtifactKind::Disk, ArtifactKind::Full],
    )
    .await?;
    assert_eq!(written, 2);
    let written = crate::node_local_backup_pending::upsert_reported(
        pool,
        other_node,
        &[*third],
        &[*third_artifact],
        &[ArtifactKind::Full],
    )
    .await?;
    assert_eq!(written, 1);

    let mut expected = vec![
        PendingLocalBackupRow {
            sandbox_id: *first,
            artifact_id: *first_artifact,
            artifact_kind: "full".to_owned(),
        },
        PendingLocalBackupRow {
            sandbox_id: *second,
            artifact_id: *second_artifact,
            artifact_kind: "disk".to_owned(),
        },
    ];
    expected.sort_by_key(|row| row.sandbox_id);
    assert_eq!(node_local_backup_rows(pool, node).await?, expected);
    assert_eq!(
        node_local_backup_rows(pool, other_node).await?,
        [PendingLocalBackupRow {
            sandbox_id: *third,
            artifact_id: *third_artifact,
            artifact_kind: "full".to_owned(),
        }]
    );
    assert_eq!(node_local_backup_rows(pool, NodeId::new()).await?, []);
    Ok(())
}
