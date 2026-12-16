use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_control_plane::public_template_operations::DeleteTemplateOperationPayload;
use pplx_space_durations::PositiveDuration;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_public_api::{OperationKind, OperationTargetType};
use pplx_space_public_operation_engine::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationResult, PublicOperationStore,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::debug_reads::record;
use pplx_space_sandbox_store::sweeper::{self, FailGuard};
use pplx_space_sandbox_test_fixtures::{DbTime, Lifecycle, SandboxSeed, aged, seed_sandbox};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotName,
    SnapshotState,
};
use pplx_space_snapshot_store::disk_artifact::ready_for_local_id;
use pplx_space_snapshot_store::orphan_locations;
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateVisibility,
};
use pplx_space_template_store::templates::{self, NewTemplate, insert_if_absent};

use std::sync::{Arc, Mutex};

use uuid::Uuid;

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, insert_pool_slot_receipt, pg_test_db, pool_slot_receipt_state,
    publish_ready_disk_artifact, try_pg_test_db,
};
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_sql_locator::sql;

use super::*;

use pplx_space_test_env::TestResult;

/// The stores' tests prune with a seven-day retention; their rows' ages are
/// in days.
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// A sandbox row in `lifecycle` that `managed_by` manages, created and last
/// updated `age` ago.
async fn seed_aged_sandbox(
    pool: &sqlx::PgPool,
    managed_by: SubstrateKind,
    lifecycle: Lifecycle,
    age: Duration,
) -> TestResult<SandboxId> {
    Ok(seed_sandbox(
        pool,
        SandboxSeed {
            managed_by,
            lifecycle,
            created_at: DbTime::Ago(age),
            updated_at: DbTime::Ago(age),
            ..SandboxSeed::default()
        },
    )
    .await?)
}

/// A `deleted` worker `managed_by` manages, at `10.0.0.1`.
async fn insert_deleted_node(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    managed_by: SubstrateKind,
) -> TestResult {
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.1"),
            role: NodeRole::Worker,
            managed_by,
            state: Some("deleted"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// Whether a `sandboxes` row has `sandbox_id`.
async fn sandbox_exists(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(record(pool, sandbox_id).await?.is_some())
}

/// Whether a `templates` row, deleted or not, is named `name`.
async fn template_exists(pool: &sqlx::PgPool, name: &str) -> TestResult<bool> {
    Ok(
        templates::owner(pool, &TemplateName::try_from(name.to_owned())?)
            .await?
            .is_some(),
    )
}

/// The census tombstone's snapshots' storage locations.
const NAMED_URI: &str = "s3://snapshots/tombstone-named?region=us-east-1";
const FULL_URI: &str = "s3://snapshots/tombstone-full?region=us-east-1";

/// A template registered and then deleted: an admin delete operation is
/// created, and its execution marks the template `deleting`, as it does when
/// the route's own mark hasn't run, then `deleted`.
async fn delete_template(pool: &sqlx::PgPool, name: &str) -> TestResult {
    insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name,
            description: None,
            org_id: None,
            visibility: TemplateVisibility::Generic,
            network_policy: &NetworkPolicyV1::deny_all(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template row with that name already exists")?;
    let template = TemplateName::try_from(name.to_owned())?;
    let created = PublicOperationStore::new(pool.clone())
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Admin,
            kind: OperationKind::DeleteTemplate,
            target_type: Some(OperationTargetType::Template),
            target_id: Some(name),
            payload_json: DeleteTemplateOperationPayload::new(template.clone()).into_json(),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        return Err(format!("the delete operation was not created: {created:?}").into());
    };
    let operation_id = operation_id.as_uuid();
    templates::mark_deleting(pool, &template, None, operation_id).await?;
    templates::mark_deleted(pool, &template, operation_id).await?;
    Ok(())
}

/// The connection strings of every orphan storage location, in id order.
async fn orphaned_locations(pool: &sqlx::PgPool) -> TestResult<Vec<String>> {
    let mut orphaned = Vec::new();
    let mut after = None;
    loop {
        let page = orphan_locations::page(pool, after, 100, None).await?;
        let Some(last) = page.last() else {
            return Ok(orphaned);
        };
        after = Some(last.id);
        orphaned.extend(
            page.into_iter()
                .map(|location| location.storage_connection_string),
        );
    }
}

#[derive(Clone, Default)]
struct FakeSink {
    requests: Arc<Mutex<Vec<(Duration, u32)>>>,
    reports: Arc<Mutex<Vec<TickReport>>>,
}

impl FakeSink {
    fn push_report(&self, report: TickReport) {
        self.reports.lock().unwrap().push(report);
    }

    fn requests(&self) -> Vec<(Duration, u32)> {
        self.requests.lock().unwrap().clone()
    }
}

impl RetentionSink for FakeSink {
    async fn prune_tombstones(
        &self,
        retention: Duration,
        max_records: u32,
    ) -> Result<TickReport, DbError> {
        self.requests.lock().unwrap().push((retention, max_records));
        Ok(self.reports.lock().unwrap().pop().unwrap_or_default())
    }
}

#[tokio::test]
async fn tick_uses_configured_batch_and_retention() {
    let sink = FakeSink::default();
    sink.push_report(TickReport {
        direct_nodes_deleted: 2,
        templates_deleted: 3,
        deleted_sandboxes_deleted: 5,
        storage_locations_detached: 19,
        direct_node_tombstones: 7,
        template_tombstones: 11,
        deleted_sandbox_rows: 13,
    });
    let reconciler = Reconciler::new(
        ReconcilerConfig {
            tick: Duration::from_secs(1),
            retention: Duration::from_secs(60),
            max_records_per_tick: 17,
        },
        sink.clone(),
    );

    let report = reconciler.tick().await.expect("tick succeeds");

    assert_eq!(
        sink.requests(),
        vec![(Duration::from_secs(60), 17)],
        "configured retention and max batch should be passed to the sink"
    );
    assert_eq!(report.direct_nodes_deleted, 2);
    assert_eq!(report.templates_deleted, 3);
    assert_eq!(report.deleted_sandboxes_deleted, 5);
    assert_eq!(report.storage_locations_detached, 19);
}

#[test]
fn config_defaults_to_bounded_retention() {
    let config = ReconcilerConfig::default();

    assert_eq!(config.tick, DEFAULT_TICK);
    assert_eq!(config.retention, DEFAULT_RETENTION);
    assert_eq!(config.max_records_per_tick, DEFAULT_MAX_RECORDS_PER_TICK);
}

#[tokio::test(flavor = "current_thread")]
async fn store_prunes_expired_deleted_template_without_releases_or_inventory() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for name in ["old-deleted-template", "recent-deleted-template"] {
        delete_template(&db.pool, name).await?;
    }
    // Time passing: the old delete was requested past retention.
    pplx_space_template_test_fixtures::aged::template_delete_requested_eight_days_ago(
        &db.pool,
        "old-deleted-template",
    )
    .await?;

    let report = TombstoneRetentionStore::new(db.pool.clone())
        .prune_tombstones(Duration::from_secs(7 * 24 * 60 * 60), 100)
        .await?;

    assert_eq!(report.templates_deleted, 1);
    let old_exists = template_exists(&db.pool, "old-deleted-template").await?;
    let recent_exists = template_exists(&db.pool, "recent-deleted-template").await?;
    assert!(!old_exists);
    assert!(recent_exists);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn store_prunes_expired_deleted_sandbox_and_its_warm_pool_receipt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // Direct tombstones first: only the Direct census prune writes `deleted`
    // (`ingest::prune_census_absent_sandboxes`). A receipt is keyed by its
    // reserved sandbox id alone, with no foreign key to `sandboxes`, and the
    // prune retires the receipts of the ids it pruned whatever their
    // substrate.
    //
    // Then Kubernetes tombstones. No writer is known to leave one: that census
    // prune binds `managed_by` to Direct, as the initial public release's did,
    // and no Kubernetes path writes `deleted`. The prune's candidate predicate
    // (`l30_storage/sandbox/store/src/tombstone.rs:67`: lifecycle and age, no
    // substrate filter) still takes such a row, and this is the only test of
    // that predicate keeping a recent Kubernetes tombstone and its receipt.
    for managed_by in [SubstrateKind::Space, SubstrateKind::Kubernetes] {
        let old_sandbox = seed_aged_sandbox(
            &db.pool,
            managed_by,
            StoredSandboxLifecycle::Deleted.into(),
            8 * DAY,
        )
        .await?;
        let recent_sandbox = seed_aged_sandbox(
            &db.pool,
            managed_by,
            StoredSandboxLifecycle::Deleted.into(),
            Duration::from_secs(60 * 60),
        )
        .await?;
        for sandbox_id in [old_sandbox, recent_sandbox] {
            insert_pool_slot_receipt(&db.pool, sandbox_id, "bound").await?;
        }

        let report = TombstoneRetentionStore::new(db.pool.clone())
            .prune_tombstones(Duration::from_secs(7 * 24 * 60 * 60), 100)
            .await?;

        assert_eq!(report.deleted_sandboxes_deleted, 1, "{managed_by:?}");
        assert_eq!(report.storage_locations_detached, 0, "{managed_by:?}");
        let old_exists = sandbox_exists(&db.pool, old_sandbox).await?;
        assert!(!old_exists, "{managed_by:?}");
        assert_eq!(
            pool_slot_receipt_state(&db.pool, old_sandbox).await?,
            None,
            "{managed_by:?}"
        );
        assert_eq!(
            pool_slot_receipt_state(&db.pool, recent_sandbox).await?,
            Some("bound".to_string()),
            "{managed_by:?}"
        );
    }
    Ok(())
}

/// A census tombstone keeps its snapshots and their attached storage
/// locations, whose foreign key to `snapshots` is `ON DELETE RESTRICT`. Its
/// prune detaches them for the snapshot-storage sweeper instead of failing the
/// batch it shares with an ordinary tombstone, named snapshots included, and
/// reports how many it detached.
#[tokio::test(flavor = "current_thread")]
async fn store_prunes_deleted_sandbox_with_attached_storage_location_in_same_batch() -> TestResult {
    let db = pg_test_db().await?;
    let mut sandboxes = Vec::new();
    for _ in 0..2 {
        let sandbox_id = seed_aged_sandbox(
            &db.pool,
            SubstrateKind::Space,
            StoredSandboxLifecycle::Deleted.into(),
            8 * DAY,
        )
        .await?;
        sandboxes.push(sandbox_id);
    }
    publish_ready_disk_artifact(
        &db.pool,
        sandboxes[0],
        LocalArtifactId::new(),
        "s3://snapshots/tombstone-with-location",
    )
    .await?;
    // A named snapshot and a `full` one, each registered with its storage
    // location: three attached locations over three snapshots.
    for (kind, artifact_kind, origin, name, storage_uri) in [
        (
            SnapshotKind::Disk,
            ArtifactKind::Disk,
            ArtifactOrigin::Snapshot,
            Some("named"),
            NAMED_URI,
        ),
        (
            SnapshotKind::Full,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
            FULL_URI,
        ),
    ] {
        let snapshot = NewSnapshot::new(
            SnapshotId::new(),
            sandboxes[0],
            kind,
            SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(storage_uri)?,
        )
        .with_artifact(SnapshotArtifact::new(
            Some(LocalArtifactId::new()),
            artifact_kind,
            origin,
            name.map(SnapshotName::parse).transpose()?,
        )?);
        let mut tx = db.pool.begin().await?;
        pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
        tx.commit().await?;
    }
    // The fixture's pin update touched `updated_at`; age the row past
    // retention again.
    aged::last_updated_ago(&db.pool, sandboxes[0], 8 * DAY).await?;
    // Rows outside the candidate set keep their attached locations: a
    // tombstone still inside retention and an aged row in another lifecycle.
    let mut kept = Vec::new();
    for (stored, age, storage_uri) in [
        (
            StoredSandboxLifecycle::Deleted,
            DAY,
            "s3://snapshots/tombstone-inside-retention",
        ),
        (
            StoredSandboxLifecycle::Live(SandboxLifecycle::Stopped),
            8 * DAY,
            "s3://snapshots/stopped-past-retention",
        ),
    ] {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                lifecycle: stored.into(),
                ..SandboxSeed::default()
            },
        )
        .await?;
        let artifact = LocalArtifactId::new();
        publish_ready_disk_artifact(&db.pool, sandbox_id, artifact, storage_uri).await?;
        aged::last_updated_ago(&db.pool, sandbox_id, age).await?;
        kept.push((stored.as_str(), sandbox_id, artifact, storage_uri));
    }

    let report = TombstoneRetentionStore::new(db.pool.clone())
        .prune_tombstones(Duration::from_secs(7 * 24 * 60 * 60), 100)
        .await;

    let mut remaining = Vec::new();
    for &sandbox_id in &sandboxes {
        if sandbox_exists(&db.pool, sandbox_id).await? {
            remaining.push(sandbox_id);
        }
    }
    remaining.sort();
    let orphaned = orphaned_locations(&db.pool).await?;
    let mut locations: Vec<&str> = orphaned
        .iter()
        .map(String::as_str)
        .filter(|uri| {
            uri.starts_with("s3://snapshots/tombstone-")
                && *uri != "s3://snapshots/tombstone-inside-retention"
        })
        .collect();
    locations.sort_unstable();
    assert_eq!(
        remaining,
        Vec::<SandboxId>::new(),
        "both expired tombstones are pruned; prune returned {report:?}"
    );
    let report = report?;
    assert_eq!(report.deleted_sandboxes_deleted, 2);
    assert_eq!(
        report.storage_locations_detached, 3,
        "the census tombstone's three locations, none for the ordinary tombstone"
    );
    assert_eq!(
        locations,
        [
            FULL_URI,
            NAMED_URI,
            "s3://snapshots/tombstone-with-location",
        ],
        "every location is detached and stamped for the sweeper"
    );
    // (lifecycle, row exists, location attached, location orphaned)
    let mut kept_states = Vec::new();
    for (lifecycle, sandbox_id, artifact, storage_uri) in kept {
        let exists = sandbox_exists(&db.pool, sandbox_id).await?;
        let attached = ready_for_local_id(&db.pool, sandbox_id, artifact)
            .await?
            .is_some_and(|ready| ready.storage_connection_string == storage_uri);
        let orphaned = orphaned.iter().any(|uri| uri == storage_uri);
        kept_states.push((lifecycle, exists, attached, orphaned));
    }
    assert_eq!(
        kept_states,
        [
            ("deleted", true, true, false),
            ("stopped", true, true, false)
        ],
        "rows outside the candidates remain, their locations attached and unstamped"
    );
    Ok(())
}

/// The sandbox prune deletes only `deleted` tombstones: a row past retention
/// in any other stored lifecycle survives. `A`: pruned; `.`: kept.
#[tokio::test(flavor = "current_thread")]
async fn store_prunes_only_expired_deleted_sandboxes_of_every_stored_lifecycle() -> TestResult {
    const EXPECTED: &[&str] = &[
        "created           .",
        "creating          .",
        "starting          .",
        "started           .",
        "restoring         .",
        "pausing           .",
        "paused            .",
        "resuming          .",
        "suspending        .",
        "suspended         .",
        "stopping          .",
        "stopped           .",
        "deleting          .",
        "checkpointing     .",
        "quarantined       .",
        "failed            .",
        "deleted           A",
        "bogus             .",
        "_Suspended_       .",
    ];
    let db = pg_test_db().await?;
    let matrix = stored_lifecycle_matrix(["prune"], EXPECTED);
    let mut rows = Vec::new();
    for &(stored, [(_, pruned)]) in &matrix {
        let pruned = pruned.applies();
        let sandbox_id = seed_aged_sandbox(
            &db.pool,
            SubstrateKind::Kubernetes,
            Lifecycle::Text(stored.to_owned()),
            8 * DAY,
        )
        .await?;
        rows.push((stored, sandbox_id, pruned));
    }

    let report = TombstoneRetentionStore::new(db.pool.clone())
        .prune_tombstones(Duration::from_secs(7 * 24 * 60 * 60), 100)
        .await?;

    let mut mismatches = Vec::new();
    for (stored, sandbox_id, pruned) in rows {
        let exists = sandbox_exists(&db.pool, sandbox_id).await?;
        if exists == pruned {
            mismatches.push(format!("{stored}: row exists {exists}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    let expected_pruned = matrix
        .iter()
        .filter(|(_, [(_, pruned)])| pruned.applies())
        .count();
    assert_eq!(report.deleted_sandboxes_deleted, expected_pruned as u64);
    Ok(())
}

/// The direct-node tombstone prune must refuse a node whose only pinning
/// sandbox points at it via `target_node_id` (the at-rest case: suspended,
/// active NULL) — pinning the target half of the split placement gate — and
/// prune once that sandbox goes terminal.
#[tokio::test(flavor = "current_thread")]
async fn store_keeps_direct_tombstone_pinned_only_by_target_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_deleted_node(&db.pool, node_id, SubstrateKind::Space).await?;
    // No release's writer sets `node_direct.deleted_at`; only tests do. The
    // prune's target-node pin
    // (`direct::prune_expired_direct_node_tombstones`) still reads such a
    // row, and no other test pins a tombstone by its target node.
    sqlx::query(sql!(
        "INSERT INTO node_direct (node_id, node_api_endpoint, deleted_at)
         VALUES ($1, '10.0.0.13:9802', NOW() - INTERVAL '8 days')"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            lifecycle: SandboxLifecycle::Suspended.into(),
            target_node_id: Some(node_id),
            ..SandboxSeed::default()
        },
    )
    .await?;

    let store = TombstoneRetentionStore::new(db.pool.clone());
    let retention = Duration::from_secs(7 * 24 * 60 * 60);
    let report = store.prune_tombstones(retention, 100).await?;
    assert_eq!(
        report.direct_nodes_deleted, 0,
        "target-only-pinned tombstone must survive the prune"
    );
    assert_eq!(
        report.direct_node_tombstones, 1,
        "the pinned tombstone is still counted"
    );

    // The sandbox goes terminal as an abandoned restore does: Direct's
    // restore claim (`direct::claim_restore_lease`) moves it to `restoring`,
    // and an hour later, its lease lapsed, the transient-lifecycle sweeper
    // fails it (`sweeper::fail_aged_candidate`), keeping its target node.
    pplx_space_sandbox_store::direct::claim_restore_lease(&db.pool, sandbox_id, 60, Uuid::now_v7())
        .await?
        .ok_or("the restore lease wasn't claimed")?;
    aged::lifecycle_changed_an_hour_ago(&db.pool, sandbox_id).await?;
    aged::restore_lease_lapsed_an_hour_ago(&db.pool, sandbox_id).await?;
    sweeper::fail_aged_candidate(
        &db.pool,
        sandbox_id,
        SubstrateKind::Space.as_str(),
        SandboxLifecycle::Restoring,
        PositiveDuration::new_panic(Duration::from_secs(600)),
        FailGuard::Aged,
    )
    .await?
    .ok_or("the sweeper didn't fail the restore")?;
    let failed = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the failed sandbox's row is gone")?;
    if (
        failed.lifecycle.as_str(),
        failed.active_node_id,
        failed.target_node_id,
    ) != ("failed", None, Some(node_id))
    {
        return Err(format!("{sandbox_id} isn't failed and pinned only by its target").into());
    }
    let report = store.prune_tombstones(retention, 100).await?;
    assert_eq!(
        report.direct_nodes_deleted, 1,
        "terminal pinning releases the tombstone"
    );
    assert_eq!(
        report.direct_node_tombstones, 0,
        "the pruned tombstone is no longer counted"
    );
    Ok(())
}
