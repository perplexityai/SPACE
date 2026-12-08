use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_teardown::sandbox_reconcile_cleanup_refs;
use pplx_space_sql_locator::sql;
use std::time::Duration;

use super::*;
use sqlx::PgPool;

mod postgres_tests {

    use pplx_space_db_test_fixtures::{
        insert_pool_slot_receipt, pg_test_db, pg_test_db_with_max_connections,
        pool_slot_receipt_state,
    };
    use pplx_space_internal_api_server::{
        ClusterApiService,
        proto::{PublishNodeStateRequest, PublishedSandboxState, cluster_api_server::ClusterApi},
        publish_sandbox_states,
    };
    use pplx_space_node_test_fixtures::insert_ready_worker_node;
    use pplx_space_snapshot_model::{SnapshotId, SnapshotState};
    use uuid::Uuid;

    use super::*;

    use pplx_space_test_env::TestResult;

    async fn insert_sandbox(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
        insert_placed_sandbox(
            pool,
            sandbox_id,
            lifecycle,
            pplx_space_node_model::SubstrateKind::Kubernetes,
            crate::test_support::SeedPlacement::Unplaced,
        )
        .await
    }

    async fn insert_placed_sandbox(
        pool: &PgPool,
        sandbox_id: SandboxId,
        lifecycle: &str,
        managed_by: pplx_space_node_model::SubstrateKind,
        placement: crate::test_support::SeedPlacement,
    ) -> TestResult {
        let network_policy =
            serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
        crate::test_support::seed_sandbox(
            pool,
            crate::test_support::SandboxSeed {
                managed_by,
                network_policy_override: Some(&network_policy),
                placement,
                ..crate::test_support::SandboxSeed::new(
                    sandbox_id,
                    pplx_space_accounts::UserId::from_uuid(
                        pplx_space_db_test_fixtures::SEED_USER_ID,
                    ),
                    pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
                    lifecycle.parse()?,
                )
            },
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn port_enqueue_and_pending_backup_publication_do_not_deadlock() -> TestResult {
        race_port_reconciliation_with_pending_backup(PortOperation::Enqueue).await
    }

    #[tokio::test]
    async fn port_open_and_pending_backup_publication_do_not_deadlock() -> TestResult {
        race_port_reconciliation_with_pending_backup(PortOperation::Open).await
    }

    #[tokio::test]
    async fn port_close_and_pending_backup_publication_do_not_deadlock() -> TestResult {
        race_port_reconciliation_with_pending_backup(PortOperation::Close).await
    }

    #[derive(Clone, Copy, Debug)]
    enum PortOperation {
        Enqueue,
        Open,
        Close,
    }

    async fn race_port_reconciliation_with_pending_backup(operation: PortOperation) -> TestResult {
        use pplx_space_internal_api_server::{
            ClusterApiService,
            proto::{
                PendingLocalBackupReport, PublishNodeStateRequest, PublishedSandboxState,
                cluster_api_server::ClusterApi,
            },
        };
        use pplx_space_sbx_mgr_client::proto::{ArtifactKind, PendingLocalBackup};

        use crate::controllers::{
            sandbox::{SandboxController, fetch_sandbox},
            substrate::{Substrate, direct::DirectSubstrate},
        };

        async fn waiter(pool: &PgPool, blocker_pid: i32) -> TestResult<i32> {
            Ok(tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(pid) = sqlx::query_scalar(sql!(
                        "SELECT pid FROM pg_stat_activity
                         WHERE datname = current_database()
                           AND $1 = ANY(pg_blocking_pids(pid))"
                    ))
                    .bind(blocker_pid)
                    .fetch_optional(pool)
                    .await?
                    {
                        return Ok::<_, sqlx::Error>(pid);
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await??)
        }

        let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
        let pool = &db.pool;
        let node_id = NodeId::new();
        pplx_space_node_test_fixtures::insert_ready_worker_node(pool, node_id).await?;
        let sandbox_id = SandboxId::new();
        let arriving_sandbox_id = SandboxId::new();
        for id in [sandbox_id, arriving_sandbox_id] {
            insert_placed_sandbox(
                pool,
                id,
                "started",
                pplx_space_node_model::SubstrateKind::Kubernetes,
                crate::test_support::SeedPlacement::OnNode(Some(node_id)),
            )
            .await?;
        }
        let sandbox = fetch_sandbox(pool, sandbox_id)
            .await?
            .ok_or("missing sandbox fixture")?;
        // The port handlers only write database intent; the substrate is not called.
        let controller =
            SandboxController::new(Substrate::from_direct(DirectSubstrate::new(pool.clone())));

        let server = ClusterApiService::new(pool.clone());
        let census = |ids: &[SandboxId], pending_local_backups| {
            let mut request = tonic::Request::new(PublishNodeStateRequest {
                node_id: node_id.to_string(),
                sandbox_inventory_complete: true,
                sandboxes: ids
                    .iter()
                    .map(|id| PublishedSandboxState {
                        sandbox_id: id.to_string(),
                        present: true,
                        status: Some("started".to_owned()),
                        ..Default::default()
                    })
                    .collect(),
                pending_local_backups,
                ..Default::default()
            });
            request
                .extensions_mut()
                .insert(tonic::transport::server::TcpConnectInfo {
                    local_addr: None,
                    remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
                });
            request
        };
        ClusterApi::publish_node_state(&server, census(&[sandbox_id], None)).await?;

        // Pause the census after it has locked the trigger for a first-seen
        // sandbox, but before it mirrors the other sandbox's pending backup.
        sqlx::raw_sql(
            "CREATE FUNCTION pause_census_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM pg_advisory_xact_lock(14702);
                 RETURN NEW;
             END $$;
             CREATE TRIGGER pause_census_trigger AFTER UPDATE ON node_reconcile_triggers
               FOR EACH ROW EXECUTE FUNCTION pause_census_trigger();",
        )
        .execute(pool)
        .await?;
        let mut gate = pool.begin().await?;
        let gate_pid = sqlx::query_scalar(sql!(
            "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(14702)"
        ))
        .fetch_one(&mut *gate)
        .await?;
        let artifact = Uuid::now_v7();
        let publish = ClusterApi::publish_node_state(
            &server,
            census(
                &[sandbox_id, arriving_sandbox_id],
                Some(PendingLocalBackupReport {
                    pending: vec![PendingLocalBackup {
                        sandbox_id: sandbox_id.to_string(),
                        local_artifact_id: artifact.to_string(),
                        artifact_kind: ArtifactKind::Full as i32,
                    }],
                }),
            ),
        );
        let race = async {
            let publisher_pid = waiter(pool, gate_pid).await?;
            let enqueue = async {
                match operation {
                    PortOperation::Enqueue => enqueue_sandbox_reconcile_and_trigger(
                        &pplx_space_postgres_pool::Db::from(pool.clone()),
                        sandbox_id,
                        &[ReconcileRef::sandbox_desired_state(sandbox_id)],
                        ReconcileReason::SandboxPortExposureUpdated,
                    )
                    .await
                    .map_err(|error| format!("{error:?}"))?
                    .map(|_| ())
                    .ok_or_else(|| "sandbox has no placement".to_owned()),
                    PortOperation::Open => controller
                        .open_sandbox_port(
                            &pplx_space_postgres_pool::Db::from(pool.clone()),
                            &sandbox,
                            8080,
                            None,
                            None,
                            "api",
                        )
                        .await
                        .map(|_| ())
                        .map_err(|error| format!("{error:?}")),
                    PortOperation::Close => controller
                        .close_sandbox_port(
                            &pplx_space_postgres_pool::Db::from(pool.clone()),
                            &sandbox,
                            8080,
                            None,
                        )
                        .await
                        .map(|_| ())
                        .map_err(|error| format!("{error:?}")),
                }
            };
            let resume = async {
                waiter(pool, publisher_pid).await?;
                gate.rollback().await?;
                TestResult::Ok(())
            };
            let (enqueue, resume) = tokio::join!(enqueue, resume);
            resume?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(enqueue)
        };
        let (publish, enqueue) = tokio::time::timeout(Duration::from_secs(12), async {
            tokio::join!(publish, race)
        })
        .await?;
        let enqueue = enqueue?;
        assert!(
            publish.is_ok() && enqueue.is_ok(),
            "publish={publish:?}, port {operation:?}={enqueue:?}"
        );
        let mirrored =
            pplx_space_sandbox_store::test_support::reads::node_local_backup_rows(pool, node_id)
                .await?
                .into_iter()
                .find(|row| row.sandbox_id == sandbox_id)
                .ok_or("the census must mirror the sandbox's pending backup")?;
        assert_eq!(mirrored.artifact_id.as_uuid(), artifact);
        Ok(())
    }

    /// A ready full snapshot of `sandbox_id`, and the id of its storage
    /// location.
    async fn insert_snapshot_with_storage_location(
        pool: &PgPool,
        sandbox_id: SandboxId,
        snapshot_id: SnapshotId,
    ) -> TestResult<Uuid> {
        insert_snapshot_with_state(pool, sandbox_id, snapshot_id, SnapshotState::Ready).await
    }

    async fn insert_snapshot_with_state(
        pool: &PgPool,
        sandbox_id: SandboxId,
        snapshot_id: SnapshotId,
        state: SnapshotState,
    ) -> TestResult<Uuid> {
        crate::test_support::insert_snapshot(
            pool,
            &pplx_space_snapshot_store::NewSnapshot::new(
                snapshot_id,
                sandbox_id,
                pplx_space_snapshot_model::SnapshotKind::Full,
                state,
                pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
                format!("s3://test-bucket/snapshots/{snapshot_id}?region=us-east-1").parse()?,
            ),
        )
        .await
    }

    async fn sandbox_exists(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
        Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
            .await?
            .is_some())
    }

    async fn snapshot_rows_for_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
        let rows = pplx_space_snapshot_store::listing::stored_for_sandbox(pool, sandbox_id).await?;
        Ok(i64::try_from(rows.len())?)
    }

    /// A location's `snapshot_id` references its snapshot and is unique, so
    /// the snapshot's read finds every location that names it.
    async fn storage_location_rows_for_snapshot(
        pool: &PgPool,
        snapshot_id: SnapshotId,
    ) -> TestResult<i64> {
        let located = pplx_space_snapshot_store::get(pool, snapshot_id)
            .await?
            .is_some_and(|snapshot| snapshot.storage_location().is_some());
        Ok(i64::from(located))
    }

    /// The orphan storage location `storage_location_id`, if it is one:
    /// detached from its snapshot (`snapshot_id` NULL) and stamped
    /// `orphaned_at`. Every writer that orphans a location sets both, and the
    /// orphan read checks both.
    async fn storage_location_orphan(
        pool: &PgPool,
        storage_location_id: Uuid,
    ) -> TestResult<Option<pplx_space_snapshot_store::orphan_locations::OrphanLocation>> {
        Ok(
            pplx_space_snapshot_store::orphan_locations::page(pool, None, 100, None)
                .await?
                .into_iter()
                .find(|location| location.id == storage_location_id),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finalize_sandbox_db_delete_orphans_suspended_snapshot_storage_locations() -> TestResult
    {
        let db = pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let snapshot_id = SnapshotId::new();

        insert_sandbox(&db.pool, sandbox_id, "suspended").await?;
        let storage_location_id =
            insert_snapshot_with_storage_location(&db.pool, sandbox_id, snapshot_id).await?;

        finalize_sandbox_db_delete(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            sandbox_id,
        )
        .await?;

        assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
        assert_eq!(snapshot_rows_for_sandbox(&db.pool, sandbox_id).await?, 0);
        // Storage-location row survives (detached from snapshot, stamped
        // orphaned_at) for the S3 sweeper to reap.
        assert_eq!(
            storage_location_rows_for_snapshot(&db.pool, snapshot_id).await?,
            0
        );
        let orphan = storage_location_orphan(&db.pool, storage_location_id).await?;
        assert!(
            orphan.is_some(),
            "storage_location row should survive sandbox delete, its snapshot_id NULL and \
             orphaned_at stamped"
        );
        assert_eq!(
            orphan.map(|location| location.storage_connection_string),
            Some(format!(
                "s3://test-bucket/snapshots/{snapshot_id}?region=us-east-1"
            )),
            "the orphan keeps the route the S3 sweeper reaps"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finalize_sandbox_db_delete_retires_warm_pool_receipt() -> TestResult {
        let db = pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        insert_sandbox(&db.pool, sandbox_id, "stopped").await?;
        insert_pool_slot_receipt(&db.pool, sandbox_id, "bound").await?;

        finalize_sandbox_db_delete(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            sandbox_id,
        )
        .await?;

        assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
        assert_eq!(pool_slot_receipt_state(&db.pool, sandbox_id).await?, None);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finalize_sandbox_db_delete_succeeds_without_snapshots() -> TestResult {
        let db = pg_test_db().await?;
        let sandbox_id = SandboxId::new();

        insert_sandbox(&db.pool, sandbox_id, "started").await?;

        finalize_sandbox_db_delete(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            sandbox_id,
        )
        .await?;

        assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
        Ok(())
    }

    /// User-facing DELETE must refuse to orphan storage-location
    /// rows while a suspend-snapshot upload is still in flight
    /// (`snapshots.state = 'creating'`). Otherwise the orphan-on-
    /// delete path would race vol-mgr writing to the same S3
    /// prefix and leak objects with no DB anchor for the sweeper.
    #[tokio::test(flavor = "current_thread")]
    async fn finalize_sandbox_db_delete_user_initiated_refuses_in_flight_upload() -> TestResult {
        let db = pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let creating_snapshot_id = SnapshotId::new();

        insert_sandbox(&db.pool, sandbox_id, "suspending").await?;
        insert_snapshot_with_state(
            &db.pool,
            sandbox_id,
            creating_snapshot_id,
            SnapshotState::Creating,
        )
        .await?;

        let result = finalize_sandbox_db_delete_user_initiated(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            sandbox_id,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(FinalizeSandboxDbDeleteError::InFlightSuspendUpload { .. })
            ),
            "expected InFlightSuspendUpload, got {result:?}"
        );

        // Sandbox row must survive — nothing was deleted.
        assert!(sandbox_exists(&db.pool, sandbox_id).await?);
        assert_eq!(
            snapshot_rows_for_sandbox(&db.pool, sandbox_id).await?,
            1,
            "creating snapshot row must remain after a refused DELETE"
        );
        Ok(())
    }

    /// Companion to the refusal test: when every snapshot is
    /// already `ready` (upload done), the user-initiated DELETE
    /// proceeds exactly like the unguarded path — orphan
    /// stamped, sandbox + snapshots deleted.
    #[tokio::test(flavor = "current_thread")]
    async fn finalize_sandbox_db_delete_user_initiated_proceeds_when_ready() -> TestResult {
        let db = pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let snapshot_id = SnapshotId::new();

        insert_sandbox(&db.pool, sandbox_id, "suspended").await?;
        let storage_location_id =
            insert_snapshot_with_storage_location(&db.pool, sandbox_id, snapshot_id).await?;

        finalize_sandbox_db_delete_user_initiated(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            sandbox_id,
        )
        .await?;

        assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
        assert_eq!(snapshot_rows_for_sandbox(&db.pool, sandbox_id).await?, 0);
        let orphan = storage_location_orphan(&db.pool, storage_location_id).await?;
        assert!(
            orphan.is_some(),
            "storage_location row should survive sandbox delete, its snapshot_id NULL and \
             orphaned_at stamped"
        );
        assert_eq!(
            orphan.map(|location| location.storage_connection_string),
            Some(format!(
                "s3://test-bucket/snapshots/{snapshot_id}?region=us-east-1"
            )),
            "the orphan keeps the route the S3 sweeper reaps"
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::present(Some(true))]
    #[case::absent(Some(false))]
    #[case::omitted(None)]
    #[tokio::test(flavor = "current_thread")]
    async fn user_delete_finalization_racing_publication_does_not_deadlock(
        #[case] present: Option<bool>,
    ) -> TestResult {
        let db = pg_test_db_with_max_connections(4).await?;
        let node_id = NodeId::new();
        let sandbox_id = SandboxId::new();
        insert_ready_worker_node(&db.pool, node_id).await?;
        let lifecycle = if present == Some(true) {
            "started"
        } else {
            "stopped"
        };
        insert_placed_sandbox(
            &db.pool,
            sandbox_id,
            lifecycle,
            if present == Some(true) {
                pplx_space_node_model::SubstrateKind::Kubernetes
            } else {
                pplx_space_node_model::SubstrateKind::Space
            },
            crate::test_support::SeedPlacement::OnNode(Some(node_id)),
        )
        .await?;

        let mut state = PublishedSandboxState {
            sandbox_id: sandbox_id.to_string(),
            status: Some(lifecycle.to_owned()),
            present: true,
            ..Default::default()
        };
        let mut tx = pplx_space_postgres_pool::Db::from(db.pool.clone())
            .begin()
            .await?;
        publish_sandbox_states(&mut tx, node_id, std::slice::from_ref(&state)).await?;
        tx.commit().await?;
        if present.is_none() {
            // Give the prune's DELETE a snapshot inventory row to visit.
            // Otherwise PostgreSQL can drain its two write CTEs in either
            // order without scanning their results.
            pplx_space_sandbox_store::snapshot_inventory::upsert_published(
                &db.pool,
                &[sandbox_id],
                serde_json::json!([{
                    "sandbox_id": sandbox_id,
                    "snapshot_id": "observed-snapshot",
                    "type": "disk",
                    "state": "ready",
                }]),
            )
            .await?;
        }
        if present == Some(true) {
            let mut tx = db.pool.begin().await?;
            pplx_space_sandbox_store::delete::mark_deleting(&mut *tx, sandbox_id).await?;
            tx.commit().await?;
            let lifecycle = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
                .await?
                .ok_or("missing sandbox fixture")?
                .lifecycle;
            if lifecycle != "deleting" {
                return Err(format!("the sandbox stayed {lifecycle}").into());
            }
        }

        // Pause finalization at the fork-operation check, after it locks the
        // sandbox row. The publication then either updates observed state and
        // activity, removes an explicitly absent row, or prunes an omitted
        // sandbox in a full census. Wait for both writers to
        // block before releasing the gate so their overlap is deterministic.
        let mut gate = db.pool.begin().await?;
        sqlx::query(sql!(
            "LOCK TABLE public_operations IN ACCESS EXCLUSIVE MODE"
        ))
        .execute(&mut *gate)
        .await?;
        let wait_for_writers = async |expected| {
            tokio::time::timeout(Duration::from_secs(5), async {
                while sqlx::query_scalar::<_, i64>(sql!(
                    "SELECT COUNT(*) FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'"
                ))
                .fetch_one(&db.pool)
                .await?
                    < expected
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                TestResult::Ok(())
            })
            .await?
        };

        let pool = db.pool.clone();
        let delete = tokio::spawn(async move {
            finalize_sandbox_db_delete_user_initiated(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                sandbox_id,
            )
            .await
        });
        wait_for_writers(1).await?;

        if present == Some(true) {
            state.uptime = Some("1m".to_owned());
            state.last_access_at = Some(prost_types::Timestamp {
                seconds: 1_900_000_000,
                nanos: 0,
            });
        }
        let pool = db.pool.clone();
        let publish = tokio::spawn(async move {
            if let Some(present) = present {
                state.present = present;
                let mut tx = pplx_space_postgres_pool::Db::from(pool.clone())
                    .begin()
                    .await?;
                publish_sandbox_states(&mut tx, node_id, &[state]).await?;
                tx.commit().await?;
            } else {
                let mut request = tonic::Request::new(PublishNodeStateRequest {
                    node_id: node_id.to_string(),
                    sandbox_inventory_complete: true,
                    ..Default::default()
                });
                request
                    .extensions_mut()
                    .insert(tonic::transport::server::TcpConnectInfo {
                        local_addr: None,
                        remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
                    });
                ClusterApiService::new(pool)
                    .publish_node_state(request)
                    .await?;
            }
            TestResult::Ok(())
        });
        wait_for_writers(2).await?;
        gate.commit().await?;

        let (deleted, published) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(delete, publish)
        })
        .await?;
        let (deleted, published) = (deleted?, published?);
        assert!(
            deleted.is_ok() && published.is_ok(),
            "delete: {deleted:?}; publication: {published:?}"
        );
        assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
        Ok(())
    }
}

#[test]
fn sandbox_reconcile_cleanup_refs_cover_entity_scoped_facets_only() {
    let sandbox_id = SandboxId::from_uuid("019d84bd-280d-7331-99c6-b63377f3a3a2".parse().unwrap());
    let refs = sandbox_reconcile_cleanup_refs(sandbox_id);

    assert_eq!(
        refs,
        vec![
            ReconcileElementRef::network_policy(NetworkPolicyTarget::sandbox(sandbox_id)),
            ReconcileElementRef::sandbox_desired_state(sandbox_id),
            ReconcileElementRef::sandbox_inventory(sandbox_id),
        ]
    );
    assert!(
        refs.iter()
            .all(|reference| !reference.element_string().is_empty())
    );
}
