use pplx_space_snapshot_model::LocalArtifactId;

use super::*;

#[test]
fn poisoned_inventory_connection_returns_error_without_running_the_mutation() {
    let db = crate::db::SharedConnection::new(crate::db::test_conn());
    let poison = db.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = poison.lock().unwrap();
            panic!("poison fixture");
        })
        .join()
        .is_err()
    );
    let mut called = false;
    let result = db.with_connection(|_| {
        called = true;
    });
    assert!(matches!(result, Err(InventoryError::DatabaseMutexPoisoned)));
    assert!(!called);
    assert!(db.is_poisoned());
}
use crate::service::cleanup_support::{
    CleanupCompletion, CleanupLockGuard, CleanupLockMap, CleanupLockTryResult,
    OwnedCleanupFenceGuard,
};

use crate::service::suspend_snapshot_publication::{
    canonical_suspend_snapshot_dir, write_full_suspend_artifact,
};
use crate::service::tests::service_tests::insert_test_sandbox;

#[test]
fn orphan_materialization_requires_observed_authority_without_overwriting_a_new_owner() {
    for (live, authority, row_appears) in [
        (false, Ok(None), false),
        (true, Ok(None), false),
        (
            false,
            Err(Status::unavailable("receiver restarting")),
            false,
        ),
        (true, Err(Status::unavailable("receiver restarting")), false),
        (false, inventory_execution_for_test(SandboxId::new()), false),
        (false, inventory_execution_for_test(SandboxId::new()), true),
    ] {
        let db = crate::db::SharedConnection::new(crate::db::test_conn());
        let cache = tempfile::tempdir().unwrap();
        let run = tempfile::tempdir().unwrap();
        let id = SandboxId::new();
        std::fs::create_dir(cache.path().join(id.to_string())).unwrap();
        if live {
            let runtime = run.path().join(id.to_string());
            std::fs::create_dir(&runtime).unwrap();
            std::os::unix::fs::symlink(cache.path(), runtime.join("fc.pid")).unwrap();
        }
        let appeared = std::cell::Cell::new(None);
        let observed = authority.as_ref().ok().copied().flatten();
        let report = reconcile_sandbox_inventory_ids(
            &db,
            SandboxInventoryPaths::new(cache.path(), run.path()),
            vec![id],
            if live { vec![id] } else { Vec::new() },
            if live { vec![id] } else { Vec::new() },
            ReconcileSource::Test,
            InventoryOwnershipGuards::new(inventory_cleanup_guard_for_test, |_| Some(()), &|_| {
                let conn = db
                    .try_lock()
                    .expect("receiver inspection must not hold SQLite");
                if row_appears {
                    insert_test_sandbox(&conn, &id.to_string(), SandboxState::Created);
                    appeared.set(crate::db::node_execution_fence(&conn, &id.to_string()).unwrap());
                }
                authority.clone()
            }),
        )
        .unwrap();
        let conn = db.lock().unwrap();
        let row = crate::db::get_sandbox(&conn, &id.to_string()).unwrap();
        if row_appears {
            assert!(report.changed_ids().is_empty());
            assert_eq!(
                row.unwrap().state,
                SandboxStatus::from(SandboxState::Created)
            );
            assert_eq!(
                crate::db::node_execution_fence(&conn, &id.to_string()).unwrap(),
                appeared.get()
            );
        } else if authority.is_err() || (live && observed.is_none()) {
            assert!(
                row.is_none(),
                "unconfirmed authority must not poison a durable cleanup retry"
            );
            assert!(report.changed_ids().is_empty());
        } else {
            assert_eq!(report.changed_ids(), vec![id]);
            assert_eq!(
                row.unwrap().state,
                SandboxStatus::from(SandboxState::Quarantined)
            );
            let fence = crate::db::node_execution_fence(&conn, &id.to_string())
                .unwrap()
                .unwrap();
            if let Some(observed) = observed {
                assert_eq!(fence, observed);
            }
            let retired = crate::db::test_fixtures::node_execution_retired(&conn, id).unwrap();
            assert_eq!(retired, observed.is_none());
        }
    }
}

#[tokio::test]
async fn orphan_authority_reaches_cleanup_and_is_never_refreshed_on_rejection() {
    use pplx_space_node_mgr_client::proto::{
        CleanupSandboxResponse, InspectSandboxRequest, InspectSandboxResponse,
    };
    use pplx_space_sandbox_model::SandboxActivationAttemptId;

    let root = tempfile::tempdir().unwrap();
    let socket = root.path().join("node.sock");
    let cache = root.path().join("cache");
    let run = root.path().join("run");
    let id = SandboxId::new();
    std::fs::create_dir(&cache).unwrap();
    std::fs::create_dir_all(run.join(id.to_string())).unwrap();
    std::os::unix::fs::symlink(&cache, run.join(id.to_string()).join("fc.pid")).unwrap();
    let db = crate::db::SharedConnection::new(crate::db::test_conn());
    let receiver = Arc::new(Mutex::new(Err(Status::unavailable("receiver restarting"))));
    let inspections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let inspect = tower::service_fn({
        let receiver = receiver.clone();
        let inspections = inspections.clone();
        let db = db.clone();
        move |request: Request<InspectSandboxRequest>| {
            drop(
                db.try_lock()
                    .expect("receiver inspection must not hold SQLite"),
            );
            assert!(request.get_ref().execution_only);
            inspections.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let authority: Result<Option<ExecutionFence>, Status> =
                receiver.lock().unwrap().clone();
            async move {
                Ok::<_, Status>(Response::new(InspectSandboxResponse {
                    execution_fence: authority?.map(Into::into),
                    ..Default::default()
                }))
            }
        }
    });
    let cleanup = tower::service_fn({
        let receiver = receiver.clone();
        move |request: Request<CleanupSandboxRequest>| {
            let authority = receiver.lock().unwrap().clone();
            async move {
                let authority = authority?.unwrap();
                let requested =
                    ExecutionFence::try_from(request.get_ref().execution_fence.as_ref().unwrap())?;
                if !requested.owns(authority.current()) {
                    return Err(Status::failed_precondition("execution mismatch"));
                }
                Ok::<_, Status>(Response::new(CleanupSandboxResponse {
                    retained_execution_id: Some(authority.current().to_string()),
                    ..Default::default()
                }))
            }
        }
    });
    let rpc = tower::service_fn(move |request: http::Request<tonic::body::Body>| {
        let inspect = inspect.clone();
        let cleanup = cleanup.clone();
        async move {
            let response = if request.uri().path().ends_with("/InspectSandbox") {
                tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(inspect, request)
                    .await
            } else {
                assert!(request.uri().path().ends_with("/CleanupSandbox"));
                tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(cleanup, request)
                    .await
            };
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(listener),
    ));
    let channel = pplx_space_common_grpc::connect_uds_channel("orphan-authority", &socket)
        .await
        .unwrap();
    let mut client =
        NodeManagerGrpcClient::new(pplx_space_common_grpc::trace_grpc_client_transport(channel));
    let reconcile = || {
        let (db, client, cache, run) = (db.clone(), client.clone(), cache.clone(), run.clone());
        tokio::task::spawn_blocking(move || {
            let observe = orphan_execution_observer(client, CancellationToken::new());
            reconcile_sandbox_inventory_ids(
                &db,
                SandboxInventoryPaths::new(&cache, &run),
                Vec::new(),
                vec![id],
                vec![id],
                ReconcileSource::Test,
                InventoryOwnershipGuards::new(
                    inventory_cleanup_guard_for_test,
                    |_| Some(()),
                    &observe,
                ),
            )
            .unwrap()
        })
    };
    assert!(reconcile().await.unwrap().changed_ids().is_empty());
    assert!(!crate::db::sandbox_exists(&db.lock().unwrap(), &id.to_string()).unwrap());
    let original = ExecutionFence::new(
        SandboxActivationAttemptId::new(),
        Some(SandboxActivationAttemptId::new()),
    );
    *receiver.lock().unwrap() = Ok(Some(original));
    assert_eq!(reconcile().await.unwrap().changed_ids(), vec![id]);
    assert_eq!(
        crate::db::node_execution_fence(&db.lock().unwrap(), &id.to_string()).unwrap(),
        Some(original)
    );
    super::super::cleanup_support::cleanup_sandbox_via_node(
        &db,
        &mut client,
        &id.to_string(),
        true,
        "orphan-test",
    )
    .await
    .unwrap();
    let acknowledged =
        crate::db::node_execution_fence(&db.lock().unwrap(), &id.to_string()).unwrap();
    assert_eq!(
        acknowledged,
        Some(ExecutionFence::new(original.current(), None))
    );
    *receiver.lock().unwrap() = Ok(Some(ExecutionFence::new(
        SandboxActivationAttemptId::new(),
        None,
    )));
    for _ in 0..2 {
        let error = super::super::cleanup_support::cleanup_sandbox_via_node(
            &db,
            &mut client,
            &id.to_string(),
            true,
            "orphan-test",
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            crate::db::node_execution_fence(&db.lock().unwrap(), &id.to_string()).unwrap(),
            acknowledged
        );
    }
    assert_eq!(
        inspections.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "cleanup must not refresh authority after rejection"
    );
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

#[test]
fn inventory_preserves_malformed_rows_without_blocking_healthy_progress() {
    let conn = crate::db::test_conn();
    let cache = tempfile::tempdir().unwrap();
    let run = tempfile::tempdir().unwrap();
    let malformed = SandboxId::new();
    let stale = SandboxId::new();
    for id in [malformed, stale] {
        insert_test_sandbox(&conn, &id.to_string(), SandboxState::Stopped);
    }
    crate::db::test_fixtures::corrupt::process_env_not_json(&conn, &malformed.to_string());
    let report =
        reconcile_sandbox_inventory_in(&conn, cache.path(), run.path(), ReconcileSource::Test)
            .unwrap();
    assert_eq!(report.changed_ids(), vec![stale]);
    assert!(crate::db::sandbox_exists(&conn, &malformed.to_string()).unwrap());
    assert!(!crate::db::sandbox_exists(&conn, &stale.to_string()).unwrap());
}

#[cfg(unix)]
#[test]
fn inventory_does_not_treat_an_unreadable_cache_path_as_absence() {
    let conn = crate::db::test_conn();
    let cache = tempfile::tempdir().unwrap();
    let run = tempfile::tempdir().unwrap();
    let id = SandboxId::new();
    insert_test_sandbox(&conn, &id.to_string(), SandboxState::Stopped);
    let root = cache.path().join(id.to_string());
    std::os::unix::fs::symlink(&root, &root).unwrap();
    let report =
        reconcile_sandbox_inventory_in(&conn, cache.path(), run.path(), ReconcileSource::Test)
            .unwrap();
    assert!(report.changed_ids().is_empty());
    assert!(crate::db::sandbox_exists(&conn, &id.to_string()).unwrap());
}

struct SecondCallMutatingInventoryDb<Mutation> {
    conn: std::cell::RefCell<crate::db::Connection>,
    calls: std::cell::Cell<usize>,
    mutation: Mutation,
}

impl<Mutation> InventoryDbAccess for SecondCallMutatingInventoryDb<Mutation>
where
    Mutation: Fn(&crate::db::Connection),
{
    fn with_connection<T>(
        &self,
        operation: impl FnOnce(&crate::db::Connection) -> T,
    ) -> Result<T, InventoryError> {
        let call = self.calls.get();
        self.calls.set(call + 1);
        let conn = self.conn.borrow_mut();
        if call == 1 {
            (self.mutation)(&conn);
        }
        Ok(operation(&conn))
    }
}

fn try_cleanup_guard(locks: &CleanupLockMap, sandbox_id: &str) -> CleanupLockTryResult {
    let lock = {
        let mut entries = locks.lock().expect("cleanup lock map poisoned");
        Arc::clone(
            entries
                .entry(sandbox_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    };
    CleanupLockGuard::new(Arc::clone(locks), sandbox_id.to_string(), lock).try_acquire_owned()
}

fn acquired_cleanup_guard(locks: &CleanupLockMap, sandbox_id: &str) -> OwnedCleanupFenceGuard {
    match try_cleanup_guard(locks, sandbox_id) {
        CleanupLockTryResult::Acquired(guard) => guard,
        CleanupLockTryResult::Busy => panic!("cleanup lock must be free"),
    }
}

#[tokio::test]
async fn row_cleanup_retires_policy_only_after_identity_is_deleted() {
    use crate::service::cleanup::SynchronousCleanupRequest;

    for completion in [CleanupCompletion::DeleteRow, CleanupCompletion::MarkStopped] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        let state = if completion.deletes_row() {
            SandboxState::Deleting
        } else {
            SandboxState::Stopping
        };
        insert_test_sandbox(&conn, &id, state);
        let service = SandboxManagerService::for_test(conn);
        let queue = &service.network_policy_reconcile_queue;
        queue.enqueue(id.clone());
        let old_attempt = queue.take_pending(&Default::default(), 1).pop().unwrap();
        queue.enqueue(id.clone());
        let uuid8 = service.lookup_sandbox(&id).unwrap().uuid8;
        service
            .run_cleanup_to_completion_with_node_dispatch_and_admission(
                SynchronousCleanupRequest {
                    sandbox_id: &id,
                    uuid8: uuid8.as_str(),
                    keep_filesystem: !completion.deletes_row(),
                    context: "policy retirement test",
                    completion,
                    published_artifact: None,
                    immediate_kill: false,
                    guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                },
                None,
                None,
                || async { Ok(()) },
                |()| async { Ok(()) },
            )
            .await
            .unwrap();
        let deleted = completion.deletes_row();
        assert_eq!(queue.drain_pending().contains(&id), !deleted);
        queue.finish_attempt(old_attempt, Some("late failure"), Duration::ZERO);
        assert_eq!(
            queue.promote_due_retries(tokio::time::Instant::now()),
            usize::from(!deleted)
        );
        assert_eq!(service.lookup_sandbox(&id).is_ok(), !deleted);
    }
}

#[tokio::test]
async fn inventory_retires_registries_atomically_and_retries_busy_registrations() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::for_test(conn);
    let cache = tempfile::tempdir().unwrap();
    let run = tempfile::tempdir().unwrap();
    service.network_policy_reconcile_queue.enqueue(id.clone());
    service.retire_sandbox_registrations(&id).await;
    assert!(
        service
            .network_policy_reconcile_queue
            .drain_pending()
            .contains(&id),
        "stopped row must retain its policy obligation"
    );
    service.watchdog.rearm_sandbox_from_db(&id).await;
    let jail = tempfile::tempdir().unwrap();
    service
        .watchdog
        .vm_outputs_for_test()
        .attach_at(&id, 1, jail.path().to_path_buf());
    service
        .snapshot_scheduler
        .add_sandbox(id.clone(), "seed".into())
        .await;
    service.auto_lifecycle.record_wake_completed(&id);
    service.network_policy_reconcile_queue.enqueue(id.clone());
    let wake = service.auto_lifecycle.wake_lock(&id);
    let wake_guard = wake.lock().await;
    let reconcile = || {
        reconcile_sandbox_inventory_ids(
            &service.db,
            SandboxInventoryPaths::new(cache.path(), run.path()),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            ReconcileSource::Test,
            InventoryOwnershipGuards::new(
                |id: &str| service.try_cleanup_fence(id),
                |id: SandboxId| service.auto_lifecycle.try_staging_guard(&id.to_string()),
                &inventory_execution_for_test,
            )
            .with_retirement(|id: &str| {
                let retire = service.try_registration_retirement(id)?;
                let db = &service.db;
                Some(move || {
                    assert!(matches!(db.try_lock(), Err(std::sync::TryLockError::WouldBlock)),
                        "same-ID insertion must remain excluded until old policy obligations are retired");
                    retire();
                })
            }),
        )
        .unwrap()
    };
    let busy = service.snapshot_scheduler.try_retirement(&id).unwrap();
    assert!(reconcile().changed_ids().is_empty());
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &id)
            .unwrap()
            .is_some()
    );
    assert!(service.watchdog.get_health(&id).await.is_some());
    assert!(service.watchdog.vm_outputs_for_test().is_attached(&id));
    drop(busy);

    assert_eq!(reconcile().removed_ids.len(), 1);
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &id)
            .unwrap()
            .is_none()
    );
    assert!(service.watchdog.get_health(&id).await.is_none());
    assert!(service.watchdog.sidecar_info_for_test(&id).await.is_none());
    assert!(!service.watchdog.vm_outputs_for_test().is_attached(&id));
    assert!(!service.snapshot_scheduler.is_active(&id).await);
    assert!(
        service
            .auto_lifecycle
            .since_last_wake_completed(&id)
            .is_none()
    );
    assert!(
        service
            .network_policy_reconcile_queue
            .take_pending(&Default::default(), 1)
            .is_empty()
    );
    assert!(Arc::ptr_eq(&wake, &service.auto_lifecycle.wake_lock(&id)));
    drop(wake_guard);
}

#[test]
fn inventory_does_not_delete_starting_activation_episode_before_runtime_appears() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    insert_test_sandbox(&conn, &sandbox_id_string, SandboxState::Created);

    let episode = crate::db::begin_activation(
        &conn,
        &sandbox_id_string,
        SandboxState::Created,
        crate::db::ActivationKind::ColdStart,
        None,
        None,
    )
    .expect("activation claim")
    .expect("activation must claim the created row");

    let report = reconcile_sandbox_inventory_in(
        &conn,
        cache_dir.path(),
        run_dir.path(),
        ReconcileSource::Test,
    )
    .expect("inventory reconcile");

    assert!(report.changed_ids().is_empty());
    let row = crate::db::get_sandbox(&conn, &sandbox_id_string)
        .expect("read sandbox")
        .expect("inventory must preserve the activation-owned row");
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Starting));
    let current_episode = crate::db::cleanup_episode(&conn, &sandbox_id_string)
        .expect("read cleanup episode")
        .expect("inventory must preserve the activation episode");
    assert_eq!(current_episode.id, episode.id);
    assert!(
        current_episode.requested_at.is_none(),
        "inventory must not turn a live activation into cleanup work"
    );
}

#[test]
fn orphan_materialization_rechecks_filesystem_after_acquiring_database_mutex() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_root = cache_dir.path().join(sandbox_id.to_string());
    std::fs::create_dir_all(sandbox_root.join("instance")).expect("create sandbox cache");
    std::fs::write(sandbox_root.join("instance/rootfs.ext4"), b"rootfs")
        .expect("write rootfs evidence");
    let db = SecondCallMutatingInventoryDb {
        conn: std::cell::RefCell::new(conn),
        calls: std::cell::Cell::new(0),
        mutation: move |_: &crate::db::Connection| {
            std::fs::remove_dir_all(&sandbox_root).expect("remove stale filesystem evidence");
        },
    };

    let report = reconcile_sandbox_inventory_ids(
        &db,
        SandboxInventoryPaths::new(cache_dir.path(), run_dir.path()),
        vec![sandbox_id],
        Vec::new(),
        Vec::new(),
        ReconcileSource::Test,
        InventoryOwnershipGuards::new(
            inventory_cleanup_guard_for_test,
            |_: SandboxId| Some(()),
            &inventory_execution_for_test,
        ),
    )
    .expect("inventory reconcile");

    assert!(report.changed_ids().is_empty());
    assert!(
        crate::db::get_sandbox(&db.conn.borrow(), &sandbox_id.to_string())
            .expect("read sandbox")
            .is_none(),
        "evidence removed while waiting for SQLite must not be materialized"
    );
}

#[test]
fn stale_row_rechecks_filesystem_after_acquiring_database_mutex() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    insert_test_sandbox(&conn, &sandbox_id_string, SandboxState::Stopped);
    let sandbox_root = cache_dir.path().join(&sandbox_id_string);
    let db = SecondCallMutatingInventoryDb {
        conn: std::cell::RefCell::new(conn),
        calls: std::cell::Cell::new(0),
        mutation: move |_: &crate::db::Connection| {
            std::fs::create_dir_all(&sandbox_root).expect("restore filesystem evidence");
        },
    };

    let report = reconcile_sandbox_inventory_ids(
        &db,
        SandboxInventoryPaths::new(cache_dir.path(), run_dir.path()),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        ReconcileSource::Test,
        InventoryOwnershipGuards::new(
            inventory_cleanup_guard_for_test,
            |_: SandboxId| Some(()),
            &inventory_execution_for_test,
        ),
    )
    .expect("inventory reconcile");

    assert!(report.changed_ids().is_empty());
    assert!(
        crate::db::get_sandbox(&db.conn.borrow(), &sandbox_id_string)
            .expect("read sandbox")
            .is_some(),
        "filesystem evidence restored while waiting for SQLite must preserve the row"
    );
}

#[test]
fn nested_materialization_database_failure_is_classified_as_database_error() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    let snapshot_dir = canonical_suspend_snapshot_dir(&cache_dir.path().join(&sandbox_id_string));
    write_full_suspend_artifact(
        &snapshot_dir,
        &sandbox_id_string,
        LocalArtifactId::new(),
        b"complete-suspend",
    );
    let db = SecondCallMutatingInventoryDb {
        conn: std::cell::RefCell::new(conn),
        calls: std::cell::Cell::new(0),
        mutation: |conn: &crate::db::Connection| {
            conn.execute_batch("DROP TABLE local_artifacts")
                .expect("break nested artifact registration");
        },
    };
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();

    reconcile_sandbox_inventory_ids(
        &db,
        SandboxInventoryPaths::new(cache_dir.path(), run_dir.path()),
        vec![sandbox_id],
        Vec::new(),
        Vec::new(),
        ReconcileSource::Test,
        InventoryOwnershipGuards::new(
            inventory_cleanup_guard_for_test,
            |_: SandboxId| Some(()),
            &inventory_execution_for_test,
        ),
    )
    .expect("inventory reconcile");
    let counters = capture.finish();

    assert!(counters.iter().any(|counter| {
        counter.name == "sandbox.worker.inventory_reconcile"
            && counter.tags.iter().any(|tag| tag == "outcome:failed")
            && counter
                .tags
                .iter()
                .any(|tag| tag == "reason:database_error")
    }));
}

#[test]
fn inventory_live_cleanup_lock_defers_one_sandbox_without_blocking_another() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let locked_id = SandboxId::new();
    let unrelated_id = SandboxId::new();
    insert_test_sandbox(&conn, &locked_id.to_string(), SandboxState::Stopped);
    insert_test_sandbox(&conn, &unrelated_id.to_string(), SandboxState::Stopped);
    let locks = Arc::new(Mutex::new(BTreeMap::new()));
    let owner = acquired_cleanup_guard(&locks, &locked_id.to_string());

    let report = reconcile_sandbox_inventory_ids(
        &conn,
        SandboxInventoryPaths::new(cache_dir.path(), run_dir.path()),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        ReconcileSource::Test,
        InventoryOwnershipGuards::new(
            |sandbox_id: &str| try_cleanup_guard(&locks, sandbox_id),
            |_: SandboxId| Some(()),
            &inventory_execution_for_test,
        ),
    )
    .expect("inventory reconcile");

    assert_eq!(report.changed_ids(), vec![unrelated_id]);
    assert!(
        crate::db::get_sandbox(&conn, &locked_id.to_string())
            .expect("read locked sandbox")
            .is_some()
    );
    assert!(
        crate::db::get_sandbox(&conn, &unrelated_id.to_string())
            .expect("read unrelated sandbox")
            .is_none()
    );

    drop(owner);
    assert!(
        locks.lock().expect("cleanup lock map poisoned").is_empty(),
        "RAII owners must prune both the busy contender and completed lock"
    );
}

#[test]
fn inventory_preserves_unfinished_teardown_without_a_live_lock() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    insert_test_sandbox(&conn, &sandbox_id_string, SandboxState::Deleting);
    let stopping_id = SandboxId::new();
    let stopping_id_string = stopping_id.to_string();
    insert_test_sandbox(&conn, &stopping_id_string, SandboxState::Stopping);
    let persisted_intent_id = SandboxId::new();
    let persisted_intent_id_string = persisted_intent_id.to_string();
    insert_test_sandbox(&conn, &persisted_intent_id_string, SandboxState::Stopped);
    crate::db::set_cleanup_intent(
        &conn,
        &persisted_intent_id_string,
        false,
        crate::db::CleanupCompletion::DeleteRow,
    )
    .expect("persist cleanup intent");

    let report = reconcile_sandbox_inventory_in(
        &conn,
        cache_dir.path(),
        run_dir.path(),
        ReconcileSource::Test,
    )
    .expect("inventory reconcile");

    assert!(report.changed_ids().is_empty());
    assert_eq!(
        crate::db::get_sandbox(&conn, &sandbox_id_string)
            .expect("read sandbox")
            .expect("deleting row is durable lifecycle ownership")
            .state,
        SandboxStatus::from(SandboxState::Deleting)
    );
    assert_eq!(
        crate::db::get_sandbox(&conn, &stopping_id_string)
            .expect("read sandbox")
            .expect("stopping row is durable lifecycle ownership")
            .state,
        SandboxStatus::from(SandboxState::Stopping)
    );
    assert!(
        crate::db::get_sandbox(&conn, &persisted_intent_id_string)
            .expect("read cleanup-intent sandbox")
            .is_some()
    );
}

#[test]
fn inventory_still_removes_unowned_starting_row() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    insert_test_sandbox(&conn, &sandbox_id_string, SandboxState::Starting);

    let report = reconcile_sandbox_inventory_in(
        &conn,
        cache_dir.path(),
        run_dir.path(),
        ReconcileSource::Test,
    )
    .expect("inventory reconcile");

    assert_eq!(report.changed_ids(), vec![sandbox_id]);
    assert!(
        crate::db::get_sandbox(&conn, &sandbox_id_string)
            .expect("read sandbox")
            .is_none()
    );
}

#[test]
fn rowless_restore_scope_defers_materialization_until_retired() {
    let conn = crate::db::test_conn();
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    let transfer_scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    let sandbox_root = cache_dir.path().join(&sandbox_id_string);
    std::fs::create_dir_all(sandbox_root.join("instance")).expect("create sandbox cache");
    std::fs::write(sandbox_root.join("instance/rootfs.ext4"), b"rootfs")
        .expect("write rootfs evidence");
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &sandbox_id_string,
            transfer_scope_id,
            None,
            None,
            "/space/cache/.restore-staging",
        )
        .expect("insert restore transfer scope")
    );

    let deferred = reconcile_sandbox_inventory_in(
        &conn,
        cache_dir.path(),
        run_dir.path(),
        ReconcileSource::Test,
    )
    .expect("inventory reconcile");
    assert!(deferred.changed_ids().is_empty());
    assert!(
        crate::db::get_sandbox(&conn, &sandbox_id_string)
            .expect("read sandbox")
            .is_none()
    );

    assert!(
        crate::db::retire_rowless_restore_transfer_scope(
            &conn,
            &sandbox_id_string,
            transfer_scope_id,
        )
        .expect("retire restore transfer scope")
    );
    let materialized = reconcile_sandbox_inventory_in(
        &conn,
        cache_dir.path(),
        run_dir.path(),
        ReconcileSource::Test,
    )
    .expect("inventory reconcile after scope retirement");
    assert_eq!(materialized.changed_ids(), vec![sandbox_id]);
    assert_eq!(
        crate::db::get_sandbox(&conn, &sandbox_id_string)
            .expect("read materialized sandbox")
            .expect("orphan must be classified after ownership retires")
            .state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
}

#[test]
fn inventory_keeps_a_quarantined_row_without_local_evidence() {
    // A quarantine is held for operator or cluster disposition, so missing
    // cache and runtime evidence is not proof that its row is stale.
    let conn = crate::db::test_conn();
    let sandbox_id = crate::db::test_fixtures::setup_quarantine_recovery_episode(
        &conn,
        SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed,
    );
    let sandbox_id_string = sandbox_id.to_string();
    let row = crate::db::get_sandbox(&conn, &sandbox_id_string)
        .expect("read sandbox")
        .expect("quarantined row");
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    assert!(row.current_local_artifact_id.is_some());
    assert_eq!(
        crate::db::current_quarantine_reason_wire_value(&conn, &sandbox_id_string)
            .expect("read quarantine reason")
            .as_deref(),
        Some(SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed.as_str())
    );
    let before = crate::db::test_fixtures::database_rows(&conn);
    let cache_dir = tempfile::tempdir().expect("create cache directory");
    let run_dir = tempfile::tempdir().expect("create run directory");
    let paths = SandboxInventoryPaths::new(cache_dir.path(), run_dir.path());
    // Every candidate takes its cleanup fence first, so the fence requests are
    // the candidates: skipping the hold before the fence is what keeps a pass
    // from contending for it.
    let fenced = std::sync::Mutex::new(Vec::new());
    let reconcile = |conn: &crate::db::Connection| {
        reconcile_sandbox_inventory_ids(
            conn,
            paths,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            ReconcileSource::Test,
            InventoryOwnershipGuards::new(
                |id: &str| {
                    fenced.lock().unwrap().push(id.to_string());
                    inventory_cleanup_guard_for_test(id)
                },
                |_: SandboxId| Some(()),
                &inventory_execution_for_test,
            ),
        )
        .expect("inventory reconcile")
    };

    let report = reconcile(&conn);

    assert!(report.changed_ids().is_empty());
    assert!(
        fenced.lock().unwrap().is_empty(),
        "inventory must not take the quarantined row's cleanup fence"
    );
    assert_eq!(
        crate::db::test_fixtures::database_rows(&conn),
        before,
        "inventory must keep the quarantined row, its hold, history and artifact pin"
    );
    // The guarded delete refuses the row as well, so the hold does not depend
    // on inventory's candidate selection.
    assert_eq!(
        crate::db::delete_sandbox_if_inventory_witness_matches(&conn, &row)
            .expect("guarded inventory delete"),
        crate::db::InventoryStaleRowMutation::Deferred(
            crate::db::InventoryOwnershipReason::LifecycleOwned
        )
    );
    assert_eq!(crate::db::test_fixtures::database_rows(&conn), before);
    // The control: a stale row beside it is fenced and removed.
    let stale = SandboxId::new();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &stale.to_string(),
        SandboxState::Stopped,
    );
    assert_eq!(reconcile(&conn).changed_ids(), vec![stale]);
    assert_eq!(*fenced.lock().unwrap(), vec![stale.to_string()]);
}

#[test]
fn inventory_keeps_a_retained_failed_row_without_local_evidence() {
    let conn = crate::db::test_conn();
    let (retained, stale_failed) = (SandboxId::new(), SandboxId::new());
    let retained_id = retained.to_string();
    for id in [&retained_id, &stale_failed.to_string()] {
        crate::service::tests::service_tests::insert_test_sandbox(&conn, id, SandboxState::Failed);
    }
    conn.execute(
        "UPDATE sandboxes SET failure_reason = ?1 WHERE id = ?2",
        crate::db::fixture::params![
            pplx_space_sbx_mgr_client::RESTORE_UPGRADE_RETAINED_BACKUP,
            &retained_id
        ],
    )
    .unwrap();
    let row = crate::db::get_sandbox(&conn, &retained_id)
        .unwrap()
        .unwrap();
    let (cache_dir, run_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let fenced = std::sync::Mutex::new(Vec::new());
    let guards = InventoryOwnershipGuards::new(
        |id: &str| {
            fenced.lock().unwrap().push(id.to_string());
            inventory_cleanup_guard_for_test(id)
        },
        |_: SandboxId| Some(()),
        &inventory_execution_for_test,
    );
    let report = reconcile_sandbox_inventory_ids(
        &conn,
        SandboxInventoryPaths::new(cache_dir.path(), run_dir.path()),
        vec![],
        vec![],
        vec![],
        ReconcileSource::Test,
        guards,
    )
    .unwrap();
    assert_eq!(report.changed_ids(), vec![stale_failed]);
    assert_eq!(*fenced.lock().unwrap(), vec![stale_failed.to_string()]);
    assert!(
        crate::db::get_sandbox(&conn, &retained_id)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        crate::db::delete_sandbox_if_inventory_witness_matches(&conn, &row).unwrap(),
        crate::db::InventoryStaleRowMutation::Deferred(
            crate::db::InventoryOwnershipReason::LifecycleOwned
        )
    );
}

/// A runtime that has exited but isn't reaped yet still has its `/proc/{pid}`
/// entry, so its `fc.pid` link still resolves. It must read as exited: a
/// failed capture asks exactly then, and a live verdict rolls an only copy back
/// to an erasable `paused`.
#[cfg(target_os = "linux")]
#[test]
fn an_exited_unreaped_runtime_reads_as_gone() {
    let run_dir = tempfile::tempdir().unwrap();
    let sandbox_id = "01a0b0c9-b8a3-7473-9c12-3821a701bc28";
    std::fs::create_dir_all(run_dir.path().join(sandbox_id)).unwrap();
    assert!(
        !runtime_alive_in(run_dir.path(), sandbox_id).unwrap(),
        "no link"
    );

    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    std::os::unix::fs::symlink(
        format!("/proc/{}", child.id()),
        run_dir.path().join(sandbox_id).join("fc.pid"),
    )
    .unwrap();
    assert!(
        runtime_alive_in(run_dir.path(), sandbox_id).unwrap(),
        "running"
    );
    assert!(is_sandbox_running_in(run_dir.path(), sandbox_id));

    child.kill().unwrap();
    // Not waited on: the child stays a zombie, its /proc entry still there.
    let stat = format!("/proc/{}/stat", child.id());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !std::fs::read_to_string(&stat).unwrap().contains(") Z ") {
        assert!(
            std::time::Instant::now() < deadline,
            "the child never became a zombie"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        std::path::Path::new(&stat).exists(),
        "the zombie keeps its /proc entry"
    );
    assert!(
        !runtime_alive_in(run_dir.path(), sandbox_id).unwrap(),
        "zombie"
    );
    assert!(!is_sandbox_running_in(run_dir.path(), sandbox_id));

    child.wait().unwrap();
    assert!(
        !runtime_alive_in(run_dir.path(), sandbox_id).unwrap(),
        "reaped"
    );
}

#[tokio::test]
async fn an_older_releases_snapshot_import_staging_is_reaped_unless_locked_or_unrelated() {
    use crate::service::tests::service_tests::service_for_teardown_test;
    let service = service_for_teardown_test(crate::db::test_conn());
    let temp = tempfile::tempdir().unwrap();
    let sandbox = uuid::Uuid::now_v7().to_string();
    let path = temp.path().join(format!(
        ".snapshot-import-{sandbox}_{}",
        uuid::Uuid::now_v7()
    ));
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("partial"), b"not published").unwrap();
    let guard = service
        .write_gate
        .lock_for_read(&sandbox, crate::service::write_gate::Reader::Test)
        .await;
    assert!(
        !service
            .reclaim_abandoned_transfer_staging_entry(&path)
            .unwrap()
    );
    assert!(path.join("partial").exists());
    drop(guard);
    assert!(
        service
            .reclaim_abandoned_transfer_staging_entry(&path)
            .unwrap()
    );
    assert!(!path.exists());
    let unrelated = temp.path().join(".snapshot-import-not-owned");
    std::fs::create_dir(&unrelated).unwrap();
    assert!(
        !service
            .reclaim_abandoned_transfer_staging_entry(&unrelated)
            .unwrap()
    );
    assert!(unrelated.exists());
}

/// Exact item allowlist for production `attempt_disk_sweep` sources (never
/// parent modules) so unlisted imports and rooted paths fail closed.
const ALLOWED_SWEEP_PATHS: &[&str] = &[
    "std::collections::HashMap",
    "std::collections::VecDeque",
    "std::collections::hash_map::Entry",
    "std::future::Future",
    "std::sync::Arc",
    "std::sync::Mutex",
    "std::sync::PoisonError",
    "std::time::Duration",
    "std::time::Instant",
    "pplx_space_node_mgr_client::execution_fence::ExecutionFence",
    "pplx_space_sandbox_model::SandboxId",
    "crate::btrfs_via_nodemgr::AttemptDiskState",
    "crate::btrfs_via_nodemgr::BtrfsViaNodemgrError",
    "crate::metrics::sandbox::worker::attempt_disk_sweep_queue_overflow",
    "crate::metrics::sandbox::worker::attempt_disk_sweep_stuck",
];

const KNOWN_EXTERNAL_CRATES: &[&str] = &[
    "alloc",
    "anyhow",
    "arc_swap",
    "async_trait",
    "aws_lc_rs",
    "base64",
    "bytes",
    "core",
    "dashmap",
    "futures_util",
    "h2",
    "hex",
    "http",
    "http_body",
    "insta",
    "jiff",
    "libc",
    "nix",
    "opentelemetry_proto",
    "proc_macro",
    "proc_macro2",
    "prost",
    "prost_types",
    "rcgen",
    "rstest",
    "rustix",
    "rustls",
    "semver",
    "serde",
    "serde_json",
    "sha2",
    "std",
    "syn",
    "tempfile",
    "test",
    "thiserror",
    "tokio",
    "tokio_stream",
    "tokio_util",
    "toml",
    "tonic",
    "tonic_health",
    "tonic_prost",
    "tower",
    "tracing",
    "tracing_subscriber",
    "uuid",
];

const LEADING_COLON_KEYWORDS: &[&str] = &[
    "as", "break", "const", "dyn", "else", "for", "if", "impl", "in", "let", "loop", "match",
    "move", "mut", "ref", "return", "static", "type", "unsafe", "where", "while", "yield",
];

fn norm_ident(tt: Option<&proc_macro2::TokenTree>) -> Option<String> {
    let proc_macro2::TokenTree::Ident(id) = tt? else {
        return None;
    };
    let s = id.to_string();
    Some(s.strip_prefix("r#").unwrap_or(&s).to_owned())
}

fn is_keyword(tt: Option<&proc_macro2::TokenTree>, kw: &str) -> bool {
    matches!(tt, Some(proc_macro2::TokenTree::Ident(id)) if id == kw)
}

fn is_punct(tt: Option<&proc_macro2::TokenTree>, ch: char) -> bool {
    matches!(tt, Some(proc_macro2::TokenTree::Punct(p)) if p.as_char() == ch)
}

fn is_joint_punct(tt: Option<&proc_macro2::TokenTree>, ch: char) -> bool {
    matches!(
        tt,
        Some(proc_macro2::TokenTree::Punct(p))
            if p.as_char() == ch && p.spacing() == proc_macro2::Spacing::Joint
    )
}

fn is_colon_colon(tts: &[proc_macro2::TokenTree], i: usize) -> bool {
    is_joint_punct(tts.get(i), ':') && is_punct(tts.get(i + 1), ':')
}

fn is_group_delim(tt: Option<&proc_macro2::TokenTree>, delim: proc_macro2::Delimiter) -> bool {
    matches!(tt, Some(proc_macro2::TokenTree::Group(g)) if g.delimiter() == delim)
}

fn is_forbidden_ident(id: &str) -> bool {
    matches!(
        id,
        "delete_btrfs_snapshot" | "lazy" | "connector" | "node_manager" | "NodeManagerConnector"
    ) || {
        let lower = id.to_ascii_lowercase();
        lower.contains("delete_btrfs_snapshot") || lower.contains("deletebtrfssnapshot")
    }
}

fn is_known_path_root(head: &str) -> bool {
    matches!(head, "crate" | "super" | "self")
        || head.starts_with("pplx_space_")
        || KNOWN_EXTERNAL_CRATES.contains(&head)
}

fn is_leading_colon_colon(tts: &[proc_macro2::TokenTree], i: usize) -> bool {
    if !is_colon_colon(tts, i) || norm_ident(tts.get(i + 2)).is_none() {
        return false;
    }
    match i.checked_sub(1).and_then(|prev| tts.get(prev)) {
        None => true,
        Some(proc_macro2::TokenTree::Ident(id)) => {
            LEADING_COLON_KEYWORDS.contains(&id.to_string().as_str())
        }
        Some(proc_macro2::TokenTree::Punct(p)) if p.as_char() == '>' => {
            i >= 2 && is_joint_punct(tts.get(i - 2), '-')
        }
        Some(_) => true,
    }
}

fn lex_and_parse(
    file: &str,
    source: &str,
    strict_sweep: bool,
) -> Result<(Vec<proc_macro2::TokenTree>, syn::File), String> {
    // Rust normalizes CRLF in source files but `include_str!` keeps it, so
    // normalize CRLF pairs first. A lone CR is still a forbidden control byte.
    let normalized = source.replace("\r\n", "\n");
    let source = normalized.as_str();
    if strict_sweep
        && let Some(&b) = source
            .as_bytes()
            .iter()
            .find(|&&b| b != b'\n' && b != b'\t' && !(0x20..=0x7e).contains(&b))
    {
        return Err(format!(
            "{file} contains forbidden non-ASCII or control byte 0x{b:02x}"
        ));
    }
    let stream = <proc_macro2::TokenStream as std::str::FromStr>::from_str(source)
        .map_err(|err| format!("{file} failed to lex with proc-macro2: {err}"))?;
    let ast =
        syn::parse_file(source).map_err(|err| format!("{file} failed to parse with syn: {err}"))?;
    Ok((stream.into_iter().collect(), ast))
}

fn mod_decl_start(tts: &[proc_macro2::TokenTree], i: usize) -> usize {
    if i >= 2
        && is_keyword(tts.get(i - 2), "pub")
        && is_group_delim(tts.get(i - 1), proc_macro2::Delimiter::Parenthesis)
    {
        i - 2
    } else if i >= 1 && is_keyword(tts.get(i - 1), "pub") {
        i - 1
    } else {
        i
    }
}

fn is_outer_attr_before(tts: &[proc_macro2::TokenTree], idx: usize) -> bool {
    idx >= 2
        && is_punct(tts.get(idx - 2), '#')
        && is_group_delim(tts.get(idx - 1), proc_macro2::Delimiter::Bracket)
}

fn is_cfg_test_attr(tt: Option<&proc_macro2::TokenTree>) -> bool {
    let Some(proc_macro2::TokenTree::Group(g)) = tt else {
        return false;
    };
    if g.delimiter() != proc_macro2::Delimiter::Bracket {
        return false;
    }
    let inner: Vec<_> = g.stream().into_iter().collect();
    let [cfg_tok, proc_macro2::TokenTree::Group(args)] = inner.as_slice() else {
        return false;
    };
    if !is_keyword(Some(cfg_tok), "cfg") || args.delimiter() != proc_macro2::Delimiter::Parenthesis
    {
        return false;
    }
    let arg_tts: Vec<_> = args.stream().into_iter().collect();
    matches!(arg_tts.as_slice(), [tok] if is_keyword(Some(tok), "test"))
}

fn check_attribute(file: &str, attr: &[proc_macro2::TokenTree]) -> Result<(), String> {
    if norm_ident(attr.first()).as_deref() == Some("path") && is_punct(attr.get(1), '=') {
        return Err(format!("{file} uses forbidden #[path = ...] attribute"));
    }
    for i in 0..attr.len() {
        if norm_ident(attr.get(i)).as_deref() == Some("cfg_attr")
            && let Some(proc_macro2::TokenTree::Group(g)) = attr.get(i + 1)
            && g.delimiter() == proc_macro2::Delimiter::Parenthesis
        {
            let inner: Vec<_> = g.stream().into_iter().collect();
            for part in inner.split(|t| is_punct(Some(t), ',')).skip(1) {
                if check_attribute(file, part).is_err() {
                    return Err(format!(
                        "{file} uses forbidden cfg_attr(..., path = ...) attribute"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn is_allowed_path(path: &str, allow_item_prefix: bool) -> bool {
    let norm = path.strip_prefix("::").unwrap_or(path);
    ALLOWED_SWEEP_PATHS.iter().any(|allowed| {
        norm == *allowed
            || (allow_item_prefix
                && norm
                    .strip_prefix(allowed)
                    .is_some_and(|rest| rest.starts_with("::")))
    })
}

fn parse_use_tree(
    file: &str,
    tts: &[proc_macro2::TokenTree],
    mut i: usize,
    prefix: &mut Vec<String>,
) -> Result<usize, String> {
    let base = prefix.len();
    if is_colon_colon(tts, i) {
        i += 2;
    }
    loop {
        match tts.get(i) {
            Some(tok) if norm_ident(Some(tok)).as_deref() == Some("as") => {
                return Err(format!("{file} uses forbidden `use ... as`"));
            }
            Some(tok) if is_punct(Some(tok), '*') => {
                return Err(format!("{file} uses forbidden glob `use`"));
            }
            Some(proc_macro2::TokenTree::Group(g))
                if g.delimiter() == proc_macro2::Delimiter::Brace =>
            {
                let inner: Vec<_> = g.stream().into_iter().collect();
                let mut j = 0;
                while j < inner.len() {
                    j = parse_use_tree(file, &inner, j, prefix)?;
                    if is_punct(inner.get(j), ',') {
                        j += 1;
                    } else if j < inner.len() {
                        return Err(format!("{file} has unsupported `use` group syntax"));
                    }
                }
                i += 1;
                break;
            }
            Some(tok) if norm_ident(Some(tok)).is_some() => {
                let seg = norm_ident(Some(tok)).unwrap();
                if !(seg == "self" && !prefix.is_empty()) {
                    prefix.push(seg);
                }
                i += 1;
                if is_colon_colon(tts, i) {
                    i += 2;
                    continue;
                }
                if norm_ident(tts.get(i)).as_deref() == Some("as") {
                    return Err(format!("{file} uses forbidden `use ... as`"));
                }
                let full = prefix.join("::");
                if !is_allowed_path(&full, false) {
                    return Err(format!("{file} imports unlisted path `{full}`"));
                }
                if let Some(bad) = prefix.iter().find(|s| is_forbidden_ident(s)) {
                    return Err(format!("{file} uses forbidden identifier `{bad}`"));
                }
                break;
            }
            _ => return Err(format!("{file} has unsupported `use` syntax")),
        }
    }
    prefix.truncate(base);
    Ok(i)
}

fn norm_syn_ident(ident: &syn::Ident) -> String {
    let s = ident.to_string();
    s.strip_prefix("r#").unwrap_or(&s).to_owned()
}

fn use_tree_renames_to(tree: &syn::UseTree, target: &str) -> bool {
    match tree {
        syn::UseTree::Path(p) => use_tree_renames_to(&p.tree, target),
        syn::UseTree::Group(g) => g.items.iter().any(|t| use_tree_renames_to(t, target)),
        syn::UseTree::Rename(r) => norm_syn_ident(&r.rename) == target,
        syn::UseTree::Name(_) | syn::UseTree::Glob(_) => false,
    }
}

fn tokens_contain_mod_decl(stream: proc_macro2::TokenStream, child_mod: &str) -> bool {
    let tts: Vec<_> = stream.into_iter().collect();
    for i in 0..tts.len() {
        if let proc_macro2::TokenTree::Group(g) = &tts[i] {
            if tokens_contain_mod_decl(g.stream(), child_mod) {
                return true;
            }
            continue;
        }
        if is_keyword(tts.get(i), "mod") && norm_ident(tts.get(i + 1)).as_deref() == Some(child_mod)
        {
            return true;
        }
    }
    false
}

fn check_parent_mod_decl(file: &str, source: &str, child_mod: &str) -> Result<(), String> {
    let (_, ast) = lex_and_parse(file, source, false)?;
    let mut found = 0usize;
    for item in &ast.items {
        match item {
            syn::Item::Mod(m) if norm_syn_ident(&m.ident) == child_mod => {
                if !m.attrs.is_empty() {
                    return Err(format!(
                        "{file} must not attach attributes to `mod {child_mod};`"
                    ));
                }
                if m.content.is_some() || m.semi.is_none() {
                    return Err(format!("{file} has non-standalone `mod {child_mod}`"));
                }
                found += 1;
            }
            syn::Item::Use(u) if use_tree_renames_to(&u.tree, child_mod) => {
                return Err(format!("{file} must not alias `use ... as {child_mod}`"));
            }
            syn::Item::Macro(m) if tokens_contain_mod_decl(m.mac.tokens.clone(), child_mod) => {
                return Err(format!(
                    "{file} must not declare `mod {child_mod}` via top-level macro"
                ));
            }
            _ => {}
        }
    }
    if found != 1 {
        return Err(format!(
            "{file} must declare `mod {child_mod};` once at top level (found {found})"
        ));
    }
    Ok(())
}

fn tokens_contain_extern_crate(tts: &[proc_macro2::TokenTree]) -> bool {
    tts.iter().enumerate().any(|(i, tt)| match tt {
        proc_macro2::TokenTree::Group(g) => {
            let inner: Vec<_> = g.stream().into_iter().collect();
            tokens_contain_extern_crate(&inner)
        }
        _ => {
            norm_ident(Some(tt)).as_deref() == Some("extern")
                && norm_ident(tts.get(i + 1)).as_deref() == Some("crate")
        }
    })
}

fn check_crate_root_extern_aliases(file: &str, source: &str) -> Result<(), String> {
    let (tts, ast) = lex_and_parse(file, source, false)?;
    if ast
        .items
        .iter()
        .any(|item| matches!(item, syn::Item::ExternCrate(_)))
        || tokens_contain_extern_crate(&tts)
    {
        return Err(format!("{file} must not declare `extern crate`"));
    }
    Ok(())
}

fn check_no_inner_cfg(
    file: &str,
    tts: &[proc_macro2::TokenTree],
    ast: &syn::File,
) -> Result<(), String> {
    if ast.attrs.iter().any(|a| {
        a.path()
            .segments
            .last()
            .is_some_and(|s| matches!(norm_syn_ident(&s.ident).as_str(), "cfg" | "cfg_attr"))
    }) {
        return Err(format!("{file} uses forbidden inner #![cfg/cfg_attr]"));
    }
    fn walk(file: &str, tts: &[proc_macro2::TokenTree]) -> Result<(), String> {
        for (i, tt) in tts.iter().enumerate() {
            if is_punct(Some(tt), '#')
                && is_punct(tts.get(i + 1), '!')
                && let Some(proc_macro2::TokenTree::Group(g)) = tts.get(i + 2)
                && g.delimiter() == proc_macro2::Delimiter::Bracket
            {
                let inner: Vec<_> = g.stream().into_iter().collect();
                let mut j = usize::from(is_colon_colon(&inner, 0)) * 2;
                let mut last = None;
                while let Some(seg) = norm_ident(inner.get(j)) {
                    last = Some(seg);
                    j += 1;
                    if is_colon_colon(&inner, j) {
                        j += 2;
                    } else {
                        break;
                    }
                }
                if matches!(last.as_deref(), Some("cfg" | "cfg_attr")) {
                    return Err(format!("{file} uses forbidden inner #![cfg/cfg_attr]"));
                }
            }
            if let proc_macro2::TokenTree::Group(g) = tt {
                let inner: Vec<_> = g.stream().into_iter().collect();
                walk(file, &inner)?;
            }
        }
        Ok(())
    }
    walk(file, tts)
}

fn is_vis_in_path(inner: &[proc_macro2::TokenTree]) -> bool {
    if !is_keyword(inner.first(), "in") {
        return false;
    }
    let mut segs = Vec::new();
    let mut j = 1;
    while let Some(seg) = norm_ident(inner.get(j)) {
        segs.push(seg);
        j += 1;
        if is_colon_colon(inner, j) && norm_ident(inner.get(j + 2)).is_some() {
            j += 2;
        } else {
            break;
        }
    }
    j == inner.len()
        && matches!(
            segs.join("::").as_str(),
            "crate" | "crate::service" | "crate::service::cache_cleanup" | "super" | "self"
        )
}

fn audit_tokens(
    file: &str,
    prefix: &str,
    names: &BTreeSet<&str>,
    tts: &[proc_macro2::TokenTree],
    allow_vis: bool,
) -> Result<(), String> {
    let mut i = 0;
    while i < tts.len() {
        if allow_vis
            && is_keyword(tts.get(i), "pub")
            && let Some(proc_macro2::TokenTree::Group(g)) = tts.get(i + 1)
            && g.delimiter() == proc_macro2::Delimiter::Parenthesis
        {
            let inner: Vec<_> = g.stream().into_iter().collect();
            if is_vis_in_path(&inner) {
                i += 2;
                continue;
            }
        }
        if is_punct(tts.get(i), '#') {
            let bracket_idx = if is_punct(tts.get(i + 1), '!') {
                i + 2
            } else {
                i + 1
            };
            if let Some(proc_macro2::TokenTree::Group(g)) = tts.get(bracket_idx)
                && g.delimiter() == proc_macro2::Delimiter::Bracket
            {
                let attr: Vec<_> = g.stream().into_iter().collect();
                check_attribute(file, &attr)?;
                audit_tokens(file, prefix, names, &attr, false)?;
                i = bracket_idx + 1;
                continue;
            }
        }
        if let Some(name) = norm_ident(tts.get(i))
            && matches!(name.as_str(), "macro_rules" | "include")
            && is_punct(tts.get(i + 1), '!')
        {
            return Err(format!("{file} uses forbidden `{name}!` macro"));
        }
        if norm_ident(tts.get(i)).as_deref() == Some("extern")
            && norm_ident(tts.get(i + 1)).as_deref() == Some("crate")
        {
            return Err(format!("{file} uses forbidden `extern crate`"));
        }
        if is_keyword(tts.get(i), "use") && !is_punct(tts.get(i + 1), '<') {
            let next = parse_use_tree(file, tts, i + 1, &mut Vec::new())?;
            if !is_punct(tts.get(next), ';') {
                return Err(format!("{file} has unsupported trailing tokens in `use`"));
            }
            i = next + 1;
            continue;
        }
        if is_keyword(tts.get(i), "mod") {
            let Some(submod) = norm_ident(tts.get(i + 1)) else {
                return Err(format!("{file} has unsupported `mod` declaration"));
            };
            if !is_punct(tts.get(i + 2), ';') {
                return Err(format!("{file} has unsupported inline `mod {submod}`"));
            }
            let start = mod_decl_start(tts, i);
            let attributed = is_outer_attr_before(tts, start);
            let cfg_test_tests = attributed
                && submod == "tests"
                && is_cfg_test_attr(tts.get(start - 1))
                && !is_outer_attr_before(tts, start - 2);
            if attributed && !cfg_test_tests {
                return Err(format!("{file} has unsupported attributed `mod {submod};`"));
            }
            if !cfg_test_tests {
                let (direct, nested) = (
                    format!("{prefix}/{submod}.rs"),
                    format!("{prefix}/{submod}/mod.rs"),
                );
                if !names.contains(direct.as_str()) && !names.contains(nested.as_str()) {
                    return Err(format!(
                        "submodule {direct} (or {nested}) declared in {file} must be audited"
                    ));
                }
            }
            i += 3;
            continue;
        }
        let leading = is_leading_colon_colon(tts, i);
        let rooted = !leading
            && norm_ident(tts.get(i))
                .as_deref()
                .is_some_and(is_known_path_root)
            && is_colon_colon(tts, i + 1)
            && (norm_ident(tts.get(i + 3)).is_some() || is_punct(tts.get(i + 3), '<'));
        if leading || rooted {
            if leading {
                i += 2;
            }
            let mut segs = Vec::new();
            if let Some(first) = norm_ident(tts.get(i)) {
                segs.push(first);
                i += 1;
            }
            while is_colon_colon(tts, i) {
                if let Some(seg) = norm_ident(tts.get(i + 2)) {
                    segs.push(seg);
                    i += 3;
                } else {
                    break;
                }
            }
            let full = segs.join("::");
            if !is_allowed_path(&full, true) {
                return Err(format!("{file} references unlisted path `{full}`"));
            }
            if let Some(bad) = segs.iter().find(|seg| is_forbidden_ident(seg)) {
                return Err(format!("{file} uses forbidden identifier `{bad}`"));
            }
            continue;
        }
        match &tts[i] {
            proc_macro2::TokenTree::Group(g) => {
                let inner: Vec<_> = g.stream().into_iter().collect();
                let child_vis =
                    allow_vis && !i.checked_sub(1).is_some_and(|p| is_punct(tts.get(p), '!'));
                audit_tokens(file, prefix, names, &inner, child_vis)?;
            }
            proc_macro2::TokenTree::Literal(lit) => {
                let text = lit.to_string();
                if text.starts_with('r') || text.starts_with("br") || text.starts_with("cr") {
                    return Err(format!("{file} uses forbidden raw string literal"));
                }
            }
            proc_macro2::TokenTree::Ident(_) => {
                if let Some(id) = norm_ident(tts.get(i))
                    && is_forbidden_ident(&id)
                {
                    return Err(format!("{file} uses forbidden identifier `{id}`"));
                }
            }
            proc_macro2::TokenTree::Punct(_) => {}
        }
        i += 1;
    }
    Ok(())
}

fn audit_sweep_sources(
    crate_roots: &[(&str, &str)],
    parent: Option<(&str, &str)>,
    siblings: &[(&str, &str)],
    sources: &[(&str, &str)],
) -> Result<(), String> {
    for &(root_file, root_src) in crate_roots {
        check_crate_root_extern_aliases(root_file, root_src)?;
    }
    if let Some((parent_file, parent_src)) = parent {
        check_parent_mod_decl(parent_file, parent_src, "attempt_disk_sweep")?;
    }
    for &(sib_file, sib_src) in siblings {
        let (tts, ast) = lex_and_parse(sib_file, sib_src, false)?;
        check_no_inner_cfg(sib_file, &tts, &ast)?;
    }
    let names: BTreeSet<&str> = sources.iter().map(|(name, _)| *name).collect();
    for &(file, source) in sources {
        let (tts, ast) = lex_and_parse(file, source, true)?;
        check_no_inner_cfg(file, &tts, &ast)?;
        let prefix = file
            .strip_suffix("/mod.rs")
            .or_else(|| file.strip_suffix(".rs"))
            .unwrap_or(file);
        audit_tokens(file, prefix, &names, &tts, true)?;
    }
    Ok(())
}

/// Surface-limiting capability boundary + lint-style token-audit backstop.
///
/// The narrow `AttemptDiskNodeClient` trait and sibling-private adapter in
/// `attempt_disk_client.rs` (plus `service::runtime_upgrade`-private
/// `NodeRuntimeUpgradeEffects`) limit the surface and keep service handles
/// out of sweep signatures. Because this crate still depends on the raw
/// client crate, this lint-style audit (tokenized with proc-macro2 and living
/// in `cache_cleanup::tests` so a redirected child cannot drop it) guards
/// against accidental use, not adversarial code. Deliberate misuse—such as
/// crate-root alias tricks, cfg tricks, or macro expansion—is a known limit,
/// and true compile-time exclusion would need a separate crate, which is out
/// of scope.
#[test]
fn attempt_disk_sweep_enforces_capability_and_allowlist_boundary() {
    let embedded = [
        (
            "attempt_disk_sweep.rs",
            include_str!("attempt_disk_sweep.rs"),
        ),
        (
            "attempt_disk_sweep/queue.rs",
            include_str!("attempt_disk_sweep/queue.rs"),
        ),
    ];
    audit_sweep_sources(
        &[("src/lib.rs", include_str!("../../lib.rs"))],
        Some(("cache_cleanup.rs", include_str!("../cache_cleanup.rs"))),
        &[(
            "attempt_disk_client.rs",
            include_str!("attempt_disk_client.rs"),
        )],
        &embedded,
    )
    .expect("embedded sweep sources, sibling, parent, and crate root must pass backstop audit");

    audit_sweep_sources(
        &[],
        Some((
            "cache_cleanup.rs",
            "const _: &str = stringify!(mod attempt_disk_sweep;);\nmod attempt_disk_sweep;\n",
        )),
        &[],
        &[(
            "attempt_disk_sweep.rs",
            "#[cfg(test)]\r\nmod tests;\r\n#[allow(dead_code)]\n#[instrument(fields(path = \"x\"))]\npub(in crate::service) fn vis_ok() {}\npub(in crate::service::cache_cleanup) struct VisOk(pub(in crate::service) u32);\nfn f() { let cache_path = 1; let r#mod = stringify!(ok); let _ = (cache_path, r#mod); }\nfn g() -> impl Future<Output = ()> + use<> { async {} }\nfn h<T: Default>() -> (T, u32, Vec<u32>, Result<SandboxId, ()>) { (T::default(), u32::MAX, [1u32].into_iter().collect::<Vec<_>>(), \"x\".parse::<SandboxId>().map_err(|_| ())) }\n",
        )],
    )
    .expect("benign forms, CRLF line endings, ancestor visibility paths, use<> bounds, and parent stringify! example must not false-positive");

    let check_reject = |roots: &[(&str, &str)],
                        parent,
                        siblings: &[(&str, &str)],
                        sources: &[(&str, &str)],
                        expected: &str| {
        let err = audit_sweep_sources(roots, parent, siblings, sources)
            .expect_err(&format!("backstop audit must reject {expected:?}"));
        assert!(err.contains(expected), "expected {expected:?}, got {err}");
    };
    for (src, expected) in [
        (
            "use crate::service::runtime_upgrade::{NodeRuntimeUpgradeEffects, RuntimeUpgradeEffects};\nfn f(s: SandboxManagerService) { let _ = NodeRuntimeUpgradeEffects::for_recovery(s).discard_disk(\"a\", \"b\"); }\n",
            "unlisted path",
        ),
        (
            "fn f(s: SandboxManagerService) { let _ = crate::service::runtime_upgrade::NodeRuntimeUpgradeEffects::for_recovery(s); }\n",
            "unlisted path",
        ),
        (
            "fn f() { let _ = pplx_space_node_mgr_client::r#lazy(); }\n",
            "unlisted path",
        ),
        (
            "fn f() -> pplx_space_node_mgr_client::r#proto::DeleteBtrfsSnapshotRequest { todo!() }\n",
            "unlisted path",
        ),
        ("r#include!(\"x.rs\");\n", "include!"),
        (
            "extern crate pplx_space_node_mgr_client as Node;\nfn f() { let _ = Node::lazy(); }\n",
            "extern crate",
        ),
        ("fn f() { let _ = tonic::Code::Ok; }\n", "unlisted path"),
        (
            "fn f() -> i32 { return ::std::fs::File::open(\"x\").is_ok() as i32; }\n",
            "unlisted path",
        ),
        (
            "fn f() { stringify!('\\x41' '\"'); let _ = pplx_space_node_mgr_client::lazy(); // \")\n}\n",
            "unlisted path",
        ),
        ("fn f() { let _ = stringify!(r#\"x\"#); }\n", "raw string"),
        (
            "fn f() { let _ = stringify!(pub(in crate::service)); }\n",
            "unlisted path",
        ),
        (
            "pub(in crate::btrfs_via_nodemgr) fn f() {}\n",
            "unlisted path",
        ),
        ("#![cfg(test)]\nfn f() {}\n", "inner #![cfg/cfg_attr]"),
        (
            "#![cfg_attr(all(), cfg(test))]\nfn f() {}\n",
            "inner #![cfg/cfg_attr]",
        ),
        (
            "fn f(c: C) { let _ = c.delete_btrfs_snapshot(); }\n",
            "forbidden identifier `delete_btrfs_snapshot`",
        ),
        (
            "fn f(client: C) { let _ = client.connector.lazy(); }\n",
            "forbidden identifier `connector`",
        ),
        (
            "use std::include as load;\nload!(\"x.rs\");\n",
            "use ... as",
        ),
        ("macro_rules! m { () => {} }\n", "macro_rules!"),
        ("include!(\"x.rs\");\n", "include!"),
        ("const S: &CStr = cr#\"hi\"#;\n", "raw string"),
        ("const S: &str = r#\"hi\"#;\n", "raw string"),
        ("const S: &[u8] = br\"hi\";\n", "raw string"),
        ("let _ = 1;\x0b\n", "non-ASCII or control byte"),
        ("let _ = 1;\rlet _ = 2;\n", "non-ASCII or control byte"),
        (
            "#\u{00a0}[path = \"x.rs\"]\nmod x;\n",
            "non-ASCII or control byte",
        ),
        ("#[path = \"../x.rs\"]\nmod x;\n", "#[path"),
        (
            "# [cfg_attr(unix, path = \"../x.rs\")]\nmod x;\n",
            "cfg_attr",
        ),
        ("#[crate::evil::attr]\nfn f() {}\n", "unlisted path"),
        ("fn f() -> ::std::fs::File { todo!() }\n", "unlisted path"),
        ("mod x { mod y; }\n", "inline `mod x`"),
        ("fn f( { \n", "failed to lex"),
        ("fn f() { let = ; }\n", "failed to parse"),
    ] {
        check_reject(&[], None, &[], &[("attempt_disk_sweep.rs", src)], expected);
    }
    check_reject(
        &[],
        None,
        &[],
        &[
            ("attempt_disk_sweep.rs", "mod queue;\n"),
            ("attempt_disk_sweep/queue.rs", "pub(super) mod retry;\n"),
        ],
        "attempt_disk_sweep/queue/retry.rs",
    );
    for (parent_src, expected) in [
        (
            "#[path = \"other.rs\"]\nmod attempt_disk_sweep;\n",
            "must not attach attributes",
        ),
        (
            "#[cfg_attr(all(), path = \"other.rs\")]\nmod attempt_disk_sweep;\n",
            "must not attach attributes",
        ),
        (
            "#[allow(dead_code)]\nmod attempt_disk_sweep;\n",
            "must not attach attributes",
        ),
        (
            "const _: &str = r#\"\"/*\"#; #[path=\"other.rs\"] // */\nmod attempt_disk_sweep;\n",
            "must not attach attributes",
        ),
        (
            "macro_rules! declare { () => { #[path = \"other.rs\"] mod attempt_disk_sweep; }; }\ndeclare!();\n",
            "via top-level macro",
        ),
        (
            "const _: &str = stringify!(mod attempt_disk_sweep;);\n#[path = \"other.rs\"]\nmod evil;\nuse evil as attempt_disk_sweep;\n",
            "must not alias `use ... as attempt_disk_sweep`",
        ),
    ] {
        check_reject(
            &[],
            Some(("cache_cleanup.rs", parent_src)),
            &[],
            &[("attempt_disk_sweep.rs", "")],
            expected,
        );
    }
    for root_src in [
        "extern crate pplx_space_node_mgr_client as nm;\n",
        "extern crate self as nm;\n",
        "macro_rules! m { () => { extern crate self as nm; }; }\n",
    ] {
        check_reject(
            &[("src/lib.rs", root_src)],
            None,
            &[],
            &[("attempt_disk_sweep.rs", "")],
            "extern crate",
        );
    }
    check_reject(
        &[],
        None,
        &[("attempt_disk_client.rs", "#![cfg(test)]\n")],
        &[("attempt_disk_sweep.rs", "")],
        "inner #![cfg/cfg_attr]",
    );
}
