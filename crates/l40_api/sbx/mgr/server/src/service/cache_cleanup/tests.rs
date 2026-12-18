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
/// parent modules) so unlisted imports and paths fail closed.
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

const PRELUDE_TYPES: &[&str] = &[
    "Self", "Vec", "Option", "Result", "String", "Box", "Default",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Tok<'a> {
    Ident(&'a str),
    RawIdent(&'a str),
    ColonColon,
    Punct(u8),
    Other,
}

impl<'a> Tok<'a> {
    fn ident(self) -> Option<&'a str> {
        match self {
            Self::Ident(s) | Self::RawIdent(s) => Some(s),
            _ => None,
        }
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_raw_string_start(bytes: &[u8], i: usize) -> bool {
    let pref = if matches!(bytes.get(i..i + 2), Some(b"br" | b"cr")) {
        2
    } else if bytes.get(i) == Some(&b'r') {
        1
    } else {
        return false;
    };
    if i > 0 && is_ident_byte(bytes[i - 1]) {
        return false;
    }
    let mut j = i + pref;
    while bytes.get(j) == Some(&b'#') {
        j += 1;
    }
    bytes.get(j) == Some(&b'"')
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

/// Single-pass comment/string stripper + tokenizer. When `strict_sweep` is
/// set, forbids non-ASCII/control bytes other than `\n`/`\t` and all raw
/// strings, and normalizes `r#ident` into `Tok::RawIdent(ident)`.
fn tokenize_source<'a>(
    file: &str,
    source: &'a str,
    strict_sweep: bool,
) -> Result<Vec<Tok<'a>>, String> {
    let bytes = source.as_bytes();
    if strict_sweep
        && let Some(&b) = bytes
            .iter()
            .find(|&&b| b != b'\n' && b != b'\t' && !(0x20..=0x7e).contains(&b))
    {
        return Err(format!(
            "{file} contains forbidden non-ASCII or control byte 0x{b:02x}"
        ));
    }
    let (len, mut i, mut toks) = (bytes.len(), 0, Vec::new());
    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
        } else if bytes.get(i..i + 2) == Some(b"//") {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes.get(i..i + 2) == Some(b"/*") {
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes.get(i..i + 2) == Some(b"/*") {
                    (depth, i) = (depth + 1, i + 2);
                } else if bytes.get(i..i + 2) == Some(b"*/") {
                    (depth, i) = (depth - 1, i + 2);
                } else {
                    i += 1;
                }
            }
            if depth != 0 {
                return Err(format!("{file} has an unclosed block comment"));
            }
        } else if strict_sweep && is_raw_string_start(bytes, i) {
            return Err(format!("{file} uses forbidden raw string literal"));
        } else if b == b'"' {
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == b'\\' && i + 1 < len {
                    i += 2;
                } else if bytes[i] == b'"' {
                    (i, closed) = (i + 1, true);
                    break;
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err(format!("{file} has an unclosed string literal"));
            }
            toks.push(Tok::Other);
        } else if b == b'\''
            && ((i + 2 < len && bytes[i + 1] != b'\\' && bytes[i + 2] == b'\'')
                || (i + 3 < len && bytes[i + 1] == b'\\' && bytes[i + 3] == b'\''))
        {
            i += if bytes[i + 1] == b'\\' { 4 } else { 3 };
            toks.push(Tok::Other);
        } else if bytes.get(i..i + 2) == Some(b"r#")
            && bytes
                .get(i + 2)
                .is_some_and(|&c| c.is_ascii_alphabetic() || c == b'_')
        {
            let start = i + 2;
            i = start;
            while i < len && is_ident_byte(bytes[i]) {
                i += 1;
            }
            if let Some(id) = source.get(start..i) {
                toks.push(Tok::RawIdent(id));
            }
        } else if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && is_ident_byte(bytes[i]) {
                i += 1;
            }
            if let Some(id) = source.get(start..i) {
                toks.push(Tok::Ident(id));
            }
        } else if b.is_ascii_digit() {
            while i < len && is_ident_byte(bytes[i]) {
                i += 1;
            }
            toks.push(Tok::Other);
        } else if bytes.get(i..i + 2) == Some(b"::") {
            toks.push(Tok::ColonColon);
            i += 2;
        } else {
            toks.push(Tok::Punct(b));
            i += 1;
        }
    }
    Ok(toks)
}

fn matching_close(toks: &[Tok<'_>], open_idx: usize) -> Option<usize> {
    let (open, close) = match toks.get(open_idx) {
        Some(Tok::Punct(b'[')) => (b'[', b']'),
        Some(Tok::Punct(b'(')) => (b'(', b')'),
        Some(Tok::Punct(b'{')) => (b'{', b'}'),
        _ => return None,
    };
    let mut depth = 0usize;
    for (idx, tok) in toks.iter().enumerate().skip(open_idx) {
        if *tok == Tok::Punct(open) {
            depth += 1;
        } else if *tok == Tok::Punct(close) {
            depth -= 1;
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

fn mod_decl_start(toks: &[Tok<'_>], mut i: usize) -> usize {
    if i > 0 && toks[i - 1] == Tok::Punct(b')') {
        while i > 0 && toks[i - 1] != Tok::Punct(b'(') {
            i -= 1;
        }
        i = i.saturating_sub(1);
    }
    if i > 0 && toks[i - 1] == Tok::Ident("pub") {
        i -= 1;
    }
    i
}

fn check_attribute(file: &str, attr: &[Tok<'_>]) -> Result<(), String> {
    if attr.first().and_then(|t| t.ident()) == Some("path")
        && attr.get(1) == Some(&Tok::Punct(b'='))
    {
        return Err(format!("{file} uses forbidden #[path = ...] attribute"));
    }
    for i in 0..attr.len() {
        if attr[i].ident() == Some("cfg_attr") && attr.get(i + 1) == Some(&Tok::Punct(b'(')) {
            let close = matching_close(attr, i + 1)
                .ok_or_else(|| format!("{file} has unclosed cfg_attr(...)"))?;
            let (inner, mut depth) = (&attr[i + 2..close], 0usize);
            for j in 0..inner.len() {
                match inner[j] {
                    Tok::Punct(b'(' | b'[' | b'{') => depth += 1,
                    Tok::Punct(b')' | b']' | b'}') => depth = depth.saturating_sub(1),
                    Tok::Punct(b',')
                        if depth == 0
                            && inner.get(j + 1).and_then(|t| t.ident()) == Some("path")
                            && inner.get(j + 2) == Some(&Tok::Punct(b'=')) =>
                    {
                        return Err(format!(
                            "{file} uses forbidden cfg_attr(..., path = ...) attribute"
                        ));
                    }
                    _ => {}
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

fn is_allowed_type_head(head: &str, local_types: &BTreeSet<&str>) -> bool {
    head.bytes().next().is_some_and(|b| b.is_ascii_uppercase())
        && (PRELUDE_TYPES.contains(&head)
            || local_types.contains(head)
            || ALLOWED_SWEEP_PATHS
                .iter()
                .any(|p| p.rsplit("::").next() == Some(head)))
}

fn parse_use_tree(
    file: &str,
    toks: &[Tok<'_>],
    mut i: usize,
    prefix: &mut Vec<String>,
) -> Result<usize, String> {
    let base = prefix.len();
    if toks.get(i) == Some(&Tok::ColonColon) {
        i += 1;
    }
    loop {
        match toks.get(i) {
            Some(tok) if tok.ident() == Some("as") => {
                return Err(format!("{file} uses forbidden `use ... as`"));
            }
            Some(Tok::Punct(b'*')) => return Err(format!("{file} uses forbidden glob `use`")),
            Some(Tok::Punct(b'{')) => {
                i += 1;
                while i < toks.len() && toks[i] != Tok::Punct(b'}') {
                    i = parse_use_tree(file, toks, i, prefix)?;
                    if toks.get(i) == Some(&Tok::Punct(b',')) {
                        i += 1;
                    }
                }
                if toks.get(i) != Some(&Tok::Punct(b'}')) {
                    return Err(format!("{file} has unclosed `use` group"));
                }
                i += 1;
                break;
            }
            Some(tok) if tok.ident().is_some() => {
                let seg = tok.ident().unwrap();
                if !(seg == "self" && !prefix.is_empty()) {
                    prefix.push(seg.to_owned());
                }
                i += 1;
                if toks.get(i) == Some(&Tok::ColonColon) {
                    i += 1;
                    continue;
                }
                if toks.get(i).and_then(|t| t.ident()) == Some("as") {
                    return Err(format!("{file} uses forbidden `use ... as`"));
                }
                let full = prefix.join("::");
                if !is_allowed_path(&full, false) {
                    return Err(format!("{file} imports unlisted path `{full}`"));
                }
                break;
            }
            _ => return Err(format!("{file} has unsupported `use` syntax")),
        }
    }
    prefix.truncate(base);
    Ok(i)
}

fn check_parent_mod_decl(file: &str, source: &str, child_mod: &str) -> Result<(), String> {
    let toks = tokenize_source(file, source, false)?;
    let mut found = 0usize;
    for i in 0..toks.len() {
        if toks[i] == Tok::Ident("mod")
            && toks.get(i + 1).and_then(|t| t.ident()) == Some(child_mod)
        {
            if toks.get(i + 2) != Some(&Tok::Punct(b';')) {
                return Err(format!("{file} has non-standalone `mod {child_mod}`"));
            }
            let start = mod_decl_start(&toks, i);
            if start > 0 && toks[start - 1] == Tok::Punct(b']') {
                return Err(format!(
                    "{file} must not attach attributes to `mod {child_mod};`"
                ));
            }
            found += 1;
        }
    }
    if found != 1 {
        return Err(format!(
            "{file} must declare `mod {child_mod};` once (found {found})"
        ));
    }
    Ok(())
}

fn audit_sweep_sources(
    parent: Option<(&str, &str)>,
    sources: &[(&str, &str)],
) -> Result<(), String> {
    if let Some((parent_file, parent_src)) = parent {
        check_parent_mod_decl(parent_file, parent_src, "attempt_disk_sweep")?;
    }
    let names: BTreeSet<&str> = sources.iter().map(|(name, _)| *name).collect();
    for &(file, source) in sources {
        let toks = tokenize_source(file, source, true)?;
        let mut local_types = BTreeSet::new();
        for w in toks.windows(2) {
            if matches!(w[0], Tok::Ident("struct" | "enum" | "trait" | "type"))
                && let Some(name) = w[1].ident()
            {
                local_types.insert(name);
            }
        }
        let prefix = file
            .strip_suffix("/mod.rs")
            .or_else(|| file.strip_suffix(".rs"))
            .unwrap_or(file);
        let (mut i, mut prev_cfg_test_end) = (0, None);
        while i < toks.len() {
            if toks[i] == Tok::Ident("stringify")
                && toks.get(i + 1) == Some(&Tok::Punct(b'!'))
                && matches!(toks.get(i + 2), Some(Tok::Punct(b'(' | b'[' | b'{')))
            {
                i = matching_close(&toks, i + 2)
                    .ok_or_else(|| format!("{file} has unclosed stringify!"))?
                    + 1;
                continue;
            }
            if toks[i] == Tok::Punct(b'#') {
                let open = if toks.get(i + 1) == Some(&Tok::Punct(b'!')) {
                    i + 2
                } else {
                    i + 1
                };
                if toks.get(open) == Some(&Tok::Punct(b'[')) {
                    let close = matching_close(&toks, open)
                        .ok_or_else(|| format!("{file} has unclosed attribute"))?;
                    let attr = &toks[open + 1..close];
                    check_attribute(file, attr)?;
                    prev_cfg_test_end = matches!(
                        attr,
                        [
                            Tok::Ident("cfg"),
                            Tok::Punct(b'('),
                            Tok::Ident("test"),
                            Tok::Punct(b')')
                        ]
                    )
                    .then_some(close);
                }
                i += 1;
                continue;
            }
            if let Some(name @ ("macro_rules" | "include")) = toks[i].ident()
                && toks.get(i + 1) == Some(&Tok::Punct(b'!'))
            {
                return Err(format!("{file} uses forbidden `{name}!` macro"));
            }
            if toks[i].ident() == Some("extern")
                && toks.get(i + 1).and_then(|t| t.ident()) == Some("crate")
            {
                return Err(format!("{file} uses forbidden `extern crate`"));
            }
            if toks[i] == Tok::Ident("use") && toks.get(i + 1) != Some(&Tok::Punct(b'<')) {
                let next = parse_use_tree(file, &toks, i + 1, &mut Vec::new())?;
                if toks.get(next) != Some(&Tok::Punct(b';')) {
                    return Err(format!("{file} has unsupported trailing tokens in `use`"));
                }
                i = next + 1;
                continue;
            }
            if toks[i] == Tok::Ident("mod") {
                let Some(submod) = toks.get(i + 1).and_then(|t| t.ident()) else {
                    return Err(format!("{file} has unsupported `mod` declaration"));
                };
                if toks.get(i + 2) != Some(&Tok::Punct(b';')) {
                    return Err(format!("{file} has unsupported inline `mod {submod}`"));
                }
                let start = mod_decl_start(&toks, i);
                let attributed = start > 0 && toks[start - 1] == Tok::Punct(b']');
                let cfg_test_tests =
                    attributed && submod == "tests" && prev_cfg_test_end == Some(start - 1);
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
            let prev_is_path_part = i > 0
                && (toks[i - 1].ident().is_some()
                    || (toks[i - 1] == Tok::Punct(b'>')
                        && !(i >= 2 && toks[i - 2] == Tok::Punct(b'-'))));
            let leading = toks[i] == Tok::ColonColon
                && !prev_is_path_part
                && toks.get(i + 1).and_then(|t| t.ident()).is_some();
            let rooted = toks[i].ident().is_some()
                && toks.get(i + 1) == Some(&Tok::ColonColon)
                && (toks.get(i + 2).and_then(|t| t.ident()).is_some()
                    || toks.get(i + 2) == Some(&Tok::Punct(b'<')));
            if leading || rooted {
                if leading {
                    i += 1;
                }
                let mut segs = Vec::new();
                if let Some(first) = toks.get(i).and_then(|t| t.ident()) {
                    segs.push(first);
                    i += 1;
                }
                while toks.get(i) == Some(&Tok::ColonColon) {
                    if let Some(seg) = toks.get(i + 1).and_then(|t| t.ident()) {
                        segs.push(seg);
                        i += 2;
                    } else {
                        break;
                    }
                }
                let full = segs.join("::");
                let allowed = is_allowed_path(&full, true)
                    || (!leading && segs.len() <= 2 && is_allowed_type_head(segs[0], &local_types));
                if !allowed {
                    return Err(format!("{file} references unlisted path `{full}`"));
                }
                if let Some(&bad) = segs.iter().find(|seg| is_forbidden_ident(seg)) {
                    return Err(format!("{file} uses forbidden identifier `{bad}`"));
                }
                continue;
            }
            if let Some(id) = toks[i].ident()
                && is_forbidden_ident(id)
            {
                return Err(format!("{file} uses forbidden identifier `{id}`"));
            }
            i += 1;
        }
    }
    Ok(())
}

/// Surface-limiting capability boundary + enforced token-audit backstop.
///
/// The narrow `AttemptDiskNodeClient` trait and sibling-private adapter in
/// `attempt_disk_client.rs` (plus `service::runtime_upgrade`-private
/// `NodeRuntimeUpgradeEffects`) limit the surface and keep service handles
/// out of sweep signatures. Because this crate still depends on the raw
/// client crate, this token audit (living in `cache_cleanup::tests` so a
/// redirected child cannot drop it) is the enforced backstop; true
/// compile-time exclusion would need a separate crate, which is out of
/// scope.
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
        Some(("cache_cleanup.rs", include_str!("../cache_cleanup.rs"))),
        &embedded,
    )
    .expect("embedded sweep sources and parent mod decl must pass backstop audit");

    audit_sweep_sources(
        None,
        &[(
            "attempt_disk_sweep.rs",
            "#[cfg(test)]\nmod tests;\n#[allow(dead_code)]\n#[instrument(fields(path = \"x\"))]\nfn f() { let cache_path = 1; let r#mod = stringify!(include!(\"x.rs\")); let _ = (cache_path, r#mod); }\nfn g() -> impl Future<Output = ()> + use<> { async {} }\n",
        )],
    )
    .expect("benign forms and use<> precise-capture bounds must not false-positive");

    let check_reject = |label: &str, parent, sources: &[(&str, &str)], expected: &str| {
        let err = audit_sweep_sources(parent, sources)
            .expect_err(&format!("backstop audit must reject {label}"));
        assert!(
            err.contains(expected),
            "{label}: expected {expected:?}, got {err}"
        );
    };
    let single = |label: &str, src: &str, expected: &str| {
        check_reject(label, None, &[("attempt_disk_sweep.rs", src)], expected);
    };
    for (label, src, expected) in [
        (
            "NodeRuntimeUpgradeEffects import",
            "use crate::service::runtime_upgrade::{NodeRuntimeUpgradeEffects, RuntimeUpgradeEffects};\nfn f(s: SandboxManagerService) { let _ = NodeRuntimeUpgradeEffects::for_recovery(s).discard_disk(\"a\", \"b\"); }\n",
            "unlisted path",
        ),
        (
            "inline rooted NodeRuntimeUpgradeEffects",
            "fn f(s: SandboxManagerService) { let _ = crate::service::runtime_upgrade::NodeRuntimeUpgradeEffects::for_recovery(s); }\n",
            "unlisted path",
        ),
        (
            "raw-ident r#lazy path",
            "fn f() { let _ = pplx_space_node_mgr_client::r#lazy(); }\n",
            "unlisted path",
        ),
        (
            "raw-ident r#proto::DeleteBtrfsSnapshotRequest",
            "fn f() -> pplx_space_node_mgr_client::r#proto::DeleteBtrfsSnapshotRequest { todo!() }\n",
            "unlisted path",
        ),
        (
            "raw-ident r#include!",
            "r#include!(\"x.rs\");\n",
            "include!",
        ),
        (
            "extern crate alias",
            "extern crate pplx_space_node_mgr_client as Node;\nfn f() { let _ = Node::lazy(); }\n",
            "extern crate",
        ),
        (
            "uppercase-rooted unlisted path",
            "fn f() { let _ = Node::connect(); }\n",
            "unlisted path",
        ),
        (
            "direct delete_btrfs_snapshot method call",
            "fn f(c: C) { let _ = c.delete_btrfs_snapshot(); }\n",
            "forbidden identifier `delete_btrfs_snapshot`",
        ),
        (
            "client.connector.lazy()",
            "fn f(client: C) { let _ = client.connector.lazy(); }\n",
            "forbidden identifier `connector`",
        ),
        (
            "use-as macro alias",
            "use std::include as load;\nload!(\"x.rs\");\n",
            "use ... as",
        ),
        (
            "macro_rules!",
            "macro_rules! m { () => {} }\n",
            "macro_rules!",
        ),
        ("include!", "include!(\"x.rs\");\n", "include!"),
        (
            "raw C string cr#",
            "const S: &CStr = cr#\"hi\"#;\n",
            "raw string",
        ),
        (
            "raw string r#",
            "const S: &str = r#\"hi\"#;\n",
            "raw string",
        ),
        (
            "raw byte string br",
            "const S: &[u8] = br\"hi\";\n",
            "raw string",
        ),
        (
            "vertical tab",
            "let _ = 1;\x0b\n",
            "non-ASCII or control byte",
        ),
        (
            "non-ASCII attr ws",
            "#\u{00a0}[path = \"x.rs\"]\nmod x;\n",
            "non-ASCII or control byte",
        ),
        (
            "direct #[path]",
            "#[path = \"../x.rs\"]\nmod x;\n",
            "#[path",
        ),
        (
            "cfg_attr path=",
            "# [cfg_attr(unix, path = \"../x.rs\")]\nmod x;\n",
            "cfg_attr",
        ),
        (
            "unlisted attr path",
            "#[crate::evil::attr]\nfn f() {}\n",
            "unlisted path",
        ),
        (
            "leading :: path after ->",
            "fn f() -> ::std::fs::File { todo!() }\n",
            "unlisted path",
        ),
        ("inline mod", "mod x { mod y; }\n", "inline `mod x`"),
    ] {
        single(label, src, expected);
    }
    check_reject(
        "omitted nested submodule",
        None,
        &[
            ("attempt_disk_sweep.rs", "mod queue;\n"),
            ("attempt_disk_sweep/queue.rs", "pub(super) mod retry;\n"),
        ],
        "attempt_disk_sweep/queue/retry.rs",
    );
    check_reject(
        "parent #[path]",
        Some((
            "cache_cleanup.rs",
            "#[path = \"other.rs\"]\nmod attempt_disk_sweep;\n",
        )),
        &[("attempt_disk_sweep.rs", "")],
        "must not attach attributes",
    );
    check_reject(
        "parent #[cfg_attr]",
        Some((
            "cache_cleanup.rs",
            "#[cfg_attr(all(), path = \"other.rs\")]\nmod attempt_disk_sweep;\n",
        )),
        &[("attempt_disk_sweep.rs", "")],
        "must not attach attributes",
    );
}
