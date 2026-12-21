//! Stop and delete when the lifecycle claim cannot be persisted.
//!
//! An ordinary stop or delete whose admission cannot write the `stopping` or
//! `deleting` claim still cleans the runtime up, through node-manager directly
//! rather than the durable cleanup executor, and then reports the persistence
//! failure. A SQLite trigger refuses the claim write here, and an in-process
//! node-manager answers the cleanup. Stops pass `immediate_kill`, which skips
//! the guest filesystem flush: that flush dials the guest's fixed spaced-host
//! socket.

use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::tests::service_tests::insert_test_sandbox;
use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_uds_peer_auth::PeerIdentity;

const CLAIM_REFUSAL: &str = "scripted lifecycle claim refusal";

/// Refuse every write of a sandbox's `stopping` or `deleting` claim.
fn refuse_lifecycle_claims(conn: &crate::db::Connection) {
    conn.execute_batch(&format!(
        "CREATE TEMP TRIGGER unpersisted_cleanup_claim_refusal
         BEFORE UPDATE OF state ON main.sandboxes
         WHEN NEW.state IN ('{}', '{}')
         BEGIN
             SELECT RAISE(ABORT, '{CLAIM_REFUSAL}');
         END;",
        SandboxState::Stopping.as_str(),
        SandboxState::Deleting.as_str(),
    ))
    .unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Rpc {
    Stop,
    Delete,
}

impl Rpc {
    async fn call(self, service: &SandboxManagerService, id: &str, blocking: bool) -> Status {
        let peer = PeerIdentity::new(0, 0, None);
        let call = async {
            match self {
                Self::Stop => {
                    let mut request = Request::new(StopRequest {
                        sandbox_id: id.to_owned(),
                        template_filter: None,
                        blocking,
                        immediate_kill: true,
                    });
                    request.extensions_mut().insert(peer);
                    service.stop(request).await.map(|_| ())
                }
                Self::Delete => {
                    let mut request = Request::new(DeleteRequest {
                        sandbox_id: id.to_owned(),
                        template_filter: None,
                        blocking,
                        discard_retained_filesystem_reason: None,
                    });
                    request.extensions_mut().insert(peer);
                    service.delete(request).await.map(|_| ())
                }
            }
        };
        // Bounds a regression that waits on cleanup instead of failing.
        tokio::time::timeout(Duration::from_secs(30), call)
            .await
            .unwrap_or_else(|_| panic!("{self:?} waited longer than 30 s"))
            .expect_err("the lifecycle claim was refused")
    }

    /// The node cleanup an unpersisted cleanup of `id` asks for.
    fn node_cleanup(
        self,
        id: &str,
        execution_fence: Option<pplx_space_node_mgr_client::proto::ExecutionFence>,
    ) -> CleanupSandboxRequest {
        let stop = matches!(self, Self::Stop);
        CleanupSandboxRequest {
            execution_fence,
            sandbox_id: id.to_owned(),
            force: true,
            // A stop keeps the filesystem and returns once the runtime's slot
            // is released; a delete removes it.
            keep_filesystem: stop,
            return_after_slot_release: stop,
            immediate_kill: stop,
        }
    }

    fn transition(self) -> &'static str {
        match self {
            Self::Stop => "stopping",
            Self::Delete => "deleting",
        }
    }

    fn context(self) -> &'static str {
        match self {
            Self::Stop => "cleanup after unpersisted stop",
            Self::Delete => "cleanup after unpersisted delete",
        }
    }
}

#[tokio::test]
async fn unpersisted_stop_and_delete_clean_up_through_node_manager_and_report_the_claim_failure() {
    if !crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)]) {
        return;
    }
    for rpc in [Rpc::Stop, Rpc::Delete] {
        for blocking in [false, true] {
            for node_refuses in [false, true] {
                let context = format!("{rpc:?} blocking={blocking} node_refuses={node_refuses}");
                let conn = crate::db::test_conn();
                let id = SandboxId::new().to_string();
                insert_test_sandbox(&conn, &id, SandboxState::Started);
                let execution_fence = crate::db::node_execution_fence(&conn, &id)
                    .unwrap()
                    .map(Into::into);
                refuse_lifecycle_claims(&conn);
                let cleanups = Arc::new(Mutex::new(Vec::new()));
                let node_manager = FakeNodeManager::default()
                    .unary("CleanupSandbox", {
                        let cleanups = Arc::clone(&cleanups);
                        move |request: CleanupSandboxRequest| {
                            cleanups.lock().unwrap().push(request);
                            if node_refuses {
                                Err(Status::unavailable("scripted cleanup refusal"))
                            } else {
                                Ok(CleanupSandboxResponse::default())
                            }
                        }
                    })
                    .serve();
                let run_dir = tempfile::tempdir().unwrap();
                // Stop selects only a live runtime: link its `fc.pid`.
                std::fs::create_dir(run_dir.path().join(&id)).unwrap();
                std::os::unix::fs::symlink(run_dir.path(), run_dir.path().join(&id).join("fc.pid"))
                    .unwrap();
                let service = SandboxManagerService::new_with_options(
                    conn,
                    SandboxManagerServiceOptions {
                        node_manager: node_manager.connector(),
                        ..SandboxManagerServiceOptions::for_test_in(run_dir.path())
                    },
                );

                let error = rpc.call(&service, &id, blocking).await;

                // Admission ran, so the caller's Stop owns this cleanup: an
                // error after admission must not say it was refused.
                assert!(
                    !pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
                    "{context}: {error}"
                );
                if node_refuses {
                    assert_eq!(error.code(), tonic::Code::Unavailable, "{context}: {error}");
                    assert_eq!(
                        error.message(),
                        format!("{}: scripted cleanup refusal", rpc.context()),
                        "{context}"
                    );
                } else {
                    assert_eq!(error.code(), tonic::Code::Internal, "{context}: {error}");
                    let message = error.message();
                    assert!(
                        message.starts_with(&format!(
                            "runtime cleanup completed but {} transition could not be persisted for sandbox {id}: claim cleanup lifecycle failed: ",
                            rpc.transition()
                        )) && message.contains(CLAIM_REFUSAL),
                        "{context}: {error}"
                    );
                }
                assert_eq!(
                    *cleanups.lock().unwrap(),
                    vec![rpc.node_cleanup(&id, execution_fence)],
                    "{context}"
                );
                assert_eq!(
                    node_manager.calls(),
                    vec!["CleanupSandbox".to_owned()],
                    "{context}"
                );
                let db = service.db_conn().unwrap();
                let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
                assert_eq!(
                    row.state,
                    SandboxStatus::from(SandboxState::Started),
                    "{context}"
                );
                assert_eq!(row.cleanup_completion, None, "{context}");
                assert!(
                    crate::db::cleanup_episode(&db, &id).unwrap().is_none(),
                    "{context}"
                );
                assert!(
                    pplx_space_common_jobs::db::find_active_job(
                        db.raw(),
                        crate::db::cleanup_jobs::KIND,
                        &id
                    )
                    .unwrap()
                    .is_none(),
                    "{context}"
                );
                assert!(
                    crate::db::list_node_dirty_refs(&db, 100)
                        .unwrap()
                        .is_empty(),
                    "{context}"
                );
            }
        }
    }
}

#[tokio::test]
async fn unpersisted_admission_preserves_flush_qualification_after_row_loss() {
    use crate::db::cleanup_jobs::GuestFlush;
    use crate::db::test_fixtures::state_write_fixtures::with_sandbox_params;
    use pplx_space_execution_spec::guest_image::{
        GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let windows = GuestImageContract::new(
        GuestDiskLayout::OpaqueRawDisk,
        GuestReadiness::Agent,
        GuestNetwork::SlotDhcpV1,
        GuestAgent::Spaced,
    )
    .unwrap();
    for (image, runtime, bound, expected) in [
        (
            GuestImageContract::default(),
            "fc",
            false,
            GuestFlush::BeforeTermination,
        ),
        (windows, "ch", true, GuestFlush::BeforeTermination),
        (windows, "ch", false, GuestFlush::Forbidden),
    ] {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        with_sandbox_params(
            &id,
            SandboxState::Started,
            |params| {
                params.guest_image = image;
                params.runtime = runtime;
            },
            |params| crate::db::insert_sandbox(&conn, params).unwrap(),
        );
        if bound {
            let environments =
                pplx_space_execution_catalog::catalog::CompiledEnvironment::for_architecture(
                    pplx_space_cpu_arch::Arch::X86_64,
                )
                .unwrap();
            let execution = environments
                .iter()
                .find(|entry| entry.name() == "ch-54.0-windows-uefi")
                .unwrap()
                .definition()
                .execution_requirements()
                .unwrap();
            crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
        }
        refuse_lifecycle_claims(&conn);
        let scratch = tempfile::tempdir().unwrap();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions::for_test_in(scratch.path()),
        );
        service.shutdown_token.cancel();
        service.task_tracker.close();
        service.task_tracker.wait().await;
        let admission = service
            .admit_selected_cleanup(
                sandbox_id,
                CleanupCompletion::MarkStopped,
                false,
                true,
                None,
                false,
            )
            .await
            .unwrap_or_else(|error| panic!("cleanup admission: {}", error.into_status()));
        assert!(admission.is_unpersisted_for_sandbox(sandbox_id).unwrap());
        crate::db::delete_sandbox(&service.db_conn().unwrap(), &id).unwrap();
        assert_eq!(
            service
                .lookup_sandbox(&id)
                .err()
                .expect("row was removed")
                .code(),
            tonic::Code::NotFound
        );
        assert_eq!(
            admission.fallback_guest_flush(GuestFlush::BeforeTermination),
            expected
        );
        assert_eq!(
            admission.fallback_guest_flush(GuestFlush::Forbidden),
            GuestFlush::Forbidden
        );
        assert_eq!(
            admission.fallback_guest_flush(GuestFlush::Unrequested),
            GuestFlush::Unrequested
        );
    }
}

/// Durable deletion can remove the row while an unpersisted Stop's cleanup
/// runs, so the cleanup's execution-fence read finds no row. That Stop
/// reports NOT_FOUND, which the shim takes as released. A rowless sandbox
/// whose cache directory remains, and a fence read that fails while the row
/// exists, stay UNAVAILABLE so the caller retries.
#[tokio::test]
async fn unpersisted_stop_of_a_sandbox_deleted_during_cleanup_reports_not_found() {
    if !crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)]) {
        return;
    }
    for (row_deleted, cache_remains, want) in [
        (true, false, tonic::Code::NotFound),
        (true, true, tonic::Code::Unavailable),
        (false, false, tonic::Code::Unavailable),
    ] {
        let context = format!("row_deleted={row_deleted} cache_remains={cache_remains}");
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        refuse_lifecycle_claims(&conn);
        let run_dir = tempfile::tempdir().unwrap();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: FakeNodeManager::default().serve().connector(),
                ..SandboxManagerServiceOptions::for_test_in(run_dir.path())
            },
        );
        let cache_root = tempfile::tempdir().unwrap();
        *service.cleanup_executor.cache_dir.lock().unwrap() = Some(cache_root.path().to_owned());
        if cache_remains {
            std::fs::create_dir_all(cache_root.path().join(&id)).unwrap();
        }

        let admission = service
            .admit_selected_cleanup(
                sandbox_id,
                CleanupCompletion::MarkStopped,
                true,
                true,
                None,
                false,
            )
            .await
            .unwrap();
        assert!(
            admission.is_unpersisted_for_sandbox(sandbox_id).unwrap(),
            "{context}"
        );
        let error = service
            .run_cleanup_after_persistence_failure_with_node_dispatch(
                SynchronousCleanupRequest {
                    sandbox_id: &id,
                    uuid8: &id,
                    keep_filesystem: true,
                    context: "cleanup after unpersisted stop",
                    completion: CleanupCompletion::MarkStopped,
                    published_artifact: None,
                    immediate_kill: true,
                    guest_flush: crate::db::cleanup_jobs::GuestFlush::Forbidden,
                },
                &admission,
                || async {
                    if row_deleted {
                        // Durable deletion completes during the dispatch, and
                        // the dispatch reads the fence as node cleanup does.
                        let db = service.db_conn().unwrap();
                        crate::db::delete_sandbox(&db, &id).unwrap();
                        drop(db);
                        crate::service::cleanup_support::read_node_execution_fence(&service.db, &id)
                            .map(|_| ())
                    } else {
                        Err(Status::unavailable(
                            "read node execution authority: database is locked",
                        ))
                    }
                },
            )
            .await
            .expect_err("no cleanup completed");
        assert_eq!(error.code(), want, "{context}: {error}");
    }
}

#[tokio::test]
async fn unpersisted_delete_refusal_keeps_monitoring_and_unmarked_disarms_it() {
    if !crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)]) {
        return;
    }
    let marker = pplx_space_sbx_mgr_client::RESTORE_UPGRADE_RETAINED_BACKUP;
    for marked in [true, false] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        if marked {
            conn.execute(
                "UPDATE sandboxes SET failure_reason = ?1 WHERE id = ?2",
                [marker, id.as_str()],
            )
            .unwrap();
        }
        refuse_lifecycle_claims(&conn);
        let nm = FakeNodeManager::default()
            .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
                Ok(CleanupSandboxResponse::default())
            })
            .serve();
        let run_dir = tempfile::tempdir().unwrap();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: nm.connector(),
                ..SandboxManagerServiceOptions::for_test_in(run_dir.path())
            },
        );
        service.watchdog.rearm_sandbox_from_db(&id).await;
        service
            .snapshot_scheduler
            .add_sandbox(id.clone(), "seed".to_owned())
            .await;
        assert!(service.watchdog.sidecar_info_for_test(&id).await.is_some());
        assert!(service.snapshot_scheduler.is_active(&id).await);
        let err = Rpc::Delete.call(&service, &id, false).await;
        assert_eq!(
            err.code(),
            if marked {
                tonic::Code::FailedPrecondition
            } else {
                tonic::Code::Internal
            },
            "marked={marked}: {err}"
        );
        let cleanup_calls = nm
            .calls()
            .into_iter()
            .filter(|call| call == "CleanupSandbox")
            .count();
        assert_eq!(cleanup_calls, usize::from(!marked));
        assert_eq!(
            service.watchdog.sidecar_info_for_test(&id).await.is_some(),
            marked
        );
        assert_eq!(service.snapshot_scheduler.is_active(&id).await, marked);
    }
}
