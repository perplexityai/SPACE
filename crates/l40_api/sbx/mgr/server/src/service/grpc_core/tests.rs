use super::*;
use crate::service::tests::service_tests::insert_test_sandbox;
use pplx_space_host_layout::identities::users;
use pplx_space_uds_peer_auth::PeerIdentity;

fn peer_request<T>(message: T, peer: Option<PeerIdentity>) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(peer) = peer {
        request.extensions_mut().insert(peer);
    }
    request
}

fn root_peer() -> PeerIdentity {
    PeerIdentity::new(0, 0, None)
}

fn service_peer(user: &pplx_space_host_layout::identities::LinuxUser) -> PeerIdentity {
    PeerIdentity::new(user.uid, user.primary_group.gid, None)
}

/// Run the test in a child process without the feature-flag provider and
/// route-fence environment, so service construction cannot start a provider.
/// Call before constructing any service; return when false.
fn enter_isolated_test_process() -> bool {
    crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)])
}

/// A service whose host dependencies all resolve under `scratch`; see
/// [`SandboxManagerServiceOptions::for_test_in`].
fn isolated_service(
    conn: crate::db::Connection,
    scratch: &std::path::Path,
    node_role: Option<NodeRole>,
) -> SandboxManagerService {
    SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_role,
            ..SandboxManagerServiceOptions::for_test_in(scratch)
        },
    )
}

/// An auto-lifecycle authority no proto value names. Create parses it last
/// before template lookup. A lookup past the barrier stops at the test
/// service's template-manager fake, whose socket is unbound: the lookup fails
/// to connect (`TemplateLookupError::Connect`), which create reports as
/// `Internal` "cannot connect to template-manager".
const BARRIER_AUTHORITY: i32 = 98;
/// The barrier's refusal; no case expects this message for its own refusal.
const BARRIER_REFUSAL: &str = "policy authority proto value 98 is unknown";

#[tokio::test]
async fn legacy_delete_after_durable_delete_does_not_dispatch_node_cleanup() {
    if !enter_isolated_test_process() {
        return;
    }
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Started);
    let service = isolated_service(conn, scratch.path(), None);
    // Completed durable deletion leaves no canonical cache directory.
    let cache_root = tempfile::tempdir().unwrap();
    *service.cleanup_executor.cache_dir.lock().unwrap() = Some(cache_root.path().to_owned());

    // The shim observed a live sandbox before durable deletion completed.
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Started)
    );
    {
        let db = service.db.lock().unwrap();
        crate::db::test_fixtures::state_write_fixtures::apply_edge(
            &db,
            &id,
            &crate::db::edges::DELETE_ADMISSION,
        );
        crate::db::set_cleanup_intent(&db, &id, false, CleanupCompletion::DeleteRow).unwrap();
        crate::db::complete_row_intent_cleanup(&db, &id, CleanupCompletion::DeleteRow, None)
            .unwrap();
        assert!(crate::db::get_sandbox(&db, &id).unwrap().is_none());
    }

    // Exercise Delete's missing-row admission and dispatch path. Injecting the
    // dispatch keeps even a regression from dialing the host's node-manager.
    let admission = service
        .admit_selected_cleanup(
            sandbox_id,
            CleanupCompletion::DeleteRow,
            false,
            true,
            None,
            false,
        )
        .await
        .unwrap();
    service
        .run_cleanup_after_persistence_failure_with_node_dispatch(
            SynchronousCleanupRequest {
                sandbox_id: &id,
                uuid8: &id,
                keep_filesystem: false,
                context: "cleanup after unpersisted delete",
                completion: CleanupCompletion::DeleteRow,
                published_artifact: None,
                immediate_kill: true,
                guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
            },
            &admission,
            || async {
                panic!("an already-deleted sandbox must not dispatch or acknowledge node cleanup")
            },
        )
        .await
        .unwrap();
    service
        .finish_unpersisted_delete_cleanup(
            &id,
            admission.into_unpersisted_error(sandbox_id).unwrap(),
        )
        .unwrap();
}

#[tokio::test]
async fn delete_of_rowless_disk_sandbox_is_not_reported_deleted() {
    if !enter_isolated_test_process() {
        return;
    }
    let scratch = tempfile::tempdir().unwrap();
    let cache_root = tempfile::tempdir().unwrap();
    let service = isolated_service(crate::db::test_conn(), scratch.path(), None);
    *service.cleanup_executor.cache_dir.lock().unwrap() = Some(cache_root.path().to_owned());
    // No row, but the canonical cache directory selects it for cleanup.
    let id = SandboxId::new().to_string();
    let cache_dir = cache_root.path().join(&id);
    std::fs::create_dir_all(cache_dir.join("instance")).unwrap();

    for blocking in [true, false] {
        let error = service
            .delete(peer_request(
                DeleteRequest {
                    sandbox_id: id.clone(),
                    template_filter: None,
                    blocking,
                    discard_retained_filesystem_reason: None,
                },
                Some(root_peer()),
            ))
            .await
            .expect_err("a rowless sandbox with remaining disk state is not deleted");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        assert!(
            cache_dir.is_dir(),
            "the selected cache directory must remain"
        );
    }
    assert!(service.lookup_sandbox(&id).is_err());
}

/// A create refused by the auto-lifecycle authority parse, the last check
/// before template lookup. Every create case starts from it, so a regression
/// that removes the refusal a case pins still stops here, with a refusal that
/// case does not expect.
fn create_refused_before_template_lookup() -> CreateRequest {
    CreateRequest {
        template: "seed".into(),
        owner: "root@local".into(),
        runtime: pplx_space_execution_spec::RUNTIME_FIRECRACKER_ALIAS.into(),
        boot_mode: BootMode::Cold as i32,
        sandbox_id: Some(SandboxId::new().to_string()),
        auto_lifecycle: Some(Default::default()),
        auto_lifecycle_authority: BARRIER_AUTHORITY,
        ..Default::default()
    }
}

fn every_boot_mode() -> [BootMode; 4] {
    let modes = [
        BootMode::Unspecified,
        BootMode::Cold,
        BootMode::BaseSnapshot,
        BootMode::Pool,
    ];
    // A new variant fails to compile here until it joins the sweep.
    for mode in modes {
        match mode {
            BootMode::Unspecified | BootMode::Cold | BootMode::BaseSnapshot | BootMode::Pool => {}
        }
    }
    modes
}

#[tokio::test]
async fn forwarded_create_refuses_owner_and_network_policy_authority_before_template_lookup() {
    use pplx_space_net_common::{NetworkPolicyV1, proto::PolicyAuthority};

    if !enter_isolated_test_process() {
        return;
    }
    struct Case {
        name: &'static str,
        owner: &'static str,
        network_policy_authority: Option<i32>,
        code: tonic::Code,
        message: &'static str,
    }
    // Every declared network-policy authority plus an unknown value.
    let cases = [
        Case {
            name: "template-manager owner",
            owner: "tmplmgr@local",
            network_policy_authority: None,
            code: tonic::Code::PermissionDenied,
            message: "tmplmgr@local",
        },
        Case {
            name: "local network policy",
            owner: "root@local",
            network_policy_authority: Some(PolicyAuthority::Local as i32),
            code: tonic::Code::PermissionDenied,
            message: "authority=local",
        },
        Case {
            name: "unspecified network policy authority",
            owner: "root@local",
            network_policy_authority: Some(PolicyAuthority::Unspecified as i32),
            code: tonic::Code::InvalidArgument,
            message: "policy authority proto value is unspecified",
        },
        Case {
            name: "unknown network policy authority",
            owner: "root@local",
            network_policy_authority: Some(99),
            code: tonic::Code::InvalidArgument,
            message: "policy authority proto value 99 is unknown",
        },
        // Accepted from a forwarded peer: only the barrier refuses these.
        Case {
            name: "no network policy",
            owner: "root@local",
            network_policy_authority: None,
            code: tonic::Code::InvalidArgument,
            message: BARRIER_REFUSAL,
        },
        Case {
            name: "cluster network policy",
            owner: "root@local",
            network_policy_authority: Some(PolicyAuthority::Cluster as i32),
            code: tonic::Code::InvalidArgument,
            message: BARRIER_REFUSAL,
        },
    ];
    for boot_mode in every_boot_mode() {
        for case in &cases {
            let context = format!("{} ({boot_mode:?})", case.name);
            let scratch = tempfile::tempdir().unwrap();
            let service = isolated_service(crate::db::test_conn(), scratch.path(), None);
            let request = CreateRequest {
                owner: case.owner.into(),
                boot_mode: boot_mode as i32,
                network_policy: case
                    .network_policy_authority
                    .map(|_| (&NetworkPolicyV1::allow_all()).into()),
                network_policy_authority: case.network_policy_authority.unwrap_or_default(),
                ..create_refused_before_template_lookup()
            };

            let error = service
                .create(peer_request(
                    request,
                    Some(service_peer(&users::SPACE_NODEAPI)),
                ))
                .await
                .expect_err(case.name);
            assert_eq!(error.code(), case.code, "{context}: {error}");
            assert!(error.message().contains(case.message), "{context}: {error}");
        }
    }
}

/// Bounds every wait on cleanup, including correct runs: blocking RPCs and
/// job waits rely on the executor's wake-up, whose fallback is a one-second
/// tick, so the bound leaves room for a loaded CI runner. A regression that
/// blocks on held node cleanup fails here instead of hanging.
const CLEANUP_WAIT: Duration = Duration::from_secs(30);

async fn within_cleanup_wait<F: std::future::Future>(context: &str, future: F) -> F::Output {
    tokio::time::timeout(CLEANUP_WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("{context}: waited longer than {CLEANUP_WAIT:?}"))
}

/// Stop and delete reach node cleanup only through the executor's test
/// dispatch, which waits for a permit the test grants. The runtime liveness
/// probe reads a test-owned run directory. Every admitted stop or ordinary
/// delete still removes watchdog monitoring, which stats the fixed sidecar
/// pid path of the fresh sandbox id; nothing exists there and nothing is
/// probed.
struct CleanupFixture {
    service: SandboxManagerService,
    run_dir: tempfile::TempDir,
    dispatch_permits: Arc<tokio::sync::Semaphore>,
}

impl CleanupFixture {
    fn new(conn: crate::db::Connection, dispatch_permits: usize) -> Self {
        Self::with_node_role(conn, dispatch_permits, None)
    }

    fn with_node_role(
        conn: crate::db::Connection,
        dispatch_permits: usize,
        node_role: Option<NodeRole>,
    ) -> Self {
        let run_dir = tempfile::tempdir().unwrap();
        let service = isolated_service(conn, run_dir.path(), node_role);
        let dispatch_permits = Arc::new(tokio::sync::Semaphore::new(dispatch_permits));
        let permits = Arc::clone(&dispatch_permits);
        *service.cleanup_executor.dispatch.lock().unwrap() = Some(Arc::new(move |_, _| {
            let permits = Arc::clone(&permits);
            Box::pin(async move {
                match permits.acquire().await {
                    Ok(permit) => {
                        permit.forget();
                        Ok(())
                    }
                    Err(_) => Err(Status::unavailable("test node cleanup closed")),
                }
            })
        }));
        Self {
            service,
            run_dir,
            dispatch_permits,
        }
    }

    /// Make the liveness probe report a runtime for `id`.
    fn mark_running(&self, id: &str) {
        let sandbox_dir = self.run_dir.path().join(id);
        std::fs::create_dir(&sandbox_dir).unwrap();
        std::os::unix::fs::symlink(self.run_dir.path(), sandbox_dir.join("fc.pid")).unwrap();
    }

    fn state(&self, id: &str) -> Option<SandboxStatus> {
        crate::db::get_sandbox(&self.service.db_conn().unwrap(), id)
            .unwrap()
            .map(|row| row.state)
    }

    fn active_cleanup_job(&self, id: &str) -> Option<pplx_space_accounts::JobId> {
        pplx_space_common_jobs::db::find_active_job(
            self.service.db_conn().unwrap().raw(),
            crate::db::cleanup_jobs::KIND,
            id,
        )
        .unwrap()
    }

    fn dirty_ids(&self) -> Vec<String> {
        crate::db::list_node_dirty_refs(&self.service.db_conn().unwrap(), 100)
            .unwrap()
            .into_iter()
            .map(|row| row.element_value)
            .collect()
    }

    /// The sandbox kept `state` and gained no cleanup work or publication.
    fn assert_untouched(&self, id: &str, state: SandboxState, context: &str) {
        assert_eq!(self.state(id), Some(state.into()), "{context}");
        assert!(
            crate::db::cleanup_episode(&self.service.db_conn().unwrap(), id)
                .unwrap()
                .is_none(),
            "{context}"
        );
        assert!(self.active_cleanup_job(id).is_none(), "{context}");
        assert!(self.dirty_ids().is_empty(), "{context}");
    }

    async fn shutdown(self) {
        self.dispatch_permits.close();
        self.service.shutdown_token.cancel();
        self.service.task_tracker.close();
        within_cleanup_wait("shutdown", self.service.task_tracker.wait()).await;
    }
}

#[derive(Clone, Copy, Debug)]
enum CleanupRpc {
    Stop,
    Delete,
}

impl CleanupRpc {
    async fn call(
        self,
        service: &SandboxManagerService,
        peer: Option<PeerIdentity>,
        sandbox_id: &str,
        template_filter: Option<&str>,
        blocking: bool,
    ) -> Result<Vec<String>, Status> {
        let template_filter = template_filter.map(str::to_owned);
        let call = async {
            match self {
                Self::Stop => service
                    .stop(peer_request(
                        StopRequest {
                            sandbox_id: sandbox_id.to_owned(),
                            template_filter,
                            blocking,
                            immediate_kill: false,
                        },
                        peer,
                    ))
                    .await
                    .map(|response| response.into_inner().stopped_ids),
                Self::Delete => service
                    .delete(peer_request(
                        DeleteRequest {
                            sandbox_id: sandbox_id.to_owned(),
                            template_filter,
                            blocking,
                            discard_retained_filesystem_reason: None,
                        },
                        peer,
                    ))
                    .await
                    .map(|response| response.into_inner().deleted_ids),
            }
        };
        within_cleanup_wait(&format!("{self:?}"), call).await
    }

    /// Where a completed cleanup leaves the row.
    fn completed_state(self) -> Option<SandboxStatus> {
        match self {
            Self::Stop => Some(SandboxState::Stopped.into()),
            Self::Delete => None,
        }
    }

    /// Where an admitted, not yet completed cleanup leaves the row.
    fn admitted_state(self) -> SandboxState {
        match self {
            Self::Stop => SandboxState::Stopping,
            Self::Delete => SandboxState::Deleting,
        }
    }
}

fn insert_owned_sandbox(conn: &crate::db::Connection, id: &str, owner: &str) {
    let sandbox_id = SandboxId::from_str(id).unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Started.into(),
            template: "seed",
            template_hash: Some("hash"),
            user: &SandboxOwner::parse(owner.to_owned()).unwrap(),
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

#[tokio::test]
async fn core_rpcs_refuse_unauthenticated_and_unlisted_peers_without_mutation() {
    if !enter_isolated_test_process() {
        return;
    }
    // Create's owner check refuses node-ctl as well, so its refusal is pinned
    // by message to the peer check.
    for (peer, code, create_message) in [
        (
            None,
            tonic::Code::Unauthenticated,
            "UDS peer credentials missing",
        ),
        (
            Some(service_peer(&users::SPACE_NODECTL)),
            tonic::Code::PermissionDenied,
            "not authorized for Create",
        ),
    ] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        // Grant dispatch so a regression that admits the peer completes
        // instead of waiting for node cleanup.
        let fixture = CleanupFixture::new(conn, 4);
        fixture.mark_running(&id);
        let create = create_refused_before_template_lookup();
        let created_id = create.sandbox_id.clone().unwrap();

        let create_error = fixture
            .service
            .create(peer_request(create, peer.clone()))
            .await
            .expect_err("create");
        assert_eq!(create_error.code(), code, "create: {create_error}");
        assert!(
            create_error.message().contains(create_message),
            "create: {create_error}"
        );
        for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
            let error = rpc
                .call(&fixture.service, peer.clone(), &id, None, true)
                .await
                .expect_err("unauthorized cleanup");
            assert_eq!(error.code(), code, "{rpc:?}");
        }

        assert!(
            !crate::db::sandbox_exists(&fixture.service.db_conn().unwrap(), &created_id).unwrap()
        );
        fixture.assert_untouched(&id, SandboxState::Started, &format!("{code:?}"));
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn stop_selects_only_a_live_runtime_and_both_treat_an_empty_template_filter_as_none() {
    if !enter_isolated_test_process() {
        return;
    }
    struct Case {
        name: &'static str,
        row: bool,
        running: bool,
        template_filter: Option<&'static str>,
        stop_selects: bool,
        delete_selects: bool,
    }
    let cases = [
        Case {
            name: "no template filter",
            row: true,
            running: true,
            template_filter: None,
            stop_selects: true,
            delete_selects: true,
        },
        Case {
            name: "empty template filter",
            row: true,
            running: true,
            template_filter: Some(""),
            stop_selects: true,
            delete_selects: true,
        },
        Case {
            name: "other template",
            row: true,
            running: true,
            template_filter: Some("other"),
            stop_selects: false,
            delete_selects: false,
        },
        Case {
            name: "no live runtime",
            row: true,
            running: false,
            template_filter: None,
            stop_selects: false,
            delete_selects: true,
        },
        // Absent sandboxes are idempotent successes. The lookup stats the
        // fixed sandbox cache path of a fresh UUID, which does not exist.
        Case {
            name: "absent sandbox",
            row: false,
            running: false,
            template_filter: None,
            stop_selects: false,
            delete_selects: false,
        },
    ];
    for case in cases {
        for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
            let context = format!("{} ({rpc:?})", case.name);
            let conn = crate::db::test_conn();
            let id = SandboxId::new().to_string();
            if case.row {
                insert_test_sandbox(&conn, &id, SandboxState::Started);
            }
            let fixture = CleanupFixture::new(conn, 4);
            if case.running {
                fixture.mark_running(&id);
            }
            let selected = match rpc {
                CleanupRpc::Stop => case.stop_selects,
                CleanupRpc::Delete => case.delete_selects,
            };

            let ids = rpc
                .call(
                    &fixture.service,
                    Some(root_peer()),
                    &id,
                    case.template_filter,
                    true,
                )
                .await
                .unwrap();

            if selected {
                assert_eq!(ids, vec![id.clone()], "{context}");
                assert_eq!(fixture.state(&id), rpc.completed_state(), "{context}");
                assert!(fixture.dirty_ids().contains(&id), "{context}");
            } else {
                assert!(ids.is_empty(), "{context}");
                if case.row {
                    fixture.assert_untouched(&id, SandboxState::Started, &context);
                } else {
                    assert_eq!(fixture.state(&id), None, "{context}");
                    assert!(fixture.dirty_ids().is_empty(), "{context}");
                }
            }
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn nonblocking_cleanup_returns_once_admitted_and_honors_skip_node_publish() {
    if !enter_isolated_test_process() {
        return;
    }
    for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
        for skip_node_publish in [false, true] {
            let context = format!("{rpc:?} skip_node_publish={skip_node_publish}");
            let conn = crate::db::test_conn();
            let id = SandboxId::new().to_string();
            insert_test_sandbox(&conn, &id, SandboxState::Started);
            // No dispatch permit: node cleanup cannot finish before the RPC
            // returns.
            let fixture = CleanupFixture::new(conn, 0);
            fixture.mark_running(&id);
            let mut request = peer_request((), Some(root_peer()));
            if skip_node_publish {
                request.metadata_mut().insert(
                    crate::node_state_sync::SKIP_NODE_PUBLISH_METADATA,
                    tonic::metadata::MetadataValue::from_static("true"),
                );
            }
            let (metadata, extensions, ()) = request.into_parts();
            let call = async {
                match rpc {
                    CleanupRpc::Stop => {
                        fixture
                            .service
                            .stop(Request::from_parts(
                                metadata,
                                extensions,
                                StopRequest {
                                    sandbox_id: id.clone(),
                                    template_filter: None,
                                    blocking: false,
                                    immediate_kill: false,
                                },
                            ))
                            .await
                            .unwrap()
                            .into_inner()
                            .stopped_ids
                    }
                    CleanupRpc::Delete => {
                        fixture
                            .service
                            .delete(Request::from_parts(
                                metadata,
                                extensions,
                                DeleteRequest {
                                    sandbox_id: id.clone(),
                                    template_filter: None,
                                    blocking: false,
                                    discard_retained_filesystem_reason: None,
                                },
                            ))
                            .await
                            .unwrap()
                            .into_inner()
                            .deleted_ids
                    }
                }
            };
            // A non-blocking RPC must return while node cleanup is still held.
            let ids = within_cleanup_wait(&context, call).await;

            assert_eq!(ids, vec![id.clone()], "{context}");
            assert_eq!(
                fixture.state(&id),
                Some(rpc.admitted_state().into()),
                "{context}"
            );
            let job = fixture
                .active_cleanup_job(&id)
                .unwrap_or_else(|| panic!("{context}: admitted cleanup is durable"));
            assert_eq!(
                fixture.dirty_ids().contains(&id),
                !skip_node_publish,
                "{context}"
            );

            fixture.dispatch_permits.add_permits(1);
            within_cleanup_wait(&context, fixture.service.wait_cleanup_job(job))
                .await
                .unwrap();
            assert_eq!(fixture.state(&id), rpc.completed_state(), "{context}");
            // The header defers the dirty ref rather than suppressing it:
            // completion marks the sandbox dirty just after the job settles.
            within_cleanup_wait(&context, async {
                while !fixture.dirty_ids().contains(&id) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn template_manager_cleanup_requires_a_template_owned_sandbox() {
    if !enter_isolated_test_process() {
        return;
    }
    let template_manager_owner = SandboxOwnerKind::TemplateManager
        .reserved_owner_label()
        .unwrap();
    for (owner, allowed) in [("user", false), (template_manager_owner, true)] {
        for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
            let context = format!("{owner} ({rpc:?})");
            let conn = crate::db::test_conn();
            let id = SandboxId::new().to_string();
            insert_owned_sandbox(&conn, &id, owner);
            let fixture = CleanupFixture::new(conn, 4);
            fixture.mark_running(&id);

            let result = rpc
                .call(
                    &fixture.service,
                    Some(service_peer(&users::SPACE_TMPLMGR)),
                    &id,
                    None,
                    true,
                )
                .await;

            if allowed {
                assert_eq!(result.unwrap(), vec![id.clone()], "{context}");
                assert_eq!(fixture.state(&id), rpc.completed_state(), "{context}");
            } else {
                assert_eq!(
                    result.unwrap_err().code(),
                    tonic::Code::PermissionDenied,
                    "{context}"
                );
                fixture.assert_untouched(&id, SandboxState::Started, &context);
            }
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn cleanup_rpcs_refuse_after_shutdown_without_mutation() {
    if !enter_isolated_test_process() {
        return;
    }
    for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        let fixture = CleanupFixture::new(conn, 4);
        fixture.mark_running(&id);
        fixture.service.shutdown_token.cancel();

        let error = rpc
            .call(&fixture.service, Some(root_peer()), &id, None, false)
            .await
            .expect_err("shutdown closes cleanup admission");

        assert_eq!(error.code(), tonic::Code::Unavailable, "{rpc:?}");
        fixture.assert_untouched(&id, SandboxState::Started, &format!("{rpc:?}"));
        fixture.shutdown().await;
    }
}

fn auto_lifecycle_expectation(
    policy: &AutoLifecyclePolicy,
) -> crate::auto_lifecycle_delete_receipts::AutoLifecycleDeleteExpectation {
    crate::auto_lifecycle_delete_receipts::AutoLifecycleDeleteExpectation {
        policy_fingerprint:
            pplx_space_auto_lifecycle_receipt::AutoLifecyclePolicyFingerprint::for_policy(policy),
        authority: crate::db::PolicyAuthority::Cluster,
    }
}

fn access_idle_delete_policy(at: u64) -> AutoLifecyclePolicy {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleStage,
    };
    AutoLifecyclePolicy {
        wake: Default::default(),
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at,
            action: AutoLifecycleIdleAction::Delete,
        }],
    }
    .normalized()
}

#[tokio::test]
async fn auto_lifecycle_delete_requires_one_canonical_id_and_the_expected_policy() {
    use crate::service::tests::service_tests::insert_test_sandbox_with_policy;

    if !enter_isolated_test_process() {
        return;
    }

    let policy = access_idle_delete_policy(900);
    let stale = access_idle_delete_policy(1800);
    struct Case<'a> {
        name: &'static str,
        uppercase_id: bool,
        template_filter: Option<&'static str>,
        expected_policy: &'a AutoLifecyclePolicy,
        /// The refusal's code and part of its message; one code comes from
        /// more than one branch.
        refusal: Option<(tonic::Code, &'static str)>,
    }
    for case in [
        Case {
            name: "template filter",
            uppercase_id: false,
            template_filter: Some("seed"),
            expected_policy: &policy,
            refusal: Some((
                tonic::Code::Internal,
                "auto-lifecycle delete requires one exact sandbox id",
            )),
        },
        Case {
            name: "non-canonical id",
            uppercase_id: true,
            template_filter: None,
            expected_policy: &policy,
            refusal: Some((
                tonic::Code::Internal,
                "auto-lifecycle delete requires a canonical sandbox id",
            )),
        },
        Case {
            name: "stale policy",
            uppercase_id: false,
            template_filter: None,
            expected_policy: &stale,
            refusal: Some((tonic::Code::Aborted, "auto-lifecycle delete lost its")),
        },
        Case {
            name: "current policy",
            uppercase_id: false,
            template_filter: None,
            expected_policy: &policy,
            refusal: None,
        },
    ] {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        insert_test_sandbox_with_policy(&conn, &id, SandboxState::Started, &policy);
        // Auto-lifecycle delete is admitted only for a cluster-fenced route.
        crate::db::update_space_api_route_identity(
            &conn,
            sandbox_id,
            &pplx_space_sandbox_model::SpaceApiRouteIdentity {
                route_generation: Some(pplx_space_sandbox_model::RouteGeneration::new(7).unwrap()),
                current_node_id: Some(pplx_space_accounts::NodeId::new()),
                execution_generation: Some(ExecutionGeneration::new(7).unwrap()),
                activation_attempt_id: Some(
                    pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
                ),
                substrate_kind: Some(NodeManagedBy::Kubernetes),
                pod_uid: Some(pplx_space_k8s_ids::PodUid::parse("pod-uid-7").unwrap()),
                ..Default::default()
            },
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
        let fixture = CleanupFixture::with_node_role(conn, 4, Some(NodeRole::Worker));
        fixture.mark_running(&id);
        let selector = if case.uppercase_id {
            id.to_uppercase()
        } else {
            id.clone()
        };

        let delete = fixture.service.delete_with_auto_lifecycle_expectation(
            peer_request(
                DeleteRequest {
                    sandbox_id: selector,
                    template_filter: case.template_filter.map(str::to_owned),
                    blocking: true,
                    discard_retained_filesystem_reason: None,
                },
                Some(root_peer()),
            ),
            Some(auto_lifecycle_expectation(case.expected_policy)),
        );
        let result = within_cleanup_wait(case.name, delete).await;

        match case.refusal {
            Some((code, message)) => {
                let error = result.unwrap_err();
                assert_eq!(error.code(), code, "{}: {error}", case.name);
                assert!(error.message().contains(message), "{}: {error}", case.name);
                // The reconciler retries a lost policy comparison by this key.
                assert_eq!(
                    error.metadata().contains_key(
                        crate::service::cleanup::AUTO_LIFECYCLE_DELETE_CAS_LOST_METADATA
                    ),
                    code == tonic::Code::Aborted,
                    "{}",
                    case.name
                );
                fixture.assert_untouched(&id, SandboxState::Started, case.name);
                assert_eq!(
                    crate::db::auto_lifecycle_delete_receipts::pending_receipt_for_sandbox(
                        &fixture.service.db_conn().unwrap(),
                        sandbox_id,
                    )
                    .unwrap(),
                    None,
                    "{}",
                    case.name
                );
            }
            None => {
                assert_eq!(
                    result.unwrap().into_inner().deleted_ids,
                    vec![id.clone()],
                    "{}",
                    case.name
                );
                assert_eq!(fixture.state(&id), None, "{}", case.name);
            }
        }
        fixture.shutdown().await;
    }
}

/// Insert a pool clone whose publication still owns an armed disposal
/// episode, as `PoolWaitClone` leaves it before publication completes.
fn insert_armed_pool_clone(
    conn: &crate::db::Connection,
    owner: &str,
) -> (SandboxId, SandboxCleanupEpisodeId) {
    let id = SandboxId::new();
    let cleanup_id = SandboxCleanupEpisodeId::new();
    crate::db::insert_sandbox_with_cleanup_episode_and_route_evidence(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Creating.into(),
            template: "seed",
            template_hash: Some("sha256:test"),
            user: &SandboxOwner::parse(owner.to_owned()).unwrap(),
            runtime: RuntimeKind::Firecracker.as_str(),
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
        crate::db::CleanupEpisodeSpec {
            id: cleanup_id,
            completion: CleanupCompletion::DeletePoolClone,
            keep_filesystem: false,
            entered_from_state: None,
            activation_state: SandboxState::Creating,
            execution_generation: None,
            activation_attempt_id: None,
        },
        None,
        None,
        None,
    )
    .unwrap();
    (id, cleanup_id)
}

#[tokio::test]
async fn delete_of_a_pool_clone_disposal_requires_an_operator_after_quarantine() {
    if !enter_isolated_test_process() {
        return;
    }
    let template_manager_owner = SandboxOwnerKind::TemplateManager
        .reserved_owner_label()
        .unwrap();
    struct Case {
        name: &'static str,
        owner: &'static str,
        quarantined: bool,
        template_manager_peer: bool,
        auto_lifecycle: bool,
        hold_cleanup_fence: bool,
        blocking: bool,
        /// The refusal's code and part of its message; one code comes from
        /// more than one branch.
        refusal: Option<(tonic::Code, &'static str)>,
    }
    for case in [
        Case {
            name: "publication still owns the clone",
            owner: "deploy",
            quarantined: false,
            template_manager_peer: false,
            auto_lifecycle: false,
            hold_cleanup_fence: false,
            blocking: false,
            refusal: Some((
                tonic::Code::FailedPrecondition,
                "pool clone publication still owns this sandbox",
            )),
        },
        Case {
            name: "template manager after quarantine",
            owner: template_manager_owner,
            quarantined: true,
            template_manager_peer: true,
            auto_lifecycle: false,
            hold_cleanup_fence: false,
            blocking: false,
            refusal: Some((
                tonic::Code::FailedPrecondition,
                "clone disposal hold requires an explicit operator delete",
            )),
        },
        Case {
            name: "auto-lifecycle after quarantine",
            owner: "deploy",
            quarantined: true,
            template_manager_peer: false,
            auto_lifecycle: true,
            hold_cleanup_fence: false,
            blocking: false,
            refusal: Some((
                tonic::Code::FailedPrecondition,
                "clone disposal hold requires an explicit operator delete",
            )),
        },
        Case {
            name: "operator while cleanup is busy",
            owner: "deploy",
            quarantined: true,
            template_manager_peer: false,
            auto_lifecycle: false,
            hold_cleanup_fence: true,
            blocking: false,
            refusal: Some((tonic::Code::Unavailable, "clone disposal is busy")),
        },
        Case {
            name: "operator after quarantine",
            owner: "deploy",
            quarantined: true,
            template_manager_peer: false,
            auto_lifecycle: false,
            hold_cleanup_fence: false,
            blocking: false,
            refusal: None,
        },
        Case {
            name: "blocking operator after quarantine",
            owner: "deploy",
            quarantined: true,
            template_manager_peer: false,
            auto_lifecycle: false,
            hold_cleanup_fence: false,
            blocking: true,
            refusal: None,
        },
    ] {
        let conn = crate::db::test_conn();
        let (sandbox_id, cleanup_id) = insert_armed_pool_clone(&conn, case.owner);
        let id = sandbox_id.to_string();
        if case.quarantined {
            assert!(
                crate::db::mark_quarantined_from_state(
                    &conn,
                    &id,
                    SandboxState::Creating,
                    pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
                    SandboxQuarantineReasonCode::CreateInterrupted,
                    "operator hold during publication",
                    pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
                )
                .unwrap()
            );
        }
        let held_state = if case.quarantined {
            SandboxState::Quarantined
        } else {
            SandboxState::Creating
        };
        // Without a dispatch permit an admitted non-blocking disposal stays
        // observable.
        let fixture = CleanupFixture::new(conn, if case.blocking { 1 } else { 0 });
        let fence = case.hold_cleanup_fence.then(|| {
            let CleanupLockTryResult::Acquired(fence) = fixture.service.try_cleanup_fence(&id)
            else {
                panic!("unused cleanup fence");
            };
            fence
        });
        let peer = if case.template_manager_peer {
            service_peer(&users::SPACE_TMPLMGR)
        } else {
            root_peer()
        };

        let delete = fixture.service.delete_with_auto_lifecycle_expectation(
            peer_request(
                DeleteRequest {
                    sandbox_id: id.clone(),
                    template_filter: None,
                    blocking: case.blocking,
                    discard_retained_filesystem_reason: None,
                },
                Some(peer),
            ),
            case.auto_lifecycle
                .then(|| auto_lifecycle_expectation(&AutoLifecyclePolicy::disabled())),
        );
        // A non-blocking delete must return while node cleanup is still held.
        let result = within_cleanup_wait(case.name, delete).await;
        drop(fence);

        let episode = crate::db::cleanup_episode(&fixture.service.db_conn().unwrap(), &id).unwrap();
        match case.refusal {
            Some((code, message)) => {
                let episode = episode.unwrap();
                assert_eq!(episode.id, cleanup_id, "{}", case.name);
                let error = result.unwrap_err();
                assert_eq!(error.code(), code, "{}: {error}", case.name);
                assert!(error.message().contains(message), "{}: {error}", case.name);
                assert_eq!(fixture.state(&id), Some(held_state.into()), "{}", case.name);
                assert_eq!(episode.requested_at, None, "{}", case.name);
                assert!(fixture.active_cleanup_job(&id).is_none(), "{}", case.name);
            }
            None => {
                assert_eq!(
                    result.unwrap().into_inner().deleted_ids,
                    vec![id.clone()],
                    "{}",
                    case.name
                );
                if case.blocking {
                    assert_eq!(fixture.state(&id), None, "{}", case.name);
                    assert!(episode.is_none(), "{}", case.name);
                } else {
                    let episode = episode.unwrap();
                    assert_eq!(episode.id, cleanup_id, "{}", case.name);
                    assert!(episode.requested_at.is_some(), "{}", case.name);
                    assert!(fixture.active_cleanup_job(&id).is_some(), "{}", case.name);
                }
            }
        }
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn delete_removes_a_quarantine_whose_automatic_recovery_stopped() {
    if !enter_isolated_test_process() {
        return;
    }
    let conn = crate::db::test_conn();
    let sandbox_id = crate::db::test_fixtures::setup_quarantine_recovery_episode(
        &conn,
        SandboxQuarantineReasonCode::OrphanedSandboxRowMissing,
    );
    let id = sandbox_id.to_string();
    for _ in 0..crate::db::QUARANTINE_RECOVERY_PLAN_REJECTION_BOUND {
        crate::db::test_fixtures::record_quarantine_recovery_attempt(
            &conn,
            sandbox_id,
            crate::db::QuarantineRecoveryNoProgressReason::PlanIneligible,
        );
    }
    // Due by its retry time and still not offered: recovery stopped.
    crate::db::test_fixtures::aged::quarantine_retry_due(&conn, sandbox_id);
    assert!(
        crate::db::scan_quarantine_recovery_candidates(&conn)
            .unwrap()
            .candidates
            .is_empty()
    );
    let fixture = CleanupFixture::new(conn, 1);

    // Stopping automatic recovery hands the hold to an operator; this is the
    // operator's disposition.
    let deleted = CleanupRpc::Delete
        .call(&fixture.service, Some(root_peer()), &id, None, true)
        .await
        .unwrap();

    assert_eq!(deleted, vec![id.clone()]);
    assert_eq!(fixture.state(&id), None);
    assert_eq!(
        crate::db::current_quarantine_reason_wire_value(&fixture.service.db_conn().unwrap(), &id)
            .unwrap(),
        None
    );
    fixture.shutdown().await;
}

/// One execution as the shim names it, and as the manager records it in the
/// row's route columns or an open activation claim.
#[derive(Clone)]
struct NamedExecution {
    generation: i64,
    pod_uid: &'static str,
    attempt: pplx_space_sandbox_model::SandboxActivationAttemptId,
}

impl NamedExecution {
    fn new(generation: i64, pod_uid: &'static str) -> Self {
        Self {
            generation,
            pod_uid,
            attempt: pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
        }
    }

    fn wire(&self) -> crate::proto::SpaceApiRouteIdentity {
        crate::proto::SpaceApiRouteIdentity {
            sandbox_id: None,
            route_generation: Some(self.generation.unsigned_abs()),
            current_node_id: Some(pplx_space_accounts::NodeId::new().to_string()),
            execution_generation: Some(self.generation),
            pod_uid: Some(self.pod_uid.to_owned()),
            activation_attempt_id: Some(self.attempt.to_string()),
            substrate_kind: crate::proto::SandboxSubstrateKind::Kubernetes as i32,
        }
    }

    fn write_columns(&self, conn: &crate::db::Connection, id: &str) {
        crate::db::update_space_api_route_identity(
            conn,
            id.parse().unwrap(),
            &pplx_space_sandbox_model::SpaceApiRouteIdentity {
                route_generation: Some(
                    pplx_space_sandbox_model::RouteGeneration::new(self.generation.unsigned_abs())
                        .unwrap(),
                ),
                current_node_id: Some(pplx_space_accounts::NodeId::new()),
                execution_generation: Some(
                    pplx_space_sandbox_model::ExecutionGeneration::new(self.generation).unwrap(),
                ),
                activation_attempt_id: Some(self.attempt),
                substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
                pod_uid: Some(pplx_space_k8s_ids::PodUid::parse(self.pod_uid).unwrap()),
                ..Default::default()
            },
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
    }

    /// Open the activation claim a Create or a Start writes for it.
    fn write_claim(&self, conn: &crate::db::Connection, id: &str) {
        conn.execute(
            "INSERT INTO sandbox_open_route_activations (
                     sandbox_id, route_generation, node_id, execution_generation,
                     pod_uid, substrate_kind, activation_attempt_id, identity_provenance
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(sandbox_id) DO UPDATE SET
                     execution_generation = excluded.execution_generation,
                     pod_uid = excluded.pod_uid,
                     activation_attempt_id = excluded.activation_attempt_id",
            (
                id,
                self.generation,
                pplx_space_accounts::NodeId::new().to_string(),
                self.generation,
                self.pod_uid,
                pplx_space_node_model::NodeManagedBy::Kubernetes.to_string(),
                self.attempt.to_string(),
                "cluster_fenced",
            ),
        )
        .unwrap();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExecutionRpc {
    Stop,
    Delete,
}

impl ExecutionRpc {
    const ALL: [Self; 2] = [Self::Stop, Self::Delete];

    async fn call(
        self,
        service: &SandboxManagerService,
        peer: PeerIdentity,
        sandbox_id: &str,
        expected_execution: Option<crate::proto::SpaceApiRouteIdentity>,
    ) -> Result<Vec<String>, Status> {
        self.call_blocking(service, peer, sandbox_id, expected_execution, false)
            .await
    }

    async fn call_blocking(
        self,
        service: &SandboxManagerService,
        peer: PeerIdentity,
        sandbox_id: &str,
        expected_execution: Option<crate::proto::SpaceApiRouteIdentity>,
        blocking: bool,
    ) -> Result<Vec<String>, Status> {
        let call = async {
            match self {
                Self::Stop => service
                    .stop_execution(peer_request(
                        StopExecutionRequest {
                            sandbox_id: sandbox_id.to_owned(),
                            blocking,
                            immediate_kill: false,
                            expected_execution,
                        },
                        Some(peer),
                    ))
                    .await
                    .map(|response| response.into_inner().stopped_ids),
                Self::Delete => service
                    .delete_execution(peer_request(
                        DeleteExecutionRequest {
                            sandbox_id: sandbox_id.to_owned(),
                            blocking,
                            expected_execution,
                        },
                        Some(peer),
                    ))
                    .await
                    .map(|response| response.into_inner().deleted_ids),
            }
        };
        within_cleanup_wait(&format!("{self:?}"), call).await
    }

    fn admitted_state(self) -> SandboxState {
        match self {
            Self::Stop => SandboxState::Stopping,
            Self::Delete => SandboxState::Deleting,
        }
    }

    /// Where a completed cleanup leaves the row.
    fn completed_state(self) -> Option<SandboxStatus> {
        match self {
            Self::Stop => Some(SandboxState::Stopped.into()),
            Self::Delete => None,
        }
    }
}

/// The call was refused before admission, said why, and left the row alone.
fn assert_not_admitted(
    fixture: &CleanupFixture,
    result: Result<Vec<String>, Status>,
    id: &str,
    state: SandboxState,
    code: tonic::Code,
    message: &str,
    context: &str,
) {
    let error = result.expect_err(context);
    assert_eq!(error.code(), code, "{context}: {error}");
    assert!(error.message().contains(message), "{context}: {error}");
    assert!(
        pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
        "{context}: {error}"
    );
    fixture.assert_untouched(id, state, context);
}

/// A started sandbox with a live runtime. Dispatch never completes, so an
/// admitted cleanup stays in its admitted state.
fn started_execution_fixture() -> (CleanupFixture, String) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Started);
    let fixture = CleanupFixture::new(conn, 0);
    fixture.mark_running(&id);
    (fixture, id)
}

#[tokio::test]
async fn execution_cleanup_compares_each_field_with_the_route_columns() {
    if !enter_isolated_test_process() {
        return;
    }
    let running = NamedExecution::new(3, "pod-uid-running");
    let other = NamedExecution::new(4, "pod-uid-other");
    let only = |pod_uid: bool, generation: bool, attempt: bool, from: &NamedExecution| {
        let mut wire = running.wire();
        let source = from.wire();
        if pod_uid {
            wire.pod_uid = source.pod_uid;
        }
        if generation {
            wire.execution_generation = source.execution_generation;
        }
        if attempt {
            wire.activation_attempt_id = source.activation_attempt_id;
        }
        wire
    };
    let cases = [
        ("all fields match", running.wire(), None),
        (
            "pod_uid alone matches",
            {
                let mut wire = running.wire();
                wire.execution_generation = None;
                wire.activation_attempt_id = None;
                wire
            },
            None,
        ),
        (
            "execution_generation alone matches",
            {
                let mut wire = running.wire();
                wire.pod_uid = None;
                wire.activation_attempt_id = None;
                wire
            },
            None,
        ),
        (
            "pod_uid differs",
            only(true, false, false, &other),
            Some("route's pod_uid"),
        ),
        (
            "execution_generation differs",
            only(false, true, false, &other),
            Some("route's execution_generation"),
        ),
        (
            "activation_attempt_id differs",
            only(false, false, true, &other),
            Some("route's activation_attempt_id"),
        ),
    ];
    for (name, wire, refusal) in cases {
        for rpc in ExecutionRpc::ALL {
            let context = format!("{name} ({rpc:?})");
            let (fixture, id) = started_execution_fixture();
            running.write_columns(&fixture.service.db_conn().unwrap(), &id);
            let result = rpc
                .call(&fixture.service, root_peer(), &id, Some(wire.clone()))
                .await;
            match refusal {
                None => {
                    assert_eq!(result.unwrap(), vec![id.clone()], "{context}");
                    assert_eq!(
                        fixture.state(&id),
                        Some(rpc.admitted_state().into()),
                        "{context}"
                    );
                }
                Some(message) => assert_not_admitted(
                    &fixture,
                    result,
                    &id,
                    SandboxState::Started,
                    tonic::Code::FailedPrecondition,
                    message,
                    &context,
                ),
            }
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn execution_cleanup_requires_every_record_to_hold_the_named_execution() {
    if !enter_isolated_test_process() {
        return;
    }
    let launched = NamedExecution::new(3, "pod-uid-launched");
    let starting = NamedExecution::new(4, "pod-uid-starting");
    // The row still records the launched execution while a newer Start holds
    // the open claim: neither execution is the one the sandbox runs for sure.
    for (named, message) in [
        (&launched, "open activation's pod_uid"),
        (&starting, "route's pod_uid"),
    ] {
        for rpc in ExecutionRpc::ALL {
            let context = format!(
                "columns {} claim {} named {} ({rpc:?})",
                launched.generation, starting.generation, named.generation
            );
            let (fixture, id) = started_execution_fixture();
            let conn = fixture.service.db_conn().unwrap();
            launched.write_columns(&conn, &id);
            starting.write_claim(&conn, &id);
            drop(conn);
            let result = rpc
                .call(&fixture.service, root_peer(), &id, Some(named.wire()))
                .await;
            assert_not_admitted(
                &fixture,
                result,
                &id,
                SandboxState::Started,
                tonic::Code::FailedPrecondition,
                message,
                &context,
            );
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn execution_cleanup_reads_the_open_claim_when_the_row_records_no_route() {
    if !enter_isolated_test_process() {
        return;
    }
    let claimed = NamedExecution::new(1, "pod-uid-claimed");
    let other = NamedExecution::new(1, "pod-uid-other");
    // A started row whose route isn't written yet, and a created row: a cold
    // Create records its execution only in the claim.
    for (state, rpcs) in [
        (SandboxState::Started, &ExecutionRpc::ALL[..]),
        (SandboxState::Created, &[ExecutionRpc::Delete][..]),
    ] {
        for &rpc in rpcs {
            for (named, refusal) in [
                (&claimed, None),
                (&other, Some("open activation's pod_uid")),
            ] {
                let context = format!("{state:?} named {} ({rpc:?})", named.pod_uid);
                let conn = crate::db::test_conn();
                let id = SandboxId::new().to_string();
                insert_test_sandbox(&conn, &id, state);
                claimed.write_claim(&conn, &id);
                let fixture = CleanupFixture::new(conn, 0);
                fixture.mark_running(&id);
                let result = rpc
                    .call(&fixture.service, root_peer(), &id, Some(named.wire()))
                    .await;
                match refusal {
                    None => {
                        assert_eq!(result.unwrap(), vec![id.clone()], "{context}");
                        assert_eq!(
                            fixture.state(&id),
                            Some(rpc.admitted_state().into()),
                            "{context}"
                        );
                    }
                    Some(message) => assert_not_admitted(
                        &fixture,
                        result,
                        &id,
                        state,
                        tonic::Code::FailedPrecondition,
                        message,
                        &context,
                    ),
                }
                fixture.shutdown().await;
            }
        }
    }
}

#[tokio::test]
async fn execution_cleanup_refuses_a_row_that_records_no_execution() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(2, "pod-uid-named");
    for cleared in [false, true] {
        for rpc in ExecutionRpc::ALL {
            let context = format!("cleared={cleared} ({rpc:?})");
            let (fixture, id) = started_execution_fixture();
            if cleared {
                let conn = fixture.service.db_conn().unwrap();
                named.write_columns(&conn, &id);
                crate::db::clear_runtime_fields(&conn, &id).unwrap();
            }
            let result = rpc
                .call(&fixture.service, root_peer(), &id, Some(named.wire()))
                .await;
            assert_not_admitted(
                &fixture,
                result,
                &id,
                SandboxState::Started,
                tonic::Code::FailedPrecondition,
                "records no execution",
                &context,
            );
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn execution_cleanup_compares_under_the_cleanup_fence() {
    if !enter_isolated_test_process() {
        return;
    }
    let launched = NamedExecution::new(3, "pod-uid-launched");
    let starting = NamedExecution::new(4, "pod-uid-starting");
    for rpc in ExecutionRpc::ALL {
        let context = format!("{rpc:?}");
        // The caller read the launched execution from the row. A Start takes
        // the sandbox for a newer execution before the call is admitted.
        let (fixture, id) = started_execution_fixture();
        launched.write_columns(&fixture.service.db_conn().unwrap(), &id);
        let result = {
            let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
            let call = rpc.call(&fixture.service, root_peer(), &id, Some(launched.wire()));
            tokio::pin!(call);
            until_waiting_on_fence(&fixture, &id, call.as_mut(), &context).await;
            starting.write_claim(&fixture.service.db_conn().unwrap(), &id);
            drop(fence);
            call.await
        };
        assert_not_admitted(
            &fixture,
            result,
            &id,
            SandboxState::Started,
            tonic::Code::FailedPrecondition,
            "open activation's pod_uid",
            &context,
        );
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn execution_cleanup_marks_refusals_before_admission() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(2, "pod-uid-named");
    let no_execution = crate::proto::SpaceApiRouteIdentity {
        pod_uid: None,
        execution_generation: None,
        ..named.wire()
    };
    let other_sandbox = crate::proto::SpaceApiRouteIdentity {
        sandbox_id: Some(SandboxId::new().to_string()),
        ..named.wire()
    };
    let blank = |pod_uid: Option<&str>, attempt: Option<&str>, sandbox_id: Option<&str>| {
        crate::proto::SpaceApiRouteIdentity {
            pod_uid: pod_uid.map(str::to_owned).or(named.wire().pod_uid),
            activation_attempt_id: attempt
                .map(str::to_owned)
                .or(named.wire().activation_attempt_id),
            sandbox_id: sandbox_id.map(str::to_owned),
            ..named.wire()
        }
    };
    let cases = [
        (
            "expected_execution sets a blank pod_uid",
            root_peer(),
            Some(blank(Some(" "), None, None)),
            tonic::Code::InvalidArgument,
            "blank pod_uid",
        ),
        (
            "expected_execution sets an empty pod_uid",
            root_peer(),
            Some(blank(Some(""), None, None)),
            tonic::Code::InvalidArgument,
            "blank pod_uid",
        ),
        (
            "expected_execution sets a blank activation_attempt_id",
            root_peer(),
            Some(blank(None, Some(""), None)),
            tonic::Code::InvalidArgument,
            "",
        ),
        (
            "expected_execution sets a blank sandbox_id",
            root_peer(),
            Some(blank(None, None, Some(""))),
            tonic::Code::InvalidArgument,
            "sandbox_id",
        ),
        (
            "no expected_execution",
            root_peer(),
            None,
            tonic::Code::InvalidArgument,
            "requires expected_execution",
        ),
        (
            "expected_execution names neither pod_uid nor generation",
            root_peer(),
            Some(no_execution),
            tonic::Code::InvalidArgument,
            "requires expected_execution",
        ),
        (
            "expected_execution names another sandbox",
            root_peer(),
            Some(other_sandbox),
            tonic::Code::InvalidArgument,
            "sandbox",
        ),
        (
            "template-manager peer",
            service_peer(&users::SPACE_TMPLMGR),
            Some(named.wire()),
            tonic::Code::PermissionDenied,
            "Execution",
        ),
    ];
    for (name, peer, wire, code, message) in cases {
        for rpc in ExecutionRpc::ALL {
            let context = format!("{name} ({rpc:?})");
            let (fixture, id) = started_execution_fixture();
            named.write_columns(&fixture.service.db_conn().unwrap(), &id);
            let result = rpc
                .call(&fixture.service, peer.clone(), &id, wire.clone())
                .await;
            assert_not_admitted(
                &fixture,
                result,
                &id,
                SandboxState::Started,
                code,
                message,
                &context,
            );
            fixture.shutdown().await;
        }
    }
}

#[tokio::test]
async fn plain_cleanup_ignores_the_recorded_execution() {
    if !enter_isolated_test_process() {
        return;
    }
    for rpc in [CleanupRpc::Stop, CleanupRpc::Delete] {
        let context = format!("{rpc:?}");
        let (fixture, id) = started_execution_fixture();
        let conn = fixture.service.db_conn().unwrap();
        NamedExecution::new(3, "pod-uid-launched").write_columns(&conn, &id);
        NamedExecution::new(4, "pod-uid-starting").write_claim(&conn, &id);
        drop(conn);
        let ids = rpc
            .call(&fixture.service, Some(root_peer()), &id, None, false)
            .await
            .unwrap();
        assert_eq!(ids, vec![id.clone()], "{context}");
        assert_eq!(
            fixture.state(&id),
            Some(rpc.admitted_state().into()),
            "{context}"
        );
        fixture.shutdown().await;
    }
}

/// With no row and no sandbox cache directory, both answer OK with no IDs,
/// as Stop and Delete do.
#[tokio::test]
async fn execution_cleanup_of_a_missing_sandbox_answers_no_ids() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(3, "pod-uid-launched");
    for rpc in ExecutionRpc::ALL {
        let fixture = CleanupFixture::new(crate::db::test_conn(), 0);
        let id = SandboxId::new().to_string();
        let ids = rpc
            .call(&fixture.service, root_peer(), &id, Some(named.wire()))
            .await
            .unwrap();
        assert!(ids.is_empty(), "{rpc:?}: {ids:?}");
        fixture.shutdown().await;
    }
}

/// With no row and no sandbox cache directory, `StopExecution` reads the
/// runtime's liveness: no `fc.pid` answers OK with no IDs, and a live or
/// unreadable one answers `Unavailable` with the not-admitted trailer. Either
/// way nothing is written and the cleanup executor isn't started. Plain
/// `Stop` answers each as before: OK with no IDs.
#[tokio::test]
async fn stop_execution_of_a_missing_sandbox_reads_its_liveness() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(3, "pod-uid-launched");
    type Case = (
        &'static str,
        fn(&CleanupFixture, &str),
        Option<&'static str>,
    );
    let cases: [Case; 3] = [
        ("no fc.pid", |_, _| {}, None),
        (
            "a live fc.pid",
            |fixture, id| fixture.mark_running(id),
            Some("has a running runtime"),
        ),
        (
            "an unreadable fc.pid",
            |fixture, id| make_liveness_unreadable(fixture, id),
            Some("liveness can't be read"),
        ),
    ];
    for (shape, prepare, refusal) in cases {
        let fixture = CleanupFixture::new(crate::db::test_conn(), 0);
        let id = SandboxId::new().to_string();
        prepare(&fixture, &id);
        let result = ExecutionRpc::Stop
            .call(&fixture.service, root_peer(), &id, Some(named.wire()))
            .await;
        match refusal {
            None => assert_eq!(result.unwrap(), Vec::<String>::new(), "{shape}"),
            Some(message) => {
                let error = result.expect_err(shape);
                assert_eq!(error.code(), tonic::Code::Unavailable, "{shape}: {error}");
                assert!(error.message().contains(message), "{shape}: {error}");
                assert!(
                    pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
                    "{shape}: {error}"
                );
            }
        }
        assert_eq!(fixture.state(&id), None, "{shape}");
        assert!(fixture.active_cleanup_job(&id).is_none(), "{shape}");
        assert!(fixture.dirty_ids().is_empty(), "{shape}");
        assert!(!fixture.service.cleanup_executor_started(), "{shape}");

        let plain = CleanupRpc::Stop
            .call(&fixture.service, Some(root_peer()), &id, None, false)
            .await;
        assert_eq!(
            plain.unwrap(),
            Vec::<String>::new(),
            "plain Stop of {shape}"
        );
        assert_eq!(fixture.state(&id), None, "plain Stop of {shape}");
        fixture.shutdown().await;
    }
}

/// A call repeated while the first one's cleanup attempt runs waits for the
/// attempt, then compares with what it left. A finished Stop keeps the
/// route's pod_uid and execution_generation but not its
/// activation_attempt_id, so a request that names the attempt is refused; a
/// finished Delete leaves no row. Each refusal carries the not-admitted
/// trailer.
#[tokio::test]
async fn execution_cleanup_repeated_during_an_attempt_waits_for_it() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(3, "pod-uid-launched");
    let other = NamedExecution::new(4, "pod-uid-other");
    let mut without_attempt = named.wire();
    without_attempt.activation_attempt_id = None;
    let cases = [
        (
            ExecutionRpc::Stop,
            ExecutionRpc::Stop,
            named.wire(),
            Err("route's activation_attempt_id"),
        ),
        (
            ExecutionRpc::Stop,
            ExecutionRpc::Delete,
            named.wire(),
            Err("route's activation_attempt_id"),
        ),
        (
            ExecutionRpc::Stop,
            ExecutionRpc::Stop,
            other.wire(),
            Err("route's pod_uid"),
        ),
        (
            ExecutionRpc::Stop,
            ExecutionRpc::Delete,
            without_attempt,
            Ok(ExecutionRpc::Delete),
        ),
        (
            ExecutionRpc::Delete,
            ExecutionRpc::Delete,
            named.wire(),
            Err("has no row"),
        ),
        (
            ExecutionRpc::Delete,
            ExecutionRpc::Stop,
            named.wire(),
            Err("has no row"),
        ),
    ];
    for (first, second, again, expected) in cases {
        let context = format!("{first:?} then {second:?} naming {again:?}");
        let (fixture, id) = started_execution_fixture();
        named.write_columns(&fixture.service.db_conn().unwrap(), &id);
        let admitted = first
            .call(&fixture.service, root_peer(), &id, Some(named.wire()))
            .await;
        assert_eq!(admitted.unwrap(), vec![id.clone()], "{context}");
        let job = fixture.active_cleanup_job(&id).expect("admitted cleanup");
        // The attempt holds the cleanup fence until node cleanup returns.
        let fence = fixture.service.cleanup_lock(&id);
        within_cleanup_wait(&context, async {
            while fence.try_lock().is_ok() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;

        let result = {
            let call = second.call(&fixture.service, root_peer(), &id, Some(again));
            tokio::pin!(call);
            until_waiting_on_fence(&fixture, &id, call.as_mut(), &context).await;
            fixture.dispatch_permits.add_permits(1);
            within_cleanup_wait(&context, fixture.service.wait_cleanup_job(job))
                .await
                .unwrap();
            call.await
        };

        match expected {
            Ok(rpc) => {
                assert_eq!(result.unwrap(), vec![id.clone()], "{context}");
                assert_eq!(
                    fixture.state(&id),
                    Some(rpc.admitted_state().into()),
                    "{context}"
                );
            }
            Err(message) => {
                let error = result.expect_err(&context);
                assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{context}");
                assert!(error.message().contains(message), "{context}: {error}");
                assert!(
                    pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
                    "{context}: {error}"
                );
                assert_eq!(fixture.state(&id), first.completed_state(), "{context}");
            }
        }
        fixture.shutdown().await;
    }
}

/// A stopped sandbox whose route columns still name `stopped`'s pod UID and
/// execution generation, as a Stop's completion leaves them, taken by a cold
/// Start that names no route identity. The Start's claim opens no activation
/// claim and leaves the columns as they were until it records its runtime.
fn stopped_row_taken_by_an_identity_free_start(
    stopped: &NamedExecution,
) -> (
    CleanupFixture,
    String,
    pplx_space_sandbox_model::SandboxCleanupEpisodeId,
) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    conn.execute(
        "UPDATE sandboxes SET space_api_route_execution_generation = ?1,
                space_api_route_pod_uid = ?2
          WHERE id = ?3",
        (stopped.generation, stopped.pod_uid, &id),
    )
    .unwrap();
    let episode = crate::db::test_fixtures::begin_activation(
        &conn,
        &id,
        SandboxState::Stopped,
        crate::db::ActivationKind::ColdStart,
        None,
        None,
    )
    .unwrap()
    .expect("the Start claims the row");
    assert!(
        crate::db::read::open_activation_execution(&conn, &id)
            .unwrap()
            .is_none()
    );
    let fixture = CleanupFixture::new(conn, 0);
    fixture.mark_running(&id);
    (fixture, id, episode.id)
}

/// Record the runtime the identity-free Start launched, as it does before it
/// releases the cleanup fence: a newer execution generation, no pod UID.
fn record_identity_free_runtime(
    fixture: &CleanupFixture,
    id: &str,
    episode: pplx_space_sandbox_model::SandboxCleanupEpisodeId,
) {
    crate::db::update_runtime_fields_for_activation(
        &fixture.service.db_conn().unwrap(),
        id.parse().unwrap(),
        episode,
        crate::service::tests::service_tests::runtime_fields(
            pplx_space_sandbox_model::ExecutionGeneration::new(4).unwrap(),
            1,
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn execution_cleanup_of_a_stopped_execution_refuses_an_identity_free_start() {
    if !enter_isolated_test_process() {
        return;
    }
    let stopped = NamedExecution::new(3, "pod-uid-stopped");
    // A finished Stop clears the attempt, so the request names the Pod UID
    // and generation.
    let mut named = stopped.wire();
    named.activation_attempt_id = None;
    // The recorded runtime names a newer generation and no pod UID, so the
    // route's pod_uid differs from the request.
    for rpc in ExecutionRpc::ALL {
        for (phase, message) in [
            ("in flight", "route's pod_uid differs"),
            ("started", "route's pod_uid differs"),
            (
                "failed before recording its runtime",
                "records no execution",
            ),
            ("rolled back by its cleanup", "records no execution"),
        ] {
            let context = format!("{rpc:?} while the Start is {phase}");
            let (fixture, id, episode) = stopped_row_taken_by_an_identity_free_start(&stopped);
            let mut state = SandboxStatus::from(SandboxState::Starting);
            let mut job = None;
            let result = match phase {
                "in flight" => {
                    let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
                    let call = rpc.call(&fixture.service, root_peer(), &id, Some(named.clone()));
                    tokio::pin!(call);
                    until_waiting_on_fence(&fixture, &id, call.as_mut(), &context).await;
                    record_identity_free_runtime(&fixture, &id, episode);
                    drop(fence);
                    call.await
                }
                "started" => {
                    record_identity_free_runtime(&fixture, &id, episode);
                    rpc.call(&fixture.service, root_peer(), &id, Some(named.clone()))
                        .await
                }
                "rolled back by its cleanup" => {
                    // The failed Start's cleanup takes the same episode over
                    // and requests it; the row waits for the cleanup to run.
                    let requested = crate::db::request_cleanup_episode(
                        &fixture.service.db_conn().unwrap(),
                        &id,
                        episode,
                        pplx_space_sandbox_model::SandboxQuarantineReasonCode::ColdActivationInterrupted,
                        "cold activation did not complete",
                    )
                    .unwrap();
                    assert!(
                        matches!(
                            requested,
                            crate::db::CleanupEpisodeRequestOutcome::Requested
                        ),
                        "{context}"
                    );
                    state = fixture.state(&id).expect("the row stays");
                    job = fixture.active_cleanup_job(&id);
                    assert_ne!(state, SandboxState::Starting.into(), "{context}");
                    rpc.call(&fixture.service, root_peer(), &id, Some(named.clone()))
                        .await
                }
                _ => {
                    rpc.call(&fixture.service, root_peer(), &id, Some(named.clone()))
                        .await
                }
            };
            let error = result.expect_err(&context);
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{context}: {error}"
            );
            assert!(error.message().contains(message), "{context}: {error}");
            assert!(
                pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
                "{context}: {error}"
            );
            assert_eq!(fixture.state(&id), Some(state), "{context}");
            assert_eq!(
                crate::db::cleanup_episode(&fixture.service.db_conn().unwrap(), &id)
                    .unwrap()
                    .map(|episode| episode.id),
                Some(episode),
                "{context}"
            );
            assert_eq!(fixture.active_cleanup_job(&id), job, "{context}");
            fixture.shutdown().await;
        }
    }
}

/// What a call answered, with the sandbox ID left out, so answers for two
/// fixtures can be compared.
fn answer_without_id(
    id: &str,
    result: Result<Vec<String>, Status>,
) -> Result<Vec<String>, (tonic::Code, String)> {
    match result {
        Ok(ids) => Ok(ids.into_iter().map(|got| got.replace(id, "<id>")).collect()),
        Err(status) => Err((status.code(), status.message().replace(id, "<id>"))),
    }
}

/// Answers a matching `StopExecution` or `DeleteExecution` and the plain
/// `Stop` or `Delete` on two copies of the row `fixture` builds, and checks
/// they answer alike and leave the row in the same state.
async fn assert_named_execution_answers_as_plain_cleanup(
    named: crate::proto::SpaceApiRouteIdentity,
    fixture: impl Fn() -> (CleanupFixture, String),
    shape: &str,
) {
    for (rpc, plain) in [
        (ExecutionRpc::Stop, CleanupRpc::Stop),
        (ExecutionRpc::Delete, CleanupRpc::Delete),
    ] {
        let context = format!("{rpc:?} of {shape}");
        let (execution_fixture, execution_id) = fixture();
        let execution = answer_without_id(
            &execution_id,
            rpc.call(
                &execution_fixture.service,
                root_peer(),
                &execution_id,
                Some(named.clone()),
            )
            .await,
        );
        let (plain_fixture, plain_id) = fixture();
        let plain_answer = answer_without_id(
            &plain_id,
            plain
                .call(
                    &plain_fixture.service,
                    Some(root_peer()),
                    &plain_id,
                    None,
                    false,
                )
                .await,
        );
        assert!(
            !matches!(&execution, Err((_, message)) if message.contains("expected_execution")),
            "{context}: {execution:?}"
        );
        assert_eq!(execution, plain_answer, "{context}");
        assert_eq!(
            execution_fixture.state(&execution_id),
            plain_fixture.state(&plain_id),
            "{context}"
        );
        execution_fixture.shutdown().await;
        plain_fixture.shutdown().await;
    }
}

/// A quarantined sandbox that automatic recovery handed to cleanup: the row
/// records the recovered execution generation, and the kept pod UID, without
/// a provenance, and its episode entered from `quarantined`.
fn quarantine_recovery_row(recovered: &NamedExecution) -> (CleanupFixture, String) {
    let (fixture, id) = quarantine_recovery_row_with_no_runtime(recovered);
    fixture.mark_running(&id);
    (fixture, id)
}

/// [`quarantine_recovery_row`] before the recovered runtime is seen.
fn quarantine_recovery_row_with_no_runtime(recovered: &NamedExecution) -> (CleanupFixture, String) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    conn.execute(
        "UPDATE sandboxes
            SET state = 'stopping',
                cleanup_state = 'required',
                cleanup_completion = 'mark_suspended',
                cleanup_keep_filesystem = TRUE,
                space_api_route_execution_generation = ?1,
                space_api_route_pod_uid = ?2,
                failure_reason = 'automatic recovery adopted validated suspend evidence'
          WHERE id = ?3",
        (recovered.generation, recovered.pod_uid, &id),
    )
    .unwrap();
    conn.execute(
        "INSERT INTO sandbox_cleanup_episodes (
             sandbox_id, cleanup_id, completion, keep_filesystem, phase,
             entered_from_state, activation_state, requested_at,
             quarantine_reason_code, failure_message, created_at,
             recovery_local_artifact_id, recovery_execution_generation
         ) VALUES (
             ?1, ?2, 'mark_suspended', TRUE, 'requested', 'quarantined',
             'restoring', 1, 'runtime_probe_inconsistent',
             'automatic recovery adopted validated suspend evidence', 1, ?3, ?4
         )",
        (
            &id,
            pplx_space_sandbox_model::SandboxCleanupEpisodeId::new().to_string(),
            pplx_space_snapshot_model::LocalArtifactId::new().to_string(),
            recovered.generation,
        ),
    )
    .unwrap();
    assert!(
        crate::db::read::row_execution(&conn, &id)
            .unwrap()
            .expect("the row is there")
            .route
            .is_some()
    );
    (CleanupFixture::new(conn, 0), id)
}

/// The columns quarantine recovery records name the execution it recovered,
/// so a request naming that execution is compared with them and gets the
/// answer `Stop` or `Delete` gives the row.
#[tokio::test]
async fn execution_cleanup_compares_the_execution_quarantine_recovery_records() {
    if !enter_isolated_test_process() {
        return;
    }
    let recovered = NamedExecution::new(3, "pod-uid-recovered");
    let mut named = recovered.wire();
    named.activation_attempt_id = None;
    assert_named_execution_answers_as_plain_cleanup(
        named,
        || quarantine_recovery_row(&recovered),
        "a row quarantine recovery handed to cleanup",
    )
    .await;
}

/// A runtime recorded without a provenance, as by a release from before
/// provenance was recorded, while the activation that launched it still
/// holds the row.
fn runtime_recorded_without_provenance(
    stopped: &NamedExecution,
    running: &NamedExecution,
) -> (CleanupFixture, String) {
    let (fixture, id, _episode) = stopped_row_taken_by_an_identity_free_start(stopped);
    fixture
        .service
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes
                SET pid = 4242,
                    space_api_route_execution_generation = ?1,
                    space_api_route_pod_uid = ?2,
                    space_api_route_identity_provenance = NULL
              WHERE id = ?3",
            (running.generation, running.pod_uid, &id),
        )
        .unwrap();
    assert!(
        crate::db::read::row_execution(&fixture.service.db_conn().unwrap(), &id)
            .unwrap()
            .expect("the row is there")
            .route
            .is_some()
    );
    (fixture, id)
}

#[tokio::test]
async fn execution_cleanup_compares_a_runtime_recorded_without_provenance() {
    if !enter_isolated_test_process() {
        return;
    }
    let stopped = NamedExecution::new(3, "pod-uid-stopped");
    let running = NamedExecution::new(4, "pod-uid-running");
    let mut named = running.wire();
    named.activation_attempt_id = None;
    assert_named_execution_answers_as_plain_cleanup(
        named,
        || runtime_recorded_without_provenance(&stopped, &running),
        "a runtime recorded without provenance",
    )
    .await;
}

/// A row an activation has claimed and not yet launched has no running
/// runtime, and the activation's episode holds the row, so `StopExecution`
/// compares with the claim as `DeleteExecution` does; neither admits
/// anything.
#[tokio::test]
async fn execution_cleanup_of_a_claimed_row_with_no_runtime() {
    if !enter_isolated_test_process() {
        return;
    }
    let starting = NamedExecution::new(4, "pod-uid-starting");
    let other = NamedExecution::new(5, "pod-uid-other");
    for rpc in ExecutionRpc::ALL {
        let context = format!("{rpc:?}");
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        let episode = crate::db::test_fixtures::begin_activation(
            &conn,
            &id,
            SandboxState::Stopped,
            crate::db::ActivationKind::ColdStart,
            None,
            None,
        )
        .unwrap()
        .expect("the Start claims the row");
        starting.write_claim(&conn, &id);
        let fixture = CleanupFixture::new(conn, 0);
        let result = rpc
            .call(&fixture.service, root_peer(), &id, Some(other.wire()))
            .await;
        // StopExecution finds no runtime, but the claim holds the row, so it
        // compares as DeleteExecution does.
        let error = result.expect_err(&context);
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{context}");
        assert!(
            error.message().contains("open activation's pod_uid"),
            "{context}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
            "{context}: {error}"
        );
        assert_eq!(
            fixture.state(&id),
            Some(SandboxState::Starting.into()),
            "{context}"
        );
        assert_eq!(
            crate::db::cleanup_episode(&fixture.service.db_conn().unwrap(), &id)
                .unwrap()
                .map(|episode| episode.id),
            Some(episode.id),
            "{context}"
        );
        assert!(fixture.active_cleanup_job(&id).is_none(), "{context}");
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn execution_cleanup_compares_a_claim_without_a_pod_uid() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(2, "pod-uid-named");
    for rpc in ExecutionRpc::ALL {
        let context = format!("{rpc:?}");
        // The row records no route; its open claim, on another substrate,
        // names no pod UID.
        let (fixture, id) = started_execution_fixture();
        fixture
            .service
            .db_conn()
            .unwrap()
            .execute(
                "INSERT INTO sandbox_open_route_activations (
                     sandbox_id, route_generation, node_id, execution_generation,
                     pod_uid, substrate_kind, activation_attempt_id, identity_provenance
                 ) VALUES (?1, 2, ?2, 2, NULL, 'space', ?3, 'unfenced')",
                (
                    &id,
                    pplx_space_accounts::NodeId::new().to_string(),
                    named.attempt.to_string(),
                ),
            )
            .unwrap();
        let result = rpc
            .call(&fixture.service, root_peer(), &id, Some(named.wire()))
            .await;
        assert_not_admitted(
            &fixture,
            result,
            &id,
            SandboxState::Started,
            tonic::Code::FailedPrecondition,
            "open activation's pod_uid",
            &context,
        );
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn execution_cleanup_that_fails_after_its_commit_is_not_marked() {
    if !enter_isolated_test_process() {
        return;
    }
    let named = NamedExecution::new(2, "pod-uid-named");
    for rpc in ExecutionRpc::ALL {
        let context = format!("{rpc:?}");
        let (fixture, id) = started_execution_fixture();
        named.write_columns(&fixture.service.db_conn().unwrap(), &id);
        fixture
            .service
            .cleanup_executor
            .panic_after_admission
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let status = rpc
            .call(&fixture.service, root_peer(), &id, Some(named.wire()))
            .await
            .expect_err(&context);
        assert_eq!(
            status.code(),
            tonic::Code::Internal,
            "{context}: {status:?}"
        );
        assert!(
            !pplx_space_sbx_mgr_client::is_stop_not_admitted(&status),
            "{context}: {status:?}"
        );
        assert!(fixture.active_cleanup_job(&id).is_some(), "{context}");
        assert_eq!(
            fixture.state(&id),
            Some(rpc.admitted_state().into()),
            "{context}"
        );
        fixture.shutdown().await;
    }
}

/// A stopped row a cold Start for `starting` has claimed and not launched:
/// an armed activation episode, an open claim naming `starting`, and no
/// runtime.
fn row_a_start_has_claimed(
    starting: &NamedExecution,
    dispatch_permits: usize,
) -> (CleanupFixture, String, crate::db::CleanupEpisode) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let episode = crate::db::test_fixtures::begin_activation(
        &conn,
        &id,
        SandboxState::Stopped,
        crate::db::ActivationKind::ColdStart,
        Some(pplx_space_sandbox_model::ExecutionGeneration::new(starting.generation).unwrap()),
        Some(starting.attempt),
    )
    .unwrap()
    .expect("the Start claims the row");
    starting.write_claim(&conn, &id);
    (CleanupFixture::new(conn, dispatch_permits), id, episode)
}

/// The runtime `starting`'s Start launched, recorded as it does before it
/// releases the cleanup fence, and seen by the liveness probe.
fn record_started_runtime(
    fixture: &CleanupFixture,
    id: &str,
    episode: pplx_space_sandbox_model::SandboxCleanupEpisodeId,
    starting: &NamedExecution,
) {
    let mut fields = crate::service::tests::service_tests::runtime_fields(
        pplx_space_sandbox_model::ExecutionGeneration::new(starting.generation).unwrap(),
        1,
    );
    fields.space_api_route_identity.pod_uid =
        Some(pplx_space_k8s_ids::PodUid::parse(starting.pod_uid).unwrap());
    fields.space_api_route_identity.activation_attempt_id = Some(starting.attempt);
    fields.space_api_route_identity.substrate_kind =
        Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
    crate::db::update_runtime_fields_for_activation(
        &fixture.service.db_conn().unwrap(),
        id.parse().unwrap(),
        episode,
        fields,
    )
    .unwrap();
    fixture.mark_running(id);
}

/// Drives `call` until its lifecycle admission has reached `id`'s cleanup
/// fence, counted by the executor's `admissions_at_fence` only there. `Stop`,
/// `StopExecution` and `DeleteExecution` reach it only after selection, so
/// the call has selected its target and is waiting on the fence; a recovery
/// scan that briefly takes a reference to the same lock doesn't count. Call
/// it before `call` is first polled, while the holder keeps the fence. Fails
/// if the call answers first or the fence is free; the timeout only bounds a
/// call that never gets there.
async fn until_waiting_on_fence<T: std::fmt::Debug>(
    fixture: &CleanupFixture,
    id: &str,
    call: std::pin::Pin<&mut impl std::future::Future<Output = T>>,
    context: &str,
) {
    let mut call = call;
    let lock = fixture.service.cleanup_lock(id);
    let at_fence = || {
        fixture
            .service
            .cleanup_executor
            .admissions_at_fence
            .load(std::sync::atomic::Ordering::Acquire)
    };
    let before = at_fence();
    let waiting = async {
        while at_fence() <= before {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(lock.try_lock().is_err(), "{context}: the fence isn't held");
    };
    tokio::select! {
        biased;
        result = &mut call => panic!("{context}: answered under a held fence: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(10), waiting) => {
            assert!(reached.is_ok(), "{context}: the call never reached the fence");
        }
    }
}

/// `StopExecution` naming the execution a Start is launching waits on the
/// cleanup fence the Start holds, then finds the runtime it recorded and
/// stops it.
#[tokio::test]
async fn stop_execution_waits_for_the_start_it_names() {
    if !enter_isolated_test_process() {
        return;
    }
    let starting = NamedExecution::new(4, "pod-uid-starting");
    for blocking in [false, true] {
        let context = format!("blocking {blocking}");
        let (fixture, id, episode) = row_a_start_has_claimed(&starting, usize::from(blocking));
        let result = {
            let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
            let call = ExecutionRpc::Stop.call_blocking(
                &fixture.service,
                root_peer(),
                &id,
                Some(starting.wire()),
                blocking,
            );
            tokio::pin!(call);
            until_waiting_on_fence(&fixture, &id, call.as_mut(), &context).await;
            record_started_runtime(&fixture, &id, episode.id, &starting);
            drop(fence);
            call.await
        };
        assert_eq!(result.unwrap(), vec![id.clone()], "{context}");
        let state = fixture.state(&id);
        if blocking {
            assert_eq!(state, Some(SandboxState::Stopped.into()), "{context}");
        } else {
            assert_eq!(state, Some(SandboxState::Stopping.into()), "{context}");
        }
        fixture.shutdown().await;
    }
}

/// After a Start fails, its rollback holds the row until it completes:
/// `StopExecution` naming the Start's execution answers `Unavailable`,
/// admits nothing and doesn't start the cleanup executor, then answers OK
/// with no IDs once the rollback is done.
#[tokio::test]
async fn stop_execution_after_a_failed_start() {
    if !enter_isolated_test_process() {
        return;
    }
    let starting = NamedExecution::new(4, "pod-uid-starting");
    let (fixture, id, episode) = row_a_start_has_claimed(&starting, 0);
    // Request the rollback and persist its job as `schedule_activation_cleanup`
    // does, without starting the cleanup executor: its worker would take the
    // cleanup fence and hold it while it waits for a dispatch permit, and the
    // call below would wait on that fence. The refused call doesn't start it;
    // the test does, once the refusal has been checked.
    assert_eq!(
        crate::db::request_cleanup_episode(
            &fixture.service.db_conn().unwrap(),
            &id,
            episode.id,
            pplx_space_sandbox_model::SandboxQuarantineReasonCode::ColdActivationInterrupted,
            "cold activation did not complete",
        )
        .unwrap(),
        crate::db::CleanupEpisodeRequestOutcome::Requested
    );
    fixture
        .service
        .persist_cleanup_request(
            crate::service::cleanup::AsyncCleanupRequest {
                sandbox_id: id.parse().unwrap(),
                uuid8: SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap()),
                keep_filesystem: !episode.completion.deletes_row(),
                context: "cleanup after interrupted cold activation",
                completion: episode.completion,
                immediate_kill: SandboxManagerService::cleanup_immediate_kill(episode.completion),
                guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                persist_intent: false,
                cleanup_id: Some(episode.id),
            },
            None,
        )
        .unwrap()
        .expect("the rollback's job is persisted");
    let job = fixture.active_cleanup_job(&id).expect("the rollback's job");
    let state = fixture.state(&id).expect("the row stays");
    let result = ExecutionRpc::Stop
        .call(&fixture.service, root_peer(), &id, Some(starting.wire()))
        .await;
    let error = result.expect_err("refused while the rollback holds the row");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(error.message().contains("holds its row"), "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
        "{error}"
    );
    assert_eq!(fixture.state(&id), Some(state));
    assert_eq!(fixture.active_cleanup_job(&id), Some(job));
    assert!(!fixture.service.cleanup_executor_started());

    fixture.service.ensure_cleanup_executor();
    fixture.dispatch_permits.add_permits(1);
    within_cleanup_wait("rollback", fixture.service.wait_cleanup_job(job))
        .await
        .unwrap();
    let rolled_back = fixture.state(&id);
    let db = fixture.service.db_conn().unwrap();
    assert!(crate::db::cleanup_episode(&db, &id).unwrap().is_none());
    // The rollback keeps the claim so the same attempt can be retried.
    assert!(
        crate::db::read::open_activation_execution(&db, &id)
            .unwrap()
            .is_some()
    );
    drop(db);
    let result = ExecutionRpc::Stop
        .call(&fixture.service, root_peer(), &id, Some(starting.wire()))
        .await;
    assert_eq!(result.unwrap(), Vec::<String>::new());
    assert_eq!(fixture.state(&id), rolled_back);
    assert!(fixture.active_cleanup_job(&id).is_none());
    fixture.shutdown().await;
}

/// Points the sandbox's `fc.pid` at a directory holding a `stat`
/// directory, so reading the process's state fails.
fn make_liveness_unreadable(fixture: &CleanupFixture, id: &str) {
    let sandbox_dir = fixture.run_dir.path().join(id);
    std::fs::create_dir(&sandbox_dir).unwrap();
    let process = fixture.run_dir.path().join("unreadable-process");
    std::fs::create_dir_all(process.join("stat")).unwrap();
    std::os::unix::fs::symlink(&process, sandbox_dir.join("fc.pid")).unwrap();
}

/// The sandbox's active cleanup job as persisted, if it has one, to
/// compare before and after a call.
fn persisted_cleanup_job(fixture: &CleanupFixture, id: &str) -> String {
    let job = fixture.active_cleanup_job(id).map(|job| {
        pplx_space_common_jobs::db::get_job(fixture.service.db_conn().unwrap().raw(), &job).unwrap()
    });
    format!("{job:?}")
}

/// A row in `state` with no runtime and nothing else.
fn row_with_no_runtime(state: SandboxState) -> (CleanupFixture, String) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, state);
    (CleanupFixture::new(conn, 0), id)
}

/// `StopExecution` of a row with no running runtime. With no cleanup
/// episode holding the row it answers OK with no IDs, whatever claim the
/// row keeps and whatever cleanup job waits on it; with an activation, its
/// rollback or a recovery holding the row it compares and answers
/// `Unavailable` or `FailedPrecondition`; with liveness it can't read,
/// `Unavailable`. Either way it admits nothing, leaves any cleanup job as it
/// was, doesn't start the cleanup executor and emits no `StopRequested`.
/// Plain `Stop` answers every row as before: OK with no IDs.
#[tokio::test]
async fn stop_execution_of_a_row_with_no_running_runtime() {
    if !enter_isolated_test_process() {
        return;
    }
    type Build<'a> = Box<dyn Fn() -> (CleanupFixture, String) + 'a>;
    fn claimed(state: SandboxState, claim_of: &NamedExecution) -> Build<'_> {
        Box::new(move || {
            let (fixture, id) = row_with_no_runtime(state);
            claim_of.write_claim(&fixture.service.db_conn().unwrap(), &id);
            (fixture, id)
        })
    }
    /// A stopping row whose cleanup job failed and waits `delay_secs` to
    /// retry.
    fn stopping_with_retry_job(delay_secs: u64) -> Build<'static> {
        Box::new(move || {
            let (fixture, id) = row_with_no_runtime(SandboxState::Stopped);
            let db = fixture.service.db_conn().unwrap();
            db.execute(
                "UPDATE sandboxes
                        SET state = 'stopping',
                            cleanup_state = 'required',
                            cleanup_completion = 'mark_stopped',
                            cleanup_keep_filesystem = TRUE
                      WHERE id = ?1",
                [&id],
            )
            .unwrap();
            drop(db);
            let job = fixture
                .service
                .persist_cleanup_request(
                    crate::service::cleanup::AsyncCleanupRequest {
                        sandbox_id: id.parse().unwrap(),
                        uuid8: SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap()),
                        keep_filesystem: true,
                        context: "cleanup after stop",
                        completion: CleanupCompletion::MarkStopped,
                        immediate_kill: false,
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        persist_intent: false,
                        cleanup_id: None,
                    },
                    None,
                )
                .unwrap()
                .expect("the stop's job is persisted");
            pplx_space_common_jobs::db::retry_job(
                fixture.service.db_conn().unwrap().raw(),
                &job,
                "runtime cleanup failed",
                delay_secs,
            )
            .unwrap();
            (fixture, id)
        })
    }
    let named = &NamedExecution::new(4, "pod-uid-named");
    let other = &NamedExecution::new(5, "pod-uid-other");
    type Answer = Option<(tonic::Code, &'static str)>;
    let cases: Vec<(&str, Build<'_>, crate::proto::SpaceApiRouteIdentity, Answer)> = vec![
        (
            "stopped",
            Box::new(|| row_with_no_runtime(SandboxState::Stopped)),
            named.wire(),
            None,
        ),
        (
            "suspended",
            Box::new(|| row_with_no_runtime(SandboxState::Suspended)),
            named.wire(),
            None,
        ),
        (
            "failed",
            Box::new(|| row_with_no_runtime(SandboxState::Failed)),
            named.wire(),
            None,
        ),
        (
            "quarantined, nothing holding it",
            Box::new(|| row_with_no_runtime(SandboxState::Quarantined)),
            named.wire(),
            None,
        ),
        (
            "quarantined, holding a prepared pool clone's disposal",
            Box::new(|| {
                let (fixture, id) = row_with_no_runtime(SandboxState::Quarantined);
                fixture
                    .service
                    .db_conn()
                    .unwrap()
                    .execute(
                        "INSERT INTO sandbox_cleanup_episodes (
                             sandbox_id, cleanup_id, completion, keep_filesystem, phase,
                             activation_state, requested_at, created_at
                         ) VALUES (?1, ?2, 'delete_pool_clone', FALSE, 'requested',
                                   'creating', 1, 1)",
                        (
                            &id,
                            pplx_space_sandbox_model::SandboxCleanupEpisodeId::new().to_string(),
                        ),
                    )
                    .unwrap();
                (fixture, id)
            }),
            named.wire(),
            None,
        ),
        (
            "stopping, its own cleanup in progress",
            Box::new(|| {
                let (fixture, id) = row_with_no_runtime(SandboxState::Stopped);
                fixture
                    .service
                    .db_conn()
                    .unwrap()
                    .execute(
                        "UPDATE sandboxes
                            SET state = 'stopping',
                                cleanup_state = 'required',
                                cleanup_completion = 'mark_stopped',
                                cleanup_keep_filesystem = TRUE
                          WHERE id = ?1",
                        [&id],
                    )
                    .unwrap();
                (fixture, id)
            }),
            named.wire(),
            None,
        ),
        (
            "stopping, its cleanup job waiting 600 s to retry",
            stopping_with_retry_job(600),
            named.wire(),
            None,
        ),
        (
            "stopping, its cleanup job due to retry now",
            stopping_with_retry_job(0),
            named.wire(),
            None,
        ),
        (
            "created, its Create's claim kept",
            claimed(SandboxState::Created, named),
            named.wire(),
            None,
        ),
        (
            "stopped, a claim of another execution kept",
            claimed(SandboxState::Stopped, other),
            named.wire(),
            None,
        ),
        (
            "held by an activation that records no execution",
            Box::new(|| {
                let (fixture, id) = row_with_no_runtime(SandboxState::Stopped);
                crate::db::test_fixtures::begin_activation(
                    &fixture.service.db_conn().unwrap(),
                    &id,
                    SandboxState::Stopped,
                    crate::db::ActivationKind::ColdStart,
                    None,
                    None,
                )
                .unwrap()
                .expect("the Start claims the row");
                (fixture, id)
            }),
            named.wire(),
            Some((tonic::Code::Unavailable, "holds its row")),
        ),
        (
            "claimed by a Start",
            Box::new(|| {
                let (fixture, id, _) = row_a_start_has_claimed(named, 0);
                (fixture, id)
            }),
            named.wire(),
            Some((tonic::Code::Unavailable, "holds its row")),
        ),
        (
            "claimed by a Start of another execution",
            Box::new(|| {
                let (fixture, id, _) = row_a_start_has_claimed(other, 0);
                (fixture, id)
            }),
            named.wire(),
            Some((tonic::Code::FailedPrecondition, "open activation's pod_uid")),
        ),
        (
            "held by a quarantine recovery",
            Box::new(|| quarantine_recovery_row_with_no_runtime(named)),
            {
                let mut wire = named.wire();
                wire.activation_attempt_id = None;
                wire
            },
            Some((tonic::Code::Unavailable, "holds its row")),
        ),
        (
            "started, liveness unreadable",
            Box::new(|| {
                let (fixture, id) = row_with_no_runtime(SandboxState::Started);
                named.write_columns(&fixture.service.db_conn().unwrap(), &id);
                make_liveness_unreadable(&fixture, &id);
                (fixture, id)
            }),
            named.wire(),
            Some((tonic::Code::Unavailable, "liveness can't be read")),
        ),
    ];
    for (shape, build, wire, expected) in cases {
        let (fixture, id) = build();
        let state = fixture.state(&id).expect("the row is there");
        let episode = crate::db::cleanup_episode(&fixture.service.db_conn().unwrap(), &id)
            .unwrap()
            .map(|episode| episode.id);
        let job = persisted_cleanup_job(&fixture, &id);
        let events = crate::service::tests::service_tests::SandboxEventCapture::default();
        let result = {
            use tracing_subscriber::layer::SubscriberExt;
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(events.clone()),
            );
            ExecutionRpc::Stop
                .call(&fixture.service, root_peer(), &id, Some(wire))
                .await
        };
        match expected {
            None => assert_eq!(result.unwrap(), Vec::<String>::new(), "{shape}"),
            Some((code, message)) => {
                let error = result.expect_err(shape);
                assert_eq!(error.code(), code, "{shape}: {error}");
                assert!(error.message().contains(message), "{shape}: {error}");
                assert!(
                    pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
                    "{shape}: {error}"
                );
            }
        }
        assert_eq!(fixture.state(&id), Some(state), "{shape}");
        assert_eq!(
            crate::db::cleanup_episode(&fixture.service.db_conn().unwrap(), &id)
                .unwrap()
                .map(|episode| episode.id),
            episode,
            "{shape}"
        );
        assert_eq!(persisted_cleanup_job(&fixture, &id), job, "{shape}");
        assert!(fixture.dirty_ids().is_empty(), "{shape}");
        assert!(!fixture.service.cleanup_executor_started(), "{shape}");
        let types = events.types.lock().unwrap().clone();
        assert!(
            !types.iter().any(|event| event == "stop_requested"),
            "{shape}: {types:?}"
        );
        fixture.shutdown().await;

        let (plain_fixture, plain_id) = build();
        let plain = CleanupRpc::Stop
            .call(
                &plain_fixture.service,
                Some(root_peer()),
                &plain_id,
                None,
                false,
            )
            .await;
        assert_eq!(
            plain.unwrap(),
            Vec::<String>::new(),
            "plain Stop of {shape}"
        );
        assert_eq!(
            plain_fixture.state(&plain_id),
            Some(state),
            "plain Stop of {shape}"
        );
        plain_fixture.shutdown().await;
    }
}

/// A started row with a live runtime, recording `running`'s execution.
fn running_execution_fixture(running: &NamedExecution) -> (CleanupFixture, String) {
    let (fixture, id) = started_execution_fixture();
    running.write_columns(&fixture.service.db_conn().unwrap(), &id);
    (fixture, id)
}

/// Completes a Suspend of the row's runtime as its cleanup does: the row
/// is suspended and pins its checkpoint, the pid and the route's provenance
/// are cleared, the pod UID and execution generation are kept, and the
/// runtime is gone.
fn complete_suspend(
    fixture: &CleanupFixture,
    id: &str,
) -> pplx_space_snapshot_model::LocalArtifactId {
    let artifact = pplx_space_snapshot_model::LocalArtifactId::new();
    fixture
        .service
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes
                SET state = 'suspended',
                    pid = NULL,
                    space_api_route_identity_provenance = NULL,
                    current_local_artifact_id = ?1,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = ?2",
            (artifact.to_string(), id),
        )
        .unwrap();
    std::fs::remove_file(fixture.run_dir.path().join(id).join("fc.pid")).unwrap();
    artifact
}

fn current_local_artifact(fixture: &CleanupFixture, id: &str) -> Option<String> {
    fixture
        .service
        .db_conn()
        .unwrap()
        .query_row(
            "SELECT current_local_artifact_id FROM sandboxes WHERE id = ?1",
            [id],
            |row| row.get(0),
        )
        .unwrap()
}

/// `StopExecution` selected while the runtime is live, then kept waiting on
/// the cleanup fence by a Suspend that completes, decides under the fence:
/// the runtime is gone and nothing holds the row, so it answers OK with no
/// IDs and leaves the row suspended with its checkpoint. That holds with
/// and without the attempt in the request, blocking or not.
#[tokio::test]
async fn stop_execution_waiting_on_a_suspend_that_completes() {
    if !enter_isolated_test_process() {
        return;
    }
    let running = NamedExecution::new(3, "pod-uid-running");
    for with_attempt in [true, false] {
        for blocking in [false, true] {
            let context = format!("attempt {with_attempt}, blocking {blocking}");
            let mut wire = running.wire();
            if !with_attempt {
                wire.activation_attempt_id = None;
            }
            let (fixture, id) = running_execution_fixture(&running);
            let (result, artifact) = {
                let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
                let call = ExecutionRpc::Stop.call_blocking(
                    &fixture.service,
                    root_peer(),
                    &id,
                    Some(wire),
                    blocking,
                );
                tokio::pin!(call);
                until_waiting_on_fence(&fixture, &id, call.as_mut(), &context).await;
                let artifact = complete_suspend(&fixture, &id);
                drop(fence);
                (call.await, artifact)
            };
            assert_eq!(result.unwrap(), Vec::<String>::new(), "{context}");
            assert_eq!(
                fixture.state(&id),
                Some(SandboxState::Suspended.into()),
                "{context}"
            );
            assert_eq!(
                current_local_artifact(&fixture, &id),
                Some(artifact.to_string()),
                "{context}"
            );
            assert!(fixture.active_cleanup_job(&id).is_none(), "{context}");
            assert!(fixture.dirty_ids().is_empty(), "{context}");
            fixture.shutdown().await;
        }
    }

    // Plain `Stop` is unchanged: it was selected with the runtime live and
    // is admitted once the fence is released.
    let (fixture, id) = running_execution_fixture(&running);
    let result = {
        let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
        let call = CleanupRpc::Stop.call(&fixture.service, Some(root_peer()), &id, None, false);
        tokio::pin!(call);
        until_waiting_on_fence(&fixture, &id, call.as_mut(), "plain Stop").await;
        complete_suspend(&fixture, &id);
        drop(fence);
        call.await
    };
    assert_eq!(result.unwrap(), vec![id.clone()], "plain Stop");
    assert_eq!(
        fixture.state(&id),
        Some(SandboxState::Stopping.into()),
        "plain Stop"
    );
    fixture.shutdown().await;
}

/// Liveness that becomes unreadable while `StopExecution` waits on the
/// cleanup fence refuses the call with `Unavailable` once it gets the
/// fence, and nothing is admitted.
#[tokio::test]
async fn stop_execution_reads_liveness_under_the_fence() {
    if !enter_isolated_test_process() {
        return;
    }
    let running = NamedExecution::new(3, "pod-uid-running");
    let (fixture, id) = running_execution_fixture(&running);
    let result = {
        let fence = fixture.service.cleanup_lock(&id).lock_owned().await;
        let call =
            ExecutionRpc::Stop.call(&fixture.service, root_peer(), &id, Some(running.wire()));
        tokio::pin!(call);
        until_waiting_on_fence(
            &fixture,
            &id,
            call.as_mut(),
            "liveness unreadable under the fence",
        )
        .await;
        std::fs::remove_dir_all(fixture.run_dir.path().join(&id)).unwrap();
        make_liveness_unreadable(&fixture, &id);
        drop(fence);
        call.await
    };
    assert_not_admitted(
        &fixture,
        result,
        &id,
        SandboxState::Started,
        tonic::Code::Unavailable,
        "liveness can't be read",
        "liveness unreadable under the fence",
    );
    fixture.shutdown().await;
}

/// The comparison reads only the columns it compares: a column outside
/// them that doesn't decode leaves `StopExecution` answering as `Stop`
/// does, and a compared column that doesn't decode refuses the call.
/// `DeleteExecution`, as `Delete`, reads the whole row before it erases it,
/// so that comparison isn't made here.
#[tokio::test]
async fn execution_cleanup_reads_only_the_compared_columns() {
    if !enter_isolated_test_process() {
        return;
    }
    let running = NamedExecution::new(3, "pod-uid-running");
    let with = |column: &'static str, value: &'static str| {
        let (fixture, id) = started_execution_fixture();
        let db = fixture.service.db_conn().unwrap();
        running.write_columns(&db, &id);
        db.execute(
            &format!("UPDATE sandboxes SET {column} = ?1 WHERE id = ?2"),
            (value, &id),
        )
        .unwrap();
        drop(db);
        (fixture, id)
    };
    // The fixture's state reader decodes the whole row; read the column.
    let state = |fixture: &CleanupFixture, id: &str| -> String {
        fixture
            .service
            .db_conn()
            .unwrap()
            .query_row("SELECT state FROM sandboxes WHERE id = ?1", [id], |row| {
                row.get(0)
            })
            .unwrap()
    };

    let (execution_fixture, execution_id) = with("spaced_endpoint_proof_json", "{bad");
    let execution = answer_without_id(
        &execution_id,
        ExecutionRpc::Stop
            .call(
                &execution_fixture.service,
                root_peer(),
                &execution_id,
                Some(running.wire()),
            )
            .await,
    );
    let (plain_fixture, plain_id) = with("spaced_endpoint_proof_json", "{bad");
    let plain = answer_without_id(
        &plain_id,
        CleanupRpc::Stop
            .call(
                &plain_fixture.service,
                Some(root_peer()),
                &plain_id,
                None,
                false,
            )
            .await,
    );
    assert_eq!(execution, Ok(vec!["<id>".to_owned()]));
    assert_eq!(execution, plain);
    assert_eq!(
        state(&execution_fixture, &execution_id),
        state(&plain_fixture, &plain_id)
    );
    execution_fixture.shutdown().await;
    plain_fixture.shutdown().await;

    for rpc in ExecutionRpc::ALL {
        let context = format!("{rpc:?}");
        let (fixture, id) = with("space_api_route_activation_attempt_id", "not-an-attempt");
        let error = rpc
            .call(&fixture.service, root_peer(), &id, Some(running.wire()))
            .await
            .expect_err(&context);
        assert_eq!(error.code(), tonic::Code::Internal, "{context}: {error}");
        assert!(
            pplx_space_sbx_mgr_client::is_stop_not_admitted(&error),
            "{context}: {error}"
        );
        assert_eq!(state(&fixture, &id), "started", "{context}");
        assert!(fixture.active_cleanup_job(&id).is_none(), "{context}");
        fixture.shutdown().await;
    }
}
