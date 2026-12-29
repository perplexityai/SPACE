use super::*;
use crate::service::activation_support::internal_request;
use crate::service::cleanup_support::{
    CleanupCompletion, NodeCleanupOptions, admit_prepared_clone_disposal_attempt,
    service_cleanup_via_node_with_options,
};
use crate::service::recovery::CleanupRecoveryAuthority;

fn armed_clone() -> (SandboxManagerService, SandboxId, SandboxCleanupEpisodeId) {
    armed_clone_with_image(Default::default())
}

fn armed_clone_with_image(
    guest_image: pplx_space_execution_spec::guest_image::GuestImageContract,
) -> (SandboxManagerService, SandboxId, SandboxCleanupEpisodeId) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new();
    let cleanup_id = SandboxCleanupEpisodeId::new();
    crate::db::insert_sandbox_with_cleanup_episode_and_route_evidence(
        &conn,
        crate::db::InsertSandboxParams {
            guest_image,
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Creating.into(),
            template: "seed",
            template_hash: Some("sha256:test"),
            user: &pplx_space_accounts::SandboxOwner::parse("deploy").unwrap(),
            runtime: if guest_image.legacy_transport() {
                RuntimeKind::Firecracker.as_str()
            } else {
                RuntimeKind::CloudHypervisor.as_str()
            },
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
    (SandboxManagerService::for_test(conn), id, cleanup_id)
}

#[tokio::test]
async fn cloning_preserves_guest_contract_and_requires_current_checkpoint() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use crate::template_resolver::fake::FakeTemplateResolver;
    use pplx_space_host_layout::identities::users;
    use pplx_space_node_mgr_client::proto::{
        CaptureVmStateRequest, CaptureVmStateResponse, CloneCapabilitiesRequest,
        CloneCapabilitiesResponse, CloneSandboxRequest, CloneSandboxResponse,
        ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
    };
    use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
    use pplx_space_template_mgr_client::proto::{GetTemplateResponse, TemplateRef};

    let native = serde_json::from_value(serde_json::json!({
        "version": 1, "disk": "opaque_raw_disk", "network": "slot_dhcp_v1",
        "agent": "spaced", "readiness": {"kind": "agent"}
    }))
    .unwrap();
    let agentless = serde_json::from_value(serde_json::json!({
        "version": 1, "disk": "opaque_raw_disk", "network": "slot_dhcp_v1",
        "agent": "absent", "readiness": {"kind": "tcp_service", "port": 3389}
    }))
    .unwrap();
    let definition = pplx_space_execution_catalog::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap()
    .into_iter()
    .find(|entry| entry.name() == "ch-54.0-windows-uefi")
    .unwrap()
    .definition()
    .clone();
    for (image, bound, capture_fails, refused) in [
        (Default::default(), false, false, false),
        (native, true, false, false),
        (native, true, true, false),
        (native, false, false, true),
        (agentless, true, false, true),
    ] {
        let (mut service, donor, episode) = armed_clone_with_image(image);
        let donor = donor.to_string();
        {
            let db = service.db.lock().unwrap();
            assert!(crate::db::complete_pool_clone(&db, &donor, episode).unwrap());
            crate::db::update_user(&db, &donor, &TEMPLATE_MANAGER_SANDBOX_OWNER).unwrap();
            crate::db::set_pool_template(&db, &donor, Some("seed")).unwrap();
            if bound {
                crate::db::upsert_sandbox_execution_metadata(
                    &db,
                    &donor,
                    &definition.execution_requirements().unwrap(),
                )
                .unwrap();
            }
            crate::db::test_fixtures::state_write_fixtures::force_state(
                &db,
                &donor,
                SandboxState::Paused,
            );
        }
        let cache = tempfile::tempdir().unwrap();
        service.create_cache_dir = Some(cache.path().to_owned());
        let template = tempfile::tempdir().unwrap();
        std::fs::write(template.path().join("metadata.json"), serde_json::json!({
            "arch": std::env::consts::ARCH,
            "spaced_version": pplx_space_spaced_protocol::spaced_version(),
            "spaced_compatibility_family": pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
        }).to_string()).unwrap();
        let directory = template.path().to_str().unwrap().to_string();
        service.template_resolver = Arc::new(FakeTemplateResolver::new(move || {
            let mut response = Response::new(GetTemplateResponse {
                template: Some(TemplateRef {
                    name: "seed".into(),
                    content_hash: Some("sha256:test".into()),
                    tag: None,
                    environment: None,
                }),
                template_dir: directory.clone(),
                arch: std::env::consts::ARCH.into(),
                network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            });
            TemplateLookupScope::LocalExecution.receipt(&mut response);
            Ok(response)
        }));
        let acknowledgement = ResolveExecutionEnvironmentResponse {
            accepted_selection: 0,
            definition: Some((&definition).into()),
            execution: Some((&definition.execution_requirements().unwrap()).into()),
        };
        let seal = Arc::clone(&service.activation_seal);
        let db = service.db.clone();
        let during_copy = Arc::clone(&seal);
        let node = FakeNodeManager::default()
            .unary(
                "ResolveExecutionEnvironment",
                move |_: ResolveExecutionEnvironmentRequest| Ok(acknowledgement.clone()),
            )
            .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
                Ok(CloneCapabilitiesResponse::default())
            })
            .unary("CaptureVmState", move |_: CaptureVmStateRequest| {
                if capture_fails {
                    Err(Status::unavailable("capture failed"))
                } else {
                    if !bound {
                        // A seal during capture must not strand an admitted clone.
                        seal.seal(&db, 8).unwrap();
                    }
                    Ok(CaptureVmStateResponse {})
                }
            })
            .unary(
                "CloneSandboxIntoPreparedRoot",
                move |request: CloneSandboxRequest| {
                    assert_eq!(
                        during_copy.status().producers_in_flight,
                        [request.new_sandbox_id]
                    );
                    Ok(CloneSandboxResponse {})
                },
            )
            .serve();
        service.node_manager = node.connector();
        let clone = || {
            let mut request = Request::new(CloneFromDonorRequest {
                donor_sandbox_id: donor.clone(),
                template: "seed".into(),
                owner: TEMPLATE_MANAGER_SANDBOX_OWNER.to_string(),
                pool_template: Some("seed".into()),
            });
            request.extensions_mut().insert(PeerIdentity::new(
                users::SPACE_TMPLMGR.uid,
                users::SPACE_TMPLMGR.primary_group.gid,
                None,
            ));
            service.clone_from_donor(request)
        };
        if bound && !refused && !capture_fails {
            service.activation_seal.seal(&service.db, 7).unwrap();
            let error = clone().await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert!(
                error
                    .message()
                    .starts_with(crate::activation_seal::ACTIVATIONS_SEALED_MARKER)
            );
            assert!(!cache.path().join(&donor).join("snapshot").exists());
            assert!(!node.calls().iter().any(|method| method == "CaptureVmState"));
            assert_eq!(
                crate::db::list_sandboxes(&service.db.lock().unwrap())
                    .unwrap()
                    .len(),
                1
            );
            service.activation_seal.unseal(&service.db, 7).unwrap();
        }
        let result = clone().await;
        service.activation_seal.assert_quiesced();
        if capture_fails || refused {
            let error = result.unwrap_err();
            assert_eq!(
                error.code(),
                if refused {
                    tonic::Code::FailedPrecondition
                } else {
                    tonic::Code::Unavailable
                }
            );
            if refused {
                assert!(!node.calls().iter().any(|method| method == "CaptureVmState"));
                assert!(!cache.path().join(&donor).join("snapshot").exists());
                if bound {
                    assert!(
                        pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(
                            &error
                        )
                        .is_some()
                    );
                }
            }
            assert_eq!(
                service.lookup_sandbox(&donor).unwrap().state,
                SandboxStatus::from(SandboxState::Paused)
            );
            drop(
                service
                    .auto_lifecycle
                    .wake_lock(&donor)
                    .try_lock()
                    .expect("clone refusal releases the donor wake lock"),
            );
            assert!(matches!(
                service.try_cleanup_fence(&donor),
                CleanupLockTryResult::Acquired(_)
            ));
            assert_eq!(
                crate::db::list_sandboxes(&service.db.lock().unwrap())
                    .unwrap()
                    .len(),
                1
            );
            assert!(
                !node
                    .calls()
                    .iter()
                    .any(|method| method == "CloneSandboxIntoPreparedRoot")
            );
            continue;
        }
        let cloned = result.unwrap().into_inner();
        assert_eq!(
            service
                .lookup_sandbox(&cloned.sandbox_id)
                .unwrap()
                .guest_image,
            image
        );
    }
}

#[tokio::test]
async fn pool_clone_publication_and_disposal_are_exclusive() {
    for (outcome, rpc_code) in [
        ("success", tonic::Code::Ok),
        ("old_peer", tonic::Code::Unimplemented),
        ("connect_error", tonic::Code::Unavailable),
        ("partial_clone_error", tonic::Code::Internal),
        ("cancelled", tonic::Code::Cancelled),
        ("superseded", tonic::Code::Aborted),
    ]
    .into_iter()
    .chain((1..=16).map(|code| ("node_error", tonic::Code::from_i32(code))))
    {
        let (service, id, cleanup_id) = armed_clone();
        let id = id.to_string();
        let uuid8 = service.lookup_sandbox(&id).unwrap().uuid8;
        let clone_resources = async {
            match outcome {
                "success" => Ok(()),
                "old_peer" => Err(pool_clone_rpc_error(Status::unimplemented(
                    "node-peer-payload",
                ))),
                "connect_error" => Err(Status::unavailable("cannot connect to node-manager")),
                "cancelled" => std::future::pending().await,
                "superseded" => {
                    crate::db::request_cleanup_episode(
                        &service.db.lock().unwrap(),
                        &id,
                        cleanup_id,
                        SandboxQuarantineReasonCode::CreateInterrupted,
                        "superseded",
                    )
                    .unwrap();
                    Ok(())
                }
                _ => Err(pool_clone_rpc_error(Status::new(
                    rpc_code,
                    "node-peer-payload",
                ))),
            }
        };
        {
            let publication = service.publish_pool_clone(&id, &uuid8, cleanup_id, clone_resources);
            tokio::pin!(publication);
            if outcome == "cancelled" {
                assert!(futures_util::poll!(&mut publication).is_pending());
            } else if outcome == "success" {
                publication.await.unwrap();
            } else {
                let error = publication.await.unwrap_err();
                assert_eq!(
                    error.code(),
                    if outcome == "superseded" {
                        tonic::Code::Aborted
                    } else {
                        rpc_code
                    }
                );
            }
        }
        let db = service.db.lock().unwrap();
        let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
        if outcome == "success" {
            assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
            assert!(row.cleanup_completion.is_none());
            assert!(crate::db::cleanup_episode(&db, &id).unwrap().is_none());
            assert_eq!(
                crate::db::request_cleanup_episode(
                    &db,
                    &id,
                    cleanup_id,
                    SandboxQuarantineReasonCode::CreateInterrupted,
                    "late failure"
                )
                .unwrap(),
                crate::db::CleanupEpisodeRequestOutcome::Superseded
            );
        } else {
            assert_eq!(
                row.state,
                SandboxStatus::owned(crate::state::Teardown::Deleting, CleanupState::Required),
                "{outcome}"
            );
            assert!(
                !row.failure_reason
                    .as_deref()
                    .unwrap_or("")
                    .contains("node-peer-payload")
            );
            assert_eq!(
                row.cleanup_completion,
                Some(CleanupCompletion::DeletePoolClone)
            );
            assert_eq!(row.cleanup_keep_filesystem, Some(false));
            assert!(
                crate::db::record_cleanup_episode_failure(&db, &id, cleanup_id, "node unavailable")
                    .unwrap()
            );
            assert!(
                crate::db::get_sandbox(&db, &id).unwrap().is_some(),
                "failed cleanup must retain its row"
            );
            assert!(!crate::db::complete_pool_clone(&db, &id, cleanup_id).unwrap());
            // This completion stands for the successful node cleanup acknowledgement.
            assert!(
                crate::db::complete_cleanup_episode(&db, &id, cleanup_id)
                    .unwrap()
                    .is_some()
            );
            assert!(crate::db::get_sandbox(&db, &id).unwrap().is_none());
        }
        assert!(
            crate::db::complete_cleanup_episode(&db, &id, cleanup_id)
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn pool_clone_restart_preserves_disposal_ownership() {
    let (service, id, cleanup_id) = armed_clone();
    let root = crate::db::PreparedCloneRoot {
        device: 7,
        inode: u64::MAX,
    };
    {
        let db = service.db.lock().unwrap();
        assert!(
            crate::db::bind_prepared_clone_root(&db, &id.to_string(), cleanup_id, root).unwrap()
        );
    }
    let persisted = tempfile::tempdir().unwrap();
    let database = persisted.path().join("sandbox.sqlite");
    {
        let db = service.db.lock().unwrap();
        // `VACUUM INTO` syncs the file it writes at the source's level. The
        // restart below is a process restart, not a host crash.
        db.pragma_update(None, "synchronous", "OFF").unwrap();
        db.execute("VACUUM INTO ?1", [database.to_str().unwrap()])
            .unwrap();
    }
    drop(service);
    let service =
        SandboxManagerService::for_test(crate::db::Connection::open_at(database).unwrap());
    let cache = tempfile::tempdir().unwrap();
    service
        .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
        .unwrap();
    let targets = SandboxManagerService::recover_required_cleanup_targets(
        &service.db,
        CleanupRecoveryAuthority::Startup,
    )
    .unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].cleanup_id, Some(cleanup_id));
    assert_eq!(targets[0].completion, CleanupCompletion::DeletePoolClone);
    assert!(!targets[0].keep_filesystem);
    let db = service.db.lock().unwrap();
    assert_eq!(
        crate::db::get_sandbox(&db, &id.to_string())
            .unwrap()
            .unwrap()
            .state,
        SandboxStatus::owned(crate::state::Teardown::Deleting, CleanupState::Required)
    );
    assert!(!crate::db::complete_pool_clone(&db, &id.to_string(), cleanup_id).unwrap());
    assert_eq!(
        crate::db::cleanup_episode(&db, &id.to_string())
            .unwrap()
            .unwrap()
            .prepared_clone_root,
        Some(root)
    );
    assert!(
        crate::db::quarantine_cleanup_episode(
            &db,
            &id.to_string(),
            cleanup_id,
            "prepared root was replaced"
        )
        .unwrap()
    );
    drop(db);
    assert!(
        SandboxManagerService::recover_required_cleanup_targets(
            &service.db,
            CleanupRecoveryAuthority::Startup
        )
        .unwrap()
        .is_empty()
    );
    let db = service.db.lock().unwrap();
    assert!(
        crate::db::list_requested_cleanup_recovery_candidate_ids(&db)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        crate::db::cleanup_episode(&db, &id.to_string())
            .unwrap()
            .unwrap()
            .prepared_clone_root,
        Some(root)
    );
    assert!(
        crate::db::complete_cleanup_episode(&db, &id.to_string(), cleanup_id)
            .unwrap()
            .is_none()
    );
    assert!(crate::db::rearm_prepared_clone_disposal(&db, &id.to_string(), cleanup_id).unwrap());
    assert_eq!(
        crate::db::cleanup_episode(&db, &id.to_string())
            .unwrap()
            .unwrap()
            .prepared_clone_root,
        Some(root)
    );

    // An independent quarantine can supersede publication while disposal is
    // still armed. Startup must retain that authority just like a requested hold.
    let (service, id, cleanup_id) = armed_clone();
    let db = service.db.lock().unwrap();
    assert!(crate::db::bind_prepared_clone_root(&db, &id.to_string(), cleanup_id, root).unwrap());
    assert!(
        crate::db::mark_quarantined_from_state(
            &db,
            &id.to_string(),
            SandboxState::Creating,
            pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::CreateInterrupted,
            "operator hold during publication",
            pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
        )
        .unwrap()
    );
    assert!(
        !crate::db::retire_stale_armed_cleanup_episode(
            &db,
            &id.to_string(),
            cleanup_id,
            SandboxState::Quarantined,
        )
        .unwrap()
    );
    assert!(crate::db::rearm_prepared_clone_disposal(&db, &id.to_string(), cleanup_id).unwrap());
    let episode = crate::db::cleanup_episode(&db, &id.to_string())
        .unwrap()
        .unwrap();
    assert_eq!(episode.prepared_clone_root, Some(root));
    assert!(episode.requested_at.is_some());
}

#[tokio::test]
async fn pool_clone_requires_a_stable_donor_and_pins_its_template_revision() {
    let (service, id, _) = armed_clone();
    let mut row = service.lookup_sandbox(&id.to_string()).unwrap();
    row.state = SandboxState::Paused.into();
    for case in [
        "valid",
        "running",
        "encrypted",
        "missing_hash",
        "different_template",
    ] {
        let mut donor = row.clone();
        let template = if case == "different_template" {
            "other"
        } else {
            "seed"
        };
        match case {
            "running" => donor.state = SandboxState::Started.into(),
            "encrypted" => donor.volume_encryption = true,
            "missing_hash" => donor.template_hash = None,
            _ => {}
        }
        let result = pool_clone_template_ref(&donor, template);
        if case == "valid" {
            let reference = result.unwrap();
            assert_eq!(reference.content_hash.as_deref(), Some("sha256:test"));
            assert!(reference.tag.is_none());
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
        }
    }
}

#[tokio::test]
async fn pool_clone_and_adoption_keep_donor_ownership_exclusive() {
    use pplx_space_host_layout::identities::users;

    let (service, id, cleanup_id) = armed_clone();
    let id = id.to_string();
    {
        let db = service.db.lock().unwrap();
        assert!(crate::db::complete_pool_clone(&db, &id, cleanup_id).unwrap());
        crate::db::test_fixtures::state_write_fixtures::force_state(&db, &id, SandboxState::Paused);
        crate::db::update_user(&db, &id, &TEMPLATE_MANAGER_SANDBOX_OWNER).unwrap();
        crate::db::set_pool_template(&db, &id, Some("seed")).unwrap();
    }
    let mut request = Request::new(());
    request.extensions_mut().insert(PeerIdentity::new(
        users::SPACE_TMPLMGR.uid,
        users::SPACE_TMPLMGR.primary_group.gid,
        None,
    ));
    let peer = service
        .authorize_peer(&request, "CloneFromDonor", ALLOW_SANDBOX_ADMIN_OR_TMPLMGR)
        .unwrap();
    let tenant = SandboxOwner::parse("deploy").unwrap();
    let env = BTreeMap::from([("TENANT_SECRET".to_string(), "private".to_string())]);

    // A clone already holding its donor prevents adoption from changing the row.
    let (_, clone_guard, clone_fence) = service.lock_pool_clone_donor(&peer, &id).unwrap();
    let claim = || service.claim_pool_donor(&id, "seed", None, None, &tenant, &env);
    assert_eq!(claim().err().unwrap().code(), tonic::Code::Unavailable);
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().user,
        TEMPLATE_MANAGER_SANDBOX_OWNER
    );
    drop(clone_guard);
    drop(clone_fence);

    // Adoption between the initial authorization and locked reload invalidates it.
    let initial = service.lookup_sandbox(&id).unwrap();
    service
        .authorize_template_manager_sandbox(&peer, &initial, "CloneFromDonor")
        .unwrap();
    let (donor, adoption_guard) = claim().unwrap();
    assert_eq!(
        service
            .lock_pool_clone_donor(&peer, &id)
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unavailable
    );
    drop(adoption_guard);
    assert_eq!(
        service
            .lock_pool_clone_donor(&peer, &id)
            .err()
            .unwrap()
            .code(),
        tonic::Code::PermissionDenied
    );

    // A stale selection must not silently claim a different, unfenced donor.
    assert_eq!(claim().err().unwrap().code(), tonic::Code::Unavailable);
    assert_eq!(service.lookup_sandbox(&id).unwrap().process_env, env);
    {
        let db = service.db.lock().unwrap();
        assert_eq!(
            crate::db::restore_pool_donor_if_adopted(&db, id.parse().unwrap(), &donor).unwrap(),
            crate::db::PoolDonorRestoreDisposition::Restored
        );
        crate::db::update_process_env(&db, &id, &env).unwrap();
    }
    let (_, guard) = service
        .claim_pool_donor(&id, "seed", None, None, &tenant, &BTreeMap::new())
        .unwrap();
    assert!(service.lookup_sandbox(&id).unwrap().process_env.is_empty());
    drop(guard);
}

#[test]
fn clone_preparation_never_adopts_existing_trees() {
    let cache = tempfile::tempdir().unwrap();
    let root = prepare_clone_root(cache.path(), "target").unwrap();
    assert!(root.metadata().unwrap().is_dir());
    std::fs::write(cache.path().join("target/sentinel"), b"retained").unwrap();
    prepare_clone_root(cache.path(), "target").unwrap_err();
    assert_eq!(
        std::fs::read(cache.path().join("target/sentinel")).unwrap(),
        b"retained"
    );
}

#[derive(Clone)]
struct CleanupPeer {
    code: tonic::Code,
    methods: Arc<Mutex<Vec<String>>>,
}
impl tonic::server::NamedService for CleanupPeer {
    const NAME: &'static str = "space.node.v1.NodeManager";
}
impl<B> tower::Service<http::Request<B>> for CleanupPeer {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        self.methods
            .lock()
            .unwrap()
            .push(request.uri().path().to_owned());
        std::future::ready(Ok(
            Status::new(self.code, "peer-controlled-payload").into_http()
        ))
    }
}

#[tokio::test]
async fn pool_clone_cleanup_never_falls_back_and_holds_unsafe_or_exhausted_disposal() {
    for (code, failures, held) in [
        (tonic::Code::Unimplemented, 0, true),
        (tonic::Code::FailedPrecondition, 0, true),
        (tonic::Code::Unavailable, 0, false),
        (tonic::Code::Unavailable, 7, true),
        (tonic::Code::FailedPrecondition, 8, true),
    ] {
        let (service, id, cleanup_id) = armed_clone();
        let id = id.to_string();
        {
            let db = service.db.lock().unwrap();
            crate::db::request_cleanup_episode(
                &db,
                &id,
                cleanup_id,
                SandboxQuarantineReasonCode::CreateInterrupted,
                "interrupted clone",
            )
            .unwrap();
            for _ in 0..failures {
                assert!(
                    crate::db::charge_prepared_clone_disposal_attempt(&db, &id, cleanup_id)
                        .unwrap()
                );
                crate::db::record_cleanup_episode_failure(&db, &id, cleanup_id, "unavailable")
                    .unwrap();
            }
        }
        let job_id = {
            let db = service.db.lock().unwrap();
            let tx = crate::db::Transaction::deferred(&db).unwrap();
            let sandbox_id = id.parse().unwrap();
            let job_id = crate::db::cleanup_jobs::persist(
                &tx,
                crate::db::cleanup_jobs::CleanupWork {
                    version: 1,
                    sandbox_id,
                    uuid8: SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
                    execution_generation: None,
                    cleanup_id: Some(cleanup_id),
                    completion: CleanupCompletion::DeletePoolClone,
                    keep_filesystem: false,
                    immediate_kill: false,
                    guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                    published_artifact: None,
                },
            )
            .unwrap();
            assert!(pplx_space_common_jobs::db::mark_job_running(tx.raw(), &job_id).unwrap());
            tx.commit().unwrap();
            job_id
        };
        let methods = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let shutdown = stop.clone();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(CleanupPeer {
                    code,
                    methods: methods.clone(),
                })
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    shutdown.cancelled_owned(),
                ),
        );
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = pplx_space_node_mgr_client::NodeManagerGrpcClient::new(
            pplx_space_common_grpc::trace_grpc_client_transport(channel),
        );
        let result = match admit_prepared_clone_disposal_attempt(&service.db, &id, Some(&job_id)) {
            Err(error) => Err(error),
            Ok(()) => {
                service_cleanup_via_node_with_options(
                    &service.db,
                    &mut client,
                    &id,
                    NodeCleanupOptions {
                        job_id: Some(&job_id),
                        keep_filesystem: false,
                        return_after_slot_release: false,
                        immediate_kill: false,
                    },
                    "test clone disposal",
                )
                .await
            }
        };
        let error = result.unwrap_err();
        assert_eq!(error.code(), code);
        assert!(!error.message().contains("peer-controlled-payload"));
        assert_eq!(
            *methods.lock().unwrap(),
            if failures == 8 {
                Vec::<String>::new()
            } else {
                vec!["/space.node.v1.NodeManager/CleanupPreparedClone".to_owned()]
            }
        );
        assert_eq!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .state
                .is_unowned(SandboxState::Quarantined),
            held
        );
        assert!(
            crate::db::cleanup_episode(&service.db.lock().unwrap(), &id)
                .unwrap()
                .is_some()
        );
        {
            let db = service.db.lock().unwrap();
            let job = pplx_space_common_jobs::db::get_job(db.raw(), &job_id)
                .unwrap()
                .unwrap();
            assert_eq!(job.status, if held { "failed" } else { "running" });
            if held {
                assert!(
                    crate::db::cleanup_recovery_page(&db, None, 128)
                        .unwrap()
                        .ids
                        .is_empty(),
                    "operator-held clones must not be rescheduled by recovery"
                );
                assert!(crate::db::rearm_prepared_clone_disposal(&db, &id, cleanup_id).unwrap());
                assert_eq!(
                    crate::db::cleanup_recovery_page(&db, None, 128)
                        .unwrap()
                        .ids,
                    vec![id.clone()],
                    "explicit operator rearm must restore recovery eligibility"
                );
            }
        }
        stop.cancel();
        server.await.unwrap().unwrap();
    }
}

/// A node-manager that accepts the connection but fails its RPCs refuses a
/// refill at the liveness check, before the donor is locked. One that answers
/// the check and then fails refuses it at environment admission (a bound
/// donor) or at `CaptureVmState` (an unbound one). Repeated refills allocate
/// nothing durable: no clone row and no cleanup episode.
#[tokio::test]
async fn a_failing_node_refuses_pool_clones_before_durable_allocation() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use crate::template_resolver::fake::FakeTemplateResolver;
    use pplx_space_node_mgr_client::proto::{
        CaptureVmStateRequest, CaptureVmStateResponse, CloneCapabilitiesRequest,
        CloneCapabilitiesResponse, ResolveExecutionEnvironmentRequest,
        ResolveExecutionEnvironmentResponse,
    };
    use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
    use pplx_space_template_mgr_client::proto::{GetTemplateResponse, TemplateRef};

    let native = serde_json::from_value(serde_json::json!({
        "version": 1, "disk": "opaque_raw_disk", "network": "slot_dhcp_v1",
        "agent": "spaced", "readiness": {"kind": "agent"}
    }))
    .unwrap();
    let definition = pplx_space_execution_catalog::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap()
    .into_iter()
    .find(|entry| entry.name() == "ch-54.0-windows-uefi")
    .unwrap()
    .definition()
    .clone();
    for (image, bound, refused_at) in [
        (Default::default(), false, "GetCloneCapabilities"),
        (Default::default(), false, "CaptureVmState"),
        (native, true, "ResolveExecutionEnvironment"),
    ] {
        for code in [tonic::Code::Unavailable, tonic::Code::FailedPrecondition] {
            let context = format!("{refused_at} {code:?}");
            let (mut service, donor, episode) = armed_clone_with_image(image);
            let donor = donor.to_string();
            {
                let db = service.db.lock().unwrap();
                assert!(crate::db::complete_pool_clone(&db, &donor, episode).unwrap());
                if bound {
                    crate::db::upsert_sandbox_execution_metadata(
                        &db,
                        &donor,
                        &definition.execution_requirements().unwrap(),
                    )
                    .unwrap();
                }
                crate::db::test_fixtures::state_write_fixtures::force_state(
                    &db,
                    &donor,
                    SandboxState::Paused,
                );
            }
            let cache = tempfile::tempdir().unwrap();
            service.create_cache_dir = Some(cache.path().to_owned());
            let template = tempfile::tempdir().unwrap();
            std::fs::write(template.path().join("metadata.json"), serde_json::json!({
                "arch": std::env::consts::ARCH,
                "spaced_version": pplx_space_spaced_protocol::spaced_version(),
                "spaced_compatibility_family": pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
            }).to_string()).unwrap();
            let directory = template.path().to_str().unwrap().to_string();
            service.template_resolver = Arc::new(FakeTemplateResolver::new(move || {
                let mut response = Response::new(GetTemplateResponse {
                    template: Some(TemplateRef {
                        name: "seed".into(),
                        content_hash: Some("sha256:test".into()),
                        tag: None,
                        environment: None,
                    }),
                    template_dir: directory.clone(),
                    arch: std::env::consts::ARCH.into(),
                    network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                    auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                    ..Default::default()
                });
                TemplateLookupScope::LocalExecution.receipt(&mut response);
                Ok(response)
            }));
            let episodes = || {
                crate::db::test_fixtures::database_rows(&service.db.lock().unwrap())
                    ["sandbox_cleanup_episodes"]
                    .len()
            };
            let donor_episodes = episodes();

            let refusal = move || Status::new(code, "peer-controlled-payload");
            let probe_fails = refused_at == "GetCloneCapabilities";
            let node = FakeNodeManager::default()
                .unary(
                    "GetCloneCapabilities",
                    move |_: CloneCapabilitiesRequest| {
                        if probe_fails {
                            Err(refusal())
                        } else {
                            Ok(CloneCapabilitiesResponse::default())
                        }
                    },
                )
                .unary(
                    "ResolveExecutionEnvironment",
                    move |_: ResolveExecutionEnvironmentRequest| {
                        Err::<ResolveExecutionEnvironmentResponse, _>(refusal())
                    },
                )
                .unary("CaptureVmState", move |_: CaptureVmStateRequest| {
                    Err::<CaptureVmStateResponse, _>(refusal())
                })
                .serve();
            service.node_manager = node.connector();
            for _ in 0..3 {
                let error = service
                    .clone_from_donor(internal_request(CloneFromDonorRequest {
                        donor_sandbox_id: donor.clone(),
                        template: "seed".into(),
                        owner: "deploy@local".into(),
                        pool_template: Some("seed".into()),
                    }))
                    .await
                    .unwrap_err();
                assert_eq!(error.code(), code, "{context}: {error}");
                if probe_fails {
                    assert!(
                        !error.message().contains("peer-controlled-payload"),
                        "{context}: {error}"
                    );
                }
                assert_eq!(
                    crate::db::list_sandboxes(&service.db.lock().unwrap())
                        .unwrap()
                        .len(),
                    1,
                    "{context}: only the donor remains"
                );
                assert_eq!(episodes(), donor_episodes, "{context}");
            }
            let attempt = if probe_fails {
                vec!["GetCloneCapabilities"]
            } else {
                vec!["GetCloneCapabilities", refused_at]
            };
            assert_eq!(node.calls(), attempt.repeat(3), "{context}");
        }
    }
}

/// A missing donor is refused before node-manager is reached, and allocates
/// nothing.
#[tokio::test]
async fn a_missing_donor_is_refused_before_reaching_node_manager() {
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    let episodes = || {
        crate::db::test_fixtures::database_rows(&service.db.lock().unwrap())
            ["sandbox_cleanup_episodes"]
            .len()
    };
    let initial_episodes = episodes();
    let methods = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let shutdown = stop.clone();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(CleanupPeer {
                code: tonic::Code::Unavailable,
                methods: methods.clone(),
            })
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                shutdown.cancelled_owned(),
            ),
    );
    let connect = async {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Ok(pplx_space_node_mgr_client::NodeManagerGrpcClient::new(
            pplx_space_common_grpc::trace_grpc_client_transport(channel),
        ))
    };
    let error = service
        .clone_from_donor_with_node(
            internal_request(CloneFromDonorRequest {
                donor_sandbox_id: SandboxId::new().to_string(),
                template: "seed".into(),
                owner: "deploy@local".into(),
                pool_template: Some("seed".into()),
            }),
            connect,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
    assert!(
        crate::db::list_sandboxes(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
    assert_eq!(episodes(), initial_episodes);
    assert!(methods.lock().unwrap().is_empty());
    stop.cancel();
    server.await.unwrap().unwrap();
}

/// A node-manager that accepts connections but never answers is refused with
/// `Unavailable` at the 5 second liveness bound, without ever holding the
/// donor's wake lock or cleanup fence.
#[tokio::test(start_paused = true)]
async fn a_hung_node_is_refused_at_the_liveness_bound_before_the_donor_lock() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_node_mgr_client::proto::{CloneCapabilitiesRequest, CloneCapabilitiesResponse};

    let (mut service, donor, episode) = armed_clone();
    let donor = donor.to_string();
    {
        let db = service.db.lock().unwrap();
        assert!(crate::db::complete_pool_clone(&db, &donor, episode).unwrap());
        crate::db::test_fixtures::state_write_fixtures::force_state(
            &db,
            &donor,
            SandboxState::Paused,
        );
    }
    let node = FakeNodeManager::default()
        .unary_async("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
            std::future::pending::<Result<CloneCapabilitiesResponse, Status>>()
        })
        .serve();
    service.node_manager = node.connector();

    let started = tokio::time::Instant::now();
    let clone = tokio::spawn({
        let service = service.clone();
        let donor = donor.clone();
        async move {
            service
                .clone_from_donor(internal_request(CloneFromDonorRequest {
                    donor_sandbox_id: donor,
                    template: "seed".into(),
                    owner: "deploy@local".into(),
                    pool_template: Some("seed".into()),
                }))
                .await
        }
    });
    // Yielding lets the probe reach the fake without advancing paused time.
    for _ in 0..10_000 {
        if !node.calls().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(node.calls(), ["GetCloneCapabilities"]);
    assert!(!clone.is_finished());
    drop(
        service
            .auto_lifecycle
            .wake_lock(&donor)
            .try_lock()
            .expect("a hung liveness check holds no donor wake lock"),
    );
    assert!(matches!(
        service.try_cleanup_fence(&donor),
        CleanupLockTryResult::Acquired(_)
    ));

    let error = clone.await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert_eq!(node.calls(), ["GetCloneCapabilities"]);
    assert_eq!(
        crate::db::list_sandboxes(&service.db.lock().unwrap())
            .unwrap()
            .len(),
        1
    );
}

/// A paused pool donor whose cache directory, under the test's own root, holds
/// `record` as its `metadata.json`, on a node whose setting is `setting` empty
/// disk slots. The template resolves and node-manager's capture fails, so a
/// clone that is not refused before its capture stops there.
struct PausedDonor {
    service: SandboxManagerService,
    donor: String,
    node: crate::node_manager_transport::fake::ServedNodeManager,
    cache: tempfile::TempDir,
    _template: tempfile::TempDir,
}

impl PausedDonor {
    fn new(setting: u8, record: Option<&[u8]>) -> Self {
        use crate::node_manager_transport::fake::FakeNodeManager;
        use crate::template_resolver::fake::FakeTemplateResolver;
        use pplx_space_node_mgr_client::proto::{
            CaptureVmStateRequest, CaptureVmStateResponse, CloneCapabilitiesRequest,
            CloneCapabilitiesResponse,
        };
        use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
        use pplx_space_template_mgr_client::proto::{GetTemplateResponse, TemplateRef};

        let (mut service, donor, episode) = armed_clone();
        let donor = donor.to_string();
        {
            let db = service.db.lock().unwrap();
            assert!(crate::db::complete_pool_clone(&db, &donor, episode).unwrap());
            crate::db::update_user(&db, &donor, &TEMPLATE_MANAGER_SANDBOX_OWNER).unwrap();
            crate::db::set_pool_template(&db, &donor, Some("seed")).unwrap();
            crate::db::test_fixtures::state_write_fixtures::force_state(
                &db,
                &donor,
                SandboxState::Paused,
            );
        }
        service.config.empty_disk_slots =
            pplx_space_execution_spec::EmptyDiskSlots::new(setting).unwrap();
        let cache = tempfile::tempdir().unwrap();
        service.create_cache_dir = Some(cache.path().to_owned());
        std::fs::create_dir(cache.path().join(&donor)).unwrap();
        if let Some(record) = record {
            std::fs::write(cache.path().join(&donor).join("metadata.json"), record).unwrap();
        }
        let template = tempfile::tempdir().unwrap();
        std::fs::write(template.path().join("metadata.json"), serde_json::json!({
            "arch": std::env::consts::ARCH,
            "spaced_version": pplx_space_spaced_protocol::spaced_version(),
            "spaced_compatibility_family": pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
        }).to_string()).unwrap();
        let directory = template.path().to_str().unwrap().to_string();
        service.template_resolver = Arc::new(FakeTemplateResolver::new(move || {
            let mut response = Response::new(GetTemplateResponse {
                template: Some(TemplateRef {
                    name: "seed".into(),
                    content_hash: Some("sha256:test".into()),
                    tag: None,
                    environment: None,
                }),
                template_dir: directory.clone(),
                arch: std::env::consts::ARCH.into(),
                network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            });
            TemplateLookupScope::LocalExecution.receipt(&mut response);
            Ok(response)
        }));
        let node = FakeNodeManager::default()
            .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
                Ok(CloneCapabilitiesResponse::default())
            })
            .unary("CaptureVmState", |_: CaptureVmStateRequest| {
                Err::<CaptureVmStateResponse, _>(Status::unavailable("capture failed"))
            })
            .serve();
        service.node_manager = node.connector();
        Self {
            service,
            donor,
            node,
            cache,
            _template: template,
        }
    }

    async fn clone_from(&self) -> Status {
        use pplx_space_host_layout::identities::users;

        let mut request = Request::new(CloneFromDonorRequest {
            donor_sandbox_id: self.donor.clone(),
            template: "seed".into(),
            owner: TEMPLATE_MANAGER_SANDBOX_OWNER.to_string(),
            pool_template: Some("seed".into()),
        });
        request.extensions_mut().insert(PeerIdentity::new(
            users::SPACE_TMPLMGR.uid,
            users::SPACE_TMPLMGR.primary_group.gid,
            None,
        ));
        self.service.clone_from_donor(request).await.unwrap_err()
    }

    fn captured(&self) -> bool {
        self.node
            .calls()
            .iter()
            .any(|method| method == "CaptureVmState")
    }
}

#[tokio::test]
async fn a_donor_without_a_record_is_refused_before_its_capture() {
    use crate::db::test_fixtures::state_write_fixtures::{assert_unchanged, snapshot};

    for record in [None, Some(&b"{"[..])] {
        let case = format!("{record:?}");
        let donor = PausedDonor::new(2, record);
        // No launch recorded the count of this VM.
        crate::db::forget_launched_empty_disk_slots(
            &donor.service.db.lock().unwrap(),
            &donor.donor,
        )
        .unwrap();
        let before = snapshot(&donor.service.db.lock().unwrap());

        let status = donor.clone_from().await;

        assert_eq!(
            status.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {status:?}"
        );
        assert!(
            status.message().starts_with(&format!(
                "clone refused: cannot read the recorded empty disk slots of pool donor {}: ",
                donor.donor
            )),
            "{case}: {status:?}"
        );
        assert!(
            status.message().ends_with("delete the pool sandbox"),
            "{case}: {status:?}"
        );
        assert!(!donor.captured(), "{case}: {:?}", donor.node.calls());
        assert_unchanged(&case, &before, &donor.service.db.lock().unwrap());
        assert!(
            !donor
                .cache
                .path()
                .join(&donor.donor)
                .join("snapshot")
                .exists(),
            "{case}"
        );
        assert_eq!(
            std::fs::read_dir(donor.cache.path()).unwrap().count(),
            1,
            "{case}: a child directory was made"
        );
    }
}

#[tokio::test]
async fn a_donor_without_a_record_is_captured_where_the_node_gives_no_slot() {
    let donor = PausedDonor::new(0, None);

    let status = donor.clone_from().await;

    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(donor.captured(), "{:?}", donor.node.calls());
}

/// A donor without a record is captured when its jail holds no slot file, on a
/// node that gives slots too, and is refused by the files when it holds some.
/// A node that gives no slot, of a donor with none recorded, looks at neither.
#[rstest::rstest]
#[case::no_slot_file(2, &[], true)]
#[case::no_slot_file_and_none_given(0, &[], true)]
#[case::slot_files(2, &["slot_0.img", "slot_1.img"], false)]
#[case::slot_files_and_none_given(0, &["slot_0.img", "slot_1.img"], true)]
#[tokio::test]
async fn a_donor_without_a_record_is_judged_by_its_jail(
    #[case] setting: u8,
    #[case] files: &'static [&'static str],
    #[case] captured: bool,
) {
    let donor = PausedDonor::new(setting, None);
    let jail = donor.cache.path().join("jails").join(&donor.donor);
    std::fs::create_dir_all(&jail).unwrap();
    for file in files {
        std::fs::write(jail.join(file), b"").unwrap();
    }

    let status = donor.clone_from().await;

    assert_eq!(donor.captured(), captured, "{status:?}");
    if captured {
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    } else {
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
        assert!(status.message().contains(&files.join(", ")), "{status:?}");
    }
}

/// The donor's record is read again after its capture. One lost in between
/// refuses the clone where the node gives slots.
#[tokio::test]
async fn a_donor_lost_record_during_its_capture_is_not_read_as_no_slots() {
    use crate::db::test_fixtures::state_write_fixtures::{assert_unchanged, snapshot};
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_node_mgr_client::proto::{
        CaptureVmStateRequest, CaptureVmStateResponse, CloneCapabilitiesRequest,
        CloneCapabilitiesResponse,
    };

    for (setting, refused) in [(2, true), (0, false)] {
        let record = serde_json::to_vec(&pplx_space_artifact_model::SandboxArtifactMetadata::new(
            SandboxId::new(),
            pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                pplx_space_cpu_arch::Arch::X86_64,
                vec![],
            ),
            "seed".parse().unwrap(),
            None,
        ))
        .unwrap();
        let mut donor = PausedDonor::new(setting, Some(&record));
        // Where the node gives slots, no launch recorded the count of the VM.
        if setting > 0 {
            crate::db::forget_launched_empty_disk_slots(
                &donor.service.db.lock().unwrap(),
                &donor.donor,
            )
            .unwrap();
        }
        let directory = donor.cache.path().join(&donor.donor);
        let path = directory.join("metadata.json");
        let node = FakeNodeManager::default()
            .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
                Ok(CloneCapabilitiesResponse::default())
            })
            .unary("CaptureVmState", move |_: CaptureVmStateRequest| {
                std::fs::remove_file(&path).unwrap();
                Ok(CaptureVmStateResponse {})
            })
            .serve();
        donor.service.node_manager = node.connector();
        donor.node = node;
        let before = snapshot(&donor.service.db.lock().unwrap());

        let status = donor.clone_from().await;

        let identity = directory.join("snapshot").join("runtime.json");
        assert!(donor.captured(), "setting {setting}: {status:?}");
        assert_eq!(
            status.message().starts_with(&format!(
                "clone refused: cannot read the recorded empty disk slots of pool donor {}: ",
                donor.donor
            )),
            refused,
            "setting {setting}: {status:?}"
        );
        assert_eq!(identity.exists(), !refused, "setting {setting}: {status:?}");
        if refused {
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
            assert_unchanged("lost record", &before, &donor.service.db.lock().unwrap());
        }
    }
}
