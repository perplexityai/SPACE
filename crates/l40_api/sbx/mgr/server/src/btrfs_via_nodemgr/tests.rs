use super::*;

const RPC: &str = "BtrfsEncodeRootfsSend";

#[test]
fn capture_response_proves_deferral_only_with_identity_size_and_no_stream() {
    let id = uuid::Uuid::now_v7();
    let id_text = id.to_string();
    let source = Some(id_text.as_str());

    assert_eq!(
        CapturedRootfs::from_response(RPC, true, 0, source, Some(42)).unwrap(),
        CapturedRootfs::Deferred {
            source_id: id,
            rootfs_bytes: 42
        }
    );
    // Node-manager may materialize despite the request; the stream wins.
    assert_eq!(
        CapturedRootfs::from_response(RPC, true, 9, source, Some(42)).unwrap(),
        CapturedRootfs::Stream {
            stream_bytes: 9,
            source_id: Some(id)
        }
    );
    // Without retention there is nothing to defer to.
    assert_eq!(
        CapturedRootfs::from_response(RPC, true, 9, None, None).unwrap(),
        CapturedRootfs::Stream {
            stream_bytes: 9,
            source_id: None
        }
    );
    // A materialized capture with a retained source needs no size: older
    // node-managers never send one, and the stream file sizes the artifact.
    assert_eq!(
        CapturedRootfs::from_response(RPC, false, 9, source, None).unwrap(),
        CapturedRootfs::Stream {
            stream_bytes: 9,
            source_id: Some(id)
        }
    );
}

#[test]
fn capture_response_without_retained_size_fails_instead_of_sizing_zero() {
    let id = uuid::Uuid::now_v7().to_string();
    let error = CapturedRootfs::from_response(RPC, true, 0, Some(&id), None).unwrap_err();
    assert!(matches!(
        error,
        BtrfsViaNodemgrError::InvalidResponse { .. }
    ));
    // Not FailedPrecondition: rootfs.ext4 is already gone, so a Full
    // fallback cannot succeed.
    assert_eq!(error.into_status().code(), tonic::Code::Internal);
    assert!(matches!(
        CapturedRootfs::from_response(RPC, true, 0, Some("not-a-uuid"), Some(1)),
        Err(BtrfsViaNodemgrError::InvalidResponse { .. })
    ));
}

#[tokio::test]
async fn capability_cache_reuses_a_fresh_positive_answer_and_reprobes_a_negative_one() {
    let cache = CapabilityCache::new();
    let probes = std::sync::atomic::AtomicUsize::new(0);
    let probe = |answer: bool| {
        let probes = &probes;
        async move {
            probes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            answer
        }
    };
    assert!(cache.get(probe(true)).await);
    assert!(cache.get(probe(false)).await, "fresh answer reused");
    assert_eq!(probes.load(std::sync::atomic::Ordering::SeqCst), 1);
    cache.clear();
    assert!(!cache.get(probe(false)).await);
    assert!(
        !cache.get(probe(true)).await,
        "a negative answer is also reused within its shorter life"
    );
    assert_eq!(probes.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn deferred_capture_is_on_unless_a_deployment_opts_out() {
    assert!(retain_send_sources_from(None));
    assert!(!retain_send_sources_from(Some("false")));
}

/// A restore that writes its own rootfs asks node-manager for an empty
/// `instance/` subvolume, and reads back what is there: a subvolume or a plain
/// directory node-manager kept. A refusal is an error the restore fails on,
/// not a silent fallback to a directory nothing can snapshot later.
#[tokio::test(flavor = "current_thread")]
async fn a_sandbox_instance_is_created_as_a_subvolume_or_a_kept_directory() {
    use pplx_space_node_mgr_client::proto::{
        BtrfsCreateSandboxInstanceRequest, BtrfsCreateSandboxInstanceResponse,
    };
    let target = || InstanceTarget::RestoreScope(pplx_space_snapshot_model::TransferScopeId::new());

    let created = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "BtrfsCreateSandboxInstance",
            |request: BtrfsCreateSandboxInstanceRequest| {
                assert_eq!(request.sandbox_id, "sbx");
                assert!(request.target.is_some(), "the target must be sent");
                Ok(BtrfsCreateSandboxInstanceResponse { subvolume: true })
            },
        )
        .serve();
    assert_eq!(
        create_sandbox_instance("sbx", target(), &created.connector())
            .await
            .unwrap(),
        PreparedInstance::Subvolume
    );
    assert_eq!(
        created.calls(),
        vec!["BtrfsCreateSandboxInstance".to_owned()]
    );

    let kept = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "BtrfsCreateSandboxInstance",
            |_: BtrfsCreateSandboxInstanceRequest| {
                Ok(BtrfsCreateSandboxInstanceResponse { subvolume: false })
            },
        )
        .serve();
    assert_eq!(
        create_sandbox_instance("sbx", target(), &kept.connector())
            .await
            .unwrap(),
        PreparedInstance::PlainDirectory,
        "a kept plain directory must not read as a subvolume"
    );

    let refusing = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "BtrfsCreateSandboxInstance",
            |_: BtrfsCreateSandboxInstanceRequest| -> Result<BtrfsCreateSandboxInstanceResponse, Status> {
                Err(Status::failed_precondition("instance exists and is not a subvolume"))
            },
        )
        .serve();
    assert!(
        create_sandbox_instance("sbx", target(), &refusing.connector())
            .await
            .is_err(),
        "a refusal must fail the restore"
    );
}

/// A sandbox bound to an environment outside the legacy layout names its
/// parent's partition in codec requests; one bound to the initial environment,
/// or to none, names the legacy build only, as before partitions.
#[test]
fn codec_requests_name_the_partition_of_a_bound_sandbox_s_parent() {
    let hash = format!("sha256:{}", "c".repeat(64));
    let bound = pplx_space_execution_spec::EnvironmentReference::new(
        pplx_space_content_digest::Digest::sha256([2; 32]),
    );
    assert_eq!(
        super::codec_environment_build(&hash, Some(bound)),
        Some(
            pplx_space_node_mgr_client::proto::EnvironmentTemplateBuild {
                content_hash: hash.clone(),
                environment: bound.to_string(),
            }
        )
    );
    let initial = pplx_space_node_runtime_core::catalog::initial_environment_reference();
    for environment in [None, Some(initial)] {
        assert_eq!(
            super::codec_environment_build(&hash, environment),
            None,
            "{environment:?}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn inspect_attempt_disk_maps_wire_states_and_propagates_rpc_errors() {
    use pplx_space_node_mgr_client::proto::{
        AttemptDiskState as WireState, InspectAttemptDiskRequest, InspectAttemptDiskResponse,
    };

    let attempt = uuid::Uuid::now_v7().to_string();
    let cases = [
        (WireState::Absent as i32, AttemptDiskState::Absent),
        (WireState::Pending as i32, AttemptDiskState::Pending),
        (WireState::Committed as i32, AttemptDiskState::Committed),
        (WireState::Unspecified as i32, AttemptDiskState::Unknown(0)),
        (99, AttemptDiskState::Unknown(99)),
    ];

    for (raw_state, expected) in cases {
        let expected_attempt = attempt.clone();
        let server = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary(
                "InspectAttemptDisk",
                move |request: InspectAttemptDiskRequest| {
                    assert_eq!(request.sandbox_id, "sbx-1");
                    assert_eq!(request.attempt_id, expected_attempt);
                    Ok(InspectAttemptDiskResponse { state: raw_state })
                },
            )
            .serve();
        let state = inspect_attempt_disk("sbx-1", &attempt, &server.connector())
            .await
            .unwrap();
        assert_eq!(state, expected, "raw_state={raw_state}");
        assert_eq!(server.calls(), vec!["InspectAttemptDisk".to_owned()]);
    }

    let failing = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "InspectAttemptDisk",
            |_: InspectAttemptDiskRequest| -> Result<InspectAttemptDiskResponse, Status> {
                Err(Status::unavailable("node-manager restarting"))
            },
        )
        .serve();
    let err = inspect_attempt_disk("sbx-1", &attempt, &failing.connector())
        .await
        .unwrap_err();
    match err {
        BtrfsViaNodemgrError::Rpc { rpc, status } => {
            assert_eq!(rpc, "InspectAttemptDisk");
            assert_eq!(status.code(), tonic::Code::Unavailable);
        }
        other => panic!("expected Rpc error, got {other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn discard_attempt_disk_forwards_execution_fence_and_preserves_refusals() {
    use pplx_space_node_mgr_client::proto::{
        DiscardAttemptDiskRequest, DiscardAttemptDiskResponse,
    };
    use pplx_space_sandbox_model::SandboxActivationAttemptId;

    let attempt = uuid::Uuid::now_v7().to_string();
    let current = SandboxActivationAttemptId::new();
    let previous = SandboxActivationAttemptId::new();
    let fence = ExecutionFence::new(current, Some(previous));
    let expected_fence: pplx_space_node_mgr_client::proto::ExecutionFence = fence.into();

    for was_present in [true, false] {
        let expected_attempt = attempt.clone();
        let expected_fence = expected_fence.clone();
        let server = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary(
                "DiscardAttemptDisk",
                move |request: DiscardAttemptDiskRequest| {
                    assert_eq!(request.sandbox_id, "sbx-1");
                    assert_eq!(request.attempt_id, expected_attempt);
                    assert_eq!(request.execution_fence, Some(expected_fence.clone()));
                    Ok(DiscardAttemptDiskResponse { was_present })
                },
            )
            .serve();
        let got = discard_attempt_disk("sbx-1", &attempt, fence, &server.connector())
            .await
            .unwrap();
        assert_eq!(got, was_present);
        assert_eq!(server.calls(), vec!["DiscardAttemptDisk".to_owned()]);
    }

    let refusing = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "DiscardAttemptDisk",
            |_: DiscardAttemptDiskRequest| -> Result<DiscardAttemptDiskResponse, Status> {
                Err(Status::failed_precondition(
                    "attempt disk already committed",
                ))
            },
        )
        .serve();
    let err = discard_attempt_disk("sbx-1", &attempt, fence, &refusing.connector())
        .await
        .unwrap_err();
    match err {
        BtrfsViaNodemgrError::Rpc { rpc, status } => {
            assert_eq!(rpc, "DiscardAttemptDisk");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        }
        other => panic!("expected Rpc error, got {other:?}"),
    }
}
