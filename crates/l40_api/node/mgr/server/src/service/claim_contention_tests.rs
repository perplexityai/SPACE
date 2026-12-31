//! Per-sandbox claim contention for the claiming node-manager RPCs.
//!
//! Startup work (Prepare, Launch, LoadSnapshot, device and port setup) shares
//! a sandbox; cleanup, reset, Release and artifact deletion own it
//! exclusively. Concurrent startup calls are legitimate, so each case pins
//! both the refusal and the overlap that must keep succeeding.
//!
//! Requests have no current execution or lease, so an admitted call stops
//! at its first post-claim check, before any host access. Snapshot requests
//! carry a syntactically valid fence to reach that ownership check. That outcome
//! is distinct from every claim refusal. The CleanupSandbox wrapper inspects the
//! fixed cache root whatever its outcome, so cleanup_inspect::tests pins its
//! claim through the cleanup operation instead.

use super::tests::service_tests::service_for_unit_tests;
use super::*;
use futures_util::future::BoxFuture;
use pplx_space_host_layout::paths::{NET_GATEWAY_SVC_BIN, SPACED_HOST_SVC_BIN};
use pplx_space_uds_peer_auth::PeerIdentity;

const WORK_REFUSED: &str = "sandbox cleanup or reset is in progress; retry";
const MUTATION_REFUSED: &str = "sandbox host mutation or reset is in progress; retry";
const WORK_WAIT_TIMED_OUT: &str = "timed out waiting for sandbox cleanup or reset; retry";
const ARTIFACT_WAIT_TIMED_OUT: &str = "timed out waiting for sandbox artifact work; retry";
const NO_EXECUTION: &str = "sandbox execution identity is missing or superseded";
const NOT_ALLOCATED: &str = "sandbox not allocated";
/// Prepare and LaunchSandbox parse the runtime only under their claim. A
/// valid runtime would go on to discover the host runtime inventory.
const UNSUPPORTED_RUNTIME: &str = "unsupported runtime 'invalid-runtime'";

fn root<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(PeerIdentity::new(0, 0, None));
    request
}

/// The claim kinds an in-flight RPC can hold on a sandbox.
#[derive(Clone, Copy, Debug)]
enum Holder {
    StartupWork,
    CleanupOrReset,
    /// Exclusive, like cleanup, but never changes the VM or its slot.
    ArtifactWork,
}

impl Holder {
    fn claim(
        self,
        service: &NodeManagerService,
        sandbox_id: &str,
    ) -> std::sync::Arc<crate::slot_pool::SandboxMutationClaim> {
        match self {
            Self::StartupWork => service.pool.try_claim_sandbox_work(sandbox_id),
            Self::CleanupOrReset => service.pool.try_claim_sandbox_mutation(sandbox_id),
            Self::ArtifactWork => service.pool.try_claim_exclusive(
                sandbox_id,
                crate::slot_pool::ExclusiveClaimKind::ArtifactWork,
            ),
        }
        .expect("fixture claim on an unowned sandbox")
    }
}

type Rpc = fn(NodeManagerService, String) -> BoxFuture<'static, Result<(), Status>>;

/// The first post-claim refusal of a call that carries no execution or lease.
#[derive(Clone, Copy)]
struct Admitted(tonic::Code, &'static str);

struct Case {
    rpc: &'static str,
    call: Rpc,
    admitted: Admitted,
}

impl Case {
    async fn run(&self, service: &NodeManagerService, sandbox_id: &str) -> Result<(), Status> {
        (self.call)(service.clone(), sandbox_id.to_owned()).await
    }

    fn assert_admitted(&self, result: Result<(), Status>, sandbox_id: &str, context: &str) {
        let Admitted(code, message) = self.admitted;
        let message = message.replace("{sandbox_id}", sandbox_id);
        match result {
            Err(error) if error.code() == code && error.message() == message => {}
            result => panic!(
                "{} {context}: unexpected admitted outcome {result:?}",
                self.rpc
            ),
        }
    }
}

fn assert_refused(result: Result<(), Status>, message: &str, context: &str) {
    let error = result.expect_err(context);
    assert_eq!(error.code(), tonic::Code::Unavailable, "{context}: {error}");
    assert_eq!(error.message(), message, "{context}");
    // A cleanup-held refusal carries the hint the public surfaces answer as
    // `Retry-After`.
    if message == WORK_REFUSED {
        assert_eq!(
            pplx_space_common_grpc::retry_after(&error),
            Some(SANDBOX_WORK_REFUSED_RETRY_AFTER),
            "{context}"
        );
    }
}

/// The RPC returned; neither a refused nor an admitted call may keep a share,
/// nor a watch on the sandbox's claims.
fn assert_unowned(service: &NodeManagerService, sandbox_id: &str, context: &str) {
    drop(
        service
            .pool
            .try_claim_sandbox_mutation(sandbox_id)
            .unwrap_or_else(|| panic!("{context}: RPC retained a sandbox claim")),
    );
    assert!(
        !service.pool.sandbox_claims_watched(sandbox_id),
        "{context}: RPC retained a watch on the sandbox's claims"
    );
}

/// Shared-work RPCs that refuse instead of waiting for cleanup or reset.
fn immediate_work_rpcs() -> [Case; 8] {
    [
        Case {
            rpc: "ExposePort",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .expose_port(root(ExposePortRequest {
                            sandbox_id,
                            port: 8080,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::NotFound, NOT_ALLOCATED),
        },
        Case {
            rpc: "UnexposePort",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .unexpose_port(root(UnexposePortRequest {
                            sandbox_id,
                            port: Some(8080),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::NotFound, NOT_ALLOCATED),
        },
        Case {
            rpc: "AllowPort",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .allow_port(root(AllowPortRequest {
                            sandbox_id,
                            port: 8080,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::NotFound, "sandbox not allocated: {sandbox_id}"),
        },
        Case {
            rpc: "DenyPort",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .deny_port(root(DenyPortRequest {
                            sandbox_id,
                            port: Some(8080),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::NotFound, NOT_ALLOCATED),
        },
        Case {
            rpc: "PrepareEncryptedRootfs",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .prepare_encrypted_rootfs(root(PrepareEncryptedRootfsRequest {
                            sandbox_id,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "PrepareSnapshotRootfs",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .prepare_snapshot_rootfs(root(PrepareSnapshotRootfsRequest {
                            sandbox_id,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "PrepareEncryptedVolume",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .prepare_encrypted_volume(root(PrepareEncryptedVolumeRequest {
                            sandbox_id,
                            volume_name: "snapshot".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "ReleaseEncryptedVolume",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .release_encrypted_volume(root(ReleaseEncryptedVolumeRequest {
                            sandbox_id,
                            volume_name: "snapshot".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
    ]
}

/// Startup RPCs that wait, bounded, for cleanup or reset to release the sandbox.
/// Every RPC that waits for a shared claim through `run_owned_sandbox_work`,
/// `wait_for_sandbox_work` or `wait_for_resume_work`.
fn waiting_work_rpcs() -> [Case; 10] {
    [
        Case {
            rpc: "Allocate",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .allocate(root(AllocateRequest {
                            sandbox_id,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(
                tonic::Code::FailedPrecondition,
                "execution identity is required",
            ),
        },
        Case {
            rpc: "PrepareSandbox",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .prepare_sandbox(root(PrepareSandboxRequest {
                            sandbox_id,
                            runtime: "invalid-runtime".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::InvalidArgument, UNSUPPORTED_RUNTIME),
        },
        Case {
            rpc: "LaunchSandbox",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .launch_sandbox(root(LaunchSandboxRequest {
                            sandbox_id,
                            runtime: "invalid-runtime".into(),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::InvalidArgument, UNSUPPORTED_RUNTIME),
        },
        Case {
            rpc: "Launch",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .launch(root(LaunchRequest {
                            sandbox_id,
                            program: NET_GATEWAY_SVC_BIN.into(),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "RestoreVmState",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .restore_vm_state(root(crate::proto::RestoreVmStateRequest {
                            sandbox_id,
                            execution_fence: Some(crate::proto::ExecutionFence {
                                execution_id: "018e390d-4dd8-7000-8000-000000000002".into(),
                                ..Default::default()
                            }),
                            artifacts: crate::snapshot_request::tests::artifacts(
                                "/vmstate".into(),
                                "/memory".into(),
                            ),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "CaptureVmState",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .capture_vm_state(root(crate::proto::CaptureVmStateRequest {
                            sandbox_id,
                            execution_fence: Some(crate::proto::ExecutionFence {
                                execution_id: "018e390d-4dd8-7000-8000-000000000002".into(),
                                ..Default::default()
                            }),
                            artifacts: crate::snapshot_request::tests::artifacts(
                                "/vmstate".into(),
                                "/memory".into(),
                            ),
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "PauseSandbox",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .pause_sandbox(root(PauseSandboxRequest {
                            sandbox_id,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "ResumeSandbox",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .resume_sandbox(root(ResumeSandboxRequest {
                            sandbox_id,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "RequestGuestShutdown",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .request_guest_shutdown(root(crate::proto::RequestGuestShutdownRequest {
                            sandbox_id,
                            execution_fence: Some(crate::proto::ExecutionFence {
                                execution_id: "018e390d-4dd8-7000-8000-000000000002".into(),
                                ..Default::default()
                            }),
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
        Case {
            rpc: "StopProcess",
            call: |service, sandbox_id| {
                Box::pin(async move {
                    service
                        .stop_process(root(StopProcessRequest {
                            sandbox_id,
                            signal: libc::SIGTERM as u32,
                            ..Default::default()
                        }))
                        .await
                        .map(drop)
                })
            },
            admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
        },
    ]
}

/// Release owns the sandbox exclusively and refuses any concurrent claim.
fn release() -> Case {
    Case {
        rpc: "Release",
        call: |service, sandbox_id| {
            Box::pin(async move {
                service
                    .release(root(ReleaseRequest {
                        sandbox_id,
                        ..Default::default()
                    }))
                    .await
                    .map(drop)
            })
        },
        admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
    }
}

/// Artifact deletion and attempt-disk commit and discard also own the sandbox
/// exclusively, but once admitted they stat paths under the fixed cache root,
/// so only their refusal runs here.
fn artifact_deletion_rpcs() -> [(&'static str, Rpc); 4] {
    [
        ("DiscardAttemptDisk", |service, sandbox_id| {
            Box::pin(async move {
                service
                    .discard_attempt_disk(root(crate::proto::DiscardAttemptDiskRequest {
                        sandbox_id,
                        attempt_id: "0193d1f4-6a2b-7c3d-8e4f-000000000001".into(),
                        execution_fence: Some(Default::default()),
                    }))
                    .await
                    .map(drop)
            })
        }),
        ("CommitAttemptDisk", |service, sandbox_id| {
            Box::pin(async move {
                service
                    .commit_attempt_disk(root(crate::proto::CommitAttemptDiskRequest {
                        sandbox_id,
                        attempt_id: "0193d1f4-6a2b-7c3d-8e4f-000000000001".into(),
                        execution_fence: None,
                    }))
                    .await
                    .map(drop)
            })
        }),
        ("DeleteBtrfsSnapshot", |service, sandbox_id| {
            Box::pin(async move {
                service
                    .delete_btrfs_snapshot(root(DeleteBtrfsSnapshotRequest {
                        sandbox_id,
                        snapshot_name: "d-1m-20260922T120000Z".into(),
                    }))
                    .await
                    .map(drop)
            })
        }),
        ("DeleteCacheArtifact", |service, sandbox_id| {
            Box::pin(async move {
                service
                    .delete_cache_artifact(root(DeleteCacheArtifactRequest {
                        local_path: format!(
                            "{CACHE_DIR}/{sandbox_id}/snapshots/.suspend-gc-pending-{sandbox_id}"
                        ),
                    }))
                    .await
                    .map(drop)
            })
        }),
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn shared_work_rpcs_refuse_cleanup_or_reset_and_overlap_startup_work() {
    for case in immediate_work_rpcs() {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();

        let owner = Holder::CleanupOrReset.claim(&service, &sandbox_id);
        let context = format!("{} during cleanup or reset", case.rpc);
        assert_refused(
            case.run(&service, &sandbox_id).await,
            WORK_REFUSED,
            &context,
        );
        drop(owner);
        assert_unowned(&service, &sandbox_id, &context);

        let startup = Holder::StartupWork.claim(&service, &sandbox_id);
        let context = format!("{} during startup work", case.rpc);
        case.assert_admitted(case.run(&service, &sandbox_id).await, &sandbox_id, &context);
        assert!(
            service
                .pool
                .try_claim_sandbox_mutation(&sandbox_id)
                .is_none(),
            "{context}: the in-flight startup share must survive"
        );
        drop(startup);
        assert_unowned(&service, &sandbox_id, &context);
    }
}

#[tokio::test(start_paused = true)]
async fn clone_refuses_either_owned_sandbox_without_retaining_the_other() {
    let service = service_for_unit_tests().await;
    let mut ids = [SandboxId::new().to_string(), SandboxId::new().to_string()];
    ids.sort();
    let [low, high] = ids;
    let clone = |donor: &str, target: &str| {
        service.clone_sandbox_into_prepared_root(root(CloneSandboxRequest {
            donor_sandbox_id: donor.to_owned(),
            new_sandbox_id: target.to_owned(),
            template: "seed".into(),
            prepared_destination: Some(crate::proto::CloneDirectoryIdentity {
                device: 1,
                inode: 1,
            }),
        }))
    };
    // Claims are taken in id order, so cover a refusal of the first and of
    // the second claim from both clone directions.
    for (donor, target) in [(&low, &high), (&high, &low)] {
        for (owned, other) in [(donor, target), (target, donor)] {
            // Holding the owned sandbox's cgroup gate stops any clone that
            // gets past both claims before it opens the clone tree. That is
            // the in-flight launch below, and a barrier for a regressed
            // refusal here.
            let launch_gate = service
                .sandbox_cgroup_gate_lock(owned)
                .await
                .read_owned()
                .await;
            let context = format!("clone {donor} -> {target} with {owned} in cleanup");
            let owner = Holder::CleanupOrReset.claim(&service, owned);
            assert_refused(clone(donor, target).await.map(drop), WORK_REFUSED, &context);
            assert_unowned(&service, other, &context);
            drop(owner);

            // A donor or target with in-flight startup work may still clone.
            let context = format!("clone {donor} -> {target} with {owned} launching");
            let startup = Holder::StartupWork.claim(&service, owned);
            let error = clone(donor, target).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable, "{context}");
            assert_eq!(
                error.message(),
                "clone lifecycle ownership is busy",
                "{context}"
            );
            drop(launch_gate);
            assert!(service.pool.try_claim_sandbox_mutation(owned).is_none());
            assert_unowned(&service, other, &context);
            drop(startup);
            assert_unowned(&service, owned, &context);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn exclusive_rpcs_refuse_any_claim_and_release_ownership_when_done() {
    let case = release();
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    for holder in [Holder::StartupWork, Holder::CleanupOrReset] {
        let context = format!("{} during {holder:?}", case.rpc);
        let owner = holder.claim(&service, &sandbox_id);
        assert_refused(
            case.run(&service, &sandbox_id).await,
            MUTATION_REFUSED,
            &context,
        );
        drop(owner);
        assert_unowned(&service, &sandbox_id, &context);
    }
    let context = format!("{} uncontended", case.rpc);
    case.assert_admitted(case.run(&service, &sandbox_id).await, &sandbox_id, &context);
    assert_unowned(&service, &sandbox_id, &context);

    // filesystem_work::tests pins their refusal of shared host work.
    for (rpc, call) in artifact_deletion_rpcs() {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let context = format!("{rpc} during cleanup or reset");
        let owner = Holder::CleanupOrReset.claim(&service, &sandbox_id);
        assert_refused(
            call(service.clone(), sandbox_id.clone()).await,
            MUTATION_REFUSED,
            &context,
        );
        drop(owner);
        assert_unowned(&service, &sandbox_id, &context);
    }
}

#[tokio::test(start_paused = true)]
async fn startup_rpcs_time_out_behind_cleanup_without_taking_ownership() {
    for case in waiting_work_rpcs() {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let owner = Holder::CleanupOrReset.claim(&service, &sandbox_id);
        let context = format!("{} behind cleanup or reset", case.rpc);
        let result = case.run(&service, &sandbox_id).await;
        // Cleanup or reset may have changed the VM, so the waiter's caller
        // must not keep the state it had before asking.
        assert!(
            !result
                .as_ref()
                .is_err_and(pplx_space_common_grpc::is_refused_before_start),
            "{context}: {result:?}"
        );
        assert_refused(result, WORK_WAIT_TIMED_OUT, &context);
        drop(owner);
        assert_unowned(&service, &sandbox_id, &context);
    }
}

/// Behind artifact work for the whole wait, ResumeSandbox is refused before
/// start and behind artifact work, with the refused-work retry hint: it
/// never reached the VM, and nothing else changed it. Every other RPC sharing
/// the wait keeps the plain refusal, since its callers retry differently on
/// the mark.
#[tokio::test(start_paused = true)]
async fn only_resume_is_refused_before_start_behind_artifact_work() {
    for case in waiting_work_rpcs() {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let (release, artifact_work) = park_artifact_work(&service, &sandbox_id).await;
        let context = format!("{} behind artifact work", case.rpc);
        let result = case.run(&service, &sandbox_id).await;
        let marked = result
            .as_ref()
            .is_err_and(pplx_space_common_grpc::is_refused_before_start);
        let resume = case.rpc == "ResumeSandbox";
        assert_eq!(
            (marked, refused_behind_artifact_work(&result)),
            (resume, resume),
            "{context}: {result:?}"
        );
        if marked {
            assert_eq!(
                result
                    .as_ref()
                    .err()
                    .and_then(pplx_space_common_grpc::retry_after),
                Some(SANDBOX_WORK_REFUSED_RETRY_AFTER),
                "{context}"
            );
            assert_refused(result, ARTIFACT_WAIT_TIMED_OUT, &context);
        } else {
            assert_refused(result, WORK_WAIT_TIMED_OUT, &context);
        }
        release.send(()).unwrap();
        artifact_work.await.unwrap().unwrap();
        assert_unowned(&service, &sandbox_id, &context);
    }
}

/// Two resumes wait on one sandbox behind artifact work. Each is refused
/// before start, and so is one left waiting after the other is dropped: the
/// watch lasts until the last waiter's ends, not the first's.
#[tokio::test(start_paused = true)]
async fn every_resume_waiting_behind_artifact_work_is_refused_before_start() {
    for drop_one in [false, true] {
        let case = case("ResumeSandbox");
        let context = format!("two resumes, one dropped: {drop_one}");
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let (release, artifact_work) = park_artifact_work(&service, &sandbox_id).await;
        let mut first = Box::pin(case.run(&service, &sandbox_id));
        let mut second = Box::pin(case.run(&service, &sandbox_id));
        assert!(futures_util::poll!(&mut first).is_pending(), "{context}");
        assert!(futures_util::poll!(&mut second).is_pending(), "{context}");
        let results = if drop_one {
            drop(first);
            vec![second.await]
        } else {
            let (first, second) = tokio::join!(first, second);
            vec![first, second]
        };
        for result in results {
            assert!(
                refused_behind_artifact_work(&result),
                "{context}: {result:?}"
            );
            assert_refused(result, ARTIFACT_WAIT_TIMED_OUT, &context);
        }
        release.send(()).unwrap();
        artifact_work.await.unwrap().unwrap();
        assert_unowned(&service, &sandbox_id, &context);
    }
}

/// Node-manager shuts down while a resume waits behind artifact work: the
/// answer is the shutdown refusal, unmarked, since the resume's caller will
/// not find this node-manager to retry against.
#[tokio::test(start_paused = true)]
async fn a_resume_waiting_behind_artifact_work_at_shutdown_is_not_marked() {
    let case = case("ResumeSandbox");
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let (release, artifact_work) = park_artifact_work(&service, &sandbox_id).await;
    let mut call = Box::pin(case.run(&service, &sandbox_id));
    assert!(futures_util::poll!(&mut call).is_pending());
    service.pool.shutdown_token.cancel();
    let result = call.await;
    assert!(
        !result
            .as_ref()
            .is_err_and(pplx_space_common_grpc::is_refused_before_start),
        "{result:?}"
    );
    assert_refused(result, "node manager is shutting down", "ResumeSandbox");
    release.send(()).unwrap();
    artifact_work.await.unwrap().unwrap();
    assert_unowned(&service, &sandbox_id, "ResumeSandbox");
}

/// Whether `result` is the refusal that lets the resume's caller keep the
/// state it had before asking. It requires the generic refused-before-start
/// mark too, so a result without that mark is never it.
fn refused_behind_artifact_work(result: &Result<(), Status>) -> bool {
    result.as_ref().is_err_and(|status| {
        pplx_space_node_mgr_client::ResumeRefusedBehindArtifactWork::from_status(status).is_some()
    })
}

/// Artifact work admitted through [`NodeManagerService::run_artifact_mutation`]
/// and parked holding its claim until the returned sender sends.
async fn park_artifact_work(
    service: &NodeManagerService,
    sandbox_id: &str,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), Status>>,
) {
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let work = tokio::spawn({
        let service = service.clone();
        let sandbox_id = sandbox_id.to_owned();
        async move {
            service
                .run_artifact_mutation(&sandbox_id, |_| async move {
                    started.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
                .await
        }
    });
    running.await.unwrap();
    (release, work)
}

/// Another holder, exclusive or shared, takes and releases the claim between
/// two of the resume's attempts, with artifact work on either side: the
/// resume never saw it hold the claim, but it held it during the wait and
/// may have changed the VM, so the refusal is not marked.
#[tokio::test(start_paused = true)]
async fn resume_behind_artifact_work_is_not_marked_after_another_holder_came_and_went() {
    for between in [Holder::CleanupOrReset, Holder::StartupWork] {
        let case = case("ResumeSandbox");
        let context = format!("ResumeSandbox with {between:?} between artifact work");
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let first = Holder::ArtifactWork.claim(&service, &sandbox_id);
        let mut call = Box::pin(case.run(&service, &sandbox_id));
        assert!(futures_util::poll!(&mut call).is_pending(), "{context}");
        drop(first);
        drop(between.claim(&service, &sandbox_id));
        let second = Holder::ArtifactWork.claim(&service, &sandbox_id);
        let result = call.await;
        assert!(
            !result
                .as_ref()
                .is_err_and(pplx_space_common_grpc::is_refused_before_start),
            "{context}: {result:?}"
        );
        assert_refused(result, WORK_WAIT_TIMED_OUT, &context);
        drop(second);
        assert_unowned(&service, &sandbox_id, &context);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn startup_rpcs_overlap_startup_work_and_proceed_once_cleanup_releases() {
    // startup_rpc_admission_shares_work_and_waits_for_cleanup pins both halves
    // for PrepareSandbox and LoadSnapshot.
    for case in waiting_work_rpcs()
        .into_iter()
        .filter(|case| !matches!(case.rpc, "PrepareSandbox" | "RestoreVmState"))
    {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();

        let startup = Holder::StartupWork.claim(&service, &sandbox_id);
        let context = format!("{} during startup work", case.rpc);
        case.assert_admitted(case.run(&service, &sandbox_id).await, &sandbox_id, &context);
        assert!(
            service
                .pool
                .try_claim_sandbox_mutation(&sandbox_id)
                .is_none()
        );
        drop(startup);
        assert_unowned(&service, &sandbox_id, &context);

        let owner = Holder::CleanupOrReset.claim(&service, &sandbox_id);
        let context = format!("{} after cleanup or reset", case.rpc);
        let mut call = Box::pin(case.run(&service, &sandbox_id));
        assert!(
            futures_util::poll!(&mut call).is_pending(),
            "{context}: must wait rather than refuse"
        );
        drop(owner);
        case.assert_admitted(call.await, &sandbox_id, &context);
        assert_unowned(&service, &sandbox_id, &context);
    }
}

/// A regression that admits an overlapping RPC into the parked call's cgroup
/// gate deadlocks instead of failing, so every call in that test is bounded.
async fn returns<T>(call: impl std::future::Future<Output = T>, context: &str) -> T {
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap_or_else(|_| {
            panic!("{context}: did not return within 5 s; deadlocked on the parked call?")
        })
}

fn case(rpc: &str) -> Case {
    waiting_work_rpcs()
        .into_iter()
        .chain([release()])
        .find(|case| case.rpc == rpc)
        .unwrap_or_else(|| panic!("no case for {rpc}"))
}

/// Parks one startup RPC inside its resource-family gate, where it already
/// holds its shared sandbox claim, then issues the overlapping calls a
/// concurrent activation or restore makes.
#[tokio::test(flavor = "current_thread")]
async fn in_flight_launch_or_snapshot_load_admits_concurrent_startup_rpcs() {
    enum Family {
        Vm,
        Sidecar,
    }
    // The table's Launch starts the network gateway sidecar.
    let gateway = case("Launch");
    let spaced_host = Case {
        rpc: "Launch(spaced-host)",
        call: |service, sandbox_id| {
            Box::pin(async move {
                service
                    .launch(root(LaunchRequest {
                        sandbox_id,
                        program: SPACED_HOST_SVC_BIN.into(),
                        ..Default::default()
                    }))
                    .await
                    .map(drop)
            })
        },
        admitted: Admitted(tonic::Code::FailedPrecondition, NO_EXECUTION),
    };
    let prepare = case("PrepareSandbox");
    let load = case("RestoreVmState");
    let release = release();

    for (in_flight, family, overlapping) in [
        // Prepare and snapshot load overlap a gateway launch during activation.
        (&gateway, Family::Sidecar, vec![&prepare, &load]),
        // Sidecar launches overlap snapshot load during restore.
        (&load, Family::Vm, vec![&prepare, &spaced_host, &gateway]),
    ] {
        let service = service_for_unit_tests().await;
        let sandbox_id = SandboxId::new().to_string();
        let family_locks = match family {
            Family::Vm => &service.sandbox_vm_cgroup_locks,
            Family::Sidecar => &service.sandbox_sidecar_cgroup_locks,
        };
        let parked = NodeManagerService::sandbox_cgroup_family_lock(family_locks, &sandbox_id)
            .await
            .lock_owned()
            .await;
        let mut first = Box::pin(in_flight.run(&service, &sandbox_id));
        assert!(
            futures_util::poll!(&mut first).is_pending(),
            "{}",
            in_flight.rpc
        );

        for case in overlapping {
            let context = format!("{} during {}", case.rpc, in_flight.rpc);
            let result = returns(case.run(&service, &sandbox_id), &context).await;
            case.assert_admitted(result, &sandbox_id, &context);
        }
        let context = format!("Release during {}", in_flight.rpc);
        let result = returns(release.run(&service, &sandbox_id), &context).await;
        assert_refused(result, MUTATION_REFUSED, &context);
        assert!(
            futures_util::poll!(&mut first).is_pending(),
            "{}",
            in_flight.rpc
        );

        drop(parked);
        let context = format!("{} after its gate opened", in_flight.rpc);
        in_flight.assert_admitted(returns(first, &context).await, &sandbox_id, &context);
        assert_unowned(&service, &sandbox_id, in_flight.rpc);
    }
}
