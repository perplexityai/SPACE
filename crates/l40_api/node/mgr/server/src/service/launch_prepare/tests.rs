use pplx_space_sandbox_model::SandboxId;

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, RuntimeKind};

use super::{
    parse_runtime_request, prepare_sandbox_allocation, prepare_sandbox_cache_paths,
    prepare_sandbox_owned_paths,
};
use crate::disk_admission::DiskAllocationOperation;

#[test]
fn oversized_rootfs_resize_is_rejected_before_touching_disk() {
    let directory = tempfile::tempdir().unwrap();
    let rootfs = directory.path().join("rootfs.ext4");
    std::fs::write(&rootfs, b"unchanged").unwrap();
    for mib in [0, 128 * 1024 + 1, u32::MAX] {
        let error = super::resize_guest_disk(
            rootfs.to_str().unwrap(),
            mib,
            pplx_space_execution_spec::guest_image::GuestDiskLayout::Ext4Filesystem,
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(std::fs::read(&rootfs).unwrap(), b"unchanged");
    }
}

// Where this user cannot attach a loop device, as in CI's unprivileged step,
// which has no /dev/loop-control, the image grows only when the resize works
// on the file itself and never presents the guest image to the host as a
// block device.
#[cfg(target_os = "linux")]
#[test]
fn ext4_rootfs_grows_without_a_block_device() {
    if !pplx_space_test_env::unprivileged_or_skip("grow a rootfs without attaching a loop device") {
        return;
    }
    const MIB: u64 = 1024 * 1024;
    let timeout = std::time::Duration::from_secs(60);
    let directory = tempfile::tempdir().unwrap();
    let rootfs = directory.path().join("rootfs.ext4");
    std::fs::File::create(&rootfs)
        .unwrap()
        .set_len(64 * MIB)
        .unwrap();
    let (_, mkfs) = pplx_space_test_env::run_command(
        std::process::Command::new("mkfs.ext4")
            .args(["-F", "-q"])
            .arg(&rootfs),
        timeout,
    )
    .unwrap();
    assert!(mkfs.status.success(), "mkfs.ext4: {mkfs:?}");

    super::resize_guest_disk(
        rootfs.to_str().unwrap(),
        128,
        pplx_space_execution_spec::guest_image::GuestDiskLayout::Ext4Filesystem,
    )
    .unwrap();

    assert_eq!(std::fs::metadata(&rootfs).unwrap().len(), 128 * MIB);
    let (_, superblock) = pplx_space_test_env::run_command(
        std::process::Command::new("dumpe2fs")
            .arg("-h")
            .arg(&rootfs),
        timeout,
    )
    .unwrap();
    assert!(superblock.status.success(), "dumpe2fs: {superblock:?}");
    let superblock = String::from_utf8_lossy(&superblock.stdout);
    let field = |name: &str| -> u64 {
        superblock
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or_else(|| panic!("{name} missing from dumpe2fs output"))
    };
    assert_eq!(field("Block count:") * field("Block size:"), 128 * MIB);
}

#[test]
fn materialized_rootfs_policy_counts_sparse_logical_size() {
    let directory = tempfile::tempdir().unwrap();
    let rootfs = directory.path().join("rootfs.ext4");
    let file = std::fs::File::create(&rootfs).unwrap();
    for (size, accepted) in [
        (0, false),
        (1, true),
        (128_u64 * 1024 * 1024 * 1024 + 1, false),
    ] {
        file.set_len(size).unwrap();
        assert_eq!(
            super::validate_materialized_rootfs(&rootfs).is_ok(),
            accepted
        );
    }
}

/// A retry of a template prepare whose first run already cloned the rootfs
/// reuses it, so the `Warning` band must not refuse it as a new placement.
#[test]
fn template_prepare_over_an_existing_rootfs_is_not_a_new_placement() {
    let directory = tempfile::tempdir().unwrap();
    let rootfs = directory.path().join("rootfs.ext4");
    assert_eq!(
        prepare_sandbox_allocation(true, &rootfs),
        DiskAllocationOperation::PrepareSandbox
    );
    assert_eq!(
        prepare_sandbox_allocation(false, &rootfs),
        DiskAllocationOperation::PrepareRetainedSandbox
    );
    std::fs::write(&rootfs, b"cloned").unwrap();
    for has_template in [true, false] {
        assert_eq!(
            prepare_sandbox_allocation(has_template, &rootfs),
            DiskAllocationOperation::PrepareRetainedSandbox
        );
    }
}

async fn allocated_service() -> (super::NodeManagerService, crate::net::SlotInfo) {
    let service = crate::service::tests::service_tests::service_for_unit_tests().await;
    service.pool.set_all_slots_ready_for_test();
    let id = SandboxId::new().to_string();
    let lease = service
        .pool
        .allocate(
            &id,
            None,
            Some(crate::slot_pool::NewLeaseMemoryReservation {
                memory_reservation_mib: 8320,
            }),
        )
        .await
        .unwrap();
    (service, lease)
}

#[tokio::test]
async fn cancelled_preparation_retains_exclusion_capacity_and_disk_accounting() {
    use crate::lifecycle_limiter::LifecycleMethod;
    for fail in [false, true] {
        let (service, lease) = allocated_service().await;
        let permit = service
            .lifecycle_limiter
            .acquire(LifecycleMethod::PrepareSandbox)
            .await
            .unwrap();
        let ownership = service
            .acquire_preparation_ownership(&lease.sandbox_id, lease.sandbox_uid, permit)
            .await
            .unwrap();
        // Cold startup starts the gateway while preparation still owns the VM
        // filesystem. Sidecars must progress, but destructive work must wait.
        let sidecar = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            service.lock_sandbox_sidecar_cgroup_launch(&lease.sandbox_id),
        )
        .await
        .expect("gateway launch must overlap preparation");
        drop(sidecar);
        let reservation = service.disk_admission.restore_reservation(
            crate::disk_admission::DiskAllocationOperation::PrepareSandbox,
            Some(4096),
        );
        let reserved = service.disk_admission.pending_reservation_bytes();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = service.clone();
        let sandbox_id = lease.sandbox_id.clone();
        let waiter = tokio::spawn(async move {
            let owned = worker.clone();
            worker
                .run_owned_sandbox_work(&sandbox_id, async move {
                    owned
                        .run_owned_preparation(ownership, Some(reservation), move || {
                            entered_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                            if fail {
                                Err(tonic::Status::internal("partial preparation failed"))
                            } else {
                                Ok(())
                            }
                        })
                        .await
                })
                .await
        });
        entered_rx.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        let gate = service.sandbox_cgroup_gate_lock(&lease.sandbox_id).await;
        assert!(
            gate.try_write().is_err(),
            "cleanup must wait for host mutation"
        );
        assert_eq!(
            service
                .lifecycle_limiter
                .snapshot(LifecycleMethod::PrepareSandbox)
                .0,
            1
        );
        assert_eq!(service.disk_admission.pending_reservation_bytes(), reserved);
        assert!(service.claim_sandbox_mutation(&lease.sandbox_id).is_err());
        service.device_op_tasks.close();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                service.device_op_tasks.wait()
            )
            .await
            .is_err()
        );
        release_tx.send(()).unwrap();
        service.device_op_tasks.wait().await;
        drop(service.claim_sandbox_mutation(&lease.sandbox_id).unwrap());
        drop(gate.try_write().unwrap());
        assert_eq!(
            service
                .lifecycle_limiter
                .snapshot(LifecycleMethod::PrepareSandbox)
                .0,
            0
        );
        assert_eq!(service.disk_admission.pending_reservation_bytes(), 0);
    }
}

#[tokio::test]
async fn preparation_rechecks_lease_after_waiting_for_cleanup_ownership() {
    let (service, lease) = allocated_service().await;
    let gate = service.lock_sandbox_cgroups(&lease.sandbox_id).await;
    let permit = service
        .lifecycle_limiter
        .acquire(crate::lifecycle_limiter::LifecycleMethod::PrepareSandbox)
        .await
        .unwrap();
    let mut prepare = Box::pin(service.acquire_preparation_ownership(
        &lease.sandbox_id,
        lease.sandbox_uid,
        permit,
    ));
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(prepare.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    service.pool.release(&lease.sandbox_id).unwrap();
    drop(gate);
    let error = prepare.await.err().expect("released lease cannot prepare");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

#[rstest::rstest]
#[case("019e31ec-5633-7111-b27c-1b6ac5cb170a")]
#[case("019e31ec56337111b27c1b6ac5cb170a")]
fn prepared_rootfs_paths_share_the_canonical_sandbox_cache(#[case] sandbox_id: &str) {
    let paths = prepare_sandbox_cache_paths(sandbox_id);
    let expected = "/space/cache/firecracker/sandboxes/019e31ec-5633-7111-b27c-1b6ac5cb170a";

    assert_eq!(paths.sandbox_dir, expected);
    assert_eq!(paths.instance_dir, format!("{expected}/instance"));
    assert_eq!(paths.rootfs, format!("{expected}/instance/rootfs.ext4"));
    assert_eq!(paths.snapshots_dir, format!("{expected}/snapshots"));
}

#[test]
fn prepare_sandbox_owned_paths_excludes_sidecar_run_dir() {
    let run_dir = "/space/run/sandboxes/sandbox-a";
    let paths = prepare_sandbox_owned_paths(
        "/space/cache/sandbox-a",
        "/space/cache/sandbox-a/instance/rootfs.ext4",
        "/space/run/sandboxes/sandbox-a/vm-config.json",
    );

    assert!(
        !paths.contains(&run_dir),
        "PrepareSandbox must not chown the sidecar run dir away from its service group"
    );
}

#[test]
fn runtime_request_keeps_structured_execution_metadata() {
    let execution = ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]);
    let wire = (&execution).into();
    let (runtime, requested) = parse_runtime_request("firecracker", Some(&wire)).unwrap();

    assert_eq!(runtime, RuntimeKind::Firecracker);
    assert_eq!(requested.unwrap(), execution);
}

#[test]
fn runtime_request_rejects_partial_execution_metadata() {
    let wire = pplx_space_execution_common::proto::ExecutionMetadata {
        runtime: None,
        guest: None,
        state_format: None,
        components: vec![],
        environment: None,
    };
    let error = parse_runtime_request("firecracker", Some(&wire)).unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

/// An allocated sandbox with a bound execution, plus a second sandbox whose
/// execution is bound but which holds no lease. Host work is refused, so a
/// request that passes validation ends with `Cancelled` at its first host step.
struct AdmittedSandbox {
    service: super::NodeManagerService,
    lease: crate::net::SlotInfo,
    fence: crate::proto::ExecutionFence,
    unallocated_id: String,
    unallocated_fence: crate::proto::ExecutionFence,
    _runtime: tempfile::TempDir,
}

impl AdmittedSandbox {
    async fn new() -> Self {
        use crate::service::tests::service_tests::{
            allocate_test_lease, bind_test_execution, installed_runtime, refuse_host_work,
            service_for_unit_tests,
        };

        let (runtime, runtime_paths) = installed_runtime();
        let mut service = service_for_unit_tests().await;
        service.runtime_paths = runtime_paths;
        // These tests own request/lease validation, not E0 byte qualification.
        // Inject the synthetic external inventory before refusing host work.
        let inventory =
            pplx_space_node_runtime_core::runtime_inventory::RuntimeInventory::discover(
                [
                    pplx_space_node_runtime_core::runtime_inventory::RuntimeInstallationRoot::new(
                        RuntimeKind::Firecracker,
                        &service.runtime_paths.vendor,
                    ),
                ],
                &service.runtime_paths.assets,
                &service.runtime_paths.kernels,
            )
            .unwrap();
        service
            .runtime_inventory
            .store(Some(std::sync::Arc::new(inventory)));
        refuse_host_work(&mut service).await;
        let id = SandboxId::new().to_string();
        let fence = bind_test_execution(&service, &id);
        let lease = allocate_test_lease(&service, &id);
        let unallocated_id = SandboxId::new().to_string();
        let unallocated_fence = bind_test_execution(&service, &unallocated_id);
        Self {
            service,
            lease,
            fence,
            unallocated_id,
            unallocated_fence,
            _runtime: runtime,
        }
    }

    /// Records what a refused request disturbed: the lease must stay exactly as
    /// allocated and its lifecycle admission must be returned. A leaked permit
    /// breaks the table, since it would starve the remaining rows.
    fn record_disturbance(
        &self,
        case: &str,
        method: crate::lifecycle_limiter::LifecycleMethod,
        mismatches: &mut Vec<String>,
    ) -> std::ops::ControlFlow<()> {
        let current = self.service.pool.get(&self.lease.sandbox_id).unwrap();
        let expected = (
            self.lease.slot,
            self.lease.generation,
            self.lease.sandbox_uid,
            None,
        );
        if current
            .as_ref()
            .map(|lease| (lease.slot, lease.generation, lease.sandbox_uid, lease.pid))
            != Some(expected)
        {
            mismatches.push(format!("{case}: lease changed to {current:?}"));
        }
        if self.service.lifecycle_limiter.snapshot(method) != (0, 0) {
            mismatches.push(format!("{case}: refusal leaked its lifecycle permit"));
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// The signal that a request passed validation and reached its first blocking
/// host step, which `refuse_host_work` refuses.
const HOST_WORK_REFUSED: (tonic::Code, &str) = (tonic::Code::Cancelled, "artifact work cancelled");

// Every invalid case is refused before the jail is inspected or rebuilt. The
// valid request shows where validation ends: the jail-ownership probe.
#[tokio::test]
async fn launch_sandbox_refuses_invalid_requests_before_touching_the_jail() {
    use crate::service::tests::service_tests::{refusal_mismatch, root_request, stale_test_fence};
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    use pplx_space_node_runtime_core::runtime_inventory::RuntimeInventoryError;
    use tonic::Code;

    let admitted = AdmittedSandbox::new().await;
    let id = admitted.lease.sandbox_id.clone();
    let uid = admitted.lease.sandbox_uid;
    let valid = crate::proto::LaunchSandboxRequest {
        sandbox_id: id.clone(),
        uid,
        gid: uid,
        runtime: "firecracker".into(),
        execution_selection_mode: Mode::NewColdBoot.into(),
        execution_fence: Some(admitted.fence.clone()),
        ..Default::default()
    };
    let unsupported_runtime = "unsupported-runtime"
        .parse::<RuntimeKind>()
        .unwrap_err()
        .to_string();
    let missing_execution = RuntimeInventoryError::MissingRequestedExecution(
        pplx_space_node_runtime_core::runtime_inventory::ExecutionSelectionMode::ExistingColdBoot,
    )
    .to_string();
    let cases = [
        (
            "rootfs device of another sandbox",
            crate::proto::LaunchSandboxRequest {
                rootfs_block_device_path: Some(format!("/dev/mapper/sbxroot-{}", SandboxId::new())),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "path does not belong to this sandbox",
        ),
        (
            "unsupported runtime",
            crate::proto::LaunchSandboxRequest {
                runtime: "unsupported-runtime".into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            unsupported_runtime.as_str(),
        ),
        (
            "unspecified selection mode",
            crate::proto::LaunchSandboxRequest {
                execution_selection_mode: Mode::Unspecified.into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "execution_selection_mode is required",
        ),
        (
            "restore flag on a cold boot",
            crate::proto::LaunchSandboxRequest {
                snapshot_restore: true,
                ..valid.clone()
            },
            Code::InvalidArgument,
            "snapshot_restore and execution_selection_mode disagree",
        ),
        (
            "restore mode without the restore flag",
            crate::proto::LaunchSandboxRequest {
                execution_selection_mode: Mode::PersistedStateRestore.into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "snapshot_restore and execution_selection_mode disagree",
        ),
        (
            "existing cold boot without its recorded execution",
            crate::proto::LaunchSandboxRequest {
                execution_selection_mode: Mode::ExistingColdBoot.into(),
                ..valid.clone()
            },
            Code::FailedPrecondition,
            missing_execution.as_str(),
        ),
        (
            "superseded execution",
            crate::proto::LaunchSandboxRequest {
                execution_fence: Some(stale_test_fence()),
                ..valid.clone()
            },
            Code::FailedPrecondition,
            "sandbox execution identity is missing or superseded",
        ),
        (
            "unallocated sandbox",
            crate::proto::LaunchSandboxRequest {
                sandbox_id: admitted.unallocated_id.clone(),
                execution_fence: Some(admitted.unallocated_fence.clone()),
                ..valid.clone()
            },
            Code::NotFound,
            "sandbox not allocated",
        ),
        (
            "uid of another slot",
            crate::proto::LaunchSandboxRequest {
                uid: uid + 1,
                gid: uid + 1,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "does not match allocated slot UID",
        ),
        (
            "gid differs from uid",
            crate::proto::LaunchSandboxRequest {
                gid: uid + 1,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "must match UID",
        ),
        (
            "valid request",
            valid.clone(),
            HOST_WORK_REFUSED.0,
            HOST_WORK_REFUSED.1,
        ),
    ];
    let mut mismatches = Vec::new();
    for (case, request, code, message) in cases {
        let outcome = admitted.service.launch_sandbox(root_request(request)).await;
        mismatches.extend(refusal_mismatch(case, outcome, code, message));
        if admitted
            .record_disturbance(
                case,
                crate::lifecycle_limiter::LifecycleMethod::LaunchSandbox,
                &mut mismatches,
            )
            .is_break()
        {
            break;
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

// The deepest case names a template without its resolved directory, which is
// refused before the managed template root or sandbox cache is inspected.
#[tokio::test]
async fn prepare_sandbox_refuses_invalid_requests_before_touching_the_cache() {
    use crate::service::tests::service_tests::{refusal_mismatch, root_request, stale_test_fence};
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    use pplx_space_node_runtime_core::runtime_inventory::RuntimeInventoryError;
    use pplx_space_template_model::TemplateName;
    use std::str::FromStr;
    use tonic::Code;

    let admitted = AdmittedSandbox::new().await;
    let id = admitted.lease.sandbox_id.clone();
    let uid = admitted.lease.sandbox_uid;
    let valid = crate::proto::PrepareSandboxRequest {
        sandbox_id: id.clone(),
        uid,
        runtime: "firecracker".into(),
        execution_selection_mode: Mode::NewColdBoot.into(),
        template: Some("base".into()),
        execution_fence: Some(admitted.fence.clone()),
        ..Default::default()
    };
    let foreign_metadata = serde_json::to_string(&SandboxArtifactMetadata::new(
        SandboxId::new(),
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]),
        TemplateName::parse("base").unwrap(),
        None,
    ))
    .unwrap();
    let rootfs_size = |mib| {
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(mib)
            .unwrap_err()
            .to_string()
    };
    let (empty_rootfs, oversized_rootfs) = (rootfs_size(0), rootfs_size(128 * 1024 + 1));
    let invalid_template = TemplateName::parse("../base").unwrap_err().to_string();
    let invalid_hash = ContentHash::from_str("not-a-digest")
        .unwrap_err()
        .to_string();
    let missing_execution = RuntimeInventoryError::MissingRequestedExecution(
        pplx_space_node_runtime_core::runtime_inventory::ExecutionSelectionMode::ExistingColdBoot,
    )
    .to_string();
    let cases = [
        (
            "empty rootfs",
            crate::proto::PrepareSandboxRequest {
                rootfs_size_mb: Some(0),
                ..valid.clone()
            },
            Code::InvalidArgument,
            empty_rootfs.as_str(),
        ),
        (
            "oversized rootfs",
            crate::proto::PrepareSandboxRequest {
                rootfs_size_mb: Some(128 * 1024 + 1),
                ..valid.clone()
            },
            Code::InvalidArgument,
            oversized_rootfs.as_str(),
        ),
        (
            "unspecified selection mode",
            crate::proto::PrepareSandboxRequest {
                execution_selection_mode: Mode::Unspecified.into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "execution_selection_mode is required",
        ),
        (
            "existing cold boot without its recorded execution",
            crate::proto::PrepareSandboxRequest {
                execution_selection_mode: Mode::ExistingColdBoot.into(),
                ..valid.clone()
            },
            Code::FailedPrecondition,
            missing_execution.as_str(),
        ),
        (
            "malformed metadata",
            crate::proto::PrepareSandboxRequest {
                metadata_json: "{".into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "invalid sandbox metadata: ",
        ),
        (
            "metadata of another sandbox",
            crate::proto::PrepareSandboxRequest {
                metadata_json: foreign_metadata.clone(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "sandbox metadata id does not match request",
        ),
        (
            "invalid artifact template",
            crate::proto::PrepareSandboxRequest {
                artifact_template: Some("../base".into()),
                ..valid.clone()
            },
            Code::InvalidArgument,
            invalid_template.as_str(),
        ),
        (
            "invalid content hash",
            crate::proto::PrepareSandboxRequest {
                content_hash: Some("not-a-digest".into()),
                ..valid.clone()
            },
            Code::InvalidArgument,
            invalid_hash.as_str(),
        ),
        (
            "unallocated sandbox",
            crate::proto::PrepareSandboxRequest {
                sandbox_id: admitted.unallocated_id.clone(),
                execution_fence: Some(admitted.unallocated_fence.clone()),
                ..valid.clone()
            },
            Code::NotFound,
            "sandbox not allocated",
        ),
        (
            "uid of another slot",
            crate::proto::PrepareSandboxRequest {
                uid: uid + 1,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "does not match allocated slot UID",
        ),
        (
            "uid outside the sandbox range",
            crate::proto::PrepareSandboxRequest {
                uid: 0,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "must be >=",
        ),
        (
            "superseded execution",
            crate::proto::PrepareSandboxRequest {
                execution_fence: Some(stale_test_fence()),
                ..valid.clone()
            },
            Code::FailedPrecondition,
            "sandbox execution identity is missing or superseded",
        ),
        (
            "template without its resolved directory",
            valid.clone(),
            Code::InvalidArgument,
            "template_dir is required",
        ),
    ];
    let mut mismatches = Vec::new();
    for (case, request, code, message) in cases {
        let outcome = admitted
            .service
            .prepare_sandbox(root_request(request))
            .await;
        mismatches.extend(refusal_mismatch(case, outcome, code, message));
        if admitted
            .record_disturbance(
                case,
                crate::lifecycle_limiter::LifecycleMethod::PrepareSandbox,
                &mut mismatches,
            )
            .is_break()
        {
            break;
        }
        if admitted.service.disk_admission.pending_reservation_bytes() != 0 {
            mismatches.push(format!("{case}: refusal leaked a disk reservation"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

// Sidecar launch is refused before its identity is resolved from the node's
// run directory and cgroups; the valid request shows that boundary. Only
// net-gateway is used once a lease exists: spaced-host would read the
// registered Firecracker PID from the run directory during validation.
#[tokio::test]
async fn sidecar_launch_refuses_invalid_requests_before_resolving_its_identity() {
    use crate::service::tests::service_tests::{refusal_mismatch, root_request, stale_test_fence};
    use pplx_space_host_layout::paths;
    use tonic::Code;

    let admitted = AdmittedSandbox::new().await;
    let id = admitted.lease.sandbox_id.clone();
    let uid = admitted.lease.sandbox_uid;
    let gateway_args = |socket: String, sandbox_id: Option<&str>| {
        let mut args = vec!["--socket".to_string(), socket];
        if let Some(sandbox_id) = sandbox_id {
            args.extend(["--sandbox-id".to_string(), sandbox_id.to_string()]);
        }
        args
    };
    let valid = crate::proto::LaunchRequest {
        sandbox_id: id.clone(),
        program: paths::NET_GATEWAY_SVC_BIN.into(),
        args: gateway_args(paths::net_gateway_control_socket(&id), Some(&id)),
        uid,
        gid: uid,
        execution_fence: Some(admitted.fence.clone()),
        ..Default::default()
    };
    let cases = [
        (
            "hex sandbox id that is not a UUID",
            crate::proto::LaunchRequest {
                sandbox_id: "deadbeef".into(),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "sandbox_id",
        ),
        (
            "program outside the allowlist",
            crate::proto::LaunchRequest {
                program: "/bin/sh".into(),
                ..valid.clone()
            },
            Code::PermissionDenied,
            "program '/bin/sh' not in allowed list",
        ),
        (
            "superseded execution",
            crate::proto::LaunchRequest {
                execution_fence: Some(stale_test_fence()),
                ..valid.clone()
            },
            Code::FailedPrecondition,
            "sandbox execution identity is missing or superseded",
        ),
        (
            "unallocated sandbox",
            crate::proto::LaunchRequest {
                sandbox_id: admitted.unallocated_id.clone(),
                execution_fence: Some(admitted.unallocated_fence.clone()),
                ..valid.clone()
            },
            Code::NotFound,
            "sandbox not allocated",
        ),
        (
            "uid of another slot",
            crate::proto::LaunchRequest {
                uid: uid + 1,
                gid: uid + 1,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "does not match allocated slot UID",
        ),
        (
            "gid differs from the allocated uid",
            crate::proto::LaunchRequest {
                gid: uid + 1,
                ..valid.clone()
            },
            Code::PermissionDenied,
            "must match UID",
        ),
        (
            "gateway socket of another sandbox",
            crate::proto::LaunchRequest {
                args: gateway_args(
                    paths::net_gateway_control_socket(&admitted.unallocated_id),
                    Some(&id),
                ),
                ..valid.clone()
            },
            Code::PermissionDenied,
            "launch --socket must be",
        ),
        (
            "gateway without its sandbox id",
            crate::proto::LaunchRequest {
                args: gateway_args(paths::net_gateway_control_socket(&id), None),
                ..valid.clone()
            },
            Code::InvalidArgument,
            "launch requires --sandbox-id <value>",
        ),
        (
            "valid request",
            valid.clone(),
            HOST_WORK_REFUSED.0,
            HOST_WORK_REFUSED.1,
        ),
    ];
    let mut mismatches = Vec::new();
    for (case, request, code, message) in cases {
        let outcome = admitted.service.launch(root_request(request)).await;
        mismatches.extend(refusal_mismatch(case, outcome, code, message));
        if admitted
            .record_disturbance(
                case,
                crate::lifecycle_limiter::LifecycleMethod::Launch,
                &mut mismatches,
            )
            .is_break()
        {
            break;
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[test]
fn instance_rootfs_opens_only_a_single_link_regular_file_without_following_links() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let elsewhere = root.join("elsewhere.ext4");
    std::fs::write(&elsewhere, b"other").unwrap();

    let instance = root.join("instance");
    std::fs::create_dir(&instance).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), b"rootfs").unwrap();
    let file = super::open_instance_rootfs(&instance).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 6);

    let linked_file = root.join("linked-file");
    std::fs::create_dir(&linked_file).unwrap();
    std::os::unix::fs::symlink(&elsewhere, linked_file.join("rootfs.ext4")).unwrap();
    super::open_instance_rootfs(&linked_file).unwrap_err();

    let linked_dir = root.join("linked-dir");
    std::os::unix::fs::symlink(&instance, &linked_dir).unwrap();
    super::open_instance_rootfs(&linked_dir).unwrap_err();

    let hard_linked = root.join("hard-linked");
    std::fs::create_dir(&hard_linked).unwrap();
    std::fs::hard_link(&elsewhere, hard_linked.join("rootfs.ext4")).unwrap();
    super::open_instance_rootfs(&hard_linked).unwrap_err();
}

#[test]
fn retained_instance_repair_grants_traversal_without_write_and_preserves_files() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let root = tempfile::tempdir().unwrap();
    let instance = root.path().join("instance");
    std::fs::create_dir(&instance).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), b"retained disk").unwrap();
    let before = std::fs::metadata(&instance).unwrap();
    std::fs::set_permissions(&instance, std::fs::Permissions::from_mode(0o700)).unwrap();
    // The publisher runs as root; this probe only mutates its own fixture.
    if !pplx_space_test_env::root_or_skip("repair the shared instance group") {
        return;
    }
    super::super::ensure_sandbox_instance_traversal(&instance).unwrap();
    let after = std::fs::metadata(&instance).unwrap();
    assert_eq!(after.mode() & 0o7777, 0o2710);
    assert_eq!(after.uid(), before.uid());
    assert_eq!(after.ino(), before.ino());
    assert_eq!(
        std::fs::read(instance.join("rootfs.ext4")).unwrap(),
        b"retained disk"
    );
    super::super::ensure_sandbox_instance_traversal(root.path().join("missing")).unwrap();
    let alias = root.path().join("alias");
    std::os::unix::fs::symlink(&instance, &alias).unwrap();
    super::super::ensure_sandbox_instance_traversal(alias).unwrap_err();
}

#[test]
fn protected_launch_admission_preserves_binding_and_restore_rules() {
    use super::ExecutionSourceIntegrity::{CatalogSha256, FsVerity, UnverifiedExternal};
    let reference =
        pplx_space_node_runtime_core::catalog::InitialEnvironment::for_architecture(Arch::X86_64)
            .unwrap()
            .definition()
            .unwrap()
            .reference();
    for kind in [RuntimeKind::Firecracker, RuntimeKind::CloudHypervisor] {
        for runtime in [UnverifiedExternal, CatalogSha256, FsVerity] {
            for component in [UnverifiedExternal, CatalogSha256, FsVerity] {
                for restore in [false, true] {
                    let expected = match (kind, runtime, component, restore) {
                        (_, UnverifiedExternal, _, _)
                        | (RuntimeKind::Firecracker, CatalogSha256, _, _) => Ok(None),
                        (RuntimeKind::Firecracker, _, _, true) => Ok(Some(reference)),
                        (_, _, UnverifiedExternal, _)
                        | (RuntimeKind::Firecracker, FsVerity, CatalogSha256, false) => {
                            Err(tonic::Code::FailedPrecondition)
                        }
                        _ => Ok(Some(reference)),
                    };
                    assert_eq!(
                        super::protected_launch_environment(
                            kind,
                            runtime,
                            Some(reference),
                            Some(reference),
                            restore,
                            [component]
                        )
                        .map_err(|e| e.code()),
                        expected,
                        "{kind:?} {runtime:?} {component:?} restore={restore}",
                    );
                }
            }
        }
    }
    for (kind, integrity) in [
        (RuntimeKind::Firecracker, FsVerity),
        (RuntimeKind::CloudHypervisor, FsVerity),
        (RuntimeKind::CloudHypervisor, CatalogSha256),
    ] {
        assert_eq!(
            super::protected_launch_environment(
                kind,
                integrity,
                None,
                Some(reference),
                false,
                [integrity]
            )
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            super::protected_launch_environment(kind, integrity, None, None, false, [integrity])
                .unwrap(),
            None
        );
        assert_eq!(
            super::protected_launch_environment(
                kind,
                integrity,
                Some(reference),
                None,
                false,
                [integrity]
            )
            .unwrap(),
            Some(reference)
        );
    }
}

#[tokio::test]
async fn wrong_launch_acknowledgement_refuses_and_stops_the_execution() {
    use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
    use pplx_space_node_runtime_core::proto;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let reference =
        pplx_space_node_runtime_core::catalog::InitialEnvironment::for_architecture(Arch::X86_64)
            .unwrap()
            .definition()
            .unwrap()
            .reference();
    for accepted in [
        reference.to_string(),
        String::new(),
        format!("sha256:{}", "ff".repeat(32)),
    ] {
        let (mut service, lease) = allocated_service().await;
        let fence =
            super::super::tests::service_tests::bind_test_execution(&service, &lease.sandbox_id);
        let stops = Arc::new(AtomicUsize::new(0));
        let stop_calls = stops.clone();
        let sandbox_id = lease.sandbox_id.clone();
        let expected_execution = fence.execution_id.clone();
        let launch_sandbox = sandbox_id.parse().unwrap();
        let matches = accepted == reference.to_string();
        service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
            launch: Some(Arc::new(move |request| {
                assert_eq!(request.sandbox_id, launch_sandbox);
                assert_eq!(request.environment_reference, Some(reference));
                Ok(proto::LaunchRuntimeResponse {
                    pid: 0,
                    accepted_environment_reference: accepted.clone(),
                })
            })),
            stop_runtime: Some(Arc::new(move |request| {
                assert_eq!(request.sandbox_id, sandbox_id);
                assert_eq!(request.execution_id, expected_execution);
                assert!(request.immediate_kill);
                stop_calls.fetch_add(1, Ordering::SeqCst);
                Ok(proto::StopSandboxRuntimeResponse::default())
            })),
            ..Default::default()
        });
        let result = service
            .launch_admitted_runtime(
                &lease,
                proto::LaunchRuntimeRequest {
                    sandbox_id: lease.sandbox_id.clone(),
                    runtime: pplx_space_execution_common::proto::RuntimeKind::Firecracker as i32,
                    execution_id: fence.execution_id,
                    launcher_binary: Some("/runtime/bin/jailer".into()),
                    runtime_binary: "/runtime/bin/firecracker".into(),
                    workspace_root: "/runtime/jails".into(),
                    network_namespace: "/runtime/netns".into(),
                    verified_runtime: Some(proto::VerifiedRuntimeLaunch {
                        sandbox_id: lease.sandbox_id.clone(),
                        environment_reference: reference.to_string(),
                        integrity_requirement:
                            proto::ArtifactIntegrityRequirement::AuthenticatedImmutableSources
                                .into(),
                    }),
                    ..Default::default()
                },
            )
            .await;
        if matches {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
        }
        assert_eq!(stops.load(Ordering::SeqCst), usize::from(!matches));
        assert!(
            service
                .pool
                .get(&lease.sandbox_id)
                .unwrap()
                .unwrap()
                .pid
                .is_none()
        );
    }
}

const WAITING_ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const ATTEMPT_DISK_DISABLED: &str = "attempt-disk launch is disabled on this node";

/// Drives `request` until `parked` says it's waiting on `held`, runs
/// `meanwhile`, then releases `held` and returns the request's error.
/// `parked` watches the lock the request takes just before `held`, so an
/// earlier await, such as inventory validation, can't pass for the wait.
async fn error_after_waiting<T>(
    held: impl Sized,
    mut request: std::pin::Pin<Box<impl std::future::Future<Output = Result<T, tonic::Status>>>>,
    parked: impl Fn() -> bool,
    meanwhile: impl FnOnce(),
) -> tonic::Status {
    let wait = std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(request.as_mut(), cx).is_pending());
        if parked() {
            return std::task::Poll::Ready(());
        }
        // Earlier steps finish on blocking threads; poll until they have.
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), wait)
        .await
        .expect("the request never reached the held lock");
    meanwhile();
    drop(held);
    request
        .await
        .err()
        .expect("the request can't complete in a unit test")
}

/// [`error_after_waiting`], closing the gate meanwhile when `close` says so.
async fn refusal_after_waiting<T>(
    service: &super::NodeManagerService,
    held: impl Sized,
    request: std::pin::Pin<Box<impl std::future::Future<Output = Result<T, tonic::Status>>>>,
    parked: impl Fn() -> bool,
    close: bool,
) -> tonic::Status {
    error_after_waiting(held, request, parked, || {
        if close {
            service.attempt_disk_gate.set_open(false);
        }
    })
    .await
}

/// Holds `id`'s VM cgroup family lock. A launch or preparation is parked on
/// it once it holds the cgroup gate, which it takes first.
async fn hold_vm_family(
    service: &super::NodeManagerService,
    id: &str,
) -> (impl Sized + use<>, impl Fn() -> bool + use<>) {
    let gate = service.sandbox_cgroup_gate_lock(id).await;
    let family =
        super::NodeManagerService::sandbox_cgroup_family_lock(&service.sandbox_vm_cgroup_locks, id)
            .await
            .lock_owned()
            .await;
    (family, move || gate.try_write().is_err())
}

/// A disable applied while a launch from an attempt disk waits for its
/// sandbox lock refuses it at the final re-check.
#[rstest::rstest]
#[tokio::test]
async fn a_disable_while_waiting_refuses_an_attempt_disk_launch(
    #[values(false, true)] close: bool,
) {
    use crate::service::tests::service_tests::root_request;
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    let admitted = AdmittedSandbox::new().await;
    let service = &admitted.service;
    let id = admitted.lease.sandbox_id.clone();
    let uid = admitted.lease.sandbox_uid;
    service.attempt_disk_gate.set_open(true);
    let (held, parked) = hold_vm_family(service, &id).await;
    let launch = Box::pin(service.launch_sandbox_inner(root_request(
        crate::proto::LaunchSandboxRequest {
            sandbox_id: id,
            uid,
            gid: uid,
            runtime: "firecracker".into(),
            execution_selection_mode: Mode::NewColdBoot.into(),
            execution_fence: Some(admitted.fence.clone()),
            launch_disk_source: Some(crate::proto::LaunchDiskSource {
                attempt_id: WAITING_ATTEMPT.into(),
            }),
            ..Default::default()
        },
    )));
    let error = refusal_after_waiting(service, held, launch, parked, close).await;
    assert_eq!(error.message() == ATTEMPT_DISK_DISABLED, close, "{error:?}");
}

/// A disable applied while a preparation from an attempt disk waits for its
/// ownership refuses it at the final re-check.
#[rstest::rstest]
#[tokio::test]
async fn a_disable_while_waiting_refuses_an_attempt_disk_preparation(
    #[values(false, true)] close: bool,
) {
    use crate::service::tests::service_tests::root_request;
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    let admitted = AdmittedSandbox::new().await;
    let service = &admitted.service;
    let id = admitted.lease.sandbox_id.clone();
    service.attempt_disk_gate.set_open(true);
    let (held, parked) = hold_vm_family(service, &id).await;
    let prepare = Box::pin(service.prepare_sandbox_inner(root_request(
        crate::proto::PrepareSandboxRequest {
            sandbox_id: id,
            uid: admitted.lease.sandbox_uid,
            runtime: "firecracker".into(),
            execution_selection_mode: Mode::NewColdBoot.into(),
            template: Some("base".into()),
            execution_fence: Some(admitted.fence.clone()),
            launch_disk_source: Some(crate::proto::LaunchDiskSource {
                attempt_id: WAITING_ATTEMPT.into(),
            }),
            ..Default::default()
        },
    )));
    let error = refusal_after_waiting(service, held, prepare, parked, close).await;
    assert_eq!(error.message() == ATTEMPT_DISK_DISABLED, close, "{error:?}");
}

/// A disable applied while a new attempt-disk clone waits for its locks
/// refuses it before anything's captured.
#[rstest::rstest]
#[tokio::test]
async fn a_disable_while_waiting_refuses_an_attempt_disk_clone(#[values(false, true)] close: bool) {
    use crate::service::tests::service_tests::root_request;
    let admitted = AdmittedSandbox::new().await;
    let service = &admitted.service;
    let id = admitted.lease.sandbox_id.clone();
    service.attempt_disk_gate.set_open(true);
    // The clone takes the cgroup gate for writing, then the device stack.
    let gate = service.sandbox_cgroup_gate_lock(&id).await;
    let held = service
        .sandbox_device_stack_lock(&id.parse().unwrap())
        .await
        .lock_owned()
        .await;
    let parked = move || gate.try_read().is_err();
    let snapshot_name = super::super::launch_source::AttemptDisk::parse(&id, WAITING_ATTEMPT)
        .unwrap()
        .snapshot_name();
    let clone = Box::pin(service.create_btrfs_snapshot_inner(root_request(
        crate::proto::CreateBtrfsSnapshotRequest {
            sandbox_id: id,
            snapshot_name,
            writable: true,
            execution_fence: Some(admitted.fence.clone()),
        },
    )));
    let error = refusal_after_waiting(service, held, clone, parked, close).await;
    assert_eq!(error.message() == ATTEMPT_DISK_DISABLED, close, "{error:?}");
}

/// A trial started while permitted can still be settled once it isn't. With
/// the gate closed, each settling RPC passes every check, its fence included,
/// up to its host work, which the test refuses, so no gate sits before that.
#[tokio::test]
async fn settling_a_trial_is_served_while_the_gate_is_closed() {
    use crate::proto::node_manager_server::NodeManager;
    use crate::service::tests::service_tests::root_request;
    let admitted = AdmittedSandbox::new().await;
    let service = &admitted.service;
    let id = admitted.lease.sandbox_id.clone();
    service.attempt_disk_gate.set_open(true);
    service.attempt_disk_gate.set_open(false);
    let snapshot_name = super::super::launch_source::AttemptDisk::parse(&id, WAITING_ATTEMPT)
        .unwrap()
        .snapshot_name();
    let inspect = NodeManager::inspect_attempt_disk(
        service,
        root_request(crate::proto::InspectAttemptDiskRequest {
            sandbox_id: id.clone(),
            attempt_id: WAITING_ATTEMPT.into(),
        }),
    )
    .await
    .map(drop);
    let delete = NodeManager::delete_btrfs_snapshot(
        service,
        root_request(crate::proto::DeleteBtrfsSnapshotRequest {
            sandbox_id: id.clone(),
            snapshot_name,
        }),
    )
    .await
    .map(drop);
    for (rpc, outcome) in [("inspect", inspect), ("delete", delete)] {
        assert_eq!(outcome.unwrap_err().code(), tonic::Code::Cancelled, "{rpc}");
    }
    // A commit's host work runs under its own artifact owner. Park it on the
    // cgroup gate and cancel artifact work meanwhile, so past its fence check
    // it stops at that work.
    let artifacts =
        super::NodeManagerService::sandbox_cgroup_family_lock(&service.sandbox_artifact_locks, &id)
            .await;
    let held = service.lock_sandbox_cgroups(&id).await;
    let commit = Box::pin(NodeManager::commit_attempt_disk(
        service,
        root_request(crate::proto::CommitAttemptDiskRequest {
            sandbox_id: id,
            attempt_id: WAITING_ATTEMPT.into(),
            execution_fence: Some(admitted.fence.clone()),
        }),
    ));
    let parked = move || artifacts.try_lock().is_err();
    let commit = error_after_waiting(held, commit, parked, || {
        service.artifact_work_cancel.cancel();
    })
    .await;
    assert_eq!(commit.code(), tonic::Code::Cancelled, "{commit:?}");
}

#[test]
fn prepared_rootfs_for_prepare_bypasses_instance_handoff_only_for_matching_attempt_clone() {
    let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let disk =
        super::super::launch_source::AttemptDisk::parse(&sandbox_id, WAITING_ATTEMPT).unwrap();
    let clone_dir = dir.path().join("snapshots").join(disk.snapshot_name());
    let clone_rootfs = clone_dir.join("rootfs.ext4");

    assert!(
        !super::prepared_rootfs_for_prepare(Some(&disk), &clone_dir, &clone_rootfs, None).unwrap()
    );

    // Attempt clones never allow a resize.
    let resize =
        super::prepared_rootfs_for_prepare(Some(&disk), &clone_dir, &clone_rootfs, Some(512))
            .unwrap_err();
    assert_eq!(resize.code(), tonic::Code::InvalidArgument, "{resize}");

    // Mismatched directory basename or rootfs path fails closed even with Some(disk).
    let wrong_dir = dir.path().join("instance");
    let wrong_dir_err = super::prepared_rootfs_for_prepare(
        Some(&disk),
        &wrong_dir,
        &wrong_dir.join("rootfs.ext4"),
        None,
    )
    .unwrap_err();
    assert_eq!(
        wrong_dir_err.code(),
        tonic::Code::Internal,
        "{wrong_dir_err}"
    );

    let wrong_file_err = super::prepared_rootfs_for_prepare(
        Some(&disk),
        &clone_dir,
        &clone_dir.join("other.ext4"),
        None,
    )
    .unwrap_err();
    assert_eq!(
        wrong_file_err.code(),
        tonic::Code::Internal,
        "{wrong_file_err}"
    );

    // Ordinary preparations still enforce the instance-only handoff check.
    let instance_dir = dir.path().join("instance");
    assert!(
        !super::prepared_rootfs_for_prepare(
            None,
            &instance_dir,
            &instance_dir.join("rootfs.ext4"),
            None,
        )
        .unwrap()
    );
    let non_instance =
        super::prepared_rootfs_for_prepare(None, &clone_dir, &clone_rootfs, None).unwrap_err();
    assert_eq!(non_instance.code(), tonic::Code::Internal, "{non_instance}");
}

#[tokio::test]
async fn prepare_sandbox_rejects_unsupported_attempt_disk_modes_before_touching_cache() {
    use crate::service::tests::service_tests::root_request;
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    use pplx_space_node_runtime_core::runtime_inventory::ExecutionSelectionMode;

    let ch_err = super::validate_attempt_disk_mode(
        RuntimeKind::CloudHypervisor,
        ExecutionSelectionMode::NewColdBoot,
    )
    .unwrap_err();
    assert_eq!(ch_err.code(), tonic::Code::FailedPrecondition);
    assert!(ch_err.message().contains("Firecracker"), "{ch_err}");

    let restore_err = super::validate_attempt_disk_mode(
        RuntimeKind::Firecracker,
        ExecutionSelectionMode::PersistedStateRestore,
    )
    .unwrap_err();
    assert_eq!(restore_err.code(), tonic::Code::FailedPrecondition);
    assert!(
        restore_err.message().contains("memory restore"),
        "{restore_err}"
    );

    super::validate_attempt_disk_mode(
        RuntimeKind::Firecracker,
        ExecutionSelectionMode::NewColdBoot,
    )
    .unwrap();
    super::validate_attempt_disk_mode(
        RuntimeKind::Firecracker,
        ExecutionSelectionMode::ExistingColdBoot,
    )
    .unwrap();

    let admitted = AdmittedSandbox::new().await;
    admitted.service.attempt_disk_gate.set_open(true);
    let installed_execution = admitted
        .service
        .runtime_inventory()
        .await
        .unwrap()
        .resolve(
            None,
            RuntimeKind::Firecracker,
            ExecutionSelectionMode::NewColdBoot,
        )
        .unwrap()
        .execution;
    let err = admitted
        .service
        .prepare_sandbox(root_request(crate::proto::PrepareSandboxRequest {
            sandbox_id: admitted.lease.sandbox_id.clone(),
            uid: admitted.lease.sandbox_uid,
            runtime: "firecracker".into(),
            execution_selection_mode: Mode::PersistedStateRestore.into(),
            requested_execution: Some(pplx_space_execution_common::proto::ExecutionMetadata::from(
                &installed_execution,
            )),
            execution_fence: Some(admitted.fence.clone()),
            launch_disk_source: Some(crate::proto::LaunchDiskSource {
                attempt_id: WAITING_ATTEMPT.into(),
            }),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("memory restore"), "{err}");

    let ch_rpc_err = admitted
        .service
        .prepare_sandbox(root_request(crate::proto::PrepareSandboxRequest {
            sandbox_id: admitted.lease.sandbox_id.clone(),
            uid: admitted.lease.sandbox_uid,
            runtime: "cloud-hypervisor".into(),
            execution_selection_mode: Mode::NewColdBoot.into(),
            execution_fence: Some(admitted.fence.clone()),
            launch_disk_source: Some(crate::proto::LaunchDiskSource {
                attempt_id: WAITING_ATTEMPT.into(),
            }),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(
        ch_rpc_err.code(),
        tonic::Code::FailedPrecondition,
        "{ch_rpc_err}"
    );
    assert!(ch_rpc_err.message().contains("Firecracker"), "{ch_rpc_err}");
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
async fn prepare_sandbox_boots_a_valid_attempt_clone_without_handoff_markers() {
    use super::super::{artifact_fs, launch_source};
    use crate::service::tests::service_tests::{
        allocate_test_lease, bind_test_execution, installed_runtime, root_request,
        service_for_unit_tests,
    };
    use pplx_space_execution_common::proto::ExecutionSelectionMode as Mode;
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;

    let Some(btrfs_root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
        eprintln!("not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs directory");
        return;
    };
    assert!(nix::unistd::geteuid().is_root());

    let btrfs_fixture = tempfile::tempdir_in(btrfs_root).unwrap();
    let cache_root = btrfs_fixture.path().canonicalize().unwrap();
    let run_fixture = tempfile::tempdir().unwrap();
    let run_root = run_fixture.path().canonicalize().unwrap();

    let (_runtime, runtime_paths) = installed_runtime();
    let mut service = service_for_unit_tests().await;
    service.runtime_paths = runtime_paths;
    let inventory = pplx_space_node_runtime_core::runtime_inventory::RuntimeInventory::discover(
        [
            pplx_space_node_runtime_core::runtime_inventory::RuntimeInstallationRoot::new(
                RuntimeKind::Firecracker,
                &service.runtime_paths.vendor,
            ),
        ],
        &service.runtime_paths.assets,
        &service.runtime_paths.kernels,
    )
    .unwrap();
    service
        .runtime_inventory
        .store(Some(std::sync::Arc::new(inventory)));
    service.attempt_disk_gate.set_open(true);

    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    let lease = allocate_test_lease(&service, &sandbox_id);
    let disk = launch_source::AttemptDisk::parse(&sandbox_id, WAITING_ATTEMPT).unwrap();

    let sandbox_dir = cache_root.join(&sandbox_id);
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let sandbox_fd = super::super::trusted_paths::open_directory(&sandbox_dir).unwrap();
    artifact_fs::btrfs::create(&sandbox_fd, "instance".as_ref()).unwrap();
    std::fs::create_dir(sandbox_dir.join("snapshots")).unwrap();
    let instance_rootfs = sandbox_dir.join("instance/rootfs.ext4");
    {
        let file = std::fs::File::create(&instance_rootfs).unwrap();
        file.set_len(1024 * 1024).unwrap();
    }
    let instance_uid_before = std::fs::metadata(&instance_rootfs).unwrap().uid();

    let instance_fd = artifact_fs::directory(&sandbox_fd, "instance".as_ref()).unwrap();
    let snapshots_fd = artifact_fs::directory(&sandbox_fd, "snapshots".as_ref()).unwrap();
    artifact_fs::btrfs::snapshot(
        &instance_fd,
        &snapshots_fd,
        disk.snapshot_name().as_ref(),
        false,
    )
    .unwrap();
    let clone_dir = PathBuf::from(disk.clone_dir_in(&cache_root));
    let clone_rootfs = clone_dir.join("rootfs.ext4");

    let base_request = crate::proto::PrepareSandboxRequest {
        sandbox_id: sandbox_id.clone(),
        uid: lease.sandbox_uid,
        vm_config_json: Some("{\"boot-source\":{}}".into()),
        runtime: "firecracker".into(),
        execution_selection_mode: Mode::NewColdBoot.into(),
        execution_fence: Some(fence),
        launch_disk_source: Some(crate::proto::LaunchDiskSource {
            attempt_id: WAITING_ATTEMPT.into(),
        }),
        ..Default::default()
    };

    // No `.space-prepared-rootfs-ready` marker exists anywhere in the clone or instance.
    let response = service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .expect("PrepareSandbox should accept a valid pending attempt clone")
        .into_inner();

    assert_eq!(response.cache_dir, clone_dir.to_string_lossy());
    assert_eq!(response.rootfs_path, clone_rootfs.to_string_lossy());
    assert_eq!(
        std::fs::read_to_string(&response.config_path).unwrap(),
        "{\"boot-source\":{}}"
    );
    assert_eq!(
        std::fs::metadata(&clone_rootfs).unwrap().uid(),
        lease.sandbox_uid,
        "clone rootfs must be reowned to the sandbox uid"
    );
    assert_eq!(
        std::fs::metadata(&instance_rootfs).unwrap().uid(),
        instance_uid_before,
        "instance/ must remain untouched by attempt-clone preparation"
    );

    // An in-progress external-builder marker copied into the clone must fail closed.
    let clone_in_progress = clone_dir.join(".space-prepared-rootfs-in-progress");
    std::fs::write(&clone_in_progress, "1").unwrap();
    let clone_in_progress_err = service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .unwrap_err();
    assert_eq!(
        clone_in_progress_err.code(),
        tonic::Code::FailedPrecondition,
        "{clone_in_progress_err}"
    );
    std::fs::remove_file(&clone_in_progress).unwrap();

    // An in-progress marker present only on instance/ must also fail closed.
    let instance_in_progress = sandbox_dir.join("instance/.space-prepared-rootfs-in-progress");
    std::fs::write(&instance_in_progress, "1").unwrap();
    let instance_in_progress_err = service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .unwrap_err();
    assert_eq!(
        instance_in_progress_err.code(),
        tonic::Code::FailedPrecondition,
        "{instance_in_progress_err}"
    );
    std::fs::remove_file(&instance_in_progress).unwrap();

    // A size-mismatched ready marker on the clone must fail closed in preflight
    // as well as directly on the final opened clone rootfs FD, while a matching
    // ready marker is benign.
    let clone_ready = clone_dir.join(".space-prepared-rootfs-ready");
    std::fs::write(&clone_ready, "2").unwrap();
    let bad_ready_err = service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .unwrap_err();
    assert_eq!(
        bad_ready_err.code(),
        tonic::Code::FailedPrecondition,
        "{bad_ready_err}"
    );
    let pinned_prepare_err = super::super::launch_source::prepare_pinned_clone_in(
        &sandbox_fd,
        &disk,
        lease.sandbox_uid + 1,
    )
    .unwrap_err();
    assert_eq!(
        pinned_prepare_err.code(),
        tonic::Code::FailedPrecondition,
        "{pinned_prepare_err}"
    );
    assert_eq!(
        std::fs::metadata(&clone_rootfs).unwrap().uid(),
        lease.sandbox_uid,
        "failed ready-marker validation must not reown the clone rootfs"
    );
    let open_clone_err =
        super::super::launch_source::open_clone_rootfs_in(&sandbox_fd, &disk).unwrap_err();
    assert_eq!(
        open_clone_err.code(),
        tonic::Code::FailedPrecondition,
        "{open_clone_err}"
    );
    std::fs::write(&clone_ready, "1").unwrap();
    service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .expect("matching ready marker on attempt clone should be allowed");
    std::fs::remove_file(&clone_ready).unwrap();

    // A ready marker on instance/ must enforce size parity against both instance/
    // (via fstatat) and the opened clone rootfs, including when the clone has no
    // marker of its own and only clone/rootfs.ext4 drifted from instance/.
    let instance_ready = sandbox_dir.join("instance/.space-prepared-rootfs-ready");
    std::fs::write(&instance_ready, "2").unwrap();
    assert_eq!(
        service
            .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    std::fs::write(&instance_ready, "1").unwrap();
    std::fs::write(&clone_ready, "2").unwrap();
    assert_eq!(
        service
            .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    std::fs::remove_file(&clone_ready).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&clone_rootfs)
        .unwrap()
        .set_len(2 * 1024 * 1024)
        .unwrap();
    assert_eq!(
        service
            .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        super::super::launch_source::open_clone_rootfs_in(&sandbox_fd, &disk)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    std::fs::OpenOptions::new()
        .write(true)
        .open(&clone_rootfs)
        .unwrap()
        .set_len(1024 * 1024)
        .unwrap();
    service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .expect("matching ready marker on instance/ should be allowed");
    std::fs::remove_file(&instance_ready).unwrap();

    // Even when neither instance/ nor the clone has a ready marker, an expanded
    // or truncated clone rootfs must be refused at preflight, prepare, pinned
    // clone prepare (without reowning), and launch.
    let clone_uid_before = std::fs::metadata(&clone_rootfs).unwrap().uid();
    let other_uid = clone_uid_before.saturating_add(1);
    for drifted_bytes in [2 * 1024 * 1024u64, 512 * 1024u64] {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&clone_rootfs)
            .unwrap()
            .set_len(drifted_bytes)
            .unwrap();
        assert_eq!(
            super::super::launch_source::resolve_clone_dir_in(
                &cache_root,
                &sandbox_id,
                base_request.launch_disk_source.as_ref(),
            )
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service
                .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            super::super::launch_source::prepare_pinned_clone_in(&sandbox_fd, &disk, other_uid)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            std::fs::metadata(&clone_rootfs).unwrap().uid(),
            clone_uid_before
        );
        assert_eq!(
            super::super::launch_source::open_clone_rootfs_in(&sandbox_fd, &disk)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }
    // Same-length markerless rootfs files above MAX_SANDBOX_ROOTFS_BYTES (128 GiB)
    // must also be rejected at preflight, prepare, pinned prepare, and launch
    // before lease adoption or reowning.
    let oversized_bytes = pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES + 1;
    let instance_rootfs = sandbox_dir.join("instance").join("rootfs.ext4");
    for path in [&instance_rootfs, &clone_rootfs] {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(oversized_bytes)
            .unwrap();
    }
    assert_eq!(
        super::super::launch_source::resolve_clone_dir_in(
            &cache_root,
            &sandbox_id,
            base_request.launch_disk_source.as_ref(),
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );
    service.pool.mark_lease_unadopted_for_test(&lease);
    let oversized_run = tempfile::tempdir().unwrap();
    assert_eq!(
        service
            .prepare_sandbox_in(
                root_request(base_request.clone()),
                &cache_root,
                oversized_run.path(),
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert!(
        service.pool.is_lease_unadopted_for_test(&lease),
        "oversized attempt clone refusal must happen before lease adoption"
    );
    assert!(
        !oversized_run.path().join(&sandbox_id).exists(),
        "oversized attempt clone refusal must not create the run directory"
    );
    assert_eq!(
        super::super::launch_source::prepare_pinned_clone_in(&sandbox_fd, &disk, other_uid)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        std::fs::metadata(&clone_rootfs).unwrap().uid(),
        clone_uid_before
    );
    assert_eq!(
        super::super::launch_source::open_clone_rootfs_in(&sandbox_fd, &disk)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    for path in [&instance_rootfs, &clone_rootfs] {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(1024 * 1024)
            .unwrap();
    }
    service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .expect("markerless clone matching instance/ byte length should be allowed");
    assert!(
        !service.pool.is_lease_unadopted_for_test(&lease),
        "a valid prepare should adopt the lease"
    );
    super::super::launch_source::open_clone_rootfs_in(&sandbox_fd, &disk)
        .expect("markerless clone matching instance/ byte length should open for launch");

    // A competing second writable trial clone must be refused during preflight
    // before PrepareSandbox adopts the lease or creates the run directory.
    let competing_attempt = SandboxId::new().to_string();
    let competing_name = format!("d-operation-restore-upgrade-{competing_attempt}");
    let snapshots_fd =
        super::super::trusted_paths::open_directory(&sandbox_dir.join("snapshots")).unwrap();
    let instance_fd =
        super::super::trusted_paths::open_directory(&sandbox_dir.join("instance")).unwrap();
    super::super::artifact_fs::btrfs::snapshot(
        &instance_fd,
        &snapshots_fd,
        std::ffi::OsStr::new(&competing_name),
        false,
    )
    .unwrap();
    service.pool.mark_lease_unadopted_for_test(&lease);
    let competing_run = tempfile::tempdir().unwrap();
    assert_eq!(
        service
            .prepare_sandbox_in(
                root_request(base_request.clone()),
                &cache_root,
                competing_run.path(),
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert!(
        service.pool.is_lease_unadopted_for_test(&lease),
        "competing trial clone refusal must happen before lease adoption"
    );
    assert!(
        !competing_run.path().join(&sandbox_id).exists(),
        "competing trial clone refusal must not create the run directory"
    );
    super::super::artifact_fs::remove_at(&snapshots_fd, std::ffi::OsStr::new(&competing_name))
        .unwrap();

    // ReservePreparedRootfs must refuse a sandbox that already has a pending trial clone.
    let sandbox_uuid = sandbox_id.parse::<SandboxId>().unwrap();
    let reserve_conflict = service
        .prepared_rootfs_reservations
        .reserve_on_blocking_pool(
            std::sync::Arc::clone(&service.disk_admission),
            sandbox_uuid,
            instance_rootfs.clone(),
            1,
        )
        .await
        .unwrap_err();
    assert_eq!(
        reserve_conflict.code(),
        tonic::Code::FailedPrecondition,
        "{reserve_conflict}"
    );

    // An active in-memory prepared-rootfs reservation must block attempt-clone
    // preparation even when no marker files exist in the btrfs instance or clone,
    // and retrying ReservePreparedRootfs for the same size must still refuse
    // while a pending trial clone exists under snapshots/.
    let isolated_root = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    let isolated_rootfs = isolated_root
        .path()
        .join(&sandbox_id)
        .join("instance/rootfs.ext4");
    service
        .prepared_rootfs_reservations
        .reserve_on_blocking_pool(
            std::sync::Arc::clone(&service.disk_admission),
            sandbox_uuid,
            isolated_rootfs.clone(),
            1,
        )
        .await
        .unwrap();
    let retry_reserve_conflict = service
        .prepared_rootfs_reservations
        .reserve_on_blocking_pool(
            std::sync::Arc::clone(&service.disk_admission),
            sandbox_uuid,
            instance_rootfs.clone(),
            1,
        )
        .await
        .unwrap_err();
    assert_eq!(
        retry_reserve_conflict.code(),
        tonic::Code::FailedPrecondition,
        "{retry_reserve_conflict}"
    );
    let in_memory_err = service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .unwrap_err();
    assert_eq!(
        in_memory_err.code(),
        tonic::Code::FailedPrecondition,
        "{in_memory_err}"
    );
    service
        .prepared_rootfs_reservations
        .complete(
            &service.disk_admission,
            sandbox_uuid,
            &isolated_rootfs,
            crate::proto::PreparedRootfsDisposition::Abort,
        )
        .await
        .unwrap();
    service
        .prepare_sandbox_in(root_request(base_request.clone()), &cache_root, &run_root)
        .await
        .expect("releasing the in-memory reservation should unblock attempt-clone preparation");

    // Attempt clones still reject resizes.
    let resize_err = service
        .prepare_sandbox_in(
            root_request(crate::proto::PrepareSandboxRequest {
                rootfs_size_mb: Some(512),
                ..base_request.clone()
            }),
            &cache_root,
            &run_root,
        )
        .await
        .unwrap_err();
    assert_eq!(
        resize_err.code(),
        tonic::Code::InvalidArgument,
        "{resize_err}"
    );

    // Ordinary preparation without launch_disk_source is still refused while the
    // trial clone is pending.
    let ordinary_err = service
        .prepare_sandbox_in(
            root_request(crate::proto::PrepareSandboxRequest {
                launch_disk_source: None,
                ..base_request
            }),
            &cache_root,
            &run_root,
        )
        .await
        .unwrap_err();
    assert_eq!(
        ordinary_err.code(),
        tonic::Code::FailedPrecondition,
        "{ordinary_err}"
    );

    // Clean up btrfs subvolumes before tempdir drop.
    artifact_fs::remove_at(&snapshots_fd, disk.snapshot_name().as_ref()).unwrap();
    artifact_fs::remove_at(&sandbox_fd, "instance".as_ref()).unwrap();
}
