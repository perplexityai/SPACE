use super::*;

/// In the `Warning` band only a template clone, which places a sandbox that has
/// no disk here, is refused. Preparing over a retained rootfs must still pass:
/// a restore whose only copy is on this node has nowhere else to go.
#[test]
fn warning_refuses_only_a_new_sandbox_rootfs() {
    let warning = CacheDiskAdmissionDecision {
        state: CoreCacheDiskAdmissionState::Warning,
        reason: CacheDiskAdmissionReason::WarningAvailable,
        detail: String::new(),
        measurement: None,
        effective_available_bytes: u64::MAX,
        pending_reservation_bytes: 0,
        hard_floor_bytes: 0,
        stale_measurement: false,
    };
    for (operation, admitted) in [
        (DiskAllocationOperation::PrepareSandbox, false),
        (DiskAllocationOperation::PrepareRetainedSandbox, true),
        (DiskAllocationOperation::PrepareExternalRootfs, true),
        (DiskAllocationOperation::BtrfsReceiveInstance, true),
    ] {
        assert_eq!(
            warning.admits(operation.allocation_class()),
            admitted,
            "{}",
            operation.as_str()
        );
    }
}
