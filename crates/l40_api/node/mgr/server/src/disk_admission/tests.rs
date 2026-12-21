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

#[tokio::test]
async fn grow_reservation_tracks_and_rolls_back_streamed_bytes() {
    let config = CacheDiskAdmissionConfig {
        enabled: false,
        min_available_fraction: 0.05,
        warning_available_fraction: 0.10,
        min_available_bytes: 100,
        allocation_reservation_bytes: 50,
    };
    let admission = DiskAdmission::new(config).await;

    let mut reservation = admission
        .reserve(DiskAllocationOperation::BtrfsReceiveInstance, Some(60))
        .expect("initial 60-byte reservation admitted");
    assert_eq!(admission.pending_reservation_bytes(), 60);

    admission
        .grow_reservation(
            &mut reservation,
            DiskAllocationOperation::BtrfsReceiveInstance,
            80,
        )
        .expect("growing to 140 bytes admitted");
    assert_eq!(admission.pending_reservation_bytes(), 140);

    // An active unknown-reservation hold closes admission; growing must reject
    // and roll back pending bytes without losing the prior reservation.
    let _hold = admission.hold_unknown_reservation();
    let err = admission
        .grow_reservation(
            &mut reservation,
            DiskAllocationOperation::BtrfsReceiveInstance,
            100,
        )
        .expect_err("growth must be rejected while admission is closed");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        admission.pending_reservation_bytes(),
        140,
        "rejected growth must roll back pending bytes"
    );

    drop(reservation);
    assert_eq!(
        admission.pending_reservation_bytes(),
        0,
        "dropping grown reservation must release full accumulated amount"
    );
}

#[tokio::test]
async fn reserve_and_grow_reject_counter_overflow_without_wrapping_pending_bytes() {
    let config = CacheDiskAdmissionConfig {
        enabled: false,
        min_available_fraction: 0.05,
        warning_available_fraction: 0.10,
        min_available_bytes: 100,
        allocation_reservation_bytes: 50,
    };
    let admission = DiskAdmission::new(config).await;

    let mut existing = admission
        .reserve(DiskAllocationOperation::BtrfsReceiveInstance, Some(100))
        .expect("initial 100-byte reservation admitted");
    assert_eq!(admission.pending_reservation_bytes(), 100);

    let Err(err) = admission.reserve(
        DiskAllocationOperation::BtrfsReceiveInstance,
        Some(u64::MAX),
    ) else {
        panic!("u64::MAX reservation must fail instead of wrapping shared counter");
    };
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        admission.pending_reservation_bytes(),
        100,
        "overflowing reserve must leave existing pending bytes intact"
    );

    let err = admission
        .grow_reservation(
            &mut existing,
            DiskAllocationOperation::BtrfsReceiveInstance,
            u64::MAX,
        )
        .expect_err("u64::MAX growth must fail instead of wrapping shared counter");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        admission.pending_reservation_bytes(),
        100,
        "overflowing grow_reservation must leave existing pending bytes intact"
    );

    // Exercise shared aggregate overflow separately from individual reservation
    // overflow: growing `existing` from 100 by 20 fits `existing.amount`, but
    // overflows the combined pending counter alongside `second`.
    let second = admission
        .reserve(
            DiskAllocationOperation::BtrfsReceiveInstance,
            Some(u64::MAX - 110),
        )
        .expect("second reservation bringing aggregate near u64::MAX admitted");
    assert_eq!(admission.pending_reservation_bytes(), u64::MAX - 10);

    let err = admission
        .grow_reservation(
            &mut existing,
            DiskAllocationOperation::BtrfsReceiveInstance,
            20,
        )
        .expect_err("aggregate-overflowing growth must fail without wrapping shared counter");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        admission.pending_reservation_bytes(),
        u64::MAX - 10,
        "aggregate-overflowing grow_reservation must leave shared pending bytes unchanged"
    );

    drop(second);
    assert_eq!(admission.pending_reservation_bytes(), 100);
    drop(existing);
    assert_eq!(admission.pending_reservation_bytes(), 0);
}
