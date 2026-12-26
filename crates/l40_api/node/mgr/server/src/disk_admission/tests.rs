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
        volume_unwritten_bytes: 0,
        unreadable_volume_entries: 0,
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

const GIB: u64 = 1024 * 1024 * 1024;

/// A 1024 GiB cache disk with `free` GiB really free and `volumes` GiB that
/// volume files may still write, judged by the shipped thresholds.
async fn node_with(free: u64, volumes: u64) -> DiskAdmission {
    let mut admission = DiskAdmission::new(CacheDiskAdmissionConfig::default()).await;
    let status = pplx_space_host_linux::disk::DiskStatus {
        total_bytes: 1024 * GIB,
        free_bytes: free * GIB,
        available_bytes: free * GIB,
    };
    let measurement = pplx_space_node_disk_admission::CacheDiskMeasurement {
        status,
        btrfs: None,
    };
    admission.handle.scripted = Some((measurement, volumes * GIB));
    admission
}

fn outcome(result: Result<DiskAdmissionReservation, Status>) -> String {
    match result {
        Ok(_) => "admitted".to_string(),
        Err(status) => status.message().rsplit(": ").next().unwrap().to_string(),
    }
}

/// Every operation on a node that is full only on paper, then on nodes with no
/// volume, where the four operations main has answer as main does.
#[tokio::test]
async fn volume_files_refuse_only_a_new_sandbox_and_a_new_volume() {
    use DiskAllocationOperation::{
        BtrfsReceiveInstance, PrepareExternalRootfs, PrepareRetainedSandbox, PrepareSandbox,
    };
    const OK: &str = "admitted";
    const LOW: &str = "disk_available_below_threshold";
    const NO_FIT: &str = "volume_does_not_fit";
    let operations = [
        PrepareSandbox,
        PrepareRetainedSandbox,
        PrepareExternalRootfs,
        BtrfsReceiveInstance,
    ];
    // Real free GiB, unwritten volume GiB, the four operations, a 1 GiB volume.
    for (free, volumes, expected, volume) in [
        (500, 512, ["disk_committed_to_volumes", OK, OK, OK], NO_FIT),
        (500, 0, [OK, OK, OK, OK], OK),
        (80, 0, ["disk_available_warning", OK, OK, OK], OK),
        (40, 0, [LOW, LOW, LOW, LOW], NO_FIT),
    ] {
        let admission = node_with(free, volumes).await;
        let answers = operations.map(|operation| outcome(admission.reserve(operation, None)));
        assert_eq!(answers, expected, "{free} GiB free, {volumes} GiB volumes");
        assert_eq!(
            outcome(admission.reserve_volume_attach(GIB)),
            volume,
            "{free} GiB free, {volumes} GiB volumes"
        );
    }

    // A receive that grows is judged the same way.
    let admission = node_with(500, 512).await;
    let mut receive = admission.reserve(BtrfsReceiveInstance, None).unwrap();
    admission
        .grow_reservation(&mut receive, BtrfsReceiveInstance, 100 * GIB)
        .unwrap();
    // The status field and state are those of real free space.
    let status = admission.cache_disk_status();
    assert_eq!(status.effective_statvfs_available_bytes, 392 * GIB);
    assert_eq!(status.admission_reason, "disk_open");
}

#[tokio::test]
async fn a_volume_being_made_is_held_against_new_work_only() {
    let admission = node_with(100, 0).await;
    let volume = admission.reserve_volume_attach(45 * GIB).unwrap();
    assert_eq!(admission.pending_reservation_bytes(), 0);
    // 55 GiB stay above the 51.2 GiB floor; a second 45 GiB does not fit.
    assert_eq!(
        outcome(admission.reserve_volume_attach(45 * GIB)),
        "volume_does_not_fit"
    );
    // Counted as pending bytes, the volume would leave 10 GiB and refuse this.
    let restore = DiskAllocationOperation::PrepareRetainedSandbox;
    assert_eq!(
        outcome(admission.reserve(restore, Some(45 * GIB))),
        "admitted"
    );
    drop(volume);
}

#[tokio::test]
async fn a_layered_attach_holds_all_that_its_write_files_may_take() {
    let admission = node_with(500, 0).await;
    // 400 GiB fit in the free space; with the room beside it they take 425 GiB.
    let volume = admission.reserve_layered_volume_attach(400 * GIB).unwrap();
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        425 * GIB + 20 * 1024
    );
    drop(volume);
    // 430 GiB would leave 70 GiB; its bound leaves 43 GiB, under the floor.
    assert_eq!(
        outcome(admission.reserve_layered_volume_attach(430 * GIB)),
        "volume_does_not_fit"
    );
}

#[tokio::test]
async fn a_volume_reservation_grows_on_its_own_counter() {
    let attach = DiskAllocationOperation::VolumeAttach;
    let admission = node_with(500, 0).await;
    let mut volume = admission.reserve_volume_attach(7 * GIB).unwrap();
    admission
        .grow_reservation(&mut volume, attach, 3 * GIB)
        .unwrap();
    volume.release();
    assert_eq!(admission.pending_volume_bytes.load(Ordering::Acquire), 0);
    assert_eq!(admission.pending_reservation_bytes(), 0);

    // A growth that does not fit leaves what was held.
    let mut volume = admission.reserve_volume_attach(7 * GIB).unwrap();
    let refused = admission.grow_reservation(&mut volume, attach, 500 * GIB);
    assert!(
        refused
            .unwrap_err()
            .message()
            .ends_with("volume_does_not_fit")
    );
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        7 * GIB
    );
}

/// A caller may name another operation when it grows a volume reservation.
#[tokio::test]
async fn a_volume_reservation_grown_as_another_operation_is_judged_as_a_volume() {
    let admission = node_with(500, 0).await;
    let mut volume = admission.reserve_volume_attach(7 * GIB).unwrap();
    let refused = admission.grow_reservation(
        &mut volume,
        DiskAllocationOperation::BtrfsReceiveInstance,
        500 * GIB,
    );
    assert!(
        refused
            .unwrap_err()
            .message()
            .ends_with("volume_does_not_fit")
    );
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        7 * GIB
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_volume_create_release_holds_until_the_listing_ends() {
    let mut admission = node_with(500, 0).await;
    let (finish, may_finish) = std::sync::mpsc::channel::<()>();
    admission.handle.before_listing = Some(Arc::new(std::sync::Mutex::new(may_finish)));
    let reservation = admission.reserve_volume_attach(7 * GIB).unwrap();

    let release = admission.release_after_volume_create(reservation);
    tokio::time::timeout(std::time::Duration::from_millis(50), release)
        .await
        .expect_err("the listing is stalled");
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        7 * GIB
    );

    finish.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while admission.pending_volume_bytes.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("released after the listing");
}
