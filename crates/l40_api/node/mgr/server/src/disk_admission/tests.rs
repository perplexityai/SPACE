use std::path::Path;

use super::*;
use pplx_space_node_disk_admission::CacheDiskAdmissionMonitor;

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
        unreadable_volume_bytes: 0,
        unreadable_volumes_only: false,
        unreadable_volume_entries: 0,
        volumes_unknown: false,
        listed_available_bytes: None,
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
        Err(status) => refused_as(&status),
    }
}

/// The name of a refusal, without what it tells the operator to do.
fn refused_as(status: &Status) -> String {
    let said = status.message().rsplit(": ").next().unwrap();
    said.split("; ").next().unwrap().to_string()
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
    let mut admission = node_with(500, 0).await;
    assert_eq!(
        outcome(admission.reserve_layered_volume_attach(GIB)),
        "layered_volumes_not_counted"
    );
    let measurement = admission.handle.scripted;
    admission.handle.set_monitor(
        CacheDiskAdmissionMonitor::new("unused".into()).with_layered_volume_root("unused".into()),
    );
    admission.handle.scripted = measurement;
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
    assert_eq!(refused_as(&refused.unwrap_err()), "volume_does_not_fit");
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
    assert_eq!(refused_as(&refused.unwrap_err()), "volume_does_not_fit");
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        7 * GIB
    );
}

/// A node that lists `root` and reads 500 GiB free beside each listing.
fn node_over(root: &Path) -> DiskAdmission {
    let free = pplx_space_host_linux::disk::DiskStatus {
        total_bytes: 1024 * GIB,
        free_bytes: 500 * GIB,
        available_bytes: 500 * GIB,
    };
    let measurement = pplx_space_node_disk_admission::CacheDiskMeasurement {
        status: free,
        btrfs: None,
    };
    let mut handle = CacheDiskAdmissionHandle::new_for_test(CacheDiskAdmissionConfig::default());
    handle.set_monitor(CacheDiskAdmissionMonitor::new(root.to_path_buf()));
    handle.listing_probe = Some(measurement);
    DiskAdmission {
        handle,
        pending_reservation_bytes: Arc::default(),
        pending_volume_bytes: Arc::default(),
        unknown_reservations: Arc::default(),
    }
}

async fn list(admission: &DiskAdmission) {
    admission
        .handle
        .list_volume_files_then_release(None)
        .await
        .unwrap();
}

fn held(admission: &DiskAdmission) -> u64 {
    admission.pending_volume_bytes.load(Ordering::Acquire)
}

fn make_volume(root: &Path, name: &str) {
    std::fs::create_dir(root.join(name)).unwrap();
    std::fs::File::create(root.join(name).join("disk.img"))
        .unwrap()
        .set_len(7 * GIB)
        .unwrap();
}

#[tokio::test]
async fn a_volume_is_refused_by_name_while_the_listing_is_unknown() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("files");
    std::fs::write(&root, b"x").unwrap();
    let admission = node_over(&root);
    list(&admission).await;

    assert_eq!(
        outcome(admission.reserve_volume_attach(GIB)),
        "volume_listing_unknown"
    );
    assert_eq!(
        outcome(admission.reserve(DiskAllocationOperation::PrepareSandbox, None)),
        "admitted"
    );
}

#[tokio::test]
async fn room_for_a_new_volume_stays_held_until_a_listing_counts_it() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("files");
    std::fs::create_dir(&root).unwrap();
    let admission = node_over(&root);
    list(&admission).await;
    let reservation = admission.reserve_volume_attach(7 * GIB).unwrap();

    // The root cannot be listed.
    std::fs::remove_dir(&root).unwrap();
    std::fs::write(&root, b"x").unwrap();
    let new = || VolumeEntry::Plain("new".into());
    assert_eq!(
        admission
            .release_after_volume_create(reservation, new())
            .await,
        VolumeRelease::NotCounted
    );
    assert_eq!(held(&admission), 7 * GIB);

    // It lists again, without the volume.
    std::fs::remove_file(&root).unwrap();
    std::fs::create_dir(&root).unwrap();
    list(&admission).await;
    assert_eq!(held(&admission), 7 * GIB);

    make_volume(&root, "new");
    list(&admission).await;
    assert_eq!(held(&admission), 0);

    let reservation = admission.reserve_volume_attach(7 * GIB).unwrap();
    assert_eq!(
        admission
            .release_after_volume_create(reservation, new())
            .await,
        VolumeRelease::Done
    );
    assert_eq!(held(&admission), 0);
}

/// Dropped after one poll and before any: the hold is already handed over.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_volume_create_release_holds_until_the_listing_ends() {
    for poll in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let mut admission = node_over(root.path());
        list(&admission).await;
        let (finish, may_finish) = std::sync::mpsc::channel::<()>();
        admission.handle.before_listing = Some(Arc::new(std::sync::Mutex::new(may_finish)));
        let reservation = admission.reserve_volume_attach(7 * GIB).unwrap();
        make_volume(root.path(), "new");

        let release =
            admission.release_after_volume_create(reservation, VolumeEntry::Plain("new".into()));
        if poll {
            tokio::time::timeout(std::time::Duration::from_millis(50), release)
                .await
                .expect_err("the listing is stalled");
        } else {
            drop(release);
        }
        assert_eq!(held(&admission), 7 * GIB, "polled: {poll}");

        finish.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while held(&admission) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("released after the listing");
    }
}

#[tokio::test]
async fn every_volume_refusal_says_what_to_do() {
    let said = |result: Result<DiskAdmissionReservation, Status>| match result {
        Ok(_) => "admitted".to_string(),
        Err(status) => status.message().to_string(),
    };
    let full = node_with(500, 512).await;
    let unlisted = tempfile::NamedTempFile::new().unwrap();
    let unknown = node_over(unlisted.path());
    list(&unknown).await;

    for (message, name, action) in [
        (
            said(full.reserve(DiskAllocationOperation::PrepareSandbox, None)),
            "disk_committed_to_volumes",
            "use another node",
        ),
        (
            said(full.reserve_volume_attach(GIB)),
            "volume_does_not_fit",
            "use a smaller volume or another node",
        ),
        (
            said(unknown.reserve_volume_attach(GIB)),
            "volume_listing_unknown",
            "see the node-manager log",
        ),
        (
            said(full.reserve_layered_volume_attach(GIB)),
            "layered_volumes_not_counted",
            "run a version that sets one",
        ),
    ] {
        assert!(message.contains(&format!(": {name}; ")), "{message}");
        assert!(message.contains(action), "{message}");
    }
}

#[tokio::test]
async fn an_allocation_made_elsewhere_is_followed_by_a_new_measurement() {
    let root = tempfile::tempdir().unwrap();
    let admission = node_over(root.path());
    list(&admission).await;
    let before = admission.decision().measurement;
    assert!(before.is_some());

    admission.refresh_after_external_allocation().await;

    // This host's own reading, or none: never the one from before.
    assert_ne!(admission.decision().measurement, before);
}

#[test]
fn every_operation_has_its_own_name() {
    use DiskAllocationOperation::*;
    for (operation, name) in [
        (PrepareSandbox, "prepare_sandbox"),
        (PrepareRetainedSandbox, "prepare_retained_sandbox"),
        (PrepareExternalRootfs, "prepare_external_rootfs"),
        (BtrfsReceiveInstance, "btrfs_receive_instance"),
        (VolumeAttach, "attach_volume"),
    ] {
        assert_eq!(operation.as_str(), name);
    }
}

#[tokio::test]
async fn a_volume_refused_for_another_reason_keeps_that_name() {
    let admission = node_with(500, 0).await;
    let _unknown = admission.hold_unknown_reservation();
    assert_eq!(
        outcome(admission.reserve_volume_attach(GIB)),
        CacheDiskAdmissionReason::DiskUnknownStale.as_str()
    );
}

/// Asks for the release of `name` on a runtime that has stopped, which drops
/// the listing task instead of running it.
async fn release_with_no_listing(admission: &DiskAdmission, name: &str) -> VolumeRelease {
    let reservation = admission.reserve_volume_attach(7 * GIB).unwrap();
    let stopped = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let handle = stopped.handle().clone();
    stopped.shutdown_background();
    let release = {
        let _inside = handle.enter();
        admission.release_after_volume_create(reservation, VolumeEntry::Plain(name.into()))
    };
    release.await
}

#[tokio::test]
async fn a_volume_whose_listing_task_fails_is_not_counted() {
    let root = tempfile::tempdir().unwrap();
    let admission = node_over(root.path());
    list(&admission).await;
    make_volume(root.path(), "a");

    let release = release_with_no_listing(&admission, "a").await;
    assert_eq!(release, VolumeRelease::NotCounted);
    assert_eq!(held(&admission), 7 * GIB);

    // A later listing counts it and gives the room back once.
    list(&admission).await;
    assert_eq!(held(&admission), 0);
    list(&admission).await;
    assert_eq!(held(&admission), 0);
}

#[tokio::test]
async fn a_listing_asked_for_before_a_hold_does_not_release_it() {
    let root = tempfile::tempdir().unwrap();
    let mut admission = node_over(root.path());
    list(&admission).await;
    let (finish, may_finish) = std::sync::mpsc::channel::<()>();
    admission.handle.before_listing = Some(Arc::new(std::sync::Mutex::new(may_finish)));
    let earlier = admission.handle.list_volume_files_then_release(None);
    make_volume(root.path(), "a");
    release_with_no_listing(&admission, "a").await;

    finish.send(()).unwrap();
    earlier.await.unwrap();
    assert_eq!(held(&admission), 7 * GIB);
}

mod bad_entry {
    use super::*;

    /// The call that a sandbox start makes, on a node with no volume and one
    /// bad entry in the volume folder: 500 GiB free of 1024 GiB.
    async fn a_new_sandbox_is_admitted(kind: &str, root: &Path) {
        let admission = node_over(root);
        list(&admission).await;
        let new = outcome(admission.reserve(DiskAllocationOperation::PrepareSandbox, None));
        let status = admission.cache_disk_status();
        assert_eq!(
            new, "admitted",
            "{kind}; the node says {}",
            status.admission_reason
        );
    }

    #[tokio::test]
    async fn mgr_a_broken_link_refuses_no_new_sandbox() {
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("/nowhere/at/all", root.path().join("gone")).unwrap();
        a_new_sandbox_is_admitted("broken-link", root.path()).await;
    }

    #[tokio::test]
    async fn control_mgr_an_empty_folder_refuses_no_new_sandbox() {
        let root = tempfile::tempdir().unwrap();
        a_new_sandbox_is_admitted("empty-root", root.path()).await;
    }

    #[tokio::test]
    async fn control_mgr_an_attach_is_still_refused_beside_a_bad_entry() {
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("/nowhere/at/all", root.path().join("gone")).unwrap();
        let admission = node_over(root.path());
        list(&admission).await;
        assert_eq!(
            outcome(admission.reserve_volume_attach(GIB)),
            "volume_does_not_fit"
        );
    }
}
