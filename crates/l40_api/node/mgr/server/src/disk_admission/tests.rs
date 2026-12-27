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
        offer_line_bytes: 0,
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
    let admission = DiskAdmission::new(config, true).await;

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
    let admission = DiskAdmission::new(config, true).await;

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
    // Not started, so that the host's disk is never looked at.
    let mut admission = unstarted(CacheDiskAdmissionHandle::new_for_test(
        CacheDiskAdmissionConfig::default(),
    ));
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
        (80, 0, ["disk_available_warning", OK, OK, OK], NO_FIT),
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
    // The status field is that of real free space. The state says that the
    // volumes leave no room for a new sandbox.
    let status = admission.cache_disk_status();
    assert_eq!(status.effective_statvfs_available_bytes, 392 * GIB);
    assert_eq!(status.admission_reason, "disk_committed_to_volumes");
}

#[tokio::test]
async fn a_volume_being_made_is_held_against_new_work_only() {
    let admission = node_with(150, 0).await;
    let volume = admission.reserve_volume_attach(45 * GIB).unwrap();
    assert_eq!(admission.pending_reservation_bytes(), 0);
    // 105 GiB stay above the 102.4 GiB offer line; a second 45 GiB does not fit.
    assert_eq!(
        outcome(admission.reserve_volume_attach(45 * GIB)),
        "volume_does_not_fit"
    );
    // Counted as pending bytes, the volume would leave 45 GiB and refuse this.
    let restore = DiskAllocationOperation::PrepareRetainedSandbox;
    assert_eq!(
        outcome(admission.reserve(restore, Some(60 * GIB))),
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
    // 370 GiB fit in the free space; with the room beside it they take 393 GiB.
    let volume = admission.reserve_layered_volume_attach(370 * GIB).unwrap();
    assert_eq!(
        admission.pending_volume_bytes.load(Ordering::Acquire),
        393 * GIB + GIB / 8 + 20 * 1024
    );
    drop(volume);
    // 380 GiB would leave 120 GiB; its bound leaves 96 GiB, under the offer line.
    assert_eq!(
        outcome(admission.reserve_layered_volume_attach(380 * GIB)),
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
    unstarted(handle)
}

/// A node over `handle` with nothing held and no first refresh.
fn unstarted(handle: CacheDiskAdmissionHandle) -> DiskAdmission {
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

/// The room stays held while the entry cannot be read, so that it is not left
/// to new sandboxes, which are not judged with an unreadable entry.
#[tokio::test]
async fn room_for_a_new_volume_stays_held_while_its_entry_cannot_be_read() {
    let root = tempfile::tempdir().unwrap();
    let admission = node_over(root.path());
    list(&admission).await;
    let reservation = admission.reserve_volume_attach(390 * GIB).unwrap();
    // A directory where the file must be.
    let file = root.path().join("new").join("disk.img");
    std::fs::create_dir_all(&file).unwrap();

    let release =
        admission.release_after_volume_create(reservation, VolumeEntry::Plain("new".into()));
    assert_eq!(release.await, VolumeRelease::NotCounted);
    assert_eq!(held(&admission), 390 * GIB);
    let sandbox = admission.reserve(DiskAllocationOperation::PrepareSandbox, Some(60 * GIB));
    assert_eq!(outcome(sandbox), "disk_committed_to_volumes");

    std::fs::remove_dir(&file).unwrap();
    std::fs::File::create(&file).unwrap().set_len(GIB).unwrap();
    list(&admission).await;
    assert_eq!(held(&admission), 0);
}

/// An open node: only the attach methods may hold room for a volume.
#[tokio::test]
async fn the_general_reservation_takes_no_volume_attach() {
    let admission = node_with(500, 0).await;
    let answer = admission.reserve(DiskAllocationOperation::VolumeAttach, Some(GIB));
    assert_eq!(
        answer.err().map(|status| status.code()),
        Some(tonic::Code::Internal)
    );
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

fn published(admission: &DiskAdmission) -> (i32, String) {
    let status = admission.cache_disk_status();
    (status.admission_state, status.admission_reason)
}

/// The node stops being offered while its door still admits, and an attach
/// leaves that room free.
#[tokio::test]
async fn volume_promises_close_the_offer_before_the_door() {
    let ready = ProtoCacheDiskAdmissionState::Ready as i32;
    let warning = ProtoCacheDiskAdmissionState::Warning as i32;
    // On 1024 GiB the floor is 51.2 GiB and the offer line 102.4 GiB. The door
    // also holds 8 GiB for the new sandbox itself.
    for (free, volumes, state, reason, door) in [
        (500, 397, ready, "disk_open", "admitted"),
        (500, 398, warning, "disk_committed_to_volumes", "admitted"),
        (500, 440, warning, "disk_committed_to_volumes", "admitted"),
        (
            500,
            441,
            warning,
            "disk_committed_to_volumes",
            "disk_committed_to_volumes",
        ),
        // With no promise, and in the warning band, main's words stand.
        (
            80,
            0,
            warning,
            "disk_available_warning",
            "disk_available_warning",
        ),
        (
            80,
            1,
            warning,
            "disk_available_warning",
            "disk_available_warning",
        ),
    ] {
        let admission = node_with(free, volumes).await;
        let case = format!("{free} GiB free, {volumes} GiB volumes");
        assert_eq!(published(&admission), (state, reason.to_string()), "{case}");
        let answer = admission.reserve(DiskAllocationOperation::PrepareSandbox, None);
        assert_eq!(outcome(answer), door, "{case}");
    }

    let admission = node_with(500, 300).await;
    let room = 200 * GIB - admission.decision().offer_line_bytes;
    let over = admission.reserve_volume_attach(room + 1);
    assert_eq!(outcome(over), "volume_does_not_fit");
    let attached = admission.reserve_volume_attach(room).unwrap();
    assert_eq!(published(&admission), (ready, "disk_open".to_string()));
    drop(attached);
}

/// A node over `root` whose disk the listing job reads as `measurement`.
async fn node_reading(
    root: &Path,
    volume_devices: bool,
    measurement: pplx_space_node_disk_admission::CacheDiskMeasurement,
) -> DiskAdmission {
    let mut admission = node_over(root);
    admission.handle.set_monitor(
        CacheDiskAdmissionMonitor::new(root.to_path_buf()).with_volumes(volume_devices),
    );
    admission.handle.listing_probe = Some(measurement);
    list(&admission).await;
    admission
}

const FULL: &str = "disk_available_below_threshold";
const LOW: &str = "disk_available_warning";
const OPEN: &str = "disk_open";
const ADMITTED: &str = "admitted";

/// From `free` GiB up to the next row: the published state and reason, and what
/// the door answers a new sandbox.
type Answer = (
    u64,
    ProtoCacheDiskAdmissionState,
    &'static str,
    &'static str,
);

/// What a node answered before volumes were counted, on a disk of `total` GiB
/// with or without a btrfs reading. Printed from that code, not worked out here.
fn answers_without_volume_accounting() -> [(u64, bool, Vec<Answer>); 6] {
    use ProtoCacheDiskAdmissionState::{Full, Ready, Warning};
    [
        (
            100,
            false,
            vec![
                (0, Full, FULL, FULL),
                (5, Warning, LOW, FULL),
                (10, Ready, OPEN, FULL),
                (13, Ready, OPEN, ADMITTED),
            ],
        ),
        (
            100,
            true,
            vec![
                (0, Full, FULL, FULL),
                (50, Ready, OPEN, FULL),
                (58, Ready, OPEN, ADMITTED),
            ],
        ),
        (
            500,
            false,
            vec![
                (0, Full, FULL, FULL),
                (25, Warning, LOW, FULL),
                (33, Warning, LOW, LOW),
                (50, Ready, OPEN, ADMITTED),
            ],
        ),
        (
            500,
            true,
            vec![
                (0, Full, FULL, FULL),
                (50, Ready, OPEN, FULL),
                (58, Ready, OPEN, ADMITTED),
            ],
        ),
        (
            1024,
            false,
            vec![
                (0, Full, FULL, FULL),
                (52, Warning, LOW, FULL),
                (60, Warning, LOW, LOW),
                (103, Ready, OPEN, ADMITTED),
            ],
        ),
        (
            1024,
            true,
            vec![
                (0, Full, FULL, FULL),
                (52, Warning, LOW, FULL),
                (60, Warning, LOW, LOW),
                (103, Ready, OPEN, ADMITTED),
            ],
        ),
    ]
}

/// With volumes off the node answers as it did before volumes were counted, at
/// every level of free space, also over files left in the folder.
#[tokio::test]
async fn with_volumes_off_the_node_answers_from_free_space_only() {
    let empty = tempfile::tempdir().unwrap();
    let left = tempfile::tempdir().unwrap();
    std::fs::create_dir(left.path().join("left")).unwrap();
    std::fs::File::create(left.path().join("left").join("disk.img"))
        .unwrap()
        .set_len(2048 * GIB)
        .unwrap();
    let usage = pplx_space_btrfs::FilesystemUsage {
        device_unallocated_bytes: 10 * GIB,
        metadata_total_bytes: 2 * GIB,
        metadata_used_bytes: GIB,
        data_total_bytes: 100 * GIB,
        data_used_bytes: 50 * GIB,
    };
    let mut on_differs = 0;
    for (total, btrfs, answers) in answers_without_volume_accounting() {
        let mut measurement = pplx_space_node_disk_admission::CacheDiskMeasurement {
            status: pplx_space_host_linux::disk::DiskStatus {
                total_bytes: total * GIB,
                free_bytes: 0,
                available_bytes: 0,
            },
            btrfs: btrfs.then_some(usage),
        };
        let mut off = node_reading(left.path(), false, measurement).await;
        let mut on_left = node_reading(left.path(), true, measurement).await;
        let mut on_empty = node_reading(empty.path(), true, measurement).await;
        for free in 0..=total {
            measurement.status.free_bytes = free * GIB;
            measurement.status.available_bytes = free * GIB;
            for node in [&mut off, &mut on_left, &mut on_empty] {
                node.handle.listing_probe = Some(measurement);
                list(node).await;
            }
            let &(_, state, reason, door) = answers.iter().rfind(|row| row.0 <= free).unwrap();
            let said = (state as i32, reason.to_string());
            let answered = match door {
                ADMITTED => ADMITTED.to_string(),
                name => format!("node disk admission rejected prepare_sandbox: {name}"),
            };
            let case = format!("{free} of {total} GiB, btrfs {btrfs}");
            for node in [&off, &on_empty] {
                assert_eq!(published(node), said, "{case}");
                let asked = node.reserve(DiskAllocationOperation::PrepareSandbox, None);
                let asked =
                    asked.map_or_else(|s| s.message().to_string(), |_| ADMITTED.to_string());
                assert_eq!(asked, answered, "{case}");
            }
            on_differs += u64::from(published(&on_left) != said);
        }
        assert_eq!(
            outcome(off.reserve_volume_attach(GIB)),
            "volumes_off",
            "{total} GiB"
        );
    }
    // The same files do change what a node with volumes on publishes.
    assert!(on_differs > 0);
}

#[tokio::test]
async fn the_volume_setting_reaches_the_monitor() {
    // Off, so that the start does not look at the host's disk.
    let config = CacheDiskAdmissionConfig {
        enabled: false,
        ..CacheDiskAdmissionConfig::default()
    };
    for on in [false, true] {
        let admission = DiskAdmission::new(config, on).await;
        assert_eq!(admission.handle.counts_volumes(), on);
    }
}
