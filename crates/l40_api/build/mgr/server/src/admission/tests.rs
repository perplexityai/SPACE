use super::*;

#[test]
fn marker_path_appends_suffix_to_the_database_path() {
    assert_eq!(
        drain_marker_path(Path::new("/var/lib/space/build-manager.db")),
        PathBuf::from("/var/lib/space/build-manager.db.draining")
    );
}

#[test]
fn operator_drain_is_idempotent_persisted_and_reversible() {
    let dir = tempfile::tempdir().unwrap();
    let marker = drain_marker_path(&dir.path().join("build-manager.db"));
    let admission = Admission::persisted(marker.clone()).unwrap();
    assert!(!admission.snapshot().closed());

    admission.set_operator_draining(true).unwrap();
    admission.set_operator_draining(true).unwrap();
    assert!(admission.snapshot().closed());
    assert!(marker.exists());

    // A restarted process on the same node starts draining.
    let restarted = Admission::persisted(marker.clone()).unwrap();
    assert_eq!(
        restarted.snapshot(),
        AdmissionState {
            operator_draining: true,
            drain_persisted: true,
            shutting_down: false,
            epoch: 0,
        }
    );

    restarted.set_operator_draining(false).unwrap();
    restarted.set_operator_draining(false).unwrap();
    assert!(!restarted.snapshot().closed());
    assert!(!marker.exists());
    assert!(!Admission::persisted(marker).unwrap().snapshot().closed());
}

#[test]
fn shutdown_cannot_be_reopened_by_an_undrain() {
    let admission = Admission::in_memory();
    admission.set_operator_draining(true).unwrap();
    admission.begin_shutdown();

    assert!(matches!(
        admission.set_operator_draining(false),
        Err(SetDrainingError::ShuttingDown)
    ));
    assert!(admission.snapshot().closed());
    // Draining again during shutdown stays a harmless no-op.
    admission.set_operator_draining(true).unwrap();
    assert!(admission.snapshot().shutting_down);
}

#[test]
fn failed_marker_write_still_closes_admission() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir
        .path()
        .join("missing-dir")
        .join("build-manager.db.draining");
    let admission = Admission::persisted(marker).unwrap();

    assert!(matches!(
        admission.set_operator_draining(true),
        Err(SetDrainingError::Persist { .. })
    ));
    assert!(admission.snapshot().closed());
    assert!(
        !admission.snapshot().retirement_fenced(),
        "a drain a restart would lose must not fence the node for retirement"
    );

    std::fs::create_dir(dir.path().join("missing-dir")).unwrap();
    admission.set_operator_draining(true).unwrap();
    assert!(admission.snapshot().retirement_fenced());
}

#[test]
fn failed_marker_removal_keeps_admission_closed() {
    let dir = tempfile::tempdir().unwrap();
    // A directory where the marker should be cannot be removed as a file.
    let marker = dir.path().join("build-manager.db.draining");
    std::fs::create_dir(&marker).unwrap();
    let admission = Admission::persisted(marker).unwrap();
    assert!(admission.snapshot().closed());
    assert!(admission.snapshot().retirement_fenced());

    assert!(matches!(
        admission.set_operator_draining(false),
        Err(SetDrainingError::Persist { .. })
    ));
    assert!(admission.snapshot().closed());
    assert!(
        !admission.snapshot().retirement_fenced(),
        "a failed undrain may already have removed the marker"
    );
}

#[test]
fn a_peer_undrain_on_a_shared_store_removes_the_marker_for_both() {
    let dir = tempfile::tempdir().unwrap();
    let marker = drain_marker_path(&dir.path().join("build-manager.db"));
    let first = Admission::persisted(marker.clone()).unwrap();
    let second = Admission::persisted(marker).unwrap();
    first.set_operator_draining(true).unwrap();
    second.set_operator_draining(true).unwrap();
    assert!(second.marker_present().unwrap());

    first.set_operator_draining(false).unwrap();
    assert!(second.snapshot().retirement_fenced());
    assert!(
        !second.marker_present().unwrap(),
        "the cached fence alone must not stand in for the shared marker"
    );
}

#[test]
fn undrain_retry_after_the_marker_is_gone_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let marker = drain_marker_path(&dir.path().join("build-manager.db"));
    let admission = Admission::persisted(marker.clone()).unwrap();
    admission.set_operator_draining(true).unwrap();
    std::fs::remove_file(&marker).unwrap();
    admission.set_operator_draining(false).unwrap();
    assert!(!admission.snapshot().closed());
}

#[test]
fn every_change_moves_the_epoch_so_a_redrain_is_not_the_same_drain() {
    let dir = tempfile::tempdir().unwrap();
    let admission =
        Admission::persisted(drain_marker_path(&dir.path().join("build-manager.db"))).unwrap();

    admission.set_operator_draining(true).unwrap();
    let first = admission.snapshot();
    admission.set_operator_draining(false).unwrap();
    admission.set_operator_draining(true).unwrap();
    let second = admission.snapshot();
    // Both read as the same fenced state; only the epoch shows the reopen.
    assert!(first.retirement_fenced() && second.retirement_fenced());
    assert_ne!(first.epoch, second.epoch);

    admission.begin_shutdown();
    assert_ne!(second.epoch, admission.snapshot().epoch);
}
