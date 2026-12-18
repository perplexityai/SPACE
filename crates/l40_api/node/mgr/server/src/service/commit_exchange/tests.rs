use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::*;
use crate::service::artifact_fs::{self, btrfs};

fn refuse_if_booted_from(
    booted: Option<FileIdentity>,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    let booted = match booted {
        None => JailRootfs::Absent,
        Some(id) => JailRootfs::Resolved(BootedFiles::File(id)),
    };
    refuse_if_booted_for(booted, snapshot_dir, snapshot_dir)
}

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const MIB: usize = 1 << 20;

/// A disposable cache on real btrfs laid out as on a node: the sandbox's
/// `instance/` holds E0, `snapshots/` is empty, and its attempt namespace
/// directory is ready for the clone. `None` unless opted in.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    sandbox: File,
    attempt_root: AttemptRoot,
    disk: AttemptDisk,
}

impl Fixture {
    fn new() -> Option<Self> {
        let root = crate::device_backing::tests::btrfs_fixture_dir()?;
        let temp = tempfile::tempdir_in(root).unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = top.join("firecracker/sandboxes").join(SANDBOX);
        std::fs::create_dir_all(&root).unwrap();
        let sandbox = trusted_paths::open_directory(&root).unwrap();
        let attempt_root = AttemptRoot::at(&top);
        btrfs::create(&sandbox, "instance".as_ref()).unwrap();
        std::fs::write(root.join("instance/rootfs.ext4"), vec![b'0'; MIB]).unwrap();
        std::fs::create_dir(root.join("snapshots")).unwrap();
        let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
        attempt_root.create(disk.sandbox_id()).unwrap();
        Some(Self {
            _temp: temp,
            root,
            sandbox,
            attempt_root,
            disk,
        })
    }

    fn dirs(&self) -> AttemptDirs {
        self.attempt_root.open(self.disk.sandbox_id()).unwrap()
    }

    fn attempts(&self) -> File {
        self.dirs().attempts.unwrap()
    }

    fn attempts_path(&self) -> PathBuf {
        self.attempt_root.attempt_path(self.disk.sandbox_id(), "")
    }

    fn snapshots(&self) -> File {
        trusted_paths::open_directory(&self.root.join("snapshots")).unwrap()
    }

    fn instance(&self) -> File {
        trusted_paths::open_directory(&self.root.join("instance")).unwrap()
    }

    fn clone_path(&self) -> PathBuf {
        self.attempts_path().join(self.disk.snapshot_name())
    }

    /// What sbx-mgr's CreateBtrfsSnapshot{writable} makes.
    fn make_clone(&self, readonly: bool) -> File {
        let name = self.disk.snapshot_name();
        btrfs::snapshot(&self.instance(), &self.attempts(), name.as_ref(), readonly).unwrap();
        trusted_paths::open_directory(&self.clone_path()).unwrap()
    }

    /// Bind the clone's rootfs where the jail would, and return its identity.
    fn boot(&self, clone: &File) -> (PathBuf, Option<FileIdentity>) {
        let rootfs = trusted_paths::open_regular_file(clone, ROOTFS.as_ref()).unwrap();
        let target =
            trusted_paths::open_bind_target(&self.sandbox, "jail-rootfs".as_ref()).unwrap();
        trusted_paths::bind_pinned_files(&rootfs, &target).unwrap();
        (
            self.root.join("jail-rootfs"),
            file_identity(&self.sandbox, "jail-rootfs").unwrap(),
        )
    }

    fn remove_subvolumes(&self) {
        for parent in [self.snapshots(), self.attempts()] {
            for name in artifact_fs::entries(&parent).unwrap() {
                artifact_fs::remove_at(&parent, &name).unwrap();
            }
        }
        artifact_fs::remove_at(&self.sandbox, "instance".as_ref()).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Ensure bind mounts and btrfs subvolumes are released on unwind so a
        // failed assertion cannot leave the shared CI btrfs fixture busy.
        for mount in [
            self.root.join("jail-rootfs"),
            self.root.join("jail").join(ROOTFS),
        ] {
            let _ = crate::service::cleanup_helpers::unmount_if_present(&mount);
        }
        if let Ok(snapshots) = trusted_paths::open_directory(&self.root.join("snapshots"))
            && let Ok(entries) = artifact_fs::entries(&snapshots)
        {
            for name in entries {
                let _ = artifact_fs::remove_at(&snapshots, &name);
            }
        }
        let _ = artifact_fs::remove_at(&self.sandbox, "instance".as_ref());
    }
}

fn first_byte(path: &Path) -> u8 {
    let mut byte = [0];
    File::open(path).unwrap().read_exact(&mut byte).unwrap();
    byte[0]
}

fn sandbox_id() -> pplx_space_sandbox_model::SandboxId {
    trusted_paths::canonical_sandbox_id(SANDBOX).unwrap()
}

fn code<T: std::fmt::Debug>(result: Result<T, Status>) -> tonic::Code {
    result.unwrap_err().code()
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_booted_clone_commits_into_instance_with_its_open_writers_and_retries_cleanly() {
    let Some(fx) = Fixture::new() else { return };
    let disk = &fx.disk;
    assert_eq!(
        launch_source::inspect(&fx.dirs(), disk).unwrap(),
        AttemptDiskState::Absent
    );
    assert_eq!(
        code(commit_in(&fx.dirs(), disk, None)),
        tonic::Code::NotFound
    );

    let clone = fx.make_clone(false);
    launch_source::open_pending_clone(&fx.dirs(), disk).unwrap();
    assert_eq!(
        launch_source::inspect(&fx.dirs(), disk).unwrap(),
        AttemptDiskState::Pending
    );
    let (jail, booted) = fx.boot(&clone);

    // Only the VM that boots from this clone can publish it.
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap();
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(commit_in(&fx.dirs(), disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    assert_eq!(
        launch_source::inspect(&fx.dirs(), disk).unwrap(),
        AttemptDiskState::Pending
    );
    // Deleting the clone under the running VM is refused; other snapshots aren't affected.
    assert_eq!(
        code(refuse_if_booted_from(booted, &fx.clone_path())),
        tonic::Code::FailedPrecondition
    );
    refuse_if_booted_from(booted, &fx.root.join("instance")).unwrap();
    refuse_if_booted_from(None, &fx.clone_path()).unwrap();
    // A delete goes only through the snapshot the booted check examined.
    let spare = fx.root.join("snapshots/spare");
    let moved = fx.root.join("snapshots/moved");
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    let checked = refuse_if_booted_from(booted, &spare).unwrap().unwrap();
    std::fs::rename(&spare, &moved).unwrap();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    for path in [spare.clone(), spare.join(ROOTFS)] {
        assert_eq!(code(remove_checked(&checked, &path)), tonic::Code::Aborted);
    }
    assert!(spare.join(ROOTFS).exists());
    artifact_fs::remove_at(&fx.snapshots(), "spare".as_ref()).unwrap();
    std::fs::rename(&moved, &spare).unwrap();
    assert!(remove_checked(&checked, &spare.join(ROOTFS)).unwrap());
    assert!(remove_checked(&checked, &spare).unwrap());
    assert!(!spare.exists());
    // Absent when checked: a snapshot moved in afterwards isn't deleted.
    let absent = refuse_if_booted_from(booted, &spare).unwrap().unwrap();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    assert!(!remove_checked(&absent, &spare).unwrap());
    assert!(spare.join(ROOTFS).exists());
    artifact_fs::remove_at(&fx.snapshots(), "spare".as_ref()).unwrap();
    // A launch retry adopts the resident VM only when it runs on this clone.
    resident_boots_from(&fx.dirs(), disk, booted).unwrap();
    let wp = Some(BootedFiles::PlaintextComposite([booted.unwrap(), (0, 0)]));
    let fp = tonic::Code::FailedPrecondition;
    assert_eq!(code(resident_boots_from_booted(&fx.dirs(), disk, wp)), fp);
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(resident_boots_from(&fx.dirs(), disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(resident_boots_from(&fx.dirs(), &other, booted)),
        tonic::Code::FailedPrecondition
    );

    // Writers opened before the commit: the jail bind, an fd and a loop device.
    let mut writer = std::fs::OpenOptions::new().write(true).open(&jail).unwrap();
    let backing = crate::device_backing::Backing::require(
        crate::device_backing::Backing::open(&fx.clone_path().join(ROOTFS), true).unwrap(),
    )
    .unwrap();
    let loop_device = crate::device_backing::LoopDevice::attach(&backing, false).unwrap();

    assert!(!commit_in(&fx.dirs(), disk, booted).unwrap());
    assert_eq!(
        launch_source::inspect(&fx.dirs(), disk).unwrap(),
        AttemptDiskState::Committed
    );

    writer.write_all(b"1").unwrap();
    writer.sync_all().unwrap();
    let mut device = std::fs::OpenOptions::new()
        .write(true)
        .open(loop_device.path())
        .unwrap();
    device.seek(SeekFrom::Start(MIB as u64 - 1)).unwrap();
    device.write_all(b"1").unwrap();
    device.sync_all().unwrap();
    drop(device);
    let published = fx.root.join("instance").join(ROOTFS);
    assert_eq!(first_byte(&published), b'1');
    let bytes = std::fs::read(&published).unwrap();
    assert_eq!(bytes[MIB - 1], b'1');
    assert_eq!(file_identity(&fx.instance(), ROOTFS).unwrap(), booted);

    // E0 is intact under the clone's name and sealed against writes.
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    // A torn read sees one subvolume under both names; inspect retries it.
    assert!(launch_source::same_subvolume(&fx.instance(), &clone).unwrap());
    assert!(!launch_source::same_subvolume(&fx.instance(), &displaced).unwrap());
    assert!(btrfs::is_readonly(&displaced).unwrap());
    assert!(
        std::fs::read(fx.clone_path().join(ROOTFS))
            .unwrap()
            .iter()
            .all(|b| *b == b'0')
    );
    // A committed attempt can't be launched again from the displaced E0.
    assert_eq!(
        code(launch_source::open_pending_clone(&fx.dirs(), disk)),
        tonic::Code::FailedPrecondition
    );
    // A retry, even from a node-mgr that lost track of the VM, confirms.
    assert!(commit_in(&fx.dirs(), disk, booted).unwrap());
    assert!(commit_in(&fx.dirs(), disk, None).unwrap());
    resident_boots_from(&fx.dirs(), disk, booted).unwrap();
    // A retry isn't confirmed for a VM running on anything but instance/.
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    let elsewhere = file_identity(&displaced, ROOTFS).unwrap();
    assert_eq!(
        code(commit_in(&fx.dirs(), disk, elsewhere)),
        tonic::Code::FailedPrecondition
    );
    // The displaced E0 isn't running, so sbx-mgr may delete it.
    refuse_if_booted_from(booted, &fx.clone_path()).unwrap();

    drop(loop_device);
    drop(backing);
    drop(writer);
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_commit_interrupted_after_the_exchange_seals_on_retry() {
    let Some(fx) = Fixture::new() else { return };
    let clone = fx.make_clone(false);
    let (jail, _booted) = fx.boot(&clone);
    rustix::fs::renameat_with(
        fx.attempts(),
        OsStr::new(&fx.disk.snapshot_name()),
        &fx.sandbox,
        "instance",
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .unwrap();
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    assert!(!btrfs::is_readonly(&displaced).unwrap());
    // The restarted node-mgr may not see the VM, which doesn't matter once exchanged.
    assert!(commit_in(&fx.dirs(), &fx.disk, None).unwrap());
    assert!(btrfs::is_readonly(&displaced).unwrap());
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn an_exchange_that_publishes_a_replaced_name_is_reverted_only_when_instance_is_known() {
    let Some(fx) = Fixture::new() else { return };
    let (name, attempts, instance) = (fx.disk.snapshot_name(), fx.attempts(), fx.instance());
    let clone = fx.make_clone(false);
    // A root writer replaces the validated clone's name before the exchange.
    std::fs::rename(fx.clone_path(), fx.attempts_path().join("moved")).unwrap();
    btrfs::create(&attempts, name.as_ref()).unwrap();
    let held = |name: &str| artifact_fs::directory(&fx.attempts(), name.as_ref()).unwrap();
    let replacement = held(&name);
    let result = exchange_published(&fx.sandbox, &attempts, &name, &instance, &clone);
    assert_eq!(code(result), tonic::Code::Aborted);
    assert!(launch_source::same_subvolume(&fx.instance(), &instance).unwrap());
    assert!(launch_source::same_subvolume(&held(&name), &replacement).unwrap());
    // Unless the name then holds the validated instance/, nothing is reverted.
    let unknown = held("moved");
    let result = exchange_published(&fx.sandbox, &attempts, &name, &unknown, &clone);
    assert_eq!(code(result), tonic::Code::Internal);
    assert!(launch_source::same_subvolume(&fx.instance(), &replacement).unwrap());
    assert!(launch_source::same_subvolume(&held(&name), &instance).unwrap());
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn clones_that_cant_boot_safely_are_refused_and_leave_instance_alone() {
    let Some(fx) = Fixture::new() else { return };
    let disk = &fx.disk;
    let refused = |fx: &Fixture| {
        assert_eq!(
            code(launch_source::open_pending_clone(&fx.dirs(), &fx.disk)),
            tonic::Code::FailedPrecondition
        );
        assert!(
            std::fs::read(fx.root.join("instance").join(ROOTFS))
                .unwrap()
                .iter()
                .all(|b| *b == b'0')
        );
    };

    // Read-only.
    fx.make_clone(true);
    refused(&fx);
    artifact_fs::remove_at(&fx.attempts(), disk.snapshot_name().as_ref()).unwrap();

    // Encrypted: either the LUKS COW or the plaintext pool COW.
    for cow in launch_source::ENCRYPTED_DISK_FILES {
        fx.make_clone(false);
        std::fs::write(fx.clone_path().join(cow), b"cow").unwrap();
        refused(&fx);
        artifact_fs::remove_at(&fx.attempts(), disk.snapshot_name().as_ref()).unwrap();
    }

    // No rootfs.
    fx.make_clone(false);
    std::fs::remove_file(fx.clone_path().join(ROOTFS)).unwrap();
    refused(&fx);
    artifact_fs::remove_at(&fx.attempts(), disk.snapshot_name().as_ref()).unwrap();

    // Stale: the clone predates a restore that replaced instance/.
    fx.make_clone(false);
    std::fs::rename(fx.root.join("instance"), fx.root.join("restored-from")).unwrap();
    let restored_from = trusted_paths::open_directory(&fx.root.join("restored-from")).unwrap();
    btrfs::snapshot(&restored_from, &fx.sandbox, "instance".as_ref(), false).unwrap();
    refused(&fx);
    assert_eq!(
        code(launch_source::inspect(&fx.dirs(), disk)),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        code(commit_in(&fx.dirs(), disk, None)),
        tonic::Code::FailedPrecondition
    );
    artifact_fs::remove_at(&fx.sandbox, "restored-from".as_ref()).unwrap();

    // Planted: an unrelated subvolume under the clone's name.
    artifact_fs::remove_at(&fx.attempts(), disk.snapshot_name().as_ref()).unwrap();
    btrfs::create(&fx.attempts(), disk.snapshot_name().as_ref()).unwrap();
    std::fs::write(fx.clone_path().join(ROOTFS), b"planted").unwrap();
    refused(&fx);
    fx.remove_subvolumes();
}

/// Descriptors this process holds on anything below `root` (the fixture
/// itself keeps `root` open).
fn open_under(root: &Path) -> Vec<PathBuf> {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target.starts_with(root) && target != root)
        .collect()
}

fn mounted_at(path: &Path) -> bool {
    let path = path.to_str().unwrap();
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .any(|line| line.split(' ').nth(4) == Some(path))
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_refused_clone_leaves_the_jail_without_a_target_mount_or_descriptor() {
    let Some(fx) = Fixture::new() else { return };
    let jail = fx.root.join("jail");
    std::fs::create_dir(&jail).unwrap();
    let target = jail.join("rootfs.ext4");
    let bind = || {
        launch_source::bind_rootfs(
            || launch_source::open_clone_rootfs_in(&fx.dirs(), &fx.disk),
            &jail,
        )
    };

    // Missing, then planted: refused before the jail is opened.
    for (plant, refusal) in [
        (false, tonic::Code::NotFound),
        (true, tonic::Code::FailedPrecondition),
    ] {
        if plant {
            btrfs::create(&fx.attempts(), fx.disk.snapshot_name().as_ref()).unwrap();
            std::fs::write(fx.clone_path().join(ROOTFS), b"planted").unwrap();
        }
        assert_eq!(code(bind()), refusal);
        assert_eq!(std::fs::read_dir(&jail).unwrap().count(), 0);
        assert!(!mounted_at(&target));
        assert_eq!(open_under(&fx.root), Vec::<PathBuf>::new());
    }
    artifact_fs::remove_at(&fx.attempts(), fx.disk.snapshot_name().as_ref()).unwrap();

    // Control: a pending clone binds, and the same checks see it.
    fx.make_clone(false);
    bind().unwrap();
    assert!(mounted_at(&target));
    assert!(crate::service::cleanup_helpers::unmount_if_present(&target).unwrap());
    assert!(!mounted_at(&target));
    std::fs::remove_file(&target).unwrap();
    assert_eq!(open_under(&fx.root), Vec::<PathBuf>::new());
    fx.remove_subvolumes();
}

#[tokio::test]
async fn a_commit_is_refused_as_busy_while_other_artifact_work_holds_the_sandbox() {
    let service = crate::service::tests::service_tests::service_for_unit_tests().await;
    let held = service.lock_sandbox_artifacts(SANDBOX).await.unwrap();
    let mut request = Request::new(CommitAttemptDiskRequest {
        sandbox_id: SANDBOX.into(),
        attempt_id: ATTEMPT.into(),
        execution_fence: None,
    });
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
    // A concurrent commit or snapshot deletion holds this same lock.
    let error = service.commit_attempt_disk(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(
        error.message().contains(
            pplx_space_rpc_contracts::artifact_backup_signals::NODE_MANAGER_SANDBOX_BUSY_MARKER
        ),
        "{error}"
    );
    drop(held);
    drop(
        service
            .pool
            .try_claim_sandbox_mutation(SANDBOX)
            .expect("a refused commit retained a sandbox claim"),
    );
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_pending_clone_is_never_captured_restored_or_joined_by_a_second_trial() {
    let Some(fx) = Fixture::new() else { return };
    let name = fx.disk.snapshot_name();
    let clone = fx.make_clone(false);
    let (jail, booted) = fx.boot(&clone);
    let booted = booted.unwrap();
    assert_eq!(
        code(refuse_resident_trial_in(
            &fx.sandbox,
            Some(&fx.attempts()),
            booted
        )),
        tonic::Code::FailedPrecondition
    );
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap().unwrap();
    refuse_resident_trial_in(&fx.sandbox, Some(&fx.attempts()), instance_rootfs).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    refuse_restore_of_trial_clone("d-operation-other").unwrap();
    let snapshots_dir = fx.attempts();
    assert_eq!(
        code(launch_source::refuse_trial_clones_except(
            &snapshots_dir,
            None
        )),
        tonic::Code::FailedPrecondition
    );

    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(launch_source::refuse_other_trial_clones(&fx.dirs(), &other)),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_other_trial_clones(&fx.dirs(), &fx.disk).unwrap();
    launch_source::open_clone_rootfs_in(&fx.dirs(), &fx.disk).unwrap();
    // A second trial boots neither disk, since the config is the first's.
    let second = other.snapshot_name();
    btrfs::snapshot(&fx.instance(), &fx.attempts(), second.as_ref(), false).unwrap();
    for disk in [&fx.disk, &other] {
        let refused = launch_source::open_clone_rootfs_in(&fx.dirs(), disk);
        assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    }
    artifact_fs::remove_at(&fx.attempts(), second.as_ref()).unwrap();
    launch_source::prepare_pinned_clone_in(&fx.dirs(), &fx.disk, 4242).unwrap();
    let owner =
        |path: &Path| std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(path).unwrap());
    assert_eq!(owner(&fx.clone_path()), 4242);
    assert_eq!(owner(&fx.clone_path().join(ROOTFS)), 4242);
    assert_ne!(owner(&fx.root.join("instance").join(ROOTFS)), 4242);

    // Once committed, the sealed displaced copy blocks neither the next
    // attempt nor an ordinary preparation, but a restore from it would still
    // read as this attempt's commit. The VM's disk is instance/'s.
    assert!(!commit_in(&fx.dirs(), &fx.disk, Some(booted)).unwrap());
    refuse_resident_trial_in(&fx.sandbox, Some(&fx.attempts()), booted).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_trial_clones_except(&snapshots_dir, None).unwrap();
    launch_source::refuse_other_trial_clones(&fx.dirs(), &other).unwrap();
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
fn a_cache_delete_inside_a_snapshot_checks_that_snapshot() {
    let snapshots = Path::new("/c/s/snapshots");
    let clone = snapshots.join("d-operation-attempt-x");
    assert_eq!(
        booted_candidate(snapshots, &clone.join(ROOTFS)).as_deref(),
        Some(clone.as_path())
    );
    assert_eq!(
        booted_candidate(snapshots, &clone).as_deref(),
        Some(clone.as_path())
    );
    assert_eq!(booted_candidate(snapshots, snapshots), None);
    assert_eq!(
        booted_candidate(snapshots, Path::new("/c/s/snapshot")),
        None
    );
}

/// Detach the jail's rootfs bind through the portable helper, so this module
/// compiles where `nix::mount::umount` doesn't exist.
fn unmount(jail: &Path) {
    assert!(crate::service::cleanup_helpers::unmount_existing_path(jail).unwrap());
}

/// A lookup that fails with something other than ENOENT; ENOTDIR stands in
/// for EIO, which `Path::exists` would also have read as "absent".
fn failing_lookup(temp: &tempfile::TempDir) -> PathBuf {
    let file = temp.path().join("not-a-directory");
    std::fs::write(&file, "").unwrap();
    file.join("jail")
}

#[test]
fn a_failed_jail_lookup_keeps_the_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let snapshot = temp.path().join("snapshot");
    std::fs::create_dir(&snapshot).unwrap();
    std::fs::write(snapshot.join(ROOTFS), "disk").unwrap();
    let delete = |path: &Path| Ok(std::fs::remove_dir_all(path).is_ok());

    let refused = delete_unless_booted(&failing_lookup(&temp), &snapshot, |_| {
        unreachable!("a failed lookup never deletes")
    });
    assert!(refused.is_err(), "{refused:?}");
    booted_files_at(&failing_lookup(&temp)).unwrap_err();
    assert_eq!(std::fs::read(snapshot.join(ROOTFS)).unwrap(), b"disk");

    // A confirmed absence means no VM, so the delete goes ahead.
    let absent = temp.path().join("no-jail");
    assert_eq!(booted_files_at(&absent).unwrap(), None);
    assert!(delete_unless_booted(&absent, &snapshot, delete).unwrap());
    assert!(!snapshot.exists());
    assert!(!delete_unless_booted(&absent, &snapshot, delete).unwrap());
}

#[test]
fn a_vm_booted_from_instance_is_captured_without_reading_snapshots() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("instance")).unwrap();
    std::fs::write(temp.path().join("instance").join(ROOTFS), "disk").unwrap();
    std::fs::write(temp.path().join("other.ext4"), "disk").unwrap();
    // ENOTDIR stands in for an unreadable snapshots/.
    std::fs::write(temp.path().join(SNAPSHOTS), "").unwrap();
    let sandbox = File::open(temp.path()).unwrap();
    let instance = File::open(temp.path().join("instance")).unwrap();
    let booted = file_identity(&instance, ROOTFS).unwrap().unwrap();
    refuse_resident_trial_in(&sandbox, None, booted).unwrap();
    // Any other disk still needs snapshots/, so the failed lookup refuses.
    let other = file_identity(&sandbox, "other.ext4").unwrap().unwrap();
    refuse_resident_trial_in(&sandbox, None, other).unwrap_err();
    // A failed jail lookup still refuses the capture before any shortcut.
    refuse_resident_trial_at(
        &failing_lookup(&temp),
        &AttemptRoot::at(temp.path()),
        &sandbox_id().to_string(),
    )
    .unwrap_err();
}

fn sysfs_err(_: &FileStat) -> Result<Option<ResolvedComposite>, Status> {
    Err(artifact_fs::error(std::io::Error::other("sysfs EIO")))
}

#[test]
fn non_btrfs_and_ambiguous_names_stay_fail_closed_when_backing_lookup_fails() {
    use std::os::unix::ffi::OsStrExt;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let (jail, snaps) = (root.join("jail"), root.join(SNAPSHOTS));
    let mk = |p: &Path| std::fs::create_dir_all(p).unwrap();
    let no_del = |_: &Path| unreachable!();
    mk(&jail);
    mk(&snaps);
    std::fs::write(jail.join(ROOTFS), "jail").unwrap();
    let cls = |m, r| classify_jail_rootfs((1, 2), m, r);
    assert!(matches!(
        read_jail_rootfs(&jail, sysfs_err),
        Ok(JailRootfs::UnresolvedBacking(..))
    ));
    assert!(matches!(
        cls(libc::S_IFBLK, Ok(None)),
        JailRootfs::UnresolvedBacking((1, 2), true, _)
    ));
    assert!(matches!(
        cls(libc::S_IFREG, Ok(None)),
        JailRootfs::Resolved(BootedFiles::File((1, 2)))
    ));

    // Resolved composites (encrypted & warm-pool plaintext) refuse a nested COW/backing.
    let holder = snaps.join("d-1m-20990101T000500Z");
    mk(&holder.join("nested"));
    std::fs::write(holder.join("nested/moved-cow.bin"), "cow").unwrap();
    let cow = file_identity(&File::open(holder.join("nested")).unwrap(), "moved-cow.bin")
        .unwrap()
        .unwrap();
    for res in [
        ResolvedComposite::Encrypted(Backings {
            origin: (0, 0),
            cow,
        }),
        ResolvedComposite::Plaintext([(0, 0), cow]),
    ] {
        let r = delete_unless_booted_with(&jail, &holder, |_| Ok(Some(res)), no_del);
        assert_eq!(code(r), tonic::Code::FailedPrecondition);
    }
    std::fs::remove_dir_all(&holder).unwrap();

    // Valid non-attempt & canonical GC names pass name filter; plain dirs fail closed.
    let (id, snap) = (
        "019a0000-0000-7000-8000-000000000001",
        "d-1m-20990101T000000Z",
    );
    let (att, sgc_name) = (
        format!("d-operation-restore-upgrade-{ATTEMPT}"),
        format!(".suspend-gc-pending-{id}"),
    );
    for name in [
        snap.into(),
        format!("d-operation-runtime-upgrade-{id}"),
        format!(".gc-pending-{id}"),
        format!("{snap}.gc-pending-{id}"),
    ] {
        let dir = snaps.join(&name);
        assert!(is_provably_non_attempt_snapshot(&dir), "{name}");
        mk(&dir);
        delete_unless_booted_with(&jail, &dir, sysfs_err, no_del).unwrap_err();
    }

    // Absent targets remain idempotent even when backing lookup fails.
    for name in [&sgc_name, &att] {
        let p = snaps.join(name);
        assert!(!is_provably_non_attempt_snapshot(&p));
        assert!(!delete_unless_booted_with(&jail, &p, sysfs_err, no_del).unwrap());
    }

    // Attempt, staging, reserved, invalid, and unnormalized existing paths fail closed.
    let (att_gc, upper_gc) = (
        format!("{att}.gc-pending-{id}"),
        format!(".gc-pending-{}", id.to_uppercase()),
    );
    for name in [
        att.as_str(),
        &att_gc,
        "D-OPERATION-RESTORE-UPGRADE-0193d1f4-8e2a-7c00-8000-000000000099",
        "d-operation-restore-upgrade-not-a-uuid",
        "restore-upgrade-0193d1f4",
        "att-0193d1f4",
        "instance",
        ".gc-pending-123",
        &upper_gc,
        &sgc_name,
        "not valid name",
    ] {
        let dir = snaps.join(name);
        assert!(!is_provably_non_attempt_snapshot(&dir), "{name}");
        mk(&dir);
        refuse_if_booted_at(&jail, &dir, sysfs_err).unwrap_err();
    }
    let out = root.join(snap);
    mk(&out);
    for p in [
        out,
        PathBuf::from(format!("{}/{snap}/", snaps.display())),
        snaps.join("..").join(SNAPSHOTS).join(snap),
        PathBuf::from(format!("snapshots/{snap}")),
    ] {
        assert!(!is_provably_non_attempt_snapshot(&p));
        refuse_if_booted_at(&jail, &p, sysfs_err).unwrap_err();
    }
    let non_utf8 = snaps.join(OsStr::from_bytes(b"d-1m-\xff"));
    assert!(!is_provably_non_attempt_snapshot(&non_utf8));
    #[cfg(target_os = "linux")]
    {
        mk(&non_utf8);
        refuse_if_booted_at(&jail, &non_utf8, sysfs_err).unwrap_err();
    }
    let sgc = snaps.join(&sgc_name);
    let miss = sgc.join("already-removed");
    let chk = || refuse_if_booted_for(read_jail_rootfs(&jail, sysfs_err).unwrap(), &sgc, &miss);
    assert!(!remove_checked(&chk().unwrap().unwrap(), &miss).unwrap());
    std::fs::write(&miss, "live").unwrap();
    chk().unwrap_err();
    let kept = snaps.join("d-1m-20990101T000200Z");
    mk(&kept);
    delete_unless_booted_with(&failing_lookup(&temp), &kept, sysfs_err, no_del).unwrap_err();
    assert!(kept.exists());
}

#[test]
fn loop_partition_inventory_fails_closed_when_incomplete() {
    let temp = tempfile::tempdir().unwrap();
    let (dev, parts) = (temp.path().join("dev"), temp.path().join("partitions"));
    std::fs::create_dir(&dev).unwrap();
    let (none, no) = (|_: &Path, _: u64| Ok(None), |_: FileIdentity| false);
    assert!(!no_loop_backs_in(&parts, &dev, false, none, no));
    let hdr = "major minor  #blocks  name\n\n";
    for bad in ["garbage\n7 0 8 loop0\n", &format!("{hdr}7 1 8 loop0p1\n")] {
        std::fs::write(&parts, bad).unwrap();
        assert!(!no_loop_backs_in(&parts, &dev, false, none, no));
    }
    std::fs::write(&parts, format!("{hdr}8 0 100 sda\n")).unwrap();
    assert!(!no_loop_backs_in(&parts, &dev, true, none, no));
    assert!(no_loop_backs_in(&parts, &dev, false, none, no));
    std::fs::write(&parts, format!("{hdr}7 0 8 loop0\n7 5 8 loop5\n")).unwrap();
    let miss5 = |p: &Path, _: u64| match p.ends_with("loop5") {
        true => Err(std::io::ErrorKind::NotFound.into()),
        false => Ok(Some((1, 2))),
    };
    let by_min = |_: &Path, m: u64| Ok(Some((10, m)));
    assert!(!no_loop_backs_in(&parts, &dev, true, miss5, no));
    assert!(!no_loop_backs_in(&parts, &dev, true, by_min, |id| id == (10, 5)));
    assert!(no_loop_backs_in(&parts, &dev, true, by_min, |id| id == (99, 99)));
}

#[cfg(target_os = "linux")]
#[test]
fn incomplete_sysfs_metadata_fails_closed() {
    use super::super::encrypted_attempt::composite_backings_in;
    let temp = tempfile::tempdir().unwrap();
    let sysfs = temp.path();
    let wr = |rel: &str, body: &str| {
        let p = sysfs.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, body).unwrap();
    };
    use nix::sys::stat::makedev as mkdev;
    type Lk = fn(&str, u64) -> std::io::Result<Option<FileIdentity>>;
    let (rdev, no_loop): (_, Lk) = (mkdev(253, 9), |_, _| Ok(None));
    let run = |f: Lk| composite_backings_in(sysfs, rdev, f);
    run(no_loop).unwrap_err();
    std::fs::create_dir_all(sysfs.join("dev/block/253:9")).unwrap();
    assert_eq!(run(no_loop).unwrap(), None);
    std::fs::create_dir_all(sysfs.join("dev/block/253:9/dm")).unwrap();
    run(no_loop).unwrap_err();
    wr("dev/block/253:9/dm/name", "other-vg-lv\n");
    assert_eq!(run(no_loop).unwrap(), None);
    wr("dev/block/253:9/dm/name", "sbxroot-test\n");
    std::fs::create_dir_all(sysfs.join("dev/block/253:9/slaves")).unwrap();
    run(no_loop).unwrap_err();
    for (n, d) in [("loop1", "7:1\n"), ("loop2", "7:2\n")] {
        wr(&format!("dev/block/253:9/slaves/{n}"), "");
        wr(&format!("class/block/{n}/dev"), d);
    }
    let only1 = |n: &str, d: u64| Ok((n == "loop1" && d == mkdev(7, 1)).then_some((1, 10)));
    let map = |n: &str, d: u64| match (n, d) {
        ("loop1", x) if x == mkdev(7, 1) => Ok(Some((1, 10))),
        ("loop2", x) if x == mkdev(7, 2) => Ok(Some((1, 20))),
        ("loop3", x) if x == mkdev(7, 3) => Ok(Some((2, 30))),
        _ => Ok(None),
    };
    let Some(ResolvedComposite::Plaintext(mut ids)) = run(map).unwrap() else {
        panic!("expected plaintext composite");
    };
    ids.sort();
    assert_eq!(ids, [(1, 10), (1, 20)]);
    run(only1).unwrap_err();
    wr("class/block/loop1/dev", "bad\n");
    run(map).unwrap_err();
    wr("class/block/loop1/dev", "7:1\n");
    std::fs::remove_file(sysfs.join("dev/block/253:9/slaves/loop2")).unwrap();
    wr("class/block/dm-10/dm/name", "sbxroot-test-cow\n");
    wr("class/block/dm-10/slaves/loop3", "");
    wr("dev/block/253:9/slaves/dm-10", "");
    run(map).unwrap_err();
    wr("class/block/loop3/dev", "7:3\n");
    run(only1).unwrap_err();
    let want = ResolvedComposite::Encrypted(Backings {
        origin: (1, 10),
        cow: (2, 30),
    });
    assert_eq!(run(map).unwrap(), Some(want));
}

#[test]
fn composite_booted_checks_require_both_backings_and_refuse_plaintext_adoption() {
    use crate::rootfs_dmcrypt::POOL_COW_FILE as PCOW;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let ip = root.join("instance");
    let cp = root.join(SNAPSHOTS).join(disk.snapshot_name());
    for p in [&ip, &cp] {
        std::fs::create_dir_all(p).unwrap();
        std::fs::write(p.join(ROOTFS), "origin").unwrap();
    }
    std::fs::write(cp.join(COW), "cow").unwrap();
    let open = |p: &Path| File::open(p).unwrap();
    let (sbx, inst, clone) = (open(&root), open(&ip), open(&cp));
    let fid = |d: &File, n: &str| file_identity(d, n).unwrap().unwrap();
    let (io, co, cc) = (fid(&inst, ROOTFS), fid(&clone, ROOTFS), fid(&clone, COW));
    let cb = |origin, cow| BootedFiles::Composite(Backings { origin, cow });
    let fp = tonic::Code::FailedPrecondition;
    let exact = |b: BootedFiles, d: &File| b.matches_exact_disk(d).unwrap();
    assert!(exact(BootedFiles::File(io), &inst));
    std::fs::write(ip.join(PCOW), "pool").unwrap();
    let pc = fid(&inst, PCOW);
    let wp = BootedFiles::PlaintextComposite([pc, io]);
    assert!(!exact(BootedFiles::File(io), &inst));
    assert!(!exact(wp, &inst) && wp.matches_instance_disk(&inst).unwrap());
    assert!(wp.matches_file(io) && wp.matches_file(pc));
    refuse_resident_trial_booted(&sbx, None, wp).unwrap();
    let wp_stale = BootedFiles::PlaintextComposite([(pc.0, pc.1 + 1), io]);
    assert_eq!(code(refuse_resident_trial_booted(&sbx, None, wp_stale)), fp);
    let miss = root.join("missing");
    assert_eq!(
        code(refuse_resident_trial_in_root(
            &AttemptRoot::at(&miss),
            SANDBOX,
            wp
        )),
        fp
    );
    refuse_resident_trial_in_root(&AttemptRoot::at(&miss), SANDBOX, BootedFiles::File(io)).unwrap();
    assert!(!exact(BootedFiles::File(co), &clone));
    assert!(exact(cb(co, cc), &clone) && !exact(cb(co, (cc.0, cc.1 + 1)), &clone));
    let split = cb(io, cc);
    assert_eq!(code(refuse_resident_trial_booted(&sbx, None, split)), fp);
    std::fs::write(ip.join(COW), "inst-cow").unwrap();
    let ic = fid(&inst, COW);
    std::fs::remove_dir_all(root.join(SNAPSHOTS)).unwrap();
    assert_eq!(code(refuse_resident_trial_booted(&sbx, None, split)), fp);
    assert_eq!(code(refuse_resident_trial_booted(&sbx, None, wp_stale)), fp);
    assert_eq!(
        code(refuse_resident_trial_in_root(
            &AttemptRoot::at(&miss),
            SANDBOX,
            cb(io, ic)
        )),
        fp
    );
    refuse_resident_trial_booted(&sbx, None, cb(io, ic)).unwrap();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_renamed_writable_trial_refuses_when_backing_lookup_fails() {
    use crate::device_backing::{Backing, LoopDevice};
    let Some(fx) = Fixture::new() else { return };
    let (jail, os, fp) = (
        fx.root.join("jail"),
        OsStr::new,
        tonic::Code::FailedPrecondition,
    );
    let open = |p: &Path| trusted_paths::open_directory(p).unwrap();
    let sp = |n: &str| fx.root.join(SNAPSHOTS).join(n);
    let mk_sub = |p: &File, n: &str| btrfs::create(p, os(n)).unwrap();
    let rm = |p: &Path| {
        let (par, nm) = artifact_fs::parent(p).unwrap();
        artifact_fs::remove_at(&par, nm).unwrap();
    };
    std::fs::create_dir(&jail).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail").unwrap();
    let del_err = |p: &Path| delete_unless_booted_with(&jail, p, sysfs_err, |_| unreachable!());
    let del_ok = |p: &Path| delete_unless_booted_with(&jail, p, |_| Ok(None), |_| unreachable!());

    fx.make_clone(false);
    let (moved, wrap) = (sp("renamed-trial"), sp("d-1m-20990101T000200Z"));
    std::fs::rename(fx.clone_path(), &moved).unwrap();
    del_err(&moved).unwrap_err();
    std::fs::create_dir(&wrap).unwrap();
    std::fs::rename(&moved, wrap.join("trial")).unwrap();
    del_err(&wrap).unwrap_err();
    std::fs::rename(wrap.join("trial"), &moved).unwrap();
    std::fs::remove_dir(&wrap).unwrap();

    std::fs::write(moved.join(ROOTFS), vec![0u8; 4096]).unwrap();
    let mfd = open(&moved);
    let bk = Backing::open_pinned(mfd.try_clone().unwrap(), os(ROOTFS)).unwrap();
    let lp = LoopDevice::attach(&bk, false).unwrap();
    btrfs::set_readonly(&mfd, true).unwrap();
    del_err(&moved).unwrap_err();
    drop((lp, bk));
    btrfs::set_readonly(&mfd, false).unwrap();

    // Deep flat leaf subvolume (> MAX_SNAPSHOT_WALK_DEPTH) deletes in O(1).
    let deep = sp("d-1m-20990101T000250Z");
    mk_sub(&fx.snapshots(), "d-1m-20990101T000250Z");
    let leaf = (0..=MAX_SNAPSHOT_WALK_DEPTH + 1).fold(deep.clone(), |p, i| p.join(format!("d{i}")));
    std::fs::create_dir_all(&leaf).unwrap();
    assert!(del_ok(&deep).unwrap() && !deep.exists());

    // Sealed non-leaf subvolume refuses before mutating earlier siblings or unsealing.
    let outer = sp("d-1m-20990101T000300Z");
    mk_sub(&fx.snapshots(), "d-1m-20990101T000300Z");
    let ofd = open(&outer);
    mk_sub(&ofd, "a-sibling");
    mk_sub(&ofd, "z-sealed");
    let zfd = open(&outer.join("z-sealed"));
    btrfs::snapshot(&fx.instance(), &zfd, os("nested"), true).unwrap();
    btrfs::set_readonly(&zfd, true).unwrap();
    assert_eq!(code(del_ok(&outer)), fp);
    assert!(outer.join("a-sibling").exists() && btrfs::is_readonly(&zfd).unwrap());
    // Plain-dir nested deletes: sealed/booted siblings don't block; absent stays idempotent;
    // booted subvolume, same-device plain sibling, and unresolved backing all refuse.
    let plain = sp("d-1m-20990101T000305Z");
    std::fs::create_dir(&plain).unwrap();
    let pfd = open(&plain);
    mk_sub(&pfd, "live");
    mk_sub(&pfd, "ro");
    let rofd = open(&plain.join("ro"));
    btrfs::snapshot(&fx.instance(), &rofd, os("nested"), true).unwrap();
    btrfs::set_readonly(&rofd, true).unwrap();
    let (drop_p, live_d, cow) = (
        plain.join("drop.tmp"),
        plain.join("live"),
        plain.join("cow"),
    );
    let (live_p, sib_p, miss) = (
        live_d.join("img"),
        live_d.join("sib.tmp"),
        live_d.join("no"),
    );
    for p in [&drop_p, &live_p, &sib_p, &cow] {
        std::fs::write(p, b"x").unwrap();
    }
    let live = BootedFiles::File(file_identity(&open(&live_d), "img").unwrap().unwrap());
    let same = BootedFiles::File(file_identity(&pfd, "cow").unwrap().unwrap());
    let nest = |j, p: &Path| refuse_if_booted_for(j, &plain, p);
    let chk = nest(JailRootfs::Resolved(live), &drop_p).unwrap().unwrap();
    assert!(remove_checked(&chk, &drop_p).unwrap() && !drop_p.exists());
    assert!(btrfs::is_readonly(&rofd).unwrap() && code(del_ok(&plain)) == fp);
    let chk_m = nest(JailRootfs::Resolved(live), &miss).unwrap().unwrap();
    assert!(!remove_checked(&chk_m, &miss).unwrap());
    std::fs::write(&drop_p, b"x").unwrap();
    assert_eq!(code(nest(JailRootfs::Resolved(same), &drop_p)), fp);
    for p in [&live_p, &sib_p, &live_d] {
        assert_eq!(code(nest(JailRootfs::Resolved(live), p)), fp);
    }
    rm(&live_d);
    btrfs::set_readonly(&rofd, false).unwrap();
    rm(&plain.join("ro"));
    std::fs::remove_dir_all(&plain).unwrap();
    btrfs::set_readonly(&ofd, true).unwrap();
    assert_eq!(code(del_err(&outer)), fp);
    assert!(del_ok(&outer).is_err() && btrfs::is_readonly(&ofd).unwrap());
    btrfs::set_readonly(&ofd, false).unwrap();
    btrfs::set_readonly(&zfd, false).unwrap();
    assert!(del_ok(&outer).unwrap() && !outer.exists());
    // Writable nested chains: depth 10 fits budget; depth > limit refuses and keeps siblings.
    let chain = |name: &str, depth: usize, sib: bool| -> Vec<PathBuf> {
        mk_sub(&fx.snapshots(), name);
        let mut all = vec![sp(name)];
        if sib {
            mk_sub(&open(&all[0]), "sibling");
        }
        for i in 0..depth {
            let (seg, cur) = (format!("n{i}"), all.last().unwrap().clone());
            mk_sub(&open(&cur), &seg);
            all.push(cur.join(seg));
        }
        all
    };
    let ok_chain = chain("d-1m-20990101T000310Z", 10, false);
    assert!(del_ok(&ok_chain[0]).unwrap() && !ok_chain[0].exists());
    let deep_chain = chain("d-1m-20990101T000320Z", MAX_SNAPSHOT_WALK_DEPTH + 1, true);
    assert_eq!(code(del_ok(&deep_chain[0])), fp);
    assert!(deep_chain[0].join("sibling").exists() && deep_chain.last().unwrap().exists());
    rm(&deep_chain[0].join("sibling"));
    deep_chain.iter().rev().for_each(|p| rm(p));

    let id = "019a0000-0000-7000-8000-000000000001";
    let retired = sp(&format!(".suspend-gc-pending-{id}"));
    let bdl = retired.join("rootfs.btrfs-source");
    std::fs::create_dir_all(&bdl).unwrap();
    let bfd = open(&bdl);
    for s in ["parent", "source"] {
        btrfs::snapshot(&fx.instance(), &bfd, os(s), false).unwrap();
        let d = (0..=MAX_SNAPSHOT_WALK_DEPTH + 1).fold(bdl.join(s), |p, i| p.join(format!("d{i}")));
        std::fs::create_dir_all(&d).unwrap();
        btrfs::set_readonly(&open(&bdl.join(s)), true).unwrap();
    }
    assert!(del_ok(&retired).unwrap() && !retired.exists());

    let swap = sp("d-1m-20990101T000400Z");
    std::fs::create_dir_all(swap.join("child")).unwrap();
    let mf = file_identity(&mfd, ROOTFS).unwrap();
    let chk = refuse_if_booted_from(mf, &swap).unwrap().unwrap();
    std::fs::remove_dir(swap.join("child")).unwrap();
    std::fs::rename(&moved, swap.join("child")).unwrap();
    assert_eq!(code(remove_checked(&chk, &swap.join("child"))), fp);
    std::fs::rename(swap.join("child"), &moved).unwrap();
    std::fs::remove_dir(&swap).unwrap();

    for name in [
        "d-1m-20990101T000000Z".into(),
        format!(".gc-pending-{id}"),
        format!("d-1m-20990101T000000Z.gc-pending-{id}"),
    ] {
        let s = sp(&name);
        btrfs::snapshot(&fx.instance(), &fx.snapshots(), os(&name), true).unwrap();
        let chk = refuse_if_booted_at(&jail, &s, sysfs_err).unwrap().unwrap();
        let unres = read_jail_rootfs(&jail, sysfs_err).unwrap();
        assert_eq!(code(refuse_if_booted_for(unres, &s, &s.join(ROOTFS))), fp);
        assert_eq!(code(remove_checked(&chk, &s.join(ROOTFS))), fp);
        assert!(s.exists() && del_err(&s).unwrap() && !s.exists(), "{name}");
    }
    rm(&moved);
    rm(&fx.root.join("instance"));
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn an_encrypted_composite_over_a_pending_clone_blocks_delete_and_capture() {
    use crate::rootfs_dmcrypt::{PrepareParams, prepare, release};
    use nix::mount::{MsFlags, mount};
    let Some((_, sbx)) = crate::device_backing::tests::enter_isolated_btrfs_test(
        "service::commit_exchange::tests::an_encrypted_composite_over_a_pending_clone_blocks_delete_and_capture",
    ) else {
        return;
    };
    let Some(fx) = Fixture::new() else { return };
    let clone = fx.make_clone(false);
    let (cp, op) = (fx.clone_path(), fx.clone_path().join(ROOTFS));
    let f = File::options().write(true).open(&op).unwrap();
    f.set_len(32 * MIB as u64).unwrap();
    let dek = [0x42u8; 32];
    let params = PrepareParams {
        sandbox_id: sbx,
        origin_path: op.clone(),
        cow_path: cp.join(COW),
        restore_cow_source: None,
        rootfs_size_bytes: 0,
        dek: &dek,
    };
    let prep = prepare(params).await.unwrap();
    let (jail, mut mnt) = (fx.root.join("jail"), false);
    let jrf = jail.join(ROOTFS);
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let (fp, none) = (tonic::Code::FailedPrecondition, None::<&str>);
        std::fs::create_dir(&jail).unwrap();
        std::fs::write(&jrf, b"").unwrap();
        mount(Some(&prep.mapper_path), &jrf, none, MsFlags::MS_BIND, none).unwrap();
        mnt = true;
        let booted = booted_files_at(&jail).unwrap().unwrap();
        let origin = file_identity(&clone, ROOTFS).unwrap().unwrap();
        let cow = file_identity(&clone, COW).unwrap().unwrap();
        assert_eq!(booted, BootedFiles::Composite(Backings { origin, cow }));
        assert!(code(delete_unless_booted(&jail, &cp, |_| unreachable!())) == fp && cp.exists());
        assert_eq!(
            code(refuse_resident_trial_at(
                &jail,
                &fx.attempt_root,
                &fx.disk.sandbox_id().to_string()
            )),
            fp
        );
        let miss = fx.root.join("missing");
        assert_eq!(
            code(refuse_resident_trial_at(
                &jail,
                &AttemptRoot::at(&miss),
                &fx.disk.sandbox_id().to_string()
            )),
            fp
        );
        let rb = resident_boots_from_booted(&fx.dirs(), &fx.disk, Some(booted));
        assert_eq!(code(rb), fp);
        let nm = "d-1m-20990101T000900Z";
        let other = fx.root.join(SNAPSHOTS).join(nm);
        btrfs::snapshot(&fx.instance(), &fx.snapshots(), OsStr::new(nm), true).unwrap();
        let del = delete_unless_booted_with(&jail, &other, sysfs_err, |_| unreachable!());
        assert!(del.unwrap() && !other.exists());
    }));
    if mnt {
        unmount(&jrf);
    }
    release(&sbx, &op).await.unwrap();
    fx.remove_subvolumes();
    if let Err(payload) = res {
        std::panic::resume_unwind(payload);
    }
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn an_attempt_clone_left_in_snapshots_blocks_new_trials_but_is_never_adopted() {
    let Some(fx) = Fixture::new() else { return };
    let name = fx.disk.snapshot_name();
    // What an older node-manager left: a writable clone under snapshots/.
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), name.as_ref(), false).unwrap();
    let legacy = artifact_fs::directory(&fx.snapshots(), name.as_ref()).unwrap();
    let fp = tonic::Code::FailedPrecondition;
    assert_eq!(
        code(launch_source::refuse_other_trial_clones(
            &fx.dirs(),
            &fx.disk
        )),
        fp
    );
    assert_eq!(
        code(launch_source::refuse_pending_trial_at(
            &fx.root.join(SNAPSHOTS)
        )),
        fp
    );
    // Attempt operations never adopt it, nor report it absent: it has to be
    // drained before the upgrade.
    assert_eq!(code(launch_source::inspect(&fx.dirs(), &fx.disk)), fp);
    assert_eq!(code(commit_in(&fx.dirs(), &fx.disk, None)), fp);
    assert!(!btrfs::is_readonly(&legacy).unwrap(), "left as it was");
    // Rollback and instance restore wait for it while it's writable, and
    // pass once it's sealed.
    let id = fx.disk.sandbox_id().to_string();
    let replace = || {
        launch_source::refuse_instance_replacement_during_trial(&fx.attempt_root, &fx.sandbox, &id)
    };
    assert_eq!(code(replace()), fp);
    artifact_fs::set_readonly(&fx.root.join(SNAPSHOTS).join(&name), true).unwrap();
    replace().unwrap();
    assert!(
        launch_source::same_subvolume(
            &fx.instance(),
            &trusted_paths::open_directory(&fx.root.join("instance")).unwrap()
        )
        .unwrap()
    );
    fx.remove_subvolumes();
}
