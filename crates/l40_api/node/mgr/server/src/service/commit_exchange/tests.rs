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
    refuse_if_booted_for(booted, snapshot_dir)
}

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const MIB: usize = 1 << 20;

/// A disposable sandbox directory on real btrfs: `instance/` holds E0 and
/// `snapshots/` is ready for the clone. `None` unless opted in.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    sandbox: File,
    disk: AttemptDisk,
}

impl Fixture {
    fn new() -> Option<Self> {
        // CI includes ignored tests; host mutation still requires explicit opt-in.
        let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
            eprintln!(
                "not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs directory"
            );
            return None;
        };
        assert!(nix::unistd::geteuid().is_root());
        let temp = tempfile::tempdir_in(root).unwrap();
        let root = temp.path().canonicalize().unwrap();
        let sandbox = trusted_paths::open_directory(&root).unwrap();
        btrfs::create(&sandbox, "instance".as_ref()).unwrap();
        std::fs::write(root.join("instance/rootfs.ext4"), vec![b'0'; MIB]).unwrap();
        std::fs::create_dir(root.join("snapshots")).unwrap();
        let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
        Some(Self {
            _temp: temp,
            root,
            sandbox,
            disk,
        })
    }

    fn snapshots(&self) -> File {
        trusted_paths::open_directory(&self.root.join("snapshots")).unwrap()
    }

    fn instance(&self) -> File {
        trusted_paths::open_directory(&self.root.join("instance")).unwrap()
    }

    fn clone_path(&self) -> PathBuf {
        self.root.join("snapshots").join(self.disk.snapshot_name())
    }

    /// What sbx-mgr's CreateBtrfsSnapshot{writable} makes.
    fn make_clone(&self, readonly: bool) -> File {
        let name = self.disk.snapshot_name();
        btrfs::snapshot(&self.instance(), &self.snapshots(), name.as_ref(), readonly).unwrap();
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
        let snapshots = self.snapshots();
        for name in artifact_fs::entries(&snapshots).unwrap() {
            artifact_fs::remove_at(&snapshots, &name).unwrap();
        }
        artifact_fs::remove_at(&self.sandbox, "instance".as_ref()).unwrap();
    }
}

fn first_byte(path: &Path) -> u8 {
    let mut byte = [0];
    File::open(path).unwrap().read_exact(&mut byte).unwrap();
    byte[0]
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
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Absent
    );
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, None)),
        tonic::Code::NotFound
    );

    let clone = fx.make_clone(false);
    launch_source::open_pending_clone(&fx.sandbox, disk).unwrap();
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Pending
    );
    let (jail, booted) = fx.boot(&clone);

    // Only the VM that boots from this clone can publish it.
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap();
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(commit_in(&fx.sandbox, disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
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
    resident_boots_from(&fx.sandbox, disk, booted).unwrap();
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(resident_boots_from(&fx.sandbox, disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(resident_boots_from(&fx.sandbox, &other, booted)),
        tonic::Code::FailedPrecondition
    );

    // Writers opened before the commit: the jail bind, an fd and a loop device.
    let mut writer = std::fs::OpenOptions::new().write(true).open(&jail).unwrap();
    let loop_device = String::from_utf8(
        std::process::Command::new("losetup")
            .args(["-f", "--show"])
            .arg(fx.clone_path().join(ROOTFS))
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    assert!(loop_device.starts_with("/dev/loop"), "{loop_device}");

    assert!(!commit_in(&fx.sandbox, disk, booted).unwrap());
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Committed
    );

    writer.write_all(b"1").unwrap();
    writer.sync_all().unwrap();
    let mut device = std::fs::OpenOptions::new()
        .write(true)
        .open(&loop_device)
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
        code(launch_source::open_pending_clone(&fx.sandbox, disk)),
        tonic::Code::FailedPrecondition
    );
    // A retry, even from a node-mgr that lost track of the VM, confirms.
    assert!(commit_in(&fx.sandbox, disk, booted).unwrap());
    assert!(commit_in(&fx.sandbox, disk, None).unwrap());
    resident_boots_from(&fx.sandbox, disk, booted).unwrap();
    // A retry isn't confirmed for a VM running on anything but instance/.
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    let elsewhere = file_identity(&displaced, ROOTFS).unwrap();
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, elsewhere)),
        tonic::Code::FailedPrecondition
    );
    // The displaced E0 isn't running, so sbx-mgr may delete it.
    refuse_if_booted_from(booted, &fx.clone_path()).unwrap();

    assert!(
        std::process::Command::new("losetup")
            .args(["-d", &loop_device])
            .status()
            .unwrap()
            .success()
    );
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
        fx.snapshots(),
        OsStr::new(&fx.disk.snapshot_name()),
        &fx.sandbox,
        "instance",
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .unwrap();
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    assert!(!btrfs::is_readonly(&displaced).unwrap());
    // The restarted node-mgr may not see the VM, which doesn't matter once exchanged.
    assert!(commit_in(&fx.sandbox, &fx.disk, None).unwrap());
    assert!(btrfs::is_readonly(&displaced).unwrap());
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn an_exchange_that_publishes_a_replaced_name_is_reverted_only_when_instance_is_known() {
    let Some(fx) = Fixture::new() else { return };
    let (name, snapshots, instance) = (fx.disk.snapshot_name(), fx.snapshots(), fx.instance());
    let clone = fx.make_clone(false);
    // A peer replaces the validated clone's name before the exchange.
    std::fs::rename(fx.clone_path(), fx.root.join("snapshots/moved")).unwrap();
    btrfs::create(&snapshots, name.as_ref()).unwrap();
    let held = |dir: &str, name: &str| {
        let parent = trusted_paths::open_directory(&fx.root.join(dir)).unwrap();
        artifact_fs::directory(&parent, name.as_ref()).unwrap()
    };
    let replacement = held("snapshots", &name);
    let result = exchange_published(&fx.sandbox, &snapshots, &name, &instance, &clone);
    assert_eq!(code(result), tonic::Code::Aborted);
    assert!(launch_source::same_subvolume(&fx.instance(), &instance).unwrap());
    assert!(launch_source::same_subvolume(&held("snapshots", &name), &replacement).unwrap());
    // Unless the name then holds the validated instance/, nothing is reverted.
    let unknown = held("snapshots", "moved");
    let result = exchange_published(&fx.sandbox, &snapshots, &name, &unknown, &clone);
    assert_eq!(code(result), tonic::Code::Internal);
    assert!(launch_source::same_subvolume(&fx.instance(), &replacement).unwrap());
    assert!(launch_source::same_subvolume(&held("snapshots", &name), &instance).unwrap());
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn clones_that_cant_boot_safely_are_refused_and_leave_instance_alone() {
    let Some(fx) = Fixture::new() else { return };
    let disk = &fx.disk;
    let refused = |fx: &Fixture| {
        assert_eq!(
            code(launch_source::open_pending_clone(&fx.sandbox, &fx.disk)),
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
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();

    // Encrypted: either the LUKS COW or the plaintext pool COW.
    for cow in launch_source::ENCRYPTED_DISK_FILES {
        fx.make_clone(false);
        std::fs::write(fx.clone_path().join(cow), b"cow").unwrap();
        refused(&fx);
        artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
    }

    // No rootfs.
    fx.make_clone(false);
    std::fs::remove_file(fx.clone_path().join(ROOTFS)).unwrap();
    refused(&fx);
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();

    // Stale: the clone predates a restore that replaced instance/.
    fx.make_clone(false);
    std::fs::rename(fx.root.join("instance"), fx.root.join("restored-from")).unwrap();
    let restored_from = trusted_paths::open_directory(&fx.root.join("restored-from")).unwrap();
    btrfs::snapshot(&restored_from, &fx.sandbox, "instance".as_ref(), false).unwrap();
    refused(&fx);
    assert_eq!(
        code(launch_source::inspect(&fx.sandbox, disk)),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, None)),
        tonic::Code::FailedPrecondition
    );
    artifact_fs::remove_at(&fx.sandbox, "restored-from".as_ref()).unwrap();

    // Planted: an unrelated subvolume under the clone's name.
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
    btrfs::create(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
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
            || launch_source::open_clone_rootfs_in(&fx.sandbox, &fx.disk),
            &jail,
        )
    };

    // Missing, then planted: refused before the jail is opened.
    for (plant, refusal) in [
        (false, tonic::Code::NotFound),
        (true, tonic::Code::FailedPrecondition),
    ] {
        if plant {
            btrfs::create(&fx.snapshots(), fx.disk.snapshot_name().as_ref()).unwrap();
            std::fs::write(fx.clone_path().join(ROOTFS), b"planted").unwrap();
        }
        assert_eq!(code(bind()), refusal);
        assert_eq!(std::fs::read_dir(&jail).unwrap().count(), 0);
        assert!(!mounted_at(&target));
        assert_eq!(open_under(&fx.root), Vec::<PathBuf>::new());
    }
    artifact_fs::remove_at(&fx.snapshots(), fx.disk.snapshot_name().as_ref()).unwrap();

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
        code(refuse_resident_trial_in(&fx.sandbox, booted)),
        tonic::Code::FailedPrecondition
    );
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap().unwrap();
    refuse_resident_trial_in(&fx.sandbox, instance_rootfs).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    refuse_restore_of_trial_clone("d-operation-other").unwrap();
    let snapshots = fx.root.join(SNAPSHOTS);
    let snapshots_dir = File::open(&snapshots).unwrap();
    assert_eq!(
        code(launch_source::refuse_trial_clones_except(
            &snapshots_dir,
            None
        )),
        tonic::Code::FailedPrecondition
    );

    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(launch_source::refuse_other_trial_clones(
            &fx.sandbox,
            &other
        )),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_other_trial_clones(&fx.sandbox, &fx.disk).unwrap();
    launch_source::open_clone_rootfs_in(&fx.sandbox, &fx.disk).unwrap();
    // A second trial boots neither disk, since the config is the first's.
    let second = other.snapshot_name();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), second.as_ref(), false).unwrap();
    for disk in [&fx.disk, &other] {
        let refused = launch_source::open_clone_rootfs_in(&fx.sandbox, disk);
        assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    }
    artifact_fs::remove_at(&fx.snapshots(), second.as_ref()).unwrap();
    launch_source::prepare_pinned_clone_in(&fx.sandbox, &fx.disk, 4242).unwrap();
    let owner =
        |path: &Path| std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(path).unwrap());
    assert_eq!(owner(&fx.clone_path()), 4242);
    assert_eq!(owner(&fx.clone_path().join(ROOTFS)), 4242);
    assert_ne!(owner(&fx.root.join("instance").join(ROOTFS)), 4242);

    // Once committed, the sealed displaced copy blocks neither the next
    // attempt nor an ordinary preparation, but a restore from it would still
    // read as this attempt's commit. The VM's disk is instance/'s.
    assert!(!commit_in(&fx.sandbox, &fx.disk, Some(booted)).unwrap());
    refuse_resident_trial_in(&fx.sandbox, booted).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_trial_clones_except(&snapshots_dir, None).unwrap();
    launch_source::refuse_other_trial_clones(&fx.sandbox, &other).unwrap();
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
    jail_rootfs_at(&failing_lookup(&temp)).unwrap_err();
    assert_eq!(std::fs::read(snapshot.join(ROOTFS)).unwrap(), b"disk");

    // A confirmed absence means no VM, so the delete goes ahead.
    let absent = temp.path().join("no-jail");
    assert_eq!(jail_rootfs_at(&absent).unwrap(), None);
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
    refuse_resident_trial_in(&sandbox, booted).unwrap();
    // Any other disk still needs snapshots/, so the failed lookup refuses.
    let other = file_identity(&sandbox, "other.ext4").unwrap().unwrap();
    refuse_resident_trial_in(&sandbox, other).unwrap_err();
    // A failed jail lookup still refuses the capture before any shortcut.
    refuse_resident_trial_at(&failing_lookup(&temp), temp.path()).unwrap_err();
}

#[test]
fn a_non_attempt_snapshot_deletes_when_backing_lookup_fails() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let jail = root.join("jail");
    let snapshots = root.join(SNAPSHOTS);
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(&snapshots).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));
    let on_btrfs = artifact_fs::btrfs::is_on_btrfs(&File::open(&root).unwrap()).unwrap();

    for name in [
        "d-1m-20990101T000000Z",
        "d-operation-runtime-upgrade-019a0000-0000-7000-8000-000000000001",
    ] {
        let snapshot = snapshots.join(name);
        std::fs::create_dir(&snapshot).unwrap();
        std::fs::write(snapshot.join(ROOTFS), "other-disk").unwrap();
        if on_btrfs {
            // Plain directories on btrfs aren't read-only subvolumes, so they stay fail-closed.
            delete_unless_booted_with(&jail, &snapshot, sysfs_error, |_| {
                unreachable!("plain directory on btrfs stays fail-closed")
            })
            .unwrap_err();
            assert!(snapshot.exists(), "{name}");
        } else {
            assert!(
                delete_unless_booted_with(&jail, &snapshot, sysfs_error, |_| {
                    unreachable!("fallback returns a CheckedSnapshot and deletes through it")
                })
                .unwrap(),
                "{name}"
            );
            assert!(!snapshot.exists(), "{name}");
        }
    }

    if !on_btrfs {
        // Off btrfs, a wrapper directory holding a nested subdirectory (e.g. a moved
        // instance/ or trial) stays fail-closed instead of deleting recursively.
        let nested = snapshots.join("d-1m-20990101T000400Z");
        std::fs::create_dir_all(nested.join("instance")).unwrap();
        std::fs::write(nested.join("instance/cow.luks"), "cow").unwrap();
        delete_unless_booted_with(&jail, &nested, sysfs_error, |_| {
            unreachable!("nested wrapper directory stays fail-closed")
        })
        .unwrap_err();
        assert!(nested.join("instance/cow.luks").exists());

        // Fallback uses the bound node's (st_dev, st_ino), so a matching file still refuses.
        let booted = snapshots.join("d-1m-20990101T000100Z");
        std::fs::create_dir(&booted).unwrap();
        std::fs::hard_link(jail.join(ROOTFS), booted.join(ROOTFS)).unwrap();
        let refused = delete_unless_booted_with(&jail, &booted, sysfs_error, |_| {
            unreachable!("a matching bound node isn't deleted")
        });
        assert_eq!(code(refused), tonic::Code::FailedPrecondition);
        assert!(booted.join(ROOTFS).exists());
    }

    // A failed jail lookup itself still refuses even for a non-attempt snapshot.
    let untouched = snapshots.join("d-1m-20990101T000200Z");
    std::fs::create_dir(&untouched).unwrap();
    delete_unless_booted_with(&failing_lookup(&temp), &untouched, sysfs_error, |_| {
        unreachable!("a failed jail lookup never deletes")
    })
    .unwrap_err();
    assert!(untouched.exists());
}

#[test]
fn an_attempt_or_ambiguous_name_refuses_when_backing_lookup_fails() {
    use std::os::unix::ffi::OsStrExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let jail = root.join("jail");
    let snapshots = root.join(SNAPSHOTS);
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(&snapshots).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));

    // Fail-closed callers (attempt paths) always propagate the lookup error.
    assert!(matches!(
        read_jail_rootfs(&jail, sysfs_error).unwrap(),
        JailRootfs::UnresolvedBacking { .. }
    ));

    // A resolved encrypted composite refuses a snapshot holding either its origin
    // or its COW backing file, even if renamed or tucked under a subdirectory.
    let cow_holder = snapshots.join("d-1m-20990101T000500Z");
    std::fs::create_dir_all(cow_holder.join("nested")).unwrap();
    std::fs::write(cow_holder.join(ROOTFS), "other-origin").unwrap();
    std::fs::write(cow_holder.join("nested/moved-cow.bin"), "live-cow").unwrap();
    let cow_dir = File::open(cow_holder.join("nested")).unwrap();
    let cow_id = file_identity(&cow_dir, "moved-cow.bin").unwrap().unwrap();
    let composite = super::super::encrypted_attempt::Backings {
        origin: (0, 0),
        cow: cow_id,
    };
    let refused_cow = delete_unless_booted_with(
        &jail,
        &cow_holder,
        |_| Ok(Some(composite)),
        |_| unreachable!("a snapshot holding the live composite's COW isn't deleted"),
    );
    assert_eq!(code(refused_cow), tonic::Code::FailedPrecondition);
    assert!(cow_holder.join("nested/moved-cow.bin").exists());
    std::fs::remove_dir_all(&cow_holder).unwrap();

    let attempt = snapshots.join(format!("d-operation-restore-upgrade-{ATTEMPT}"));
    let uppercase_attempt =
        snapshots.join("D-OPERATION-RESTORE-UPGRADE-0193d1f4-8e2a-7c00-8000-000000000099");
    let malformed_attempt = snapshots.join("d-operation-restore-upgrade-not-a-uuid");
    let bare_prefix = snapshots.join("restore-upgrade-0193d1f4");
    let att_prefix = snapshots.join("att-0193d1f4");
    let upper_att_prefix = snapshots.join("ATT-0193d1f5");
    let instance_under_snapshots = snapshots.join("instance");
    let nested_snapshots = snapshots.join(SNAPSHOTS);
    let hidden = snapshots.join(".hidden");
    let gc_pending = snapshots.join("d-1m-20990101T000000Z.gc-pending-123");
    let invalid = snapshots.join("not valid name");
    let outside = root.join("d-1m-20990101T000000Z");
    let existing = [
        attempt,
        uppercase_attempt,
        malformed_attempt,
        bare_prefix,
        att_prefix,
        upper_att_prefix,
        instance_under_snapshots,
        nested_snapshots,
        hidden,
        gc_pending,
        invalid,
        outside,
    ];
    for dir in &existing {
        std::fs::create_dir(dir).unwrap();
        std::fs::write(dir.join(ROOTFS), "disk").unwrap();
    }

    // Off btrfs, a directory with an ordinary name that still holds a COW file
    // stays fail-closed as well.
    let encrypted_off_btrfs = snapshots.join("d-1m-20990101T000300Z");
    std::fs::create_dir(&encrypted_off_btrfs).unwrap();
    std::fs::write(encrypted_off_btrfs.join(ROOTFS), "disk").unwrap();
    std::fs::write(encrypted_off_btrfs.join("cow.luks"), "cow").unwrap();

    // Unnormalized paths and non-UTF8 names also stay fail-closed.
    let ordinary = snapshots.join("d-1m-20990101T000000Z");
    std::fs::create_dir(&ordinary).unwrap();
    let trailing_slash = PathBuf::from(format!("{}/", ordinary.display()));
    let dot_segment = snapshots.join(".").join("d-1m-20990101T000000Z");
    let parent_segment = snapshots
        .join("..")
        .join(SNAPSHOTS)
        .join("d-1m-20990101T000000Z");
    let relative = PathBuf::from("snapshots/d-1m-20990101T000000Z");
    let non_utf8 = snapshots.join(OsStr::from_bytes(b"d-1m-\xff"));

    let mut targets: Vec<&Path> = existing.iter().map(PathBuf::as_path).collect();
    targets.extend([
        trailing_slash.as_path(),
        dot_segment.as_path(),
        parent_segment.as_path(),
        relative.as_path(),
        non_utf8.as_path(),
    ]);
    for path in &targets {
        assert!(
            !is_provably_non_attempt_snapshot(path),
            "{} must not qualify as provably non-attempt",
            path.display()
        );
    }
    targets.push(encrypted_off_btrfs.as_path());
    for path in targets {
        assert!(
            refuse_if_booted_at(&jail, path, sysfs_error).is_err(),
            "refuse_if_booted_at must stay fail-closed for {}",
            path.display()
        );
        assert!(
            delete_unless_booted_with(&jail, path, sysfs_error, |_| {
                unreachable!("must stay fail-closed for {}", path.display())
            })
            .is_err(),
            "delete_unless_booted_with must stay fail-closed for {}",
            path.display()
        );
    }
    for dir in existing.iter().chain(std::iter::once(&encrypted_off_btrfs)) {
        assert!(dir.join(ROOTFS).exists(), "{}", dir.display());
    }
    assert!(ordinary.exists());
}

#[test]
fn flat_directory_removal_refuses_swapped_or_added_entries() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    if artifact_fs::btrfs::is_on_btrfs(&File::open(&root).unwrap()).unwrap() {
        return;
    }
    let jail = root.join("jail");
    let snapshots = root.join(SNAPSHOTS);
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(&snapshots).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));

    // Replacing a checked file with a new inode between check and delete aborts
    // both leaf and whole-directory removal.
    let swapped = snapshots.join("d-1m-20990101T000600Z");
    std::fs::create_dir(&swapped).unwrap();
    std::fs::write(swapped.join(ROOTFS), "v1").unwrap();
    let checked = refuse_if_booted_at(&jail, &swapped, sysfs_error)
        .unwrap()
        .unwrap();
    let replacement = root.join("replacement");
    std::fs::write(&replacement, "v2").unwrap();
    std::fs::rename(&replacement, swapped.join(ROOTFS)).unwrap();
    assert_eq!(
        code(remove_checked(&checked, &swapped.join(ROOTFS))),
        tonic::Code::Aborted
    );
    assert_eq!(
        code(remove_checked(&checked, &swapped)),
        tonic::Code::Aborted
    );
    assert!(swapped.join(ROOTFS).exists());

    // Adding a new file after the booted check also aborts without unlinking the
    // checked entry.
    let added = snapshots.join("d-1m-20990101T000700Z");
    std::fs::create_dir(&added).unwrap();
    std::fs::write(added.join(ROOTFS), "v1").unwrap();
    let checked = refuse_if_booted_at(&jail, &added, sysfs_error)
        .unwrap()
        .unwrap();
    std::fs::write(added.join("extra.bin"), "late").unwrap();
    assert_eq!(
        code(remove_checked(&checked, &added.join("extra.bin"))),
        tonic::Code::Aborted
    );
    assert_eq!(code(remove_checked(&checked, &added)), tonic::Code::Aborted);
    assert!(added.join(ROOTFS).exists());
    assert!(added.join("extra.bin").exists());
}

#[test]
fn loop_partition_inventory_fails_closed_when_incomplete() {
    let temp = tempfile::tempdir().unwrap();
    let dev = temp.path().join("dev");
    let partitions = temp.path().join("partitions");
    std::fs::create_dir(&dev).unwrap();

    // Missing /proc/partitions fails closed.
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        false,
        |_, _| Ok(None),
        |_| false,
    ));

    // Malformed header or row fails closed.
    std::fs::write(&partitions, "garbage\n7 0 8 loop0\n").unwrap();
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        false,
        |_, _| Ok(None),
        |_| false,
    ));
    std::fs::write(&partitions, "major minor  #blocks  name\n\n7 1 8 loop0p1\n").unwrap();
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        false,
        |_, _| Ok(None),
        |_| false,
    ));

    // Empty loop list fails closed when the jail rootfs is a block device.
    std::fs::write(&partitions, "major minor  #blocks  name\n\n8 0 100 sda\n").unwrap();
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        true,
        |_, _| Ok(None),
        |_| false,
    ));
    assert!(no_loop_backs_in(
        &partitions,
        &dev,
        false,
        |_, _| Ok(None),
        |_| false,
    ));

    // A missing /dev/loopN node (NotFound) MUST fail closed, never be ignored.
    std::fs::write(
        &partitions,
        "major minor  #blocks  name\n\n7 0 8 loop0\n7 5 8 loop5\n",
    )
    .unwrap();
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        true,
        |path, _| {
            if path.ends_with("loop5") {
                Err(std::io::Error::from(std::io::ErrorKind::NotFound))
            } else {
                Ok(Some((1, 2)))
            }
        },
        |_| false,
    ));

    // Matching backing refuses; all unrelated verified loops allow.
    assert!(!no_loop_backs_in(
        &partitions,
        &dev,
        true,
        |_, minor| Ok(Some((10, minor))),
        |id| id == (10, 5),
    ));
    assert!(no_loop_backs_in(
        &partitions,
        &dev,
        true,
        |_, minor| Ok(Some((10, minor))),
        |id| id == (99, 99),
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn incomplete_sysfs_metadata_fails_closed() {
    use super::super::encrypted_attempt::{Backings, composite_backings_in};

    let temp = tempfile::tempdir().unwrap();
    let sysfs = temp.path();
    let rdev = nix::sys::stat::makedev(253, 9);
    let dev_dir = sysfs.join("dev/block/253:9");

    // Missing /sys/dev/block/<major>:<minor> fails closed.
    composite_backings_in(sysfs, rdev, |_| Ok(None)).unwrap_err();

    // Existing block device with no dm/ directory is positively non-dm -> Ok(None).
    std::fs::create_dir_all(&dev_dir).unwrap();
    assert_eq!(
        composite_backings_in(sysfs, rdev, |_| Ok(None)).unwrap(),
        None
    );

    // Existing dm/ directory without dm/name fails closed.
    std::fs::create_dir_all(dev_dir.join("dm")).unwrap();
    composite_backings_in(sysfs, rdev, |_| Ok(None)).unwrap_err();

    // Non-sbxroot dm device is positively non-encrypted -> Ok(None).
    std::fs::write(dev_dir.join("dm/name"), "other-vg-lv\n").unwrap();
    assert_eq!(
        composite_backings_in(sysfs, rdev, |_| Ok(None)).unwrap(),
        None
    );

    // sbxroot-* with empty slaves fails closed.
    std::fs::write(dev_dir.join("dm/name"), "sbxroot-test\n").unwrap();
    std::fs::create_dir_all(dev_dir.join("slaves")).unwrap();
    composite_backings_in(sysfs, rdev, |_| Ok(None)).unwrap_err();

    // Warm-pool sbxroot-* with two live bare loops -> Ok(None), but if either loop
    // is detached/unreadable -> Err.
    std::fs::create_dir_all(sysfs.join("class/block/loop1")).unwrap();
    std::fs::create_dir_all(sysfs.join("class/block/loop2")).unwrap();
    std::fs::write(dev_dir.join("slaves/loop1"), "").unwrap();
    std::fs::write(dev_dir.join("slaves/loop2"), "").unwrap();
    assert_eq!(
        composite_backings_in(sysfs, rdev, |name| match name {
            "loop1" => Ok(Some((1, 10))),
            "loop2" => Ok(Some((1, 20))),
            _ => Ok(None),
        })
        .unwrap(),
        None
    );
    composite_backings_in(sysfs, rdev, |name| match name {
        "loop1" => Ok(Some((1, 10))),
        _ => Ok(None),
    })
    .unwrap_err();

    // Encrypted sbxroot-* with origin loop + -cow crypt leg: detached crypt loop
    // fails closed; live origin + live cow resolves both identities.
    std::fs::remove_file(dev_dir.join("slaves/loop2")).unwrap();
    std::fs::create_dir_all(sysfs.join("class/block/dm-10/dm")).unwrap();
    std::fs::create_dir_all(sysfs.join("class/block/dm-10/slaves")).unwrap();
    std::fs::write(
        sysfs.join("class/block/dm-10/dm/name"),
        "sbxroot-test-cow\n",
    )
    .unwrap();
    std::fs::write(sysfs.join("class/block/dm-10/slaves/loop3"), "").unwrap();
    std::fs::write(dev_dir.join("slaves/dm-10"), "").unwrap();
    composite_backings_in(sysfs, rdev, |name| match name {
        "loop1" => Ok(Some((1, 10))),
        _ => Ok(None),
    })
    .unwrap_err();
    assert_eq!(
        composite_backings_in(sysfs, rdev, |name| match name {
            "loop1" => Ok(Some((1, 10))),
            "loop3" => Ok(Some((2, 30))),
            _ => Ok(None),
        })
        .unwrap(),
        Some(Backings {
            origin: (1, 10),
            cow: (2, 30),
        })
    );
}

#[test]
fn composite_booted_checks_require_both_backings_and_refuse_plaintext_adoption() {
    use super::super::encrypted_attempt::Backings;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let instance_path = root.join("instance");
    let clone_path = root.join(SNAPSHOTS).join(disk.snapshot_name());
    std::fs::create_dir_all(&instance_path).unwrap();
    std::fs::create_dir_all(&clone_path).unwrap();
    std::fs::write(instance_path.join(ROOTFS), "inst-origin").unwrap();
    std::fs::write(clone_path.join(ROOTFS), "clone-origin").unwrap();
    std::fs::write(clone_path.join(COW), "clone-cow").unwrap();

    let sandbox = File::open(&root).unwrap();
    let instance = File::open(&instance_path).unwrap();
    let clone = File::open(&clone_path).unwrap();
    let inst_origin = file_identity(&instance, ROOTFS).unwrap().unwrap();
    let clone_origin = file_identity(&clone, ROOTFS).unwrap().unwrap();
    let clone_cow = file_identity(&clone, COW).unwrap().unwrap();

    // Plaintext adoption (`resident_boots_from_booted`) ALWAYS refuses an
    // encrypted composite, even when both origin and cow live in the clone.
    let clone_composite = BootedFiles::Composite(Backings {
        origin: clone_origin,
        cow: clone_cow,
    });
    assert_eq!(
        code(resident_boots_from_booted(
            &sandbox,
            &disk,
            Some(clone_composite)
        )),
        tonic::Code::FailedPrecondition
    );

    // `refuse_resident_trial_booted` doesn't shortcut on `instance/rootfs.ext4`
    // when the composite's COW lives in a pending attempt clone.
    let split_composite = BootedFiles::Composite(Backings {
        origin: inst_origin,
        cow: clone_cow,
    });
    assert_eq!(
        code(refuse_resident_trial_booted(&sandbox, split_composite)),
        tonic::Code::FailedPrecondition
    );

    // `matches_exact_disk` requires BOTH origin and cow for composites, so a
    // replaced `cow.luks` fails commit verification while matching both passes.
    assert!(clone_composite.matches_exact_disk(&clone).unwrap());
    let wrong_cow = BootedFiles::Composite(Backings {
        origin: clone_origin,
        cow: (clone_cow.0, clone_cow.1.wrapping_add(1)),
    });
    assert!(!wrong_cow.matches_exact_disk(&clone).unwrap());
    assert!(
        !BootedFiles::File(clone_origin)
            .matches_exact_disk(&clone)
            .unwrap()
    );
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_renamed_writable_trial_refuses_when_backing_lookup_fails() {
    let Some(fx) = Fixture::new() else {
        return;
    };
    let jail = fx.root.join("jail");
    std::fs::create_dir(&jail).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));

    // A writable subvolume stays fail-closed even if renamed to an ordinary name
    // and regardless of whether instance/ is intact, absent, a plain directory,
    // or a fresh unrelated subvolume.
    fx.make_clone(false);
    let moved = fx.root.join("snapshots/renamed-trial");
    std::fs::rename(fx.clone_path(), &moved).unwrap();
    let assert_refused = |target: &Path| {
        delete_unless_booted_with(&jail, target, sysfs_error, |_| {
            unreachable!("{} must stay fail-closed", target.display())
        })
        .unwrap_err();
        assert!(target.exists(), "{}", target.display());
    };
    assert_refused(&moved);

    let instance_path = fx.root.join("instance");
    let stashed_instance = fx.root.join("instance-stashed");
    std::fs::rename(&instance_path, &stashed_instance).unwrap();
    assert_refused(&moved);

    std::fs::create_dir(&instance_path).unwrap();
    assert_refused(&moved);
    std::fs::remove_dir(&instance_path).unwrap();

    btrfs::create(&fx.sandbox, OsStr::new("instance")).unwrap();
    assert_refused(&moved);
    artifact_fs::remove_at(&fx.sandbox, OsStr::new("instance")).unwrap();
    std::fs::rename(&stashed_instance, &instance_path).unwrap();

    // An ordinary directory wrapping a moved writable trial also stays fail-closed.
    let wrapper = fx.root.join("snapshots/d-1m-20990101T000200Z");
    std::fs::create_dir(&wrapper).unwrap();
    let wrapped_trial = wrapper.join("trial");
    std::fs::rename(&moved, &wrapped_trial).unwrap();
    assert_refused(&wrapper);
    std::fs::rename(&wrapped_trial, &moved).unwrap();
    std::fs::remove_dir(&wrapper).unwrap();

    // A read-only subvolume STILL stays fail-closed while a live loop device
    // backs any file inside it (btrfs lets an owner flip a subvolume read-only
    // without detaching an active loop device).
    std::fs::write(moved.join(ROOTFS), vec![0u8; 4096]).unwrap();
    let moved_fd = trusted_paths::open_directory(&moved).unwrap();
    let backing = crate::device_backing::Backing::open_pinned(
        moved_fd.try_clone().unwrap(),
        OsStr::new(ROOTFS),
    )
    .unwrap();
    let live_loop = crate::device_backing::LoopDevice::attach(&backing, false).unwrap();
    btrfs::set_readonly(&moved_fd, true).unwrap();
    assert_refused(&moved);
    drop(live_loop);
    drop(backing);
    btrfs::set_readonly(&moved_fd, false).unwrap();

    // A read-only subvolume holding a nested subvolume fails non-recursively
    // with FailedPrecondition on BOTH degraded and resolved delete paths.
    let outer = fx.root.join("snapshots/d-1m-20990101T000300Z");
    btrfs::create(&fx.snapshots(), OsStr::new("d-1m-20990101T000300Z")).unwrap();
    let outer_fd = trusted_paths::open_directory(&outer).unwrap();
    btrfs::snapshot(&fx.instance(), &outer_fd, OsStr::new("nested"), false).unwrap();
    btrfs::set_readonly(&outer_fd, true).unwrap();
    let nested_err = delete_unless_booted_with(&jail, &outer, sysfs_error, |_| {
        unreachable!("degraded delete never calls recursive fallback")
    });
    assert_eq!(code(nested_err), tonic::Code::FailedPrecondition);
    assert!(outer.join("nested").exists());
    let resolved_nested_err = delete_unless_booted_with(
        &jail,
        &outer,
        |_| Ok(None),
        |_| unreachable!("resolved checked delete handles removal"),
    );
    assert_eq!(code(resolved_nested_err), tonic::Code::FailedPrecondition);
    assert!(outer.join("nested").exists());

    // A plain directory on btrfs wrapping a nested subvolume also refuses
    // resolved CheckedRemoval::Any deletion without destroying the subvolume.
    let plain_outer = fx.root.join("snapshots/d-1m-20990101T000400Z");
    std::fs::create_dir(&plain_outer).unwrap();
    let plain_outer_fd = trusted_paths::open_directory(&plain_outer).unwrap();
    btrfs::snapshot(&fx.instance(), &plain_outer_fd, OsStr::new("nested"), false).unwrap();
    let plain_nested_err = delete_unless_booted_with(
        &jail,
        &plain_outer,
        |_| Ok(None),
        |_| unreachable!("resolved checked delete handles removal"),
    );
    assert_eq!(code(plain_nested_err), tonic::Code::FailedPrecondition);
    assert!(plain_outer.join("nested").exists());

    // A single read-only non-attempt snapshot refuses nested subpath removal,
    // and deletes cleanly as a whole subvolume when backing lookup fails.
    let sealed = fx.root.join("snapshots/d-1m-20990101T000000Z");
    btrfs::snapshot(
        &fx.instance(),
        &fx.snapshots(),
        OsStr::new("d-1m-20990101T000000Z"),
        true,
    )
    .unwrap();
    let checked = refuse_if_booted_at(&jail, &sealed, sysfs_error)
        .unwrap()
        .unwrap();
    assert_eq!(
        code(remove_checked(&checked, &sealed.join(ROOTFS))),
        tonic::Code::FailedPrecondition
    );
    assert!(sealed.exists());
    assert!(
        delete_unless_booted_with(&jail, &sealed, sysfs_error, |_| {
            unreachable!("checked delete handles removal")
        })
        .unwrap()
    );
    assert!(!sealed.exists());

    artifact_fs::remove_at(&plain_outer_fd, OsStr::new("nested")).unwrap();
    std::fs::remove_dir(&plain_outer).unwrap();
    btrfs::set_readonly(&outer_fd, false).unwrap();
    artifact_fs::remove_at(&outer_fd, OsStr::new("nested")).unwrap();
    artifact_fs::remove_at(&fx.snapshots(), OsStr::new("d-1m-20990101T000300Z")).unwrap();
    artifact_fs::remove_at(&fx.snapshots(), OsStr::new("renamed-trial")).unwrap();
    artifact_fs::remove_at(&fx.sandbox, OsStr::new("instance")).unwrap();
}

/// With an encrypted composite over a pending clone bound into `jail/rootfs.ext4`,
/// booted-identity resolution sees through the block device to both backings,
/// refuses snapshot deletion, capture of `instance/`, and plaintext adoption,
/// and still lets an unrelated read-only non-attempt snapshot delete if sysfs
/// lookup fails while the composite's loops are live in `/proc/partitions`.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn an_encrypted_composite_over_a_pending_clone_blocks_delete_and_capture() {
    let Some(fx) = Fixture::new() else {
        return;
    };
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new();
    let clone = fx.make_clone(false);
    let clone_path = fx.clone_path();
    let origin_path = clone_path.join(ROOTFS);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&origin_path)
        .unwrap()
        .set_len(32 * MIB as u64)
        .unwrap();
    let cow_path = clone_path.join(COW);
    let dek = [0x42u8; 32];
    let prepared = crate::rootfs_dmcrypt::prepare(crate::rootfs_dmcrypt::PrepareParams {
        sandbox_id,
        origin_path: origin_path.clone(),
        cow_path,
        restore_cow_source: None,
        rootfs_size_bytes: 0,
        dek: &dek,
    })
    .await
    .unwrap();

    let jail = fx.root.join("jail");
    let jail_rootfs = jail.join(ROOTFS);
    let mut mounted = false;

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        std::fs::create_dir(&jail).unwrap();
        std::fs::write(&jail_rootfs, b"").unwrap();
        nix::mount::mount(
            Some(&prepared.mapper_path),
            &jail_rootfs,
            None::<&str>,
            nix::mount::MsFlags::MS_BIND,
            None::<&str>,
        )
        .unwrap();
        mounted = true;

        let clone_origin = file_identity(&clone, ROOTFS).unwrap();
        let clone_cow = file_identity(&clone, COW).unwrap().unwrap();
        assert_eq!(jail_rootfs_at(&jail).unwrap(), clone_origin);
        let booted = booted_files_at(&jail).unwrap().unwrap();
        assert_eq!(
            booted,
            BootedFiles::Composite(super::super::encrypted_attempt::Backings {
                origin: clone_origin.unwrap(),
                cow: clone_cow,
            })
        );

        let delete_err = delete_unless_booted(&jail, &clone_path, |_| {
            unreachable!("live encrypted trial must never be deleted")
        });
        assert_eq!(code(delete_err), tonic::Code::FailedPrecondition);
        assert!(clone_path.exists());

        let capture_err = refuse_resident_trial_at(&jail, &fx.root);
        assert_eq!(code(capture_err), tonic::Code::FailedPrecondition);

        // Plaintext adoption refuses a live encrypted composite.
        assert_eq!(
            code(resident_boots_from_booted(
                &fx.sandbox,
                &fx.disk,
                Some(booted)
            )),
            tonic::Code::FailedPrecondition
        );

        // An unrelated read-only non-attempt snapshot still deletes when sysfs
        // fails, verified against the live loops in /proc/partitions.
        let unrelated = fx.root.join("snapshots/d-1m-20990101T000900Z");
        btrfs::snapshot(
            &fx.instance(),
            &fx.snapshots(),
            OsStr::new("d-1m-20990101T000900Z"),
            true,
        )
        .unwrap();
        let sysfs_error = |_: &nix::sys::stat::FileStat| {
            Err(artifact_fs::error(std::io::Error::other("sysfs EIO")))
        };
        assert!(
            delete_unless_booted_with(&jail, &unrelated, sysfs_error, |_| {
                unreachable!("checked delete handles removal")
            })
            .unwrap()
        );
        assert!(!unrelated.exists());
    }));

    if mounted {
        unmount(&jail_rootfs);
    }
    crate::rootfs_dmcrypt::release(&sandbox_id, &origin_path)
        .await
        .unwrap();
    fx.remove_subvolumes();
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
