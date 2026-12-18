use std::io::Read;
use std::path::{Path, PathBuf};

use super::*;
use crate::service::artifact_fs::btrfs;
use crate::service::commit_exchange::commit_in;
use crate::service::commit_exchange::file_identity;

const ROOTFS: &str = "rootfs.ext4";
const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";

/// A disposable sandbox directory on real btrfs whose `instance/` holds E0.
/// `None` unless opted in.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    sandbox: File,
    disk: AttemptDisk,
}

impl Fixture {
    fn new() -> Option<Self> {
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
        std::fs::write(root.join("instance").join(ROOTFS), b"E0").unwrap();
        std::fs::create_dir(root.join("snapshots")).unwrap();
        let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
        Some(Self {
            _temp: temp,
            root,
            sandbox,
            disk,
        })
    }

    fn dir(&self, path: &str) -> File {
        trusted_paths::open_directory(&self.root.join(path)).unwrap()
    }

    fn clone_path(&self) -> PathBuf {
        self.root.join("snapshots").join(self.disk.snapshot_name())
    }

    /// A writable clone of `instance/`, as CreateBtrfsSnapshot makes it,
    /// whose rootfs then diverges to E1. Returns its rootfs identity.
    fn make_clone(&self) -> Option<FileIdentity> {
        let name = self.disk.snapshot_name();
        btrfs::snapshot(
            &self.dir("instance"),
            &self.dir("snapshots"),
            name.as_ref(),
            false,
        )
        .unwrap();
        std::fs::write(self.clone_path().join(ROOTFS), b"E1").unwrap();
        file_identity(&self.dir(&format!("snapshots/{name}")), ROOTFS).unwrap()
    }

    fn sibling(&self, name: &str) -> PathBuf {
        btrfs::snapshot(
            &self.dir("instance"),
            &self.dir("snapshots"),
            name.as_ref(),
            true,
        )
        .unwrap();
        self.root.join("snapshots").join(name)
    }

    fn discard(&self, booted: Option<FileIdentity>) -> Result<bool, Status> {
        discard_in(&self.sandbox, &self.disk, booted, false)
    }

    fn remove_subvolumes(&self) {
        let snapshots = self.dir("snapshots");
        for name in artifact_fs::entries(&snapshots).unwrap() {
            artifact_fs::remove_at(&snapshots, &name).unwrap();
        }
        artifact_fs::remove_at(&self.sandbox, "instance".as_ref()).unwrap();
    }
}

fn bytes(path: &Path) -> Vec<u8> {
    let mut contents = Vec::new();
    File::open(path.join(ROOTFS))
        .unwrap()
        .read_to_end(&mut contents)
        .unwrap();
    contents
}

fn refused(result: Result<bool, Status>, state: &str) {
    let error = result.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error.message().starts_with(&format!("{state}: ")),
        "{error}"
    );
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_delayed_or_replayed_discard_after_commit_keeps_the_displaced_original() {
    let Some(fx) = Fixture::new() else { return };
    let booted = fx.make_clone();
    assert!(!commit_in(&fx.sandbox, &fx.disk, booted).unwrap());
    // The clone's name now holds E0, and instance/ is E1.
    for booted in [booted, None, booted] {
        refused(fx.discard(booted), "COMMITTED");
        assert_eq!(bytes(&fx.clone_path()), b"E0");
        assert_eq!(bytes(&fx.root.join("instance")), b"E1");
    }
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_discard_before_commit_removes_only_the_clone_and_wins_the_race() {
    let Some(fx) = Fixture::new() else { return };
    let spare = fx.sibling("spare");
    let booted = fx.make_clone();
    assert!(fx.discard(None).unwrap());
    assert!(!fx.clone_path().exists());
    assert_eq!(bytes(&fx.root.join("instance")), b"E0");
    assert_eq!(bytes(&spare), b"E0");
    let late = commit_in(&fx.sandbox, &fx.disk, booted).unwrap_err();
    assert_eq!(late.code(), tonic::Code::NotFound, "{late}");
    assert!(!fx.discard(None).unwrap());
    assert_eq!(bytes(&spare), b"E0");
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn an_exchanged_but_unsealed_commit_isnt_discarded() {
    let Some(fx) = Fixture::new() else { return };
    let booted = fx.make_clone();
    commit_in(&fx.sandbox, &fx.disk, booted).unwrap();
    // A crash between the exchange and the seal leaves the original writable.
    btrfs::set_readonly(
        &trusted_paths::open_directory(&fx.clone_path()).unwrap(),
        false,
    )
    .unwrap();
    refused(fx.discard(None), "COMMITTED");
    assert_eq!(bytes(&fx.clone_path()), b"E0");
    assert_eq!(bytes(&fx.root.join("instance")), b"E1");
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_booted_unrelated_or_encrypted_clone_is_refused_unchanged() {
    let Some(fx) = Fixture::new() else { return };
    let booted = fx.make_clone();
    refused(fx.discard(booted), "PENDING_BOOTED");
    // A live VM must be proven to run from instance/.
    let live = |booted| discard_in(&fx.sandbox, &fx.disk, booted, true);
    refused(live(None), "RUNNING");
    refused(
        live(file_identity(&fx.sandbox, "snapshots").unwrap()),
        "RUNNING",
    );
    assert_eq!(bytes(&fx.clone_path()), b"E1");
    // The jail's bind keeps the inode after its source is renamed away.
    let moved = fx.clone_path().join("moved.ext4");
    std::fs::rename(fx.clone_path().join(ROOTFS), &moved).unwrap();
    refused(fx.discard(booted), "PENDING_BOOTED");
    std::fs::rename(&moved, fx.clone_path().join(ROOTFS)).unwrap();
    assert_eq!(bytes(&fx.clone_path()), b"E1");
    std::fs::write(fx.clone_path().join("cow.luks"), b"header").unwrap();
    refused(fx.discard(None), "ENCRYPTED");
    assert!(fx.clone_path().join("cow.luks").exists());
    artifact_fs::remove_at(&fx.dir("snapshots"), fx.disk.snapshot_name().as_ref()).unwrap();
    // A subvolume planted under the name isn't this instance's clone.
    btrfs::create(&fx.dir("snapshots"), fx.disk.snapshot_name().as_ref()).unwrap();
    std::fs::write(fx.clone_path().join(ROOTFS), b"other").unwrap();
    refused(fx.discard(None), "UNPROVEN");
    assert_eq!(bytes(&fx.clone_path()), b"other");
    fx.remove_subvolumes();
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn the_handler_path_refuses_a_clone_bound_into_the_jail() {
    use nix::mount::{MntFlags, MsFlags, mount, umount2};
    /// Detaches the bind even if the test panics while it's mounted.
    struct Bind<'a>(&'a Path);
    impl Drop for Bind<'_> {
        fn drop(&mut self) {
            let _ = umount2(self.0, MntFlags::MNT_DETACH);
        }
    }
    let not_live = || Ok(false);
    let Some(fx) = Fixture::new() else { return };
    fx.make_clone();
    // The jail binds the attempt's rootfs, as a launch from the clone does.
    let jail = fx.root.join("jail");
    std::fs::create_dir(&jail).unwrap();
    let bound = jail.join(ROOTFS);
    std::fs::write(&bound, b"").unwrap();
    let source = fx.clone_path().join(ROOTFS);
    mount(
        Some(&source),
        &bound,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let bind = Bind(&bound);
    let result = discard_at(&fx.root, &jail, &fx.disk, not_live);
    drop(bind);
    refused(result, "PENDING_BOOTED");
    assert_eq!(bytes(&fx.clone_path()), b"E1");
    // Once the jail lets go, the same path discards it.
    assert!(discard_at(&fx.root, &jail, &fx.disk, not_live).unwrap());
    assert!(!discard_at(&fx.root.join("gone"), &jail, &fx.disk, not_live).unwrap());
    fx.remove_subvolumes();
}

#[tokio::test]
async fn a_discard_needs_a_fence_and_is_refused_as_busy_during_other_artifact_work() {
    let service = crate::service::tests::service_tests::service_for_unit_tests().await;
    let request = |execution_fence| {
        let mut request = Request::new(DiscardAttemptDiskRequest {
            sandbox_id: SANDBOX.into(),
            attempt_id: ATTEMPT.into(),
            execution_fence,
        });
        request
            .extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
        request
    };
    let error = service
        .discard_attempt_disk(request(None))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert_eq!(
        error.message(),
        "DiscardAttemptDisk needs an execution fence"
    );
    // A concurrent commit holds this same lock, so the two never interleave.
    let held = service.lock_sandbox_artifacts(SANDBOX).await.unwrap();
    let error = service
        .discard_attempt_disk(request(Some(Default::default())))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    drop(held);
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_read_only_stand_in_or_a_nested_subvolume_is_refused_unchanged() {
    let Some(fx) = Fixture::new() else { return };
    // An ordinary snapshot moved under the attempt's name isn't its clone.
    fx.sibling(&fx.disk.snapshot_name());
    refused(fx.discard(None), "READONLY");
    assert_eq!(bytes(&fx.clone_path()), b"E0");
    artifact_fs::remove_at(&fx.dir("snapshots"), fx.disk.snapshot_name().as_ref()).unwrap();
    fx.make_clone();
    btrfs::create(
        &fx.dir(&format!("snapshots/{}", fx.disk.snapshot_name())),
        "inner".as_ref(),
    )
    .unwrap();
    refused(fx.discard(None), "NESTED");
    assert_eq!(bytes(&fx.clone_path()), b"E1");
    assert!(fx.clone_path().join("inner").is_dir());
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_live_vm_proven_on_instance_doesnt_block_the_discard() {
    use super::super::encrypted_attempt::Backings;
    let Some(fx) = Fixture::new() else { return };
    let on_clone = fx.make_clone().unwrap();
    let (inst, clone) = (
        file_identity(&fx.dir("instance"), ROOTFS).unwrap().unwrap(),
        on_clone,
    );
    let call = |b| discard_in_booted(&fx.sandbox, &fx.disk, || Ok(Some(b)), || Ok(true));
    let cow_on_clone = BootedFiles::Composite(Backings {
        origin: inst,
        cow: clone,
    });
    refused(call(cow_on_clone), "PENDING_BOOTED");
    let other_dev = [1, 2, 3]
        .into_iter()
        .find(|&d| d != inst.0 && d != clone.0)
        .unwrap();
    let cow_elsewhere = BootedFiles::Composite(Backings {
        origin: inst,
        cow: (other_dev, 1),
    });
    refused(call(cow_elsewhere), "RUNNING");
    assert!(discard_in(&fx.sandbox, &fx.disk, Some(inst), true).unwrap());
    assert!(!fx.clone_path().exists());
    assert_eq!(bytes(&fx.root.join("instance")), b"E0");
    fx.remove_subvolumes();
}

#[test]
fn an_absent_attempt_on_a_non_btrfs_cache_is_a_clean_no_op() {
    let temp = tempfile::tempdir().unwrap();
    let sandbox = File::open(temp.path()).unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    assert!(!discard_in(&sandbox, &disk, None, true).unwrap());
    std::fs::create_dir(temp.path().join("snapshots")).unwrap();
    assert!(!discard_in(&sandbox, &disk, None, false).unwrap());
    let (bad_jail, gone) = (temp.path().join("bad-jail"), temp.path().join("gone"));
    std::fs::write(&bad_jail, "").unwrap();
    assert!(!discard_at(temp.path(), &bad_jail, &disk, || unreachable!()).unwrap());
    assert!(!discard_at(&gone, &bad_jail, &disk, || unreachable!()).unwrap());
}
