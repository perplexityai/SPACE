use std::os::unix::fs::FileExt;

use super::*;
use crate::proto::{EncryptedRootfsForkSource, LaunchDiskSource};
use crate::rootfs_dmcrypt::{PrepareParams, prepare, prepare_in, release};
use crate::service::artifact_fs::{self, btrfs};
use crate::service::commit_exchange::{commit_in, delete_unless_booted, file_identity};
use crate::service::launch_source::AttemptDiskState;
use crate::service::tests::service_tests::{root_request, service_for_unit_tests};

const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";

fn source() -> Option<LaunchDiskSource> {
    Some(LaunchDiskSource {
        attempt_id: ATTEMPT.into(),
    })
}

#[test]
fn only_the_attempt_rpc_takes_an_attempt_disk() {
    let sandbox_id = SandboxId::new();
    let request = |launch_disk_source, fork: bool| PrepareEncryptedRootfsRequest {
        sandbox_id: sandbox_id.to_string(),
        launch_disk_source,
        fork_source: fork.then(|| EncryptedRootfsForkSource {
            sandbox_id: SandboxId::new().to_string(),
        }),
        ..Default::default()
    };
    let code = |req: &PrepareEncryptedRootfsRequest, attempt_rpc| {
        requested_disk(&sandbox_id, req, attempt_rpc)
            .unwrap_err()
            .code()
    };
    assert_eq!(
        requested_disk(&sandbox_id, &request(None, false), false).unwrap(),
        None
    );
    assert_eq!(
        code(&request(source(), false), false),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        code(&request(None, false), true),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        code(&request(source(), true), true),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        requested_disk(&sandbox_id, &request(source(), false), true).unwrap(),
        Some(AttemptDisk::parse(&sandbox_id.to_string(), ATTEMPT).unwrap())
    );
}

/// The old RPC refuses the field before it fetches a key or opens a disk.
/// This is the refusal a new node gives; an older one never sees the attempt
/// RPC at all.
#[tokio::test(flavor = "current_thread")]
async fn the_old_rpc_refuses_an_attempt_disk_before_touching_one() {
    let service = service_for_unit_tests().await;
    service.attempt_disk_gate.set_open(true);
    let error = service
        .prepare_encrypted_rootfs(root_request(PrepareEncryptedRootfsRequest {
            sandbox_id: SandboxId::new().to_string(),
            launch_disk_source: source(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error.message().contains("PrepareEncryptedAttemptRootfs"),
        "{error}"
    );
}

/// A disposable sandbox directory on real btrfs whose `instance/` holds an
/// encrypted E0 disk with one guest write. `None` unless opted in.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    sandbox: File,
    id: SandboxId,
    disk: AttemptDisk,
    key: zeroize::Zeroizing<Vec<u8>>,
    /// Both whole E0 files, taken before any attempt work.
    e0: [Vec<u8>; 2],
}

const SECTOR: u64 = 4096;

/// On a failed assertion, tear the host state down best effort, so a failure
/// doesn't strand a device-mapper stack, loop devices or a bind mount.
impl Drop for Fixture {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let run = |program: &str, args: &[&str]| {
            std::process::Command::new(program).args(args).output().ok()
        };
        let (jail, composite) = (self.root.join("jail"), format!("sbxroot-{}", self.id));
        run("umount", &["-l", &jail.join(ROOTFS).to_string_lossy()]);
        run("dmsetup", &["remove", "--retry", &composite]);
        run("cryptsetup", &["close", &format!("{composite}-cow")]);
        for name in ["instance", "clone", "recovered"] {
            for file in [ROOTFS, COW] {
                let path = self.dir(name).join(file);
                let Some(found) = run("losetup", &["-j", &path.to_string_lossy()]) else {
                    continue;
                };
                for line in String::from_utf8_lossy(&found.stdout).lines() {
                    if let Some((device, _)) = line.split_once(':') {
                        run("losetup", &["-d", device]);
                    }
                }
            }
        }
        if let Ok(snapshots) = trusted_paths::open_directory(&self.root.join("snapshots")) {
            for name in artifact_fs::entries(&snapshots).unwrap_or_default() {
                let _ = artifact_fs::remove_at(&snapshots, &name);
            }
        }
        let _ = artifact_fs::remove_at(&self.sandbox, "instance".as_ref());
    }
}

impl Fixture {
    async fn new() -> Option<Self> {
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
        File::create(root.join("instance").join(ROOTFS))
            .unwrap()
            .set_len(16 << 20)
            .unwrap();
        std::fs::create_dir(root.join("snapshots")).unwrap();
        let id = SandboxId::new();
        let mut fixture = Self {
            _temp: temp,
            root,
            sandbox,
            id,
            disk: AttemptDisk::parse(&id.to_string(), ATTEMPT).unwrap(),
            key: zeroize::Zeroizing::new(vec![7; 32]),
            e0: [Vec::new(), Vec::new()],
        };
        let mapper = fixture.open("instance").await.unwrap();
        write(&mapper, b"E0");
        fixture.close("instance").await;
        fixture.e0 = fixture.bytes("instance");
        let [rootfs, cow] = &fixture.e0;
        assert!(
            btrfs::is_subvolume(&trusted_paths::open_directory(&fixture.dir("instance")).unwrap())
                .unwrap()
        );
        eprintln!(
            "fixture ready: btrfs subvolume {} with E0 rootfs {} bytes sha256 {}, cow.luks {} bytes sha256 {}",
            fixture.dir("instance").display(),
            rootfs.len(),
            digest(rootfs),
            cow.len(),
            digest(cow),
        );
        Some(fixture)
    }

    fn dir(&self, name: &str) -> PathBuf {
        match name {
            "instance" => self.root.join("instance"),
            "recovered" => self.root.join("snapshots").join("recovered"),
            _ => self.clone_path(),
        }
    }

    fn clone_path(&self) -> PathBuf {
        self.root.join("snapshots").join(self.disk.snapshot_name())
    }

    async fn open(&self, name: &str) -> Result<PathBuf, crate::rootfs_dmcrypt::DmCryptError> {
        self.open_with(name, &self.key).await
    }

    async fn open_with(
        &self,
        name: &str,
        dek: &[u8],
    ) -> Result<PathBuf, crate::rootfs_dmcrypt::DmCryptError> {
        prepare(PrepareParams {
            sandbox_id: self.id,
            origin_path: self.dir(name).join(ROOTFS),
            cow_path: self.dir(name).join(COW),
            restore_cow_source: None,
            rootfs_size_bytes: 0,
            dek,
        })
        .await
        .map(|prepared| prepared.mapper_path)
    }

    async fn close(&self, name: &str) {
        release(&self.id, &self.dir(name).join(ROOTFS))
            .await
            .unwrap();
    }

    /// What CreateBtrfsSnapshot makes for an encrypted attempt name.
    fn make_clone(&self) -> File {
        crate::service::snapshots::capture_instance_snapshot(
            &self.dir("instance"),
            &self.root.join("snapshots"),
            self.disk.snapshot_name().as_ref(),
            true,
            true,
            || Ok(()),
        )
        .unwrap();
        trusted_paths::open_directory(&self.clone_path()).unwrap()
    }

    /// Both whole disk files in `name`.
    fn bytes(&self, name: &str) -> [Vec<u8>; 2] {
        [ROOTFS, COW].map(|file| std::fs::read(self.dir(name).join(file)).unwrap())
    }

    /// Compare every byte of both files in `name` with the E0 baseline.
    fn assert_e0(&self, name: &str, stage: &str) {
        let now = self.bytes(name);
        for (file, (now, then)) in [ROOTFS, COW].iter().zip(now.iter().zip(&self.e0)) {
            assert!(now == then, "{name}/{file} changed {stage}");
        }
        eprintln!(
            "E0 byte-for-byte equal at {name}/ {stage}: rootfs {} cow.luks {}",
            digest(&now[0]),
            digest(&now[1]),
        );
    }

    fn remove_subvolumes(&self) {
        let snapshots = trusted_paths::open_directory(&self.root.join("snapshots")).unwrap();
        for name in artifact_fs::entries(&snapshots).unwrap() {
            artifact_fs::remove_at(&snapshots, &name).unwrap();
        }
        artifact_fs::remove_at(&self.sandbox, "instance".as_ref()).unwrap();
    }
}

fn digest(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

fn write(mapper: &Path, data: &[u8]) {
    let disk = File::options().write(true).open(mapper).unwrap();
    disk.write_all_at(data, SECTOR).unwrap();
    disk.sync_all().unwrap();
}

fn read(mapper: &Path) -> [u8; 2] {
    let mut data = [0; 2];
    File::open(mapper)
        .unwrap()
        .read_exact_at(&mut data, SECTOR)
        .unwrap();
    data
}

fn code<T: std::fmt::Debug>(result: Result<T, Status>) -> tonic::Code {
    result.unwrap_err().code()
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn an_encrypted_clone_boots_through_its_own_composite_and_commits() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let mapper = format!("/dev/mapper/sbxroot-{}", fx.id);
    fx.assert_e0("instance", "before the attempt");
    let clone = fx.make_clone();
    fx.assert_e0("instance", "after the attempt clone");
    fx.assert_e0("clone", "as the fresh clone");
    assert_eq!(
        launch_source::inspect(&fx.sandbox, &fx.disk).unwrap(),
        AttemptDiskState::Pending
    );

    // A stale composite over instance/ is never reused or bound for the clone.
    fx.open("instance").await.unwrap();
    fx.open("clone").await.unwrap_err();
    assert_eq!(
        code(open_clone_device_in(&fx.sandbox, &mapper, &fx.disk)),
        tonic::Code::FailedPrecondition
    );
    assert!(!composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.close("instance").await;
    fx.assert_e0("instance", "after refusing a stale E0 composite");

    // A failed prepare unwinds without touching E0.
    fx.open_with("clone", &[9; 32]).await.unwrap_err();
    assert!(live_backings(&fx.id).unwrap().is_none());
    fx.assert_e0("instance", "after a failed attempt prepare");

    // The clone's composite reads the clone and carries E0's guest writes.
    let built = PathBuf::from(&mapper);
    assert_eq!(fx.open("clone").await.unwrap(), built);
    let backings = live_backings(&fx.id).unwrap().unwrap();
    assert!(backings.of(&clone).unwrap());
    assert!(
        !backings
            .of(&trusted_paths::open_directory(&fx.dir("instance")).unwrap())
            .unwrap()
    );
    open_clone_device_in(&fx.sandbox, &mapper, &fx.disk).unwrap();
    assert_eq!(&read(&built), b"E0");
    write(&built, b"E1");
    assert_eq!(&read(&built), b"E1");
    fx.assert_e0("instance", "after prepare and a synced E1 write");

    // The bound composite stands for the clone's origin.
    let stat = nix::sys::stat::stat(built.as_path()).unwrap();
    let booted = booted_identity(&stat).unwrap();
    assert_eq!(Some(booted), file_identity(&clone, ROOTFS).unwrap());
    assert_eq!(
        code(commit_in(
            &fx.sandbox,
            &fx.disk,
            file_identity(&fx.sandbox, "instance").unwrap()
        )),
        tonic::Code::FailedPrecondition
    );
    fx.assert_e0("instance", "after a refused commit");
    // A COW renamed over the clone's after the build isn't the one the VM
    // writes, so it isn't published as the trial's disk.
    let cow = fx.clone_path().join(COW);
    let (kept, copy) = (cow.with_extension("kept"), cow.with_extension("copy"));
    std::fs::hard_link(&cow, &kept).unwrap();
    std::fs::copy(&cow, &copy).unwrap();
    std::fs::rename(&copy, &cow).unwrap();
    assert_eq!(
        code(commit_in(&fx.sandbox, &fx.disk, Some(booted))),
        tonic::Code::FailedPrecondition
    );
    std::fs::rename(&kept, &cow).unwrap();
    // So is an origin renamed over the clone's.
    let origin = fx.clone_path().join(ROOTFS);
    std::fs::hard_link(&origin, &kept).unwrap();
    std::fs::copy(&origin, &copy).unwrap();
    std::fs::rename(&copy, &origin).unwrap();
    let refused = require_booted_cow(&fx.id, &clone);
    assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    std::fs::rename(&kept, &origin).unwrap();
    fx.assert_e0("instance", "after refusing a commit over a replaced COW");
    assert!(!commit_in(&fx.sandbox, &fx.disk, Some(booted)).unwrap());
    assert_eq!(
        launch_source::inspect(&fx.sandbox, &fx.disk).unwrap(),
        AttemptDiskState::Committed
    );
    fx.close("instance").await;
    // The displaced copy under the clone's name is E0. (`clone` follows its
    // subvolume, which is instance/ now, so reopen the name.)
    fx.assert_e0("clone", "at the displaced path after the exchange");
    // It's read-only; a writable snapshot of it boots E0 again.
    let snapshots = trusted_paths::open_directory(&fx.root.join("snapshots")).unwrap();
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    btrfs::snapshot(&displaced, &snapshots, "recovered".as_ref(), false).unwrap();
    fx.assert_e0("recovered", "as a writable copy of the displaced E0");
    assert_eq!(&read(&fx.open("recovered").await.unwrap()), b"E0");
    fx.close("recovered").await;
    fx.assert_e0("clone", "after E0 was recovered from it");
    assert_eq!(&read(&fx.open("instance").await.unwrap()), b"E1");
    fx.close("instance").await;
    eprintln!("released: the fixture's displaced E0 and E1 subvolumes are deleted at test cleanup");
    fx.remove_subvolumes();
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn a_discard_refuses_a_booted_clone_and_leaves_e0_after_removal() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let mapper = format!("/dev/mapper/sbxroot-{}", fx.id);
    fx.assert_e0("instance", "before the attempt");
    fx.make_clone();
    fx.open("clone").await.unwrap();
    write(Path::new(&mapper), b"E1");
    fx.assert_e0("instance", "after prepare and a synced E1 write");

    // A VM booted from the composite keeps its clone.
    let device = trusted_paths::open_rootfs_device(Path::new(&mapper)).unwrap();
    std::fs::create_dir(fx.root.join("jail")).unwrap();
    let jail = trusted_paths::open_directory(&fx.root.join("jail")).unwrap();
    let target = trusted_paths::open_bind_target(&jail, ROOTFS.as_ref()).unwrap();
    trusted_paths::bind_pinned_files(&device, &target).unwrap();
    let refused = delete_unless_booted(&fx.root.join("jail"), &fx.clone_path(), |_| {
        unreachable!("a booted clone isn't deleted")
    });
    assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    assert!(fx.clone_path().exists());
    // DiscardAttemptDisk refuses it, booted or not; DeleteBtrfsSnapshot removes it.
    let discard = |live| {
        let booted = commit_exchange::jail_rootfs_at(&fx.root.join("jail")).unwrap();
        let r = crate::service::attempt_discard::discard_in(&fx.sandbox, &fx.disk, booted, live);
        r.unwrap_err().message().to_owned()
    };
    assert!(discard(true).starts_with("PENDING_BOOTED"));
    // Nor is a disk-only checkpoint of instance/ taken while the trial runs.
    let resident = || commit_exchange::refuse_resident_trial_at(&fx.root.join("jail"), &fx.root);
    let refused = crate::service::snapshots::capture_instance_snapshot(
        &fx.dir("instance"),
        &fx.root.join("snapshots"),
        "checkpoint".as_ref(),
        false,
        true,
        resident,
    );
    assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    assert!(!fx.root.join("snapshots/checkpoint").exists());
    // Work on instance/ itself waits out the trial of instance/.
    assert_eq!(
        code(launch_source::refuse_instance_trial_in(&fx.sandbox)),
        tonic::Code::FailedPrecondition
    );
    assert!(
        crate::service::cleanup_helpers::unmount_existing_path(fx.root.join("jail").join(ROOTFS))
            .unwrap()
    );
    assert!(discard(false).starts_with("ENCRYPTED"));
    fx.assert_e0("instance", "after refused discards");

    // With no VM, the composite over the clone closes, then the clone goes.
    assert!(composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.close("clone").await;
    assert!(live_backings(&fx.id).unwrap().is_none());
    assert!(!composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    let snapshots = trusted_paths::open_directory(&fx.root.join("snapshots")).unwrap();
    assert!(artifact_fs::remove_at(&snapshots, fx.disk.snapshot_name().as_ref()).unwrap());
    assert!(!fx.clone_path().exists());
    assert_eq!(
        launch_source::inspect(&fx.sandbox, &fx.disk).unwrap(),
        AttemptDiskState::Absent
    );
    fx.assert_e0("instance", "after the attempt is discarded and removed");
    assert_eq!(&read(&fx.open("instance").await.unwrap()), b"E0");
    fx.close("instance").await;
    fx.assert_e0("instance", "after reopening E0");
    fx.remove_subvolumes();
}

/// A node downgraded to a build without this RPC after the clone was prepared:
/// the older launch path opens a clone only as a plaintext file and refuses a
/// device plus a launch source, so it can't boot it, and E0 stays as it was.
/// The new node still boots the prepared copy.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn a_prepared_clone_is_refused_by_the_older_launch_path() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let mapper = format!("/dev/mapper/sbxroot-{}", fx.id);
    fx.make_clone();
    fx.open("clone").await.unwrap();
    assert_eq!(
        code(launch_source::open_pending_clone(&fx.sandbox, &fx.disk)),
        tonic::Code::FailedPrecondition
    );
    fx.assert_e0(
        "instance",
        "after the older launch path refused the prepared clone",
    );
    open_clone_device_in(&fx.sandbox, &mapper, &fx.disk).unwrap();
    assert_eq!(&read(Path::new(&mapper)), b"E0");
    fx.close("clone").await;
    fx.assert_e0("instance", "after the prepared clone closed");
    fx.remove_subvolumes();
}

/// The kernel's device-mapper table, not the mapper node, decides what's
/// live: with its node gone, a composite over the clone keeps its COW
/// through staging, and a discard still finds and closes it.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn a_live_composite_without_its_mapper_node_keeps_its_cow() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let name = format!("sbxroot-{}", fx.id);
    let mapper = format!("/dev/mapper/{name}");
    let clone = fx.make_clone();
    fx.open("clone").await.unwrap();
    write(Path::new(&mapper), b"E1");
    let before = fx.bytes("clone");
    std::fs::remove_file(&mapper).unwrap();
    assert!(live_backings(&fx.id).unwrap().unwrap().of(&clone).unwrap());
    assert!(composite_to_close(&fx.id, &fx.clone_path()).unwrap());

    let source = fx.root.join("snapshots").join("restore.cow.luks");
    std::fs::write(&source, b"a restore that must not land").unwrap();
    stage_restore_cow(fx.id, &clone, source).await.unwrap();
    assert!(fx.bytes("clone") == before, "the live clone's COW changed");
    eprintln!(
        "clone COW unchanged under a live composite with no mapper node: cow.luks {}",
        digest(&before[1])
    );
    fx.assert_e0(
        "instance",
        "after staging was refused under a live composite",
    );
    // Preparing again reuses the live composite and makes its node again.
    assert_eq!(fx.open("clone").await.unwrap(), PathBuf::from(&mapper));
    assert!(Path::new(&mapper).exists());

    fx.close("clone").await;
    for name in [name.clone(), format!("{name}-cow")] {
        assert_eq!(dm_device_named(&name).unwrap(), None, "{name}");
    }
    assert!(!composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.remove_subvolumes();
}

/// A build that stopped before making the composite leaves its COW crypt
/// device. A discard closes it with the clone it reads, and only that one.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn a_lone_cow_crypt_device_closes_with_its_clone() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let (name, cow) = (
        format!("sbxroot-{}", fx.id),
        format!("sbxroot-{}-cow", fx.id),
    );
    let remove_composite = || {
        let removed = std::process::Command::new("dmsetup")
            .args(["remove", &name])
            .status();
        assert!(removed.unwrap().success());
    };
    fx.make_clone();
    fx.open("instance").await.unwrap();
    remove_composite();
    assert!(!composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.close("instance").await;

    fx.open("clone").await.unwrap();
    remove_composite();
    assert!(dm_device_named(&cow).unwrap().is_some());
    assert!(live_backings(&fx.id).unwrap().is_none());
    assert!(composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.close("clone").await;
    assert_eq!(dm_device_named(&cow).unwrap(), None);
    let loops = std::process::Command::new("losetup")
        .args(["-j", &fx.clone_path().join(COW).to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        loops.status.success(),
        "{}",
        String::from_utf8_lossy(&loops.stderr)
    );
    assert!(loops.stdout.is_empty());
    assert!(!composite_to_close(&fx.id, &fx.clone_path()).unwrap());
    fx.assert_e0("instance", "after a lone COW device closed with its clone");
    fx.remove_subvolumes();
}

/// The composite is found by its kernel name: a node elsewhere doesn't count,
/// and an entry that can't be read refuses rather than reading as absent.
/// A build over a COW other than the clone's fails closed and closes both devices.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn a_build_over_a_replaced_cow_is_unwound() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let clone = fx.make_clone();
    fx.open("clone").await.unwrap();
    let (cow, displaced) = (fx.clone_path().join(COW), fx.clone_path().join("displaced"));
    std::fs::rename(&cow, &displaced).unwrap();
    std::fs::write(&cow, b"a replacement COW").unwrap();
    let built = require_built_over(fx.id, clone, &fx.clone_path().join(ROOTFS)).await;
    assert_eq!(code(built), tonic::Code::FailedPrecondition);
    for name in [
        format!("sbxroot-{}", fx.id),
        format!("sbxroot-{}-cow", fx.id),
    ] {
        assert_eq!(dm_device_named(&name).unwrap(), None, "{name}");
    }
    let loops = std::process::Command::new("losetup")
        .args(["-j", &displaced.to_string_lossy()])
        .output()
        .unwrap();
    assert!(loops.status.success() && loops.stdout.is_empty());
    fx.assert_e0("instance", "after a build over a replaced COW was unwound");
    fx.remove_subvolumes();
}

#[cfg(target_os = "linux")]
#[test]
fn the_composite_is_found_by_its_sysfs_name() {
    let class_block = tempfile::tempdir().unwrap();
    let device = |dir: &str, name: &str, dev: &str| {
        let path = class_block.path().join(dir);
        std::fs::create_dir_all(path.join("dm")).unwrap();
        std::fs::write(path.join("dm/name"), format!("{name}\n")).unwrap();
        std::fs::write(path.join("dev"), format!("{dev}\n")).unwrap();
    };
    std::fs::create_dir(class_block.path().join("loop3")).unwrap();
    device("dm-0", "sbxroot-other", "252:0");
    device("dm-7", "sbxroot-wanted", "252:7");
    let lookup = |name| dm_device_named_in(class_block.path(), name);
    let found = Some(nix::sys::stat::makedev(252, 7));
    assert_eq!(lookup("sbxroot-wanted").unwrap(), found);
    assert_eq!(lookup("sbxroot-missing").unwrap(), None);

    std::fs::write(class_block.path().join("dm-7/dev"), "garbage\n").unwrap();
    lookup("sbxroot-wanted").unwrap_err();
    std::fs::remove_dir_all(class_block.path().join("dm-7")).unwrap();
    std::fs::create_dir_all(class_block.path().join("dm-7/dm/name")).unwrap();
    lookup("sbxroot-missing").unwrap_err();
}

/// The attempt build opens its disks through the pinned clone. With the
/// clone's name moved to an empty directory, it still builds over the clone
/// and formats nothing at that name, and a clone with no COW is refused.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn the_attempt_build_opens_its_disks_through_the_pinned_clone() {
    let Some(fx) = Fixture::new().await else {
        return;
    };
    let clone = fx.make_clone();
    let path = fx.clone_path();
    let moved = fx.root.join("snapshots").join("moved");
    std::fs::rename(&path, &moved).unwrap();
    std::fs::create_dir(&path).unwrap();
    let build = || {
        prepare_in(
            PrepareParams {
                sandbox_id: fx.id,
                origin_path: path.join(ROOTFS),
                cow_path: path.join(COW),
                restore_cow_source: None,
                rootfs_size_bytes: 0,
                dek: &fx.key,
            },
            Some(clone.try_clone().unwrap()),
        )
    };
    build().await.unwrap();
    assert!(live_backings(&fx.id).unwrap().unwrap().of(&clone).unwrap());
    release(&fx.id, &moved.join(ROOTFS)).await.unwrap();
    std::fs::remove_file(moved.join(COW)).unwrap();
    build().await.unwrap_err();
    assert!(!moved.join(COW).exists() && !path.join(COW).exists());
    assert!(live_backings(&fx.id).unwrap().is_none());
    eprintln!("attempt build used the pinned clone and refused a clone with no COW");
    fx.assert_e0("instance", "after builds through a moved clone name");
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&moved, &path).unwrap();
    fx.remove_subvolumes();
}
