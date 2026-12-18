use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ArtifactComponentRole, ExecutionMetadata,
    RuntimeKind,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_template_model::TemplateName;
use tonic::Code;
use uuid::Uuid;

use super::*;

#[cfg(target_os = "linux")]
use {
    crate::service::artifact_fs::btrfs,
    nix::unistd::{Gid, Uid, chown},
    pplx_space_host_layout::identities::gids,
    rustix::fs::{IFlags, ioctl_setflags},
    std::ffi::OsStr,
    std::os::unix::fs::{MetadataExt, PermissionsExt},
    std::os::unix::process::CommandExt,
    std::path::PathBuf,
    std::process::{Command, Stdio},
};

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-111111111111";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-222222222222";
#[cfg(target_os = "linux")]
const ROOTFS: &str = "rootfs.ext4";

fn kernel_component(role: String) -> ArtifactComponentMetadata {
    ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some(ArtifactComponentRole::parse(role).unwrap()),
        version: None,
        digest: None,
        format: None,
    }
}

fn sample_meta(
    sbx: SandboxId,
    kind: RuntimeKind,
    extra: Vec<ArtifactComponentMetadata>,
    tpl: &str,
) -> SandboxArtifactMetadata {
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let env = envs
        .into_iter()
        .find(|e| e.release().release.kind == kind)
        .unwrap();
    let base = env.definition().execution_requirements().unwrap();
    let mut comps = base.components().to_vec();
    comps.extend(extra);
    let exec = ExecutionMetadata::new(
        base.runtime().clone(),
        base.guest(),
        base.state_format().cloned(),
        comps,
    )
    .unwrap();
    SandboxArtifactMetadata::new(sbx, exec, TemplateName::parse(tpl).unwrap(), None)
}

fn write_e0_published(dir: &Path, meta: &SandboxArtifactMetadata) -> Vec<u8> {
    let bytes = serde_json::to_vec_pretty(meta).unwrap();
    fs::write(dir.join(TARGET_METADATA_NAME), &bytes).unwrap();
    bytes
}
fn open_dir(path: &Path) -> File {
    trusted_paths::open_directory(path).unwrap()
}
fn assert_code<T: std::fmt::Debug>(res: Result<T, Status>, expected: Code) {
    assert_eq!(res.unwrap_err().code(), expected);
}
fn assert_precond<T: std::fmt::Debug>(res: Result<T, Status>) {
    assert_code(res, Code::FailedPrecondition);
}
fn seed_record_phase(
    layout: StagingLayout<'_>,
    disk: &AttemptDisk,
    clone_subvolume_uuid: Uuid,
    phase: AttemptStagePhase,
    metadata: &SandboxArtifactMetadata,
) {
    let parent = open_dir(layout.stage_parent);
    let s =
        open_or_create_sandbox_stage(&parent, layout.expected_owner, disk.sandbox_id()).unwrap();
    let rec = StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid,
        phase,
        metadata: metadata.clone(),
    };
    write_staged_record(&s, &rec).unwrap();
}

#[test]
fn staging_crash_replay_launch_guards_and_startup_init_checks() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().canonicalize().unwrap();
    let layout = StagingLayout::for_test_root(&cache);
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let sandbox_dir = cache.join(SANDBOX);
    fs::create_dir(&sandbox_dir).unwrap();
    let sandbox = open_dir(&sandbox_dir);

    let sbx_id = *disk.sandbox_id();
    let meta = |kind, tpl| sample_meta(sbx_id, kind, vec![], tpl);
    let (e0, e1, e2) = (
        meta(RuntimeKind::Firecracker, "seed-e0"),
        meta(RuntimeKind::CloudHypervisor, "seed-e1"),
        meta(RuntimeKind::CloudHypervisor, "seed-e2"),
    );
    let e0_bytes = write_e0_published(&sandbox_dir, &e0);
    let (clone_uuid, other_uuid) = (Uuid::now_v7(), Uuid::now_v7());
    let stage = |u, m| stage_in(layout, &sandbox, &disk, u, m);
    let verify = |u, e| verify_for_launch_in(layout, &sandbox, &disk, u, e);

    // Missing staging root / missing parent reports absent cleanly.
    let nonexistent = StagingLayout::for_test_root(Path::new("/nonexistent-space-root-9094"));
    assert_eq!(inspect_record_phase_in(nonexistent, &disk).unwrap(), None);
    assert_precond(verify(clone_uuid, &e1.execution));

    // Metadata fitting Staged + public metadata.json yet exceeding 1 MiB once
    // promoted to CommitAuthorized is rejected before creating .attempt-metadata.
    use AttemptStagePhase::{CommitAuthorized, Published, Staged};
    let edge_for = |c| sample_meta(sbx_id, RuntimeKind::Firecracker, c, "seed-edge");
    let rec_for = |phase, metadata| StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid: clone_uuid,
        phase,
        metadata,
    };
    let len_of = |c: &[ArtifactComponentMetadata]| {
        let rec = rec_for(Staged, edge_for(c.to_vec()));
        serde_json::to_vec_pretty(&rec).unwrap().len() as u64
    };
    let pad = "a".repeat(100);
    let mk = |i| kernel_component(format!("r-{i:04}-{pad}"));
    let mut comps: Vec<_> = (0..4_200).map(mk).collect();
    let per = len_of(&comps[..2]) - len_of(&comps[..1]);
    let add_n = ((MAX_METADATA_BYTES - len_of(&comps)) / per).saturating_sub(1) as usize;
    comps.extend((comps.len()..comps.len() + add_n).map(mk));
    let rem = (MAX_METADATA_BYTES - 4).saturating_sub(len_of(&comps)) as usize;
    for (idx, comp) in comps.iter_mut().take(rem.div_ceil(20)).enumerate() {
        let role = format!("r-{idx:04}-{pad}{}", "b".repeat((rem - idx * 20).min(20)));
        comp.role = Some(ArtifactComponentRole::parse(role).unwrap());
    }
    let edge_meta = edge_for(comps);
    assert!(serde_json::to_vec_pretty(&edge_meta).unwrap().len() as u64 <= MAX_METADATA_BYTES);
    serialize_staged_record(&rec_for(Staged, edge_meta.clone())).unwrap();
    serialize_staged_record(&rec_for(CommitAuthorized, edge_meta.clone())).unwrap_err();
    assert_code(stage(clone_uuid, &edge_meta), Code::InvalidArgument);
    assert!(!cache.join(STAGING_ROOT_NAME).exists());

    // Crash at every staging step recovers idempotently without touching metadata.json,
    // sweeps only the target attempt's orphan temps, and refuses launch if dir fsync fails.
    let read_meta = |d: &Path| fs::read(d.join(TARGET_METADATA_NAME)).unwrap();
    let sibling_attempt = Uuid::parse_str("0193d1f4-6a2b-7c3d-8e4f-666666666666").unwrap();
    let orphan_temp = format!("{STAGE_TMP_PREFIX}{}.orphan.tmp", disk.attempt_id());
    let sibling_temp = format!("{STAGE_TMP_PREFIX}{sibling_attempt}.sibling.tmp");
    use FailStep::*;
    for step in [
        RootDirParentFsync,
        SandboxDirParentFsync,
        Write,
        Fsync,
        Rename,
        DirFsync,
    ] {
        let sub = cache.join(format!("crash-{step:?}"));
        let sub_sbx_dir = sub.join(SANDBOX);
        fs::create_dir_all(&sub_sbx_dir).unwrap();
        let (sub_sbx, sub_layout) = (open_dir(&sub_sbx_dir), StagingLayout::for_test_root(&sub));
        let sub_e0 = write_e0_published(&sub_sbx_dir, &e0);
        let sub_stage = || stage_in(sub_layout, &sub_sbx, &disk, clone_uuid, &e1);
        let sub_verify =
            || verify_for_launch_in(sub_layout, &sub_sbx, &disk, clone_uuid, &e1.execution);
        {
            let _guard = FailPointGuard::arm(step);
            assert_code(sub_stage(), Code::Unavailable);
            if step == DirFsync {
                assert_code(sub_verify(), Code::Unavailable);
            }
        }
        if step == DirFsync {
            assert_eq!(
                inspect_record_phase_in(sub_layout, &disk).unwrap(),
                Some((Staged, clone_uuid))
            );
            sub_verify().unwrap();
        } else {
            assert_eq!(inspect_record_phase_in(sub_layout, &disk).unwrap(), None);
            assert_precond(sub_verify());
        }
        assert_eq!(read_meta(&sub_sbx_dir), sub_e0);
        let sub_stage_dir = sub.join(STAGING_ROOT_NAME).join(SANDBOX);
        if step == RootDirParentFsync {
            assert!(sub.join(STAGING_ROOT_NAME).is_dir());
            assert!(!sub_stage_dir.exists());
        } else if step == SandboxDirParentFsync {
            assert!(sub_stage_dir.is_dir());
        }
        let seeded_temps = sub_stage_dir.is_dir();
        if seeded_temps {
            fs::write(sub_stage_dir.join(&orphan_temp), b"partial").unwrap();
            fs::write(sub_stage_dir.join(&sibling_temp), b"sibling").unwrap();
        }
        sub_stage().unwrap();
        assert_eq!(read_meta(&sub_sbx_dir), sub_e0);
        assert_eq!(
            inspect_record_phase_in(sub_layout, &disk).unwrap(),
            Some((Staged, clone_uuid))
        );
        sub_verify().unwrap();
        let mut entries = artifact_fs::entries(&open_dir(&sub_stage_dir)).unwrap();
        entries.sort();
        let mut expected = vec![staged_file_name(disk.attempt_id())];
        if seeded_temps {
            expected.push(OsString::from(&sibling_temp));
            expected.sort();
        }
        assert_eq!(entries, expected);
    }

    // Stage E1; identical retry succeeds, conflicting metadata or wrong UUID fails.
    stage(clone_uuid, &e1).unwrap();
    assert_eq!(read_meta(&sandbox_dir), e0_bytes);

    // A FIFO at an attempt record name must fail closed immediately via O_NONBLOCK.
    let fifo_disk = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-777777777777").unwrap();
    let sbx_stage = cache.join(STAGING_ROOT_NAME).join(SANDBOX);
    let fifo_path = sbx_stage.join(staged_file_name(fifo_disk.attempt_id()));
    nix::unistd::mkfifo(&fifo_path, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
    assert_precond(inspect_record_phase_in(layout, &fifo_disk));
    fs::remove_file(&fifo_path).unwrap();

    stage(clone_uuid, &e1).unwrap();
    assert_precond(stage(clone_uuid, &e2));
    assert_precond(stage(other_uuid, &e1));

    // Launch verification requires exact clone UUID, Staged phase, canonical sandbox dir,
    // replaceable metadata.json target, and matching execution.
    assert_precond(verify(other_uuid, &e1.execution));
    assert_precond(verify(clone_uuid, &e0.execution));
    verify(clone_uuid, &e1.execution).unwrap();

    let meta_path = sandbox_dir.join(TARGET_METADATA_NAME);
    fs::remove_file(&meta_path).unwrap();
    verify(clone_uuid, &e1.execution).unwrap();
    fs::create_dir(&meta_path).unwrap();
    assert_precond(verify(clone_uuid, &e1.execution));
    fs::remove_dir(&meta_path).unwrap();
    symlink(cache.join("elsewhere"), &meta_path).unwrap();
    assert_precond(verify(clone_uuid, &e1.execution));
    fs::remove_file(&meta_path).unwrap();
    write_e0_published(&sandbox_dir, &e0);

    let displaced_sandbox = cache.join("displaced-sandbox");
    fs::rename(&sandbox_dir, &displaced_sandbox).unwrap();
    fs::create_dir(&sandbox_dir).unwrap();
    assert_precond(verify(clone_uuid, &e1.execution));
    assert_precond(stage(clone_uuid, &e1));
    fs::remove_dir(&sandbox_dir).unwrap();
    fs::rename(&displaced_sandbox, &sandbox_dir).unwrap();

    // Non-Staged phases (CommitAuthorized, Published) refuse cold launch and re-staging.
    for phase in [CommitAuthorized, Published] {
        seed_record_phase(layout, &disk, clone_uuid, phase, &e1);
        assert_precond(verify(clone_uuid, &e1.execution));
        assert_precond(stage(clone_uuid, &e1));
    }

    // Missing parent reports None/Ok; symlinked or dangling parents fail closed.
    let missing = cache.join("missing-parent");
    let ml = StagingLayout::for_test_root(&missing);
    assert_eq!(inspect_record_phase_in(ml, &disk).unwrap(), None);
    ensure_staging_root_if_parent_exists(ml).unwrap();
    assert!(!missing.exists());

    let empty_target = cache.join("empty-target");
    fs::create_dir(&empty_target).unwrap();
    for (name, target) in [
        ("symlink-empty-parent", empty_target.as_path()),
        ("symlink-dangling-parent", missing.as_path()),
    ] {
        let link = cache.join(name);
        symlink(target, &link).unwrap();
        let ll = StagingLayout::for_test_root(&link);
        assert_precond(inspect_record_phase_in(ll, &disk));
        assert_precond(ensure_staging_root_if_parent_exists(ll));
    }

    let fresh_parent = cache.join("fresh-parent");
    fs::create_dir(&fresh_parent).unwrap();
    ensure_staging_root_if_parent_exists(StagingLayout::for_test_root(&fresh_parent)).unwrap();
    assert!(fresh_parent.join(STAGING_ROOT_NAME).is_dir());
}

#[cfg(target_os = "linux")]
mod linux_helpers {
    use super::*;
    use nix::mount::{MsFlags, mount};
    pub(super) struct UnmountOnDrop(Option<PathBuf>);
    impl UnmountOnDrop {
        pub(super) fn unmount(mut self) {
            if let Some(path) = self.0.take() {
                crate::service::cleanup_helpers::unmount_if_present(&path).unwrap();
            }
        }
    }
    impl Drop for UnmountOnDrop {
        fn drop(&mut self) {
            if let Some(path) = self.0.take()
                && let Err(err) = crate::service::cleanup_helpers::unmount_if_present(&path)
            {
                eprintln!("fallback unmount {} failed: {err}", path.display());
            }
        }
    }
    pub(super) struct ClearFlags(Option<File>);
    impl ClearFlags {
        pub(super) fn new(file: File) -> Self {
            Self(Some(file))
        }
        pub(super) fn clear(mut self) {
            if let Some(file) = self.0.take() {
                ioctl_setflags(&file, IFlags::empty()).unwrap();
            }
        }
    }
    impl Drop for ClearFlags {
        fn drop(&mut self) {
            if let Some(file) = self.0.take()
                && let Err(err) = ioctl_setflags(&file, IFlags::empty())
            {
                eprintln!("fallback ioctl_setflags cleanup failed: {err}");
            }
        }
    }
    pub(super) fn bind_mount(src: &Path, dst: &Path) -> UnmountOnDrop {
        mount(Some(src), dst, None::<&str>, MsFlags::MS_BIND, None::<&str>).unwrap();
        UnmountOnDrop(Some(dst.to_path_buf()))
    }
    pub(super) fn chmod(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }
    pub(super) fn mode_of(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
    }
}
#[cfg(target_os = "linux")]
use linux_helpers::{ClearFlags, bind_mount, chmod, mode_of};

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn root_only_staging_blocks_cache_group_peer_and_recovers_setgid_parent() {
    let Some(root) = crate::device_backing::tests::btrfs_fixture_dir() else {
        return;
    };
    let temp = tempfile::tempdir_in(root).unwrap();
    let base = temp.path().canonicalize().unwrap();
    let fc_dir = base.join("firecracker");
    let sandboxes_dir = fc_dir.join("sandboxes");
    let sandbox_dir = sandboxes_dir.join(SANDBOX);
    fs::create_dir_all(&sandbox_dir).unwrap();

    // Production NVMe cache layout: /space/cache and firecracker/ are sticky+setgid
    // 03775 root:space-cache-rw; sandboxes/ is non-sticky 02775 root:space-cache-rw.
    let (uid0, gid) = (
        Some(Uid::from_raw(0)),
        Some(Gid::from_raw(gids::SPACE_CACHE_RW)),
    );
    for (dir, mode) in [
        (&base, 0o3775),
        (&fc_dir, 0o3775),
        (&sandboxes_dir, 0o2775),
        (&sandbox_dir, 0o2775),
    ] {
        chown(dir, uid0, gid).unwrap();
        chmod(dir, mode);
    }

    let sandbox = open_dir(&sandbox_dir);
    btrfs::create(&sandbox, OsStr::new("instance")).unwrap();
    let instance = open_dir(&sandbox_dir.join("instance"));
    let clone_uuid = subvolume_uuid(&instance).unwrap();

    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let e1 = sample_meta(
        *disk.sandbox_id(),
        RuntimeKind::CloudHypervisor,
        vec![],
        "seed-e1",
    );

    // Non-sticky group-writable parent (sandboxes/) OR non-sticky cache ancestor
    // (base, even when firecracker/ is displaced) MUST be rejected.
    let prod_layout = StagingLayout {
        stage_parent: &fc_dir,
        cache_root: &sandboxes_dir,
        expected_owner: 0,
        require_protected_parent: true,
    };
    let assert_rejects = |l| {
        assert_precond(stage_in(l, &sandbox, &disk, clone_uuid, &e1));
        assert_precond(inspect_record_phase_in(l, &disk));
        assert_precond(ensure_staging_root_if_parent_exists(l));
    };
    assert_rejects(StagingLayout {
        stage_parent: &sandboxes_dir,
        ..prod_layout
    });

    chmod(&base, 0o2775);
    assert_rejects(prod_layout);
    let moved_fc = base.join("firecracker-displaced");
    fs::rename(&fc_dir, &moved_fc).unwrap();
    assert_precond(inspect_record_phase_in(prod_layout, &disk));
    assert_precond(ensure_staging_root_if_parent_exists(prod_layout));
    fs::rename(&moved_fc, &fc_dir).unwrap();
    chmod(&base, 0o3775);

    // Tampered 0755 or 02770 staging root is rejected WITHOUT mutating its mode.
    let stage_root = fc_dir.join(STAGING_ROOT_NAME);
    for tampered_mode in [0o755, 0o2770] {
        fs::create_dir(&stage_root).unwrap();
        chmod(&stage_root, tampered_mode);
        assert_precond(stage_in(prod_layout, &sandbox, &disk, clone_uuid, &e1));
        assert_eq!(mode_of(&stage_root), tampered_mode);
        fs::remove_dir(&stage_root).unwrap();
    }

    // Simulated crash between mkdirat (inheriting 02700 root:space-cache-rw from 03775
    // parent) and fchmod: read paths stay unbricked and next stage_in strips setgid + gid.
    fs::create_dir(&stage_root).unwrap();
    chown(&stage_root, uid0, gid).unwrap();
    chmod(&stage_root, 0o2700);
    assert_eq!(inspect_record_phase_in(prod_layout, &disk).unwrap(), None);

    stage_in(prod_layout, &sandbox, &disk, clone_uuid, &e1).unwrap();
    let staged = stage_root
        .join(SANDBOX)
        .join(staged_file_name(disk.attempt_id()));
    let (rm, fm) = (
        fs::metadata(&stage_root).unwrap(),
        fs::metadata(&staged).unwrap(),
    );
    assert_eq!(
        (rm.permissions().mode() & 0o7777, rm.uid(), rm.gid()),
        (0o700, 0, 0)
    );
    assert_eq!((fm.permissions().mode() & 0o7777, fm.uid()), (0o600, 0));

    // Non-root peer in space-cache-rw CAN reach firecracker/, but CANNOT
    // list, read, or rename .attempt-metadata or rename firecracker/.
    let peer = |program: &str, args: &[&OsStr]| {
        let mut c = Command::new(program);
        c.args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .uid(65534)
            .gid(gids::SPACE_CACHE_RW);
        c.status().unwrap().success()
    };
    assert!(
        peer("ls", &[fc_dir.as_os_str()]),
        "non-root space-cache-rw peer couldn't reach {} — ensure SPACE_NODEMGR_TEST_BTRFS_DIR and its ancestors are 0755",
        fc_dir.display()
    );
    let hidden_stage = fc_dir.join(".hidden");
    let hidden_fc = base.join(".hidden-fc");
    for (program, args) in [
        ("ls", [stage_root.as_os_str()].as_slice()),
        ("cat", [staged.as_os_str()].as_slice()),
        (
            "mv",
            [stage_root.as_os_str(), hidden_stage.as_os_str()].as_slice(),
        ),
        ("mv", [fc_dir.as_os_str(), hidden_fc.as_os_str()].as_slice()),
    ] {
        assert!(!peer(program, args));
    }

    drop(instance);
    assert!(artifact_fs::remove(&sandbox_dir.join("instance")).unwrap());
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn btrfs_staging_subvolume_binding_and_mount_guard_checks() {
    let Some(root) = crate::device_backing::tests::btrfs_fixture_dir() else {
        return;
    };
    let temp = tempfile::tempdir_in(root).unwrap();
    let cache = temp.path().canonicalize().unwrap();
    let layout = StagingLayout::for_test_root(&cache);
    let sandbox_dir = cache.join(SANDBOX);
    fs::create_dir(&sandbox_dir).unwrap();
    let sandbox = open_dir(&sandbox_dir);
    btrfs::create(&sandbox, OsStr::new("instance")).unwrap();
    fs::write(sandbox_dir.join("instance").join(ROOTFS), b"E0").unwrap();
    fs::create_dir(sandbox_dir.join("snapshots")).unwrap();

    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let fc_meta = |role: &str, tpl| {
        sample_meta(
            *disk.sandbox_id(),
            RuntimeKind::Firecracker,
            vec![kernel_component(role.into())],
            tpl,
        )
    };
    let (e0, e1) = (
        fc_meta("e0", "seed-e0"),
        fc_meta("fc-1.17.0-linux-6.1.155", "seed-e1"),
    );
    assert_ne!(e0.execution, e1.execution);
    let e0_bytes = write_e0_published(&sandbox_dir, &e0);

    let (snaps_path, inst_path) = (sandbox_dir.join("snapshots"), sandbox_dir.join("instance"));
    let (snapshots, instance) = (open_dir(&snaps_path), open_dir(&inst_path));
    let instance_uuid = subvolume_uuid(&instance).unwrap();
    let snap_name = disk.snapshot_name();
    btrfs::snapshot(&instance, &snapshots, snap_name.as_ref(), false).unwrap();
    let clone_path = snaps_path.join(&snap_name);
    fs::write(clone_path.join(ROOTFS), b"E1").unwrap();
    let clone = open_dir(&clone_path);
    let clone_uuid = subvolume_uuid(&clone).unwrap();
    assert_ne!(clone_uuid, instance_uuid);
    let verify = |dir: &File, uuid| verify_for_launch_in(layout, dir, &disk, uuid, &e1.execution);

    // 1. Separate bind mount of the same btrfs filesystem (same st_dev, different
    // mount ID) is rejected before repairing modes, creating dirs, or admitting launch.
    {
        let (foreign, stage_root) = (cache.join("foreign-stage"), cache.join(STAGING_ROOT_NAME));
        fs::create_dir(&foreign).unwrap();
        chmod(&foreign, 0o2700);
        fs::create_dir(&stage_root).unwrap();
        let unmount = bind_mount(&foreign, &stage_root);
        assert_precond(ensure_staging_root_if_parent_exists(layout));
        assert_precond(stage_in(layout, &sandbox, &disk, clone_uuid, &e1));
        assert_precond(inspect_record_phase_in(layout, &disk));
        assert_eq!(mode_of(&foreign), 0o2700);
        assert!(!foreign.join(SANDBOX).exists());
        unmount.unmount();
        fs::remove_dir(&stage_root).unwrap();
        fs::remove_dir(&foreign).unwrap();
    }
    {
        let bind_dir = cache.join("separate-bind-mount");
        fs::create_dir(&bind_dir).unwrap();
        let unmount = bind_mount(&sandbox_dir, &bind_dir);
        let bind_sandbox = open_dir(&bind_dir);
        assert_precond(stage_in(layout, &bind_sandbox, &disk, clone_uuid, &e1));
        assert!(!cache.join(STAGING_ROOT_NAME).exists());
        stage_in(layout, &sandbox, &disk, clone_uuid, &e1).unwrap();
        assert_precond(verify(&bind_sandbox, clone_uuid));
        unmount.unmount();
    }

    // 2. Canonical staging leaves metadata.json at E0; launch accepts exact clone UUID
    // and rejects a substituted sibling snapshot or the original instance UUID.
    let meta_path = sandbox_dir.join(TARGET_METADATA_NAME);
    assert_eq!(fs::read(&meta_path).unwrap(), e0_bytes);
    verify(&sandbox, clone_uuid).unwrap();
    assert_precond(verify(&sandbox, instance_uuid));

    let decoy_path = snaps_path.join("decoy-clone");
    btrfs::snapshot(&instance, &snapshots, OsStr::new("decoy-clone"), false).unwrap();
    let decoy_uuid = subvolume_uuid(&open_dir(&decoy_path)).unwrap();
    assert_precond(verify(&sandbox, decoy_uuid));

    // 3. File- and directory-level bind mounts (including a same-inode self-bind
    // over canonical sandbox_dir after pinning) plus immutable/append-only flags
    // on metadata.json or exchange dirs are rejected before launch.
    let launch = || verify_for_launch_with_clone(layout, &sandbox, &disk, &e1.execution);
    let assert_launch_reads_e1 = || {
        let (_profile, mut rootfs) = launch().unwrap();
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut rootfs, &mut buf).unwrap();
        assert_eq!(buf, b"E1");
    };
    assert_launch_reads_e1();

    let sbx_stage = cache.join(STAGING_ROOT_NAME).join(SANDBOX);
    let staged = sbx_stage.join(staged_file_name(disk.attempt_id()));
    let foreign_record = cache.join("foreign-record.json");
    fs::copy(&staged, &foreign_record).unwrap();
    chmod(&foreign_record, 0o600);
    {
        let unmount = bind_mount(&foreign_record, &staged);
        assert_precond(inspect_record_phase_in(layout, &disk));
        assert_precond(launch());
        unmount.unmount();
    }
    {
        let unmount = bind_mount(&sandbox_dir, &sandbox_dir);
        assert_precond(stage_in(layout, &sandbox, &disk, clone_uuid, &e1));
        assert_precond(launch());
        unmount.unmount();
    }
    for (src, dst) in [
        (snaps_path.as_path(), snaps_path.as_path()),
        (inst_path.as_path(), inst_path.as_path()),
        (clone_path.as_path(), clone_path.as_path()),
        (&inst_path.join(ROOTFS), &clone_path.join(ROOTFS)),
        (&foreign_record, &meta_path),
    ] {
        let unmount = bind_mount(src, dst);
        assert_precond(launch());
        unmount.unmount();
    }
    let clone_rootfs = clone_path.join(ROOTFS);
    for (target, flag, keep_inspect) in [
        (File::open(&meta_path).unwrap(), IFlags::IMMUTABLE, false),
        (File::open(&meta_path).unwrap(), IFlags::APPEND, false),
        (sandbox.try_clone().unwrap(), IFlags::IMMUTABLE, false),
        (snapshots.try_clone().unwrap(), IFlags::IMMUTABLE, false),
        (snapshots.try_clone().unwrap(), IFlags::APPEND, false),
        (instance.try_clone().unwrap(), IFlags::IMMUTABLE, false),
        (clone.try_clone().unwrap(), IFlags::IMMUTABLE, false),
        (File::open(&clone_rootfs).unwrap(), IFlags::IMMUTABLE, false),
        (File::open(&clone_rootfs).unwrap(), IFlags::APPEND, false),
        (open_dir(&sbx_stage), IFlags::IMMUTABLE, true),
        (open_dir(&sbx_stage), IFlags::APPEND, true),
        (File::open(&staged).unwrap(), IFlags::IMMUTABLE, true),
        (File::open(&staged).unwrap(), IFlags::APPEND, true),
    ] {
        ioctl_setflags(&target, flag).unwrap();
        let clear = ClearFlags::new(target);
        assert_precond(launch());
        if keep_inspect {
            assert_eq!(
                inspect_record_phase_in(layout, &disk).unwrap(),
                Some((AttemptStagePhase::Staged, clone_uuid))
            );
        }
        clear.clear();
    }

    // 4. Mid-validation races: same-nlink rootfs swap, zero-length swap/truncation,
    // replacement snapshots/ keeping the original clone, same-inode self-bind mounts,
    // mid-scan encrypted-disk markers, and read-only toggle are each rejected.
    let (empty_swap, kept_old) = (
        clone_path.join(".empty-rootfs"),
        clone_path.join(".kept-old-rootfs"),
    );
    let race = |f: &mut dyn FnMut()| {
        assert_precond(launch_source::open_pinned_clone_and_rootfs_with(
            &sandbox, &disk, f,
        ));
    };
    // Keep the old rootfs linked at another name (nlink == 1, len > 0) and replace
    // with another non-empty file to isolate rootfs inode identity.
    race(&mut || {
        fs::rename(&clone_rootfs, &kept_old).unwrap();
        fs::write(&clone_rootfs, b"E2").unwrap();
    });
    fs::rename(&kept_old, &clone_rootfs).unwrap();

    race(&mut || {
        fs::write(&empty_swap, b"").unwrap();
        fs::rename(&empty_swap, &clone_rootfs).unwrap();
    });
    assert_precond(launch());
    fs::write(&clone_rootfs, b"E1").unwrap();
    race(&mut || fs::write(&clone_rootfs, b"").unwrap());
    fs::write(&clone_rootfs, b"E1").unwrap();

    // Move the original target clone into a replacement snapshots/ so open_parts
    // succeeds with the same clone/instance/rootfs, isolating snapshots/ dir identity.
    let displaced_snaps = sandbox_dir.join("snapshots-displaced");
    race(&mut || {
        fs::rename(&snaps_path, &displaced_snaps).unwrap();
        fs::create_dir(&snaps_path).unwrap();
        fs::rename(
            displaced_snaps.join(&snap_name),
            snaps_path.join(&snap_name),
        )
        .unwrap();
    });
    fs::rename(
        snaps_path.join(&snap_name),
        displaced_snaps.join(&snap_name),
    )
    .unwrap();
    fs::remove_dir(&snaps_path).unwrap();
    fs::rename(&displaced_snaps, &snaps_path).unwrap();

    // Mid-scan same-inode self-bind mounts preserve (st_dev, st_ino) on reopen.
    for target in [
        snaps_path.as_path(),
        inst_path.as_path(),
        clone_path.as_path(),
        clone_rootfs.as_path(),
    ] {
        let mut hold = None;
        race(&mut || hold = Some(bind_mount(target, target)));
        hold.take().unwrap().unmount();
    }

    // Mid-scan encrypted-disk markers or read-only toggle on the pinned clone.
    for cow in launch_source::ENCRYPTED_DISK_FILES {
        let marker = clone_path.join(cow);
        race(&mut || fs::write(&marker, b"cow").unwrap());
        fs::remove_file(&marker).unwrap();
    }
    race(&mut || btrfs::set_readonly(&clone, true).unwrap());
    btrfs::set_readonly(&clone, false).unwrap();

    fs::remove_file(&foreign_record).unwrap();
    assert_launch_reads_e1();

    drop((clone, instance));
    for p in [&decoy_path, &clone_path, &inst_path] {
        assert!(artifact_fs::remove(p).unwrap());
    }
}
