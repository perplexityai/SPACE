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
    pplx_space_host_layout::identities::gids,
    std::ffi::OsStr,
    std::os::unix::fs::{MetadataExt, PermissionsExt},
    std::os::unix::process::CommandExt,
    std::path::PathBuf,
    std::process::Command,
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
    sandbox_id: SandboxId,
    kind: RuntimeKind,
    extra: Vec<ArtifactComponentMetadata>,
    template: &str,
) -> SandboxArtifactMetadata {
    let base = CompiledEnvironment::for_architecture(Arch::X86_64)
        .unwrap()
        .into_iter()
        .find(|e| e.release().release.kind == kind)
        .unwrap()
        .definition()
        .execution_requirements()
        .unwrap();
    let mut components = base.components().to_vec();
    components.extend(extra);
    let exec = ExecutionMetadata::new(
        base.runtime().clone(),
        base.guest(),
        base.state_format().cloned(),
        components,
    )
    .unwrap();
    SandboxArtifactMetadata::new(
        sandbox_id,
        exec,
        TemplateName::parse(template).unwrap(),
        None,
    )
}

fn write_e0_published(sandbox_dir: &Path, metadata: &SandboxArtifactMetadata) -> Vec<u8> {
    let bytes = serde_json::to_vec_pretty(metadata).unwrap();
    std::fs::write(sandbox_dir.join(TARGET_METADATA_NAME), &bytes).unwrap();
    bytes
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
    clone_uuid: Uuid,
    phase: AttemptStagePhase,
    metadata: &SandboxArtifactMetadata,
) {
    let parent = trusted_paths::open_directory(layout.stage_parent).unwrap();
    let stage =
        open_or_create_sandbox_stage(&parent, layout.expected_owner, disk.sandbox_id()).unwrap();
    let record = StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid: clone_uuid,
        phase,
        metadata: metadata.clone(),
    };
    write_staged_record(&stage, &record).unwrap();
}

#[test]
fn staging_crash_replay_launch_guards_and_startup_init_checks() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().canonicalize().unwrap();
    let layout = StagingLayout::for_test_root(&cache);
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let sandbox_dir = cache.join(SANDBOX);
    std::fs::create_dir(&sandbox_dir).unwrap();
    let sandbox = trusted_paths::open_directory(&sandbox_dir).unwrap();

    let sbx_id = *disk.sandbox_id();
    let meta = |kind, tpl| sample_meta(sbx_id, kind, vec![], tpl);
    let e0 = meta(RuntimeKind::Firecracker, "seed-e0");
    let e1 = meta(RuntimeKind::CloudHypervisor, "seed-e1");
    let e2 = meta(RuntimeKind::CloudHypervisor, "seed-e2");
    let e0_bytes = write_e0_published(&sandbox_dir, &e0);
    let clone_uuid = Uuid::now_v7();
    let other_uuid = Uuid::now_v7();
    let stage =
        |d: &AttemptDisk, u, m: &SandboxArtifactMetadata| stage_in(layout, &sandbox, d, u, m);
    let verify =
        |d: &AttemptDisk, u, e: &ExecutionMetadata| verify_for_launch_in(layout, &sandbox, d, u, e);

    // Missing staging root / missing parent reports absent cleanly.
    let nonexistent = StagingLayout::for_test_root(Path::new("/nonexistent-space-root-9094"));
    assert_eq!(inspect_record_phase_in(nonexistent, &disk).unwrap(), None);
    assert_precond(verify(&disk, clone_uuid, &e1.execution));

    // Metadata fitting Staged + public metadata.json yet exceeding 1 MiB once
    // promoted to CommitAuthorized is rejected before creating .attempt-metadata.
    let edge_for = |c: Vec<_>| sample_meta(sbx_id, RuntimeKind::Firecracker, c, "seed-edge");
    let rec_for = |phase, metadata| StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid: clone_uuid,
        phase,
        metadata,
    };
    let mut comps: Vec<_> = (0..7_000)
        .map(|i| kernel_component(format!("role-{i:05}")))
        .collect();
    let staged_len = |c: &[ArtifactComponentMetadata]| {
        serde_json::to_vec_pretty(&rec_for(AttemptStagePhase::Staged, edge_for(c.to_vec())))
            .unwrap()
            .len() as u64
    };
    while staged_len(&comps) + 180 < MAX_METADATA_BYTES {
        let base = comps.len();
        let step = ((MAX_METADATA_BYTES - 180 - staged_len(&comps)) / 140).max(1) as usize;
        comps.extend((base..base + step).map(|i| kernel_component(format!("role-{i:05}"))));
    }
    let mut rem = (MAX_METADATA_BYTES - 4).saturating_sub(staged_len(&comps)) as usize;
    for (idx, comp) in comps.iter_mut().enumerate() {
        let add = rem.min(20);
        if add == 0 {
            break;
        }
        comp.role = Some(
            ArtifactComponentRole::parse(format!("role-{idx:05}{}", "a".repeat(add))).unwrap(),
        );
        rem -= add;
    }
    let edge_meta = edge_for(comps);
    assert!(serde_json::to_vec_pretty(&edge_meta).unwrap().len() as u64 <= MAX_METADATA_BYTES);
    serialize_staged_record(&rec_for(AttemptStagePhase::Staged, edge_meta.clone())).unwrap();
    serialize_staged_record(&rec_for(
        AttemptStagePhase::CommitAuthorized,
        edge_meta.clone(),
    ))
    .unwrap_err();
    assert_code(stage(&disk, clone_uuid, &edge_meta), Code::InvalidArgument);
    assert!(!cache.join(STAGING_ROOT_NAME).exists());

    // Crash at every staging step recovers idempotently without touching metadata.json,
    // sweeps only the target attempt's orphan temps, and refuses launch if dir fsync fails.
    let read_meta = |d: &Path| std::fs::read(d.join(TARGET_METADATA_NAME)).unwrap();
    let sibling_attempt = Uuid::parse_str("0193d1f4-6a2b-7c3d-8e4f-666666666666").unwrap();
    let orphan_temp = format!("{STAGE_TMP_PREFIX}{}.orphan.tmp", disk.attempt_id());
    let sibling_temp = format!("{STAGE_TMP_PREFIX}{sibling_attempt}.sibling.tmp");
    for step in [
        FailStep::ParentDirFsync,
        FailStep::Write,
        FailStep::Fsync,
        FailStep::Rename,
        FailStep::DirFsync,
    ] {
        let sub = cache.join(format!("crash-{step:?}"));
        let sub_sbx_dir = sub.join(SANDBOX);
        std::fs::create_dir_all(&sub_sbx_dir).unwrap();
        let sub_sbx = trusted_paths::open_directory(&sub_sbx_dir).unwrap();
        let sub_layout = StagingLayout::for_test_root(&sub);
        let sub_e0 = write_e0_published(&sub_sbx_dir, &e0);
        let sub_verify =
            || verify_for_launch_in(sub_layout, &sub_sbx, &disk, clone_uuid, &e1.execution);
        {
            let _guard = FailPointGuard::arm(step);
            assert_code(
                stage_in(sub_layout, &sub_sbx, &disk, clone_uuid, &e1),
                Code::Unavailable,
            );
            if step == FailStep::DirFsync {
                assert_code(sub_verify(), Code::Unavailable);
            }
        }
        if step == FailStep::DirFsync {
            sub_verify().unwrap();
        }
        assert_eq!(read_meta(&sub_sbx_dir), sub_e0);
        let sub_stage_dir = sub.join(STAGING_ROOT_NAME).join(SANDBOX);
        let seeded_temps = sub_stage_dir.is_dir();
        if seeded_temps {
            std::fs::write(sub_stage_dir.join(&orphan_temp), b"partial").unwrap();
            std::fs::write(sub_stage_dir.join(&sibling_temp), b"sibling").unwrap();
        }
        stage_in(sub_layout, &sub_sbx, &disk, clone_uuid, &e1).unwrap();
        assert_eq!(read_meta(&sub_sbx_dir), sub_e0);
        assert_eq!(
            inspect_record_phase_in(sub_layout, &disk).unwrap(),
            Some((AttemptStagePhase::Staged, clone_uuid))
        );
        sub_verify().unwrap();
        let mut entries: Vec<_> = std::fs::read_dir(&sub_stage_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        let mut expected = vec![format!("{}.json", disk.attempt_id())];
        if seeded_temps {
            expected.push(sibling_temp.clone());
            expected.sort();
        }
        assert_eq!(entries, expected);
    }

    // Stage E1; identical retry succeeds, conflicting metadata or wrong UUID fails.
    stage(&disk, clone_uuid, &e1).unwrap();
    assert_eq!(read_meta(&sandbox_dir), e0_bytes);

    // A FIFO at an attempt record name must fail closed immediately via O_NONBLOCK.
    let fifo_disk = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-777777777777").unwrap();
    let fifo_path = cache
        .join(STAGING_ROOT_NAME)
        .join(SANDBOX)
        .join(staged_file_name(fifo_disk.attempt_id()));
    nix::unistd::mkfifo(&fifo_path, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
    assert_precond(inspect_record_phase_in(layout, &fifo_disk));
    std::fs::remove_file(&fifo_path).unwrap();

    stage(&disk, clone_uuid, &e1).unwrap();
    assert_precond(stage(&disk, clone_uuid, &e2));
    assert_precond(stage(&disk, other_uuid, &e1));

    // Launch verification requires exact clone UUID, Staged phase, canonical sandbox dir,
    // replaceable metadata.json target, and matching execution.
    assert_precond(verify(&disk, other_uuid, &e1.execution));
    assert_precond(verify(&disk, clone_uuid, &e0.execution));
    verify(&disk, clone_uuid, &e1.execution).unwrap();

    let meta_path = sandbox_dir.join(TARGET_METADATA_NAME);
    std::fs::remove_file(&meta_path).unwrap();
    verify(&disk, clone_uuid, &e1.execution).unwrap();
    std::fs::create_dir(&meta_path).unwrap();
    assert_precond(verify(&disk, clone_uuid, &e1.execution));
    std::fs::remove_dir(&meta_path).unwrap();
    std::os::unix::fs::symlink(cache.join("elsewhere"), &meta_path).unwrap();
    assert_precond(verify(&disk, clone_uuid, &e1.execution));
    std::fs::remove_file(&meta_path).unwrap();
    write_e0_published(&sandbox_dir, &e0);

    let displaced_sandbox = cache.join("displaced-sandbox");
    std::fs::rename(&sandbox_dir, &displaced_sandbox).unwrap();
    std::fs::create_dir(&sandbox_dir).unwrap();
    assert_precond(verify(&disk, clone_uuid, &e1.execution));
    assert_precond(stage(&disk, clone_uuid, &e1));
    std::fs::remove_dir(&sandbox_dir).unwrap();
    std::fs::rename(&displaced_sandbox, &sandbox_dir).unwrap();

    // Non-Staged phases (CommitAuthorized, Published) refuse cold launch and re-staging.
    for phase in [
        AttemptStagePhase::CommitAuthorized,
        AttemptStagePhase::Published,
    ] {
        seed_record_phase(layout, &disk, clone_uuid, phase, &e1);
        assert_precond(verify(&disk, clone_uuid, &e1.execution));
        assert_precond(stage(&disk, clone_uuid, &e1));
    }

    // Missing parent reports None/Ok; symlinked or dangling parents fail closed.
    let missing = cache.join("missing-parent");
    let missing_layout = StagingLayout::for_test_root(&missing);
    assert_eq!(
        inspect_record_phase_in(missing_layout, &disk).unwrap(),
        None
    );
    ensure_staging_root_if_parent_exists(missing_layout).unwrap();
    assert!(!missing.exists());

    let empty_target = cache.join("empty-target");
    std::fs::create_dir(&empty_target).unwrap();
    for (link_name, target) in [
        ("symlink-empty-parent", empty_target.as_path()),
        ("symlink-dangling-parent", missing.as_path()),
    ] {
        let link = cache.join(link_name);
        std::os::unix::fs::symlink(target, &link).unwrap();
        let link_layout = StagingLayout::for_test_root(&link);
        assert_precond(inspect_record_phase_in(link_layout, &disk));
        assert_precond(ensure_staging_root_if_parent_exists(link_layout));
    }

    let fresh_parent = cache.join("fresh-parent");
    std::fs::create_dir(&fresh_parent).unwrap();
    ensure_staging_root_if_parent_exists(StagingLayout::for_test_root(&fresh_parent)).unwrap();
    assert!(fresh_parent.join(STAGING_ROOT_NAME).is_dir());
}

#[cfg(target_os = "linux")]
struct UnmountOnDrop(PathBuf);
#[cfg(target_os = "linux")]
impl Drop for UnmountOnDrop {
    fn drop(&mut self) {
        let _ = crate::service::cleanup_helpers::unmount_if_present(&self.0);
    }
}
#[cfg(target_os = "linux")]
struct ClearFlags(File);
#[cfg(target_os = "linux")]
impl Drop for ClearFlags {
    fn drop(&mut self) {
        let _ = rustix::fs::ioctl_setflags(&self.0, rustix::fs::IFlags::empty());
    }
}
#[cfg(target_os = "linux")]
fn bind_mount(src: &Path, dst: &Path) -> UnmountOnDrop {
    nix::mount::mount(
        Some(src),
        dst,
        None::<&str>,
        nix::mount::MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    UnmountOnDrop(dst.to_path_buf())
}
#[cfg(target_os = "linux")]
fn chmod(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}
#[cfg(target_os = "linux")]
fn mode_of(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn root_only_staging_blocks_cache_group_peer_and_recovers_setgid_parent() {
    let Some(root) = crate::device_backing::tests::btrfs_fixture_dir() else {
        return;
    };
    let temp = tempfile::tempdir_in(root).unwrap();
    let base = temp.path().canonicalize().unwrap();
    let firecracker_dir = base.join("firecracker");
    let sandboxes_dir = firecracker_dir.join("sandboxes");
    let sandbox_dir = sandboxes_dir.join(SANDBOX);
    std::fs::create_dir_all(&sandbox_dir).unwrap();

    // Production NVMe cache layout: /space/cache and firecracker/ are sticky+setgid
    // 03775 root:space-cache-rw; sandboxes/ is non-sticky 02775 root:space-cache-rw.
    let gid = Some(nix::unistd::Gid::from_raw(gids::SPACE_CACHE_RW));
    for (dir, mode) in [
        (&base, 0o3775),
        (&firecracker_dir, 0o3775),
        (&sandboxes_dir, 0o2775),
        (&sandbox_dir, 0o2775),
    ] {
        nix::unistd::chown(dir, Some(nix::unistd::Uid::from_raw(0)), gid).unwrap();
        chmod(dir, mode);
    }

    let sandbox = trusted_paths::open_directory(&sandbox_dir).unwrap();
    btrfs::create(&sandbox, OsStr::new("instance")).unwrap();
    let instance = trusted_paths::open_directory(&sandbox_dir.join("instance")).unwrap();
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
        stage_parent: &firecracker_dir,
        cache_root: &sandboxes_dir,
        expected_owner: 0,
        require_protected_parent: true,
    };
    let assert_rejects = |l: StagingLayout<'_>| {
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
    std::fs::rename(&firecracker_dir, &moved_fc).unwrap();
    assert_precond(inspect_record_phase_in(prod_layout, &disk));
    assert_precond(ensure_staging_root_if_parent_exists(prod_layout));
    std::fs::rename(&moved_fc, &firecracker_dir).unwrap();
    chmod(&base, 0o3775);

    // Tampered 0755 or 02770 staging root is rejected WITHOUT mutating its mode.
    let stage_root_path = firecracker_dir.join(STAGING_ROOT_NAME);
    for tampered_mode in [0o755, 0o2770] {
        std::fs::create_dir(&stage_root_path).unwrap();
        chmod(&stage_root_path, tampered_mode);
        assert_precond(stage_in(prod_layout, &sandbox, &disk, clone_uuid, &e1));
        assert_eq!(mode_of(&stage_root_path), tampered_mode);
        std::fs::remove_dir(&stage_root_path).unwrap();
    }

    // Simulated crash between mkdirat (inheriting 02700 root:space-cache-rw from 03775
    // parent) and fchmod: read paths stay unbricked and next stage_in strips setgid + gid.
    std::fs::create_dir(&stage_root_path).unwrap();
    nix::unistd::chown(&stage_root_path, Some(nix::unistd::Uid::from_raw(0)), gid).unwrap();
    chmod(&stage_root_path, 0o2700);
    assert_eq!(inspect_record_phase_in(prod_layout, &disk).unwrap(), None);

    stage_in(prod_layout, &sandbox, &disk, clone_uuid, &e1).unwrap();
    let staged_file = stage_root_path
        .join(SANDBOX)
        .join(staged_file_name(disk.attempt_id()));
    let rm = std::fs::metadata(&stage_root_path).unwrap();
    assert_eq!(
        (rm.permissions().mode() & 0o7777, rm.uid(), rm.gid()),
        (0o700, 0, 0)
    );
    let fm = std::fs::metadata(&staged_file).unwrap();
    assert_eq!((fm.permissions().mode() & 0o7777, fm.uid()), (0o600, 0));

    // Non-root peer in space-cache-rw CAN reach firecracker_dir, but CANNOT
    // list, read, or rename .attempt-metadata or rename firecracker/.
    let peer = |cmd: &str| {
        Command::new("/bin/sh")
            .args(["-c", cmd])
            .uid(65534)
            .gid(gids::SPACE_CACHE_RW)
            .status()
            .unwrap()
            .success()
    };
    assert!(
        peer(&format!("ls '{}' >/dev/null", firecracker_dir.display())),
        "non-root space-cache-rw peer couldn't reach {} — ensure SPACE_NODEMGR_TEST_BTRFS_DIR and its ancestors are 0755",
        firecracker_dir.display()
    );
    let mv = |a: &Path, b: &Path| format!("mv '{}' '{}'", a.display(), b.display());
    for cmd in [
        format!("ls '{}'", stage_root_path.display()),
        format!("cat '{}'", staged_file.display()),
        mv(&stage_root_path, &firecracker_dir.join(".hidden")),
        mv(&firecracker_dir, &base.join(".hidden-fc")),
    ] {
        assert!(!peer(&cmd));
    }

    drop(instance);
    assert!(crate::service::artifact_fs::remove(&sandbox_dir.join("instance")).unwrap());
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
    std::fs::create_dir(&sandbox_dir).unwrap();
    let sandbox = trusted_paths::open_directory(&sandbox_dir).unwrap();
    btrfs::create(&sandbox, OsStr::new("instance")).unwrap();
    std::fs::write(sandbox_dir.join("instance").join(ROOTFS), b"E0").unwrap();
    std::fs::create_dir(sandbox_dir.join("snapshots")).unwrap();

    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let fc_meta = |role: &str, tpl| {
        sample_meta(
            *disk.sandbox_id(),
            RuntimeKind::Firecracker,
            vec![kernel_component(role.into())],
            tpl,
        )
    };
    let e0 = fc_meta("e0", "seed-e0");
    let e1 = fc_meta("fc-1.17.0-linux-6.1.155", "seed-e1");
    assert_ne!(e0.execution, e1.execution);
    let e0_bytes = write_e0_published(&sandbox_dir, &e0);

    let snapshots_path = sandbox_dir.join("snapshots");
    let instance_path = sandbox_dir.join("instance");
    let snapshots = trusted_paths::open_directory(&snapshots_path).unwrap();
    let instance = trusted_paths::open_directory(&instance_path).unwrap();
    let instance_uuid = subvolume_uuid(&instance).unwrap();
    let snap_name = disk.snapshot_name();
    btrfs::snapshot(&instance, &snapshots, snap_name.as_ref(), false).unwrap();
    let clone_path = snapshots_path.join(&snap_name);
    std::fs::write(clone_path.join(ROOTFS), b"E1").unwrap();
    let clone = trusted_paths::open_directory(&clone_path).unwrap();
    let clone_uuid = subvolume_uuid(&clone).unwrap();
    assert_ne!(clone_uuid, instance_uuid);
    let verify = |dir: &File, uuid| verify_for_launch_in(layout, dir, &disk, uuid, &e1.execution);

    // 1. Separate bind mount of the same btrfs filesystem (same st_dev, different
    // mount ID) is rejected before repairing modes, creating dirs, or admitting launch.
    {
        let (foreign_stage, stage_root) =
            (cache.join("foreign-stage"), cache.join(STAGING_ROOT_NAME));
        std::fs::create_dir(&foreign_stage).unwrap();
        chmod(&foreign_stage, 0o2700);
        std::fs::create_dir(&stage_root).unwrap();
        let _unmount = bind_mount(&foreign_stage, &stage_root);
        assert_precond(ensure_staging_root_if_parent_exists(layout));
        assert_precond(stage_in(layout, &sandbox, &disk, clone_uuid, &e1));
        assert_precond(inspect_record_phase_in(layout, &disk));
        assert_eq!(mode_of(&foreign_stage), 0o2700);
        assert!(!foreign_stage.join(SANDBOX).exists());
        drop(_unmount);
        for d in [&stage_root, &foreign_stage] {
            std::fs::remove_dir(d).unwrap();
        }
    }
    {
        let bind_dir = cache.join("separate-bind-mount");
        std::fs::create_dir(&bind_dir).unwrap();
        let _unmount = bind_mount(&sandbox_dir, &bind_dir);
        let bind_sandbox = trusted_paths::open_directory(&bind_dir).unwrap();
        assert_precond(stage_in(layout, &bind_sandbox, &disk, clone_uuid, &e1));
        assert!(!cache.join(STAGING_ROOT_NAME).exists());
        stage_in(layout, &sandbox, &disk, clone_uuid, &e1).unwrap();
        assert_precond(verify(&bind_sandbox, clone_uuid));
    }

    // 2. Canonical staging leaves metadata.json at E0; launch accepts exact clone UUID
    // and rejects a substituted sibling snapshot or the original instance UUID.
    assert_eq!(
        std::fs::read(sandbox_dir.join(TARGET_METADATA_NAME)).unwrap(),
        e0_bytes
    );
    verify(&sandbox, clone_uuid).unwrap();
    assert_precond(verify(&sandbox, instance_uuid));

    let decoy_name = "decoy-clone";
    btrfs::snapshot(&instance, &snapshots, decoy_name.as_ref(), false).unwrap();
    let decoy_path = snapshots_path.join(decoy_name);
    let decoy_uuid = subvolume_uuid(&trusted_paths::open_directory(&decoy_path).unwrap()).unwrap();
    assert_precond(verify(&sandbox, decoy_uuid));

    // 3. File- and directory-level bind mounts (including a same-inode self-bind
    // over canonical sandbox_dir after pinning) plus immutable/append-only flags
    // on metadata.json or sandbox_dir are rejected before launch.
    let launch = || verify_for_launch_with_clone(layout, &sandbox, &disk, &e1.execution);
    let assert_launch_reads_e1 = || {
        let (_profile, mut rootfs) = launch().unwrap();
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut rootfs, &mut buf).unwrap();
        assert_eq!(buf, b"E1");
    };
    assert_launch_reads_e1();

    let stage_sbx = cache.join(STAGING_ROOT_NAME).join(SANDBOX);
    let staged_file = stage_sbx.join(staged_file_name(disk.attempt_id()));
    let foreign_record = cache.join("foreign-record.json");
    std::fs::copy(&staged_file, &foreign_record).unwrap();
    chmod(&foreign_record, 0o600);
    {
        let _unmount = bind_mount(&foreign_record, &staged_file);
        assert_precond(inspect_record_phase_in(layout, &disk));
        assert_precond(launch());
    }
    {
        let _unmount = bind_mount(&sandbox_dir, &sandbox_dir);
        assert_precond(stage_in(layout, &sandbox, &disk, clone_uuid, &e1));
        assert_precond(launch());
    }
    let meta_path = sandbox_dir.join(TARGET_METADATA_NAME);
    for (src, dst) in [
        (snapshots_path.as_path(), snapshots_path.as_path()),
        (instance_path.as_path(), instance_path.as_path()),
        (clone_path.as_path(), clone_path.as_path()),
        (&instance_path.join(ROOTFS), &clone_path.join(ROOTFS)),
        (&foreign_record, &meta_path),
    ] {
        let _unmount = bind_mount(src, dst);
        assert_precond(launch());
    }
    use rustix::fs::IFlags;
    for (target, flag) in [
        (File::open(&meta_path).unwrap(), IFlags::IMMUTABLE),
        (File::open(&meta_path).unwrap(), IFlags::APPEND),
        (sandbox.try_clone().unwrap(), IFlags::IMMUTABLE),
    ] {
        rustix::fs::ioctl_setflags(&target, flag).unwrap();
        let _clear = ClearFlags(target);
        assert_precond(launch());
    }
    std::fs::remove_file(&foreign_record).unwrap();
    assert_launch_reads_e1();

    drop((clone, instance));
    for p in [&decoy_path, &clone_path, &instance_path] {
        assert!(crate::service::artifact_fs::remove(p).unwrap());
    }
}
