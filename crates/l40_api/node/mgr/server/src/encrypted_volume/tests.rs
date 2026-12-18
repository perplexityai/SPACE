use super::*;
use uuid::Uuid;

fn sid() -> SandboxId {
    SandboxId::from_uuid(Uuid::parse_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap())
}

#[test]
fn mapper_name_is_derived_and_distinct_from_rootfs() {
    let s = sid();
    assert_eq!(
        mapper_name(&s, "snapshot"),
        "sbxvol-019d84bd-280d-7331-99c6-b63377f3a3a2-snapshot"
    );
    // Distinct from the rootfs mapper (sbxroot-<id>) and within the dm
    // 127-char name limit even with a volume name appended.
    assert!(mapper_name(&s, "snapshot").starts_with("sbxvol-"));
    assert!(mapper_name(&s, "snapshot").len() < 128);
}

#[tokio::test]
async fn fresh_and_restore_source_are_mutually_exclusive() {
    // A fresh capture recreates its backing; pairing it with a restore
    // source would silently discard the downloaded snapshot. Rejected
    // before any device work.
    let err = prepare(PrepareParams {
        sandbox_id: sid(),
        volume_name: "snapshot".to_string(),
        backing_path: PathBuf::from("/nonexistent/instance/snapshot.luks"),
        restore_source: Some(PathBuf::from("/nonexistent/snapshot/snapshot.luks")),
        mount_dir: PathBuf::from("/nonexistent/snapshot-vol"),
        size_bytes: 1,
        dek: b"dek",
        fresh: true,
    })
    .await
    .expect_err("fresh + restore_source must be rejected");
    assert!(matches!(err, DmCryptError::InvalidParams(_)), "{err:?}");
}

#[test]
fn backing_size_floors_at_btrfs_minimum() {
    // A tiny request is floored to the btrfs minimum.
    assert_eq!(volume_backing_size_bytes(1), MIN_VOLUME_BYTES);
    // A large request gets headroom on top.
    let big = 4 * 1024 * 1024 * 1024;
    assert_eq!(volume_backing_size_bytes(big), big + VOLUME_HEADROOM_BYTES);
    // A size that is only 512-byte aligned rounds up to a whole 4 KiB block.
    let unaligned = 256 * 1024 * 1024 + 512;
    assert_eq!(
        volume_backing_size_bytes(unaligned),
        unaligned + VOLUME_HEADROOM_BYTES - 512 + 4096
    );
}

#[test]
fn only_whole_4k_backings_use_direct_io() {
    assert!(backing_supports_direct_io(volume_backing_size_bytes(1)));
    assert!(backing_supports_direct_io(volume_backing_size_bytes(
        256 * 1024 * 1024 + 512
    )));
    // An older backing with a partial trailing block stays buffered.
    assert!(!backing_supports_direct_io(335_544_832));
}

/// Fix 1: the unwind enumerates the device's mountpoints from mountinfo —
/// canonical dir AND jail bind, nothing hardcoded — latest-mounted first, and
/// matches by device identity. btrfs reports an anonymous `0:N` filesystem
/// device in mountinfo, so `/dev/dm-N` must be matched to dmsetup's minor.
#[test]
fn unwind_enumerates_device_mounts_latest_first_by_identity() {
    let mapper = "sbxvol-01a0a702-518c-7211-a938-72bfa87751b0-snapshot";
    let dev = format!("/dev/mapper/{mapper}");
    let mountinfo = "\
        801 25 0:851 / /space/cache/sandboxes/01a0a702/snapshot-vol rw - btrfs /dev/dm-5 rw,compress-force=zstd\n\
        802 25 259:1 / /space/cache rw - btrfs /dev/nvme0n1p1 rw\n\
        803 25 0:851 / /space/cache/firecracker/jails/firecracker/01a0a702/root/encsnap rw - btrfs /dev/dm-5 rw,compress-force=zstd\n";
    let expected = vec![
        "/space/cache/firecracker/jails/firecracker/01a0a702/root/encsnap".to_string(),
        "/space/cache/sandboxes/01a0a702/snapshot-vol".to_string(),
    ];
    // btrfs may report an anonymous superblock device rather than the block
    // mapper's major:minor, including on hosts without /dev/dm-N nodes.
    for info in [mountinfo.to_owned(), mountinfo.replace("0:851", "253:5")] {
        assert_eq!(
            mountpoints_for_mapper_identity(&info, mapper, MapperIdentity::Present((253, 5)))
                .unwrap(),
            expected
        );
    }
    // dm-N spelling defeats the path fallback alone...
    assert!(mountpoints_of_device(mountinfo, &dev, None).is_empty());
    // ...which still works when the source was recorded as the mapper path.
    let by_path = mountinfo.replace("/dev/dm-5", &dev);
    assert_eq!(
        mountpoints_for_mapper_identity(&by_path, mapper, MapperIdentity::Absent).unwrap(),
        expected
    );
    // An unresolved identity is unknown, not proof that there are no mapper
    // mounts: teardown must stop before close/force-free.
    assert!(matches!(
        mountpoints_for_mapper_identity(
            mountinfo,
            mapper,
            MapperIdentity::Error(DmCryptError::Command {
                cmd: "dmsetup info".into(),
                stderr: "timed out".into(),
            })
        ),
        Err(DmCryptError::Command { .. })
    ));
}

/// Fix 2: a mapping is debris when its loop's backing file is deleted or is
/// no longer the current backing inode; a healthy mapping is left alone.
#[test]
fn mapper_probe_classifies_absent_vs_error() {
    // "does not exist" is a POSITIVE absence (name freed / renamed away);
    // anything else is an unresolved probe that must never destroy.
    assert!(matches!(
        classify_mapper_probe(Ok((253, 5))),
        MapperIdentity::Present((253, 5))
    ));
    assert!(matches!(
        classify_mapper_probe(Err(DmCryptError::Command {
            cmd: "dmsetup info".into(),
            stderr: "Device sbxvol-x-snapshot does not exist.".into(),
        })),
        MapperIdentity::Absent
    ));
    assert!(matches!(
        classify_mapper_probe(Err(DmCryptError::Command {
            cmd: "dmsetup info".into(),
            stderr: "dmsetup: connection timed out".into(),
        })),
        MapperIdentity::Error(_)
    ));
}

/// The idempotent-arm decision. Accept requires POSITIVE proof (present mapper
/// AND the mount sits on it); a foreign or gone-name mount rebuilds; a vanished
/// mount device (TOCTOU) or a probe error is Retry — never accept an
/// unverified mount (Firecracker would write plaintext into an unmounted dir),
/// never destroy on an unproven probe.
#[test]
fn idempotent_arm_accepts_only_a_positively_verified_mount() {
    // Present + matching + mounted → accept.
    assert_eq!(
        idempotent_arm(&MapperIdentity::Present((253, 5)), Some((253, 5))),
        IdempotentArm::Accept
    );
    // Present + positively foreign → rebuild.
    assert_eq!(
        idempotent_arm(&MapperIdentity::Present((253, 5)), Some((253, 9))),
        IdempotentArm::Rebuild
    );
    // An anonymous filesystem ID is not a different block device. Without
    // backing-device evidence, retry instead of destroying the mounted volume.
    assert_eq!(
        idempotent_arm(&MapperIdentity::Present((253, 5)), Some((0, 42))),
        IdempotentArm::Retry
    );
    // Present but the mount's device vanished/unresolved (TOCTOU): retry, do
    // NOT accept an unverified mount.
    assert_eq!(
        idempotent_arm(&MapperIdentity::Present((253, 5)), None),
        IdempotentArm::Retry
    );
    // Absent mapper name (force-freed away) plus a positively present mount:
    // the surviving mount is stale and must be detached before rebuilding.
    let present_mount = Some((253, 5));
    assert_eq!(
        idempotent_arm(&MapperIdentity::Absent, present_mount),
        IdempotentArm::Rebuild
    );
    assert_eq!(
        idempotent_arm(&MapperIdentity::Absent, None),
        IdempotentArm::Rebuild
    );
    // Probe error: unknown → retry, never destroy.
    assert_eq!(
        idempotent_arm(
            &MapperIdentity::Error(DmCryptError::Command {
                cmd: "dmsetup info".into(),
                stderr: "timed out".into(),
            }),
            Some((253, 9))
        ),
        IdempotentArm::Retry
    );
}

/// A busy close is retried on the backoff schedule and succeeds once the
/// holder lets go; a persistent holder exhausts the schedule; any other
/// failure is returned without retrying. Holders are recorded at the first
/// and the last busy refusal only, and every close that was refused at least
/// once counts its outcome.
#[tokio::test(start_paused = true)]
async fn close_retries_only_busy_refusals_and_records_first_and_last() {
    #[derive(Clone, Copy)]
    enum Refusal {
        Busy,
        Other,
    }
    fn refusal(refusal: Refusal) -> DmCryptError {
        let (cmd, stderr) = (
            "cryptsetup close x".to_string(),
            "Device x is still in use.".into(),
        );
        match refusal {
            Refusal::Busy => DmCryptError::Busy { cmd, stderr },
            // A busy-sounding message without the busy exit status is not
            // retried: the classification is structural.
            Refusal::Other => DmCryptError::Command { cmd, stderr },
        }
    }
    let delays = CLOSE_BUSY_RETRY_DELAYS;
    let all_attempts = delays.len() + 1;

    struct Case {
        refusals: Vec<Option<Refusal>>,
        attempts: Option<usize>,
        recorded: Vec<(usize, bool)>,
        outcome: Option<&'static str>,
        elapsed: std::time::Duration,
    }
    use crate::metrics::byok;
    let cases = [
        Case {
            refusals: vec![None],
            attempts: Some(1),
            recorded: vec![],
            outcome: None,
            elapsed: std::time::Duration::ZERO,
        },
        Case {
            refusals: vec![Some(Refusal::Busy), Some(Refusal::Busy), None],
            attempts: Some(3),
            recorded: vec![(1, false)],
            outcome: Some(byok::CLOSE_BUSY_RECOVERED),
            elapsed: delays[0] + delays[1],
        },
        Case {
            refusals: vec![Some(Refusal::Busy); all_attempts + 3],
            attempts: None,
            recorded: vec![(1, false), (all_attempts, true)],
            outcome: Some(byok::CLOSE_BUSY_EXHAUSTED),
            elapsed: delays.iter().sum(),
        },
        Case {
            refusals: vec![Some(Refusal::Busy), Some(Refusal::Other)],
            attempts: None,
            recorded: vec![(1, false)],
            outcome: Some(byok::CLOSE_BUSY_FAILED),
            elapsed: delays[0],
        },
        Case {
            refusals: vec![Some(Refusal::Other)],
            attempts: None,
            recorded: vec![],
            outcome: None,
            elapsed: std::time::Duration::ZERO,
        },
    ];

    for case in cases {
        let calls = std::cell::Cell::new(0usize);
        let recorded = std::cell::RefCell::new(Vec::new());
        let started = tokio::time::Instant::now();
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let result = close_with_busy_retry(
            || {
                let outcome = case.refusals[calls.get()].map(refusal);
                calls.set(calls.get() + 1);
                async move { outcome.map_or(Ok(()), Err) }
            },
            &delays,
            |attempt, final_attempt, _error| {
                recorded.borrow_mut().push((attempt, final_attempt));
                async {}
            },
        )
        .await;
        let counters = capture.finish();
        assert_eq!(result.ok(), case.attempts);
        assert_eq!(recorded.into_inner(), case.recorded);
        assert_eq!(started.elapsed(), case.elapsed);
        let outcomes: Vec<_> = counters
            .iter()
            .filter(|counter| counter.name == "byok.volume_close.busy")
            .map(|counter| counter.tags.clone())
            .collect();
        let expected: Vec<Vec<String>> = case
            .outcome
            .map(|outcome| vec![format!("outcome:{outcome}")])
            .into_iter()
            .collect();
        assert_eq!(outcomes, expected);
    }
}

/// The logged reason is the last stderr line, not libdevmapper's repeated
/// retry lines.
#[test]
fn busy_reason_is_the_last_stderr_line() {
    let error = DmCryptError::Busy {
        cmd: "cryptsetup close x".into(),
        stderr: "device-mapper: remove ioctl on x  failed: Device or resource busy\n\
                 device-mapper: remove ioctl on x  failed: Device or resource busy\n\
                 Device x is still in use.\n"
            .into(),
    };
    assert_eq!(
        last_stderr_line(&error),
        "`cryptsetup close x`: Device x is still in use."
    );
}

/// Kills and reaps a holder process when the test no longer needs it,
/// including on a failed assertion.
#[cfg(target_os = "linux")]
struct Holder(std::process::Child);

#[cfg(target_os = "linux")]
impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Spawn `sh -c 'wait for $1; exec 7<$1; echo ready; read _'` in a new mount
/// namespace with `propagation`; `write` opens fd 7 read-write (`7<>`).
/// Stdin is held open by [`Holder`], so the holder exits immediately if its
/// parent drops [`Holder`] or dies abruptly.
/// Returns the holder, its pid, and its stdout for [`wait_ready`].
#[cfg(target_os = "linux")]
fn spawn_holder(
    propagation: &str,
    file: &Path,
    write: bool,
) -> (Holder, u32, std::process::ChildStdout) {
    let script = format!(
        "i=0; while [ ! -e \"$1\" ]; do i=$((i + 1)); [ \"$i\" -le 500 ] || exit 1; sleep 0.02; done; exec 7{}\"$1\"; echo ready; IFS= read -r _ || true",
        if write { "<>" } else { "<" }
    );
    let mut child = std::process::Command::new("unshare")
        .args(["--mount", "--propagation", propagation, "--"])
        .args(["sh", "-c", &script, "sh"])
        .arg(file)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let pid = child.id();
    (Holder(child), pid, stdout)
}

/// Block until a [`spawn_holder`] process has its descriptor open.
#[cfg(target_os = "linux")]
fn wait_ready(stdout: std::process::ChildStdout) {
    use std::io::BufRead;

    let mut ready = String::new();
    std::io::BufReader::new(stdout)
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready.trim(), "ready");
}

#[cfg(target_os = "linux")]
struct Unbind(PathBuf);

#[cfg(target_os = "linux")]
impl Drop for Unbind {
    fn drop(&mut self) {
        let _ = nix::mount::umount2(&self.0, nix::mount::MntFlags::MNT_DETACH);
    }
}

#[cfg(target_os = "linux")]
struct BusyCloseFixture {
    // Dropped before `_temp` so the shared bind mount detaches before the
    // backing directory is removed.
    _unbind: Option<Unbind>,
    _temp: tempfile::TempDir,
    sandbox_id: SandboxId,
    mapper: String,
    backing_path: PathBuf,
    mount_dir: PathBuf,
    memory: PathBuf,
    dek: zeroize::Zeroizing<Vec<u8>>,
}

#[cfg(target_os = "linux")]
impl Drop for BusyCloseFixture {
    fn drop(&mut self) {
        // Detach the volume mount in-process before `_unbind` and `_temp`
        // drop. Kernel-global dm-crypt mapper recovery runs in the parent
        // isolation harness after draining this child's process group so no
        // child-side cleanup subprocess can escape the group or race parent
        // teardown.
        let _ = nix::mount::umount2(&self.mount_dir, nix::mount::MntFlags::MNT_DETACH);
    }
}

#[cfg(target_os = "linux")]
impl BusyCloseFixture {
    fn enter(test_name: &str, shared_parent: bool) -> Option<Self> {
        let (root, sandbox_id) =
            crate::device_backing::tests::enter_isolated_btrfs_test(test_name)?;
        let temp = tempfile::tempdir_in(root).unwrap();
        let root = temp.path().canonicalize().unwrap();
        let unbind = if shared_parent {
            // A shared parent, like node-manager's Bidirectional /space/cache,
            // so the volume mount propagates into a slave namespace.
            use nix::mount::{MsFlags, mount};
            mount(
                Some(&root),
                &root,
                None::<&str>,
                MsFlags::MS_BIND,
                None::<&str>,
            )
            .unwrap();
            let guard = Unbind(root.clone());
            mount(
                None::<&str>,
                &root,
                None::<&str>,
                MsFlags::MS_SHARED,
                None::<&str>,
            )
            .unwrap();
            Some(guard)
        } else {
            None
        };
        let mapper = mapper_name(&sandbox_id, "snapshot");
        let backing_path = root.join("snapshot.luks");
        let mount_dir = root.join("snapshot-vol");
        let memory = mount_dir.join("memory");
        Some(Self {
            _unbind: unbind,
            _temp: temp,
            sandbox_id,
            mapper,
            backing_path,
            mount_dir,
            memory,
            dek: zeroize::Zeroizing::new(vec![42; 32]),
        })
    }

    fn params(&self, fresh: bool) -> PrepareParams<'_> {
        PrepareParams {
            sandbox_id: self.sandbox_id,
            volume_name: "snapshot".to_string(),
            backing_path: self.backing_path.clone(),
            restore_source: None,
            mount_dir: self.mount_dir.clone(),
            size_bytes: 64 * 1024 * 1024,
            dek: &self.dek,
            fresh,
        }
    }

    /// Reopen the same backing once a force-freed mapping's holder is gone:
    /// until then the renamed mapping keeps the dm UUID.
    async fn reopen(&self) {
        let mut reopened = prepare(self.params(false)).await;
        for _ in 0..50 {
            if reopened.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            reopened = prepare(self.params(false)).await;
        }
        reopened.expect("reopen succeeds after the holder exits");
    }

    async fn attached_loops(&self) -> Vec<String> {
        let out = run("losetup", &["-j", self.backing_path.to_str().unwrap()])
            .await
            .unwrap();
        String::from_utf8_lossy(&out)
            .lines()
            .filter_map(|line| line.split(':').next().map(str::trim))
            .filter(|dev| !dev.is_empty())
            .map(str::to_owned)
            .collect()
    }

    async fn wait_for_attached_loops(&self, expected: &[String]) {
        let mut loops = self.attached_loops().await;
        for _ in 0..25 {
            if loops == expected {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            loops = self.attached_loops().await;
        }
        assert_eq!(
            loops,
            expected,
            "unexpected loop devices on {}",
            self.backing_path.display()
        );
    }

    async fn release_cleanly_and_assert_gone(&self) {
        release(
            &self.sandbox_id,
            "snapshot",
            &self.backing_path,
            &self.mount_dir,
        )
        .await
        .unwrap();
        let names = run("dmsetup", &["ls"]).await.unwrap();
        assert!(
            !String::from_utf8_lossy(&names).contains(&self.mapper),
            "no mapping of this volume, renamed or not, survives"
        );
        self.wait_for_attached_loops(&[]).await;
    }
}

/// Real dm-crypt + btrfs busy close from mount-namespace and fd holders:
///
/// - A process in a private mount namespace holding a file open, as a
///   `btrfs receive` child could before its namespace became a slave: its
///   mount copy survives the lazy unmount. The report must name the
///   namespace and the descriptor.
/// - A descriptor opened through node-manager's own mount, which the lazy
///   unmount detaches; matched by its recorded mount ID.
/// - A descriptor opened through a copy that reached a slave namespace by
///   propagation, as in Firecracker's jail. The unmount detaches that copy
///   too, so its mount ID is unknown and only `st_dev` can match it.
///
/// The close must succeed on retry once all of them exit.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn busy_close_reports_its_holders_and_recovers() {
    use std::sync::Mutex;

    let Some(fx) = BusyCloseFixture::enter(
        "encrypted_volume::tests::busy_close_reports_its_holders_and_recovers",
        true,
    ) else {
        return;
    };
    let reports = Mutex::new(Vec::new());
    let record = |report: &busy_holders::BusyHolderReport| {
        reports.lock().unwrap().push((
            report.filesystem_alive,
            report.namespaces.clone(),
            report.files.clone(),
        ));
    };

    // The slave namespace exists before the volume is mounted, and opens
    // `memory` through the copy it receives by propagation.
    let (slave, slave_pid, slave_ready) = spawn_holder("slave", &fx.memory, false);
    prepare(fx.params(true)).await.unwrap();
    std::fs::write(&fx.memory, b"vmstate").unwrap();
    wait_ready(slave_ready);
    let (private, private_pid, private_ready) = spawn_holder("private", &fx.memory, false);
    wait_ready(private_ready);
    let holders = Mutex::new(vec![slave, private]);
    let own_file = Mutex::new(Some(std::fs::File::open(&fx.memory).unwrap()));
    // Record, then let go, so the next attempt can succeed.
    let observe = |report: &busy_holders::BusyHolderReport| {
        record(report);
        holders.lock().unwrap().clear();
        own_file.lock().unwrap().take();
    };
    release_with(
        &fx.sandbox_id,
        "snapshot",
        &fx.backing_path,
        &fx.mount_dir,
        &CloseRetry {
            delays: &[std::time::Duration::from_millis(100)],
            observe: &observe,
        },
    )
    .await
    .expect("the close succeeds once the namespace holder exits");
    let reports = std::mem::take(&mut *reports.lock().unwrap());
    assert_eq!(reports.len(), 1, "recorded only at the first refusal");
    let (alive, namespaces, files) = &reports[0];
    assert_eq!(*alive, Some(true));
    assert_eq!(namespaces.len(), 1, "{namespaces:?}");
    assert!(!namespaces[0].is_node_manager);
    assert!(
        namespaces[0]
            .processes
            .iter()
            .any(|process| process.starts_with(&format!("{private_pid} "))),
        "{namespaces:?}"
    );
    assert!(
        files
            .iter()
            .any(|file| file.pid == private_pid && file.via == "fd/7"),
        "{files:?}"
    );
    assert!(
        files
            .iter()
            .any(|file| file.pid == slave_pid && file.via == "fd/7"),
        "the propagated copy's holder: {files:?}"
    );
    assert!(
        files
            .iter()
            .any(|file| file.pid == std::process::id() && file.path.ends_with("/memory")),
        "{files:?}"
    );
    prepare(fx.params(false))
        .await
        .expect("a clean close leaves the backing free to reopen immediately");
    assert_eq!(std::fs::read(&fx.memory).unwrap(), b"vmstate");
    fx.release_cleanly_and_assert_gone().await;
}

/// A raw read-write open of the dm device outlives the filesystem: the report
/// says the filesystem is dead, the release seals read-only and force-frees
/// the mapping while leaving its backing loop writable, and reopen explains
/// the held dm UUID until the holder exits.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn busy_close_seals_a_raw_dm_holder_and_keeps_the_loop_writable() {
    use std::sync::Mutex;

    let Some(fx) = BusyCloseFixture::enter(
        "encrypted_volume::tests::busy_close_seals_a_raw_dm_holder_and_keeps_the_loop_writable",
        false,
    ) else {
        return;
    };
    let reports = Mutex::new(Vec::new());
    let record = |report: &busy_holders::BusyHolderReport| {
        reports.lock().unwrap().push((
            report.filesystem_alive,
            report.namespaces.clone(),
            report.files.clone(),
        ));
    };

    prepare(fx.params(true)).await.unwrap();
    std::fs::write(&fx.memory, b"vmstate").unwrap();
    let deps = run("dmsetup", &["deps", "-o", "devname", &fx.mapper])
        .await
        .unwrap();
    let sealed_loop = loop_dep(&String::from_utf8_lossy(&deps))
        .expect("opened volume has a backing loop device")
        .strip_prefix("/dev/")
        .expect("loop_dep returns a /dev/loopN path")
        .to_owned();
    let raw = std::fs::File::options()
        .read(true)
        .write(true)
        .open(format!("/dev/mapper/{}", fx.mapper))
        .unwrap();
    release_with(
        &fx.sandbox_id,
        "snapshot",
        &fx.backing_path,
        &fx.mount_dir,
        &CloseRetry {
            delays: &[],
            observe: &record,
        },
    )
    .await
    .expect("a holder that can no longer write leaves the volume sealed");
    {
        let reports = std::mem::take(&mut *reports.lock().unwrap());
        assert_eq!(reports.len(), 1, "a single attempt is first and last");
        let (alive, namespaces, files) = &reports[0];
        assert_eq!(*alive, Some(false));
        assert!(namespaces.is_empty(), "{namespaces:?}");
        let own = std::process::id();
        assert!(
            files
                .iter()
                .any(|file| file.pid == own && file.via.starts_with("fd/")),
            "{files:?}"
        );
        assert!(
            files.iter().all(|file| file.via.starts_with("fd/")),
            "a dead filesystem has no mappings, cwd or root: {files:?}"
        );
    }
    let sealed = std::fs::read(&fx.backing_path).unwrap();
    {
        use std::os::unix::fs::FileExt;
        let write = raw.write_at(b"tampered", 0).unwrap_err();
        assert_eq!(write.raw_os_error(), Some(libc::EPERM), "{write}");
    }
    assert!(
        std::fs::read(&fx.backing_path).unwrap() == sealed,
        "the sealed backing is unchanged"
    );
    let error = prepare(fx.params(false))
        .await
        .expect_err("the renamed mapping still holds the dm UUID");
    assert!(
        error
            .to_string()
            .contains("still holds this volume's dm UUID"),
        "{error}"
    );
    let assert_loop_writable = |loop_name: &str| {
        assert_ne!(
            std::fs::read_to_string(format!("/sys/block/{loop_name}/ro"))
                .unwrap()
                .trim(),
            "1",
            "the seal left {loop_name} read-only"
        );
    };
    // Check only this fixture's loops rather than scanning all `/sys/block/loop*`:
    // `tests-privileged` runs parallel tests and hosts may carry unrelated
    // read-only loop devices (such as squashfs/snap or sibling test loops).
    assert_loop_writable(&sealed_loop);
    fx.wait_for_attached_loops(&[format!("/dev/{sealed_loop}")])
        .await;
    drop(raw);
    fx.reopen().await;
    let reopen_deps = run("dmsetup", &["deps", "-o", "devname", &fx.mapper])
        .await
        .unwrap();
    let reopen_loop = loop_dep(&String::from_utf8_lossy(&reopen_deps))
        .expect("reopened volume has a backing loop device")
        .strip_prefix("/dev/")
        .expect("loop_dep returns a /dev/loopN path")
        .to_owned();
    assert_loop_writable(&reopen_loop);
    fx.wait_for_attached_loops(&[format!("/dev/{reopen_loop}")])
        .await;
    assert_eq!(std::fs::read(&fx.memory).unwrap(), b"vmstate");
    fx.release_cleanly_and_assert_gone().await;
}

/// A reader in a private namespace keeps its copy of the mount, as a
/// `btrfs receive` child used to. The read-only superblock reaches that copy:
/// the release is sealed, and the holder can no longer write.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn busy_close_seals_a_read_only_private_mount_holder() {
    use std::sync::Mutex;

    let Some(fx) = BusyCloseFixture::enter(
        "encrypted_volume::tests::busy_close_seals_a_read_only_private_mount_holder",
        false,
    ) else {
        return;
    };
    let reports = Mutex::new(Vec::new());
    let record = |report: &busy_holders::BusyHolderReport| {
        reports.lock().unwrap().push((
            report.filesystem_alive,
            report.namespaces.clone(),
            report.files.clone(),
        ));
    };

    prepare(fx.params(true)).await.unwrap();
    std::fs::write(&fx.memory, b"vmstate").unwrap();
    let (reader, reader_pid, reader_ready) = spawn_holder("private", &fx.memory, false);
    wait_ready(reader_ready);
    release_with(
        &fx.sandbox_id,
        "snapshot",
        &fx.backing_path,
        &fx.mount_dir,
        &CloseRetry {
            delays: &[],
            observe: &record,
        },
    )
    .await
    .expect("a read-only copy leaves the volume sealed");
    {
        let reports = std::mem::take(&mut *reports.lock().unwrap());
        let (alive, namespaces, _) = &reports[0];
        assert_eq!(*alive, Some(true));
        assert!(
            namespaces.iter().any(|namespace| namespace
                .processes
                .iter()
                .any(|process| process.starts_with(&format!("{reader_pid} ")))),
            "{namespaces:?}"
        );
    }
    let write = std::process::Command::new("nsenter")
        .args(["-t", &reader_pid.to_string(), "-m", "--"])
        .args(["sh", "-c", "echo tampered >> \"$1\"", "sh"])
        .arg(&fx.memory)
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(!write.success(), "the private copy is read-only");
    drop(reader);
    fx.reopen().await;
    assert_eq!(std::fs::read(&fx.memory).unwrap(), b"vmstate");
    fx.release_cleanly_and_assert_gone().await;
}

/// A file open for writing refuses the read-only remount, so a busy close
/// fails the release and a retry still sees the writable leak rather than
/// reporting the volume sealed.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn busy_close_refuses_to_seal_a_writable_holder_and_tracks_the_leak() {
    let Some(fx) = BusyCloseFixture::enter(
        "encrypted_volume::tests::busy_close_refuses_to_seal_a_writable_holder_and_tracks_the_leak",
        false,
    ) else {
        return;
    };
    let noop = |_: &busy_holders::BusyHolderReport| {};

    prepare(fx.params(true)).await.unwrap();
    std::fs::write(&fx.memory, b"vmstate").unwrap();
    let (writer, _, writer_ready) = spawn_holder("private", &fx.memory, true);
    wait_ready(writer_ready);
    release_with(
        &fx.sandbox_id,
        "snapshot",
        &fx.backing_path,
        &fx.mount_dir,
        &CloseRetry {
            delays: &[],
            observe: &noop,
        },
    )
    .await
    .expect_err("a writer blocks the read-only seal");
    // The original name is gone now, but the writer still holds the leaked
    // mapping over this backing: a retry must not report it sealed.
    let out = run("dmsetup", &["ls"]).await.unwrap();
    let ls = String::from_utf8_lossy(&out);
    assert!(
        !ls.lines()
            .any(|l| l.split_whitespace().next() == Some(fx.mapper.as_str()))
    );
    assert!(ls.contains(&leaked_mapper_prefix(&fx.mapper)));
    release_with(
        &fx.sandbox_id,
        "snapshot",
        &fx.backing_path,
        &fx.mount_dir,
        &CloseRetry {
            delays: &[],
            observe: &noop,
        },
    )
    .await
    .expect_err("a writable leak keeps the volume unsealed");
    drop(writer);
    fx.reopen().await;
    assert_eq!(std::fs::read(&fx.memory).unwrap(), b"vmstate");
    fx.release_cleanly_and_assert_gone().await;
}

/// A retried release after a force-free sees the original name absent; the
/// leak name is what still proves the device open.
#[test]
fn leaked_mappers_names_only_this_volumes_force_freed_mappings() {
    let mapper = mapper_name(&sid(), "snapshot");
    let listing = format!(
        "{mapper}-leak-1700000000\t(253:4)\n\
         {mapper}-other\t(253:5)\n\
         {mapper}-leak-1700000000-data\t(253:6)\n\
         sbxroot-{}-cow\t(253:2)\n",
        sid()
    );
    assert_eq!(
        leaked_mappers(&listing, &mapper),
        vec![format!("{mapper}-leak-1700000000")]
    );
    assert!(leaked_mappers("No devices found\n", &mapper).is_empty());
}

/// Only a writable leak over the current backing, or one that cannot be
/// probed, keeps a volume unsealed.
#[test]
fn only_writable_leaks_over_the_current_backing_keep_a_volume_unsealed() {
    let leak = |name: &str, backing| (name.to_owned(), backing);
    assert_eq!(
        leaks_holding_backing(vec![
            leak("sealed", LeakBacking::ReadOnly),
            leak("debris", LeakBacking::Orphaned),
            leak("removed", LeakBacking::Removed),
            leak("held", LeakBacking::Current),
            leak("unprobed", LeakBacking::Unknown),
        ]),
        ["held", "unprobed"]
    );
}

/// A snapshot volume's loop device runs direct I/O with 4 KiB blocks, for
/// fast cold faults. That survives a reopen of the same backing, and the data
/// round-trips.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn snapshot_volume_uses_direct_io() {
    use std::os::unix::fs::MetadataExt;

    let Some((root, sandbox_id)) = crate::device_backing::tests::enter_isolated_btrfs_test(
        "encrypted_volume::tests::snapshot_volume_uses_direct_io",
    ) else {
        return;
    };
    let temp = tempfile::tempdir_in(root).unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mapper = mapper_name(&sandbox_id, "snapshot");
    let backing_path = root.join("snapshot.luks");
    let mount_dir = root.join("snapshot-vol");
    let dek = zeroize::Zeroizing::new(vec![42; 32]);
    let params = |fresh| PrepareParams {
        sandbox_id,
        volume_name: "snapshot".to_string(),
        backing_path: backing_path.clone(),
        restore_source: None,
        mount_dir: mount_dir.clone(),
        size_bytes: 64 * 1024 * 1024,
        dek: &dek,
        fresh,
    };
    let stack = || {
        let rdev = std::fs::metadata(format!("/dev/mapper/{mapper}"))
            .unwrap()
            .rdev();
        let dm = format!("/sys/dev/block/{}:{}", libc::major(rdev), libc::minor(rdev));
        let slaves: Vec<_> = std::fs::read_dir(format!("{dm}/slaves"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(slaves.len(), 1, "{slaves:?}");
        let loop_dev = std::path::Path::new("/sys/block").join(&slaves[0]);
        let read =
            |path: std::path::PathBuf| std::fs::read_to_string(path).unwrap().trim().to_string();
        (
            read(loop_dev.join("loop/dio")),
            read(loop_dev.join("queue/logical_block_size")),
        )
    };
    let expected = ("1".to_string(), "4096".to_string());

    let memory = mount_dir.join("memory");
    let payload: Vec<u8> = (0..4 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    // Checks run under catch_unwind so a failed assertion still releases
    // the mounted volume before the test panics; `temp` outlives release.
    let checked = |check: &dyn Fn()| std::panic::catch_unwind(std::panic::AssertUnwindSafe(check));

    prepare(params(true)).await.unwrap();
    let first = checked(&|| {
        assert_eq!(stack(), expected);
        std::fs::write(&memory, &payload).unwrap();
    });
    release(&sandbox_id, "snapshot", &backing_path, &mount_dir)
        .await
        .unwrap();
    if let Err(panic) = first {
        std::panic::resume_unwind(panic);
    }

    prepare(params(false)).await.unwrap();
    let second = checked(&|| {
        assert_eq!(stack(), expected);
        assert_eq!(std::fs::read(&memory).unwrap(), payload);
    });
    release(&sandbox_id, "snapshot", &backing_path, &mount_dir)
        .await
        .unwrap();
    if let Err(panic) = second {
        std::panic::resume_unwind(panic);
    }
}
