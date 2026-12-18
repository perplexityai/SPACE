use super::*;
use std::os::unix::fs::{FileExt, symlink};

#[test]
fn backing_rejects_links_and_retains_the_opened_inode() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("instance")).unwrap();
    let path = root.join("instance/cow");
    #[cfg(target_os = "linux")]
    {
        let pending = Backing::create_unpublished(&path).unwrap();
        pending.file.write_all_at(b"partial setup", 0).unwrap();
        drop(pending);
        assert!(!path.exists(), "abandoned setup must remain absent");
    }
    let secret = root.join("secret");
    std::fs::write(&secret, b"retained").unwrap();
    for hard in [false, true] {
        if hard {
            std::fs::hard_link(&secret, &path).unwrap();
        } else {
            symlink(&secret, &path).unwrap();
        }
        assert!(Backing::open(&path, true).is_err());
        assert!(Backing::create(&path).is_err());
        std::fs::remove_file(&path).unwrap();
    }
    let backing = Backing::create(&path).unwrap();
    std::fs::rename(root.join("instance"), root.join("original")).unwrap();
    symlink(&root, root.join("instance")).unwrap();
    assert!(Backing::open(&path, true).is_err());
    backing.file.write_all_at(b"pinned", 0).unwrap();
    assert_eq!(std::fs::read(root.join("original/cow")).unwrap(), b"pinned");
    assert_eq!(std::fs::read(&secret).unwrap(), b"retained");
    #[cfg(target_os = "linux")]
    {
        let pending = Backing::create_unpublished(&root.join("original/cow")).unwrap();
        pending.file.write_all_at(b"initialized", 0).unwrap();
        std::fs::rename(root.join("original"), root.join("moved")).unwrap();
        std::fs::create_dir(root.join("original")).unwrap();
        assert_eq!(
            pending
                .publish(std::ffi::OsStr::new("cow"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists,
        );
        assert_eq!(std::fs::read(root.join("moved/cow")).unwrap(), b"pinned");
        pending.publish(std::ffi::OsStr::new("published")).unwrap();
        assert_eq!(
            std::fs::read(root.join("moved/published")).unwrap(),
            b"initialized"
        );
        assert!(
            std::fs::read_dir(root.join("original"))
                .unwrap()
                .next()
                .is_none()
        );
    }
}

/// Resolve the disposable btrfs fixture directory for privileged node-manager
/// tests. Checks root first, prefers `SPACE_NODEMGR_TEST_BTRFS_DIR` over
/// `SPACE_NOCOW_TEST_BTRFS_DIR`, verifies `BTRFS_SUPER_MAGIC` via `statfs`,
/// and fails closed when CI requires privileged coverage so a broken wrapper
/// export cannot silently turn these tests into empty passes.
pub(crate) fn btrfs_fixture_dir() -> Option<PathBuf> {
    const NODEMGR_FIXTURE: &str = "SPACE_NODEMGR_TEST_BTRFS_DIR";
    const NOCOW_FIXTURE: &str = "SPACE_NOCOW_TEST_BTRFS_DIR";
    if !pplx_space_test_env::root_or_skip("run privileged btrfs fixture tests") {
        return None;
    }
    let path = std::env::var_os(NODEMGR_FIXTURE)
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os(NOCOW_FIXTURE).filter(|value| !value.is_empty()));
    let Some(path) = path.map(PathBuf::from) else {
        let required = std::env::var_os(pplx_space_test_env::REQUIRE_TEST_PRIVILEGE)
            .is_some_and(|value| !value.is_empty() && value != "0");
        assert!(
            !required,
            "CI requires privileged btrfs coverage: set {NODEMGR_FIXTURE} or {NOCOW_FIXTURE} through the disposable Btrfs fixture wrapper"
        );
        eprintln!(
            "SKIPPED: set {NODEMGR_FIXTURE} or {NOCOW_FIXTURE} to a disposable btrfs directory"
        );
        return None;
    };
    #[cfg(target_os = "linux")]
    {
        let fs = nix::sys::statfs::statfs(&path).unwrap_or_else(|error| {
            panic!(
                "statfs btrfs fixture directory {} failed: {error}",
                path.display()
            )
        });
        assert_eq!(
            fs.filesystem_type(),
            nix::sys::statfs::BTRFS_SUPER_MAGIC,
            "btrfs fixture directory {} is not on btrfs",
            path.display()
        );
        Some(path)
    }
    #[cfg(not(target_os = "linux"))]
    {
        panic!("btrfs fixture directory {} requires Linux", path.display());
    }
}

/// Per-command deadline for parent-side dm cleanup so a wedged device-mapper
/// subsystem cannot turn an isolated test timeout into an unbounded hang.
#[cfg(target_os = "linux")]
const CLEANUP_CMD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(target_os = "linux")]
const CLEANUP_POST_KILL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Bind `PR_SET_PDEATHSIG(SIGKILL)` to a child spawned in its own process group
/// so an external SIGTERM/SIGKILL of the test runner cannot strand the child
/// without its parent watchdog. Must be called from a synchronous waiter whose
/// spawning OS thread outlives the child.
#[cfg(target_os = "linux")]
fn bind_parent_death_signal(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;

    let parent_pid = nix::unistd::getpid();
    let hook = move || {
        // SAFETY: `prctl(PR_SET_PDEATHSIG, SIGKILL)` is async-signal-safe and
        // operates only on the freshly forked child process.
        let rc = unsafe {
            libc::prctl(
                libc::PR_SET_PDEATHSIG,
                libc::SIGKILL as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if nix::unistd::getppid() != parent_pid {
            // SAFETY: `_exit` is async-signal-safe and terminates the orphaned
            // child immediately without running parent atexit handlers.
            unsafe { libc::_exit(128 + libc::SIGKILL) };
        }
        Ok(())
    };
    // SAFETY: `hook` performs only async-signal-safe syscalls (`prctl`,
    // `getppid`, `_exit`) between `fork` and `exec`.
    unsafe {
        command.pre_exec(hook);
    }
}

#[cfg(target_os = "linux")]
fn run_bounded_cleanup(program: &str, args: &[&str]) -> Result<std::process::Output, String> {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let label = format!("{program} {}", args.join(" "));
    let mut stdout_file = tempfile::tempfile().map_err(|error| format!("{label}: {error}"))?;
    let mut stderr_file = tempfile::tempfile().map_err(|error| format!("{label}: {error}"))?;
    let stdout_stdio = stdout_file
        .try_clone()
        .map_err(|error| format!("{label}: {error}"))?;
    let stderr_stdio = stderr_file
        .try_clone()
        .map_err(|error| format!("{label}: {error}"))?;

    let mut command = std::process::Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_stdio))
        .stderr(Stdio::from(stderr_stdio))
        .process_group(0);
    bind_parent_death_signal(&mut command);
    let mut child = command
        .spawn()
        .map_err(|error| format!("{label}: {error}"))?;
    let pid = child.id();
    let pgid = nix::unistd::Pid::from_raw(
        i32::try_from(pid).map_err(|_| format!("{label}: pid {pid} out of range"))?,
    );

    let deadline = Instant::now() + CLEANUP_CMD_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => {
                let _ = nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL);
                let _ = child.kill();
                return Err(format!("{label}: wait failed: {error}"));
            }
        }
    };

    let Some(status) = status else {
        let _ = nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL);
        let _ = child.kill();
        let kill_deadline = Instant::now() + CLEANUP_POST_KILL_TIMEOUT;
        let reaped = loop {
            match child.try_wait() {
                Ok(Some(_)) => break true,
                Ok(None) if Instant::now() < kill_deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) | Err(_) => break false,
            }
        };
        if reaped {
            return Err(format!(
                "{label} timed out after {}s (killed)",
                CLEANUP_CMD_TIMEOUT.as_secs()
            ));
        }
        return Err(format!(
            "{label} timed out after {}s and remained stuck {}s after SIGKILL (pid {pid})",
            CLEANUP_CMD_TIMEOUT.as_secs(),
            CLEANUP_POST_KILL_TIMEOUT.as_secs()
        ));
    };

    let read_capped = |file: &mut File| -> Vec<u8> {
        let _ = file.seek(SeekFrom::Start(0));
        let mut buf = Vec::new();
        let _ = file.take(1024 * 1024).read_to_end(&mut buf);
        buf
    };
    let stdout = read_capped(&mut stdout_file);
    let stderr = read_capped(&mut stderr_file);
    if status.success() {
        return Ok(std::process::Output {
            status,
            stdout,
            stderr,
        });
    }
    let stderr_text = String::from_utf8_lossy(&stderr).trim().to_owned();
    let stdout_text = String::from_utf8_lossy(&stdout).trim().to_owned();
    let detail = if !stderr_text.is_empty() {
        stderr_text
    } else {
        stdout_text
    };
    Err(format!("{label} exited {status}: {detail}"))
}

/// Parse `dmsetup ls` (`<name>\t(<major>:<minor>)`) into `(snapshots, crypts)`
/// owned by `sandbox_ids`. One `DM_LIST_DEVICES` ioctl avoids global `dmsetup
/// info` failing when a sibling test removes an unrelated mapping mid-scan.
fn classify_sandbox_dm_names(
    listing: &str,
    sandbox_ids: &[pplx_space_sandbox_model::SandboxId],
) -> (Vec<String>, Vec<String>) {
    let (mut snapshots, mut crypts) = (Vec::new(), Vec::new());
    for line in listing.lines() {
        let Some((name, _)) = line.trim().rsplit_once('\t') else {
            continue;
        };
        let name = name.trim();
        for sandbox_id in sandbox_ids {
            let root = format!("sbxroot-{sandbox_id}");
            if name == root {
                snapshots.push(name.to_owned());
                break;
            }
            if name == format!("{root}-cow")
                || name.starts_with(&format!("{root}-fork-"))
                || name.starts_with(&format!("sbxvol-{sandbox_id}-"))
            {
                crypts.push(name.to_owned());
                break;
            }
        }
    }
    (snapshots, crypts)
}

#[test]
fn classifies_dmsetup_ls_inventory() {
    use pplx_space_sandbox_model::SandboxId;
    let (id_a, id_b, other) = (SandboxId::new(), SandboxId::new(), SandboxId::new());
    assert_eq!(
        classify_sandbox_dm_names("No devices found\n", &[id_a]),
        (vec![], vec![])
    );
    let listing = format!(
        "  sbxroot-{id_a}\t(253:0)\n\
         sbxroot-{id_a}-cow\t(253:1)\n\
         sbxroot-{id_a}-fork-source\t(253:2)\n\
         sbxroot-{id_a}-fork-target\t(253:3)\n\
         sbxvol-{id_a}-snapshot\t(253:4)\n\
         sbxvol-{id_a}-snapshot-leak-1700000000\t(253:5)\n\
         sbxroot-{id_b}\t(253, 6)\n\
         sbxroot-{other}\t(253:7)\n\
         sbxvol-{other}-snapshot\t(253:8)\n"
    );
    let (snapshots, crypts) = classify_sandbox_dm_names(&listing, &[id_a, id_b]);
    assert_eq!(
        snapshots,
        vec![format!("sbxroot-{id_a}"), format!("sbxroot-{id_b}")]
    );
    assert_eq!(
        crypts,
        vec![
            format!("sbxroot-{id_a}-cow"),
            format!("sbxroot-{id_a}-fork-source"),
            format!("sbxroot-{id_a}-fork-target"),
            format!("sbxvol-{id_a}-snapshot"),
            format!("sbxvol-{id_a}-snapshot-leak-1700000000"),
        ]
    );
}

/// Tear down any kernel-global device-mapper mappings owned by `sandbox_ids`
/// (`sbxroot-<id>*` and `sbxvol-<id>-*`), resuming suspended snapshots and
/// removing snapshot composites before their underlying crypt mappers. Backing
/// loops carry `LO_FLAGS_AUTOCLEAR`, so closing the mappings releases the loops
/// atomically once the child's mount namespace has exited.
#[cfg(target_os = "linux")]
fn cleanup_sandbox_dm_mappings(sandbox_ids: &[pplx_space_sandbox_model::SandboxId]) -> Vec<String> {
    let listing = match run_bounded_cleanup("dmsetup", &["ls"]) {
        Ok(out) => String::from_utf8_lossy(&out.stdout).into_owned(),
        Err(error) if error.contains("No devices found") => return Vec::new(),
        Err(error) => return vec![format!("dm inventory failed: {error}")],
    };
    let (snapshots, crypts) = classify_sandbox_dm_names(&listing, sandbox_ids);
    let mut errors = Vec::new();
    for name in snapshots {
        match run_bounded_cleanup(
            "dmsetup",
            &[
                "info",
                "--columns",
                "--noheadings",
                "-o",
                "attr",
                "--",
                &name,
            ],
        ) {
            Ok(out) if String::from_utf8_lossy(&out.stdout).contains('s') => {
                if let Err(error) =
                    run_bounded_cleanup("dmsetup", &["resume", "--noudevsync", "--", &name])
                {
                    errors.push(format!("resume snapshot {name}: {error}"));
                }
            }
            Ok(_) => {}
            Err(error) => errors.push(format!("inspect snapshot {name}: {error}")),
        }
        if let Err(first) = run_bounded_cleanup(
            "dmsetup",
            &["remove", "--retry", "--noudevsync", "--", &name],
        ) && let Err(second) = run_bounded_cleanup(
            "dmsetup",
            &["remove", "--force", "--noudevsync", "--", &name],
        ) {
            errors.push(format!("remove snapshot {name}: {first}; {second}"));
        }
    }
    for name in crypts {
        if let Err(first) = run_bounded_cleanup("cryptsetup", &["close", &name])
            && let Err(second) =
                run_bounded_cleanup("dmsetup", &["remove", "--force", "--noudevsync", &name])
        {
            errors.push(format!("close crypt {name}: {first}; {second}"));
        }
    }
    errors
}

#[cfg(target_os = "linux")]
fn process_group_has_live_descendants(leader_pid: u32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return false;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == leader_pid {
            continue;
        }
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let mut fields = rest.split_whitespace();
        let state = fields.next();
        let _ppid = fields.next();
        let pgrp = fields.next().and_then(|value| value.parse::<u32>().ok());
        if pgrp == Some(leader_pid) && state != Some("Z") {
            return true;
        }
    }
    false
}

/// Run an isolated test child in its own process group with a wall-clock
/// deadline, killing and draining the entire process group under bounded
/// deadlines before reaping the direct child so its PGID stays pinned until
/// every descendant (such as a private mount-namespace holder) has exited and
/// dropped its mounts and fds. If the child or a descendant stays stuck in
/// uninterruptible kernel I/O (for example on a suspended dm-snapshot), owned
/// dm mappings are resumed and torn down before requiring exit so cleanup
/// cannot deadlock behind the child.
#[cfg(target_os = "linux")]
fn run_isolated_child(
    command: &mut std::process::Command,
    timeout: std::time::Duration,
    sandbox_ids: &[pplx_space_sandbox_model::SandboxId],
) -> (io::Result<std::process::Output>, Vec<String>) {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let (mut stdout, mut stderr) = match (tempfile::tempfile(), tempfile::tempfile()) {
        (Ok(stdout), Ok(stderr)) => (stdout, stderr),
        (Err(error), _) | (_, Err(error)) => return (Err(error), Vec::new()),
    };
    let (stdout_fd, stderr_fd) = match (stdout.try_clone(), stderr.try_clone()) {
        (Ok(stdout_fd), Ok(stderr_fd)) => (stdout_fd, stderr_fd),
        (Err(error), _) | (_, Err(error)) => return (Err(error), Vec::new()),
    };
    command
        .stdout(Stdio::from(stdout_fd))
        .stderr(Stdio::from(stderr_fd))
        .process_group(0);
    bind_parent_death_signal(command);

    struct Guard {
        child: std::process::Child,
        reaped: bool,
    }
    impl Guard {
        fn child_exited(&self) -> bool {
            let Ok(pid) = i32::try_from(self.child.id()) else {
                return false;
            };
            matches!(
                nix::sys::wait::waitid(
                    nix::sys::wait::Id::Pid(nix::unistd::Pid::from_raw(pid)),
                    nix::sys::wait::WaitPidFlag::WEXITED
                        | nix::sys::wait::WaitPidFlag::WNOHANG
                        | nix::sys::wait::WaitPidFlag::WNOWAIT,
                ),
                Ok(status) if !matches!(status, nix::sys::wait::WaitStatus::StillAlive)
            )
        }

        fn kill_and_drain_group_bounded(&self, budget: Duration) -> bool {
            let raw_pid = self.child.id();
            let Ok(pid) = i32::try_from(raw_pid) else {
                return false;
            };
            let pgid = nix::unistd::Pid::from_raw(pid);
            let drain_deadline = Instant::now() + budget;
            loop {
                let _ = nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL);
                if self.child_exited() && !process_group_has_live_descendants(raw_pid) {
                    return true;
                }
                if Instant::now() >= drain_deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            if !self.reaped {
                let _ = self.kill_and_drain_group_bounded(Duration::from_secs(2));
                let _ = self.child.try_wait();
                self.reaped = true;
            }
        }
    }

    let child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return (Err(error), Vec::new()),
    };
    let mut guard = Guard {
        child,
        reaped: false,
    };
    let pid = match i32::try_from(guard.child.id()) {
        Ok(pid) => nix::unistd::Pid::from_raw(pid),
        Err(error) => return (Err(io::Error::other(error)), Vec::new()),
    };
    let deadline = Instant::now() + timeout;
    let timed_out = loop {
        match nix::sys::wait::waitid(
            nix::sys::wait::Id::Pid(pid),
            nix::sys::wait::WaitPidFlag::WEXITED
                | nix::sys::wait::WaitPidFlag::WNOHANG
                | nix::sys::wait::WaitPidFlag::WNOWAIT,
        ) {
            Ok(nix::sys::wait::WaitStatus::StillAlive) => {}
            Ok(_) => break false,
            Err(error) => return (Err(io::Error::from(error)), Vec::new()),
        }
        if Instant::now() >= deadline {
            break true;
        }
        std::thread::sleep(Duration::from_millis(10));
    };

    // Direct child is still unreaped, so its PGID cannot be reused while we
    // kill and drain any surviving descendants (e.g. mount-namespace holders).
    let mut cleanup_errors = Vec::new();
    let mut drained = guard.kill_and_drain_group_bounded(Duration::from_secs(5));
    if !drained {
        // A child or descendant stuck in uninterruptible I/O against a
        // suspended snapshot cannot respond to SIGKILL until its owned dm
        // mappings are resumed and torn down.
        cleanup_errors.extend(cleanup_sandbox_dm_mappings(sandbox_ids));
        drained = guard.kill_and_drain_group_bounded(Duration::from_secs(5));
    }

    let status = match guard.child.try_wait() {
        Ok(Some(status)) => {
            guard.reaped = true;
            Some(status)
        }
        Ok(None) => {
            guard.reaped = true;
            cleanup_errors.push(
                "isolated child remained uninterruptible after SIGKILL and dm recovery".to_string(),
            );
            None
        }
        Err(error) => {
            guard.reaped = true;
            return (Err(error), cleanup_errors);
        }
    };
    if !drained && status.is_some() {
        cleanup_errors.push(
            "isolated process group still had live descendants after SIGKILL and dm recovery"
                .to_string(),
        );
    }

    let read_tail = |file: &mut File| -> io::Result<Vec<u8>> {
        const LIMIT: u64 = 1024 * 1024;
        let len = file.metadata()?.len();
        file.seek(SeekFrom::Start(len.saturating_sub(LIMIT)))?;
        let mut bytes = Vec::new();
        file.take(LIMIT).read_to_end(&mut bytes)?;
        Ok(bytes)
    };
    let (out, err) = match (read_tail(&mut stdout), read_tail(&mut stderr)) {
        (Ok(out), Ok(err)) => (out, err),
        (Err(error), _) | (_, Err(error)) => return (Err(error), cleanup_errors),
    };
    let Some(status) = status else {
        return (
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "isolated test child remained uninterruptible after {timeout:?}\nstdout (tail):\n{}\nstderr (tail):\n{}",
                    String::from_utf8_lossy(&out),
                    String::from_utf8_lossy(&err),
                ),
            )),
            cleanup_errors,
        );
    };
    if timed_out {
        return (
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "isolated test exceeded {timeout:?}\nstdout (tail):\n{}\nstderr (tail):\n{}",
                    String::from_utf8_lossy(&out),
                    String::from_utf8_lossy(&err),
                ),
            )),
            cleanup_errors,
        );
    }
    (
        Ok(std::process::Output {
            status,
            stdout: out,
            stderr: err,
        }),
        cleanup_errors,
    )
}

#[cfg(target_os = "linux")]
const ISOLATED_NONCE_ENV: &str = "SPACE_NODEMGR_ISOLATED_TEST_NONCE";
#[cfg(target_os = "linux")]
const ISOLATED_OWNER_FILE: &str = ".isolated-test-owner";

#[cfg(target_os = "linux")]
fn consume_isolated_owner<const N: usize>(
    root: &Path,
    test_name: &str,
    expected_nonce: &std::ffi::OsStr,
) -> [pplx_space_sandbox_model::SandboxId; N] {
    use std::io::Read;
    let expected_nonce = expected_nonce
        .to_str()
        .expect("isolated test ownership nonce must be valid UTF-8");
    let dir = trusted_paths::open_directory(root)
        .expect("isolated test fixture root must be a pinned directory");
    let mut file = File::from(
        openat(
            &dir,
            ISOLATED_OWNER_FILE,
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .unwrap_or_else(|error| {
            panic!(
                "refusing {ISOLATED_NONCE_ENV} without parent-created {ISOLATED_OWNER_FILE} for {test_name}: {error}"
            )
        }),
    );
    let metadata = file.metadata().expect("stat isolated test owner file");
    assert!(
        metadata.is_file() && metadata.nlink() == 1,
        "isolated test owner file must be a single-link regular file"
    );
    let mut contents = String::new();
    file.read_to_string(&mut contents)
        .expect("read isolated test owner file");
    let mut lines = contents.lines();
    let recorded_test = lines.next().expect("owner file missing test name");
    let recorded_nonce = lines.next().expect("owner file missing nonce");
    assert_eq!(
        recorded_test, test_name,
        "isolated test owner file belongs to another test"
    );
    assert_eq!(
        recorded_nonce, expected_nonce,
        "isolated test owner nonce mismatch"
    );
    let ids: Vec<pplx_space_sandbox_model::SandboxId> = lines
        .map(|line| {
            line.parse()
                .expect("owner file sandbox id must parse as SandboxId")
        })
        .collect();
    let ids: [pplx_space_sandbox_model::SandboxId; N] = ids
        .try_into()
        .unwrap_or_else(|found: Vec<_>| panic!("expected {N} sandbox ids, found {}", found.len()));
    nix::unistd::unlinkat(
        &dir,
        ISOLATED_OWNER_FILE,
        nix::unistd::UnlinkatFlags::NoRemoveDir,
    )
    .expect("consume isolated test owner file");
    ids
}

/// Run a privileged btrfs test inside its own private mount namespace (with
/// `MS_SLAVE` propagation from the parent) so concurrent tests that call
/// `unshare(CLONE_NEWNS)` cannot inherit a copy of this test's mounts and keep
/// its dm-crypt or tmpfs filesystems alive after the parent unmounts them.
///
/// The parent owns all `N` sandbox identities and the disposable workdir, pins
/// the workdir's `(dev, ino)` identity before handing it to the child, and
/// proves child ownership through a one-shot handshake file in that workdir.
/// Even if the child aborts, panics, or exceeds its timeout, the parent kills
/// and drains the child's entire process group, tears down its kernel-global
/// dm mappings under a bounded deadline, removes only the pinned workdir
/// identity, and reports any cleanup failures.
#[cfg(target_os = "linux")]
pub(crate) fn enter_isolated_btrfs_test_ids<const N: usize>(
    test_name: &str,
) -> Option<(PathBuf, [pplx_space_sandbox_model::SandboxId; N])> {
    let root = btrfs_fixture_dir()?;
    let root = root.canonicalize().unwrap_or_else(|e| {
        panic!(
            "canonicalize btrfs fixture directory {}: {e}",
            root.display()
        )
    });
    if let Some(nonce) = std::env::var_os(ISOLATED_NONCE_ENV) {
        let ids = consume_isolated_owner::<N>(&root, test_name, &nonce);
        return Some((root, ids));
    }
    run_isolated_btrfs_child::<N>(&root, test_name);
    None
}

#[cfg(target_os = "linux")]
fn run_isolated_btrfs_child<const N: usize>(root: &Path, test_name: &str) {
    use std::io::Write;
    let parent = trusted_paths::open_directory(root)
        .expect("isolated test fixture parent must be a pinned directory");
    let nonce = uuid::Uuid::now_v7();
    let ids: [pplx_space_sandbox_model::SandboxId; N] =
        std::array::from_fn(|_| pplx_space_sandbox_model::SandboxId::new());
    let workdir = tempfile::tempdir_in(root).unwrap();
    let workdir_name = workdir
        .path()
        .file_name()
        .expect("isolated workdir missing name")
        .to_owned();
    let workdir_fd = File::from(
        openat(
            &parent,
            workdir_name.as_os_str(),
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .expect("pin isolated workdir"),
    );
    let workdir_meta = workdir_fd.metadata().expect("stat pinned isolated workdir");
    let expected_identity = (workdir_meta.dev(), workdir_meta.ino());
    let mut owner_doc = format!("{test_name}\n{nonce}\n");
    for id in &ids {
        owner_doc.push_str(&id.to_string());
        owner_doc.push('\n');
    }
    let mut owner_file = File::from(
        openat(
            &workdir_fd,
            ISOLATED_OWNER_FILE,
            OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::from_bits_truncate(0o600),
        )
        .expect("create isolated test owner file"),
    );
    owner_file
        .write_all(owner_doc.as_bytes())
        .expect("write isolated test owner file");
    drop(owner_file);
    drop(workdir_fd);
    let exe = std::env::current_exe().unwrap();
    let mut command = std::process::Command::new("unshare");
    command
        .args(["--mount", "--propagation", "slave", "--"])
        .arg(exe)
        .args(["--exact", test_name, "--ignored", "--nocapture"])
        .env("SPACE_NODEMGR_TEST_BTRFS_DIR", workdir.path())
        .env_remove("SPACE_NOCOW_TEST_BTRFS_DIR")
        .env(ISOLATED_NONCE_ENV, nonce.to_string());
    let (run, mut cleanup_errors) =
        run_isolated_child(&mut command, std::time::Duration::from_secs(60), &ids);
    cleanup_errors.extend(cleanup_sandbox_dm_mappings(&ids));
    let _workdir_path = workdir.keep();
    if let Err(error) =
        crate::clone_cleanup::remove_identified_at(&parent, &workdir_name, Some(expected_identity))
    {
        cleanup_errors.push(format!("remove isolated workdir: {error}"));
    }
    let cleanup_note = if cleanup_errors.is_empty() {
        String::new()
    } else {
        format!("\ncleanup errors:\n{}", cleanup_errors.join("\n"))
    };
    let output = run.unwrap_or_else(|error| {
        panic!("isolated mount-namespace run for {test_name} failed: {error}{cleanup_note}")
    });
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "isolated mount-namespace run for {test_name} failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}{cleanup_note}",
        output.status
    );
    assert!(
        cleanup_errors.is_empty(),
        "isolated mount-namespace cleanup for {test_name} failed:{cleanup_note}"
    );
}

#[cfg(target_os = "linux")]
pub(crate) fn enter_isolated_btrfs_test(
    test_name: &str,
) -> Option<(PathBuf, pplx_space_sandbox_model::SandboxId)> {
    enter_isolated_btrfs_test_ids::<1>(test_name).map(|(root, [id])| (root, id))
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root, loop/dm-crypt and an explicitly supplied disposable btrfs fixture directory"]
async fn pinned_devices_survive_replacement_and_encrypted_reopen() {
    use crate::{encrypted_volume, rootfs_dmcrypt};
    let Some((root, sandbox_id)) = enter_isolated_btrfs_test(
        "device_backing::tests::pinned_devices_survive_replacement_and_encrypted_reopen",
    ) else {
        return;
    };
    let temp = tempfile::tempdir_in(root).unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = root.join("pinned");
    let backing = Backing::create(&path).unwrap();
    backing.resize(8 * 1024 * 1024).unwrap();
    backing.file.write_all_at(b"original", 0).unwrap();
    std::fs::rename(&path, root.join("original")).unwrap();
    std::fs::write(&path, b"replacement").unwrap();
    let device = LoopDevice::attach(&backing, true).unwrap();
    assert!(matches_loop(device.path(), &backing.file).unwrap());
    let replacement = Backing::open(&path, false).unwrap().unwrap();
    assert!(!matches_loop(device.path(), &replacement.file).unwrap());
    let mut bytes = [0; 8];
    File::open(device.path())
        .unwrap()
        .read_exact_at(&mut bytes, 0)
        .unwrap();
    assert_eq!(&bytes, b"original");
    drop(device);

    let origin = root.join("rootfs.ext4");
    let origin_file = Backing::create(&origin).unwrap();
    origin_file.resize(16 * 1024 * 1024).unwrap();
    let cow_dir = root.join("cow-dir");
    std::fs::create_dir(&cow_dir).unwrap();
    let cow = cow_dir.join("cow.luks");
    let dek = zeroize::Zeroizing::new(vec![42; 32]);
    // A refused fresh setup must leave no canonical COW: existence selects
    // reopen, not initialize, on every later prepare. Use a tiny task-owned
    // filesystem rather than filling the host cache to exercise real low-space
    // admission, then retry the same name on the underlying btrfs filesystem.
    {
        struct SmallFilesystem(PathBuf);
        impl Drop for SmallFilesystem {
            fn drop(&mut self) {
                nix::mount::umount(&self.0).expect("unmount disposable low-space fixture");
            }
        }
        nix::mount::mount(
            Some("tmpfs"),
            &cow_dir,
            Some("tmpfs"),
            nix::mount::MsFlags::MS_NOSUID | nix::mount::MsFlags::MS_NODEV,
            Some("size=64m"),
        )
        .unwrap();
        let mounted = SmallFilesystem(cow_dir.clone());
        let result = rootfs_dmcrypt::prepare(rootfs_dmcrypt::PrepareParams {
            sandbox_id,
            origin_path: origin.clone(),
            cow_path: cow.clone(),
            restore_cow_source: None,
            rootfs_size_bytes: 0,
            dek: &dek,
        })
        .await;
        let cow_exists = cow.try_exists().unwrap();
        drop(mounted);
        assert!(
            matches!(result, Err(DmCryptError::InsufficientDisk(_))),
            "{result:?}"
        );
        assert!(!cow_exists, "low-space rejection stranded the fresh COW");
    }
    for restore in [false, true] {
        let prepared = rootfs_dmcrypt::prepare(rootfs_dmcrypt::PrepareParams {
            sandbox_id,
            origin_path: origin.clone(),
            cow_path: cow.clone(),
            restore_cow_source: None,
            rootfs_size_bytes: 0,
            dek: &dek,
        })
        .await
        .unwrap();
        let composite = File::options()
            .read(true)
            .write(true)
            .open(&prepared.mapper_path)
            .unwrap();
        if restore {
            composite.read_exact_at(&mut bytes, 4096).unwrap();
            assert_eq!(&bytes, b"survives");
        } else {
            composite.write_all_at(b"survives", 4096).unwrap();
            composite.sync_all().unwrap();
        }
        drop(composite);
        // Re-entry validates the composite's actual origin without replacing it.
        rootfs_dmcrypt::prepare(rootfs_dmcrypt::PrepareParams {
            sandbox_id,
            origin_path: origin.clone(),
            cow_path: cow.clone(),
            restore_cow_source: None,
            rootfs_size_bytes: 0,
            dek: &dek,
        })
        .await
        .unwrap();
        rootfs_dmcrypt::release(&sandbox_id, &origin).await.unwrap();
    }
    let invalid = root.join("invalid.luks");
    std::fs::write(&invalid, b"unformatted retained data").unwrap();
    rootfs_dmcrypt::prepare(rootfs_dmcrypt::PrepareParams {
        sandbox_id,
        origin_path: origin.clone(),
        cow_path: invalid.clone(),
        restore_cow_source: None,
        rootfs_size_bytes: 0,
        dek: &dek,
    })
    .await
    .unwrap_err();
    assert_eq!(
        std::fs::read(&invalid).unwrap(),
        b"unformatted retained data"
    );

    let volume_backing = root.join("snapshot.luks");
    let mount = root.join("snapshot-vol");
    for fresh in [true, false] {
        encrypted_volume::prepare(encrypted_volume::PrepareParams {
            sandbox_id,
            volume_name: "test".into(),
            backing_path: volume_backing.clone(),
            restore_source: None,
            mount_dir: mount.clone(),
            size_bytes: 1,
            dek: &dek,
            fresh,
        })
        .await
        .unwrap();
        if fresh {
            std::fs::write(mount.join("memory"), b"encrypted snapshot").unwrap();
        } else {
            assert_eq!(
                std::fs::read(mount.join("memory")).unwrap(),
                b"encrypted snapshot"
            );
        }
        encrypted_volume::release(&sandbox_id, "test", &volume_backing, &mount)
            .await
            .unwrap();
    }
}

#[test]
fn direct_loop_io_pairs_the_flag_with_a_4k_block() {
    // The kernel keeps a loop device buffered unless its block size covers
    // the backing filesystem's 4 KiB block, so the flag alone is a no-op.
    assert_eq!(
        (LoopIo::Direct.flags(), LoopIo::Direct.block_size()),
        (LO_FLAGS_DIRECT_IO, 4096)
    );
    assert_eq!(
        (LoopIo::Buffered.flags(), LoopIo::Buffered.block_size()),
        (0, 0)
    );
}
