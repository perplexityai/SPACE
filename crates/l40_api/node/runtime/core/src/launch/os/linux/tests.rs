use super::{JailerArgs, direct_jailer_command, firecracker_api_socket_path, jailer_args};
use crate::cgroup::CgroupLimits;
use crate::launch::{
    ProcessHandle, ProcessOwnership, sandbox_ownership, signal_if_owned, signal_process,
    signal_raw_process,
};
use std::os::unix::process::ExitStatusExt;

/// Copies an executable into place without this process ever holding a
/// writable descriptor to it. libtest runs tests on many threads, and a
/// sibling test that forks inherits any such descriptor until its child
/// execs; exec of a file still open for writing anywhere fails with ETXTBSY
/// ("Text file busy"). `cp` writes the file in its own process, which has
/// exited before this returns.
fn copy_executable(from: &std::path::Path, to: &std::path::Path) {
    let status = std::process::Command::new("cp")
        .arg("--")
        .arg(from)
        .arg(to)
        .status()
        .expect("run cp");
    assert!(status.success(), "cp to {} failed: {status}", to.display());
}

/// Writes an executable script the same way: staged under another name,
/// then copied into place by `cp`. `chmod` opens no descriptor.
fn write_executable_script(path: &std::path::Path, contents: &str) {
    use std::os::unix::fs::PermissionsExt;
    let staged = tempfile::NamedTempFile::new().expect("stage script");
    std::fs::write(staged.path(), contents).expect("write staged script");
    copy_executable(staged.path(), path);
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("chmod script");
}

struct KillAndReapChild(std::process::Child);

impl Drop for KillAndReapChild {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        if let Err(error) = self.0.kill() {
            tracing::warn!(%error, "failed to kill test child during cleanup");
        }
        if let Err(error) = self.0.wait() {
            tracing::warn!(%error, "failed to reap test child during cleanup");
        }
    }
}

#[test]
fn sandbox_signal_preserves_foreign_process_and_skips_reaped_owner() {
    use std::io::Read;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::process::{Command, Stdio};
    use std::time::Duration;

    let sandbox = "019dff0a-611d-7811-ab02-60469a5e65ec";
    let (mut ready, child_ready) = UnixStream::pair().unwrap();
    ready
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    // spawn() may return before /proc exposes the new argv. The child must
    // acknowledge startup before ownership inspection, then block on stdin.
    let mut child = KillAndReapChild(
        Command::new("sh")
            .args(["-c", "printf r; read ignored", sandbox])
            .stdin(Stdio::piped())
            .stdout(Stdio::from(OwnedFd::from(child_ready)))
            .spawn()
            .unwrap(),
    );
    let mut ack = [0];
    ready.read_exact(&mut ack).unwrap();
    assert_eq!(ack, *b"r");
    let handle = ProcessHandle::open(child.0.id()).unwrap();
    assert!(!signal_if_owned(&handle, "foreign-sandbox", libc::SIGKILL).unwrap());
    assert!(child.0.try_wait().unwrap().is_none());
    assert!(signal_if_owned(&handle, sandbox, libc::SIGTERM).unwrap());
    assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGTERM));
    assert_eq!(
        sandbox_ownership(&handle, "anything").unwrap(),
        ProcessOwnership::Gone,
    );
    assert!(!signal_if_owned(&handle, sandbox, libc::SIGKILL).unwrap());
}

#[test]
fn signal_number_checks_match_process_signal() {
    use pplx_space_guest_process::ProcessSignal;

    // The handle pins a child that is already reaped, so no signal the check
    // lets through can reach any process.
    let mut child = KillAndReapChild(
        std::process::Command::new("sleep")
            .arg("10")
            .spawn()
            .unwrap(),
    );
    let handle = ProcessHandle::open(child.0.id()).unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    for signal in (-1..=65).chain([i32::MIN, i32::MAX]) {
        let expected = ProcessSignal::try_from_i32(signal)
            .map(|_| ())
            .map_err(|error| format!("invalid process signal: {error}"));
        let actual = handle
            .signal(signal)
            .map(|_| ())
            .map_err(|error| error.to_string());
        assert_eq!(actual, expected, "signal {signal}");
    }

    // The free functions get rejected values only, aimed at a child this test
    // owns.
    let child = KillAndReapChild(
        std::process::Command::new("sleep")
            .arg("10")
            .spawn()
            .unwrap(),
    );
    let pid = child.0.id();
    for signal in [0, -1, 65] {
        let expected = ProcessSignal::try_from_i32(signal).unwrap_err().to_string();
        assert_eq!(signal_process(pid, signal), Err(expected.clone()));
        assert_eq!(signal_raw_process(pid.cast_signed(), signal), Err(expected));
    }
}

#[test]
fn jailer_args_keep_existing_launch_contract() {
    let args = jailer_args(JailerArgs {
        sandbox_id: "019dff0a-611d-7811-ab02-60469a5e65ec",
        firecracker_bin: "/space/bin/firecracker",
        chroot_base_dir: "/space/cache/firecracker/jails",
        ns_path: "/var/run/netns/sns-test",
        uid: 200000,
        gid: 200000,
        fc_config_path: "/vm-config.json",
        fc_log_path: "/fc.log",
        fc_metrics_path: "",
        cgroup_limits: &CgroupLimits::default(),
        daemonize: true,
    });

    assert!(
        args.windows(2).any(
            |window| window[0] == "--id" && window[1] == "019dff0a-611d-7811-ab02-60469a5e65ec"
        )
    );
    assert!(
        args.windows(2)
            .any(|window| window[0] == "--exec-file" && window[1] == "/space/bin/firecracker")
    );
    assert!(args.iter().any(|arg| arg == "--daemonize"));
    assert!(
        args.windows(2)
            .any(|window| window[0] == "--config-file" && window[1] == "/vm-config.json")
    );
    assert!(
        args.windows(2)
            .any(|window| window[0] == "--api-sock" && window[1] == "firecracker.sock")
    );

    let console_capture_args = jailer_args(JailerArgs {
        sandbox_id: "019dff0a-611d-7811-ab02-60469a5e65ec",
        firecracker_bin: "/space/bin/firecracker",
        chroot_base_dir: "/space/cache/firecracker/jails",
        ns_path: "/var/run/netns/sns-test",
        uid: 200000,
        gid: 200000,
        fc_config_path: "/vm-config.json",
        fc_log_path: "/fc.log",
        fc_metrics_path: "",
        cgroup_limits: &CgroupLimits::default(),
        daemonize: false,
    });
    assert!(!console_capture_args.iter().any(|arg| arg == "--daemonize"));
    // An unset weight must leave the jailer's cgroup at the kernel default.
    assert!(!args.iter().any(|arg| arg.starts_with("cpu.weight=")));
}

#[test]
fn jailer_args_carry_opt_in_cpu_weight_before_the_firecracker_args() {
    let limits = CgroupLimits::default().with_cpu_weight(Some(800));
    let args = jailer_args(JailerArgs {
        sandbox_id: "019dff0a-611d-7811-ab02-60469a5e65ec",
        firecracker_bin: "/space/bin/firecracker",
        chroot_base_dir: "/space/cache/firecracker/jails",
        ns_path: "/var/run/netns/sns-test",
        uid: 200000,
        gid: 200000,
        fc_config_path: "/vm-config.json",
        fc_log_path: "/fc.log",
        fc_metrics_path: "",
        cgroup_limits: &limits,
        daemonize: true,
    });
    let separator = args.iter().position(|arg| arg == "--").unwrap();
    let jailer = &args[..separator];
    assert!(
        jailer
            .windows(2)
            .any(|window| window[0] == "--cgroup" && window[1] == "cpu.weight=800")
    );
}

#[test]
fn direct_jailer_command_runs_jailer_without_systemd_wrapper() {
    let args = vec!["--id".to_string(), "sandbox-a".to_string()];
    let command = direct_jailer_command(
        crate::launch::JailerExecutable::LegacyPath("/space/bin/jailer"),
        &args,
    )
    .unwrap();
    let rendered: Vec<_> = command
        .get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();

    assert_eq!(command.get_program().to_string_lossy(), "/space/bin/jailer");
    assert_eq!(rendered, args);
}

#[test]
fn direct_jailer_preserves_runtime_supervisor_scheduling_priority() {
    let parent_nice = rustix::process::getpriority_process(None).expect("read parent priority");
    let cat_path = if std::path::Path::new("/bin/cat").exists() {
        "/bin/cat"
    } else {
        "/usr/bin/cat"
    };
    let mut command = direct_jailer_command(
        crate::launch::JailerExecutable::LegacyPath(cat_path),
        &["/proc/self/stat".to_string()],
    )
    .unwrap();
    let output = command.output().expect("read spawned process stat");
    assert!(output.status.success());
    let stat = String::from_utf8(output.stdout).expect("proc stat is utf8");
    let child_nice: i32 = stat
        .split_ascii_whitespace()
        .nth(18)
        .expect("proc stat exposes nice field")
        .parse()
        .expect("nice field is numeric");

    assert_eq!(
        child_nice, parent_nice,
        "direct jailer should not lower Firecracker CPU scheduling priority"
    );
}

#[test]
fn direct_jailer_is_preferred_for_oom_kill() {
    let cat_path = if std::path::Path::new("/bin/cat").exists() {
        "/bin/cat"
    } else {
        "/usr/bin/cat"
    };
    let output = direct_jailer_command(
        crate::launch::JailerExecutable::LegacyPath(cat_path),
        &["/proc/self/oom_score_adj".to_string()],
    )
    .unwrap()
    .output()
    .expect("read spawned process oom_score_adj");

    assert!(output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "1000");
}

#[test]
fn firecracker_api_socket_path_points_inside_jail_root() {
    let socket_path = firecracker_api_socket_path("/space/cache/firecracker/jails", "sandbox-a");

    assert_eq!(
        socket_path,
        "/space/cache/firecracker/jails/firecracker/sandbox-a/root/firecracker.sock"
    );
}

#[test]
fn sidecar_exec_preserves_pid_arguments_and_explicit_environment() {
    const CHILD: &str = "SPACE_TEST_SIDECAR_EXEC_CHILD";
    const VALUE: &str = "SPACE_TEST_SIDECAR_EXEC_VALUE";
    if let Ok(mode) = std::env::var(CHILD) {
        use nix::sys::signal::{SigSet, SigmaskHow, Signal, pthread_sigmask};
        use std::ffi::CString;
        let mut blocked = SigSet::empty();
        blocked.add(Signal::SIGUSR1);
        pthread_sigmask(SigmaskHow::SIG_BLOCK, Some(&blocked), None).unwrap();
        let args: &[&str] = if mode == "mask" {
            // Inspect the exec target directly: a shell can reset its own mask.
            &["/bin/cat", "/proc/self/status"]
        } else {
            &[
                "/bin/sh",
                "-c",
                "printf 'RESULT:%s:%s:%s' \"$SPACE_TEST_SIDECAR_EXEC_VALUE\" \"$1\" \"$$\"; kill -PIPE $$",
                "sidecar",
                "argument with spaces",
            ]
        };
        let launch = super::PreparedSidecarLaunch {
            program: CString::new(args[0]).unwrap(),
            args: args.iter().map(|arg| CString::new(*arg).unwrap()).collect(),
            env: vec![(
                CString::new(VALUE).unwrap(),
                CString::new("explicit value").unwrap(),
            )],
        };
        launch.exec().unwrap();
        unreachable!("successful exec never returns");
    }
    for mode in ["shell", "mask"] {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "launch::os::linux::tests::sidecar_exec_preserves_pid_arguments_and_explicit_environment", "--nocapture"])
            .env(CHILD, mode)
            .env(VALUE, "inherited value");
        let (pid, output) =
            pplx_space_test_env::run_command(&mut command, std::time::Duration::from_secs(10))
                .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        if mode == "shell" {
            assert_eq!(output.status.signal(), Some(libc::SIGPIPE));
            assert!(
                stdout.contains(&format!("RESULT:explicit value:argument with spaces:{pid}")),
                "{stdout}"
            );
        } else {
            assert!(output.status.success());
            let mask = stdout
                .lines()
                .find_map(|line| line.strip_prefix("SigBlk:"))
                .unwrap()
                .trim();
            let mask = u64::from_str_radix(mask, 16).unwrap();
            assert_ne!(mask & (1 << (libc::SIGUSR1 - 1)), 0, "{stdout}");
        }
    }
}

#[test]
fn jailer_execution_uses_the_opened_inode_after_path_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("jailer");
    copy_executable(std::path::Path::new("/bin/true"), &path);
    let pinned = std::fs::File::open(&path).unwrap();
    let mut command = std::process::Command::new(&path);
    command.env_clear();
    super::bind_jailer_descriptor(&mut command, pinned, path.to_str().unwrap(), &[]).unwrap();
    std::fs::rename(&path, directory.path().join("original")).unwrap();
    copy_executable(std::path::Path::new("/bin/false"), &path);
    assert!(command.status().unwrap().success());
    assert!(
        !std::process::Command::new(&path)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn jailer_timeout_reports_its_output_without_waiting_for_its_descendants() {
    use std::time::{Duration, Instant};

    /// Kills the background process the fake jailer leaves holding its pipes.
    struct KillRecordedPid(std::path::PathBuf);
    impl Drop for KillRecordedPid {
        fn drop(&mut self) {
            let Ok(pid) = std::fs::read_to_string(&self.0) else {
                return;
            };
            if let Ok(pid) = pid.trim().parse() {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let jailer = directory.path().join("jailer");
    let background_pid = directory.path().join("background.pid");
    // Dropped at the end of the test, after the elapsed-time check, and
    // before the temporary directory.
    let _background = KillRecordedPid(background_pid.clone());
    // More stdout than the reported tail, then a stage that never finishes,
    // with a background process still holding both pipes open.
    write_executable_script(
        &jailer,
        &format!(
            "#!/bin/sh\n\
             printf '%03000d\\n' 0\n\
             echo first-stage-done\n\
             echo second-stage-waiting >&2\n\
             sleep 10 &\n\
             echo $! > '{}'\n\
             exec sleep 10\n",
            background_pid.display()
        ),
    );

    let started = Instant::now();
    let error = super::run_jailer_command(
        "sandbox-a",
        crate::launch::JailerExecutable::LegacyPath(jailer.to_str().unwrap()),
        "",
        &[],
        Duration::from_millis(300),
    )
    .unwrap_err();

    assert!(started.elapsed() < Duration::from_secs(5), "{error}");
    assert!(
        error.starts_with("jailer for sandbox-a timed out after "),
        "{error}"
    );
    assert!(error.contains("(limit 300ms)"), "{error}");
    assert!(error.contains("first-stage-done"), "{error}");
    assert!(error.contains("second-stage-waiting"), "{error}");
    assert!(
        error.len() < 2 * super::JAILER_OUTPUT_TAIL_BYTES + 200,
        "output tail is unbounded: {} bytes",
        error.len()
    );
}

#[test]
fn launcher_keeps_an_inherited_socket_instead_of_binding_its_address() {
    use std::os::fd::AsRawFd;
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let cfg = super::PreExecSocket {
        bind_addr: socket.local_addr().unwrap(),
        tcp: false,
        transparent: false,
        recvorigdstaddr: false,
        fd_arg: "--udp-fd".to_string(),
        inherited_fd: Some(socket.as_raw_fd()),
    };
    // The address is in use, so binding it again would fail.
    assert_eq!(super::pre_exec_socket_fd(&cfg).unwrap(), socket.as_raw_fd());
    let flags = nix::fcntl::fcntl(&socket, nix::fcntl::FcntlArg::F_GETFD).unwrap();
    assert_eq!(
        flags & libc::FD_CLOEXEC,
        0,
        "the sidecar keeps the socket across exec"
    );
}

#[test]
fn firecracker_chroot_log_path_resolves_inside_jail_root() {
    let jails = "/space/cache/firecracker/jails";
    assert_eq!(
        super::firecracker_chroot_log_path(jails, "sandbox-a", "/fc.log"),
        Some(std::path::PathBuf::from(
            "/space/cache/firecracker/jails/firecracker/sandbox-a/root/fc.log"
        ))
    );
    assert_eq!(
        super::firecracker_chroot_log_path(jails, "sandbox-a", ""),
        None
    );
    assert_eq!(
        super::firecracker_chroot_log_path(jails, "sandbox-a", "/"),
        None
    );
    assert_eq!(
        super::firecracker_chroot_log_path(jails, "sandbox-a", "/foo/../bar"),
        None,
        "a traversal must not escape the jail root"
    );
}

/// Firecracker can exit before it is ready and before sandbox-manager
/// attaches; its log FIFO must still yield the lines that explain why.
#[test]
fn launch_log_keeps_a_fifo_readable_after_firecracker_exits() {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("fc-log.fifo");
    nix::unistd::mkfifo(
        &fifo,
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
    )
    .unwrap();
    let log = super::LaunchLog::open(fifo.clone()).unwrap();
    assert_eq!(log.tail(super::FIRECRACKER_DIAG_TAIL_BYTES), None);
    // Firecracker opens both ends, writes its error and exits.
    let mut firecracker = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .unwrap();
    let old = "A".repeat(super::FIRECRACKER_DIAG_TAIL_BYTES);
    write!(firecracker, "{old}\nERROR: kvm init failed\n").unwrap();
    drop(firecracker);
    let tail = log.tail(super::FIRECRACKER_DIAG_TAIL_BYTES).unwrap();
    assert!(tail.ends_with("ERROR: kvm init failed"));
    assert!(tail.len() < super::FIRECRACKER_DIAG_TAIL_BYTES);
    // A symlinked directory leads to another jail's log, never read.
    let other = dir.path().join("other");
    std::os::unix::fs::symlink(dir.path(), &other).unwrap();
    std::fs::write(dir.path().join("fc.log"), "ERROR: other jail\n").unwrap();
    for name in ["fc-log.fifo", "fc.log"] {
        assert!(super::LaunchLog::open(other.join(name)).is_none());
    }
    // A regular file is still read by path at failure time.
    let file = dir.path().join("fc.log");
    let log = super::LaunchLog::open(file.clone()).unwrap();
    std::fs::write(&file, "ERROR: late\n").unwrap();
    assert_eq!(
        log.tail(super::FIRECRACKER_DIAG_TAIL_BYTES).as_deref(),
        Some("ERROR: late")
    );
}

#[test]
fn read_bounded_file_tail_handles_missing_small_and_large_files() {
    let dir = tempfile::tempdir().unwrap();

    let missing = dir.path().join("missing.log");
    assert_eq!(
        super::read_bounded_file_tail(&missing, super::FIRECRACKER_DIAG_TAIL_BYTES),
        None
    );

    let empty = dir.path().join("empty.log");
    std::fs::write(&empty, "   \n\t  ").unwrap();
    assert_eq!(
        super::read_bounded_file_tail(&empty, super::FIRECRACKER_DIAG_TAIL_BYTES),
        None
    );

    let small = dir.path().join("small.log");
    std::fs::write(&small, "  ERROR: kvm init failed\n").unwrap();
    assert_eq!(
        super::read_bounded_file_tail(&small, super::FIRECRACKER_DIAG_TAIL_BYTES).as_deref(),
        Some("ERROR: kvm init failed")
    );

    let symlink = dir.path().join("symlink.log");
    std::os::unix::fs::symlink(&small, &symlink).unwrap();
    assert_eq!(
        super::read_bounded_file_tail(&symlink, super::FIRECRACKER_DIAG_TAIL_BYTES),
        None
    );

    let fifo = dir.path().join("fifo.log");
    nix::unistd::mkfifo(
        &fifo,
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
    )
    .unwrap();
    assert_eq!(
        super::read_bounded_file_tail(&fifo, super::FIRECRACKER_DIAG_TAIL_BYTES),
        None
    );

    let large = dir.path().join("large.log");
    let prefix = "A".repeat(super::FIRECRACKER_DIAG_TAIL_BYTES + 512);
    let suffix = "TAIL-MARKER-END";
    std::fs::write(&large, format!("{prefix}{suffix}\n")).unwrap();
    let tail = super::read_bounded_file_tail(&large, super::FIRECRACKER_DIAG_TAIL_BYTES).unwrap();
    assert!(tail.ends_with(suffix));
    assert_eq!(
        tail.len(),
        super::FIRECRACKER_DIAG_TAIL_BYTES - 1,
        "trailing newline is trimmed from the 4096-byte tail"
    );
}
