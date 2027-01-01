use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, IntoRawFd};
use std::time::{Duration, Instant};

use nix::fcntl::{FcntlArg, FdFlag, fcntl};
use nix::sys::resource::{Resource, setrlimit as nix_setrlimit};
use pplx_space_pidfd_process::validate_process_pid;
use serde::{Deserialize, Serialize};

const FIRECRACKER_READINESS_POLL: Duration = Duration::from_millis(5);
const FIRECRACKER_LAUNCH_READINESS_POLL: Duration = Duration::from_millis(1);
const FIRECRACKER_READINESS_TIMEOUT: Duration = Duration::from_secs(5);
/// How much of each output stream a timed-out jailer left behind to report.
const JAILER_OUTPUT_TAIL_BYTES: usize = 1024;
/// How much of Firecracker's log to capture on launch failure.
const FIRECRACKER_DIAG_TAIL_BYTES: usize = 4096;

fn read_firecracker_pidfile(pid_file: &str) -> Option<String> {
    std::fs::read_to_string(pid_file)
        .ok()
        .filter(|contents| !contents.trim().is_empty())
}

fn wait_for_firecracker_pid(sandbox_id: &str, pid_file: &str) -> Result<String, String> {
    let started = Instant::now();
    let mut attempts = 0u32;

    loop {
        attempts = attempts.saturating_add(1);

        if let Some(pid_str) = read_firecracker_pidfile(pid_file) {
            tracing::debug!(
                sandbox_id,
                strategy = "pidfile",
                poll_interval_ms = FIRECRACKER_LAUNCH_READINESS_POLL.as_millis() as u64,
                attempts,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "firecracker pidfile observed"
            );
            return Ok(pid_str);
        }

        if started.elapsed() >= FIRECRACKER_READINESS_TIMEOUT {
            return Err(format!(
                "jailer pidfile {pid_file} not found after {}ms",
                FIRECRACKER_READINESS_TIMEOUT.as_millis()
            ));
        }

        std::thread::sleep(FIRECRACKER_LAUNCH_READINESS_POLL);
    }
}

/// Return true only if the current process at `pid` still appears to belong to `sandbox_id`.
///
/// This is intentionally checked immediately before signaling long-lived sandbox
/// processes. PIDs can be reaped and reused between a liveness check and a later
/// kill, so callers must not rely on an earlier ownership check.
pub fn pid_belongs_to_sandbox(pid: u32, sandbox_id: &str) -> bool {
    let cgroup_path = format!("/proc/{pid}/cgroup");
    if std::fs::read_to_string(&cgroup_path)
        .map(|contents| contents.contains(sandbox_id))
        .unwrap_or(false)
    {
        return true;
    }

    let cmdline_path = format!("/proc/{pid}/cmdline");
    std::fs::read(&cmdline_path)
        .map(|contents| {
            contents
                .split(|byte| *byte == 0)
                .any(|part| part == sandbox_id.as_bytes())
        })
        .unwrap_or(false)
}

/// Socket to create in the child process before dropping privileges.
/// Used for TPROXY sockets that require `CAP_NET_ADMIN` (IP_TRANSPARENT).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PreExecSocket {
    /// Address to bind (e.g., "0.0.0.0:15001")
    pub bind_addr: SocketAddr,
    /// TCP (true) or UDP (false)
    pub tcp: bool,
    /// Set IP_TRANSPARENT (required for TPROXY)
    pub transparent: bool,
    /// Set IP_RECVORIGDSTADDR (for recovering original destination)
    pub recvorigdstaddr: bool,
    /// CLI arg name to pass the FD number (e.g., "--tcp-fd")
    pub fd_arg: String,
    /// An already-bound socket the launcher inherited for this entry, used
    /// instead of binding a fresh one. A replacement takes over its
    /// predecessor's socket this way, so what is queued on it while neither
    /// process reads it is delivered rather than dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited_fd: Option<i32>,
}

#[derive(Deserialize, Serialize)]
pub struct SidecarLauncherConfig {
    pub ns_path: String,
    pub program: String,
    pub args: Vec<String>,
    pub env: std::collections::HashMap<String, String>,
    pub uid: u32,
    pub gid: u32,
    pub cgroup_path: String,
    pub pre_exec_sockets: Vec<PreExecSocket>,
    pub grant_cap_net_admin: bool,
}

pub struct PreparedSidecarLaunch {
    program: std::ffi::CString,
    args: Vec<std::ffi::CString>,
    env: Vec<(std::ffi::CString, std::ffi::CString)>,
}

pub struct JailerLaunch<'a> {
    pub sandbox_id: &'a str,
    pub jailer: crate::launch::JailerExecutable<'a>,
    pub firecracker_bin: &'a str,
    pub chroot_base_dir: &'a str,
    pub ns_path: &'a str,
    pub uid: u32,
    pub gid: u32,
    pub fc_config_path: &'a str,
    pub fc_log_path: &'a str,
    pub fc_metrics_path: &'a str,
    pub fc_console_path: &'a str,
    pub cgroup_limits: &'a crate::cgroup::CgroupLimits,
    /// How long the jailer may run before it is killed and the launch fails.
    pub jailer_start_timeout: Duration,
}

fn clear_cloexec(fd: impl AsFd) -> Result<(), String> {
    let flags = FdFlag::from_bits_retain(
        fcntl(fd.as_fd(), FcntlArg::F_GETFD)
            .map_err(|error| format!("fcntl F_GETFD failed: {error}"))?,
    );
    fcntl(
        fd.as_fd(),
        FcntlArg::F_SETFD(flags.difference(FdFlag::FD_CLOEXEC)),
    )
    .map_err(|error| format!("fcntl F_SETFD failed: {error}"))?;
    Ok(())
}

/// Prepare the current process to become a sandbox sidecar.
///
/// `pre_exec_sockets`: Sockets to create after entering the namespace but before
/// dropping privileges. Their FD numbers are appended to args as `--{fd_arg} <fd>`.
/// This allows creating TPROXY sockets (which need CAP_NET_ADMIN) while the child
/// is still root, then dropping to an unprivileged UID before exec.
///
/// This function makes irreversible process-wide changes and must run only in
/// the dedicated, single-threaded launcher process.
pub fn prepare_sidecar_launch(
    config: SidecarLauncherConfig,
) -> Result<PreparedSidecarLaunch, String> {
    let SidecarLauncherConfig {
        ns_path,
        program,
        args,
        env,
        uid,
        gid,
        cgroup_path,
        pre_exec_sockets,
        grant_cap_net_admin,
    } = config;

    use nix::unistd::{Gid, Uid};
    use std::ffi::CString;

    super::validate_sidecar_launch_strings(&program, &args, &env)?;
    let ns_file = std::fs::File::open(&ns_path)
        .map_err(|e| format!("failed to open namespace {ns_path}: {e}"))?;
    let c_program =
        CString::new(program.as_str()).map_err(|e| format!("invalid program path: {e}"))?;
    let mut full_args: Vec<String> = std::iter::once(program.clone()).chain(args).collect();
    let c_env: Vec<(CString, CString)> = env
        .into_iter()
        .map(|(key, value)| {
            Ok((
                CString::new(key).map_err(|e| format!("invalid env key: {e}"))?,
                CString::new(value).map_err(|e| format!("invalid env value: {e}"))?,
            ))
        })
        .collect::<Result<_, String>>()?;

    nix::sched::setns(&ns_file, nix::sched::CloneFlags::CLONE_NEWNET)
        .map_err(|e| format!("setns failed: {e}"))?;
    drop(ns_file);

    crate::cgroup::join_cgroup(&cgroup_path)?;

    for sock_cfg in &pre_exec_sockets {
        let fd = pre_exec_socket_fd(sock_cfg)
            .map_err(|e| format!("sidecar socket creation failed: {e}"))?;
        full_args.push(sock_cfg.fd_arg.clone());
        full_args.push(fd.to_string());
    }

    let c_args = full_args
        .into_iter()
        .map(CString::new)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("sidecar argument contains NUL byte: {error}"))?;

    if grant_cap_net_admin {
        nix::sys::prctl::set_keepcaps(true)
            .map_err(|error| format!("PR_SET_KEEPCAPS failed: {error}"))?;
    }

    // Before setuid: an unprivileged, non-dumpable process cannot open its own
    // /proc/self/oom_score_adj.
    pplx_space_host_linux::prefer_for_oom_kill()
        .map_err(|error| format!("set oom_score_adj failed: {error}"))?;
    nix::unistd::setgroups(&[]).map_err(|e| format!("setgroups([]) failed: {e}"))?;
    nix::unistd::setgid(Gid::from_raw(gid)).map_err(|e| format!("setgid failed: {e}"))?;
    nix::unistd::setuid(Uid::from_raw(uid)).map_err(|e| format!("setuid failed: {e}"))?;

    if grant_cap_net_admin {
        grant_ambient_cap_net_admin()?;
    }
    apply_child_hardening()?;

    Ok(PreparedSidecarLaunch {
        program: c_program,
        args: c_args,
        env: c_env,
    })
}

impl PreparedSidecarLaunch {
    /// Replace the launcher with the target sidecar. Returns only when exec fails.
    /// `Command::exec` gives the sidecar the default SIGPIPE disposition rather
    /// than inheriting the Rust launcher's ignored SIGPIPE. The signal mask stays
    /// unchanged, as with execvp.
    pub fn exec(self) -> Result<(), String> {
        use std::os::unix::{ffi::OsStrExt, process::CommandExt};
        let mut command =
            std::process::Command::new(std::ffi::OsStr::from_bytes(self.program.as_bytes()));
        command.args(
            self.args
                .iter()
                .skip(1)
                .map(|arg| std::ffi::OsStr::from_bytes(arg.as_bytes())),
        );
        command.envs(self.env.iter().map(|(key, value)| {
            (
                std::ffi::OsStr::from_bytes(key.as_bytes()),
                std::ffi::OsStr::from_bytes(value.as_bytes()),
            )
        }));
        Err(format!("exec sidecar failed: {}", command.exec()))
    }
}

fn apply_child_hardening() -> Result<(), String> {
    set_child_rlimit("RLIMIT_CORE", Resource::RLIMIT_CORE, 0, 0)?;
    set_child_rlimit(
        "RLIMIT_NOFILE",
        Resource::RLIMIT_NOFILE,
        pplx_space_host_layout::SANDBOX_PROCESS_NOFILE_LIMIT,
        pplx_space_host_layout::SANDBOX_PROCESS_NOFILE_LIMIT,
    )?;
    set_child_rlimit("RLIMIT_NPROC", Resource::RLIMIT_NPROC, 512, 512)?;

    nix::sys::prctl::set_no_new_privs()
        .map_err(|error| format!("prctl PR_SET_NO_NEW_PRIVS failed: {error}"))?;

    Ok(())
}

fn set_child_rlimit(
    resource_name: &'static str,
    resource: Resource,
    soft: libc::rlim_t,
    hard: libc::rlim_t,
) -> Result<(), String> {
    nix_setrlimit(resource, soft, hard)
        .map_err(|error| format!("setrlimit({resource_name}) failed: {error}"))
}

/// Grant CAP_NET_ADMIN + CAP_NET_BIND_SERVICE as ambient capabilities.
/// Called after setuid — PR_SET_KEEPCAPS preserved capabilities in the permitted set.
/// CAP_NET_ADMIN: required for IP_TRANSPARENT setsockopt
/// CAP_NET_BIND_SERVICE: required for binding to privileged ports (e.g., 53 for DNS response sockets)
fn grant_ambient_cap_net_admin() -> Result<(), String> {
    use rustix::thread::CapabilitySet;
    let cap_bits = CapabilitySet::NET_ADMIN | CapabilitySet::NET_BIND_SERVICE;
    let mut sets =
        rustix::thread::capabilities(None).map_err(|error| format!("capget failed: {error}"))?;
    sets.effective |= cap_bits;
    sets.permitted |= cap_bits;
    sets.inheritable |= cap_bits;
    rustix::thread::set_capabilities(None, sets)
        .map_err(|error| format!("capset failed: {error}"))?;
    for cap in [CapabilitySet::NET_ADMIN, CapabilitySet::NET_BIND_SERVICE] {
        rustix::thread::configure_capability_in_ambient_set(cap, true)
            .map_err(|error| format!("raise ambient capability {cap:?}: {error}"))?;
    }
    Ok(())
}

/// The descriptor the sidecar receives for `cfg`: its inherited socket when
/// it has one, otherwise a freshly bound one.
/// Called in the child process after setns() but before setuid().
fn pre_exec_socket_fd(cfg: &PreExecSocket) -> Result<i32, String> {
    match cfg.inherited_fd {
        Some(fd) => adopt_inherited_socket(fd, cfg),
        None => create_pre_exec_socket(cfg),
    }
}

/// Keep a socket the supervisor passed for `cfg`, reapplying its options.
fn adopt_inherited_socket(fd: i32, cfg: &PreExecSocket) -> Result<i32, String> {
    if fd < 0 {
        return Err(format!("invalid inherited socket fd {fd}"));
    }
    // SAFETY: the supervisor passes this launcher the descriptor for this
    // entry alone, and it stays open until the sidecar's exec. Borrowing it
    // takes no ownership.
    let socket = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
    fcntl(socket, FcntlArg::F_GETFD)
        .map_err(|error| format!("inherited socket fd {fd} is not open: {error}"))?;
    configure_pre_exec_socket(&socket, cfg)?;
    Ok(fd)
}

/// Create a socket with the specified options. Returns the raw FD.
/// Called in the child process after setns() but before setuid().
fn create_pre_exec_socket(cfg: &PreExecSocket) -> Result<i32, String> {
    if cfg.tcp {
        let s = std::net::TcpListener::bind(cfg.bind_addr)
            .map_err(|e| format!("tcp bind {}: {e}", cfg.bind_addr))?;
        s.set_nonblocking(true)
            .map_err(|e| format!("set_nonblocking: {e}"))?;
        configure_pre_exec_socket(&s, cfg)?;
        Ok(s.into_raw_fd())
    } else {
        let s = std::net::UdpSocket::bind(cfg.bind_addr)
            .map_err(|e| format!("udp bind {}: {e}", cfg.bind_addr))?;
        s.set_nonblocking(true)
            .map_err(|e| format!("set_nonblocking: {e}"))?;
        configure_pre_exec_socket(&s, cfg)?;
        Ok(s.into_raw_fd())
    }
}

fn configure_pre_exec_socket(
    socket: &(impl AsFd + AsRawFd),
    cfg: &PreExecSocket,
) -> Result<(), String> {
    if cfg.transparent {
        pplx_space_transparent_proxy_socket::set_ip_transparent(socket)
            .map_err(|e| format!("IP_TRANSPARENT: {e}"))?;
    }
    if cfg.recvorigdstaddr {
        pplx_space_transparent_proxy_socket::set_recvorigdstaddr(socket)
            .map_err(|e| format!("IP_RECVORIGDSTADDR: {e}"))?;
    }
    clear_cloexec(socket)
}

/// Launch Firecracker via jailer for production-grade isolation.
///
/// Jailer provides: chroot (pivot_root), mount namespace, PID namespace,
/// device node creation (/dev/kvm, /dev/net/tun, /dev/urandom), cgroup setup,
/// binary copy isolation, and privilege dropping.
///
/// The caller must have already:
/// - Created the network namespace (jailer only joins it)
/// - Placed kernel, rootfs, and config files in the chroot base dir
///   (jailer creates `{chroot_base}/{id}/root/` and the exec binary goes there)
///
/// Jailer runs as root and drops to the specified UID/GID.
/// Returns the jailer's child PID (which is the Firecracker PID).
/// The supervisor owns cleanup after a partial launch, outside this blocking
/// call, so waiting for cgroup drain does not occupy a blocking-work slot.
pub fn launch_via_jailer(config: JailerLaunch<'_>) -> Result<u32, String> {
    let JailerLaunch {
        sandbox_id,
        jailer,
        firecracker_bin,
        chroot_base_dir,
        ns_path,
        uid,
        gid,
        fc_config_path,
        fc_log_path,
        fc_metrics_path,
        fc_console_path,
        cgroup_limits,
        jailer_start_timeout,
    } = config;

    let pid_file = format!("{chroot_base_dir}/firecracker/{sandbox_id}/root/firecracker.pid");
    let launch_log = firecracker_chroot_log_path(chroot_base_dir, sandbox_id, fc_log_path)
        .and_then(LaunchLog::open);
    let jailer_args = jailer_args(JailerArgs {
        sandbox_id,
        firecracker_bin,
        chroot_base_dir,
        ns_path,
        uid,
        gid,
        fc_config_path,
        fc_log_path,
        fc_metrics_path,
        cgroup_limits,
        daemonize: true,
    });
    run_jailer_command(
        sandbox_id,
        jailer,
        fc_console_path,
        &jailer_args,
        jailer_start_timeout,
    )?;

    // Let jailer daemonize Firecracker, then read the pidfile ourselves. Jailer
    // intentionally moves Firecracker under its own delegated cgroup/chroot
    // path, and the pidfile is the concrete process identity that sbx-mgr
    // persists as fc.pid.
    let pid_str_result = wait_for_firecracker_pid(sandbox_id, &pid_file);
    let pid_result = pid_str_result.and_then(|pid_str| {
        let pid = pid_str
            .trim()
            .parse()
            .map_err(|e| format!("invalid Firecracker PID {pid_str:?}: {e}"))?;
        validate_process_pid(pid).map_err(|e| format!("invalid Firecracker PID {pid}: {e}"))?;
        Ok(pid)
    });

    let pid = match pid_result {
        Ok(pid) => pid,
        Err(error) => {
            log_firecracker_launch_diagnostics(sandbox_id, launch_log.as_ref(), None, &error);
            return Err(error);
        }
    };
    if let Err(error) = wait_for_firecracker_api_socket(sandbox_id, chroot_base_dir) {
        log_firecracker_launch_diagnostics(sandbox_id, launch_log.as_ref(), Some(pid), &error);
        return Err(error);
    }

    Ok(pid)
}

fn firecracker_chroot_log_path(
    chroot_base_dir: &str,
    sandbox_id: &str,
    fc_log_path: &str,
) -> Option<std::path::PathBuf> {
    let relative = fc_log_path.trim_start_matches('/');
    if relative.is_empty() {
        return None;
    }
    let rel_path = std::path::Path::new(relative);
    let mut components = rel_path.components().peekable();
    components.peek()?;
    if !components.all(|component| matches!(component, std::path::Component::Normal(_))) {
        return None;
    }
    Some(
        std::path::Path::new(chroot_base_dir)
            .join("firecracker")
            .join(sandbox_id)
            .join("root")
            .join(rel_path),
    )
}

/// Firecracker's log as launch diagnostics read it. A FIFO's bytes are gone
/// once its last descriptor closes, as when Firecracker exits before it is
/// ready and before sandbox-manager attaches, so its read end is held from
/// before the launch until the launch settles.
enum LaunchLog {
    File(std::path::PathBuf),
    Pipe(std::fs::File),
}

impl LaunchLog {
    /// Through its directory, as sandbox-manager opens it: neither the pipe
    /// directory nor the FIFO may be a symlink to another jail's, and a
    /// symlinked directory yields no log at all.
    fn open(path: std::path::PathBuf) -> Option<Self> {
        use nix::fcntl::{OFlag, open, openat};
        use std::os::unix::fs::FileTypeExt as _;
        let pinned = OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let mode = nix::sys::stat::Mode::empty();
        let directory = open(path.parent()?, OFlag::O_DIRECTORY | pinned, mode).ok()?;
        let pipe = openat(
            &directory,
            path.file_name()?,
            OFlag::O_NONBLOCK | pinned,
            mode,
        )
        .ok()
        .map(std::fs::File::from)
        .filter(|file| file.metadata().is_ok_and(|meta| meta.file_type().is_fifo()));
        Some(pipe.map_or(Self::File(path), Self::Pipe))
    }

    fn tail(&self, max_bytes: usize) -> Option<String> {
        let pipe = match self {
            Self::File(path) => return read_bounded_file_tail(path, max_bytes),
            Self::Pipe(pipe) => pipe,
        };
        use std::io::Read as _;
        let mut bytes = Vec::new();
        // Stops at WouldBlock, or at end of file once Firecracker has exited;
        // the bound only matters if Firecracker keeps writing.
        let _ = pipe.take(1 << 20).read_to_end(&mut bytes);
        bytes.drain(..bytes.len().saturating_sub(max_bytes));
        trimmed_tail(&bytes)
    }
}

fn trimmed_tail(bytes: &[u8]) -> Option<String> {
    let trimmed = String::from_utf8_lossy(bytes).trim().to_owned();
    (!trimmed.is_empty()).then_some(trimmed)
}

fn read_bounded_file_tail(path: &std::path::Path, max_bytes: usize) -> Option<String> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)
        .ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    let len = metadata.len();
    if len == 0 {
        return None;
    }
    let max_bytes_u64 = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    if len > max_bytes_u64 {
        file.seek(SeekFrom::Start(len - max_bytes_u64)).ok()?;
    }
    let capacity = usize::try_from(len.min(max_bytes_u64)).unwrap_or(max_bytes);
    let mut buf = Vec::with_capacity(capacity);
    file.take(max_bytes_u64).read_to_end(&mut buf).ok()?;
    trimmed_tail(&buf)
}

fn log_firecracker_launch_diagnostics(
    sandbox_id: &str,
    launch_log: Option<&LaunchLog>,
    pid: Option<u32>,
    error: &str,
) {
    let pid_alive = pid.map(crate::launch::is_pid_alive);
    let fc_log_tail = launch_log.and_then(|log| log.tail(FIRECRACKER_DIAG_TAIL_BYTES));

    tracing::warn!(
        sandbox_id,
        pid = ?pid,
        pid_alive = ?pid_alive,
        fc_log_tail = fc_log_tail.as_deref().unwrap_or(""),
        error,
        "firecracker launch readiness failed; captured pre-cleanup diagnostics"
    );
}

fn firecracker_api_socket_path(chroot_base_dir: &str, sandbox_id: &str) -> String {
    format!("{chroot_base_dir}/firecracker/{sandbox_id}/root/firecracker.sock")
}

fn wait_for_firecracker_api_socket(sandbox_id: &str, chroot_base_dir: &str) -> Result<(), String> {
    let socket_path = firecracker_api_socket_path(chroot_base_dir, sandbox_id);
    let started = Instant::now();
    let mut attempts = 0u32;

    loop {
        attempts = attempts.saturating_add(1);
        match std::os::unix::net::UnixStream::connect(&socket_path) {
            Ok(_) => {
                tracing::debug!(
                    sandbox_id,
                    socket_path,
                    attempts,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "firecracker API socket ready"
                );
                return Ok(());
            }
            Err(error) if started.elapsed() >= FIRECRACKER_READINESS_TIMEOUT => {
                return Err(format!(
                    "firecracker API socket {socket_path} not ready after {}ms: {error}",
                    FIRECRACKER_READINESS_TIMEOUT.as_millis()
                ));
            }
            Err(_) => {
                std::thread::sleep(FIRECRACKER_LAUNCH_READINESS_POLL);
            }
        }
    }
}

struct JailerArgs<'a> {
    sandbox_id: &'a str,
    firecracker_bin: &'a str,
    chroot_base_dir: &'a str,
    ns_path: &'a str,
    uid: u32,
    gid: u32,
    fc_config_path: &'a str,
    fc_log_path: &'a str,
    fc_metrics_path: &'a str,
    cgroup_limits: &'a crate::cgroup::CgroupLimits,
    daemonize: bool,
}

fn jailer_args(config: JailerArgs<'_>) -> Vec<String> {
    let JailerArgs {
        sandbox_id,
        firecracker_bin,
        chroot_base_dir,
        ns_path,
        uid,
        gid,
        fc_config_path,
        fc_log_path,
        fc_metrics_path,
        cgroup_limits,
        daemonize,
    } = config;

    let mut args = vec![
        "--id".to_string(),
        sandbox_id.to_string(),
        "--exec-file".to_string(),
        firecracker_bin.to_string(),
        "--uid".to_string(),
        uid.to_string(),
        "--gid".to_string(),
        gid.to_string(),
        "--chroot-base-dir".to_string(),
        chroot_base_dir.to_string(),
        "--netns".to_string(),
        ns_path.to_string(),
        "--cgroup-version".to_string(),
        "2".to_string(),
        "--parent-cgroup".to_string(),
        "space".to_string(),
        "--cgroup".to_string(),
        format!("cpu.max={}", cgroup_limits.cpu_max),
        "--cgroup".to_string(),
        format!("memory.max={}", cgroup_limits.memory_max),
        "--cgroup".to_string(),
        format!("pids.max={}", cgroup_limits.pids_max),
        "--resource-limit".to_string(),
        format!(
            "no-file={}",
            pplx_space_host_layout::SANDBOX_PROCESS_NOFILE_LIMIT
        ),
        "--new-pid-ns".to_string(),
    ];
    if let Some(weight) = cgroup_limits.cpu_weight {
        args.extend(["--cgroup".to_string(), format!("cpu.weight={weight}")]);
    }
    if daemonize {
        args.push("--daemonize".to_string());
    }
    args.extend([
        "--".to_string(),
        "--api-sock".to_string(),
        "firecracker.sock".to_string(),
    ]);
    if !fc_config_path.is_empty() {
        args.extend(["--config-file".to_string(), fc_config_path.to_string()]);
    }
    if !fc_log_path.is_empty() {
        // The level prefix lets sandbox-manager forward ERROR lines without
        // forwarding the WARN and INFO lines around them.
        args.extend([
            "--log-path".to_string(),
            fc_log_path.to_string(),
            "--level".to_string(),
            "Info".to_string(),
            "--show-level".to_string(),
        ]);
    }
    if !fc_metrics_path.is_empty() {
        args.extend(["--metrics-path".to_string(), fc_metrics_path.to_string()]);
    }
    args
}

const JAILER_PATH: &str = "/usr/sbin:/usr/bin:/sbin:/bin";

fn direct_jailer_command(
    jailer: crate::launch::JailerExecutable<'_>,
    jailer_args: &[String],
) -> std::io::Result<std::process::Command> {
    use crate::launch::JailerExecutable;
    let program = match jailer {
        JailerExecutable::LegacyPath(path) => path.to_owned(),
        JailerExecutable::Sealed(file) => format!("/proc/self/fd/{}", file.file().as_raw_fd()),
    };
    let mut cmd = std::process::Command::new(&program);
    cmd.env_clear().env("PATH", JAILER_PATH);
    cmd.args(jailer_args);
    // Firecracker and sandbox sidecars run with the maximum OOM score so host
    // memory pressure kills sandboxes before node services. Jailer and the
    // Firecracker process it daemonizes inherit this score.
    // Registered first: the sealed-executable hook below never returns.
    // SAFETY: `prefer_for_oom_kill` is async-signal-safe.
    unsafe {
        use std::os::unix::process::CommandExt;
        cmd.pre_exec(pplx_space_host_linux::prefer_for_oom_kill);
    }
    if let JailerExecutable::Sealed(file) = jailer {
        bind_jailer_descriptor(&mut cmd, file.file().try_clone()?, &program, jailer_args)?;
    }
    Ok(cmd)
}

fn bind_jailer_descriptor(
    cmd: &mut std::process::Command,
    file: std::fs::File,
    program: &str,
    jailer_args: &[String],
) -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;
    let arguments = std::iter::once(program)
        .chain(jailer_args.iter().map(String::as_str))
        .map(std::ffi::CString::new)
        .collect::<Result<Vec<_>, _>>()?;
    let environment = [std::ffi::CString::new(format!("PATH={JAILER_PATH}"))?];
    // Integer pointer representations keep the closure Send + Sync. The
    // captured CStrings own stable allocations until execveat consumes them.
    let argv: Vec<usize> = arguments
        .iter()
        .map(|arg| arg.as_ptr() as usize)
        .chain([0])
        .collect();
    let envp: Vec<usize> = environment
        .iter()
        .map(|arg| arg.as_ptr() as usize)
        .chain([0])
        .collect();
    let before_exec = move || {
        let _keep_alive = (&arguments, &environment);
        // SAFETY: argument pointers refer to captured, stable CStrings and
        // null-terminated arrays. The captured file pins the measured inode.
        unsafe {
            libc::syscall(
                libc::SYS_execveat,
                file.as_raw_fd(),
                c"".as_ptr(),
                argv.as_ptr().cast::<*const libc::c_char>(),
                envp.as_ptr().cast::<*const libc::c_char>(),
                libc::AT_EMPTY_PATH,
            );
        }
        Err(std::io::Error::last_os_error())
    };
    // SAFETY: the child callback performs only execveat and errno inspection;
    // all allocation and pointer-array construction happened in the parent.
    unsafe {
        cmd.pre_exec(before_exec);
    }

    Ok(())
}

/// Wait for a spawned jailer, killing it at `timeout`. `Ok(None)` means it was
/// still running at the limit and has been killed and reaped.
fn wait_for_jailer(
    child: &mut std::process::Child,
    label: &str,
    timeout: Duration,
    started: Instant,
) -> Result<Option<std::process::ExitStatus>, String> {
    let deadline = started + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(Some(status)),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(FIRECRACKER_READINESS_POLL);
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Ok(None);
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{label}: {error}"));
            }
        }
    }
}

/// The last [`JAILER_OUTPUT_TAIL_BYTES`] a killed jailer wrote to `pipe`.
///
/// This reads only what is already buffered and never waits for end of file:
/// a process the jailer forked may still hold the write end open.
fn killed_jailer_output_tail(pipe: Option<impl std::io::Read + AsFd>) -> String {
    use nix::fcntl::OFlag;
    use std::io::Read as _;
    // A default pipe holds this much; the limit also stops a surviving writer
    // from keeping the read going.
    const READ_LIMIT: u64 = 64 * 1024;
    let Some(pipe) = pipe else {
        return String::new();
    };
    let nonblocking = fcntl(pipe.as_fd(), FcntlArg::F_GETFL).and_then(|flags| {
        fcntl(
            pipe.as_fd(),
            FcntlArg::F_SETFL(OFlag::from_bits_retain(flags) | OFlag::O_NONBLOCK),
        )
    });
    if let Err(error) = nonblocking {
        return format!("<unreadable: {error}>");
    }
    let mut output = Vec::new();
    // An empty pipe ends the read with WouldBlock; what was read before it
    // stays in `output`.
    let _ = pipe.take(READ_LIMIT).read_to_end(&mut output);
    let tail = output.split_off(output.len().saturating_sub(JAILER_OUTPUT_TAIL_BYTES));
    String::from_utf8_lossy(&tail).trim().to_owned()
}

fn command_output_text(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn run_jailer_command(
    sandbox_id: &str,
    jailer: crate::launch::JailerExecutable<'_>,
    console_path: &str,
    jailer_args: &[String],
    timeout: Duration,
) -> Result<(), String> {
    use crate::metrics::{JailerOutcome, jailer_finished};
    let label = format!("jailer for {sandbox_id}");
    let mut cmd = direct_jailer_command(jailer, jailer_args)
        .map_err(|error| format!("prepare jailer execution: {error}"))?;
    cmd.stdin(std::process::Stdio::null());

    if console_path.is_empty() {
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());
    } else {
        let stdout = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(console_path)
            .map_err(|error| format!("open Firecracker console {console_path}: {error}"))?;
        let stderr = stdout
            .try_clone()
            .map_err(|error| format!("clone Firecracker console {console_path}: {error}"))?;
        cmd.stdout(std::process::Stdio::from(stdout));
        cmd.stderr(std::process::Stdio::from(stderr));
    }

    let started = Instant::now();
    let mut child = cmd.spawn().map_err(|error| format!("{label}: {error}"))?;
    let waited = wait_for_jailer(&mut child, &label, timeout, started);
    let elapsed = started.elapsed();
    let status = match waited {
        Ok(Some(status)) => {
            let outcome = if status.success() {
                JailerOutcome::Succeeded
            } else {
                JailerOutcome::Failed
            };
            jailer_finished(outcome, elapsed);
            status
        }
        Ok(None) => {
            jailer_finished(JailerOutcome::TimedOut, elapsed);
            return Err(jailer_timed_out(
                sandbox_id,
                &label,
                child,
                console_path,
                elapsed,
                timeout,
            ));
        }
        Err(error) => {
            jailer_finished(JailerOutcome::Failed, elapsed);
            return Err(error);
        }
    };

    if console_path.is_empty() {
        let output = child
            .wait_with_output()
            .map_err(|error| format!("collect output after {label} finished failed: {error}"))?;
        if status.success() {
            return Ok(());
        }
        return Err(format!(
            "{label} exited with {}: {}",
            status.code().unwrap_or(-1),
            command_output_text(&output).trim()
        ));
    }
    if status.success() {
        Ok(())
    } else {
        Err(format!(
            "{label} exited with {}; see console log {console_path}",
            status.code().unwrap_or(-1)
        ))
    }
}

/// Report a jailer killed at its start timeout with what it had written, so
/// the error says how far it got.
fn jailer_timed_out(
    sandbox_id: &str,
    label: &str,
    mut child: std::process::Child,
    console_path: &str,
    elapsed: Duration,
    timeout: Duration,
) -> String {
    let elapsed_ms = elapsed.as_millis() as u64;
    let timeout_ms = timeout.as_millis() as u64;
    let output = if console_path.is_empty() {
        let stdout = killed_jailer_output_tail(child.stdout.take());
        let stderr = killed_jailer_output_tail(child.stderr.take());
        tracing::warn!(
            sandbox_id,
            elapsed_ms,
            timeout_ms,
            stdout,
            stderr,
            "killed jailer at its start timeout"
        );
        format!("stdout tail {stdout:?}, stderr tail {stderr:?}")
    } else {
        tracing::warn!(
            sandbox_id,
            elapsed_ms,
            timeout_ms,
            console_path,
            "killed jailer at its start timeout"
        );
        format!("output in console log {console_path}")
    };
    format!("{label} timed out after {elapsed_ms}ms (limit {timeout_ms}ms); {output}")
}

#[cfg(test)]
mod tests;
