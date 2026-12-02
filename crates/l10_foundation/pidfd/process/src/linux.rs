use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::os::fd::{AsFd, AsRawFd};

use pplx_space_linux_ids::LinuxPid;

use super::checked_signal;

/// Check if a PID is alive.
pub fn is_pid_alive(pid: u32) -> bool {
    if validate_process_pid(pid).is_err() {
        return false;
    }
    let proc_dir = format!("/proc/{pid}");
    if !std::path::Path::new(&proc_dir).exists() {
        return false;
    }

    !matches!(read_process_state(pid), Some('Z' | 'X' | 'x'))
}

fn read_process_state(pid: u32) -> Option<char> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    process_state_from_status(&status)
}

fn process_state_from_status(status: &str) -> Option<char> {
    status
        .lines()
        .find_map(|line| line.strip_prefix("State:"))
        .and_then(|state| state.trim_start().chars().next())
}

/// Validate a host process PID before using it with kill(2).
///
/// POSIX gives pid 0 and negative values process-group semantics. Callers
/// only ever intend to address a single process, so reject values that could
/// signal more broadly than that process.
pub fn validate_process_pid(pid: u32) -> Result<libc::pid_t, String> {
    let pid = LinuxPid::try_from_u32(pid).map_err(|error| error.to_string())?;
    let raw = pid.get().get();
    if raw == std::process::id() {
        return Err(format!("refusing to signal own pid {raw}"));
    }
    if raw > i32::MAX as u32 {
        return Err(format!("pid {raw} exceeds libc::pid_t range"));
    }
    Ok(raw as libc::pid_t)
}

pub fn validate_raw_process_pid(pid: i32) -> Result<libc::pid_t, String> {
    let pid = u32::try_from(pid)
        .map_err(|error| format!("refusing to signal invalid pid {pid}: {error}"))?;
    validate_process_pid(pid)
}

pub fn signal_process(pid: u32, signal: i32) -> Result<bool, String> {
    let pid = validate_process_pid(pid)?;
    let signal = checked_signal(signal).map_err(|error| error.to_string())?;
    Ok(kill_single_process(pid, signal))
}

pub fn signal_raw_process(pid: i32, signal: i32) -> Result<bool, String> {
    let pid = validate_raw_process_pid(pid)?;
    let signal = checked_signal(signal).map_err(|error| error.to_string())?;
    Ok(kill_single_process(pid, signal))
}

fn kill_single_process(pid: libc::pid_t, signal: i32) -> bool {
    // SAFETY: `pid` and `signal` were validated above and target a single
    // process, avoiding kill(2)'s process-group semantics.
    unsafe { libc::kill(pid, signal) == 0 }
}

#[derive(Debug, thiserror::Error)]
pub enum ProcessHandleError {
    #[error("invalid pid: {0}")]
    InvalidPid(String),
    #[error("process {pid} not found")]
    NotFound { pid: u32 },
    #[error("pidfd_open({pid}) failed: {source}")]
    Open {
        pid: u32,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid process signal: {0}")]
    InvalidSignal(String),
    #[error("pidfd_send_signal({pid}) failed: {source}")]
    Signal {
        pid: u32,
        #[source]
        source: std::io::Error,
    },
}

impl ProcessHandleError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }
}

#[derive(Debug)]
pub struct ProcessHandle {
    pid: u32,
    pidfd: OwnedFd,
}

impl ProcessHandle {
    pub fn open(pid: u32) -> Result<Self, ProcessHandleError> {
        let raw_pid = validate_process_pid(pid).map_err(ProcessHandleError::InvalidPid)?;
        open_process_handle(pid, raw_pid)
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Observe the pinned process, including an unreaped zombie; never a reused PID.
    pub fn has_exited(&self) -> std::io::Result<bool> {
        use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
        let mut descriptors = [PollFd::new(self.pidfd.as_fd(), PollFlags::POLLIN)];
        // poll(2) is never restarted after a signal handler, and a caller
        // that reaps children may handle SIGCHLD for every one. A zero-timeout
        // poll has no side effects, so retrying it is always safe.
        loop {
            match poll(&mut descriptors, PollTimeout::ZERO) {
                Ok(_) => break,
                Err(nix::errno::Errno::EINTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let [descriptor] = descriptors;
        let events = descriptor
            .revents()
            .ok_or_else(|| std::io::Error::other("unknown process poll events"))?;
        if events.intersects(PollFlags::POLLERR | PollFlags::POLLNVAL) {
            return Err(std::io::Error::other("cannot observe pinned process exit"));
        }
        Ok(events.intersects(PollFlags::POLLIN | PollFlags::POLLHUP))
    }

    pub fn signal(&self, signal: i32) -> Result<bool, ProcessHandleError> {
        let signal = checked_signal(signal)
            .map_err(|error| ProcessHandleError::InvalidSignal(error.to_string()))?;
        signal_process_handle(self, signal)
    }
}

impl ProcessHandle {
    /// Duplicate descriptor `target` of the pinned process, or None if it is
    /// closed. The pidfd, not the PID, names the process, so a reused PID
    /// fails instead of yielding another process's descriptor. Requires
    /// ptrace access to the process.
    pub fn duplicate_descriptor(&self, target: i32) -> std::io::Result<Option<OwnedFd>> {
        match rustix::process::pidfd_getfd(
            &self.pidfd,
            target,
            rustix::process::PidfdGetfdFlags::empty(),
        ) {
            Ok(descriptor) => Ok(Some(descriptor)),
            Err(rustix::io::Errno::BADF) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Duplicate a listening socket from the pinned process, if it holds one
    /// in `network_namespace` that matches: bound to exactly `address`, in
    /// that address's family; a listening TCP socket if `tcp` is true, a UDP
    /// socket otherwise; and with `IP_TRANSPARENT` set if `transparent` is
    /// true. When `transparent` is false the option is not checked.
    ///
    /// The duplicate is the same kernel socket, not a copy: datagrams and
    /// connections queued on it, or arriving after the process stops reading
    /// or exits, wait for whoever holds it next. Requires ptrace access to the
    /// process and `CAP_NET_ADMIN` over the socket's network namespace.
    pub fn duplicate_listening_socket(
        &self,
        address: SocketAddr,
        tcp: bool,
        transparent: bool,
        network_namespace: &std::fs::File,
    ) -> std::io::Result<Option<OwnedFd>> {
        let namespace = file_identity(network_namespace)?;
        for entry in std::fs::read_dir(format!("/proc/{}/fd", self.pid))? {
            let entry = entry?;
            let Some(target) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<i32>().ok())
            else {
                continue;
            };
            if !std::fs::read_link(entry.path())
                .is_ok_and(|link| link.as_os_str().as_encoded_bytes().starts_with(b"socket:"))
            {
                continue;
            }
            // The pidfd, not the listed pid, names the process: if the pid now
            // belongs to another process this fails instead of reading it.
            let socket = match rustix::process::pidfd_getfd(
                &self.pidfd,
                target,
                rustix::process::PidfdGetfdFlags::empty(),
            ) {
                Ok(socket) => socket,
                // Closed between listing and duplication.
                Err(rustix::io::Errno::BADF) => continue,
                Err(error) => return Err(error.into()),
            };
            if listening_socket_matches(&socket, address, tcp, transparent, namespace)? {
                return Ok(Some(socket));
            }
        }
        Ok(None)
    }
}

/// Fail unless `namespace` is a network namespace, the kind
/// `setns(CLONE_NEWNET)` joins.
pub fn require_network_namespace(namespace: &std::fs::File) -> std::io::Result<()> {
    // SAFETY: NS_GET_NSTYPE reads no argument and returns the namespace type.
    let kind = unsafe { libc::ioctl(namespace.as_raw_fd(), libc::NS_GET_NSTYPE) };
    if kind < 0 {
        return Err(std::io::Error::last_os_error());
    }
    if kind != libc::CLONE_NEWNET {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a network namespace",
        ));
    }
    Ok(())
}

fn listening_socket_matches(
    socket: &OwnedFd,
    address: SocketAddr,
    tcp: bool,
    transparent: bool,
    network_namespace: (u64, u64),
) -> std::io::Result<bool> {
    let reference = socket2::SockRef::from(socket);
    let (kind, protocol) = if tcp {
        (socket2::Type::STREAM, socket2::Protocol::TCP)
    } else {
        (socket2::Type::DGRAM, socket2::Protocol::UDP)
    };
    if reference.domain()? != socket2::Domain::for_address(address)
        || reference.r#type()? != kind
        || reference.protocol()? != Some(protocol)
        || reference.local_addr()?.as_socket() != Some(address)
        || (tcp && !reference.is_listener()?)
        || (transparent && !reference.ip_transparent_v4()?)
    {
        return Ok(false);
    }
    Ok(socket_network_namespace(socket)? == network_namespace)
}

fn socket_network_namespace(socket: &OwnedFd) -> std::io::Result<(u64, u64)> {
    use std::os::fd::FromRawFd;
    // SAFETY: SIOCGSKNS reads no argument and returns a new close-on-exec
    // descriptor for the socket's network namespace, owned below.
    let namespace = unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCGSKNS as _) };
    if namespace < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `namespace` is a descriptor this call just received and nothing
    // else owns.
    let namespace = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(namespace) });
    file_identity(&namespace)
}

fn file_identity(file: &std::fs::File) -> std::io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

pub(super) fn pin_current_process() -> Result<ProcessHandle, ProcessHandleError> {
    let pid = nix::unistd::getpid().as_raw();
    open_process_handle(pid.cast_unsigned(), pid)
}

fn open_process_handle(
    pid: u32,
    raw_pid: libc::pid_t,
) -> Result<ProcessHandle, ProcessHandleError> {
    let process_pid = rustix::process::Pid::from_raw(raw_pid)
        .ok_or_else(|| ProcessHandleError::InvalidPid("pid must be positive".into()))?;
    match rustix::process::pidfd_open(process_pid, rustix::process::PidfdFlags::empty()) {
        Ok(pidfd) => Ok(ProcessHandle { pid, pidfd }),
        Err(rustix::io::Errno::SRCH) => Err(ProcessHandleError::NotFound { pid }),
        Err(source) => Err(ProcessHandleError::Open {
            pid,
            source: source.into(),
        }),
    }
}

fn signal_process_handle(handle: &ProcessHandle, signal: i32) -> Result<bool, ProcessHandleError> {
    match pplx_space_host_linux::signal_pidfd(&handle.pidfd, signal) {
        Ok(()) => Ok(true),
        Err(source) if source.raw_os_error() == Some(libc::ESRCH) => Ok(false),
        Err(source) => Err(ProcessHandleError::Signal {
            pid: handle.pid,
            source,
        }),
    }
}

#[cfg(test)]
mod tests;
