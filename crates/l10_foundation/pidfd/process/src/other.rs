use std::net::SocketAddr;

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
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
    let signal = Signal::try_from(signal).map_err(|error| error.to_string())?;
    Ok(kill(Pid::from_raw(pid), signal).is_ok())
}

pub fn signal_raw_process(pid: i32, signal: i32) -> Result<bool, String> {
    let pid = validate_raw_process_pid(pid)?;
    let signal = checked_signal(signal).map_err(|error| error.to_string())?;
    let signal = Signal::try_from(signal).map_err(|error| error.to_string())?;
    Ok(kill(Pid::from_raw(pid), signal).is_ok())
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
    #[error("signal process {pid} failed: {message}")]
    SignalFallback { pid: u32, message: String },
}

impl ProcessHandleError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }
}

#[derive(Debug)]
pub struct ProcessHandle {
    pid: u32,
}

pub(super) fn pin_current_process() -> Result<ProcessHandle, ProcessHandleError> {
    Ok(ProcessHandle {
        pid: std::process::id(),
    })
}

/// Non-Linux hosts have no network namespaces.
pub fn require_network_namespace(_namespace: &std::fs::File) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "network namespaces require Linux",
    ))
}

impl ProcessHandle {
    /// Non-Linux hosts cannot duplicate another process's descriptors.
    pub fn duplicate_descriptor(
        &self,
        _target: i32,
    ) -> std::io::Result<Option<std::os::fd::OwnedFd>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "descriptor duplication requires Linux pidfds",
        ))
    }

    /// Non-Linux hosts cannot duplicate another process's descriptors.
    pub fn duplicate_listening_socket(
        &self,
        _address: SocketAddr,
        _tcp: bool,
        _transparent: bool,
        _network_namespace: &std::fs::File,
    ) -> std::io::Result<Option<std::os::fd::OwnedFd>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "socket handover requires Linux pidfds",
        ))
    }

    pub fn open(pid: u32) -> Result<Self, ProcessHandleError> {
        validate_process_pid(pid).map_err(ProcessHandleError::InvalidPid)?;
        Ok(Self { pid })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Non-Linux hosts cannot prove process lifetime through a pinned pidfd.
    pub fn has_exited(&self) -> std::io::Result<bool> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "pinned process ownership requires Linux pidfds",
        ))
    }

    pub fn signal(&self, signal: i32) -> Result<bool, ProcessHandleError> {
        let signal = checked_signal(signal)
            .map_err(|error| ProcessHandleError::InvalidSignal(error.to_string()))?;
        signal_process(self.pid, signal).map_err(|message| ProcessHandleError::SignalFallback {
            pid: self.pid,
            message,
        })
    }
}

#[cfg(test)]
mod tests;
