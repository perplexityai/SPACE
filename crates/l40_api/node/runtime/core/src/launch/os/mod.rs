#[cfg(target_os = "linux")]
mod linux;
#[cfg(not(target_os = "linux"))]
mod other;

#[cfg(target_os = "linux")]
pub use linux::*;
#[cfg(not(target_os = "linux"))]
pub use other::*;

use pplx_space_pidfd_process::{ProcessHandle, ProcessHandleError};

/// The default limit on the jailer run in [`launch_via_jailer`], which ends
/// once the jailer has built the chroot, cgroups and namespaces and daemonized
/// Firecracker. That work copies the Firecracker binary and writes cgroup
/// files, so it slows down with the rest of a loaded node, as the pidfile and
/// API-socket waits after it do. Those waits allow 5 s each; a tighter limit
/// on the jailer alone would fail launches that every later stage would have
/// let finish.
pub const DEFAULT_JAILER_START_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessOwnership {
    Owned,
    Gone,
    Foreign,
}

impl std::fmt::Debug for SidecarLauncherConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SidecarLauncherConfig")
            .field("program", &self.program)
            .field("uid", &self.uid)
            .field("gid", &self.gid)
            .field("cgroup_path", &self.cgroup_path)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SandboxSignalError {
    #[error("inspect sandbox process ownership: {0}")]
    Inspect(#[from] std::io::Error),
    #[error(transparent)]
    Signal(#[from] ProcessHandleError),
}

/// Signal only the pinned process if it still belongs to this sandbox.
/// Gone and foreign processes are skipped; unreadable ownership fails closed.
pub fn signal_if_owned(
    process: &ProcessHandle,
    sandbox_id: &str,
    signal: i32,
) -> Result<bool, SandboxSignalError> {
    match sandbox_ownership(process, sandbox_id)? {
        ProcessOwnership::Owned => Ok(process.signal(signal)?),
        ProcessOwnership::Gone | ProcessOwnership::Foreign => Ok(false),
    }
}

/// Check metadata against a pinned process, distinguishing disappearance
/// from foreign ownership and unreadable evidence. Recheck the pidfd after
/// reading /proc: its numeric PID may already name a replacement process.
pub fn sandbox_ownership(
    process: &ProcessHandle,
    sandbox_id: &str,
) -> std::io::Result<ProcessOwnership> {
    if process.has_exited()? {
        return Ok(ProcessOwnership::Gone);
    }
    let cgroup = std::fs::read_to_string(format!("/proc/{}/cgroup", process.pid()));
    let ownership = if cgroup.as_ref().is_ok_and(|text| text.contains(sandbox_id)) {
        Ok(ProcessOwnership::Owned)
    } else {
        let cmdline = std::fs::read(format!("/proc/{}/cmdline", process.pid()));
        if cmdline.as_ref().is_ok_and(|text| {
            text.split(|byte| *byte == 0)
                .any(|part| part == sandbox_id.as_bytes())
        }) {
            Ok(ProcessOwnership::Owned)
        } else {
            cgroup.and(cmdline).map(|_| ProcessOwnership::Foreign)
        }
    };
    if process.has_exited()? {
        Ok(ProcessOwnership::Gone)
    } else {
        ownership
    }
}

/// Reject a sidecar program, argument or environment entry that the launcher
/// could not pass to exec. Run it before any irreversible step, such as
/// stopping the gateway a launch replaces.
pub fn validate_sidecar_launch_strings(
    program: &str,
    args: &[String],
    env: &std::collections::HashMap<String, String>,
) -> Result<(), String> {
    if program.contains('\0') {
        return Err("invalid program path: contains NUL".into());
    }
    if args.iter().any(|arg| arg.contains('\0')) {
        return Err("sidecar argument contains NUL byte".into());
    }
    for (key, value) in env {
        if key.is_empty() || key.contains('=') {
            return Err("invalid env key: must be nonempty and contain no '='".into());
        }
        if key.contains('\0') || value.contains('\0') {
            return Err("invalid env entry: contains NUL".into());
        }
    }
    Ok(())
}
