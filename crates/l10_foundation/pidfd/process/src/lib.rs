//! A handle that pins one process by pidfd, so that a later signal cannot
//! land on a process that reused its PID, together with the PID validation
//! that keeps a signal from reaching a process group, and checks of the
//! pinned process's credentials, program and cgroup that discard their
//! answer if the process exited meanwhile. Non-Linux hosts get the same API
//! with PID-based fallbacks, and with errors where only a pidfd can answer.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(not(target_os = "linux"))]
mod other;

#[cfg(target_os = "linux")]
pub use linux::*;
#[cfg(not(target_os = "linux"))]
pub use other::*;

/// A lifetime witness without signaling authority. A process that must
/// observe itself across fork, where the signalable handle's self-PID guard
/// deliberately does not apply, uses this.
#[derive(Debug)]
pub struct ProcessObserver(ProcessHandle);
impl ProcessObserver {
    pub fn current() -> Result<Self, ProcessHandleError> {
        pin_current_process().map(Self)
    }
    pub fn pid(&self) -> u32 {
        self.0.pid()
    }
    pub fn has_exited(&self) -> std::io::Result<bool> {
        self.0.has_exited()
    }
}
impl From<ProcessHandle> for ProcessObserver {
    fn from(handle: ProcessHandle) -> Self {
        Self(handle)
    }
}

impl ProcessHandle {
    /// Inspect all UID/GID values. None means the pinned process exited;
    /// unreadable evidence on a live process remains an error.
    pub fn credentials_match(&self, uid: u32, gid: u32) -> std::io::Result<Option<bool>> {
        let result = std::fs::read_to_string(format!("/proc/{}/status", self.pid()))
            .map(|status| credentials_match(&status, uid, gid));
        self.inspect_while_running(result)
    }

    pub fn program_matches(&self, program: &str) -> std::io::Result<Option<bool>> {
        self.inspect_while_running(process_matches_program(self.pid(), program))
    }

    /// Match the unified cgroup exactly, not a substring of the path or a
    /// sibling cgroup. Discard evidence if this process exits meanwhile.
    pub fn cgroup_matches(&self, expected: &std::path::Path) -> std::io::Result<Option<bool>> {
        let expected = expected
            .strip_prefix("/sys/fs/cgroup")
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        let result = std::fs::read_to_string(format!("/proc/{}/cgroup", self.pid())).map(|text| {
            text.lines().any(|line| {
                line.strip_prefix("0::").is_some_and(|path| {
                    std::path::Path::new(path).strip_prefix("/").ok() == Some(expected)
                })
            })
        });
        self.inspect_while_running(result)
    }

    /// Discard inspection results if the pinned process has exited. `result`
    /// is evidence the caller read by this handle's PID (a file under
    /// `/proc/<pid>`, say) before the call. By then the PID may name another
    /// process, so the evidence counts only if the pinned process is still
    /// running after it was read.
    pub fn inspect_while_running<T>(
        &self,
        result: std::io::Result<T>,
    ) -> std::io::Result<Option<T>> {
        if self.has_exited()? {
            Ok(None)
        } else {
            result.map(Some)
        }
    }
}

/// Accept only a Unix signal number, 1..=64.
fn checked_signal(signal: i32) -> Result<i32, &'static str> {
    if signal == 0 {
        Err("signal must be non-zero")
    } else if (1..=64).contains(&signal) {
        Ok(signal)
    } else {
        Err("signal must be in the Unix signal range 1..=64")
    }
}

fn credentials_match(status: &str, uid: u32, gid: u32) -> bool {
    [("Uid:", uid), ("Gid:", gid)]
        .into_iter()
        .all(|(field, expected)| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(field))
                .is_some_and(|values| {
                    let mut values = values.split_whitespace();
                    (0..4).all(|_| {
                        values.next().and_then(|value| value.parse::<u32>().ok()) == Some(expected)
                    }) && values.next().is_none()
                })
        })
}

/// Identify a process's binary by file name, including content-addressed
/// installs.
pub fn process_matches_program(pid: u32, program: &str) -> std::io::Result<bool> {
    use pplx_space_uds_peer_auth::exe::{
        is_content_addressed_binary_file_name, strip_exe_deleted_marker,
    };
    let Some(binary) = std::path::Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
    else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "program has no filename",
        ));
    };
    std::fs::read_link(format!("/proc/{pid}/exe")).map(|exe| {
        strip_exe_deleted_marker(&exe)
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name == binary || is_content_addressed_binary_file_name(name, binary)
            })
    })
}

#[cfg(test)]
mod tests;
