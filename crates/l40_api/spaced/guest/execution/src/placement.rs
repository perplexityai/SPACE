use std::fs::File;
use std::sync::Arc;

#[cfg(target_os = "linux")]
pub(crate) struct DispatchTree {
    leaf: std::path::PathBuf,
    pub(crate) removed: std::sync::Mutex<bool>,
    pub(crate) progress: crate::process::SpawnProgress,
}

#[cfg(target_os = "linux")]
impl DispatchTree {
    pub(crate) fn create(
        parent: &ExecutionCgroups,
        id: uuid::Uuid,
        progress: crate::process::SpawnProgress,
    ) -> std::io::Result<(Self, ExecutionCgroups)> {
        use std::os::fd::AsRawFd;
        let procs = std::fs::read_link(format!(
            "/proc/self/fd/{}",
            parent.workloads_procs.as_raw_fd()
        ))?;
        let leaf = procs.with_file_name(format!("dispatch-{id}"));
        std::fs::create_dir(&leaf)?;
        let tree = Self {
            leaf,
            progress,
            removed: Default::default(),
        };
        File::options()
            .write(true)
            .open(tree.leaf.join("cgroup.kill"))?;
        let placement = ExecutionCgroups {
            workloads_procs: Arc::new(
                File::options()
                    .write(true)
                    .open(tree.leaf.join("cgroup.procs"))?,
            ),
            filesystem_procs: Arc::clone(&parent.filesystem_procs),
        };
        Ok((tree, placement))
    }

    #[cfg(test)]
    pub(crate) fn fixture(leaf: std::path::PathBuf) -> Self {
        Self {
            leaf,
            removed: Default::default(),
            progress: crate::process::SpawnProgress::new().unwrap(),
        }
    }

    /// Cancel the pre-exec handoff before checking for an empty tree.
    /// A child that already passed the final hook is inside this cgroup.
    pub(crate) fn drain(&self) -> std::io::Result<bool> {
        self.progress.cancel();
        let mut removed = self
            .removed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*removed {
            std::fs::write(self.leaf.join("cgroup.kill"), b"1")?;
            if !std::fs::read_to_string(self.leaf.join("cgroup.events"))?
                .lines()
                .any(|v| v == "populated 0")
            {
                return Ok(false);
            }
            std::fs::remove_dir(&self.leaf)?;
            *removed = true;
        }
        Ok(true)
    }
}

#[cfg(target_os = "linux")]
impl Drop for DispatchTree {
    fn drop(&mut self) {
        let _ = self.drain();
    }
}

/// Already-open placement handles. Construction never changes host cgroups.
#[derive(Debug)]
pub struct ExecutionCgroups {
    /// Write handle to `workloads/cgroup.procs`, opened once at startup and held
    /// for the service's life so the per-spawn `pre_exec` placement is a single
    /// allocation-free `write`. Opening a path there instead would add syscalls
    /// (and a path buffer) in the post-`fork`/pre-`exec` window, where heap
    /// allocation can deadlock. It is `O_CLOEXEC` (Rust default), which matters
    /// twice: a forked child still inherits the fd (`fork` copies the fd table;
    /// `O_CLOEXEC` only fires on `exec`), so the placement write works — then
    /// `exec` closes it, so the spawned user program never inherits a writable
    /// handle to cgroup.procs.
    workloads_procs: Arc<File>,
    /// The same, for `filesystem/cgroup.procs` (identity workers are Linux-only).
    #[cfg_attr(
        not(target_os = "linux"),
        expect(dead_code, reason = "only the Linux workers read `filesystem_procs`")
    )]
    filesystem_procs: Arc<File>,
}

impl ExecutionCgroups {
    #[cfg(target_os = "linux")]
    pub(crate) fn drain_workloads(&self, narrowing: bool) -> std::io::Result<bool> {
        use std::os::fd::AsRawFd;
        let procs = std::fs::read_link(format!(
            "/proc/self/fd/{}",
            self.workloads_procs.as_raw_fd()
        ))?;
        let empty = std::fs::read_to_string(procs.with_file_name("cgroup.events"))?
            .lines()
            .any(|line| line == "populated 0");
        if narrowing && !empty {
            // The normal profile covers the entire workload subtree, including
            // descendants that changed process groups. Never target the daemon.
            std::fs::write(procs.with_file_name("cgroup.kill"), b"1")?;
        }
        Ok(empty)
    }

    /// Retain caller-owned placement handles without changing host placement.
    ///
    /// Both handles must be opened atomically with close-on-exec before any
    /// concurrent spawn (for example, with Rust's `File::options`). This
    /// constructor does not validate or change their descriptor flags. Callers
    /// must not clear close-on-exec through another reference to either handle:
    /// otherwise unrelated execs can inherit authority to move cgroup members.
    pub fn new(workloads_procs: File, filesystem_procs: File) -> Self {
        Self {
            workloads_procs: Arc::new(workloads_procs),
            filesystem_procs: Arc::new(filesystem_procs),
        }
    }

    /// Register a `pre_exec` hook that moves the child into the `workloads/`
    /// cgroup before it can `exec` (and thus before it can fork), so the
    /// workload's descendants inherit the placement.
    ///
    /// Must be registered **before** the credential-drop hook: the move writes
    /// a root-owned `cgroup.procs`, and the child still holds root credentials
    /// here. Fails closed — a failed placement fails the spawn rather than
    /// letting a workload run unconfined in the supervisor cgroup.
    pub(crate) fn place_spawned_workload(&self, command: &mut tokio::process::Command) {
        let workloads_procs = Arc::clone(&self.workloads_procs);
        // SAFETY: the closure runs in the forked child after `fork` and before
        // `exec`. It issues a single async-signal-safe `write` of a fixed
        // buffer — no heap allocation and no locks a thread left behind by
        // `fork` in the multi-threaded parent could still hold.
        unsafe {
            command.pre_exec(move || place_in_workloads(&workloads_procs));
        }
    }

    /// Register a `pre_exec` hook that moves a filesystem identity worker into
    /// `filesystem/` before it execs, as [`Self::place_spawned_workload`] does
    /// for workloads (before the worker drops its credentials, and failing the
    /// spawn if the move fails).
    #[cfg(target_os = "linux")]
    pub(crate) fn place_filesystem_worker(&self, command: &mut tokio::process::Command) {
        let filesystem_procs = Arc::clone(&self.filesystem_procs);
        // SAFETY: as in `place_spawned_workload`: one async-signal-safe `write`
        // of a fixed buffer in the forked child before `exec`.
        unsafe {
            command.pre_exec(move || place_in_workloads(&filesystem_procs));
        }
    }
}

/// Move the calling (forked) process into the leaf cgroup behind `fd`.
/// Writing "0" to `cgroup.procs` moves the writing task — the kernel resolves
/// pid 0 to `current` — so we needn't format our own pid between fork and exec.
fn place_in_workloads(workloads_procs: &File) -> std::io::Result<()> {
    // cgroup.procs accepts the pid in a single async-signal-safe write.
    let written = nix::unistd::write(workloads_procs, b"0")?;
    if written != 1 {
        return Err(std::io::ErrorKind::WriteZero.into());
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests;
