//! Processes whose stdio the caller owns, such as SSH channels.
//!
//! They get the same workload placement, OOM score and credentials as
//! `Process.Start`, without its retained output, reconnect or retry records.

use pplx_space_guest_process::GuestUserName;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tonic::Status;

use crate::identity::GuestAccount;
use crate::process::{OwnedChild, SpawnProgress, spawn_owned};
use crate::{ExecutionService, WorkerExecutable};

/// What an attached process runs as the requested account.
#[derive(Clone, Copy, Debug)]
pub enum AttachedProgram<'a> {
    /// The account's shell as a login shell.
    LoginShell,
    /// One command line, run by the account's shell.
    ShellCommand(&'a str),
    /// The daemon's own executable, with `mode_env` set to select a worker mode.
    /// The sandbox environment is not applied.
    Worker {
        executable: &'a WorkerExecutable,
        mode_env: &'static str,
    },
}

/// A command ready to spawn. Hooks added through [`Self::command_mut`] run in
/// the child after its credentials are dropped.
#[derive(Debug)]
pub struct AttachedCommand {
    command: Command,
    admission: AttachedSpawn,
}

/// The spawning thread owns these through handoff or cleanup, even if
/// the SSH channel disappears while the child is still entering exec.
#[derive(Debug)]
pub(crate) struct AttachedSpawn {
    _executable: Option<WorkerExecutable>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    _operation: tokio_util::task::task_tracker::TaskTrackerToken,
}

impl AttachedCommand {
    pub fn command_mut(&mut self) -> &mut Command {
        &mut self.command
    }

    /// Spawn the command on a thread of its own, so a slow `exec` holds no
    /// runtime thread. A child the runtime cannot take over is killed and
    /// reaped, and the spawn fails.
    pub async fn spawn(self) -> std::io::Result<AttachedChild> {
        let (child, (stdin, stdout, stderr)) = spawn_owned(self.command, self.admission).await?;
        Ok(AttachedChild {
            child,
            stdin,
            stdout,
            stderr,
        })
    }
}

/// A spawned attached process. The caller owns its stdio and its
/// termination, and reaps it with [`Self::wait`].
pub struct AttachedChild {
    child: OwnedChild,
    pub stdin: Option<ChildStdin>,
    pub stdout: Option<ChildStdout>,
    pub stderr: Option<ChildStderr>,
}

impl AttachedChild {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Kill the process and its process group. Does nothing once the process
    /// is reaped.
    pub fn kill(&mut self) {
        self.child.kill();
    }

    /// Wait for the process to exit, and reap it.
    pub async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        drop(self.stdin.take());
        self.child.wait().await
    }
}

impl ExecutionService {
    /// Prepare `program` to run as `user`, in the account's home directory or
    /// `/` when it has none. `env` overrides the sandbox environment.
    ///
    /// The caller must hold an admission token from
    /// [`Self::admit_external_operation`] while it serves the process, and owns
    /// its termination. A process left running after that does not hold back
    /// maintenance.
    ///
    /// # Errors
    ///
    /// Returns an error if the account cannot be resolved or its credentials
    /// cannot be assumed.
    pub async fn attached_command(
        &self,
        user: GuestUserName,
        authenticated_uid: u32,
        program: AttachedProgram<'_>,
        env: &[(String, String)],
    ) -> Result<AttachedCommand, Status> {
        crate::execution::require_running(&self.inner.shutdown)?;
        let operation = self.inner.lifecycle.admit()?;
        #[cfg(target_os = "linux")]
        let rules = self.active_rules()?;
        #[cfg(target_os = "linux")]
        if let Some(rules) = &rules {
            rules.require_user(&user)?;
        }
        let account = tokio::task::spawn_blocking(move || GuestAccount::resolve(user))
            .await
            .map_err(|error| Status::internal(format!("account resolution failed: {error}")))?
            .map_err(|error| error.into_status())?;

        if account.ownership()?.0 != authenticated_uid {
            return Err(Status::permission_denied(
                "login account changed since authentication",
            ));
        }

        // An empty field in the account database means this shell.
        let shell = match account.shell() {
            shell if shell.as_os_str().is_empty() => std::path::Path::new("/bin/sh"),
            shell => shell,
        };
        let (mut command, executable) = match program {
            AttachedProgram::LoginShell => {
                let mut command = Command::new(shell);
                command.arg("-l");
                (command, None)
            }
            AttachedProgram::ShellCommand(line) => {
                let mut command = Command::new(shell);
                command.arg("-c").arg(line);
                (command, None)
            }
            AttachedProgram::Worker { executable, .. } => (
                Command::new(executable.launch_path()?),
                Some(executable.clone()),
            ),
        };
        account.login_environment(&mut command, shell);
        if let AttachedProgram::Worker { mode_env, .. } = program {
            command.env(mode_env, "1");
        } else {
            self.inherit_process_env(&mut command).await;
        }
        command.envs(env.iter().map(|(key, value)| (key, value)));
        let home = account.home();
        let working_dir = if home.is_dir() {
            home
        } else {
            std::path::Path::new("/")
        };
        let progress = SpawnProgress::new()
            .map_err(|error| Status::internal(format!("preparing process start: {error}")))?;
        self.prepare_workload(
            &mut command,
            &account,
            working_dir,
            &progress,
            self.inner.guest_cgroups.as_deref(),
        )?;
        #[cfg(target_os = "linux")]
        if let Some(rules) = rules {
            // Attached helpers (including SFTP) have a separate entry point,
            // not the confined filesystem worker protocol.
            if executable.is_some() {
                return Err(Status::permission_denied(
                    "attached workers disabled under confinement",
                ));
            }
            rules.configure(&mut command, None)?;
        }
        Ok(AttachedCommand {
            command,
            admission: AttachedSpawn {
                _executable: executable,
                _operation: operation,
                _permit: self
                    .inner
                    .start_admission
                    .detached_starts
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Status::resource_exhausted("attached spawn limit"))?,
            },
        })
    }
}

#[cfg(all(test, unix))]
mod tests;
