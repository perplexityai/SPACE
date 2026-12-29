//! Processes whose stdio the caller owns, such as SSH channels.
//!
//! They get the same workload placement, OOM score and credentials as
//! `Process.Start`, without its retained output, reconnect or retry records.

use pplx_space_guest_process::GuestUserName;
use pplx_space_pii::Pii;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tonic::Status;

use crate::identity::GuestAccount;
use crate::process::{
    DEFAULT_LOGIN_PATH, OwnedChild, SpawnProgress, reset_workload_oom_score, spawn_owned,
};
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
    /// Keeps the selected inode open until the child has executed it.
    _executable: Option<WorkerExecutable>,
}

impl AttachedCommand {
    pub fn command_mut(&mut self) -> &mut Command {
        &mut self.command
    }

    /// Spawn the command on a thread of its own, so a slow `exec` holds no
    /// runtime thread. A child the runtime cannot take over is killed and
    /// reaped, and the spawn fails.
    pub async fn spawn(self) -> std::io::Result<AttachedChild> {
        let (child, (stdin, stdout, stderr)) = spawn_owned(self.command, self._executable).await?;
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
        #[cfg(target_os = "linux")]
        if let Some(rules) = self.active_rules()? {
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
        command.env_clear();
        command.env("PATH", DEFAULT_LOGIN_PATH);
        command.env("HOME", account.home());
        command.env("USER", account.name().as_str());
        command.env("LOGNAME", account.name().as_str());
        command.env("SHELL", shell);
        if let AttachedProgram::Worker { mode_env, .. } = program {
            command.env(mode_env, "1");
        } else {
            let process_env = self.inner.process_env.read().await.clone();
            command.envs(
                process_env
                    .as_map()
                    .iter()
                    .map(|(key, value)| (key.as_str(), Pii::new(value).expose_pii().expose())),
            );
        }
        command.envs(env.iter().map(|(key, value)| (key, value)));

        // Placement and the OOM score need root, so both come before the
        // credential drop. Hooks run in registration order.
        if let Some(cgroups) = self.inner.guest_cgroups.as_ref() {
            cgroups.place_spawned_workload(&mut command);
        }
        reset_workload_oom_score(&mut command);
        let home = account.home();
        let working_dir = if home.is_dir() {
            home.to_path_buf()
        } else {
            std::path::PathBuf::from("/")
        };
        let progress = SpawnProgress::new()
            .map_err(|error| Status::internal(format!("preparing process start: {error}")))?;
        account.configure_child_credentials(
            &mut command,
            self.inner.identity_policy,
            &working_dir,
            &progress,
        )?;
        #[cfg(target_os = "linux")]
        if let Some(rules) = self.active_rules()? {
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
            _executable: executable,
        })
    }
}

#[cfg(all(test, unix))]
mod tests;
