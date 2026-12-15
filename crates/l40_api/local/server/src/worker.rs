//! A local worker hosts the existing spaced process service. Only command
//! construction changes: every workload crosses the Seatbelt boundary.
use pplx_space_unix_socket_path::UnixSocketPath;
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;

pub const RUNTIME: &str = "seatbelt";
pub const TEMPLATE: &str = "host:default";

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("local worker I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Seatbelt is only available on macOS")]
    Unsupported,
    #[error("local worker failed: {0}")]
    Status(#[from] tonic::Status),
    #[error("local worker transport failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error(transparent)]
    Ownership(#[from] pplx_space_service_mutex::AcquireError),
    #[error(transparent)]
    Bind(#[from] pplx_space_unix_socket_bind::BindUnixSocketError),
    #[cfg(target_os = "macos")]
    #[error(transparent)]
    Execution(#[from] pplx_space_spaced_guest_execution::CreateExecutionServiceError),
    #[cfg(target_os = "macos")]
    #[error(transparent)]
    Drain(#[from] pplx_space_spaced_guest_execution::IncompleteExecutionDrain),
}

/// Parent processes keep stdin open without sending bytes. EOF also arrives
/// on a parent crash. The blocking reader owns no service state; its thread
/// ends on EOF or at process exit and never blocks a Tokio shutdown.
pub fn watch_parent(shutdown: CancellationToken) -> std::io::Result<()> {
    use std::io::Read;
    std::thread::Builder::new()
        .name("local-parent-lifetime".into())
        .spawn(move || {
            let _ = std::io::stdin().read(&mut [0u8; 1]);
            shutdown.cancel();
        })?;
    Ok(())
}

#[cfg(target_os = "macos")]
#[derive(Debug)]
struct SeatbeltLauncher {
    workspace: PathBuf,
}

#[cfg(target_os = "macos")]
impl pplx_space_spaced_guest_execution::ProcessLauncher for SeatbeltLauncher {
    fn command(&self, argv: &[String]) -> Result<tokio::process::Command, tonic::Status> {
        let (program, args) = argv
            .split_first()
            .ok_or_else(|| tonic::Status::invalid_argument("argv is empty"))?;
        let program = if program == "python3" {
            "/Library/Developer/CommandLineTools/usr/bin/python3"
        } else {
            program.as_str()
        };
        let mut command = tokio::process::Command::new("/usr/bin/sandbox-exec");
        command
            .arg("-D")
            .arg(format!("WORKSPACE={}", self.workspace.display()))
            .arg("-p")
            .arg(include_str!("seatbelt.sb"))
            .arg(program)
            .args(args);
        let limits = || {
            for (resource, soft, hard) in [
                (libc::RLIMIT_CPU, 5, 6),
                (libc::RLIMIT_FSIZE, 4 * 1024 * 1024, 4 * 1024 * 1024),
                (libc::RLIMIT_NOFILE, 128, 128),
                (libc::RLIMIT_CORE, 0, 0),
            ] {
                let limit = libc::rlimit {
                    rlim_cur: soft,
                    rlim_max: hard,
                };
                // SAFETY: the resource is valid and limit references a live C record.
                if unsafe { libc::setrlimit(resource, &limit) } != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        };
        // SAFETY: limits performs only async-signal-safe setrlimit calls after fork.
        unsafe {
            command.pre_exec(limits);
        }
        Ok(command)
    }
}

pub async fn probe(workspace: &Path) -> Result<(), WorkerError> {
    #[cfg(target_os = "macos")]
    {
        use pplx_space_spaced_guest_execution::ProcessLauncher;
        let mut command = SeatbeltLauncher {
            workspace: workspace.to_path_buf(),
        }
        .command(&["/usr/bin/true".into()])?;
        command
            .env_clear()
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null());
        let output = tokio::time::timeout(std::time::Duration::from_secs(3), command.output())
            .await
            .map_err(|_| tonic::Status::deadline_exceeded("Seatbelt probe timed out"))??;
        if !output.status.success() {
            return Err(tonic::Status::failed_precondition(
                "Seatbelt policy could not be applied on this host",
            )
            .into());
        }
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = workspace;
        Err(WorkerError::Unsupported)
    }
}

pub async fn run(
    workspace: PathBuf,
    socket: UnixSocketPath,
    lock: PathBuf,
    on_demand: bool,
    shutdown: CancellationToken,
) -> Result<(), WorkerError> {
    #[cfg(target_os = "macos")]
    {
        use pplx_space_common_core::types::GuestUserName;
        use pplx_space_spaced_guest_execution::{ExecutionService, ExecutionServiceConfig};
        use pplx_space_unix_socket_bind::{UnixSocketOptions, bind_unix_socket};
        use std::{sync::Arc, time::Duration};
        let _ownership = pplx_space_service_mutex::ServiceMutex::acquire(
            lock.clone(),
            shutdown.clone(),
            Duration::from_millis(25),
            Some(Duration::from_secs(5)),
        )
        .await?;
        let workspace = tokio::fs::canonicalize(workspace).await?;
        probe(&workspace).await?;
        let user = nix::unistd::User::from_uid(nix::unistd::geteuid())
            .map_err(std::io::Error::from)?
            .ok_or_else(|| {
                tonic::Status::failed_precondition("current user has no account record")
            })?;
        let execution = ExecutionService::with_config(
            shutdown.clone(),
            ExecutionServiceConfig {
                default_operation_user: GuestUserName::parse(user.name)
                    .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?,
                default_working_dir: Some(workspace.clone()),
                process_launcher: Some(Arc::new(SeatbeltLauncher { workspace })),
                ..Default::default()
            },
        )?;
        let listener = bind_unix_socket(socket.as_path(), UnixSocketOptions::new(0o600))?;
        let (_, health) = pplx_space_grpc_server::grpc_health_service();
        let server = pplx_space_grpc_server::grpc_server_builder()
            .add_service(health)
            .add_service(execution.process_grpc_service(execution.clone()))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::UnixListenerStream::new(listener),
                shutdown.cancelled(),
            );
        let drain = pplx_space_service_lifecycle::drain_server(
            "space-local-worker",
            &shutdown,
            Duration::from_secs(2),
            server,
        );
        tokio::pin!(drain);
        let served = tokio::select! {
            result = &mut drain => result,
            () = crate::idle::retire_when_idle(&execution, &lock, socket.as_path(), &shutdown), if on_demand => drain.await,
        };
        execution.cancel();
        execution.drain().await?;
        tokio::fs::remove_file(socket.as_path()).await?;
        if let Some(result) = served {
            result?;
        }
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (workspace, socket, lock, on_demand, shutdown);
        Err(WorkerError::Unsupported)
    }
}
