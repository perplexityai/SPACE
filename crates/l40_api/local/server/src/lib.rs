//! Process host for one local SPACE deployment on macOS or Linux.
//!
//! The application supplies a private deployment directory. This service owns
//! its listener and shutdown, without registering an OS service or selecting a
//! machine-wide deployment. Sandbox control is a separate application contract.

use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::time::Duration;
use std::{path::PathBuf, sync::Arc};

use pplx_space_service_mutex::ServiceMutex;
use pplx_space_unix_socket_bind::{BindUnixSocketError, UnixSocketOptions, bind_unix_socket};
use pplx_space_unix_socket_path::UnixSocketPath;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;

mod api;
mod grace;
mod health;
mod idle;
mod launchd;
mod libkrun;
mod manager;
mod policy;
mod runtime_pid;
mod runtimes;
pub mod worker;
pub use runtimes::LocalRuntime;

pub use pplx_space_local_protocol::proto;
use proto::local_service_server::{LocalService, LocalServiceServer};

pub const SERVICE_NAME: &str = "space-local-svc";
pub const DEFAULT_CONTROLLER_GRACE: Duration = Duration::from_secs(600);

/// The socket's parent is the deployment directory and must already exist,
/// belong to the current user, and grant no group or other permissions.
#[derive(Clone, Debug)]
pub struct LocalRunConfig {
    socket: UnixSocketPath,
    state_directory: Option<PathBuf>,
    parent_lifetime: bool,
    controller_grace: Option<Duration>,
    libkrun_bundle: Option<PathBuf>,
    worker_policy_store: Option<PathBuf>,
    runtimes: Vec<LocalRuntime>,
    mode: LocalMode,
}

#[derive(Clone, Debug)]
enum LocalMode {
    Controller,
    Worker {
        workspace: PathBuf,
        lock: PathBuf,
        on_demand: bool,
    },
}

impl LocalRunConfig {
    pub fn new(socket: UnixSocketPath) -> Self {
        Self {
            socket,
            state_directory: None,
            parent_lifetime: false,
            controller_grace: None,
            libkrun_bundle: None,
            worker_policy_store: None,
            runtimes: Vec::new(),
            mode: LocalMode::Controller,
        }
    }
    pub fn with_state_directory(mut self, directory: Option<PathBuf>) -> Self {
        self.state_directory = directory;
        self
    }
    pub fn with_parent_lifetime(mut self, enabled: bool) -> Self {
        self.parent_lifetime = enabled;
        self
    }
    pub fn with_controller_grace(mut self, grace: Option<Duration>) -> Self {
        self.controller_grace = grace;
        self
    }
    pub fn with_worker(mut self, workspace: PathBuf, lock: PathBuf) -> Self {
        self.mode = LocalMode::Worker {
            workspace,
            lock,
            on_demand: false,
        };
        self
    }
    pub fn with_on_demand_worker(mut self, enabled: bool) -> Self {
        if let LocalMode::Worker { on_demand, .. } = &mut self.mode {
            *on_demand = enabled;
        }
        self
    }
    /// Supply the trusted development bundle for the Linux VM backend.
    pub fn with_libkrun_bundle(mut self, bundle: Option<PathBuf>) -> Self {
        self.libkrun_bundle = bundle;
        self
    }
    /// Attach this VM worker to its activation-fenced host policy record.
    pub fn with_worker_policy_store(mut self, path: Option<PathBuf>) -> Self {
        self.worker_policy_store = path;
        self
    }
    /// Enable these local adapters. Templates select their runtime.
    pub fn with_runtimes(mut self, runtimes: Vec<LocalRuntime>) -> Self {
        self.runtimes = runtimes;
        self
    }
    fn state_directory(&self) -> &std::path::Path {
        self.state_directory.as_deref().unwrap_or_else(|| {
            self.socket
                .as_path()
                .parent()
                .expect("absolute socket has a parent")
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RunLocalError {
    #[error(transparent)]
    Worker(#[from] worker::WorkerError),
    #[error("local controller failed: {0}")]
    Controller(#[from] tonic::Status),
    #[error("local controller task failed: {0}")]
    ControllerTask(#[source] tokio::task::JoinError),
    #[error("local deployment directory must be a real, owner-only directory owned by this user")]
    PrivateDirectoryRequired,
    #[error(
        "another listener already owns local SPACE socket {0}; use the existing controller or choose a separate private socket directory"
    )]
    SocketInUse(PathBuf),
    #[error("could not verify local SPACE socket ownership: {0}")]
    InspectSocket(#[source] std::io::Error),
    #[error("failed to inspect local deployment directory: {0}")]
    InspectDirectory(#[source] std::io::Error),
    #[error(transparent)]
    Ownership(#[from] pplx_space_service_mutex::AcquireError),
    #[error(transparent)]
    Bind(#[from] BindUnixSocketError),
    #[error("local socket binding task failed: {0}")]
    BindTask(#[source] tokio::task::JoinError),
    #[error("local gRPC server failed: {0}")]
    Serve(#[from] tonic::transport::Error),
    #[error("failed to configure local gRPC reflection: {0}")]
    Reflection(#[from] tonic_reflection::server::Error),
    #[error("local gRPC server did not drain within its shutdown budget")]
    DrainTimeout,
    #[error("failed to remove local deployment socket: {0}")]
    RemoveSocket(#[source] std::io::Error),
}

struct BoundLocalService {
    config: LocalRunConfig,
    listener: UnixListener,
    _ownership: Arc<DeploymentLocks>,
    socket_identity: (u64, u64),
}

struct DeploymentLocks {
    _guards: Vec<ServiceMutex>,
}

impl BoundLocalService {
    async fn bind(
        config: LocalRunConfig,
        shutdown: &CancellationToken,
    ) -> Result<Self, RunLocalError> {
        let parent = config
            .socket
            .as_path()
            .parent()
            .ok_or(RunLocalError::PrivateDirectoryRequired)?;
        let mut directories = std::collections::BTreeMap::new();
        for directory in [parent, config.state_directory()] {
            let metadata = tokio::fs::symlink_metadata(directory)
                .await
                .map_err(RunLocalError::InspectDirectory)?;
            if !metadata.is_dir()
                || metadata.uid() != nix::unistd::geteuid().as_raw()
                || metadata.permissions().mode() & 0o077 != 0
            {
                return Err(RunLocalError::PrivateDirectoryRequired);
            }
            directories.insert((metadata.dev(), metadata.ino()), directory);
        }
        // The endpoint directory also holds worker sockets; it is not shareable
        // between deployments. Lock both in inode order, once if they coincide.
        let mut guards = Vec::with_capacity(directories.len());
        for directory in directories.into_values() {
            guards.push(
                ServiceMutex::acquire(
                    directory.join("space-local.lock"),
                    shutdown.clone(),
                    Duration::from_millis(25),
                    Some(Duration::from_millis(250)),
                )
                .await?,
            );
        }
        let ownership = DeploymentLocks { _guards: guards };
        let socket = config.socket.clone();
        // Older split-directory controllers didn't take the endpoint lock.
        // Only reclaim a socket known to have no listener, never a slow peer.
        match tokio::fs::symlink_metadata(socket.as_path()).await {
            Ok(m) if m.file_type().is_socket() => match tokio::time::timeout(
                Duration::from_millis(250),
                tokio::net::UnixStream::connect(socket.as_path()),
            )
            .await
            {
                Ok(Err(e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                    ) => {}
                Ok(Err(e)) => return Err(RunLocalError::InspectSocket(e)),
                Ok(Ok(_)) | Err(_) => {
                    return Err(RunLocalError::SocketInUse(socket.as_path().to_owned()));
                }
            },
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(RunLocalError::InspectSocket(e));
            }
            _ => {}
        }
        let runtime = tokio::runtime::Handle::current();
        let (listener, ownership, socket_identity) = tokio::task::spawn_blocking(move || {
            let _entered = runtime.enter();
            // A canceled bind future must not release ownership while this
            // blocking task can still publish the socket.
            let listener = bind_unix_socket(socket.as_path(), UnixSocketOptions::new(0o600))?;
            let m = std::fs::symlink_metadata(socket.as_path())
                .map_err(RunLocalError::InspectSocket)?;
            Ok::<_, RunLocalError>((listener, ownership, (m.dev(), m.ino())))
        })
        .await
        .map_err(RunLocalError::BindTask)??;
        Ok(Self {
            config,
            listener,
            _ownership: Arc::new(ownership),
            socket_identity,
        })
    }

    async fn serve<T: LocalService>(
        self,
        api: T,
        shutdown: CancellationToken,
    ) -> Result<(), RunLocalError> {
        let (health, health_service) = pplx_space_grpc_server::grpc_health_service();
        health
            .set_service_status(SERVICE_NAME, tonic_health::ServingStatus::Serving)
            .await;
        let reflection = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(pplx_space_local_protocol::FILE_DESCRIPTOR_SET)
            .build_v1()?;
        let server = pplx_space_grpc_server::grpc_server_builder()
            .layer(pplx_space_grpc_server::grpc_trace_layer())
            .add_service(health_service)
            .add_service(reflection)
            .add_service(LocalServiceServer::new(api))
            .serve_with_incoming_shutdown(UnixListenerStream::new(self.listener), async {
                shutdown.cancelled().await;
                health
                    .set_service_status(SERVICE_NAME, tonic_health::ServingStatus::NotServing)
                    .await;
            });
        tracing::info!(socket = %self.config.socket.as_path().display(), "local SPACE service listening");
        let result = pplx_space_service_lifecycle::drain_server(
            SERVICE_NAME,
            &shutdown,
            Duration::from_secs(5),
            server,
        )
        .await;
        // Socket removal happens before releasing deployment ownership. A crash
        // can leave a socket behind; the next owner replaces it while locked.
        let path = self.config.socket.as_path();
        match tokio::fs::symlink_metadata(path).await {
            Ok(m) if m.file_type().is_socket() && (m.dev(), m.ino()) == self.socket_identity => {
                tokio::fs::remove_file(path)
                    .await
                    .map_err(RunLocalError::RemoveSocket)?
            }
            Ok(_) => tracing::warn!(?path, "socket path changed owners; leaving it in place"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(RunLocalError::InspectSocket(e)),
        }
        result.ok_or(RunLocalError::DrainTimeout)??;
        Ok(())
    }
}

pub async fn run(config: LocalRunConfig, shutdown: CancellationToken) -> Result<(), RunLocalError> {
    if config.parent_lifetime {
        worker::watch_parent(shutdown.clone()).map_err(worker::WorkerError::from)?;
    }
    if let LocalMode::Worker {
        workspace,
        lock,
        on_demand,
    } = &config.mode
    {
        let (report, observed) = tokio::sync::watch::channel(
            if config.libkrun_bundle.is_some() && config.worker_policy_store.is_some() {
                health::Gateway::Initializing
            } else {
                health::Gateway::NotConfigured
            },
        );
        let backend = async {
            if let Some(bundle) = &config.libkrun_bundle {
                libkrun::run_job(
                    bundle,
                    workspace,
                    config.socket.as_path(),
                    lock,
                    config.worker_policy_store.as_deref(),
                    &report,
                    &shutdown,
                )
                .await
            } else {
                worker::run(
                    workspace.clone(),
                    config.socket.clone(),
                    lock.clone(),
                    *on_demand,
                    shutdown.clone(),
                )
                .await
            }
        };
        tokio::pin!(backend);
        let expired = if let Some(grace) = config.controller_grace {
            tokio::select! {
                biased;
                result=&mut backend=>{result?;false}
                ()=shutdown.cancelled()=>{backend.await?;false}
                result=grace::until_expired(config.socket.as_path(),grace,observed)=>{
                    shutdown.cancel();
                    tracing::info!(socket=%config.socket.as_path().display(),"controller grace ended; stopping activation");
                    backend.await?;
                    result.map_err(worker::WorkerError::Io)?;
                    true
                }
            }
        } else {
            backend.await?;
            false
        };
        if shutdown.is_cancelled() && !config.parent_lifetime {
            let socket = config.socket.as_path();
            let body = if expired {
                grace::receipt(grace::generation(socket).map_err(worker::WorkerError::Io)?)
            } else {
                "drained\n".into()
            };
            let tmp = socket.with_extension("done-tmp");
            tokio::fs::write(&tmp, body)
                .await
                .map_err(worker::WorkerError::Io)?;
            tokio::fs::rename(tmp, socket.with_extension("clean"))
                .await
                .map_err(worker::WorkerError::Io)?;
        }
        return Ok(());
    }
    let _cancel_on_drop = shutdown.clone().drop_guard();
    let service = BoundLocalService::bind(config.clone(), &shutdown).await?;
    let (api, controller) =
        manager::open(config, Arc::clone(&service._ownership), shutdown.clone()).await?;
    let _ownership = Arc::clone(&service._ownership);
    let result = service.serve(api, shutdown.clone()).await;
    shutdown.cancel();
    controller.await.map_err(RunLocalError::ControllerTask)??;
    result
}

/// Host a local application API implementation using the same ownership,
/// transport, health, reflection, and shutdown as the standalone executable.
/// The supplied implementation owns validation, authorization, durable
/// operations, sandbox lifecycle, and runtime discovery.
pub async fn run_with_api<T: LocalService>(
    config: LocalRunConfig,
    api: T,
    shutdown: CancellationToken,
) -> Result<(), RunLocalError> {
    match BoundLocalService::bind(config, &shutdown).await {
        Ok(service) => service.serve(api, shutdown).await,
        Err(RunLocalError::Ownership(pplx_space_service_mutex::AcquireError::Cancelled)) => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
