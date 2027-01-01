//! The spaced guest daemon's service body: process-mode dispatch, telemetry,
//! the Tokio runtime, the environment-derived socket overrides, and the
//! readiness and shutdown loop around [`SpacedGuestService`]. This is what the
//! `spaced-svc` binary's `main` used to hold; the binary now only parses flags
//! and calls [`run`].

use crate::platform::unix::{
    HostConnectorType, RunFilesystemWorkerError, RunGuestServerError, SpacedGuestService,
    SpacedGuestServiceConfig, filesystem_worker_requested, run_filesystem_worker_from_environment,
};
#[cfg(not(target_os = "linux"))]
use std::os::unix::net::UnixDatagram;
#[cfg(target_os = "linux")]
use std::os::{
    linux::net::SocketAddrExt,
    unix::net::{SocketAddr, UnixDatagram},
};
use tokio_util::sync::CancellationToken;

/// The service name the guest daemon reports to telemetry.
pub const SERVICE_NAME: &str = "space-spaced-guest";

/// Everything [`run`] needs from the process that hosts it.
///
/// The daemon derives sockets from its environment by default. The
/// override exists for a host that already knows which
/// sockets the service should bind, which is how the in-process signal test
/// and an embedding `main` reach the service.
#[derive(Clone, Debug, Default)]
pub struct SpacedGuestRunConfig {
    /// Service configuration to serve. `None` derives it from the environment.
    pub service_config: Option<SpacedGuestServiceConfig>,
    /// Trusted launcher policy, independent of request and sandbox environments.
    #[cfg(target_os = "linux")]
    pub confinement: super::ConfinementMode,
}

/// Why the guest daemon returned without a clean shutdown.
#[derive(Debug, thiserror::Error)]
pub enum RunSpacedGuestError {
    #[error("failed to initialize {service} telemetry: {source}")]
    Telemetry {
        service: &'static str,
        #[source]
        source: pplx_space_observability::ObservabilityError,
    },
    #[error(transparent)]
    FilesystemWorker(#[from] RunFilesystemWorkerError),
    #[error("SFTP worker failed: {0}")]
    SftpWorker(#[source] std::io::Error),
    #[error("failed to build the spaced guest Tokio runtime: {0}")]
    Runtime(#[source] std::io::Error),
    #[error(transparent)]
    Serve(#[from] RunGuestServerError),
    #[error("failed to read image working directory: {0}")]
    WorkingDirectory(#[source] std::io::Error),
    #[error(transparent)]
    CreateService(#[from] crate::platform::unix::CreateSpacedGuestServiceError),
}

// With the 10s drain these bound daemon exit; `TimeoutStopSec` in the seed's
// spaced.service sits above their sum.
const TELEMETRY_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const RUNTIME_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Runs `spaced-svc` end to end: this owns the whole process, which is why the
/// binary's `main` is only a flag parser.
///
/// The filesystem worker subprocess mode is dispatched before anything else.
/// That process is this binary re-executed as a different identity to do
/// filesystem work; it reports [`crate::WORKER_SERVICE_NAME`] and must not take over
/// the daemon's systemd watchdog contract. Its private runtime and telemetry
/// start only after switching process credentials. The daemon's runtime,
/// [`SERVICE_NAME`] telemetry and signal-driven shutdown remain separate.
pub fn run(config: SpacedGuestRunConfig) -> Result<(), RunSpacedGuestError> {
    if crate::platform::unix::sftp_worker_requested() {
        return crate::platform::unix::run_sftp_worker().map_err(RunSpacedGuestError::SftpWorker);
    }
    if filesystem_worker_requested() {
        run_filesystem_worker_from_environment()?;
        return Ok(());
    }

    // Move into the supervisor cgroup before the runtime, telemetry or anything
    // else of size is allocated: memory stays charged to the cgroup it was
    // allocated in, so it would otherwise sit outside the supervisor leaf.
    if crate::platform::unix::native_vsock_available() {
        drop(crate::platform::unix::cgroup::GuestCgroups::initialize_for_process());
        #[cfg(target_os = "linux")]
        crate::platform::unix::memlock::lock_text();
    }

    block_on_bounded(
        async move {
            let telemetry =
                pplx_space_service_host::init_service(SERVICE_NAME).map_err(|source| {
                    RunSpacedGuestError::Telemetry {
                        service: SERVICE_NAME,
                        source,
                    }
                })?;
            // The guest's own logs reach no collector; the host's health probe
            // drains its WARN and ERROR callsites over the bridge instead.
            pplx_space_observability::warning_tap::enable();
            let shutdown = pplx_space_service_lifecycle::shutdown::shutdown_token();
            let result = serve(config, shutdown).await;
            if tokio::time::timeout(
                TELEMETRY_SHUTDOWN_TIMEOUT,
                pplx_space_service_host::shutdown_telemetry(telemetry),
            )
            .await
            .is_err()
            {
                tracing::warn!("telemetry shutdown deadline exceeded");
            }
            result
        },
        RUNTIME_SHUTDOWN_TIMEOUT,
    )
    .map_err(RunSpacedGuestError::Runtime)?
}

/// Runs `future` on a fresh multi-thread runtime, then shuts the runtime down
/// within `shutdown_timeout`. Dropping a runtime waits for blocking threads
/// without bound, and a thread can stay inside a child `spawn` past the drain
/// deadline; such threads are left behind, and the unit's cgroup kill reaps any
/// late child.
fn block_on_bounded<F: std::future::Future>(
    future: F,
    shutdown_timeout: std::time::Duration,
) -> std::io::Result<F::Output> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let output = runtime.block_on(future);
    runtime.shutdown_timeout(shutdown_timeout);
    Ok(output)
}

/// Serves the guest daemon on the caller's runtime until the service exits.
///
/// [`run`] is the entry point `spaced-svc` uses; this is the same body for a
/// caller that already owns a runtime, telemetry, and a shutdown token.
pub async fn serve(
    config: SpacedGuestRunConfig,
    shutdown: CancellationToken,
) -> Result<(), RunSpacedGuestError> {
    let service_config = match config.service_config {
        Some(config) => config,
        None => {
            let mut config = service_config_from_environment();
            config.default_working_dir =
                read_image_working_directory(std::path::Path::new("/etc/spaced/working-directory"))
                    .await
                    .map_err(RunSpacedGuestError::WorkingDirectory)?;
            config
        }
    };
    let service = SpacedGuestService::with_launch_config(
        shutdown.clone(),
        service_config,
        #[cfg(target_os = "linux")]
        config.confinement,
    )?;
    // systemd already ordered spaced.service after local-fs.target. The remaining
    // required readiness edge is binding the bridge-guest command listener; the
    // server marks SPACE-ready immediately after that bind succeeds, and only
    // then may the process report READY=1.
    let readiness_service = service.clone();
    let readiness = readiness_service.wait_until_listening();
    let service = service.run();
    tokio::pin!(readiness);
    tokio::pin!(service);
    let mut readiness_observed = false;

    loop {
        tokio::select! {
            result = &mut service => {
                shutdown.cancel();
                result?;
                break;
            }
            ready = &mut readiness, if !readiness_observed => {
                readiness_observed = true;
                if ready {
                    notify_systemd_ready();
                }
            }
        }
    }

    Ok(())
}

/// Build the guest service config, applying optional UDS-bridge overrides used
/// by the local (non-Firecracker) runtime. Both are test hooks (compiled in only
/// with the `test-hooks` feature) and additive: unset leaves the
/// Firecracker/vsock auto-detect defaults untouched.
fn service_config_from_environment() -> SpacedGuestServiceConfig {
    let mut config = SpacedGuestServiceConfig::default();
    if std::env::var("SPACE_SPACED_RETAIN_OUTPUT_WITH_EXIT").as_deref() == Ok("1") {
        config.output_retention = pplx_space_spaced_guest_execution::OutputRetention::ExitRecord;
    }
    if let Some(path) = pplx_space_test_hooks::test_hook_var("SPACE_SPACED_GUEST_BRIDGE_SOCKET") {
        config.bridge_socket_path = Some(std::path::PathBuf::from(path));
    }
    if let Some(path) =
        pplx_space_test_hooks::test_hook_var("SPACE_SPACED_GUEST_HOST_BRIDGE_SOCKET")
    {
        config.host_connector_type = HostConnectorType::Uds(std::path::PathBuf::from(path));
    }
    config
}

async fn read_image_working_directory(
    path: &std::path::Path,
) -> std::io::Result<Option<std::path::PathBuf>> {
    match tokio::fs::read_to_string(path).await {
        Ok(value) => {
            let path = std::path::PathBuf::from(value);
            if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "image working directory must be absolute and contain no NUL bytes",
                ));
            }
            Ok(Some(path))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn notify_systemd_ready() -> bool {
    let Some(notify_socket) = std::env::var_os("NOTIFY_SOCKET") else {
        tracing::debug!("NOTIFY_SOCKET not set; skipping systemd readiness notification");
        return false;
    };
    let socket_path = notify_socket.to_string_lossy();
    let payload = b"READY=1
STATUS=spaced-svc ready";
    let Ok(socket) = UnixDatagram::unbound() else {
        tracing::warn!("failed to create systemd notify socket");
        return false;
    };

    if let Err(error) = send_systemd_ready(&socket, &socket_path, payload) {
        tracing::warn!(%error, notify_socket = %socket_path, "failed to notify systemd readiness");
        return false;
    }
    tracing::info!(notify_socket = %socket_path, "reported readiness to systemd");
    true
}

#[cfg(target_os = "linux")]
fn send_systemd_ready(
    socket: &UnixDatagram,
    socket_path: &str,
    payload: &[u8],
) -> std::io::Result<usize> {
    if let Some(abstract_name) = socket_path.strip_prefix('@') {
        let address = SocketAddr::from_abstract_name(abstract_name.as_bytes())?;
        socket.send_to_addr(payload, &address)
    } else {
        socket.send_to(payload, socket_path)
    }
}

#[cfg(not(target_os = "linux"))]
fn send_systemd_ready(
    socket: &UnixDatagram,
    socket_path: &str,
    payload: &[u8],
) -> std::io::Result<usize> {
    socket.send_to(payload, socket_path)
}

#[cfg(test)]
mod tests;
