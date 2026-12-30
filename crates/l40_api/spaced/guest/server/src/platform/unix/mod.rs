//! Guest execution services for processes, filesystems, watches, and port forwarding.
//!
//! Filesystem retry authority lives in the router; Linux identity workers isolate
//! credentials and failures. Direct execution preserves other-platform boundaries.
//! Caller disconnect does not cancel accepted process starts or owned mutations.
//! Service cancellation closes admission, terminates process groups, and drains
//! owned work for at most ten seconds. OS-blocked cleanup can outlive that budget.
//! Snapshot/resume does not cancel the service. Retry records are not durable
//! across daemon restart. Watch overflow requires rescan, never silent truncation.
//!
//! `ExecutionService` owns process and filesystem operations independently of
//! listeners and guest startup. The guest daemon uses that same service and adds
//! readiness, host communication, port forwarding, and guest cgroup setup.
//! The `spaced-svc` binary calls `run` from the `service-entrypoint` feature.

#[tonic::async_trait]
impl BridgeGuestSsh for SpacedGuestService {
    type RelayStream = tokio_stream::wrappers::ReceiverStream<
        Result<pplx_space_spaced_guest_protocol::proto::bridge_guest::SshRelayFrame, Status>,
    >;

    async fn relay(
        &self,
        request: Request<
            tonic::Streaming<pplx_space_spaced_guest_protocol::proto::bridge_guest::SshRelayFrame>,
        >,
    ) -> Result<Response<Self::RelayStream>, Status> {
        // Held until the session ends, so an update waits for it and none
        // starts during maintenance.
        let admission = self.inner.execution.admit_external_operation()?;
        ssh::handle_ssh_relay(
            admission,
            Arc::clone(&self.inner.ssh),
            self.inner.shutdown.clone(),
            request,
        )
        .await
    }
}

#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

use pplx_space_connection_admission::{
    ConnectionAdmissionConfig, ConnectionAdmissionFailure, ConnectionAdmissionObservation,
    admit_connections,
};
use pplx_space_spaced_client::lazy_client::FailedGeneration;
use pplx_space_spaced_client::{
    DEFAULT_COMMAND_RETRY_POLICY, LazyClient, RetryContext, RetryPolicy,
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::meta_server::{
    Meta as BridgeGuestMeta, MetaServer as BridgeGuestMetaServer,
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::networking_server::NetworkingServer as BridgeGuestNetworkingServer;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::process_server::Process;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::ssh_server::{
    Ssh as BridgeGuestSsh, SshServer as BridgeGuestSshServer,
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_server::VolumesServer as BridgeGuestVolumesServer;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    ClockSyncStatus, CloseStdinRequest, CloseStdinResponse, ConfigureGuestRequest,
    ConfigureGuestResponse, ConfigureProcessEnvRequest, ConfigureProcessEnvResponse,
    ConnectProcessRequest, FlushFilesystemsRequest, FlushFilesystemsResponse,
    GuestDiagnosticCallsite, ListProcessesRequest, NotifyResumeRequest, NotifyResumeResponse,
    PingRequest as BridgeGuestPingRequest, PingResponse as BridgeGuestPingResponse,
    PrivilegeElevation as ProtoPrivilegeElevation, ResizePtyRequest, ResizePtyResponse,
    SendInputRequest, SendInputResponse, SendSignalRequest, SendSignalResponse, StartRequest,
    WaitReadyRequest as BridgeGuestWaitReadyRequest,
    WaitReadyResponse as BridgeGuestWaitReadyResponse,
};
use pplx_space_spaced_guest_protocol::proto::volumes::{
    GetVolumeSlotRequest, GetVolumeSlotResponse,
};
use pplx_space_spaced_guest_protocol::{parse_env, validate_duration};
use pplx_space_spaced_protocol::proto::bridge_host::meta_client::MetaClient as BridgeHostClient;
use pplx_space_spaced_protocol::proto::bridge_host::volume_slots_client::VolumeSlotsClient as BridgeHostVolumeSlotsClient;
use pplx_space_spaced_protocol::proto::bridge_host::{
    ActivityState as BridgeHostActivityState,
    RequestActiveForRequest as BridgeHostRequestActiveForRequest,
    RequestActiveForResponse as BridgeHostRequestActiveForResponse,
    RequestShutdownRequest as BridgeHostShutdownRequest,
    RequestShutdownResponse as BridgeHostShutdownResponse,
    SetActivityStateRequest as BridgeHostSetActivityStateRequest,
    SetActivityStateResponse as BridgeHostSetActivityStateResponse,
};
use pplx_space_spaced_protocol::proto::guest::meta_server::{
    Meta as LocalMeta, MetaServer as LocalMetaServer,
};
use pplx_space_spaced_protocol::proto::guest::{
    ActivityState as LocalActivityState, PingRequest, PingResponse,
    RequestActiveForRequest as LocalRequestActiveForRequest,
    RequestActiveForResponse as LocalRequestActiveForResponse,
    RequestShutdownRequest as LocalShutdownRequest,
    RequestShutdownResponse as LocalShutdownResponse,
    SetActivityStateRequest as LocalSetActivityStateRequest,
    SetActivityStateResponse as LocalSetActivityStateResponse,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use pplx_space_guest_process::GuestUserName;
const BRIDGE_HOST_CALL_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_BRIDGE_HOST_CALLS: usize = 32;
const LOCAL_GUEST_SOCKET_MODE: u32 = 0o666;
// Physical transports are admitted separately from RPC work. A guest process
// can keep an HTTP/2 connection idle without reaching a tower request layer,
// so these limits must leave descriptor capacity for process pipes, filesystem
// workers, port-forward listeners, and active forwarded connections.
const MAX_LOCAL_GUEST_CONNECTIONS: usize = 256;
const MAX_BRIDGE_GUEST_CONNECTIONS: usize = 64;
const MAX_LOCAL_GUEST_STREAMS: u32 = 64;
// Leave room for identity-worker watches and process/file streams without
// starving control RPCs sharing their HTTP/2 channel.
const MAX_BRIDGE_GUEST_STREAMS: u32 = 2048;
/// How long an accepted connection may hold its admission slot without
/// sending an HTTP/2 preface. A peer that never speaks HTTP/2 would otherwise
/// keep a slot for as long as its socket stays open.
pub const DEFAULT_GUEST_HTTP2_PREFACE_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_NON_GRPC_DESCRIPTOR_RESERVE: usize = 2048;
// Must match spaced.service's LimitNOFILE in
// templates/firecracker/seed/rootfs-builder.sh.
const SPACED_GUEST_NOFILE_LIMIT: usize = 4096;
const _: () = assert!(
    MAX_LOCAL_GUEST_CONNECTIONS + MAX_BRIDGE_GUEST_CONNECTIONS + MIN_NON_GRPC_DESCRIPTOR_RESERVE
        <= SPACED_GUEST_NOFILE_LIMIT
);

// A silent long-running stream is healthy if its transport answers PINGs.
// Only dead peers expire; no request timeout or connection age is imposed.
fn guest_grpc_server_builder(max_streams: u32) -> pplx_space_common_grpc::GrpcServer {
    pplx_space_common_grpc::grpc_server_builder()
        // Bound incomplete requests before method-level admission/decoding.
        .max_concurrent_streams(max_streams)
        .http2_keepalive_interval(Some(Duration::from_secs(10)))
        .http2_keepalive_timeout(Some(Duration::from_secs(5)))
}

fn observe_connection_admission(
    listener: &'static str,
    observation: ConnectionAdmissionObservation,
) {
    if !observation.is_diagnostic_sample() {
        return;
    }
    let event = observation.event();
    pplx_space_grpc_metrics::server_connection_admission(
        listener,
        event.as_str(),
        event.reason().map_or("none", |reason| reason.as_str()),
    );
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectBridgeHostError {
    #[error(transparent)]
    Uds(#[from] pplx_space_spaced_client::UdsConnectError),
    #[error(transparent)]
    Vsock(#[from] pplx_space_spaced_client::VsockConnectError),
}

#[derive(Debug, thiserror::Error)]
pub enum RunLocalGuestServerError {
    #[error("failed to bind local guest unix socket: {0}")]
    Bind(#[from] pplx_space_spaced_client::BindUdsError),
    #[error("local guest gRPC server failed: {0}")]
    Serve(#[source] tonic::transport::Error),
    #[error(transparent)]
    Admission(#[from] ConnectionAdmissionFailure),
}

#[derive(Debug, thiserror::Error)]
pub enum RunBridgeGuestServerError {
    #[error("failed to bind bridge guest vsock: {0}")]
    BindVsock(#[source] std::io::Error),
    #[error(transparent)]
    BindUds(#[from] pplx_space_spaced_client::BindUdsError),
    #[error("bridge guest gRPC server failed: {0}")]
    Serve(#[source] tonic::transport::Error),
    #[error(transparent)]
    Admission(#[from] ConnectionAdmissionFailure),
}

#[derive(Debug, thiserror::Error)]
pub enum RunGuestServerError {
    #[error("guest update startup failed: {0}")]
    Update(#[source] tonic::Status),
    #[error("local guest server failed: {0}")]
    Local(#[source] RunLocalGuestServerError),
    #[error("bridge guest server failed: {0}")]
    Bridge(#[source] RunBridgeGuestServerError),
}

mod cgroup;
#[cfg(target_os = "linux")]
pub use pplx_space_spaced_guest_execution::{Confinement, ConfinementMode, LandlockPolicy};
pub use pplx_space_spaced_guest_execution::{
    ExecutionService, ExecutionServiceConfig, FilesystemExecutionMode, RunFilesystemWorkerError,
    WORKER_SERVICE_NAME, filesystem_worker_requested, run_filesystem_worker_from_environment,
};
mod guest_config;
mod local_admission;
#[cfg(all(target_os = "linux", feature = "service-entrypoint"))]
mod memlock;
mod meta;
mod networking;
mod ssh;
#[cfg(any(feature = "service-entrypoint", test))]
mod ssh_sftp;
use pplx_space_spaced_guest_port_forward as port_forward;
#[cfg(feature = "service-entrypoint")]
pub(crate) use ssh_sftp::{run_sftp_worker, sftp_worker_requested};
#[cfg(test)]
mod transport;
#[path = "../../maintenance.rs"]
mod update;
mod update_backend;
mod volumes;
pub use volumes::GuestVolumes;

/// Internal diagnostics support; not part of the stable guest service API.
#[cfg(feature = "loopback-diagnostic")]
pub mod loopback_diagnostic {
    pub use crate::platform::unix::port_forward::LoopbackBridgeManager;
}
mod process;
#[cfg(feature = "service-entrypoint")]
mod run;

#[cfg(feature = "service-entrypoint")]
pub use run::{RunSpacedGuestError, SERVICE_NAME, SpacedGuestRunConfig, run, serve};

use port_forward::LoopbackBridgeManager;

const HOST_CONNECTION_PORT: u32 = pplx_space_spaced_guest_protocol::BRIDGE_HOST_VSOCK_PORT;
const GUEST_BRIDGE_PORT: u32 = pplx_space_spaced_guest_protocol::BRIDGE_GUEST_VSOCK_PORT;

/// A request refused before any of its work started: an admission limit, or
/// the guest shutting down. The status says so on the wire, with a retry hint,
/// so hops return it to the caller instead of retrying it, and the caller knows
/// this request did nothing.
pub(crate) fn refused(status: Status) -> Status {
    pplx_space_common_grpc::refused_before_start(status, REFUSAL_RETRY_AFTER)
}

// Admission slots free as in-flight requests finish; a second is a fair wait,
// and long enough for a restarting guest to come back.
const REFUSAL_RETRY_AFTER: Duration = Duration::from_secs(1);

pub(crate) fn native_vsock_available() -> bool {
    cfg!(target_os = "linux") && std::path::Path::new("/dev/vsock").exists()
}

#[cfg(target_os = "linux")]
fn read_guest_uptime() -> Option<prost_types::Duration> {
    let time = nix::time::clock_gettime(nix::time::ClockId::CLOCK_BOOTTIME).ok()?;
    if time.tv_sec() < 0 || time.tv_nsec() < 0 || time.tv_nsec() >= 1_000_000_000 {
        return None;
    }

    Some(prost_types::Duration {
        seconds: time.tv_sec(),
        nanos: time.tv_nsec() as i32,
    })
}

#[cfg(not(target_os = "linux"))]
fn read_guest_uptime() -> Option<prost_types::Duration> {
    None
}

#[derive(Clone, Debug, Default)]
pub enum HostConnectorType {
    #[default]
    Auto,
    Uds(PathBuf),
    Vsock,
}

#[derive(Clone, Debug)]
pub struct SpacedGuestServiceConfig {
    pub host_connector_type: HostConnectorType,
    pub local_socket_path: Option<PathBuf>,
    pub bridge_socket_path: Option<PathBuf>,
    pub guest_uptime_source: fn() -> Option<prost_types::Duration>,
    /// What a diagnostic-draining bridge Ping reports as used memory, in bytes.
    /// Configurable so a test can fix the value or its absence; the deployed
    /// configuration reads `/proc/meminfo`.
    pub guest_memory_used_source: fn() -> Option<u64>,
    pub default_operation_user: GuestUserName,
    /// Image WORKDIR; explicit process cwd takes precedence.
    pub default_working_dir: Option<PathBuf>,
    pub filesystem_execution: FilesystemExecutionMode,
    /// Grace before escalating cancellation of filesystem work. Configurable so
    /// a test can observe the escalation without waiting out the deployed
    /// deadline; the deployed configuration never moves it.
    pub cancellation_grace: std::time::Duration,
    /// See [`DEFAULT_GUEST_HTTP2_PREFACE_TIMEOUT`]. Configurable so a test can
    /// observe a slot being recycled without waiting out the deployed
    /// deadline; the deployed configuration never moves it.
    pub http2_preface_timeout: Duration,
    /// The guest's volume mounts. `None` is a guest that cannot mount volumes:
    /// it refuses each volume request. No guest claims the operation yet.
    pub volumes: Option<GuestVolumes>,
}

/// Only a Linux guest can mount volumes.
fn default_volumes() -> Option<GuestVolumes> {
    #[cfg(target_os = "linux")]
    {
        Some(GuestVolumes::new(
            pplx_space_spaced_guest_volume_mount::LinuxSystem::new(),
        ))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

impl Default for SpacedGuestServiceConfig {
    fn default() -> Self {
        let execution = ExecutionServiceConfig::default();
        Self {
            host_connector_type: HostConnectorType::default(),
            local_socket_path: Some(
                pplx_space_guest_process::linux::paths::default_guest_uds_path(
                    pplx_space_guest_process::linux::paths::SPACED_GUEST_SOCKET_FILE,
                ),
            ),
            bridge_socket_path: Some(pplx_space_spaced_client::default_bridge_guest_uds_path()),
            guest_uptime_source: read_guest_uptime,
            guest_memory_used_source: meta::guest_memory_used_bytes,
            default_operation_user: execution.default_operation_user,
            default_working_dir: execution.default_working_dir,
            filesystem_execution: execution.filesystem_execution,
            cancellation_grace: execution.cancellation_grace,
            http2_preface_timeout: DEFAULT_GUEST_HTTP2_PREFACE_TIMEOUT,
            volumes: default_volumes(),
        }
    }
}

#[derive(Clone)]
pub struct SpacedGuestService {
    inner: Arc<SpacedGuestServiceInner>,
}

impl std::fmt::Debug for SpacedGuestService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpacedGuestService")
            .field("shutting_down", &self.inner.shutdown.is_cancelled())
            .finish_non_exhaustive()
    }
}

struct SpacedGuestServiceInner {
    update: update::UpdateRuntime,
    shutdown: CancellationToken,
    filesystem_flush_slots: Arc<Semaphore>,
    host_connector_type: HostConnectorType,
    bridge_host_channel: LazyClient<tonic::transport::Channel>,
    bridge_host_calls: Arc<Semaphore>,
    /// The questions about volume slots, apart from the other calls to the
    /// host: a guest whose other calls are at their bound still learns what
    /// a slot holds. A volume call asks one question at a time, so there is
    /// one permit for each volume call that may run.
    volume_slot_questions: Arc<Semaphore>,
    bridge_retry_policy: RetryPolicy,
    local_socket_path: Option<PathBuf>,
    bridge_socket_path: Option<PathBuf>,
    http2_preface_timeout: Duration,
    guest_uptime_source: fn() -> Option<prost_types::Duration>,
    guest_memory_used_source: fn() -> Option<u64>,
    guest_memory_read_slots: Arc<Semaphore>,
    ready: watch::Sender<bool>,
    ready_events: watch::Sender<u64>,
    loopback_bridge: LoopbackBridgeManager,
    /// Random per-process token regenerated each time spaced-guest-svc
    /// starts. Surfaced in `OpenLoopbackBridgeResponse.service_generation` so
    /// host-side reconcilers can detect guest restarts (which drop the
    /// in-memory authorized port set) and re-apply port bridges.
    service_generation: String,
    execution: ExecutionService,
    guest_config: guest_config::GuestConfigController,
    ssh: Arc<ssh::SshRuntime>,
    volumes: Option<GuestVolumes>,
}

#[derive(Debug, thiserror::Error)]
pub enum CreateSpacedGuestServiceError {
    #[error(transparent)]
    WorkerExecutable(#[from] pplx_space_spaced_guest_execution::OpenWorkerExecutableError),
    #[error(transparent)]
    Execution(#[from] pplx_space_spaced_guest_execution::CreateExecutionServiceError),
}

impl SpacedGuestService {
    pub fn new(shutdown: CancellationToken) -> Result<Self, CreateSpacedGuestServiceError> {
        Self::with_config(shutdown, SpacedGuestServiceConfig::default())
    }

    /// Construct the daemon and select its worker artifact before serving requests.
    ///
    /// # Errors
    ///
    /// Linux identity mode returns an error if `/proc/self/exe` cannot be opened
    /// or validated. This intentionally fails daemon startup before readiness,
    /// rather than accepting a guest whose first filesystem request cannot launch
    /// a worker. Unsupported execution configurations also return an error.
    pub fn with_config(
        shutdown: CancellationToken,
        config: SpacedGuestServiceConfig,
    ) -> Result<Self, CreateSpacedGuestServiceError> {
        Self::with_launch_config(
            shutdown,
            config,
            #[cfg(target_os = "linux")]
            ConfinementMode::Disabled,
        )
    }

    fn with_launch_config(
        shutdown: CancellationToken,
        config: SpacedGuestServiceConfig,
        #[cfg(target_os = "linux")] confinement: ConfinementMode,
    ) -> Result<Self, CreateSpacedGuestServiceError> {
        use pplx_space_spaced_guest_execution::IdentityPolicy;
        let identity_policy = IdentityPolicy::Guest;
        #[cfg(target_os = "linux")]
        let identity_policy = if !matches!(confinement, ConfinementMode::Disabled) {
            IdentityPolicy::Restricted
        } else {
            identity_policy
        };
        // Only the daemon chooses to re-enter its own worker-mode entrypoint.
        // Pin the running inode, including when its on-disk path was replaced.
        #[cfg(target_os = "linux")]
        let worker_executable = match config.filesystem_execution {
            FilesystemExecutionMode::IdentityWorkers => Some(
                pplx_space_spaced_guest_execution::WorkerExecutable::open("/proc/self/exe")?,
            ),
            FilesystemExecutionMode::Direct => None,
        };
        #[cfg(not(target_os = "linux"))]
        let worker_executable = None;
        // Only the packaged entrypoint dispatches the SFTP worker mode; another
        // host's executable would start a second daemon instead.
        let sftp_executable = worker_executable
            .clone()
            .filter(|_| cfg!(feature = "service-entrypoint"));
        // Only initialize cgroups inside a Firecracker guest, including custom
        // daemon entrypoints. The execution service receives placement only.
        let guest_cgroups = if native_vsock_available() {
            let cgroups = cgroup::GuestCgroups::initialize_for_process();
            cgroup::GuestCgroups::report_process_setup();
            #[cfg(all(target_os = "linux", feature = "service-entrypoint"))]
            memlock::report();
            cgroups
        } else {
            None
        };
        let (ready, _) = watch::channel(false);
        let (ready_events, _) = watch::channel(0);
        let loopback_bridge = LoopbackBridgeManager::new(shutdown.clone());
        let service_generation = uuid::Uuid::now_v7().to_string();
        let execution = ExecutionService::with_cgroups(
            shutdown.clone(),
            ExecutionServiceConfig {
                default_operation_user: config.default_operation_user.clone(),
                default_working_dir: config.default_working_dir.clone(),
                filesystem_execution: config.filesystem_execution,
                cancellation_grace: config.cancellation_grace,
                guest_memory_bytes: meta::guest_mem_total_bytes(),
                worker_executable,
                identity_policy,
                #[cfg(target_os = "linux")]
                confinement,
                ..Default::default()
            },
            guest_cgroups.map(|cgroups| Arc::clone(&cgroups.placement)),
        )?;
        loopback_bridge.set_execution_admission(execution.clone());
        let ssh = Arc::new(ssh::SshRuntime::new(ssh::SshLauncher {
            execution: execution.clone(),
            sftp_worker: sftp_executable,
        }));
        Ok(Self {
            inner: Arc::new(SpacedGuestServiceInner {
                update: update::UpdateRuntime::new(),
                shutdown,
                filesystem_flush_slots: Arc::new(Semaphore::new(1)),
                host_connector_type: config.host_connector_type,
                bridge_host_channel: LazyClient::new(),
                bridge_host_calls: Arc::new(Semaphore::new(MAX_CONCURRENT_BRIDGE_HOST_CALLS)),
                volume_slot_questions: Arc::new(Semaphore::new(
                    volumes::MAX_CONCURRENT_VOLUME_CALLS,
                )),
                bridge_retry_policy: DEFAULT_COMMAND_RETRY_POLICY,
                local_socket_path: config.local_socket_path,
                bridge_socket_path: config.bridge_socket_path,
                http2_preface_timeout: config.http2_preface_timeout,
                guest_uptime_source: config.guest_uptime_source,
                guest_memory_used_source: config.guest_memory_used_source,
                guest_memory_read_slots: Arc::new(Semaphore::new(1)),
                ready,
                ready_events,
                loopback_bridge,
                service_generation,
                execution,
                guest_config: guest_config::GuestConfigController::new(
                    config.default_operation_user,
                ),
                ssh,
                volumes: config.volumes,
            }),
        })
    }

    pub fn ready(&self) {
        if self.inner.update.trial_gated() {
            return;
        }
        self.inner.ready.send_replace(true);
        self.emit_ready_event();
    }

    /// Waits until the bridge-guest listener has bound, or returns `false` if
    /// service shutdown wins the race. The service binary uses this exact edge
    /// for its systemd readiness notification.
    pub async fn wait_until_listening(&self) -> bool {
        if *self.inner.ready.borrow() {
            return true;
        }
        let mut ready = self.inner.ready.subscribe();
        loop {
            if *ready.borrow_and_update() {
                return true;
            }
            tokio::select! {
                result = ready.changed() => {
                    if result.is_err() {
                        return false;
                    }
                }
                _ = self.inner.shutdown.cancelled() => return false,
            }
        }
    }

    fn ready_after_bridge_guest_listening(&self) {
        self.ready();
        tracing::info!("spaced guest bridge is listening; guest userland is ready");
    }

    fn require_ready(&self) -> Result<(), Status> {
        if self.inner.shutdown.is_cancelled() {
            return Err(crate::platform::unix::refused(Status::unavailable(
                "guest shutting down",
            )));
        }
        if *self.inner.ready.borrow() {
            Ok(())
        } else {
            Err(Status::failed_precondition("guest_not_ready"))
        }
    }

    pub async fn request_host_shutdown(
        &self,
        reason: Option<String>,
    ) -> Result<BridgeHostShutdownResponse, Status> {
        self.call_bridge_host("bridge_host_request_shutdown", |mut client| {
            let reason = reason.clone();
            async move {
                client
                    .request_shutdown(BridgeHostShutdownRequest { reason })
                    .await
            }
        })
        .await
    }

    pub async fn set_host_activity_state(
        &self,
        state: BridgeHostActivityState,
    ) -> Result<BridgeHostSetActivityStateResponse, Status> {
        self.call_bridge_host("bridge_host_set_activity_state", |mut client| async move {
            client
                .set_activity_state(BridgeHostSetActivityStateRequest {
                    state: state.into(),
                })
                .await
        })
        .await
    }

    pub async fn request_host_active_for(
        &self,
        hold_for: Duration,
    ) -> Result<BridgeHostRequestActiveForResponse, Status> {
        self.call_bridge_host("bridge_host_request_active_for", |mut client| async move {
            client
                .request_active_for(BridgeHostRequestActiveForRequest {
                    hold_for: Some(pplx_space_spaced_guest_protocol::duration_to_proto(
                        hold_for,
                    )?),
                })
                .await
        })
        .await
    }

    pub async fn run(self) -> Result<(), RunGuestServerError> {
        self.prepare_update_startup()
            .await
            .map_err(RunGuestServerError::Update)?;
        tracing::info!(
            guest_socket_path = ?self.inner.local_socket_path,
            bridge_guest_socket_path = ?self.inner.bridge_socket_path,
            "spaced guest service started"
        );
        // Resolve the loopback bridge's external bind IP off the request
        // path so the first OpenLoopbackBridge call doesn't pay for the
        // up-to-5 s autodetect retry loop on top of its own wait_timeout.
        self.inner.loopback_bridge.spawn_warm();
        let local_server = self.clone().run_local_server();
        let bridge_server = self.clone().run_bridge_guest_server();
        self.serve_until_shutdown(local_server, bridge_server).await
    }

    async fn serve_until_shutdown(
        &self,
        local_server: impl std::future::Future<Output = Result<(), RunLocalGuestServerError>>,
        bridge_server: impl std::future::Future<Output = Result<(), RunBridgeGuestServerError>>,
    ) -> Result<(), RunGuestServerError> {
        tokio::pin!(local_server);
        tokio::pin!(bridge_server);

        let shutdown = self.inner.shutdown.clone();
        let (mut result, local_done, bridge_done) = tokio::select! {
            result = &mut local_server => (result.map_err(RunGuestServerError::Local), true, false),
            result = &mut bridge_server => (result.map_err(RunGuestServerError::Bridge), false, true),
            _ = shutdown.cancelled() => (Ok(()), false, false),
        };
        shutdown.cancel();
        // Retain completed failures even if another owner exhausts the drain budget.
        let mut local_error = None;
        let mut bridge_error = None;
        let drain = async {
            tokio::join!(
                async {
                    if let Err(error) = self.inner.execution.drain().await {
                        tracing::warn!(%error, "guest execution cleanup remains pending");
                    }
                },
                self.inner.loopback_bridge.shutdown(),
                self.inner.update.drain(),
                async {
                    if !local_done {
                        local_error = local_server.await.err();
                    }
                },
                async {
                    if !bridge_done {
                        bridge_error = bridge_server.await.err();
                    }
                },
            );
        };
        if tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .is_err()
        {
            tracing::warn!("guest shutdown drain deadline exceeded; OS cleanup may remain pending");
        }
        for error in [
            local_error.map(RunGuestServerError::Local),
            bridge_error.map(RunGuestServerError::Bridge),
        ]
        .into_iter()
        .flatten()
        {
            tracing::warn!(%error, "guest listener failed while draining");
            if result.is_ok() {
                result = Err(error);
            }
        }

        tracing::info!("spaced guest service stopped");
        result
    }

    async fn connect_bridge_host(
        &self,
    ) -> Result<tonic::transport::Channel, ConnectBridgeHostError> {
        match &self.inner.host_connector_type {
            HostConnectorType::Auto if native_vsock_available() => {
                let channel = pplx_space_spaced_client::connect_vsock_channel(
                    "spaced bridge host",
                    tokio_vsock::VMADDR_CID_HOST,
                    HOST_CONNECTION_PORT,
                )
                .await?;
                Ok(channel)
            }
            HostConnectorType::Auto => {
                let path = pplx_space_spaced_client::default_bridge_host_uds_path();
                let channel =
                    pplx_space_spaced_client::connect_uds_channel("spaced bridge host", &path)
                        .await?;
                Ok(channel)
            }
            HostConnectorType::Uds(path) => {
                let channel =
                    pplx_space_spaced_client::connect_uds_channel("spaced bridge host", path)
                        .await?;
                Ok(channel)
            }
            HostConnectorType::Vsock => {
                let channel = pplx_space_spaced_client::connect_vsock_channel(
                    "spaced bridge host",
                    tokio_vsock::VMADDR_CID_HOST,
                    HOST_CONNECTION_PORT,
                )
                .await?;
                Ok(channel)
            }
        }
    }

    async fn call_bridge_host_response<T, F, Fut>(
        &self,
        command: &'static str,
        call: F,
    ) -> Result<Response<T>, Status>
    where
        F: Fn(BridgeHostClient<tonic::transport::Channel>) -> Fut + Clone,
        Fut: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        let calls = &self.inner.bridge_host_calls;
        self.call_bridge_host_service(command, calls, BridgeHostClient::new, call, None)
            .await
    }

    /// Calls one service of the bridge host. Every service shares the one
    /// connection; `client` makes the service's client over it. The call holds
    /// a permit of `calls`, and is refused when none is free. A call that
    /// is cut at the end of `left`, the time its caller has, drops the
    /// connection it was on: that may be what did not answer.
    async fn call_bridge_host_service<C, T, F, Fut>(
        &self,
        command: &'static str,
        calls: &Arc<Semaphore>,
        client: fn(tonic::transport::Channel) -> C,
        call: F,
        until: Option<tokio::time::Instant>,
    ) -> Result<Response<T>, Status>
    where
        F: Fn(C) -> Fut + Clone,
        Fut: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        let _call_permit = calls.clone().try_acquire_owned().map_err(|_| {
            crate::platform::unix::refused(Status::resource_exhausted(
                "too many concurrent bridge-host calls",
            ))
        })?;
        let failed_generation = FailedGeneration::default();
        let answer = pplx_space_spaced_client::retry_status_with_context_and_retry_hook(
            "spaced bridge host",
            command,
            self.inner.bridge_retry_policy,
            RetryContext::with_timeout(BRIDGE_HOST_CALL_TIMEOUT)
                .with_cancellation(self.inner.shutdown.clone()),
            || {
                let call = call.clone();
                let failed_generation = &failed_generation;
                async move {
                    let lease = self
                        .inner
                        .bridge_host_channel
                        .get_or_connect_with_generation(|| self.connect_bridge_host())
                        .await
                        .map_err(|error| Status::unavailable(error.to_string()))?;
                    failed_generation.set(lease.generation());
                    let response = call(client(lease.into_client())).await?;
                    failed_generation.clear();
                    self.inner.bridge_host_channel.set_connected();
                    Ok(response)
                }
            },
            || async {
                failed_generation
                    .invalidate(&self.inner.bridge_host_channel)
                    .await;
            },
        );
        let Some(until) = until else {
            return answer.await;
        };
        // A call that runs out of time cannot tell a channel that hangs from
        // one that is slow. It drops the channel at the cost of one
        // reconnect, and the generation keeps a newer one.
        match tokio::time::timeout_at(until, answer).await {
            Ok(answer) => answer,
            Err(late) => {
                failed_generation
                    .invalidate(&self.inner.bridge_host_channel)
                    .await;
                Err(Status::deadline_exceeded(late.to_string()))
            }
        }
    }

    async fn call_bridge_host<T, F, Fut>(&self, command: &'static str, call: F) -> Result<T, Status>
    where
        F: Fn(BridgeHostClient<tonic::transport::Channel>) -> Fut + Clone,
        Fut: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        self.call_bridge_host_response(command, call)
            .await
            .map(Response::into_inner)
    }

    /// Asks the host what it holds in a disk slot of this sandbox.
    async fn host_volume_slot(
        &self,
        slot: u32,
        until: Option<tokio::time::Instant>,
    ) -> Result<GetVolumeSlotResponse, Status> {
        self.call_bridge_host_service(
            "bridge_host_get_volume_slot",
            &self.inner.volume_slot_questions,
            BridgeHostVolumeSlotsClient::new,
            |mut client| async move { client.get(GetVolumeSlotRequest { slot }).await },
            until,
        )
        .await
        .map(Response::into_inner)
    }

    fn emit_ready_event(&self) {
        let next = self.inner.ready_events.borrow().wrapping_add(1);
        self.inner.ready_events.send_replace(next);
    }

    fn local_grpc_service(self) -> local_admission::LocalMetaAdmission {
        local_admission::LocalMetaAdmission::new(self)
    }

    async fn run_local_server(self) -> Result<(), RunLocalGuestServerError> {
        let Some(socket_path) = self.inner.local_socket_path.clone() else {
            self.inner.shutdown.cancelled().await;
            return Ok(());
        };
        let incoming = pplx_space_spaced_client::bind_uds_with_mode(
            &socket_path,
            Some(LOCAL_GUEST_SOCKET_MODE),
        )?;
        let preface_timeout = self.inner.http2_preface_timeout;
        let incoming = tokio_stream::StreamExt::map(incoming, move |io| {
            io.map(|io| pplx_space_common_grpc::PrefaceDeadline::new(io, preface_timeout))
        });
        let shutdown = self.inner.shutdown.clone();
        let admission = admit_connections(
            incoming,
            shutdown.clone(),
            ConnectionAdmissionConfig::new("spaced-guest-local", MAX_LOCAL_GUEST_CONNECTIONS),
            observe_connection_admission,
        );
        let result = admission
            .supervise(move |incoming| {
                guest_grpc_server_builder(MAX_LOCAL_GUEST_STREAMS)
                    .add_service(self.local_grpc_service())
                    .serve_with_incoming_shutdown(
                        incoming,
                        async move { shutdown.cancelled().await },
                    )
            })
            .await?;
        result.map_err(RunLocalGuestServerError::Serve)
    }

    async fn run_bridge_guest_server(self) -> Result<(), RunBridgeGuestServerError> {
        match self.inner.host_connector_type {
            HostConnectorType::Vsock | HostConnectorType::Auto if native_vsock_available() => {
                let incoming = pplx_space_spaced_client::bind_vsock(GUEST_BRIDGE_PORT)
                    .map_err(RunBridgeGuestServerError::BindVsock)?
                    .incoming();
                // Guest-local vsock must never reach privileged bridge RPCs,
                // including on kernels that enable VSOCKETS_LOOPBACK.
                let incoming =
                    tokio_stream::StreamExt::filter(incoming, |accepted| match accepted {
                        Ok(stream) => stream
                            .peer_addr()
                            .is_ok_and(|peer| peer.cid() == tokio_vsock::VMADDR_CID_HOST),
                        Err(_) => true,
                    });
                let preface_timeout = self.inner.http2_preface_timeout;
                let incoming = tokio_stream::StreamExt::map(incoming, move |io| {
                    io.map(|io| pplx_space_common_grpc::PrefaceDeadline::new(io, preface_timeout))
                });
                let admission = admit_connections(
                    incoming,
                    self.inner.shutdown.clone(),
                    ConnectionAdmissionConfig::new(
                        "spaced-guest-bridge-vsock",
                        MAX_BRIDGE_GUEST_CONNECTIONS,
                    ),
                    observe_connection_admission,
                );
                self.ready_after_bridge_guest_listening();
                let result = admission
                    .supervise(move |incoming| {
                        guest_grpc_server_builder(MAX_BRIDGE_GUEST_STREAMS)
                            .add_service(BridgeGuestMetaServer::new(self.clone()))
                            .add_service(pplx_space_spaced_guest_protocol::proto::bridge_guest::guest_update_server::GuestUpdateServer::new(self.clone()).max_decoding_message_size(128 * 1024))
                            .add_service(self.inner.execution.filesystem_grpc_service())
                            .add_service(self.inner.execution.process_grpc_service(self.clone()))
                            .add_service(BridgeGuestNetworkingServer::new(self.clone()))
                            .add_service(BridgeGuestSshServer::new(self.clone()))
                            .add_service(BridgeGuestVolumesServer::new(self.clone()))
                            .serve_with_incoming_shutdown(incoming, async move {
                                self.inner.shutdown.cancelled().await
                            })
                    })
                    .await?;
                result.map_err(RunBridgeGuestServerError::Serve)?;
                Ok(())
            }
            _ => {
                let Some(socket_path) = self.inner.bridge_socket_path.clone() else {
                    self.inner.shutdown.cancelled().await;
                    return Ok(());
                };
                let incoming =
                    pplx_space_spaced_client::bind_uds_with_mode(&socket_path, Some(0o600))?;
                let preface_timeout = self.inner.http2_preface_timeout;
                let incoming = tokio_stream::StreamExt::map(incoming, move |io| {
                    io.map(|io| pplx_space_common_grpc::PrefaceDeadline::new(io, preface_timeout))
                });
                let admission = admit_connections(
                    incoming,
                    self.inner.shutdown.clone(),
                    ConnectionAdmissionConfig::new(
                        "spaced-guest-bridge-uds",
                        MAX_BRIDGE_GUEST_CONNECTIONS,
                    ),
                    observe_connection_admission,
                );
                self.ready_after_bridge_guest_listening();
                let result = admission
                    .supervise(move |incoming| {
                        guest_grpc_server_builder(MAX_BRIDGE_GUEST_STREAMS)
                            .add_service(BridgeGuestMetaServer::new(self.clone()))
                            .add_service(pplx_space_spaced_guest_protocol::proto::bridge_guest::guest_update_server::GuestUpdateServer::new(self.clone()).max_decoding_message_size(128 * 1024))
                            .add_service(self.inner.execution.filesystem_grpc_service())
                            .add_service(self.inner.execution.process_grpc_service(self.clone()))
                            .add_service(BridgeGuestNetworkingServer::new(self.clone()))
                            .add_service(BridgeGuestSshServer::new(self.clone()))
                            .add_service(BridgeGuestVolumesServer::new(self.clone()))
                            .serve_with_incoming_shutdown(incoming, async move {
                                self.inner.shutdown.cancelled().await
                            })
                    })
                    .await?;
                result.map_err(RunBridgeGuestServerError::Serve)?;
                Ok(())
            }
        }
    }
}
