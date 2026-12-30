use super::*;
use crate::metrics as worker_metrics;
use crate::protocol::*;
use pplx_space_connection_admission::{
    ConnectionAdmissionConfig, ConnectionAdmissionObservation, admit_connections,
};
use pplx_space_guest_process::{GuestPath, GuestUserName, IdempotencyKey, ReadyTimeout};
use pplx_space_rpc_contracts::operation_budget::RuntimeOperationBudget;
use pplx_space_spaced_client::lazy_client::FailedGeneration;
use pplx_space_spaced_client::status_is_request_deadline_exceeded;
const READY_WAIT_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(5);
// One caller drives readiness for all concurrent waiters. Keep each guest
// long-poll finite so a guest that accepts but never responds cannot monopolize
// the shared driver for an arbitrarily large caller-supplied timeout.
const MAX_COORDINATED_READY_PROBE_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const BRIDGE_GUEST_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
const BRIDGE_GUEST_READINESS_RESPONSE_SLACK: std::time::Duration =
    std::time::Duration::from_millis(100);
const HOST_CONTROL_CALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const BRIDGE_GUEST_NETWORKING_CONTROL_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);
const BRIDGE_GUEST_NETWORKING_OPEN_RESPONSE_SLACK: std::time::Duration =
    std::time::Duration::from_secs(2);
const BRIDGE_GUEST_NETWORKING_OPEN_MAX_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);
const BRIDGE_GUEST_VOLUME_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
// A mount may replay the journal of the file system, and an unmount writes
// out what the guest still holds for the disk.
const BRIDGE_GUEST_VOLUME_CHANGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
// Host RPCs include long-lived file and process streams. These are physical
// transport caps, not request caps: capacity is charged before accept and held
// until the HTTP/2 connection closes. Keep the guest-facing partition small so
// a compromised guest cannot consume the trusted host listener's FD reserve.
const MAX_HOST_SERVER_CONNECTIONS: usize = 512;
const MAX_BRIDGE_HOST_CONNECTIONS: usize = 64;
const MIN_NON_GRPC_DESCRIPTOR_RESERVE: usize = 2048;

pub(super) fn host_request_limiter() -> pplx_space_grpc_rate_limiter::GrpcRateLimiterLayer {
    use pplx_space_grpc_rate_limiter::{
        GrpcRateLimitBucket, GrpcRateLimiterConfig, GrpcRateLimiterLimits,
    };
    let mut config = GrpcRateLimiterConfig::enforce("space-spaced-host")
        .with_default_limits(GrpcRateLimiterLimits::conservative_worker_default())
        .with_bucket_limits(
            GrpcRateLimitBucket::Health,
            GrpcRateLimiterLimits {
                max_global_in_flight: Some(256),
                max_in_flight_per_peer: Some(128),
                max_requests_per_peer: Some(2000),
                per_peer_request_window: Duration::from_secs(1),
            },
        );
    config = config.with_bucket_limits(
        GrpcRateLimitBucket::Control,
        GrpcRateLimiterLimits::conservative_health_default()
            .with_max_global_in_flight(256)
            .with_max_in_flight_per_peer(128)
            .with_max_requests_per_peer(2000, Duration::from_secs(1)),
    );
    // Long-lived output streams cannot consume the capacity needed to inspect,
    // signal, or suspend their guest. Payload admission still bounds stdin.
    for (service, methods) in [
        (
            "Meta",
            &[
                "Ping",
                "IsConnected",
                "PingGuest",
                "GetStatus",
                "WaitReady",
                "ConfigureProcessEnv",
                "NotifyResume",
                "FlushGuestFilesystems",
                "PrepareSuspend",
            ][..],
        ),
        (
            "GuestUpdate",
            &[
                "GetStatus",
                "Hold",
                "Release",
                "Stage",
                "Arm",
                "Configure",
                "Commit",
                "Abort",
                "Restart",
                "Subscribe",
            ][..],
        ),
        (
            "Process",
            &["SendSignal", "SendInput", "CloseStdin", "Kill", "ResizePty"][..],
        ),
        (
            "Networking",
            &["OpenLoopbackBridge", "CloseLoopbackBridge"][..],
        ),
        // A sandbox whose streams fill their bucket must still give up its disk.
        ("Volumes", &["CheckMount", "Mount", "Unmount"][..]),
    ] {
        for method in methods {
            config = config.with_method_bucket(
                format!("/space.spaced.host.v1.{service}/{method}"),
                if matches!(service, "Meta" | "GuestUpdate") {
                    // Update waiters must not consume the capacity that releases
                    // their hold, including when networking's bucket is full.
                    GrpcRateLimitBucket::Control
                } else {
                    GrpcRateLimitBucket::Health
                },
            );
        }
    }
    pplx_space_grpc_rate_limiter::grpc_rate_limiter_layer(config)
}
const _: () = assert!(
    MAX_HOST_SERVER_CONNECTIONS + MAX_BRIDGE_HOST_CONNECTIONS + MIN_NON_GRPC_DESCRIPTOR_RESERVE
        <= pplx_space_host_layout::SANDBOX_PROCESS_NOFILE_LIMIT as usize
);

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

async fn with_bridge_guest_timeout<T>(
    timeout: std::time::Duration,
    timeout_message: &'static str,
    operation: impl std::future::Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    tokio::time::timeout(timeout, operation)
        .await
        .map_err(|_| Status::deadline_exceeded(timeout_message))?
}

fn bridge_guest_readiness_response_timeout(
    guest_wait_timeout: std::time::Duration,
) -> std::time::Duration {
    guest_wait_timeout.saturating_add(BRIDGE_GUEST_READINESS_RESPONSE_SLACK)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BridgeGuestOperationBudget {
    RuntimeMetadata,
    FilesystemMetadata,
    FilesystemMutation,
    FilesystemTransfer,
    FilesystemFlush(Duration),
    ProcessMetadata,
    ProcessControl,
    ProcessStreamOpen,
    NetworkingControl,
    NetworkingOpen {
        wait_timeout: Option<std::time::Duration>,
    },
    VolumeCheck,
    VolumeChange,
}

impl BridgeGuestOperationBudget {
    pub(crate) fn timeout(self) -> std::time::Duration {
        match self {
            Self::RuntimeMetadata => RuntimeOperationBudget::RuntimeMetadata.timeout(),
            Self::FilesystemMetadata => RuntimeOperationBudget::FilesystemMetadata.timeout(),
            Self::FilesystemMutation => RuntimeOperationBudget::FilesystemMutation.timeout(),
            Self::FilesystemTransfer => RuntimeOperationBudget::FilesystemTransferOpen.timeout(),
            Self::FilesystemFlush(timeout) => timeout.min(Duration::from_secs(180)),
            Self::ProcessMetadata => RuntimeOperationBudget::ProcessMetadata.timeout(),
            Self::ProcessControl => RuntimeOperationBudget::ProcessControl.timeout(),
            Self::ProcessStreamOpen => RuntimeOperationBudget::StreamOpen.timeout(),
            Self::NetworkingControl => BRIDGE_GUEST_NETWORKING_CONTROL_TIMEOUT,
            Self::NetworkingOpen {
                wait_timeout: Some(wait_timeout),
            } => wait_timeout
                .saturating_add(BRIDGE_GUEST_NETWORKING_OPEN_RESPONSE_SLACK)
                .min(BRIDGE_GUEST_NETWORKING_OPEN_MAX_TIMEOUT),
            Self::NetworkingOpen { wait_timeout: None } => BRIDGE_GUEST_NETWORKING_CONTROL_TIMEOUT,
            Self::VolumeCheck => BRIDGE_GUEST_VOLUME_CHECK_TIMEOUT,
            Self::VolumeChange => BRIDGE_GUEST_VOLUME_CHANGE_TIMEOUT,
        }
    }
}

#[cfg(test)]
mod tests;

fn bridge_status_result(status: &Status) -> worker_metrics::SpacedBridgeRpcResult {
    match status.code() {
        tonic::Code::Ok => worker_metrics::SpacedBridgeRpcResult::Ok,
        tonic::Code::Cancelled => worker_metrics::SpacedBridgeRpcResult::Cancelled,
        tonic::Code::Unknown => worker_metrics::SpacedBridgeRpcResult::Unknown,
        tonic::Code::InvalidArgument => worker_metrics::SpacedBridgeRpcResult::InvalidArgument,
        tonic::Code::DeadlineExceeded => worker_metrics::SpacedBridgeRpcResult::DeadlineExceeded,
        tonic::Code::NotFound => worker_metrics::SpacedBridgeRpcResult::NotFound,
        tonic::Code::AlreadyExists => worker_metrics::SpacedBridgeRpcResult::AlreadyExists,
        tonic::Code::PermissionDenied => worker_metrics::SpacedBridgeRpcResult::PermissionDenied,
        tonic::Code::ResourceExhausted => worker_metrics::SpacedBridgeRpcResult::ResourceExhausted,
        tonic::Code::FailedPrecondition => {
            worker_metrics::SpacedBridgeRpcResult::FailedPrecondition
        }
        tonic::Code::Aborted => worker_metrics::SpacedBridgeRpcResult::Aborted,
        tonic::Code::OutOfRange => worker_metrics::SpacedBridgeRpcResult::OutOfRange,
        tonic::Code::Unimplemented => worker_metrics::SpacedBridgeRpcResult::Unimplemented,
        tonic::Code::Internal => worker_metrics::SpacedBridgeRpcResult::Internal,
        tonic::Code::Unavailable => worker_metrics::SpacedBridgeRpcResult::Unavailable,
        tonic::Code::DataLoss => worker_metrics::SpacedBridgeRpcResult::DataLoss,
        tonic::Code::Unauthenticated => worker_metrics::SpacedBridgeRpcResult::Unauthenticated,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BridgeRpcOutcome {
    Ok,
    Status(worker_metrics::SpacedBridgeRpcResult),
    Timeout,
}

impl BridgeRpcOutcome {
    pub(crate) fn from_result<T>(result: &Result<T, Status>) -> Self {
        match result {
            Ok(_) => Self::Ok,
            Err(status) => Self::from_status(status),
        }
    }

    pub(crate) fn from_unbounded_result<T>(result: &Result<T, Status>) -> Self {
        match result {
            Ok(_) => Self::Ok,
            Err(status) => Self::from_unbounded_status(status),
        }
    }

    pub(crate) fn from_unbounded_status(status: &Status) -> Self {
        Self::Status(bridge_status_result(status))
    }

    pub(crate) fn from_status(status: &Status) -> Self {
        if status_is_request_deadline_exceeded(status) {
            Self::Timeout
        } else {
            Self::Status(bridge_status_result(status))
        }
    }

    fn metric_result(self) -> worker_metrics::SpacedBridgeRpcResult {
        match self {
            Self::Ok => worker_metrics::SpacedBridgeRpcResult::Ok,
            Self::Timeout => worker_metrics::SpacedBridgeRpcResult::Timeout,
            Self::Status(result) => result,
        }
    }
}

pub(crate) fn record_bridge_rpc_outcome(
    bridge: &'static str,
    command: &'static str,
    timeout: std::time::Duration,
    started_at: Instant,
    outcome: BridgeRpcOutcome,
) {
    match outcome {
        BridgeRpcOutcome::Ok => worker_metrics::spaced_bridge_rpc_latency(
            bridge,
            command,
            outcome.metric_result(),
            started_at,
        ),
        BridgeRpcOutcome::Timeout => {
            worker_metrics::spaced_bridge_rpc_latency(
                bridge,
                command,
                outcome.metric_result(),
                started_at,
            );
            worker_metrics::spaced_bridge_rpc_timeout(bridge, command);
            tracing::warn!(
                command,
                bridge,
                timeout_ms = timeout.as_millis(),
                "spaced bridge guest RPC timed out"
            );
        }
        BridgeRpcOutcome::Status(_) => worker_metrics::spaced_bridge_rpc_latency(
            bridge,
            command,
            outcome.metric_result(),
            started_at,
        ),
    }
}

pub(crate) fn record_bridge_rpc_unbounded_outcome(
    bridge: &'static str,
    command: &'static str,
    started_at: Instant,
    outcome: BridgeRpcOutcome,
) {
    worker_metrics::spaced_bridge_rpc_latency(bridge, command, outcome.metric_result(), started_at);
}

// Keep both listeners alive through shutdown, including when one fails. The
// deadline bounds a stalled reader; the original failure keeps error priority.
async fn serve_until_shutdown(
    shutdown: CancellationToken,
    host_server: impl std::future::Future<Output = Result<(), RunSpacedHostServerError>>,
    bridge_host_server: impl std::future::Future<Output = Result<(), RunSpacedHostServerError>>,
) -> Result<(), RunSpacedHostServerError> {
    tokio::pin!(host_server);
    tokio::pin!(bridge_host_server);
    let (mut result, host_finished, bridge_finished) = tokio::select! {
        result = &mut host_server => (result, true, false),
        result = &mut bridge_host_server => (result, false, true),
        _ = shutdown.cancelled() => (Ok(()), false, false),
    };
    shutdown.cancel();
    let mut host_outcome = None;
    let mut bridge_outcome = None;
    let drain = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            async {
                host_outcome = Some(if host_finished {
                    Ok(())
                } else {
                    host_server.await
                });
            },
            async {
                bridge_outcome = Some(if bridge_finished {
                    Ok(())
                } else {
                    bridge_host_server.await
                });
            },
        )
    })
    .await;
    if drain.is_err() {
        tracing::warn!("spaced host shutdown drain deadline exceeded");
    }
    for (listener, outcome) in [("host", host_outcome), ("bridge-host", bridge_outcome)] {
        if let Some(Err(error)) = outcome {
            tracing::warn!(listener, %error, "spaced host listener failed during drain");
            if result.is_ok() {
                result = Err(error);
            }
        }
    }
    result
}

/// A bridge guest channel or client and, for vsock, the connection it is pinned to.
type WithPinnedConnection<T> = (T, Option<pplx_space_spaced_client::PinnedConnection>);

/// Stamps out a `call_bridge_guest_{meta,filesystem,process}` wrapper.
///
/// Each wrapper retries connection acquisition; only replay-safe calls also
/// retry dispatched RPCs. Failures invalidate their channel generation. The
/// only per-client variation is (1) which lazy-client pool to borrow a
/// lease from and (2) which error label to attach for diagnostics.
macro_rules! define_bridge_call {
    ($fn:ident, $pool:ident, $get_lease:ident, $client:ty, $label:literal) => {
        define_bridge_call!($fn, $pool, $get_lease, $client, $label, true);
    };
    ($fn:ident, $pool:ident, $get_lease:ident, $client:ty, $label:literal, $replay:literal) => {
        define_bridge_call!(
            $fn,
            $pool,
            $get_lease,
            $client,
            $label,
            $replay,
            names_no_answer
        );
    };
    (
        $fn:ident,
        $pool:ident,
        $get_lease:ident,
        $client:ty,
        $label:literal,
        $replay:literal,
        $answer:path
    ) => {
        pub(super) async fn $fn<T, F, Fut>(
            &self,
            command: &'static str,
            required: Requirement,
            budget: BridgeGuestOperationBudget,
            call: F,
        ) -> Result<T, Status>
        where
            F: Fn($client) -> Fut + Clone,
            Fut: std::future::Future<Output = Result<Response<T>, Status>>,
        {
            let failed_generation = FailedGeneration::default();
            let timeout = budget.timeout();
            let started_at = Instant::now();
            let result = pplx_space_spaced_client::retry_status_with_context_and_retry_hook(
                "spaced bridge guest",
                command,
                self.inner.bridge_retry_policy,
                RetryContext::with_timeout(timeout).with_cancellation(self.inner.shutdown.clone()),
                || {
                    let call = call.clone();
                    let failed_generation = failed_generation.clone();
                    async move {
                        let lease = self.$get_lease().await?;
                        failed_generation.set(lease.generation());
                        let client = lease.into_client();
                        client.authorize(required).await?;
                        let response = call(client.client).await.map(Response::into_inner);
                        if response.is_ok() {
                            failed_generation.clear();
                            self.inner.$pool.set_connected();
                        }
                        // Keep single-dispatch outcomes inside Ok so the retry
                        // loop retries only failures while acquiring a connection.
                        if $replay {
                            response.map(Ok)
                        } else {
                            Ok(response)
                        }
                    }
                },
                || {
                    let failed_generation = failed_generation.clone();
                    async move {
                        failed_generation.invalidate(&self.inner.$pool).await;
                        self.clear_guest_ready();
                    }
                },
            )
            .await
            .and_then(std::convert::identity);
            if !$replay
                && result.as_ref().is_err_and(|status| {
                    !$answer(status)
                        && (pplx_space_spaced_client::status_is_retryable(status)
                            || status.code() == tonic::Code::Cancelled)
                })
            {
                failed_generation.invalidate(&self.inner.$pool).await;
                self.clear_guest_ready();
            }
            record_bridge_rpc_outcome(
                $label,
                command,
                timeout,
                started_at,
                BridgeRpcOutcome::from_result(&result),
            );
            result.map_err(|status| host_relay_status(status, command, $label))
        }
    };
}

/// For a relay whose guest puts no failure of its own into a status: a code
/// that a lost connection gives is read as a lost connection.
fn names_no_answer(_status: &Status) -> bool {
    false
}

/// A status with a volume reason is the guest's answer to the call, also when
/// its code is one that a lost connection gives. The host keeps its
/// connection to that guest and what it knows of it.
fn names_a_volume_answer(status: &Status) -> bool {
    pplx_space_spaced_guest_protocol::VolumeFailure::from_status(status).is_some()
}

/// Ends a relay's own guest connection with the relay, even if the guest does
/// not read what was sent to it.
struct CloseGuestConnection(Option<pplx_space_spaced_client::PinnedConnection>);

impl Drop for CloseGuestConnection {
    fn drop(&mut self) {
        if let Some(connection) = &self.0 {
            connection.close();
        }
    }
}

#[tonic::async_trait]
impl Ssh for SpacedHostService {
    type RelayStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = Result<proto::SshRelayFrame, tonic::Status>> + Send>,
    >;

    async fn relay(
        &self,
        request: tonic::Request<tonic::Streaming<proto::SshRelayFrame>>,
    ) -> Result<tonic::Response<Self::RelayStream>, tonic::Status> {
        let grant = self.inner.ssh_grant.admit()?;
        if !request
            .metadata()
            .get("space-ssh-sandbox")
            .and_then(|id| id.to_str().ok())
            .is_some_and(|id| grant.matches(id))
        {
            return Err(Status::permission_denied("SSH grant has changed"));
        }
        // Both directions are polled by the transport and end with the call, so
        // neither can outlive it.
        let shutdown = self.inner.shutdown.clone();
        let inbound_grant = grant.clone();
        let inbound_shutdown = shutdown.clone();
        let to_guest = futures_util::StreamExt::map(
            futures_util::StreamExt::take_until(
                tokio_stream::StreamExt::map_while(request.into_inner(), Result::ok),
                async move {
                    tokio::select! {
                        () = inbound_shutdown.cancelled() => {},
                        () = inbound_grant.cancelled() => {},
                    }
                },
            ),
            |frame: proto::SshRelayFrame| {
                pplx_space_spaced_guest_protocol::proto::bridge_guest::SshRelayFrame {
                    data: frame.data,
                }
            },
        );
        // The guest may accept the connection and then never answer.
        let (from_guest, connection) = grant
            .while_open(
                &shutdown,
                BridgeGuestOperationBudget::ProcessStreamOpen.timeout(),
                async {
                    let (channel, connection) =
                        self.connect_bridge_guest_channel().await.map_err(|error| {
                            Status::unavailable(format!("guest SSH bridge unavailable: {error}"))
                        })?;
                    let connection = CloseGuestConnection(connection);
                    let response = BridgeGuestSshClient::new(channel)
                        .relay(tonic::Request::new(to_guest))
                        .await?;
                    Ok((response.into_inner(), connection))
                },
            )
            .await?;
        let presence = self.clone();
        let to_caller = futures_util::StreamExt::map(
            futures_util::StreamExt::take_until(from_guest, async move {
                tokio::select! {
                    () = shutdown.cancelled() => {},
                    () = grant.cancelled() => {},
                    () = presence.ssh_presence() => {},
                }
            }),
            move |frame| {
                let _ = &connection;
                frame.map(|frame| proto::SshRelayFrame { data: frame.data })
            },
        );
        Ok(tonic::Response::new(Box::pin(to_caller)))
    }
}

impl SpacedHostService {
    /// Presence is polled with the response, never awaited before forwarding
    /// a frame. An unavailable manager cannot interrupt the connection.
    async fn ssh_presence(&self) {
        let mut ticks = tokio::time::interval(Duration::from_secs(60));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let start = tokio::time::Instant::now();
        while ticks.tick().await.duration_since(start) < Duration::from_secs(7200) {
            if let Err(error) = self
                .call_host_control("ssh_presence", |mut client| async move {
                    client.report_ssh_presence(()).await
                })
                .await
            {
                tracing::debug!(%error, "could not report SSH activity");
            }
        }
        std::future::pending().await
    }

    pub(super) fn check_guest_signal_rate(&self, operation: &'static str) -> Result<(), Status> {
        let now = Instant::now();
        let mut state = self.inner.guest_signal_rate.lock().map_err(|error| {
            Status::internal(format!("guest signal rate lock poisoned: {error}"))
        })?;

        while state
            .arrivals
            .front()
            .is_some_and(|arrival| now.duration_since(*arrival) >= GUEST_SIGNAL_RATE_WINDOW)
        {
            state.arrivals.pop_front();
        }

        if state.arrivals.len() >= GUEST_SIGNAL_RATE_LIMIT {
            if state
                .last_warning
                .is_none_or(|last| now.duration_since(last) >= GUEST_SIGNAL_RATE_WINDOW)
            {
                state.last_warning = Some(now);
                tracing::warn!(
                    operation,
                    limit = GUEST_SIGNAL_RATE_LIMIT,
                    window_ms = GUEST_SIGNAL_RATE_WINDOW.as_millis() as u64,
                    "guest bridge signal rate limit exceeded"
                );
            }
            return Err(Status::resource_exhausted(
                "guest signal rate limit exceeded",
            ));
        }

        state.arrivals.push_back(now);
        Ok(())
    }

    pub(super) fn validate_guest_text_field(
        field_name: &'static str,
        value: &str,
        max_bytes: usize,
    ) -> Result<(), Status> {
        if value.len() > max_bytes {
            return Err(Status::invalid_argument(format!(
                "{field_name} exceeds {max_bytes} bytes"
            )));
        }
        Ok(())
    }

    fn record_lifecycle_ready_snapshot(&self, snapshot: GuestReadySnapshot) {
        let previous = self
            .inner
            .guest_readiness
            .snapshot
            .send_replace(Some(snapshot.clone()));
        let guest_uptime_secs = snapshot
            .guest_uptime
            .as_ref()
            .map(|duration| duration.seconds);
        // The first readiness after this spaced-host started or after its
        // cached snapshot was cleared (a failed readiness probe, NotifyResume,
        // PrepareSuspend, or a bridge transport failure) logs at info, naming the agent version under the
        // sandbox id the log context carries and no metric may; revalidations
        // of a cached snapshot stay at debug.
        if previous.is_none() {
            tracing::info!(
                guest_uptime_secs,
                guest_version = %snapshot.version,
                guest_compatibility_family = %snapshot.compatibility_family,
                source = "wait_ready",
                "spaced guest reported ready"
            );
            worker_metrics::spaced_guest_ready(&snapshot.version);
        } else {
            tracing::debug!(
                guest_uptime_secs,
                guest_version = %snapshot.version,
                guest_compatibility_family = %snapshot.compatibility_family,
                source = "wait_ready",
                "spaced guest reported ready"
            );
        }
    }

    pub(super) async fn ping_bridge_guest_once(&self) -> Result<(), Status> {
        with_bridge_guest_timeout(
            BRIDGE_GUEST_PROBE_TIMEOUT,
            "bridge guest ping timed out",
            async {
                let (client, _) = self.connect_bridge_guest().await.map_err(|error| {
                    host_relay_status(
                        Status::unavailable(error.to_string()),
                        "bridge_guest_ping",
                        "bridge_guest_meta",
                    )
                })?;
                client
                    .max_decoding_message_size(
                        pplx_space_spaced_client::BRIDGE_GUEST_PING_MAX_DECODE_BYTES,
                    )
                    .ping(BridgeGuestPingRequest::default())
                    .await
                    .map(|_| ())
                    .map_err(|status| {
                        host_relay_status(status, "bridge_guest_ping", "bridge_guest_meta")
                    })
            },
        )
        .await
    }

    pub(super) async fn bridge_guest_command_plane_connected(&self) -> bool {
        self.ping_bridge_guest_once().await.is_ok()
    }

    pub(super) fn clear_guest_ready(&self) {
        self.inner.guest_readiness.snapshot.send_replace(None);
    }

    fn guest_ready_snapshot_from_wait(
        &self,
        response: BridgeGuestWaitReadyResponse,
    ) -> Result<Option<GuestReadySnapshot>, Status> {
        GuestPlatformObservation::parse(&response, self.inner.guest_agent)?;
        let guest_uptime = validate_optional_duration("guest_uptime", response.guest_uptime)?;
        if !response.ready {
            return Ok(None);
        }
        Ok(Some(GuestReadySnapshot {
            guest_uptime: guest_uptime.map(duration_to_proto).transpose()?,
            version: response.version,
            compatibility_family: response.compatibility_family,
            mem_total_bytes: response.mem_total_bytes,
            vcpu_count: response.vcpu_count,
        }))
    }

    pub(super) async fn wait_bridge_guest_ready_once(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Option<GuestReadySnapshot>, Status> {
        let (mut client, _) = with_bridge_guest_timeout(
            BRIDGE_GUEST_PROBE_TIMEOUT,
            "bridge guest readiness connection timed out",
            async {
                self.connect_bridge_guest()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))
            },
        )
        .await?;

        with_bridge_guest_timeout(
            bridge_guest_readiness_response_timeout(timeout),
            "bridge guest readiness probe timed out",
            async {
                let response = match client
                    .wait_ready(BridgeGuestWaitReadyRequest {
                        host_contract_revision:
                            pplx_space_spaced_guest_protocol::platform::HOST_CONTRACT_REVISION,
                        timeout: Some(duration_to_proto(timeout)?),
                    })
                    .await
                {
                    Ok(response) => response.into_inner(),
                    // Callers return this guest status, so it loses its
                    // not-ready mark as in `host_relay_status`.
                    Err(error) => {
                        return Err(pplx_space_common_grpc::RetryableNotReady::strip(error));
                    }
                };
                self.guest_ready_snapshot_from_wait(response)
            },
        )
        .await
    }

    pub(super) async fn refresh_guest_ready_status(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Option<GuestReadySnapshot>, Status> {
        let mut ready_rx = self.inner.guest_readiness.snapshot.subscribe();
        let operation_budget = BRIDGE_GUEST_PROBE_TIMEOUT
            .saturating_add(bridge_guest_readiness_response_timeout(timeout));
        let deadline = tokio::time::Instant::now() + operation_budget;
        self.coordinated_bridge_guest_ready_probe(&mut ready_rx, deadline, timeout)
            .await
    }

    async fn coordinated_bridge_guest_ready_probe(
        &self,
        ready_rx: &mut tokio::sync::watch::Receiver<Option<GuestReadySnapshot>>,
        deadline: tokio::time::Instant,
        guest_wait_timeout: std::time::Duration,
    ) -> Result<Option<GuestReadySnapshot>, Status> {
        let driver = loop {
            let acquire_driver = self.inner.guest_readiness.driver.acquire();
            tokio::select! {
                biased;
                _ = self.inner.shutdown.cancelled() => {
                    return Err(Status::cancelled("request cancelled"));
                }
                changed = ready_rx.changed() => {
                    changed.map_err(|_| Status::unavailable("guest readiness channel closed"))?;
                    if let Some(snapshot) = ready_rx.borrow_and_update().clone() {
                        return Ok(Some(snapshot));
                    }
                }
                permit = acquire_driver => {
                    break permit.map_err(|_| Status::unavailable("guest readiness coordinator closed"))?;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(Status::deadline_exceeded(
                        "guest did not report ready before timeout",
                    ));
                }
            }
        };

        // A previous driver can publish and release the permit before this
        // receiver wins the semaphore branch. Observe that generation before
        // starting another guest RPC.
        if ready_rx
            .has_changed()
            .map_err(|_| Status::unavailable("guest readiness channel closed"))?
            && let Some(snapshot) = ready_rx.borrow_and_update().clone()
        {
            return Ok(Some(snapshot));
        }

        let probe = self.wait_bridge_guest_ready_once(guest_wait_timeout);
        let result = tokio::select! {
            biased;
            _ = self.inner.shutdown.cancelled() => {
                Err(Status::cancelled("request cancelled"))
            }
            result = probe => result,
            _ = tokio::time::sleep_until(deadline) => {
                Err(Status::deadline_exceeded(
                    "guest did not report ready before timeout",
                ))
            }
        };
        if let Some(snapshot) = result.as_ref().ok().and_then(Option::as_ref) {
            self.record_lifecycle_ready_snapshot(snapshot.clone());
        } else {
            self.clear_guest_ready();
            // An incompatible identity cannot become supported by retrying.
            // Preserve the terminal verdict even for a very short probe budget.
            if result
                .as_ref()
                .is_err_and(|error| error.code() == tonic::Code::FailedPrecondition)
            {
                return result;
            }
            // The driver owns the retry cadence as well as the RPC. Releasing
            // the permit before this delay would let a herd of waiters turn a
            // fast NotReady/error response into a serialized busy loop.
            tokio::select! {
                biased;
                _ = self.inner.shutdown.cancelled() => {
                    return Err(Status::cancelled("request cancelled"));
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(Status::deadline_exceeded(
                        "guest did not report ready before timeout",
                    ));
                }
                _ = tokio::time::sleep(READY_WAIT_RETRY_INTERVAL) => {}
            }
        }
        drop(driver);
        result
    }

    pub(super) async fn wait_guest_ready(
        &self,
        timeout: ReadyTimeout,
        context: RetryContext,
    ) -> Result<GuestReadySnapshot, Status> {
        let context = context
            .limited_by_timeout(timeout.as_duration())
            .with_cancellation(self.inner.shutdown.clone());
        let Some(remaining) = context.remaining() else {
            return Err(Status::deadline_exceeded(
                "guest readiness timeout is required",
            ));
        };
        let deadline = tokio::time::Instant::now() + remaining;
        let mut ready_rx = self.inner.guest_readiness.snapshot.subscribe();

        // A cached snapshot proves a previous generation was ready, not that
        // the current guest command plane is live. Revalidate it through the
        // same single-driver slot used by uncached waiters.
        if ready_rx.borrow_and_update().is_some() {
            let probe_timeout = remaining.min(READY_WAIT_RETRY_INTERVAL);
            match self
                .coordinated_bridge_guest_ready_probe(&mut ready_rx, deadline, probe_timeout)
                .await
            {
                Ok(Some(snapshot)) => return Ok(snapshot),
                Ok(None) => {}
                Err(error)
                    if !self.inner.shutdown.is_cancelled()
                        && (pplx_space_spaced_client::status_is_retryable(&error)
                            || error.code() == tonic::Code::Cancelled) =>
                {
                    tracing::trace!(%error, "cached guest readiness probe interrupted; continuing wait");
                }
                Err(error) => return Err(error),
            }
        }

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(Status::deadline_exceeded(
                    "guest did not report ready before timeout",
                ));
            }
            let probe_timeout = remaining.min(MAX_COORDINATED_READY_PROBE_WAIT);
            match self
                .coordinated_bridge_guest_ready_probe(&mut ready_rx, deadline, probe_timeout)
                .await
            {
                Ok(Some(snapshot)) => return Ok(snapshot),
                Ok(None) => {}
                Err(error) if error.code() == tonic::Code::DeadlineExceeded => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(error);
                    }
                    tracing::trace!(%error, "bridge guest readiness probe timed out");
                }
                Err(error)
                    if self.inner.shutdown.is_cancelled()
                        || error.code() == tonic::Code::FailedPrecondition =>
                {
                    return Err(error);
                }
                Err(error) => {
                    // Tonic also reports a closed transport as Cancelled. A
                    // read-only readiness probe can reconnect within this same
                    // deadline; actual shutdown is checked above, and dropping
                    // the caller still drops its probe and driver permit.
                    tracing::trace!(%error, "bridge guest readiness wait failed");
                }
            }
        }
    }

    pub fn new(shutdown: CancellationToken) -> Self {
        Self::new_with_config(shutdown, SpacedHostServiceConfig::default())
    }

    pub fn new_with_config(shutdown: CancellationToken, config: SpacedHostServiceConfig) -> Self {
        let bridge_host_expected_peer = match &config.bridge_guest_connector {
            BridgeGuestConnector::FirecrackerVsock { expected_peer, .. } => Some(*expected_peer),
            BridgeGuestConnector::Uds(_) => None,
        };
        Self {
            inner: Arc::new(SpacedHostServiceInner {
                guest_config: Default::default(),
                ssh_grant: Default::default(),
                ssh_host_instance: uuid::Uuid::now_v7(),
                ssh_listening: Default::default(),
                update: crate::update::HostUpdate::new(),
                shutdown,
                guest_agent: config.guest_agent,
                socket_path: config.socket_path,
                bridge_host_socket_path: config.bridge_host_socket_path,
                bridge_host_expected_peer,
                bridge_guest_connector: config.bridge_guest_connector,
                host_control_socket_path: config.host_control_socket_path,
                bridge_guest_meta_client: LazyClient::new(),
                bridge_guest_filesystem_client: LazyClient::new(),
                bridge_guest_process_client: LazyClient::new(),
                bridge_guest_networking_client: LazyClient::new(),
                bridge_guest_volumes_client: LazyClient::new(),
                host_control_client: LazyClient::new(),
                bridge_retry_policy: DEFAULT_COMMAND_RETRY_POLICY,
                process_admission: crate::payload_admission(
                    pplx_space_spaced_guest_protocol::process_limits::PAYLOAD_SLOTS,
                ),
                filesystem_admission: crate::payload_admission(
                    pplx_space_spaced_guest_protocol::filesystem_limits::PAYLOAD_SLOTS,
                ),
                guest_readiness: GuestReadinessCoordinator::new(),
                guest_signal_rate: std::sync::Mutex::new(GuestSignalRateState::default()),
                slot_questions: Default::default(),
                #[cfg(any(test, feature = "test-support"))]
                host_peer_authorization: config.host_peer_authorization,
                host_peer_authorizer: UdsPeerAuthorizer::new(
                    "space-spaced-host",
                    [UdsPeerAccount::with_fallback_uid(
                        users::SPACE_SBXMGR.name,
                        users::SPACE_SBXMGR.uid,
                    )],
                ),
            }),
        }
    }

    pub(super) fn authorize_bridge_host_peer<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let Some(expected_peer) = self.inner.bridge_host_expected_peer else {
            return Ok(());
        };
        let credentials = request
            .extensions()
            .get::<tonic::transport::server::UdsConnectInfo>()
            .and_then(|info| info.peer_cred)
            .ok_or_else(|| Status::permission_denied("bridge host peer identity is unavailable"))?;
        if credentials.pid() == Some(expected_peer.pid) && credentials.uid() == expected_peer.uid {
            return Ok(());
        }
        Err(Status::permission_denied(
            "bridge host peer does not match the registered Firecracker runtime",
        ))
    }

    pub async fn run(self) -> Result<(), RunSpacedHostServerError> {
        tracing::info!(
            host_socket_path = %self.inner.socket_path.display(),
            bridge_host_socket_path = %self.inner.bridge_host_socket_path.display(),
            bridge_guest_connector = ?self.inner.bridge_guest_connector,
            host_control_socket_path = %self.inner.host_control_socket_path.display(),
            "spaced host service started"
        );
        let servers = serve_until_shutdown(
            self.inner.shutdown.clone(),
            self.clone().run_host_server(),
            self.clone().run_bridge_host_server(),
        );
        #[cfg(target_os = "linux")]
        tokio::try_join!(servers, self.clone().run_ssh_server())?;
        #[cfg(not(target_os = "linux"))]
        servers.await?;

        self.inner.update.drain().await;
        tracing::info!("spaced host service stopped");
        Ok(())
    }

    #[cfg(target_os = "linux")]
    async fn run_ssh_server(self) -> Result<(), RunSpacedHostServerError> {
        use std::os::unix::fs::PermissionsExt;
        struct BoundSocket(std::path::PathBuf);
        impl Drop for BoundSocket {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        // Node-manager names the control directory after the sandbox and
        // creates the matching relay directory before launching this process.
        let sandbox_id = self
            .inner
            .socket_path
            .parent()
            .and_then(|directory| directory.file_name())
            .and_then(|name| name.to_str())
            .map(str::to_owned);
        // Never remove an existing path before binding. Only the peer UID
        // below admits a connection, not possession of the socket name.
        let bind = || -> std::io::Result<_> {
            let sandbox_id =
                sandbox_id.ok_or_else(|| std::io::Error::other("no sandbox control directory"))?;
            let path = pplx_space_host_layout::paths::ssh_relay_socket(
                &sandbox_id,
                &self.inner.ssh_host_instance.to_string(),
            );
            let listener = tokio::net::UnixListener::bind(&path)?;
            let bound = BoundSocket(path);
            std::fs::set_permissions(&bound.0, std::fs::Permissions::from_mode(0o622))?;
            Ok((listener, bound))
        };
        let (listener, _bound) = match bind() {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(%error, "SSH relay unavailable");
                return Ok(());
            }
        };
        self.inner
            .ssh_listening
            .store(true, std::sync::atomic::Ordering::Release);
        let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
        let incoming = tokio_stream::StreamExt::filter(incoming, |item| {
            item.as_ref().is_err()
                || item.as_ref().is_ok_and(|socket| {
                    socket
                        .peer_cred()
                        .is_ok_and(|peer| peer.uid() == users::SPACE_NODEAPI.uid)
                })
        });
        self.serve_ssh(incoming).await
    }

    #[cfg(target_os = "linux")]
    async fn serve_ssh(
        self,
        incoming: impl futures_util::Stream<Item = std::io::Result<tokio::net::UnixStream>>
        + Send
        + Unpin
        + 'static,
    ) -> Result<(), RunSpacedHostServerError> {
        let inner = Arc::clone(&self.inner);
        let incoming = tokio_stream::StreamExt::map(incoming, move |io| {
            io.map(|io| {
                let end =
                    crate::ssh_grant::connection_end(&inner.ssh_grant, inner.shutdown.clone());
                pplx_space_spaced_client::PinnedIo::ending_with(io, end)
            })
        });
        let admission = admit_connections(
            incoming,
            self.inner.shutdown.clone(),
            // Each relay holds one of the guest's 64 bridge connections. The rest
            // stay free for control calls.
            ConnectionAdmissionConfig::new("spaced-ssh", 32),
            observe_connection_admission,
        );
        let result = admission
            .supervise(move |incoming| {
                pplx_space_common_grpc::grpc_server_builder()
                    .max_concurrent_streams(1)
                    .add_service(SshServer::new(self.clone()))
                    .serve_with_incoming_shutdown(incoming, async move {
                        self.inner.shutdown.cancelled().await
                    })
            })
            .await?;
        result.map_err(RunSpacedHostServerError::Serve)
    }

    pub(super) async fn run_host_server(self) -> Result<(), RunSpacedHostServerError> {
        let socket_path = self.inner.socket_path.clone();
        let incoming = pplx_space_spaced_client::bind_uds_with_mode(&socket_path, Some(0o770))?;
        let incoming = tokio_stream::StreamExt::map(incoming, |io| {
            io.map(|io| pplx_space_common_grpc::PrefaceDeadline::new(io, Duration::from_secs(5)))
        });
        let admission = admit_connections(
            incoming,
            self.inner.shutdown.clone(),
            ConnectionAdmissionConfig::new("spaced-host", MAX_HOST_SERVER_CONNECTIONS),
            observe_connection_admission,
        );
        let result = admission
            .supervise(move |incoming| {
                pplx_space_common_grpc::grpc_server_builder()
                    // Leave HTTP/2 slots above the per-peer output limit so the
                    // separately admitted control requests can reach the router.
                    .max_concurrent_streams(4096)
                    .http2_keepalive_interval(Some(Duration::from_secs(10)))
                    .http2_keepalive_timeout(Some(Duration::from_secs(5)))
                    .layer(crate::authorization::HostAuthorizationLayer(self.clone()))
                    .layer(host_request_limiter())
                    // Include maintenance waiting and before-dispatch refusals
                    // in the ordinary gRPC latency/status telemetry.
                    .layer(pplx_space_grpc_server::grpc_trace_layer())
                    .layer(crate::admission::HostAdmissionLayer(self.clone()))
                    .add_service(MetaServer::new(self.clone()))
                    .add_service(
                        proto::guest_update_server::GuestUpdateServer::new(self.clone())
                            .max_decoding_message_size(128 * 1024),
                    )
                    .add_service(self.filesystem_grpc_service())
                    .add_service(self.process_grpc_service())
                    .add_service(NetworkingServer::new(self.clone()))
                    .add_service(VolumesServer::new(self.clone()))
                    .serve_with_incoming_shutdown(incoming, async move {
                        self.inner.shutdown.cancelled().await
                    })
            })
            .await?;
        result.map_err(RunSpacedHostServerError::Serve)?;
        Ok(())
    }

    pub(super) async fn run_bridge_host_server(self) -> Result<(), RunSpacedHostServerError> {
        let socket_path = self.inner.bridge_host_socket_path.clone();
        let incoming = pplx_space_spaced_client::bind_uds(&socket_path)?;
        let incoming = tokio_stream::StreamExt::map(incoming, |io| {
            io.map(|io| pplx_space_common_grpc::PrefaceDeadline::new(io, Duration::from_secs(5)))
        });
        let admission = admit_connections(
            incoming,
            self.inner.shutdown.clone(),
            ConnectionAdmissionConfig::new("spaced-host-bridge", MAX_BRIDGE_HOST_CONNECTIONS),
            observe_connection_admission,
        );
        let result = admission
            .supervise(move |incoming| {
                pplx_space_common_grpc::grpc_server_builder()
                    .max_concurrent_streams(64)
                    .http2_keepalive_interval(Some(Duration::from_secs(10)))
                    .http2_keepalive_timeout(Some(Duration::from_secs(5)))
                    .layer(
                        pplx_space_grpc_rate_limiter::conservative_uds_grpc_rate_limiter_layer(
                            "space-spaced-host-bridge",
                        ),
                    )
                    .layer(pplx_space_grpc_server::grpc_trace_layer())
                    .add_service(
                        BridgeHostMetaServer::new(self.clone())
                            .max_decoding_message_size(GUEST_BRIDGE_MAX_MESSAGE_SIZE)
                            .max_encoding_message_size(GUEST_BRIDGE_MAX_MESSAGE_SIZE),
                    )
                    .add_service(
                        BridgeHostVolumeSlotsServer::new(self.clone())
                            .max_decoding_message_size(GUEST_BRIDGE_MAX_MESSAGE_SIZE)
                            .max_encoding_message_size(GUEST_BRIDGE_MAX_MESSAGE_SIZE),
                    )
                    .serve_with_incoming_shutdown(incoming, async move {
                        self.inner.shutdown.cancelled().await
                    })
            })
            .await?;
        result.map_err(RunSpacedHostServerError::Serve)?;
        Ok(())
    }

    pub(super) async fn connect_bridge_guest_channel(
        &self,
    ) -> Result<WithPinnedConnection<tonic::transport::Channel>, ConnectBridgeGuestError> {
        match &self.inner.bridge_guest_connector {
            BridgeGuestConnector::Uds(path) => {
                let (channel, connection) =
                    pplx_space_spaced_client::uds::connect_uds_channel_pinned(
                        "spaced bridge guest",
                        path,
                    )
                    .await?;
                Ok((channel, Some(connection)))
            }
            BridgeGuestConnector::FirecrackerVsock {
                vsock_uds_path,
                port,
                expected_peer,
            } => Ok(
                pplx_space_spaced_client::connect_firecracker_vsock_channel_with_expected_peer(
                    "spaced bridge guest",
                    vsock_uds_path,
                    *port,
                    *expected_peer,
                )
                .await
                .map(|(channel, connection)| (channel, Some(connection)))?,
            ),
        }
    }

    pub(super) async fn connect_bridge_guest(
        &self,
    ) -> Result<
        WithPinnedConnection<BridgeGuestClient<tonic::transport::Channel>>,
        ConnectBridgeGuestError,
    > {
        let (channel, connection) = self.connect_bridge_guest_channel().await?;
        Ok((BridgeGuestClient::new(channel), connection))
    }

    pub(super) async fn connect_bridge_guest_filesystem(
        &self,
    ) -> Result<
        WithPinnedConnection<
            OperationClient<BridgeGuestFilesystemClient<tonic::transport::Channel>>,
        >,
        ConnectBridgeGuestError,
    > {
        let (channel, connection) = self.connect_bridge_guest_channel().await?;
        Ok((
            OperationClient::new(
                BridgeGuestFilesystemClient::new(channel.clone()),
                channel,
                self.inner.guest_agent,
            ),
            connection,
        ))
    }

    pub(super) async fn connect_bridge_guest_process(
        &self,
    ) -> Result<
        WithPinnedConnection<OperationClient<BridgeGuestProcessClient<tonic::transport::Channel>>>,
        ConnectBridgeGuestError,
    > {
        let (channel, connection) = self.connect_bridge_guest_channel().await?;
        Ok((
            OperationClient::new(
                BridgeGuestProcessClient::new(channel.clone()),
                channel,
                self.inner.guest_agent,
            ),
            connection,
        ))
    }

    pub(super) async fn connect_bridge_guest_networking(
        &self,
    ) -> Result<
        WithPinnedConnection<
            OperationClient<BridgeGuestNetworkingClient<tonic::transport::Channel>>,
        >,
        ConnectBridgeGuestError,
    > {
        let (channel, connection) = self.connect_bridge_guest_channel().await?;
        Ok((
            OperationClient::new(
                BridgeGuestNetworkingClient::new(channel.clone()),
                channel,
                self.inner.guest_agent,
            ),
            connection,
        ))
    }

    pub(super) async fn connect_bridge_guest_volumes(
        &self,
    ) -> Result<
        WithPinnedConnection<OperationClient<BridgeGuestVolumesClient<tonic::transport::Channel>>>,
        ConnectBridgeGuestError,
    > {
        let (channel, connection) = self.connect_bridge_guest_channel().await?;
        Ok((
            OperationClient::new(
                BridgeGuestVolumesClient::new(channel.clone()),
                channel,
                self.inner.guest_agent,
            ),
            connection,
        ))
    }

    pub(super) async fn connect_host_control(
        &self,
    ) -> Result<
        HostControlClient<tonic::transport::Channel>,
        pplx_space_spaced_client::UdsConnectError,
    > {
        let channel = pplx_space_spaced_client::connect_uds_channel(
            "sandbox host control",
            &self.inner.host_control_socket_path,
        )
        .await?;
        Ok(HostControlClient::new(channel))
    }

    pub async fn notify_resume(
        &self,
        reason: pplx_space_spaced_guest_protocol::proto::bridge_guest::ResumeReason,
    ) -> Result<(), Status> {
        let now =
            pplx_space_spaced_guest_protocol::system_time_to_proto(std::time::SystemTime::now())?;
        let response = self
            .call_bridge_guest_once(
                "bridge_guest_notify_resume",
                Requirement::Operations(&[GuestOperation::Resume]),
                BridgeGuestOperationBudget::RuntimeMetadata,
                |mut client| async move {
                    client
                        .notify_resume(BridgeGuestNotifyResumeRequest {
                            reason: reason.into(),
                            host_time: Some(now),
                        })
                        .await
                },
            )
            .await?;
        tracing::debug!(
            clock_sync_status = ?response.clock_sync_status(),
            ready = response.ready,
            "spaced guest resume notification succeeded"
        );
        match response.clock_sync_status() {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Synced => {
                Ok(())
            }
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Failed => {
                Err(Status::failed_precondition("guest clock sync failed"))
            }
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Unspecified => {
                Err(Status::internal(
                    "bridge guest returned unspecified clock sync status",
                ))
            }
        }
    }

    pub(super) async fn call_bridge_guest_ping(&self) -> Result<(), Status> {
        self.call_bridge_guest(
            "bridge_guest_ping",
            Requirement::Probe,
            BridgeGuestOperationBudget::RuntimeMetadata,
            |client| async move {
                client
                    .max_decoding_message_size(
                        pplx_space_spaced_client::BRIDGE_GUEST_PING_MAX_DECODE_BYTES,
                    )
                    .ping(BridgeGuestPingRequest::default())
                    .await
            },
        )
        .await
        .map(|_| ())
    }

    define_bridge_call!(
        call_bridge_guest,
        bridge_guest_meta_client,
        bridge_guest_client,
        BridgeGuestClient<tonic::transport::Channel>,
        "bridge_guest_meta"
    );

    pub(super) async fn host_control_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<HostControlClient<tonic::transport::Channel>>,
        Status,
    > {
        self.inner
            .host_control_client
            .get_or_connect_with_generation(|| self.connect_host_control())
            .await
            .map_err(|error| Status::unavailable(error.to_string()))
    }

    pub(super) async fn call_host_control<T, F, Fut>(
        &self,
        command: &'static str,
        call: F,
    ) -> Result<T, Status>
    where
        F: Fn(HostControlClient<tonic::transport::Channel>) -> Fut + Clone,
        Fut: std::future::Future<Output = Result<Response<T>, Status>>,
    {
        let failed_generation = FailedGeneration::default();
        pplx_space_spaced_client::retry_status_with_context_and_retry_hook(
            "sandbox host control",
            command,
            RetryPolicy::none(),
            RetryContext::with_timeout(HOST_CONTROL_CALL_TIMEOUT)
                .with_cancellation(self.inner.shutdown.clone()),
            || {
                let call = call.clone();
                let failed_generation = failed_generation.clone();
                async move {
                    let lease = self.host_control_client().await?;
                    failed_generation.set(lease.generation());
                    let client = lease.into_client();
                    let response = call(client).await?;
                    failed_generation.clear();
                    self.inner.host_control_client.set_connected();
                    Ok(response.into_inner())
                }
            },
            || {
                let failed_generation = failed_generation.clone();
                async move {
                    failed_generation
                        .invalidate(&self.inner.host_control_client)
                        .await;
                }
            },
        )
        .await
        .map_err(|status| host_relay_status(status, command, "host_control"))
    }

    pub(super) async fn call_bridge_guest_read(
        &self,
        request: ReadRequest,
    ) -> Result<
        tonic::Streaming<pplx_space_spaced_guest_protocol::proto::bridge_guest::FileChunk>,
        Status,
    > {
        let path = GuestPath::parse(request.path).map_err(invalid_argument_status)?;
        let offset = request.offset;
        let length = request.length;
        let user = request
            .user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        self.call_bridge_guest_filesystem(
            "bridge_guest_read",
            Requirement::Operations(&[GuestOperation::Files]),
            BridgeGuestOperationBudget::FilesystemTransfer,
            move |mut client| {
                let path = path.expose().to_string();
                let user = user.as_ref().map(|user| user.as_str().to_string());
                async move {
                    client
                        .read(BridgeGuestReadRequest {
                            path,
                            offset,
                            length,
                            user,
                        })
                        .await
                }
            },
        )
        .await
    }

    pub(super) async fn bridge_guest_filesystem_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<
            OperationClient<BridgeGuestFilesystemClient<tonic::transport::Channel>>,
        >,
        Status,
    > {
        self.inner
            .bridge_guest_filesystem_client
            .get_or_connect_pinned_with_generation(|| async {
                self.connect_bridge_guest_filesystem()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))
            })
            .await
    }

    pub(super) async fn call_bridge_guest_mkdir(
        &self,
        request: MkdirRequest,
    ) -> Result<(), Status> {
        let path = GuestPath::parse(request.path).map_err(invalid_argument_status)?;
        let parents = request.parents;
        let exist_ok = request.exist_ok;
        let user = request
            .user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        self.call_bridge_guest_filesystem_once(
            "bridge_guest_mkdir",
            Requirement::Operations(&[GuestOperation::Files]),
            BridgeGuestOperationBudget::FilesystemMutation,
            move |mut client| {
                let path = path.expose().to_string();
                let user = user.as_ref().map(|user| user.as_str().to_owned());
                async move {
                    client
                        .mkdir(BridgeGuestMkdirRequest {
                            path,
                            parents,
                            exist_ok,
                            user,
                        })
                        .await
                }
            },
        )
        .await
        .map(|_: pplx_space_spaced_guest_protocol::proto::bridge_guest::MkdirResponse| ())
    }

    pub(super) async fn call_bridge_guest_remove(
        &self,
        request: RemoveRequest,
    ) -> Result<(), Status> {
        let path = GuestPath::parse(request.path).map_err(invalid_argument_status)?;
        let recursive = request.recursive;
        let missing_ok = request.missing_ok;
        let user = request
            .user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        self.call_bridge_guest_filesystem_once(
            "bridge_guest_remove",
            Requirement::Operations(&[GuestOperation::Files]),
            BridgeGuestOperationBudget::FilesystemMutation,
            move |mut client| {
                let path = path.expose().to_string();
                let user = user.as_ref().map(|user| user.as_str().to_string());
                async move {
                    client
                        .remove(BridgeGuestRemoveRequest {
                            path,
                            recursive,
                            missing_ok,
                            user,
                        })
                        .await
                }
            },
        )
        .await
        .map(|_: pplx_space_spaced_guest_protocol::proto::bridge_guest::RemoveResponse| ())
    }

    pub(super) async fn call_bridge_guest_rename(
        &self,
        request: RenameRequest,
    ) -> Result<(), Status> {
        let old_path = GuestPath::parse(request.old_path).map_err(invalid_argument_status)?;
        let new_path = GuestPath::parse(request.new_path).map_err(invalid_argument_status)?;
        let idempotency_key = request
            .idempotency_key
            .map(IdempotencyKey::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        let user = request
            .user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        self.call_bridge_guest_filesystem(
            "bridge_guest_rename",
            Requirement::Operations(&[GuestOperation::Files]),
            BridgeGuestOperationBudget::FilesystemMutation,
            move |mut client| {
                let old_path = old_path.expose().to_string();
                let new_path = new_path.expose().to_string();
                let idempotency_key = idempotency_key
                    .as_ref()
                    .map(|idempotency_key| idempotency_key.as_str().to_string());
                let user = user.as_ref().map(|user| user.as_str().to_string());
                async move {
                    client
                        .rename(BridgeGuestRenameRequest {
                            old_path,
                            new_path,
                            idempotency_key,
                            user,
                        })
                        .await
                }
            },
        )
        .await
        .map(|_: pplx_space_spaced_guest_protocol::proto::bridge_guest::RenameResponse| ())
    }

    define_bridge_call!(
        call_bridge_guest_filesystem,
        bridge_guest_filesystem_client,
        bridge_guest_filesystem_client,
        BridgeGuestFilesystemClient<tonic::transport::Channel>,
        "bridge_guest_filesystem"
    );

    define_bridge_call!(
        call_bridge_guest_process,
        bridge_guest_process_client,
        bridge_guest_process_client,
        BridgeGuestProcessClient<tonic::transport::Channel>,
        "bridge_guest_process"
    );

    define_bridge_call!(
        call_bridge_guest_process_once,
        bridge_guest_process_client,
        bridge_guest_process_client,
        BridgeGuestProcessClient<tonic::transport::Channel>,
        "bridge_guest_process",
        false
    );

    define_bridge_call!(
        call_bridge_guest_once,
        bridge_guest_meta_client,
        bridge_guest_client,
        BridgeGuestClient<tonic::transport::Channel>,
        "bridge_guest_meta",
        false
    );

    define_bridge_call!(
        call_bridge_guest_filesystem_once,
        bridge_guest_filesystem_client,
        bridge_guest_filesystem_client,
        BridgeGuestFilesystemClient<tonic::transport::Channel>,
        "bridge_guest_filesystem",
        false
    );

    define_bridge_call!(
        call_bridge_guest_networking_once,
        bridge_guest_networking_client,
        bridge_guest_networking_client,
        BridgeGuestNetworkingClient<tonic::transport::Channel>,
        "bridge_guest_networking",
        false
    );

    define_bridge_call!(
        call_bridge_guest_volumes_once,
        bridge_guest_volumes_client,
        bridge_guest_volumes_client,
        BridgeGuestVolumesClient<tonic::transport::Channel>,
        "bridge_guest_volumes",
        false,
        names_a_volume_answer
    );

    pub(super) async fn clear_all_bridge_guest_clients(&self) {
        self.inner.bridge_guest_meta_client.clear().await;
        self.inner.bridge_guest_filesystem_client.clear().await;
        self.inner.bridge_guest_process_client.clear().await;
        self.inner.bridge_guest_networking_client.clear().await;
        self.inner.bridge_guest_volumes_client.clear().await;
    }

    pub(super) async fn bridge_guest_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<
            OperationClient<BridgeGuestClient<tonic::transport::Channel>>,
        >,
        Status,
    > {
        self.inner
            .bridge_guest_meta_client
            .get_or_connect_pinned_with_generation(|| async {
                let (channel, connection) = self
                    .connect_bridge_guest_channel()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))?;
                Ok((
                    OperationClient::new(
                        BridgeGuestClient::new(channel.clone()),
                        channel,
                        self.inner.guest_agent,
                    ),
                    connection,
                ))
            })
            .await
    }

    pub(super) async fn bridge_guest_process_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<
            OperationClient<BridgeGuestProcessClient<tonic::transport::Channel>>,
        >,
        Status,
    > {
        self.inner
            .bridge_guest_process_client
            .get_or_connect_pinned_with_generation(|| async {
                self.connect_bridge_guest_process()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))
            })
            .await
    }

    pub(super) async fn bridge_guest_networking_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<
            OperationClient<BridgeGuestNetworkingClient<tonic::transport::Channel>>,
        >,
        Status,
    > {
        self.inner
            .bridge_guest_networking_client
            .get_or_connect_pinned_with_generation(|| async {
                self.connect_bridge_guest_networking()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))
            })
            .await
    }

    pub(super) async fn bridge_guest_volumes_client(
        &self,
    ) -> Result<
        pplx_space_spaced_client::LazyClientLease<
            OperationClient<BridgeGuestVolumesClient<tonic::transport::Channel>>,
        >,
        Status,
    > {
        self.inner
            .bridge_guest_volumes_client
            .get_or_connect_pinned_with_generation(|| async {
                self.connect_bridge_guest_volumes()
                    .await
                    .map_err(|error| Status::unavailable(error.to_string()))
            })
            .await
    }
}
