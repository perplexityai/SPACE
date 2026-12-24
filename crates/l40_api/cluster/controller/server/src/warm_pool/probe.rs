//! Warm-slot guest readiness probing and claimable pod metadata checks.

use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pplx_space_api_route::wait_ready_lifecycle_request;
use pplx_space_cluster_pool::PoolSlot;
use pplx_space_control_plane::controllers::substrate::connect_worker;
use pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView;
use pplx_space_net_common::{EffectiveNetworkPolicyRef, NetworkPolicyV1};
use pplx_space_sbx_mgr_client::proto::{SetNetworkPolicyRequest, SpacedWaitReadyRequest};
use tokio_util::sync::CancellationToken;
use tonic::{Code, transport::Endpoint};
use uuid::Uuid;

use super::ReconcileIoTimeout;
use crate::metrics::warm_pool::{ProbeOutcome, ProbeStep, ProbeStepOutcome, PromoteOutcome};
use crate::pod::ready_pod_metadata;

pub(super) const WARM_SLOT_STARTED_PROBE_TIMEOUT: Duration = Duration::from_millis(300);
const WARM_SLOT_STARTED_CONNECT_TIMEOUT: Duration = Duration::from_millis(150);
const WARM_SLOT_STARTED_PROBE_MAX_RETRIES: usize = 2;
const WARM_SLOT_STARTED_PROBE_RETRY_BASE_DELAY: Duration = Duration::from_millis(40);
const WARM_SLOT_STARTED_PROBE_RETRY_JITTER: Duration = Duration::from_millis(40);
/// How long a slot's template policy update may take, gateway confirmation
/// included; the budget a warm-pool adoption gives its own policy update.
pub(super) const WARM_SLOT_TEMPLATE_POLICY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WarmSlotProbeResult {
    Started,
    NotReady,
    Cancelled,
}

pub(super) trait WarmSlotReadyProbe {
    async fn slot_started(
        &self,
        slot: &PoolSlot,
        metadata: &crate::pod::ReadyPodMetadata,
        content_hash: &str,
        shutdown_token: &CancellationToken,
    ) -> WarmSlotProbeResult;
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SbxManagerWarmSlotReadyProbe {
    pub(super) sandbox_proxy_port: u16,
    pub(super) probe_timeout: Duration,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum WarmSlotProbeError {
    #[error(transparent)]
    InvalidEndpoint(#[from] WarmSlotRuntimeEndpointError),
    #[error("warm slot runtime is not reachable: {0}")]
    RuntimeNotReachable(#[source] pplx_space_control_plane::controllers::ControllerError),
    #[error("warm slot sandbox readiness check returned status: {0}")]
    WaitReadyStatus(#[source] tonic::Status),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum WarmSlotProbeAttemptError {
    #[error(transparent)]
    Probe(#[from] WarmSlotProbeError),
    #[error(transparent)]
    Timeout(#[from] ReconcileIoTimeout),
}

/// Why a seeded slot's template policy update didn't confirm the policy
/// its template names now.
#[derive(Debug, thiserror::Error)]
pub(super) enum WarmSlotTemplatePolicyError {
    #[error(transparent)]
    InvalidEndpoint(#[from] WarmSlotRuntimeEndpointError),
    #[error("warm slot runtime is not reachable: {0}")]
    RuntimeNotReachable(#[source] pplx_space_control_plane::controllers::ControllerError),
    #[error("warm slot network policy update returned status: {0}")]
    Status(#[source] tonic::Status),
    #[error("warm slot network policy update confirmed no inherited policy")]
    NotInherited,
    #[error("warm slot gateway confirmed no decodable network policy")]
    NoConfirmedPolicy,
    #[error(
        "warm slot gateway installed network policy {applied:?}, not {expected} or a later generation of it"
    )]
    ReferenceNotConfirmed {
        applied: String,
        expected: EffectiveNetworkPolicyRef,
    },
}

#[derive(Debug)]
struct WarmSlotProbeProgress {
    current: Mutex<WarmSlotProbeCurrentStep>,
}

#[derive(Debug, Clone, Copy)]
struct WarmSlotProbeCurrentStep {
    step: ProbeStep,
    started_at: Instant,
}

impl WarmSlotProbeProgress {
    fn new() -> Self {
        Self {
            current: Mutex::new(WarmSlotProbeCurrentStep {
                step: ProbeStep::Connect,
                started_at: Instant::now(),
            }),
        }
    }

    fn start_step(&self, step: ProbeStep) -> Instant {
        let started_at = Instant::now();
        *self.current.lock().expect("probe progress mutex poisoned") =
            WarmSlotProbeCurrentStep { step, started_at };
        started_at
    }

    fn current_step(&self) -> WarmSlotProbeCurrentStep {
        *self.current.lock().expect("probe progress mutex poisoned")
    }
}

impl SbxManagerWarmSlotReadyProbe {
    pub(super) fn new(sandbox_proxy_port: u16) -> Self {
        Self {
            sandbox_proxy_port,
            probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
        }
    }

    async fn probe_once(
        &self,
        slot: &PoolSlot,
        metadata: &crate::pod::ReadyPodMetadata,
        content_hash: &str,
        progress: &WarmSlotProbeProgress,
    ) -> Result<(), WarmSlotProbeError> {
        let endpoint = warm_slot_runtime_endpoint(
            &metadata.pod_ip,
            self.sandbox_proxy_port,
            WARM_SLOT_STARTED_CONNECT_TIMEOUT,
        )
        .map_err(WarmSlotProbeError::InvalidEndpoint)?;
        let connect_started_at = progress.start_step(ProbeStep::Connect);
        let mut client = match connect_worker(endpoint).await {
            Ok(client) => {
                emit_promote_probe_step(
                    content_hash,
                    ProbeStep::Connect,
                    ProbeStepOutcome::Success,
                    connect_started_at,
                );
                client
            }
            Err(err) => {
                emit_promote_probe_step(
                    content_hash,
                    ProbeStep::Connect,
                    ProbeStepOutcome::Error,
                    connect_started_at,
                );
                return Err(WarmSlotProbeError::RuntimeNotReachable(err.into()));
            }
        };

        let wait_ready_started_at = progress.start_step(ProbeStep::WaitReady);
        match client
            .spaced_wait_ready(wait_ready_lifecycle_request(SpacedWaitReadyRequest {
                sandbox_id: slot.reserved_sandbox_id.to_string(),
                timeout: prost_types::Duration::try_from(self.probe_timeout).ok(),
            }))
            .await
        {
            Ok(_) => {
                emit_promote_probe_step(
                    content_hash,
                    ProbeStep::WaitReady,
                    ProbeStepOutcome::Success,
                    wait_ready_started_at,
                );
                Ok(())
            }
            Err(status) => {
                emit_promote_probe_step(
                    content_hash,
                    ProbeStep::WaitReady,
                    ProbeStepOutcome::Error,
                    wait_ready_started_at,
                );
                Err(WarmSlotProbeError::WaitReadyStatus(status))
            }
        }
    }
}

impl SbxManagerWarmSlotReadyProbe {
    /// Moves a seeded slot from the seed its Pod was built with to its
    /// template's policy: the SetNetworkPolicy an inheriting warm-pool
    /// adoption sends, at generation 0 with cluster authority, the template's
    /// policy and generation as the default it expects, and `reference`
    /// when the template's policy names one. Sandbox Manager replaces the
    /// seed with an inheriting row, which then follows the template's policy
    /// updates as an unseeded slot's does. Repeating it after a restart
    /// leaves that row as it is.
    ///
    /// With a reference, the gateway must report it installed, or a later
    /// generation of the same template's policy; an empty report confirms
    /// only a policy without forward rules (the adoption's own check). The
    /// confirmed value isn't compared with `template_policy`: the template
    /// may have moved since it was read, and Sandbox Manager then installs
    /// the newer generation, which the reference check accepts.
    pub(super) async fn follow_template_policy(
        &self,
        slot: &PoolSlot,
        metadata: &crate::pod::ReadyPodMetadata,
        template_policy: (&NetworkPolicyV1, u64),
        reference: Option<&EffectiveNetworkPolicyRef>,
    ) -> Result<(), WarmSlotTemplatePolicyError> {
        let endpoint = warm_slot_runtime_endpoint(
            &metadata.pod_ip,
            self.sandbox_proxy_port,
            WARM_SLOT_STARTED_CONNECT_TIMEOUT,
        )?
        .timeout(WARM_SLOT_TEMPLATE_POLICY_TIMEOUT);
        let mut client = connect_worker(endpoint)
            .await
            .map_err(|err| WarmSlotTemplatePolicyError::RuntimeNotReachable(err.into()))?;
        let mut request = tonic::Request::new(
            pplx_space_control_plane::controllers::substrate::kubernetes::adopted_set_network_policy_request(
                SetNetworkPolicyRequest {
                    sandbox_id: slot.reserved_sandbox_id.to_string(),
                    policy: None,
                    inherit_template: true,
                    policy_generation: 0,
                    authority: pplx_space_policy_authority::PolicyAuthority::Cluster.as_proto_i32(),
                    sync_to_gateway: true,
                    ..Default::default()
                },
                reference,
                template_policy,
            ),
        );
        request.set_timeout(WARM_SLOT_TEMPLATE_POLICY_TIMEOUT);
        let confirmed = client
            .set_sandbox_network_policy(request)
            .await
            .map_err(WarmSlotTemplatePolicyError::Status)?
            .into_inner();
        if !confirmed.inherited {
            return Err(WarmSlotTemplatePolicyError::NotInherited);
        }
        let Some(reference) = reference else {
            return Ok(());
        };
        let confirmed_policy = confirmed
            .effective_policy
            .as_ref()
            .and_then(|policy| NetworkPolicyV1::try_from(policy).ok())
            .ok_or(WarmSlotTemplatePolicyError::NoConfirmedPolicy)?;
        if !pplx_space_control_plane::controllers::substrate::kubernetes::adopted_policy_ref_confirmed(
            reference,
            &confirmed.applied_policy_ref,
            &confirmed_policy,
        ) {
            return Err(WarmSlotTemplatePolicyError::ReferenceNotConfirmed {
                applied: confirmed.applied_policy_ref,
                expected: reference.clone(),
            });
        }
        Ok(())
    }
}

impl WarmSlotReadyProbe for SbxManagerWarmSlotReadyProbe {
    async fn slot_started(
        &self,
        slot: &PoolSlot,
        metadata: &crate::pod::ReadyPodMetadata,
        content_hash: &str,
        shutdown_token: &CancellationToken,
    ) -> WarmSlotProbeResult {
        let max_attempts = WARM_SLOT_STARTED_PROBE_MAX_RETRIES + 1;
        for retry_index in 0..=WARM_SLOT_STARTED_PROBE_MAX_RETRIES {
            if shutdown_token.is_cancelled() {
                return WarmSlotProbeResult::Cancelled;
            }
            let attempt = retry_index + 1;
            let started_at = Instant::now();
            let progress = WarmSlotProbeProgress::new();
            let timed_attempt = tokio::time::timeout(
                self.probe_timeout,
                self.probe_once(slot, metadata, content_hash, &progress),
            );
            let result = tokio::select! {
                biased;
                () = shutdown_token.cancelled() => {
                    return WarmSlotProbeResult::Cancelled;
                }
                outcome = timed_attempt => match outcome {
                    Ok(result) => result.map_err(WarmSlotProbeAttemptError::Probe),
                    Err(_) => Err(WarmSlotProbeAttemptError::Timeout(ReconcileIoTimeout {
                        operation: "warm-slot-started-probe",
                        timeout_ms: self.probe_timeout.as_millis(),
                    })),
                },
            };

            match result {
                Ok(()) => {
                    emit_promote_probe(content_hash, ProbeOutcome::Ready, started_at);
                    tracing::debug!(
                        slot_id = %slot.id,
                        sandbox_id = %slot.reserved_sandbox_id,
                        pod = %slot.pod_name,
                        pod_ip = %metadata.pod_ip,
                        node_name = %metadata.node_name,
                        attempt,
                        max_attempts,
                        duration_ms = started_at.elapsed().as_millis(),
                        "warm pool: sandbox start readiness probe succeeded"
                    );
                    return WarmSlotProbeResult::Started;
                }
                Err(err) => {
                    let outcome = warm_slot_probe_outcome(&err);
                    emit_promote_probe(content_hash, outcome, started_at);
                    if outcome == ProbeOutcome::Timeout {
                        let step = progress.current_step();
                        emit_promote_probe_step(
                            content_hash,
                            step.step,
                            ProbeStepOutcome::Timeout,
                            step.started_at,
                        );
                    }

                    if retry_index < WARM_SLOT_STARTED_PROBE_MAX_RETRIES
                        && is_retryable_warm_slot_probe_error(&err)
                    {
                        let retry_delay = warm_slot_probe_retry_delay(slot.id, retry_index);
                        let step = progress.current_step();
                        tracing::warn!(
                            slot_id = %slot.id,
                            sandbox_id = %slot.reserved_sandbox_id,
                            pod = %slot.pod_name,
                            pod_ip = %metadata.pod_ip,
                            node_name = %metadata.node_name,
                            probe_step = %step.step,
                            attempt,
                            max_attempts,
                            num_retries = retry_index,
                            max_retries = WARM_SLOT_STARTED_PROBE_MAX_RETRIES,
                            retry_in_ms = retry_delay.as_millis(),
                            reason = warm_slot_probe_failure_reason(&err),
                            error = %err,
                            "warm pool: sandbox start readiness probe failed, retrying"
                        );
                        tokio::select! {
                            biased;
                            () = shutdown_token.cancelled() => {
                                return WarmSlotProbeResult::Cancelled;
                            }
                            () = tokio::time::sleep(retry_delay) => {}
                        }
                        continue;
                    }

                    log_terminal_warm_slot_probe_failure(
                        slot,
                        metadata,
                        WarmSlotProbeFailureLogContext {
                            err: &err,
                            outcome,
                            attempt,
                            max_attempts,
                            probe_timeout: self.probe_timeout,
                            progress: &progress,
                        },
                    );
                    return WarmSlotProbeResult::NotReady;
                }
            }
        }

        WarmSlotProbeResult::NotReady
    }
}

pub(super) fn warm_slot_probe_outcome(err: &WarmSlotProbeAttemptError) -> ProbeOutcome {
    match err {
        WarmSlotProbeAttemptError::Timeout(_) => ProbeOutcome::Timeout,
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(status))
            if is_warm_slot_not_started_status(status) =>
        {
            ProbeOutcome::NotStarted
        }
        WarmSlotProbeAttemptError::Probe(_) => ProbeOutcome::Error,
    }
}

/// Returns whether a failed readiness probe should be retried within the same
/// reconcile tick.
///
/// Timeouts and `DeadlineExceeded` are not retried because `spaced_wait_ready`
/// already waits up to `probe_timeout` (300ms) for the guest to start; the next
/// reconcile tick probes still-booting slots again without tripling per-slot
/// wait time inside a single pass.
pub(super) fn is_retryable_warm_slot_probe_error(err: &WarmSlotProbeAttemptError) -> bool {
    match err {
        WarmSlotProbeAttemptError::Timeout(_) => false,
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::RuntimeNotReachable(_)) => true,
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(status)) => {
            is_retryable_warm_slot_wait_ready_status(status)
        }
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::InvalidEndpoint(_)) => false,
    }
}

pub(super) fn warm_slot_probe_failure_reason(err: &WarmSlotProbeAttemptError) -> &'static str {
    match err {
        WarmSlotProbeAttemptError::Timeout(_) => "probe_timeout",
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::RuntimeNotReachable(_)) => {
            "runtime_unreachable"
        }
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(status)) => {
            match status.code() {
                Code::Unavailable => "wait_ready_unavailable",
                Code::DeadlineExceeded => "wait_ready_deadline_exceeded",
                Code::Unknown => "wait_ready_unknown",
                Code::Cancelled => "wait_ready_cancelled",
                Code::FailedPrecondition => "sandbox_not_started",
                _ => "wait_ready_status",
            }
        }
        WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::InvalidEndpoint(_)) => {
            "invalid_endpoint"
        }
    }
}

fn is_retryable_warm_slot_wait_ready_status(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Unknown | Code::Cancelled | Code::FailedPrecondition
    )
}

fn is_warm_slot_not_started_status(status: &tonic::Status) -> bool {
    status.code() == Code::FailedPrecondition
}

pub(super) fn warm_slot_probe_retry_delay(slot_id: Uuid, retry_index: usize) -> Duration {
    let base_ms =
        WARM_SLOT_STARTED_PROBE_RETRY_BASE_DELAY.as_millis() as u64 * (retry_index as u64 + 1);
    let jitter_bound_ms = WARM_SLOT_STARTED_PROBE_RETRY_JITTER.as_millis() as u64;
    let jitter_ms = if jitter_bound_ms == 0 {
        0
    } else {
        let rotated = slot_id
            .as_u128()
            .rotate_right(((retry_index % 8) * 16) as u32);
        (rotated % (jitter_bound_ms as u128 + 1)) as u64
    };
    Duration::from_millis(base_ms + jitter_ms)
}

struct WarmSlotProbeFailureLogContext<'a> {
    err: &'a WarmSlotProbeAttemptError,
    outcome: ProbeOutcome,
    attempt: usize,
    max_attempts: usize,
    probe_timeout: Duration,
    progress: &'a WarmSlotProbeProgress,
}

impl WarmSlotProbeFailureLogContext<'_> {
    fn num_retries(&self) -> usize {
        self.attempt.saturating_sub(1)
    }

    fn retries_exhausted(&self) -> bool {
        self.attempt == self.max_attempts && is_retryable_warm_slot_probe_error(self.err)
    }
}

fn log_terminal_warm_slot_probe_failure(
    slot: &PoolSlot,
    metadata: &crate::pod::ReadyPodMetadata,
    context: WarmSlotProbeFailureLogContext<'_>,
) {
    match context.outcome {
        ProbeOutcome::Timeout => {
            let step = context.progress.current_step();
            tracing::warn!(
                slot_id = %slot.id,
                sandbox_id = %slot.reserved_sandbox_id,
                pod = %slot.pod_name,
                pod_ip = %metadata.pod_ip,
                node_name = %metadata.node_name,
                probe_step = %step.step,
                attempt = context.attempt,
                max_attempts = context.max_attempts,
                num_retries = context.num_retries(),
                max_retries = WARM_SLOT_STARTED_PROBE_MAX_RETRIES,
                retries_exhausted = context.retries_exhausted(),
                reason = warm_slot_probe_failure_reason(context.err),
                timeout_ms = context.probe_timeout.as_millis(),
                error = %context.err,
                "warm pool: timed out probing sandbox start readiness"
            );
        }
        ProbeOutcome::NotStarted => {
            let step = context.progress.current_step();
            tracing::warn!(
                slot_id = %slot.id,
                sandbox_id = %slot.reserved_sandbox_id,
                pod = %slot.pod_name,
                pod_ip = %metadata.pod_ip,
                node_name = %metadata.node_name,
                probe_step = %step.step,
                attempt = context.attempt,
                max_attempts = context.max_attempts,
                num_retries = context.num_retries(),
                max_retries = WARM_SLOT_STARTED_PROBE_MAX_RETRIES,
                retries_exhausted = context.retries_exhausted(),
                reason = warm_slot_probe_failure_reason(context.err),
                error = %context.err,
                "warm pool: slot pod is running but sandbox is not started"
            );
        }
        ProbeOutcome::Error => {
            let step = context.progress.current_step();
            tracing::warn!(
                slot_id = %slot.id,
                sandbox_id = %slot.reserved_sandbox_id,
                pod = %slot.pod_name,
                pod_ip = %metadata.pod_ip,
                node_name = %metadata.node_name,
                probe_step = %step.step,
                attempt = context.attempt,
                max_attempts = context.max_attempts,
                num_retries = context.num_retries(),
                max_retries = WARM_SLOT_STARTED_PROBE_MAX_RETRIES,
                retries_exhausted = context.retries_exhausted(),
                reason = warm_slot_probe_failure_reason(context.err),
                error = %context.err,
                "warm pool: sandbox start readiness probe failed"
            );
        }
        ProbeOutcome::Ready => {}
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ClaimableSlotMetadata {
    Ready(crate::pod::ReadyPodMetadata),
    PodNotReady,
    ProbeFailed(crate::pod::ReadyPodMetadata),
    Cancelled,
}

pub(super) async fn claimable_slot_metadata<P>(
    slot: &PoolSlot,
    pod: &SandboxPodView,
    ready_probe: &P,
    content_hash: &str,
    shutdown_token: &CancellationToken,
) -> ClaimableSlotMetadata
where
    P: WarmSlotReadyProbe + Sync,
{
    let Some(metadata) = ready_pod_metadata(pod) else {
        return ClaimableSlotMetadata::PodNotReady;
    };
    match ready_probe
        .slot_started(slot, &metadata, content_hash, shutdown_token)
        .await
    {
        WarmSlotProbeResult::Started => ClaimableSlotMetadata::Ready(metadata),
        WarmSlotProbeResult::NotReady => ClaimableSlotMetadata::ProbeFailed(metadata),
        WarmSlotProbeResult::Cancelled => ClaimableSlotMetadata::Cancelled,
    }
}

fn emit_promote_probe(content_hash: &str, outcome: ProbeOutcome, started_at: Instant) {
    crate::metrics::warm_pool::promote_probe_duration(content_hash, outcome, started_at);
    crate::metrics::warm_pool::promote_probe(content_hash, outcome);
}

fn emit_promote_probe_step(
    content_hash: &str,
    step: ProbeStep,
    outcome: ProbeStepOutcome,
    started_at: Instant,
) {
    crate::metrics::warm_pool::promote_probe_step_duration(content_hash, step, outcome, started_at);
    crate::metrics::warm_pool::promote_probe_step(content_hash, step, outcome);
}

pub(super) fn emit_promote_attempt(content_hash: &str, outcome: PromoteOutcome) {
    crate::metrics::warm_pool::promote_attempt(content_hash, outcome);
}

pub(super) fn pod_ip_for_log(pod: &SandboxPodView) -> &str {
    pod.pod_ip().unwrap_or("<none>")
}

#[derive(Debug, thiserror::Error)]
pub(super) enum WarmSlotRuntimeEndpointError {
    #[error("invalid warm slot pod IP {pod_ip}: {source}")]
    InvalidIp {
        pod_ip: String,
        #[source]
        source: std::net::AddrParseError,
    },
    #[error("invalid warm slot runtime endpoint: {0}")]
    InvalidEndpoint(#[source] tonic::transport::Error),
}

fn warm_slot_runtime_endpoint(
    pod_ip: &str,
    port: u16,
    connect_timeout: Duration,
) -> Result<Endpoint, WarmSlotRuntimeEndpointError> {
    let ip =
        pod_ip
            .parse::<IpAddr>()
            .map_err(|source| WarmSlotRuntimeEndpointError::InvalidIp {
                pod_ip: pod_ip.to_owned(),
                source,
            })?;
    let addr = SocketAddr::new(ip, port);
    Endpoint::from_shared(
        pplx_space_common_grpc::internal_transport::qualify_endpoint(&addr.to_string()),
    )
    .map(|endpoint| {
        endpoint
            .tcp_nodelay(true)
            .connect_timeout(connect_timeout)
            .timeout(WARM_SLOT_STARTED_PROBE_TIMEOUT)
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_timeout(Duration::from_secs(60))
    })
    .map_err(WarmSlotRuntimeEndpointError::InvalidEndpoint)
}

pub(super) fn ready_slot_matches_pod(slot: &PoolSlot, pod: &SandboxPodView) -> bool {
    ready_pod_metadata(pod).is_some_and(|metadata| {
        slot.pod_uid.as_deref() == Some(metadata.uid.as_str())
            && slot.pod_ip.as_deref() == Some(metadata.pod_ip.as_str())
            && slot.k8s_node_name.as_deref() == Some(metadata.node_name.as_str())
    })
}
