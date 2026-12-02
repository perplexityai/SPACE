//! The API's sandbox metric vocabulary that substrate operations carry, and
//! the `sandbox.api.*` recorders the Kubernetes adapter calls, with the tag
//! helpers they share with the API server's own recorders. The API server's
//! `metrics::sandbox::api` re-exports them beside its other recorders.

use std::time::Instant;

use pplx_space_metrics_emit::{counter, elapsed_ms, tag, timing_ms};
use pplx_space_sandbox_model::SandboxId;

use super::sandbox_tags;

mod client_id;

pub use client_id::{ClientIdTag, request_client_id, scope_request_client_id};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SandboxApiSurface {
    Native,
    Ecw,
}

impl SandboxApiSurface {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Ecw => "ecw",
        }
    }
}

impl std::fmt::Display for SandboxApiSurface {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded client classification. Deployments map client identifiers to these
/// classes; raw client identifiers never become metric tags.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ClientClass {
    Interactive,
    Cron,
    Other,
}

impl ClientClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Cron => "cron",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("client class must be interactive, cron, or other")]
pub struct ParseClientClassError;

impl std::str::FromStr for ClientClass {
    type Err = ParseClientClassError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "interactive" => Ok(Self::Interactive),
            "cron" => Ok(Self::Cron),
            "other" => Ok(Self::Other),
            _ => Err(ParseClientClassError),
        }
    }
}

impl std::fmt::Display for ClientClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct SandboxApiMetricIdentity {
    pub op: &'static str,
    pub surface: SandboxApiSurface,
    /// Coarse connecting-client classification. Only the reconnect retry-storm
    /// metric reads this; the shared `api_identity_tags` ignores it.
    /// Defaults to [`ClientClass::Other`]; the connect entrypoints stamp the
    /// real class from `X-Client-ID` via [`Self::with_client_class`].
    pub client_class: ClientClass,
    /// Bounded calling-client ID, emitted as `client_id` on every API metric
    /// built from this identity. Defaults to [`ClientIdTag::UNKNOWN`], which
    /// falls back to the request's [`scope_request_client_id`]; the route
    /// middleware and the connect entrypoint stamp it via
    /// [`Self::with_client_id`].
    pub client_id: ClientIdTag,
}

impl SandboxApiMetricIdentity {
    pub const fn new(op: &'static str, surface: SandboxApiSurface) -> Self {
        Self {
            op,
            surface,
            client_class: ClientClass::Other,
            client_id: ClientIdTag::UNKNOWN,
        }
    }

    pub const fn native(op: &'static str) -> Self {
        Self::new(op, SandboxApiSurface::Native)
    }

    pub const fn ecw(op: &'static str) -> Self {
        Self::new(op, SandboxApiSurface::Ecw)
    }

    /// Stamp the coarse connecting-client class onto the identity, leaving
    /// `op`/`surface` untouched. Used at the reconnect entrypoints so the
    /// retry-storm metric can split interactive vs cron traffic.
    pub const fn with_client_class(mut self, client_class: ClientClass) -> Self {
        self.client_class = client_class;
        self
    }

    /// Stamp the bounded connecting-client ID onto the identity, leaving every
    /// other field untouched. Used at the reconnect entrypoint so the
    /// reconnect metrics can name the caller, not only its class.
    pub const fn with_client_id(mut self, client_id: ClientIdTag) -> Self {
        self.client_id = client_id;
        self
    }
}

/// Which branch of the user wake/restore claim loop re-drove a losing lap.
/// The branches issue the same four SQL statements per lap, so database-side
/// query counts cannot attribute a claim-lap storm; this tag can.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RestoreClaimLap {
    /// The follower join observed `Claimable` and the caller re-raced.
    ClaimableRejoin,
    /// A lifecycle-conflict claim miss (e.g. a fence-rejected takeover)
    /// re-drove the loop.
    ConflictRedrive,
}

impl RestoreClaimLap {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClaimableRejoin => "claimable_rejoin",
            Self::ConflictRedrive => "conflict_redrive",
        }
    }
}

impl std::fmt::Display for RestoreClaimLap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Emit one losing lap of the user wake/restore claim loop.
pub fn restore_claim_lap(identity: SandboxApiMetricIdentity, lap: RestoreClaimLap) {
    let mut tags = api_identity_tags(identity);
    tags.push(tag("lap", lap));
    counter("sandbox.api.restore_claim.laps", 1, &tags);
}

/// How one caller's pass through the pod-local wake coalescer resolved. A
/// healthy stampede shows one `owned` per pod and the rest `joined`;
/// sustained `joiner_reraced` means runs keep failing under waiting demand.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum WakeCoalesceOutcome {
    /// This caller started the shared run and returned its success.
    Owned,
    /// This caller shared another caller's successful run.
    Joined,
    /// This caller started the shared run and returned its failure.
    OwnerFailed,
    /// This caller shared a failed run and re-entered the gate to re-race.
    JoinerReraced,
    /// The caller's readiness budget elapsed before the shared run published.
    DeadlineElapsed,
    /// The shared run died without publishing; the caller re-entered.
    RunAbandoned,
}

impl WakeCoalesceOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owned => "owned",
            Self::Joined => "joined",
            Self::OwnerFailed => "owner_failed",
            Self::JoinerReraced => "joiner_reraced",
            Self::DeadlineElapsed => "deadline_elapsed",
            Self::RunAbandoned => "run_abandoned",
        }
    }
}

impl std::fmt::Display for WakeCoalesceOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Emit one caller's resolution through the pod-local wake coalescer.
pub fn wake_coalesce_outcome(identity: SandboxApiMetricIdentity, outcome: WakeCoalesceOutcome) {
    let mut tags = api_identity_tags(identity);
    tags.push(tag("outcome", outcome));
    counter("sandbox.api.wake_coalescer.outcome", 1, &tags);
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RouteIdentityDecisionReason {
    ResidentTargetIdentityReused,
    ExistingExecutionTransition,
    FirstIdentityInitialized,
    ExecutionReplaced,
    RotationRequiredUnclassified,
}

impl RouteIdentityDecisionReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ResidentTargetIdentityReused => "resident_target_identity_reused",
            Self::ExistingExecutionTransition => "existing_execution_transition",
            Self::FirstIdentityInitialized => "first_identity_initialized",
            Self::ExecutionReplaced => "execution_replaced",
            Self::RotationRequiredUnclassified => "rotation_required_unclassified",
        }
    }
}

impl std::fmt::Display for RouteIdentityDecisionReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Record the bounded reason that selected a persisted Kubernetes route
/// identity. Identifiers stay in structured logs; this counter deliberately
/// exposes only the closed decision vocabulary.
pub fn route_identity_decision(reason: RouteIdentityDecisionReason) {
    counter(
        "sandbox.api.k8s.route_identity.decision",
        1,
        &[tag("reason", reason)],
    );
}

pub struct ApiStep<'a> {
    /// Caller-facing operation and surface, such as `create/native` or
    /// `resume/ecw`.
    pub identity: SandboxApiMetricIdentity,
    pub backend: &'a str,
    pub template: Option<&'a str>,
    /// Stable step name within the operation.
    pub step: &'a str,
    pub result: &'a str,
    pub started_at: Instant,
    /// Optional lifecycle phase only when a single operation metric spans more
    /// than one lifecycle phase. Do not repeat `operation` here.
    pub phase: Option<&'a str>,
    /// Optional sub-phase for wait loops such as command probes.
    pub wait_phase: Option<&'a str>,
    /// Optional origin of the state being waited on.
    pub since: Option<&'a str>,
}

pub struct ApiStepError<'a> {
    pub identity: SandboxApiMetricIdentity,
    pub backend: &'a str,
    pub template: Option<&'a str>,
    pub step: &'a str,
    pub reason: &'a str,
    pub phase: Option<&'a str>,
    pub wait_phase: Option<&'a str>,
    pub grpc_code: Option<&'a str>,
}

pub struct CreateStep<'a> {
    pub identity: SandboxApiMetricIdentity,
    pub backend: &'a str,
    pub template: Option<&'a str>,
    pub step: &'a str,
    pub result: &'a str,
    pub started_at: Instant,
    pub phase: Option<&'a str>,
}

pub fn api_step_latency(_sandbox_id: SandboxId, sample: ApiStep<'_>) {
    let tags = api_step_tags(
        sample.identity,
        sample.backend,
        sample.template,
        sample.result,
        sample.step,
        StepTagOptions {
            phase: sample.phase,
            wait_phase: sample.wait_phase,
            since: sample.since,
        },
    );
    timing_ms(
        "sandbox.api.step.latency_ms",
        elapsed_ms(sample.started_at),
        &tags,
    );
}

pub fn api_step_error(_sandbox_id: SandboxId, sample: ApiStepError<'_>) {
    let mut tags = api_step_tags(
        sample.identity,
        sample.backend,
        sample.template,
        "error",
        sample.step,
        StepTagOptions {
            phase: sample.phase,
            wait_phase: sample.wait_phase,
            since: None,
        },
    );
    tags.push(tag("reason", sample.reason));
    if let Some(grpc_code) = sample.grpc_code {
        tags.push(tag("grpc_code", grpc_code));
    }
    counter("sandbox.api.error", 1, &tags);
}

pub fn create_step_latency(sandbox_id: SandboxId, sample: CreateStep<'_>) {
    api_step_latency(
        sandbox_id,
        ApiStep {
            identity: sample.identity,
            backend: sample.backend,
            template: sample.template,
            step: sample.step,
            result: sample.result,
            started_at: sample.started_at,
            phase: sample.phase,
            wait_phase: None,
            since: None,
        },
    );
}

pub fn create_step_error(
    sandbox_id: SandboxId,
    identity: SandboxApiMetricIdentity,
    backend: &str,
    template: Option<&str>,
    step: &str,
    reason: &str,
    phase: Option<&str>,
) {
    api_step_error(
        sandbox_id,
        ApiStepError {
            identity,
            backend,
            template,
            step,
            reason,
            phase,
            wait_phase: None,
            grpc_code: None,
        },
    );
}

/// In-process counter for the create-path `poll_until_command_ready` deadline
/// firing. Emitted only when the create operation's deadline elapses; not
/// emitted for wake/start/access call sites of the same poll loop. Increments
/// are an alertable signal of kube-apiserver / APF saturation on the create
/// hot path: under load the sandbox pod proxy never becomes reachable within
/// the configured timeout.
pub fn create_command_ready_timeout(_sandbox_id: SandboxId, template: Option<&str>) {
    let tags = sandbox_tags("fc", template, "timeout");
    counter("sandbox.api.create.command_ready_timeout", 1, &tags);
}

/// Cascade-amplifier signal: emitted when `create_execution`'s
/// `CancelGuard` drops while a node-mgr-unreachable cause was marked, so
/// pod cleanup was deferred to the reconciler instead of being spawned
/// onto a saturated node-mgr. A rising rate indicates the cancel-storm
/// defer path is being hit; the reconciler should then GC the leaked pods.
pub fn create_cancel_cleanup_deferred() {
    counter("sandbox.api.create.cancel_cleanup_deferred", 1, &[]);
}

/// Outcome of a single `read_sandbox_pod` call. Tagged with `outcome` ∈
/// `cache_settled` (cache hit and pod was settled — no GET, no wait),
/// `event_settled` (cache miss/unsettled, but a reflector event arrived in
/// time and the cache became settled — no GET), or `get_fallback` (event
/// budget elapsed or event arrived but cache still unsettled — direct GET to
/// kube-apiserver). Drop ratio `get_fallback` / total is the headline metric
/// for A4 effectiveness.
pub fn read_sandbox_pod_outcome(outcome: &str) {
    let tags = vec![tag("backend", "k8s"), tag("outcome", outcome)];
    counter("sandbox.api.k8s.read_sandbox_pod", 1, &tags);
}

pub fn k8s_blocking_delete_latency(
    resource: &str,
    op: &str,
    result: &str,
    waited: bool,
    started_at: Instant,
) {
    let tags = vec![
        tag("backend", "k8s"),
        tag("resource", resource),
        tag("op", op),
        tag("result", result),
        tag("waited", waited),
    ];
    timing_ms(
        "sandbox.api.k8s.blocking_delete.latency_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

pub fn lifecycle_error(_sandbox_id: SandboxId, identity: SandboxApiMetricIdentity, reason: &str) {
    let mut tags = sandbox_tags_with_identity(identity, "fc", None, "error");
    tags.push(tag("reason", reason));
    counter("sandbox.api.error", 1, &tags);
}

struct StepTagOptions<'a> {
    phase: Option<&'a str>,
    wait_phase: Option<&'a str>,
    since: Option<&'a str>,
}

fn api_step_tags(
    identity: SandboxApiMetricIdentity,
    backend: &str,
    template: Option<&str>,
    result: &str,
    step: &str,
    options: StepTagOptions<'_>,
) -> Vec<String> {
    let mut tags = sandbox_tags_with_identity(identity, backend, template, result);
    tags.push(tag("step", step));
    if let Some(phase) = options.phase {
        tags.push(tag("phase", phase));
    }
    if let Some(wait_phase) = options.wait_phase {
        tags.push(tag("wait_phase", wait_phase));
    }
    if let Some(since) = options.since {
        tags.push(tag("since", since));
    }
    tags
}

fn sandbox_tags_with_identity(
    identity: SandboxApiMetricIdentity,
    backend: &str,
    template: Option<&str>,
    result: &str,
) -> Vec<String> {
    let mut tags = api_identity_tags(identity);
    tags.extend(sandbox_tags(backend, template, result));
    tags
}

/// The `op`, `surface` and `client_id` tags every API metric built from a
/// [`SandboxApiMetricIdentity`] carries. Public so the API server's own
/// `sandbox.api.*` recorders tag the same way.
pub fn api_identity_tags(identity: SandboxApiMetricIdentity) -> Vec<String> {
    vec![
        tag("op", identity.op),
        tag("surface", identity.surface.as_str()),
        tag("client_id", identity_client_id(identity).as_str()),
    ]
}

fn identity_client_id(identity: SandboxApiMetricIdentity) -> ClientIdTag {
    if identity.client_id == ClientIdTag::UNKNOWN {
        request_client_id()
    } else {
        identity.client_id
    }
}
