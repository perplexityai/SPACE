use std::time::Instant;

use pplx_space_metrics_emit::{
    counter, distribution, elapsed_ms, metric_vocabulary, tag, timing_ms,
};
use pplx_space_public_api_http::metrics::ErrorReason;
use pplx_space_substrate::metrics::sandbox::api::api_identity_tags;

pub use pplx_space_sandbox_lifecycle::metrics::reconnect::{
    ReconnectAttempt, ReconnectEntrypoint, ReconnectOutcome, ReconnectReason,
    ReconnectTerminalPhase, reconnect_attempt,
};
pub use pplx_space_sandbox_lifecycle::metrics::requested_size::{
    RequestedCompute, RequestedKind, RequestedSize, requested_size,
};
pub use pplx_space_substrate::metrics::sandbox::api::{
    ApiStep, ApiStepError, ClientClass, ClientIdTag, CreateStep, ParseClientClassError,
    SandboxApiMetricIdentity, SandboxApiSurface, api_step_error, api_step_latency,
    create_step_error, create_step_latency, lifecycle_error, request_client_id,
    scope_request_client_id,
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TemplateSelectorKind {
    Latest,
    Tag,
    Digest,
    DigestPrefix,
}

impl TemplateSelectorKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::Tag => "tag",
            Self::Digest => "digest",
            Self::DigestPrefix => "digest_prefix",
        }
    }
}

impl std::fmt::Display for TemplateSelectorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TemplateTagShape {
    Latest,
    GitSha40,
    Other,
    NotTag,
}

impl TemplateTagShape {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::GitSha40 => "git_sha_40",
            Self::Other => "other",
            Self::NotTag => "not_tag",
        }
    }
}

impl std::fmt::Display for TemplateTagShape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct TemplateSelectorRequest<'a> {
    pub identity: SandboxApiMetricIdentity,
    pub template: &'a str,
    pub selector_kind: TemplateSelectorKind,
    pub tag_shape: TemplateTagShape,
    pub requested_tag: &'a str,
}

pub const DORMANT_ACTIVATION_THRESHOLD_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DormantActivationAgeSource {
    LastUsedAt,
    UpdatedAt,
}

impl DormantActivationAgeSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LastUsedAt => "last_used_at",
            Self::UpdatedAt => "updated_at",
        }
    }
}

impl std::fmt::Display for DormantActivationAgeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DormantActivationAgeBucket {
    SevenToTenDays,
    TenToFourteenDays,
    FourteenToTwentyDays,
    TwentyToThirtyDays,
    ThirtyToSixtyDays,
    SixtyToNinetyDays,
    NinetyDaysPlus,
}

impl DormantActivationAgeBucket {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SevenToTenDays => "7d_10d",
            Self::TenToFourteenDays => "10d_14d",
            Self::FourteenToTwentyDays => "14d_20d",
            Self::TwentyToThirtyDays => "20d_30d",
            Self::ThirtyToSixtyDays => "30d_60d",
            Self::SixtyToNinetyDays => "60d_90d",
            Self::NinetyDaysPlus => "90d_plus",
        }
    }
}

impl std::fmt::Display for DormantActivationAgeBucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct DormantActivation<'a> {
    pub identity: SandboxApiMetricIdentity,
    pub action: &'a str,
    pub from_lifecycle: &'a str,
    pub idle_age_secs: u64,
    pub age_source: DormantActivationAgeSource,
}

metric_vocabulary!(
    /// How one timeout update (ECW or native `/v1`) chose between the
    /// lock-free read and the sandbox row lock. Exactly one value is
    /// recorded per call, before any lock wait, so calls that later expire
    /// waiting for the lock still count. The `skipped_*` share of the total
    /// is how often unchanged timeout updates avoid the lock; the
    /// `locked_*` values say why the rest still take it.
    TimeoutUpdateLockDecision {
        /// Unchanged policy on a created, paused or suspended sandbox.
        SkippedAbsent => "skipped_absent",
        /// Unchanged policy on a started sandbox with a known execution
        /// generation.
        SkippedPresent => "skipped_present",
        /// The call changes the stored policy.
        LockedPolicyChanged => "locked_policy_changed",
        /// The caller's expected policy differs from the stored one.
        LockedExpectedMismatch => "locked_expected_mismatch",
        /// Unchanged policy, but only a locked read can settle whether a
        /// runtime must receive it.
        LockedPresenceUnknown => "locked_presence_unknown",
    }
);

/// Record how a timeout update chose its read. No per-sandbox tags.
pub fn timeout_update_lock_decision(decision: TimeoutUpdateLockDecision) {
    counter(
        "sandbox.api.timeout_update.lock_decision",
        1,
        &[tag("decision", decision)],
    );
}

pub fn template_selector_requested(sample: TemplateSelectorRequest<'_>) {
    let mut tags = api_identity_tags(sample.identity);
    tags.push(tag("template", sample.template));
    tags.push(tag("selector_kind", sample.selector_kind));
    tags.push(tag("tag_shape", sample.tag_shape));
    tags.push(tag("requested_tag", sample.requested_tag));
    counter("sandbox.api.template_selector.requested", 1, &tags);
}

/// Record one successful sandbox activation's idle age. Every sample feeds
/// the ungated `sandbox.api.activation_idle_age_secs` distribution — the
/// sub-threshold mass is what sizes archival-TTL candidates, so the exact age
/// must not be gated or bucketed away. Samples older than
/// [`DORMANT_ACTIVATION_THRESHOLD_SECS`] additionally increment the bucketed
/// `sandbox.api.dormant_activation` counter.
pub fn dormant_activation(sample: DormantActivation<'_>) {
    distribution(
        "sandbox.api.activation_idle_age_secs",
        sample.idle_age_secs as f64,
        &activation_idle_age_tags(&sample),
    );
    if let Some(bucket) = dormant_activation_age_bucket(sample.idle_age_secs) {
        counter(
            "sandbox.api.dormant_activation",
            1,
            &dormant_activation_tags(&sample, bucket),
        );
    }
}

/// Records the outcome of one sandbox API route response.
///
/// A 4xx or 5xx response increments `sandbox.api.request_error` exactly once,
/// tagged with `op`, `surface`, `status_code` and `result_class`. This is the
/// failed-request count. A 4xx sample of either metric also carries
/// `error_reason`: the response's [`ErrorReason`], or `other` when it names
/// none.
///
/// It is deliberately a separate metric from `sandbox.api.error`, which holds
/// the step-level errors that handlers classify by `reason`
/// (`api_step_error`, `lifecycle_error`). Those can fire several times for one
/// request, or for a request that later succeeds, and many route failures
/// (404s, validation errors) have no step error at all. If both were emitted
/// under one name, summing that metric would count each classified failure
/// twice.
pub fn route_outcome(
    identity: SandboxApiMetricIdentity,
    status_code: u16,
    error_reason: Option<ErrorReason>,
    started_at: Instant,
    template_name: Option<&str>,
) {
    let result_class = match status_code {
        100..=399 => "success",
        400..=499 => "client_error",
        500..=599 => "server_error",
        _ => "error",
    };
    let result = if status_code < 400 {
        "success"
    } else {
        "error"
    };
    let mut tags = api_identity_tags(identity);
    tags.push(tag("result", result));
    tags.push(tag("result_class", result_class));
    tags.push(tag("status_code", status_code));
    if let Some(error_reason) = ErrorReason::for_response(status_code, error_reason) {
        tags.push(tag("error_reason", error_reason));
    }
    if let Some(template_name) = template_name {
        tags.push(tag("template_name", template_name));
    }
    timing_ms("sandbox.api.latency_ms", elapsed_ms(started_at), &tags);

    if status_code >= 400 {
        counter("sandbox.api.request_error", 1, &tags);
    }
}

/// One sandbox returned successfully from a warm or cold create, including
/// accepted creates whose guest readiness is still pending.
pub fn sandbox_created(tls_interception_on: bool) {
    let tls_interception = if tls_interception_on { "on" } else { "off" };
    let tags = [
        tag("tls.interception", tls_interception),
        tag("client_id", request_client_id().as_str()),
    ];
    counter("sandbox.api.created", 1, &tags);
}

/// One completed create, tagged with where its vCPU and memory came from.
/// `shape_source:default` means the platform default shape applied.
pub fn create_shape_source(shape_source: &str, runtime: &str, template: &str) {
    let tags = [
        tag("shape_source", shape_source),
        tag("runtime", runtime),
        tag("template", template),
    ];
    counter("sandbox.api.create.shape_source", 1, &tags);
}

/// Which lifecycle action's completion the wake shield was guarding — the
/// `action` tag on [`wake_completion_cancelled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeCompletionAction {
    Wake,
    Restore,
}

impl WakeCompletionAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Wake => "wake",
            Self::Restore => "restore",
        }
    }
}

impl std::fmt::Display for WakeCompletionAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Terminal outcome of one shielded wake-completion redrive — the `outcome`
/// tag on [`wake_completion_redrive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeCompletionRedriveOutcome {
    /// The redrive hydrated the execution and ran the fenced
    /// `restoring -> started` CAS: the row converged as if the cancelled
    /// request had survived.
    Completed,
    /// Another actor — a client retry, the node published-state
    /// convergence, the sweeper — moved the row first; nothing written.
    AlreadyResolved,
    /// The execution never became routable (or an unexpired restore lease
    /// kept another attempt's ownership) within the budget; the row stays
    /// `restoring` and the sweeper remains the backstop.
    Abandoned,
    /// The concurrent-redrive cap was full when the cancellation fired; no
    /// redrive was spawned and the sweeper backstops the row. A sustained
    /// rate means a cancel storm is in progress.
    Shed,
}

impl WakeCompletionRedriveOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::AlreadyResolved => "already_resolved",
            Self::Abandoned => "abandoned",
            Self::Shed => "shed",
        }
    }
}

impl std::fmt::Display for WakeCompletionRedriveOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A wake/restore request was cancelled mid-flight (client disconnect
/// dropped the handler future) after the restore had been dispatched to the
/// node, and the shielded completion redrive was spawned (or shed) in its
/// place. Before the shield existed these deaths were invisible (an APM
/// span with no HTTP status) and each one left the row stuck at `restoring`
/// until the transient-lifecycle sweeper's age threshold passed.
pub fn wake_completion_cancelled(action: WakeCompletionAction) {
    counter(
        "sandbox.api.wake_completion.cancelled",
        1,
        &[pplx_space_metrics_emit::tag("action", action.as_str())],
    );
}

/// Terminal outcome of one shielded wake-completion redrive; see
/// [`WakeCompletionRedriveOutcome`] for the closed outcome set. A sustained
/// `abandoned` rate means node-side restores are failing after their
/// callers hang up; a sustained `shed` rate means a cancel storm exhausted
/// the concurrent-redrive cap.
pub fn wake_completion_redrive(outcome: WakeCompletionRedriveOutcome) {
    counter(
        "sandbox.api.wake_completion.redrive",
        1,
        &[pplx_space_metrics_emit::tag("outcome", outcome.as_str())],
    );
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ServiceRoutePodVerifyOutcome {
    Ready,
    Missing,
    Terminal,
    Unschedulable,
    NoIp,
    UidMismatch,
    Timeout,
    KubeError,
}

impl ServiceRoutePodVerifyOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Missing => "missing",
            Self::Terminal => "terminal",
            Self::Unschedulable => "unschedulable",
            Self::NoIp => "no_ip",
            Self::UidMismatch => "uid_mismatch",
            Self::Timeout => "timeout",
            Self::KubeError => "kube_error",
        }
    }
}

impl std::fmt::Display for ServiceRoutePodVerifyOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn service_route_pod_verify(outcome: ServiceRoutePodVerifyOutcome, started_at: Instant) {
    let tags = vec![tag("backend", "k8s"), tag("outcome", outcome.as_str())];
    counter("sandbox.api.k8s.service_route_pod_verify", 1, &tags);
    timing_ms(
        "sandbox.api.k8s.service_route_pod_verify.latency_ms",
        elapsed_ms(started_at),
        &tags,
    );
}

fn dormant_activation_age_bucket(idle_age_secs: u64) -> Option<DormantActivationAgeBucket> {
    if idle_age_secs <= DORMANT_ACTIVATION_THRESHOLD_SECS {
        return None;
    }

    let days = idle_age_secs / (24 * 60 * 60);
    match days {
        7..=9 => Some(DormantActivationAgeBucket::SevenToTenDays),
        10..=13 => Some(DormantActivationAgeBucket::TenToFourteenDays),
        14..=19 => Some(DormantActivationAgeBucket::FourteenToTwentyDays),
        20..=29 => Some(DormantActivationAgeBucket::TwentyToThirtyDays),
        30..=59 => Some(DormantActivationAgeBucket::ThirtyToSixtyDays),
        60..=89 => Some(DormantActivationAgeBucket::SixtyToNinetyDays),
        _ => Some(DormantActivationAgeBucket::NinetyDaysPlus),
    }
}

fn activation_idle_age_tags(sample: &DormantActivation<'_>) -> Vec<String> {
    let mut tags = api_identity_tags(sample.identity);
    tags.push(tag("action", sample.action));
    tags.push(tag("from_lifecycle", sample.from_lifecycle));
    tags.push(tag("age_source", sample.age_source));
    tags
}

fn dormant_activation_tags(
    sample: &DormantActivation<'_>,
    bucket: DormantActivationAgeBucket,
) -> Vec<String> {
    let mut tags = activation_idle_age_tags(sample);
    tags.push(tag("idle_age_bucket", bucket));
    tags
}

pub use pplx_space_sandbox_admission::metrics::{client_limit, client_live_cap};

#[cfg(test)]
mod tests;
