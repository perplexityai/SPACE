use std::time::Instant;

use pplx_space_metrics_emit::{counter, elapsed_ms, tag, timing_ms};
use pplx_space_substrate::metrics::sandbox::api::api_identity_tags;

pub use pplx_space_sandbox_lifecycle::metrics::dormant_activation::{
    DORMANT_ACTIVATION_THRESHOLD_SECS, DormantActivation, DormantActivationAgeBucket,
    DormantActivationAgeSource, dormant_activation,
};
pub use pplx_space_sandbox_lifecycle::metrics::reconnect::{
    ReconnectAttempt, ReconnectEntrypoint, ReconnectOutcome, ReconnectReason,
    ReconnectTerminalPhase, reconnect_attempt,
};
pub use pplx_space_sandbox_lifecycle::metrics::requested_size::{
    RequestedCompute, RequestedKind, RequestedSize, requested_size,
};
pub use pplx_space_sandbox_lifecycle::metrics::timeout_update::{
    TimeoutUpdateLockDecision, timeout_update_lock_decision,
};
pub use pplx_space_sandbox_lifecycle::metrics::wake_completion::{
    WakeCompletionAction, WakeCompletionRedriveOutcome, wake_completion_cancelled,
    wake_completion_redrive,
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

pub fn template_selector_requested(sample: TemplateSelectorRequest<'_>) {
    let mut tags = api_identity_tags(sample.identity);
    tags.push(tag("template", sample.template));
    tags.push(tag("selector_kind", sample.selector_kind));
    tags.push(tag("tag_shape", sample.tag_shape));
    tags.push(tag("requested_tag", sample.requested_tag));
    counter("sandbox.api.template_selector.requested", 1, &tags);
}

/// Records the outcome of one sandbox API route response.
///
/// A 4xx or 5xx response increments `sandbox.api.request_error` exactly once,
/// tagged with `op`, `surface`, `status_code` and `result_class`. This is the
/// failed-request count.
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

pub use pplx_space_sandbox_admission::metrics::{client_limit, client_live_cap};

#[cfg(test)]
mod tests;
