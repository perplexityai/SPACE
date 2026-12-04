//! The API's sandbox metric vocabulary that substrate operations carry,
//! [`SandboxApiMetricIdentity`] among it, next to the `sandbox.api.step.*` and
//! `sandbox.api.error` recorders that the API server and its Kubernetes
//! adapter both record, and their tag helpers. The API server's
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
