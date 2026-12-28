//! Cluster-wide sandbox activation admission.
//!
//! A shared token bucket gates sandbox *activations* — cold create/start and
//! restore work that spends a node slot (and optionally a Kubernetes pod) —
//! before API and cluster-controller execution paths fan out to substrate
//! placement. The bucket lives in Redis: a single atomic `EVALSHA` per
//! admission does refill + consume + TTL against one key, so every replica
//! shares one rate with no `SELECT … FOR UPDATE` contention and no OLTP
//! coupling.
//!
//! The limiter is a guardrail, not a correctness gate, so it **fails open**:
//! any Redis error (unreachable, timeout, malformed reply) admits the
//! activation and emits a `store_unavailable` decision metric. It must never
//! become a single point of failure on the create path.

use std::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use pplx_space_env_vars::{env_flag_var, parse_positive_f64_env, valid_positive_f64};
use pplx_space_feature_flags::{Attributes, FeatureFlagClient, SPACE_CLUSTER_RATE_LIMITER_FLAG};
use pplx_space_sandbox_metrics::admission::{
    AdmissionDecision, AdmissionRejectReason, ClusterUnscheduledPodBacklog,
};
use tokio_util::sync::CancellationToken;

use crate::AdmissionSignals;
use crate::client_live_cap::{ClientLiveCap, ClientLiveCapConfig, LiveCapRefusal};
use pplx_space_accounts::ClientId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::retry_after::RETRY_AFTER_FLOOR;
pub(crate) use pplx_space_substrate::retry_after::{capacity_retry_after, jittered_retry_after};
use pplx_space_substrate::{
    ActivationAdmission, ActivationAdmissionClass, ActivationAdmissionFuture,
    ActivationAdmissionRejection, ActivationRejectionKind, LiveCapFuture, NetworkSlotHeadroom,
    PrecheckBucketState, UnscheduledPodBacklog, UnscheduledPodBacklogUnknown,
};

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
#[cfg(test)]
mod tests;

use pplx_space_sandbox_admission_store::{ActivationBucket, TokenOutcome};

const DEFAULT_REFILL_RPS: f64 = 60.0;
const DEFAULT_BURST: f64 = 60.0;
const DEFAULT_ENABLED: bool = true;
const ENABLED_ENV: &str = "SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED";
const DEFAULT_SLOT_CHECK_ENABLED: bool = false;
const SLOT_CHECK_ENABLED_ENV: &str = "SPACE_CLUSTER_ACTIVATION_ADMISSION_SLOT_CHECK_ENABLED";
const MAX_UNSCHEDULED_PODS_ENV: &str = "SPACE_CLUSTER_ACTIVATION_ADMISSION_MAX_UNSCHEDULED_PODS";
const DEFAULT_UNSCHEDULED_POD_MAX_STALE: Duration = Duration::from_secs(30);
const UNSCHEDULED_POD_MAX_STALE_SECS_ENV: &str =
    "SPACE_CLUSTER_ACTIVATION_ADMISSION_UNSCHEDULED_POD_MAX_STALE_SECS";
/// Test-only: smoke runs shrink the bucket so a short probe can drain it.
const BURST_ENV: &str = "SPACE_CLUSTER_ACTIVATION_ADMISSION_BURST";
const REFILL_RPS_ENV: &str = "SPACE_CLUSTER_ACTIVATION_ADMISSION_REFILL_RPS";
const REDIS_URL_ENV: &str = "SPACE_REDIS_URL";

#[derive(Clone)]
pub struct ClusterSandboxAdmission {
    substrate: Arc<dyn AdmissionSignals>,
    bucket: Option<ActivationBucket>,
    config: ClusterSandboxAdmissionConfig,
    feature_flags: FeatureFlagClient,
    /// What the rate-limiter flag is evaluated with besides its constant
    /// subject: this process's cluster id (see [`crate::limiter_flags`]).
    flag_attributes: Attributes,
    /// The per-client live cap, which runs on its own switch: the cluster
    /// bucket being off doesn't turn it off.
    live_cap: ClientLiveCap,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClusterSandboxAdmissionConfig {
    pub enabled: bool,
    pub refill_rps: f64,
    pub burst: f64,
    /// The shared token-bucket store URL (`redis://` / `rediss://`). `None`
    /// disables the bucket (fail-open `misconfigured`). Carried in config so
    /// `with_config` is a complete, testable interface; the process-env read
    /// lives only in [`Self::from_env`].
    pub redis_url: Option<String>,
    /// Refuse an activation with a 503 when no start-eligible node has a free
    /// network slot. Off by default, and independent of `enabled`: it runs
    /// with the limiter off too.
    pub slot_check_enabled: bool,
    /// Refuse a cold create with a 503 when unscheduled sandbox pods waiting on
    /// `kube-scheduler` reach or exceed this ceiling. `None` (default; unset or
    /// `0`) disables the gate. Independent of `enabled`, like
    /// `slot_check_enabled`.
    pub max_unscheduled_pods: Option<NonZeroU64>,
    /// How long a stale reflector snapshot at or above `max_unscheduled_pods`
    /// keeps rejecting cold creates across a watch error or re-list before
    /// failing open. `None` (`0` in env) disables the stale hold so any stale
    /// watch fails open immediately.
    pub unscheduled_pod_max_stale: Option<Duration>,
}

impl Default for ClusterSandboxAdmissionConfig {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_ENABLED,
            refill_rps: DEFAULT_REFILL_RPS,
            burst: DEFAULT_BURST,
            redis_url: None,
            slot_check_enabled: DEFAULT_SLOT_CHECK_ENABLED,
            max_unscheduled_pods: None,
            unscheduled_pod_max_stale: Some(DEFAULT_UNSCHEDULED_POD_MAX_STALE),
        }
    }
}

impl ClusterSandboxAdmissionConfig {
    pub fn from_env() -> Self {
        let defaults = Self::default();
        Self {
            enabled: env_flag_var(ENABLED_ENV, defaults.enabled),
            refill_rps: parse_positive_f64_env(REFILL_RPS_ENV, defaults.refill_rps),
            burst: pplx_space_test_hooks::test_hook_var(BURST_ENV)
                .and_then(|raw| raw.trim().parse::<f64>().ok())
                .filter(|burst| burst.is_finite() && *burst >= 1.0)
                .unwrap_or(defaults.burst),
            redis_url: std::env::var(REDIS_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
            slot_check_enabled: env_flag_var(SLOT_CHECK_ENABLED_ENV, defaults.slot_check_enabled),
            max_unscheduled_pods: parse_optional_nonzero_u64_env(MAX_UNSCHEDULED_PODS_ENV),
            unscheduled_pod_max_stale: parse_optional_duration_secs_env(
                UNSCHEDULED_POD_MAX_STALE_SECS_ENV,
                defaults.unscheduled_pod_max_stale,
            ),
        }
    }
}

fn parse_optional_nonzero_u64_env(name: &str) -> Option<NonZeroU64> {
    let raw = std::env::var(name).ok()?;
    parse_optional_nonzero_u64(name, &raw)
}

fn parse_optional_nonzero_u64(name: &str, raw: &str) -> Option<NonZeroU64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.parse::<u64>() {
        Ok(value) => NonZeroU64::new(value),
        Err(error) => {
            tracing::warn!(
                var = name,
                %error,
                "invalid cluster admission cap; leaving it unset"
            );
            None
        }
    }
}

fn parse_optional_duration_secs_env(name: &str, default: Option<Duration>) -> Option<Duration> {
    let Some(raw) = std::env::var(name).ok() else {
        return default;
    };
    parse_optional_duration_secs(name, &raw, default)
}

fn parse_optional_duration_secs(
    name: &str,
    raw: &str,
    default: Option<Duration>,
) -> Option<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return default;
    }
    match trimmed.parse::<u64>() {
        Ok(0) => None,
        Ok(secs) => Some(Duration::from_secs(secs)),
        Err(error) => {
            tracing::warn!(
                var = name,
                %error,
                "invalid cluster admission duration; using default"
            );
            default
        }
    }
}

pub use pplx_space_substrate::activation_class::ClusterActivationClass;

/// Admission rejects only when the cluster is out of activation capacity. Every
/// other failure mode (Redis error, capacity-probe error, missing store) fails
/// open inside [`ClusterSandboxAdmission::admit_activation`] and never reaches a
/// caller — the limiter is a guardrail, not a create-path SPOF.
///
/// The [`ActivationRejectionKind`] decides how a caller is answered and how the
/// async dispatcher retries: a full token bucket is transient backpressure that
/// re-queues indefinitely behind the limiter, while an empty or full cluster is
/// a capacity outage that re-queues against the bounded transient-error budget,
/// so a full-cluster incident eventually terminates the create rather than
/// re-queuing forever.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ClusterAdmissionError {
    kind: ActivationRejectionKind,
    message: String,
    retry_after: Duration,
}

impl ClusterAdmissionError {
    pub fn kind(&self) -> ActivationRejectionKind {
        self.kind
    }

    pub fn retry_after(&self) -> Duration {
        self.retry_after
    }
}

impl From<ClusterAdmissionError> for pplx_space_substrate::ControllerError {
    fn from(error: ClusterAdmissionError) -> Self {
        let ClusterAdmissionError {
            kind,
            message,
            retry_after,
        } = error;
        kind.controller_error(message, Some(retry_after))
    }
}

impl ClusterSandboxAdmission {
    /// The cluster limiter and the live cap, both configured from the
    /// environment.
    pub fn new(substrate: impl AdmissionSignals + Clone, feature_flags: FeatureFlagClient) -> Self {
        let live_cap = ClientLiveCap::new(substrate.clone(), feature_flags.clone());
        Self::with_config(
            substrate,
            ClusterSandboxAdmissionConfig::from_env(),
            feature_flags,
        )
        .with_live_cap(live_cap)
    }

    /// Replace the live cap, which [`Self::with_config`] leaves capping
    /// nothing.
    pub fn with_live_cap(mut self, live_cap: ClientLiveCap) -> Self {
        self.live_cap = live_cap;
        self
    }

    /// The per-client live cap this admission runs.
    pub fn live_cap(&self) -> &ClientLiveCap {
        &self.live_cap
    }

    pub fn with_config(
        substrate: impl AdmissionSignals + Clone,
        config: ClusterSandboxAdmissionConfig,
        feature_flags: FeatureFlagClient,
    ) -> Self {
        // Borrow the URL to build the bucket before the config is moved into
        // sanitize_config; env parsing already happened in from_env.
        let bucket = build_bucket(config.redis_url.as_deref());
        let config = sanitize_config(config);
        substrate.set_unscheduled_pod_reconfirm_threshold(config.max_unscheduled_pods);
        let live_cap = ClientLiveCap::with_config(
            substrate.clone(),
            ClientLiveCapConfig::default(),
            feature_flags.clone(),
        );
        Self {
            substrate: Arc::new(substrate),
            bucket,
            config,
            feature_flags,
            flag_attributes: crate::limiter_flags::process_attributes(),
            live_cap,
        }
    }

    /// This admission with its flag evaluated as if this process ran in
    /// `cluster_id`. The embedded live cap keeps its own attributes.
    #[cfg(test)]
    pub(crate) fn with_flag_cluster_id(
        mut self,
        cluster_id: Option<&pplx_space_cluster_id::ClusterId>,
    ) -> Self {
        self.flag_attributes = crate::limiter_flags::attributes(cluster_id);
        self
    }

    /// Whether the limiter should shape this activation, under the
    /// env-master-first policy: `SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED` is
    /// the hard off, and the flag can only disable a limiter the env var
    /// enabled. A deployment with no flag provider installed keeps the limiter
    /// its environment asked for; one whose provider is installed and cannot
    /// answer falls back to the flag's declaration, which is on.
    fn admission_enabled(&self) -> bool {
        self.feature_flags.gate_enabled_with_attributes(
            self.config.enabled,
            SPACE_CLUSTER_RATE_LIMITER_FLAG,
            crate::limiter_flags::SUBJECT,
            self.flag_attributes.clone(),
        )
    }

    /// This limiter's liveness-heartbeat loop, for the caller to spawn.
    ///
    /// A method rather than a free function so that starting a heartbeat takes
    /// a limiter in hand: a tick from a process whose admission path does not
    /// exist would vouch for a decision counter that process never writes.
    /// That is a shape, not an enforced guarantee — this and the constructor
    /// are both `pub`. The returned loop itself captures nothing from `self`
    /// (only the token and a `fn()`), so the spawned task holds no limiter.
    ///
    /// A heartbeat visible in Datadog means this process is running and the
    /// whole chain from its `counter` call to ingestion works. It does **not**
    /// mean the admission decision counter's call sites are reachable, and it
    /// reports nothing about the limiter's configuration or its verdicts.
    pub fn liveness_heartbeat(
        &self,
        shutdown_token: CancellationToken,
    ) -> impl Future<Output = ()> + Send + 'static {
        tracing::info!(
            env_enabled = self.config.enabled,
            interval_secs = crate::limiter_liveness::HEARTBEAT_INTERVAL.as_secs(),
            "cluster activation limiter liveness heartbeat starting"
        );
        pplx_space_service_lifecycle::run_heartbeat(
            crate::limiter_liveness::HEARTBEAT_INTERVAL,
            shutdown_token,
            pplx_space_sandbox_metrics::admission::cluster_heartbeat,
        )
    }

    /// Consume one activation token from the shared cluster bucket.
    ///
    /// Rejects as [`ActivationRejectionKind::EmptyCluster`] when the cluster has
    /// no start-capable nodes, or [`ActivationRejectionKind::RateLimited`] when
    /// the shared bucket is empty. On any Redis error the limiter fails open:
    /// the activation is admitted and a `store_unavailable` decision metric is
    /// emitted rather than returning an error.
    ///
    /// Never runs the slot check: an activation charged through here may reuse
    /// a pod an earlier owner created, or be bound to one node with
    /// `spec.nodeName`, and a cluster-wide count can't tell either from a full
    /// cluster. See [`Self::admit_cold_create`].
    pub async fn admit_activation(
        &self,
        class: ClusterActivationClass,
    ) -> Result<(), ClusterAdmissionError> {
        self.admit_with_slot_check(class, false).await
    }

    /// [`Self::admit_activation`] for a cold create, after its warm-pool
    /// attempt missed or when it skips the pool (a node-pool or fork-restore
    /// create): the one activation that always builds a new pod kube-scheduler
    /// places. A start of a `stopped` sandbox may be bound to the node its
    /// disk is on, and a `created` one may already have a pod, so neither
    /// comes here. With the slot check on, it also rejects as
    /// [`ActivationRejectionKind::NoFreeSlot`] when no start-eligible node has a
    /// free network slot; with `max_unscheduled_pods` set, it rejects as
    /// [`ActivationRejectionKind::UnscheduledPodBacklog`] when unscheduled
    /// sandbox pods reach that ceiling.
    pub async fn admit_cold_create(&self) -> Result<(), ClusterAdmissionError> {
        self.admit_with_slot_check(ClusterActivationClass::Cold, true)
            .await
    }

    async fn admit_with_slot_check(
        &self,
        class: ClusterActivationClass,
        cold_create: bool,
    ) -> Result<(), ClusterAdmissionError> {
        // `false` means admission is disabled or a capacity probe failed —
        // already metered inside `prepare_activation_admission`, which admits
        // open without the bucket.
        if !prepare_activation_admission(
            &*self.substrate,
            &self.config,
            self.admission_enabled(),
            class,
            cold_create,
        )
        .await?
        {
            return Ok(());
        }

        let Some(bucket) = self.bucket.as_ref() else {
            // Enabled but no usable store (missing/invalid SPACE_REDIS_URL):
            // admit (never a startup crash / SPOF), but flag it as a distinct
            // steady-state `misconfigured` signal to page on — the guardrail is
            // silently absent, not merely riding out a transient Redis blip.
            emit_decision(
                class,
                AdmissionDecision::Accepted,
                AdmissionRejectReason::Misconfigured,
                None,
            );
            return Ok(());
        };

        match bucket
            .consume(self.config.refill_rps, self.config.burst, 1.0)
            .await
        {
            Ok(TokenOutcome::Admitted { remaining }) => {
                emit_decision(
                    class,
                    AdmissionDecision::Accepted,
                    AdmissionRejectReason::None,
                    Some(remaining),
                );
                Ok(())
            }
            Ok(TokenOutcome::RateLimited { remaining }) => {
                emit_decision(
                    class,
                    AdmissionDecision::Rejected,
                    AdmissionRejectReason::RateLimited,
                    Some(remaining),
                );
                Err(self.rate_limited(remaining))
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    operation_class = %class.metric_class(),
                    "cluster activation admission store unavailable; admitting (fail open)"
                );
                emit_decision(
                    class,
                    AdmissionDecision::Accepted,
                    AdmissionRejectReason::StoreUnavailable,
                    None,
                );
                Ok(())
            }
        }
    }
}

impl ClusterSandboxAdmission {
    fn rate_limited(&self, remaining: f64) -> ClusterAdmissionError {
        ClusterAdmissionError {
            kind: ActivationRejectionKind::RateLimited,
            // Server-wide throttle, worded so a client can tell it apart
            // from the per-client concurrency limit: this one is not
            // caused by (nor fixable by) the client's own request rate.
            message: "Server rate limit: the sandbox platform is shedding \
                      create/restore load to protect shared cluster capacity. \
                      Not specific to your client — retry with backoff."
                .to_string(),
            retry_after: rate_limited_retry_after(remaining, self.config.refill_rps),
        }
    }

    /// Refuse when [`Self::admit_activation`] would refuse `class` as
    /// [`ActivationRejectionKind::RateLimited`] right now, taking no token.
    /// Every other outcome of the charge admits here and is left to it: a
    /// disabled limiter, a failed capacity probe or Redis error (both of
    /// which the charge fails open on), a missing store, and an empty
    /// cluster (which the charge refuses with its own error).
    ///
    /// Meters nothing: the caller decides whether the refusal ends its
    /// request, and meters it with [`Self::record_precheck_refusal`] when it
    /// does. An admitted pre-check is metered by the charge that follows.
    pub async fn precheck_activation(
        &self,
        class: ClusterActivationClass,
    ) -> Result<(), PrecheckShed> {
        if !self.admission_enabled() {
            return Ok(());
        }
        // The same probe the charge's empty-cluster guard reads, so a probe
        // failure keeps the charge's fail-open. It's a node-cache read on
        // Kubernetes, the one substrate that pre-checks.
        let eligible_nodes = match self.substrate.eligible_start_node_count().await {
            Ok(eligible_nodes) if !should_reject_empty(eligible_nodes, self.config.refill_rps) => {
                eligible_nodes
            }
            Ok(_) | Err(_) => return Ok(()),
        };
        let Some(bucket) = self.bucket.as_ref() else {
            return Ok(());
        };
        match bucket.peek(self.config.refill_rps, self.config.burst).await {
            Ok(tokens) if tokens < 1.0 => Err(PrecheckShed {
                error: self.rate_limited(tokens),
                state: PrecheckBucketState {
                    eligible_nodes,
                    tokens,
                },
            }),
            Ok(_) => Ok(()),
            Err(error) => {
                tracing::debug!(
                    %error,
                    operation_class = %class.metric_class(),
                    "cluster activation admission pre-check store unavailable; admitting"
                );
                Ok(())
            }
        }
    }

    /// Meter a [`Self::precheck_activation`] refusal the caller returned, as
    /// the rejected charge it stands in for: the same decision and the same
    /// eligible-node, refill-rate and token gauges.
    pub fn record_precheck_refusal(
        &self,
        class: ClusterActivationClass,
        state: Option<PrecheckBucketState>,
    ) {
        if let Some(count) = state.and_then(|state| state.eligible_nodes) {
            pplx_space_sandbox_metrics::admission::cluster_eligible_nodes(count);
        }
        pplx_space_sandbox_metrics::admission::cluster_refill_rps(self.config.refill_rps);
        emit_decision(
            class,
            AdmissionDecision::Rejected,
            AdmissionRejectReason::RateLimited,
            state.map(|state| state.tokens),
        );
    }
}

/// A [`ClusterSandboxAdmission::precheck_activation`] shed: the refusal the
/// charge would return, and what the pre-check read, for its metering.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct PrecheckShed {
    pub error: ClusterAdmissionError,
    pub state: PrecheckBucketState,
}

fn cluster_class(class: ActivationAdmissionClass) -> ClusterActivationClass {
    match class {
        ActivationAdmissionClass::Cold => ClusterActivationClass::Cold,
        ActivationAdmissionClass::Restore => ClusterActivationClass::Restore,
    }
}

impl ActivationAdmission for ClusterSandboxAdmission {
    fn admit(&self, class: ActivationAdmissionClass) -> ActivationAdmissionFuture<'_> {
        let class = cluster_class(class);
        Box::pin(async move {
            self.admit_with_slot_check(class, false)
                .await
                .map_err(|error| {
                    ActivationAdmissionRejection::new(
                        error.to_string(),
                        Some(error.retry_after()),
                        error.kind(),
                    )
                })
        })
    }

    fn precheck(&self, class: ActivationAdmissionClass) -> ActivationAdmissionFuture<'_> {
        let class = cluster_class(class);
        Box::pin(async move {
            self.precheck_activation(class)
                .await
                .map_err(|PrecheckShed { error, state }| {
                    ActivationAdmissionRejection::new(
                        error.to_string(),
                        Some(error.retry_after()),
                        error.kind(),
                    )
                    .with_precheck_state(state)
                })
        })
    }

    fn record_precheck_refusal(
        &self,
        class: ActivationAdmissionClass,
        state: Option<PrecheckBucketState>,
    ) {
        ClusterSandboxAdmission::record_precheck_refusal(self, cluster_class(class), state);
    }

    fn reserve_live(&self, client: ClientId, sandbox: SandboxId) -> LiveCapFuture<'_> {
        Box::pin(async move {
            self.live_cap
                .reserve(&client, sandbox)
                .await
                .map_err(live_cap_rejection)
        })
    }

    fn precheck_live(&self, client: ClientId, sandbox: SandboxId) -> ActivationAdmissionFuture<'_> {
        Box::pin(async move {
            self.live_cap
                .precheck(&client, sandbox)
                .await
                .map_err(live_cap_rejection)
        })
    }

    fn live_cap_configured(&self) -> bool {
        self.live_cap.is_configured()
    }
}

fn live_cap_rejection(refusal: LiveCapRefusal) -> ActivationAdmissionRejection {
    ActivationAdmissionRejection::new(
        refusal.message,
        Some(refusal.retry_after),
        ActivationRejectionKind::LiveCap,
    )
}

fn build_bucket(url: Option<&str>) -> Option<ActivationBucket> {
    let Some(url) = url.map(str::trim).filter(|url| !url.is_empty()) else {
        tracing::warn!(
            var = REDIS_URL_ENV,
            "cluster activation admission has no Redis URL; failing open (all activations admitted)"
        );
        return None;
    };
    match ActivationBucket::from_url(url) {
        Ok(bucket) => Some(bucket),
        Err(error) => {
            tracing::error!(
                %error,
                "failed to build Redis pool for cluster activation admission; failing open"
            );
            None
        }
    }
}

/// Runs the pre-bucket admission gates for one activation and meters them.
///
/// Returns `Ok(true)` when the caller should consume a token from the shared
/// bucket, and `Ok(false)` when the activation is admitted open without the
/// bucket (limiter disabled, or a fail-open capacity-probe error) — the
/// fail-open decision metric is already emitted here in that case. Returns
/// an `EmptyCluster` rejection only on a confident empty cluster, a
/// `NoFreeSlot` one only on a confident full one, and an
/// `UnscheduledPodBacklog` one only when unscheduled pods reach the configured
/// ceiling (or remain within the bounded stale-hold window of an active trip).
///
/// The limiter's own gates, the empty-cluster guard (which reads its refill
/// rate) and the bucket, run only while it's `enabled`. The cold-create
/// capacity checks (`slot_check_enabled` and `max_unscheduled_pods`) run on
/// their own switches, so they still apply with the limiter off or after a
/// failed node-count probe; those fail open only the limiter's gates.
async fn prepare_activation_admission(
    substrate: &dyn AdmissionSignals,
    config: &ClusterSandboxAdmissionConfig,
    enabled: bool,
    class: ClusterActivationClass,
    cold_create: bool,
) -> Result<bool, ClusterAdmissionError> {
    let fail_open = if enabled {
        limiter_gates(substrate, config, class).await?
    } else {
        Some(AdmissionRejectReason::Disabled)
    };

    if cold_create && config.slot_check_enabled {
        check_network_slot_headroom(substrate, class)?;
    }

    if cold_create {
        match config.max_unscheduled_pods {
            Some(max_unscheduled_pods) => {
                check_unscheduled_pod_backlog(
                    substrate,
                    class,
                    max_unscheduled_pods,
                    config.unscheduled_pod_max_stale,
                )?;
            }
            // Emit the queue-depth gauge whenever the reflector snapshot is
            // fresh even with the circuit breaker disabled, so operators can
            // baseline normal unscheduled-pod depth before choosing `N`.
            None => {
                if let UnscheduledPodBacklog::Fresh(count) = substrate.unscheduled_pod_backlog() {
                    pplx_space_sandbox_metrics::admission::cluster_unscheduled_pods(count);
                }
            }
        }
    }

    // Metered after the cold-create capacity checks, so a refusal there isn't
    // also counted as an admission.
    if let Some(reason) = fail_open {
        emit_decision(class, AdmissionDecision::Accepted, reason, None);
        return Ok(false);
    }
    Ok(true)
}

/// The empty-cluster guard, which only an enabled limiter runs. Returns the
/// fail-open reason when the node-count probe failed, so the caller skips the
/// bucket, and `None` when the guard passed.
async fn limiter_gates(
    substrate: &dyn AdmissionSignals,
    config: &ClusterSandboxAdmissionConfig,
    class: ClusterActivationClass,
) -> Result<Option<AdmissionRejectReason>, ClusterAdmissionError> {
    let eligible_nodes = match substrate.eligible_start_node_count().await {
        Ok(eligible_nodes) => eligible_nodes,
        Err(error) => {
            // Fail open on a capacity-probe failure: the limiter must never be a
            // single point of failure on the create path, so a transient
            // substrate/DB error skips the empty-cluster guard and the bucket
            // rather than surfacing as a hard error that rejects the create.
            // Distinct fail-open reason from `store_unavailable` (Redis) so it
            // can be alerted on separately.
            tracing::warn!(
                %error,
                operation_class = %class.metric_class(),
                "cluster activation admission capacity probe failed; admitting (fail open)"
            );
            return Ok(Some(AdmissionRejectReason::CapacityUnavailable));
        }
    };
    // Emit the outcome-independent gauges exactly once, here, so the bucket-path
    // decision emitters don't double-count them.
    if let Some(count) = eligible_nodes {
        pplx_space_sandbox_metrics::admission::cluster_eligible_nodes(count);
    }
    pplx_space_sandbox_metrics::admission::cluster_refill_rps(config.refill_rps);

    if should_reject_empty(eligible_nodes, config.refill_rps) {
        emit_decision(
            class,
            AdmissionDecision::Rejected,
            AdmissionRejectReason::EmptyCluster,
            None,
        );
        return Err(ClusterAdmissionError {
            kind: ActivationRejectionKind::EmptyCluster,
            message: "Server capacity limit: no eligible sandbox activation nodes are \
                      available. Not specific to your client — retry with backoff."
                .to_string(),
            // This guard runs before the bucket, so there is no deficit to
            // derive an earliest second from: start at the header floor and
            // jitter above it, the same window a shed rate-limit draws.
            //
            // One window for both, and *not* because the two conditions last
            // the same time — it is because neither carries a duration signal.
            // `Some(0)` does not mean one thing: the two `Substrate` impls of
            // `eligible_start_node_count` filter on different properties, so
            // what has to change for the count to become non-zero — and how
            // long that takes — differs by substrate and is not summarizable
            // here. Read the Direct and Kubernetes adapters' `lib.rs` for the actual
            // predicates. No hint can size a condition whose duration is that
            // undetermined, so de-synchronizing the callers is the whole of
            // what one can honestly buy, and that argument does not vary
            // between the two rejections.
            //
            // The cost this accepts: an empty-cluster requeue *counts* against
            // the dispatcher's attempt budget. A rate-limited one does not,
            // because `ActivationRejectionKind::controller_error` attaches
            // `ClusterActivationAdmission` to that kind and deliberately
            // omits it here — this path is a bounded retry, not indefinite
            // backpressure. The budget is a count — 16 attempts by
            // default — not a deadline, so pacing them 1–5s apart instead of 1s
            // flat multiplies the wall clock a queued create spends before
            // terminal failure by about 3x on average, 5x worst case, over the
            // 15 gaps a 16-attempt budget buys. Both figures shrink toward 1
            // once the dispatcher's tick is counted, since it is a constant
            // addend on either side. Erring long is the right direction for a
            // condition that may clear on its own, and it buys no execution
            // slot: releasing with a hint clears the claim, so the operation
            // waits unclaimed.
            retry_after: capacity_retry_after(),
        });
    }

    Ok(None)
}

/// The slot check: refuse with `NoFreeSlot` when no start-eligible node has a
/// free network slot, counting a node that advertises none as full, and admit
/// when either cache is cold. Only
/// [`ClusterSandboxAdmission::admit_cold_create`] runs it.
///
/// Runs after the empty-cluster guard, so while the limiter is on a cluster
/// with no eligible node keeps answering `empty_cluster`; with it off, no free
/// slot is found and this answers `no_free_slot`. Runs before the bucket, so a
/// refusal spends no token. An unreadable headroom only books its reason: the decision counter is
/// written once per activation, by whichever gate decides it.
fn check_network_slot_headroom(
    substrate: &dyn AdmissionSignals,
    class: ClusterActivationClass,
) -> Result<(), ClusterAdmissionError> {
    let headroom = substrate.network_slot_headroom();
    pplx_space_sandbox_metrics::admission::cluster_slot_headroom(
        class.metric_class(),
        headroom.metric(),
    );
    if !matches!(headroom, NetworkSlotHeadroom::Full { .. }) {
        return Ok(());
    }
    emit_decision(
        class,
        AdmissionDecision::Rejected,
        AdmissionRejectReason::NoFreeSlot,
        None,
    );
    Err(ClusterAdmissionError {
        kind: ActivationRejectionKind::NoFreeSlot,
        message: "Server capacity limit: no eligible sandbox node has a free sandbox \
                  slot. Not specific to your client — retry with backoff."
            .to_string(),
        // No duration signal here either: slots free as sandboxes stop, which
        // the server can't predict. Same window as the empty-cluster guard.
        retry_after: capacity_retry_after(),
    })
}

/// The unscheduled-pod backlog circuit breaker: refuse cold creates with
/// `UnscheduledPodBacklog` (`503` + `Retry-After`) once unscheduled sandbox
/// pods waiting on `kube-scheduler` reach `max_unscheduled_pods`.
///
/// Runs after the empty-cluster and slot-headroom checks and before the shared
/// token bucket, so a refusal spends no token that warm-pool claims or restores
/// could use.
///
/// Reflector staleness prices both failure modes explicitly:
///
/// * If the last complete snapshot was already at or above the ceiling and the
///   watch has been stalled for at most `max_stale`, keep rejecting
///   (`OverLimitStale`) so a transient apiserver `LIST`/`WATCH` brownout during
///   an active scheduling backlog doesn't drop the breaker and flood `POST
///   pods` back into the overloaded apiserver.
/// * If the last snapshot was healthy (`< limit`), or `stale_for` exceeds
///   `max_stale` (or `max_stale` is `None`), fail open (`PodCacheStale`) so a
///   routine watch reconnect never rejects healthy traffic and a broken watch
///   after cluster recovery can't wedge cold creates permanently.
fn check_unscheduled_pod_backlog(
    substrate: &dyn AdmissionSignals,
    class: ClusterActivationClass,
    max_unscheduled_pods: NonZeroU64,
    max_stale: Option<Duration>,
) -> Result<(), ClusterAdmissionError> {
    let backlog = substrate.unscheduled_pod_backlog();
    let limit = max_unscheduled_pods.get();
    let (metric, reject) = match backlog {
        UnscheduledPodBacklog::Fresh(count) => {
            pplx_space_sandbox_metrics::admission::cluster_unscheduled_pods(count);
            if count >= limit {
                (ClusterUnscheduledPodBacklog::OverLimit, true)
            } else {
                (ClusterUnscheduledPodBacklog::WithinLimit, false)
            }
        }
        UnscheduledPodBacklog::Stale {
            last_count,
            stale_for,
        } => {
            if last_count >= limit && max_stale.is_some_and(|window| stale_for <= window) {
                (ClusterUnscheduledPodBacklog::OverLimitStale, true)
            } else {
                (ClusterUnscheduledPodBacklog::PodCacheStale, false)
            }
        }
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::Unsupported) => {
            (ClusterUnscheduledPodBacklog::Unsupported, false)
        }
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::PodCacheCold) => {
            (ClusterUnscheduledPodBacklog::PodCacheCold, false)
        }
    };
    pplx_space_sandbox_metrics::admission::cluster_unscheduled_pod_backlog(
        class.metric_class(),
        metric,
    );
    if !reject {
        return Ok(());
    }
    emit_decision(
        class,
        AdmissionDecision::Rejected,
        AdmissionRejectReason::UnscheduledPodBacklog,
        None,
    );
    Err(ClusterAdmissionError {
        kind: ActivationRejectionKind::UnscheduledPodBacklog,
        message: "Server capacity limit: too many sandbox pods are waiting to be \
                  scheduled. Not specific to your client — retry with backoff."
            .to_string(),
        retry_after: capacity_retry_after(),
    })
}

/// The `Retry-After` hint for a bucket rejection, paced by the configured refill
/// rate and then jittered above it.
///
/// One function rather than two composed at the call site, so the floor cannot
/// be dropped by changing an argument: `remaining` sizes only *how long until
/// the missing token exists*, and it cannot size the wait itself — on a
/// rejection it is always in `[0, 1)` however many callers are queued behind it.
/// Everything above the floor is therefore policy, and the policy is to spread
/// the shed population rather than pick one number for all of it.
fn rate_limited_retry_after(remaining: f64, refill_rps: f64) -> Duration {
    // Every activation requests exactly one token, so the deficit is whatever
    // fraction of that token the bucket is short.
    jittered_retry_after(earliest_refill(1.0 - remaining, refill_rps))
}

/// The earliest whole second in which `deficit` tokens can have accumulated at
/// `refill_rps`, floored at [`RETRY_AFTER_FLOOR`].
///
/// This is the floor under any rate-limit hint the cap does not bind (see
/// [`RETRY_AFTER_CAP`], which outranks it above an hour): a hint falling due
/// before the token does guarantees a futile retry, the same defect as one that
/// is too short, just caused by arithmetic rather than by policy.
///
/// The reason it usually disappears: the Lua bucket rejects only when
/// `tokens < requested` and every activation requests `1.0`, so `deficit` is
/// always in `(0, 1]`. At any `refill_rps >= 1` that puts the answer at or under
/// one second, at or below what the header can carry, so the floor is the whole
/// of what the caller sees — at 6/s and at 60/s alike. The arithmetic only becomes
/// visible below one token per second, and there it is real: 0.1/s against an
/// empty bucket is a genuine 10s wait. [`sanitize_config`] accepts any positive
/// rate and `scripts/tests/smoke-kind-rate-limiters.sh` runs at 0.1, so that
/// regime is exercised rather than hypothetical.
///
/// [`RETRY_AFTER_CAP`]: pplx_space_substrate::retry_after::RETRY_AFTER_CAP
fn earliest_refill(deficit: f64, refill_rps: f64) -> Duration {
    let ratio = deficit / refill_rps;
    // A non-positive ratio from a non-positive *deficit* means there is nothing
    // to wait for — the token is already there. Split out rather than folded
    // into the error arm below, because `try_from_secs_f64` rejects a negative
    // the same way it rejects an unrepresentable one, and the two want
    // *opposite* fallbacks. Not reachable today: `remaining` is confined to
    // `[0, 1)` so `deficit` is in `(0, 1]`, and a non-positive `refill_rps` —
    // which would make the ratio non-positive for the opposite reason, the
    // token never arriving — cannot get here either, because `sanitize_config`
    // replaces it and `should_reject_empty` rejects on it first. A second
    // caller or a per-class `requested` would reach the deficit case, and the
    // wrong branch would pace an already-satisfiable activation by an hour.
    //
    // NaN fails this comparison and falls through to the saturating arm, which
    // is intended. No claim is made here about how a NaN or an infinity could
    // arrive: the bucket's own `math.min(burst, …)` clamps some of them away
    // before they are ever returned, and which ones is Lua-semantics detail
    // that has been got wrong twice. The guard is unconditional instead, and
    // every non-finite input lands on the cap rather than the floor.
    if ratio <= 0.0 {
        return RETRY_AFTER_FLOOR;
    }
    let seconds = Duration::try_from_secs_f64(ratio)
        // Round a partial second up — the direction the header renderer rounds —
        // so the hint does not fall due before the token exists.
        .map(|refill| {
            refill
                .as_secs()
                .saturating_add(u64::from(refill.subsec_nanos() > 0))
        })
        // NaN, or a wait too large for a `Duration`. Both mean a configured rate
        // small enough that no expressible hint is honest, so saturate and let
        // `retry_after_with_jitter`'s clamp resolve it to `RETRY_AFTER_CAP`.
        // Erring long here merely delays a caller; erring short would be the
        // futile-retry loop this function exists to prevent. This is also what
        // keeps the create path panic-free: `refill_rps = 1e-320` passes
        // `valid_positive_f64`, and `1.0 / 1e-320` is infinity, which
        // `Duration::from_secs_f64` panics on.
        .unwrap_or(u64::MAX)
        .max(RETRY_AFTER_FLOOR.as_secs());
    Duration::from_secs(seconds)
}

/// Emit one admission decision. `tokens` is the bucket remainder when the
/// decision came from a bucket consume, `None` on the fail-open paths where the
/// count is unknown. The refill-rate and eligible-node gauges are emitted once
/// upstream in [`prepare_activation_admission`], not here.
fn emit_decision(
    class: ClusterActivationClass,
    decision: AdmissionDecision,
    reason: AdmissionRejectReason,
    tokens: Option<f64>,
) {
    pplx_space_sandbox_metrics::admission::cluster_decision(class.metric_class(), decision, reason);
    if let Some(tokens) = tokens {
        pplx_space_sandbox_metrics::admission::cluster_tokens(tokens);
    }
}

/// Whether admission should reject with `empty_cluster` before touching the
/// bucket. Only a *confident* zero rejects: `None` (capacity unknown, e.g. a
/// cold Kubernetes node cache) fails open. A non-positive refill rate can never
/// accumulate a token, so it also rejects rather than wedging silently.
fn should_reject_empty(eligible_nodes: Option<u64>, refill_rps: f64) -> bool {
    eligible_nodes == Some(0) || refill_rps <= 0.0
}

fn sanitize_config(config: ClusterSandboxAdmissionConfig) -> ClusterSandboxAdmissionConfig {
    let defaults = ClusterSandboxAdmissionConfig::default();
    ClusterSandboxAdmissionConfig {
        enabled: config.enabled,
        refill_rps: valid_positive_f64(config.refill_rps).unwrap_or(defaults.refill_rps),
        // A burst below one token can never satisfy the one-token consume every
        // activation requests, permanently rate-limiting the cluster; clamp up.
        burst: valid_positive_f64(config.burst)
            .map(|burst| burst.max(1.0))
            .unwrap_or(defaults.burst),
        redis_url: config.redis_url,
        slot_check_enabled: config.slot_check_enabled,
        max_unscheduled_pods: config.max_unscheduled_pods,
        unscheduled_pod_max_stale: config
            .unscheduled_pod_max_stale
            .filter(|duration| !duration.is_zero()),
    }
}
