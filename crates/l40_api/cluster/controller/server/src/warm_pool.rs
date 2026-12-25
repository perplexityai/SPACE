mod node_health;
mod pass;
mod probe;
mod slot_lifecycle;
mod sweeps;
mod telemetry;
mod template_annotations;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{
    FutureExt,
    stream::{self, StreamExt},
};
use k8s_openapi::api::core::v1::Node;
#[cfg(test)]
use k8s_openapi::api::core::v1::Pod;
#[cfg(test)]
use kube::Api;
use kube::{Client, Error as KubeError, runtime::reflector::Store};
use pplx_space_cluster_pool::{
    PoolConfig, PoolConfigRead, PoolSlot, PoolSlotCounts, PoolSlotState, WarmPoolStore,
};
use pplx_space_control_plane::controllers::substrate::environment_placement::pool_pod_environment;
use pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView;
use pplx_space_control_plane::controllers::substrate::{ReflectorReady, Substrate};
use pplx_space_control_plane::node_group_placement::{
    NodeGroupPlacementResolveError, NodeGroupPlacementResolver, PlacementSubject,
    ResolvePath as NodeGroupResolvePath, ResolvedPlacement,
};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_pod::{DEFAULT_SANDBOX_PROXY_PORT, PodEnvironment, SandboxPodConfigValues};
use time::{Duration as TimeDuration, OffsetDateTime};
use tokio::{
    sync::Semaphore,
    time::{MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use uuid::Uuid;

use crate::env_config::EnvConfig;

use self::node_health::{
    ForwardRulesLabelAbsence, MAX_UNLABELED_RETIREMENTS_PER_CONFIG, NodeEvictionScope,
    NodeHealthSnapshot,
};
use self::pass::{AutoscaleOutcome, ConfigStage, PassReport};
use self::probe::SbxManagerWarmSlotReadyProbe;
use self::slot_lifecycle::{
    DeferredConfigRefill, ObserveWarmingOutcome, UnscheduledReapBackoffState,
    cached_warm_pods_by_name, unscheduled_warming_slot_timeout_from,
};
#[cfg(test)]
use self::slot_lifecycle::{
    UNSCHEDULED_WARMING_TIMEOUT_ENV, create_warming_slots, effective_warming_slot_timeout,
    pod_is_scheduler_unschedulable, should_cleanup_warming_slot_after_create_error,
};
use self::sweeps::ReceiptBackstopState;
use self::telemetry::{
    ConfigInventoryPublication, ConfigInventoryState, ConfigReconcileResult, emit_config_inventory,
    emit_reconcile_config_states, emit_slot_gauges, panic_payload_message, report_autoscale_run,
    report_invalid_config_rows, retired_configs_to_emit,
};
use self::template_annotations::{required_pool_environment, template_write_annotation_result};

/// Why a warm-pool tick, stage, or startup read failed. `Io` is every
/// Postgres, Kubernetes, and substrate failure with its type erased: the tick
/// loop only logs and counts them, and a per-source variant for each of the
/// dozen sources would be an enum nobody matches on. `Shutdown` signals clean
/// cancellation via `shutdown_token` so in-flight passes stop promptly on
/// `SIGTERM` without recording synthetic failure metrics.
#[derive(Debug, thiserror::Error)]
pub enum WarmPoolError {
    #[error(transparent)]
    PodConfig(#[from] pplx_space_sandbox_pod::NodeSelectorLabelsParseError),
    #[error("warm slot create semaphore closed")]
    CreatePermitsClosed(#[source] tokio::sync::AcquireError),
    #[error("warm slot observe semaphore closed")]
    ObservePermitsClosed(#[source] tokio::sync::AcquireError),
    #[error("warm pool config reconcile worker panicked: {0}")]
    WorkerPanicked(String),
    #[error("warm pool reconcile cancelled by shutdown")]
    Shutdown,
    #[error(transparent)]
    Io(Box<dyn std::error::Error + Send + Sync + 'static>),
}

impl WarmPoolError {
    fn io(source: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Io(Box::new(source))
    }

    fn is_shutdown(&self) -> bool {
        matches!(self, Self::Shutdown)
    }
}

impl<E> From<TimedIoError<E>> for WarmPoolError
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn from(source: TimedIoError<E>) -> Self {
        match source {
            TimedIoError::Shutdown => Self::Shutdown,
            other => Self::io(other),
        }
    }
}

pub const DEFAULT_RECONCILE_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_WARMING_SLOT_TIMEOUT: Duration = Duration::from_secs(10 * 60);
pub const DEFAULT_CLAIMED_SLOT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_RECONCILE_K8S_IO_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT: Duration = Duration::from_secs(120);
pub const DEFAULT_MAX_CONCURRENT_CONFIGS: usize = 8;
pub const MAX_RECONCILE_CONFIG_CONCURRENCY: usize = 16;
const RECONCILE_CONFIG_RETIREMENT_GRACE: Duration = Duration::from_secs(10 * 60);
const CONFIG_INVENTORY_HEARTBEAT: Duration = Duration::from_secs(5 * 60);
/// Short uncancelled budget bounding post-`SIGTERM` Kubernetes pod cleanup and
/// DB row finalization after an in-flight pod mutation, preventing leaked rows
/// while staying well within the controller's 10s lease-drain window.
const FINALIZE_AFTER_K8S_MUTATION_TIMEOUT: Duration = Duration::from_secs(2);

/// Hard ceiling on warm-slot creations kept in flight across all concurrently
/// reconciled pool configs.
///
/// Each create is a DB insert plus a Kubernetes pod create (hundreds of ms
/// of awaited work), so the previous sequential loop realized only ~2
/// creates/s regardless of `refill_per_tick`. The shared semaphore in
/// `Reconciler` lifts the realized rate while preventing parallel pool-config
/// workers from multiplying Kubernetes and node-manager pressure.
pub const MAX_WARM_SLOT_CREATE_CONCURRENCY: usize = 16;

/// Hard ceiling on warming-slot readiness observations kept in flight across
/// all concurrently reconciled pool configs.
///
/// Each observation probes the warming pod's guest runtime and may update
/// Postgres on promotion or delete a timed-out pod. Bounding concurrency with a
/// shared semaphore prevents slow or unready pods from stalling the reconcile
/// tick while capping concurrent worker probes and database writes.
pub const MAX_WARM_SLOT_OBSERVE_CONCURRENCY: usize = 32;

const SANDBOX_NAMESPACE_ENV: &str = "SPACE_SANDBOX_NAMESPACE";
const POD_NAMESPACE_ENV: &str = "POD_NAMESPACE";

#[derive(Debug, Clone)]
pub struct Config {
    pub namespace: String,
    pub reconcile_interval: Duration,
    pub warming_slot_timeout: Duration,
    pub unscheduled_warming_slot_timeout: Option<Duration>,
    pub max_concurrent_configs: usize,
    io_timeouts: ReconcileIoTimeouts,
    pub pod: SandboxPodConfigValues,
    /// Orphan-pod sweep stage knobs (default-off, dry-run-first).
    orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig,
}

impl Config {
    pub fn from_env() -> Result<Self, WarmPoolError> {
        let env = EnvConfig(&pplx_space_env_vars::ProcessEnvironment);
        Ok(Self {
            namespace: sandbox_namespace_from_env(),
            reconcile_interval: DEFAULT_RECONCILE_INTERVAL,
            warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
            unscheduled_warming_slot_timeout: unscheduled_warming_slot_timeout_from(&env),
            max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
            io_timeouts: ReconcileIoTimeouts {
                postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
                k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
                grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
            },
            pod: pool_pod_config_from_env()?,
            orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::from_env(),
        })
    }
}

pub(crate) async fn run(
    kube: Client,
    cache: WarmPoolKubeCache,
    pool: impl Into<Db>,
    substrate: Arc<Substrate>,
    shutdown_token: CancellationToken,
) -> Result<(), WarmPoolError> {
    let config = Config::from_env()?;
    let reconciler = Reconciler::new(
        kube,
        cache,
        pool,
        substrate,
        config.namespace,
        config.pod,
        ReconcilerTuning {
            warming_slot_timeout: config.warming_slot_timeout,
            unscheduled_warming_slot_timeout: config.unscheduled_warming_slot_timeout,
            claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
            max_concurrent_configs: config.max_concurrent_configs,
            io_timeouts: config.io_timeouts,
            orphan_sweep: config.orphan_sweep,
            shutdown_token: shutdown_token.clone(),
        },
    );
    let mut reconcile_tick = interval(config.reconcile_interval);
    reconcile_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    tracing::info!(
        reconcile_interval_ms = config.reconcile_interval.as_millis(),
        warming_slot_timeout_ms = config.warming_slot_timeout.as_millis(),
        unscheduled_warming_slot_timeout_ms = config
            .unscheduled_warming_slot_timeout
            .map(|d| d.as_millis()),
        max_concurrent_configs = config.max_concurrent_configs,
        "warm pool reconciler starting"
    );

    loop {
        tokio::select! {
            biased;
            () = shutdown_token.cancelled() => {
                tracing::info!("warm pool reconciler shutting down");
                return Ok(());
            }
            _ = reconcile_tick.tick() => {
                run_pass(&reconciler).instrument(pass::span()).await;
                if shutdown_token.is_cancelled() {
                    tracing::info!("warm pool reconciler shutting down");
                    return Ok(());
                }
            }
        }
    }
}

/// One reconcile pass, run under its [`pass::span`] root: every line it logs
/// and every span it opens belongs to that pass's trace.
async fn run_pass(reconciler: &Reconciler) {
    let started_at = Instant::now();
    let result = reconciler.reconcile_once().await;
    let report = reconciler.take_pass_report();
    let total_duration_ms = started_at.elapsed().as_millis();

    if matches!(&result, Err(err) if err.is_shutdown()) {
        tracing::info!(
            total_duration_ms,
            "warm pool reconcile pass interrupted by shutdown"
        );
        return;
    }

    let result_ok = result.is_ok();
    crate::metrics::warm_pool::reconcile_tick_duration(started_at);
    crate::metrics::warm_pool::reconcile_tick(result_ok);
    pass::record_outcome(&tracing::Span::current(), &report, result_ok);

    match result {
        Ok(summary) => {
            summary.emit_metrics();
            pass::pass_summary!(
                tracing::Level::INFO,
                &report,
                total_duration_ms,
                enabled_pool_configs = summary.enabled_pool_configs,
                template_write_annotations = summary.template_write_annotations,
                created_slots = summary.created_slots,
                marked_ready_slots = summary.marked_ready_slots,
                deleted_slots = summary.deleted_slots(),
                deleted_missing_pods = summary.deleted_missing_pods,
                deleted_unready_pods = summary.deleted_unready_pods,
                deleted_excess_slots = summary.deleted_excess_slots,
                deleted_mismatched_slots = summary.deleted_mismatched_slots,
                deleted_stale_claimed_slots = summary.deleted_stale_claimed_slots,
                deleted_dead_claimed_slots = summary.deleted_dead_claimed_slots,
                deleted_orphaned_receipts = summary.deleted_orphaned_receipts,
                deleted_cleanup_pending_slots = summary.deleted_cleanup_pending_slots,
                deleted_cordoned_slots = summary.deleted_cordoned_slots,
                deleted_unhealthy_node_slots = summary.deleted_unhealthy_node_slots,
                deleted_unlabeled_node_slots = summary.deleted_unlabeled_node_slots,
                deferred_refill_configs = summary.deferred_refill_configs,
                "warm pool reconcile completed"
            );
        }
        Err(err) => {
            pass::pass_summary!(
                tracing::Level::WARN,
                &report,
                total_duration_ms,
                error = %err,
                "warm pool reconcile failed"
            );
        }
    }
}

pub(super) fn reconcile_config_concurrency(value: usize) -> usize {
    value.clamp(1, MAX_RECONCILE_CONFIG_CONCURRENCY)
}

#[derive(Debug, Clone, Copy)]
struct ReconcileIoTimeouts {
    postgres: Duration,
    k8s: Duration,
    grpc_substrate: Duration,
}

impl ReconcileIoTimeouts {
    fn postgres(self) -> Duration {
        self.postgres
    }

    fn k8s(self) -> Duration {
        self.k8s
    }

    fn grpc_substrate(self) -> Duration {
        self.grpc_substrate
    }
}

#[derive(Debug, thiserror::Error)]
#[error("warm pool reconcile I/O timed out after {timeout_ms}ms: operation={operation}")]
struct ReconcileIoTimeout {
    operation: &'static str,
    timeout_ms: u128,
}

#[derive(Debug, thiserror::Error)]
enum TimedIoError<E> {
    #[error(transparent)]
    Operation(#[from] E),
    #[error(transparent)]
    Timeout(ReconcileIoTimeout),
    #[error("warm pool reconcile I/O cancelled by shutdown")]
    Shutdown,
}

/// A read of the environment a pool config's pods run under, bounded by the
/// Postgres I/O timeout.
type PoolEnvironmentRead = Result<
    Option<PodEnvironment>,
    TimedIoError<
        pplx_space_control_plane::controllers::substrate::environment_placement::BoundEnvironmentError,
    >,
>;

#[cfg(test)]
async fn timed_io<T, E, F>(
    operation: &'static str,
    timeout_duration: Duration,
    future: F,
) -> Result<T, TimedIoError<E>>
where
    E: std::error::Error + 'static,
    F: Future<Output = Result<T, E>>,
{
    timed_io_uncancelled(operation, timeout_duration, future).await
}

async fn timed_io_uncancelled<T, E, F>(
    operation: &'static str,
    timeout_duration: Duration,
    future: F,
) -> Result<T, TimedIoError<E>>
where
    E: std::error::Error + 'static,
    F: Future<Output = Result<T, E>>,
{
    let result = tokio::time::timeout(timeout_duration, future).await;
    match result {
        Ok(result) => result.map_err(TimedIoError::Operation),
        Err(_) => Err(TimedIoError::Timeout(ReconcileIoTimeout {
            operation,
            timeout_ms: timeout_duration.as_millis(),
        })),
    }
}

async fn timed_io_cancellable<T, E, F>(
    operation: &'static str,
    timeout_duration: Duration,
    shutdown_token: &CancellationToken,
    future: F,
) -> Result<T, TimedIoError<E>>
where
    E: std::error::Error + 'static,
    F: Future<Output = Result<T, E>>,
{
    tokio::select! {
        biased;
        () = shutdown_token.cancelled() => Err(TimedIoError::Shutdown),
        result = timed_io_uncancelled(operation, timeout_duration, future) => result,
    }
}

#[cfg(test)]
async fn with_create_permit<T, F>(create_permits: &Semaphore, future: F) -> Result<T, WarmPoolError>
where
    F: Future<Output = Result<T, WarmPoolError>>,
{
    with_create_permit_cancellable(create_permits, &CancellationToken::new(), future).await
}

async fn with_create_permit_cancellable<T, F>(
    create_permits: &Semaphore,
    shutdown_token: &CancellationToken,
    future: F,
) -> Result<T, WarmPoolError>
where
    F: Future<Output = Result<T, WarmPoolError>>,
{
    let _permit = tokio::select! {
        biased;
        () = shutdown_token.cancelled() => return Err(WarmPoolError::Shutdown),
        permit = create_permits.acquire() => permit.map_err(WarmPoolError::CreatePermitsClosed)?,
    };
    future.await
}

async fn with_observe_permit_cancellable<T, F>(
    observe_permits: &Semaphore,
    shutdown_token: &CancellationToken,
    future: F,
) -> Result<T, WarmPoolError>
where
    F: Future<Output = Result<T, WarmPoolError>>,
{
    let _permit = tokio::select! {
        biased;
        () = shutdown_token.cancelled() => return Err(WarmPoolError::Shutdown),
        permit = observe_permits.acquire() => permit.map_err(WarmPoolError::ObservePermitsClosed)?,
    };
    future.await
}

/// Per-config refill fan-out derived from that config's `refill_per_tick`
/// budget. `Reconciler::create_permits` enforces the aggregate cap across
/// concurrently reconciled configs.
fn warm_slot_create_concurrency(config: &PoolConfig) -> usize {
    usize::try_from(config.refill_per_tick)
        .unwrap_or(0)
        .clamp(1, MAX_WARM_SLOT_CREATE_CONCURRENCY)
}

fn pool_pod_config_from_env() -> Result<SandboxPodConfigValues, WarmPoolError> {
    Ok(SandboxPodConfigValues::from_env()?)
}

fn sandbox_namespace_from_env() -> String {
    sandbox_namespace_from_environment(&pplx_space_env_vars::ProcessEnvironment)
}

pub(crate) fn sandbox_namespace_from_environment(
    env: &dyn pplx_space_env_vars::Environment,
) -> String {
    env.var(SANDBOX_NAMESPACE_ENV)
        .or_else(|_| env.var(POD_NAMESPACE_ENV))
        .unwrap_or_else(|_| "default".to_string())
}

struct Reconciler {
    kube: Client,
    pod_cache: PodCache,
    node_store: Store<Node>,
    store: WarmPoolStore,
    /// The pool `store` wraps, for the reads and transactions outside it.
    pool: Db,
    substrate: Arc<Substrate>,
    namespace: String,
    pod_config: SandboxPodConfigValues,
    warming_slot_timeout: Duration,
    unscheduled_warming_slot_timeout: Option<Duration>,
    claimed_slot_timeout: Duration,
    max_concurrent_configs: usize,
    create_permits: Arc<Semaphore>,
    observe_permits: Arc<Semaphore>,
    io_timeouts: ReconcileIoTimeouts,
    ready_probe: SbxManagerWarmSlotReadyProbe,
    inventory_publications: Mutex<HashMap<Uuid, ConfigInventoryPublication>>,
    orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig,
    /// Persisted fairness cursor for the orphan sweep, so successive ticks
    /// rotate across the whole backlog instead of re-processing the same prefix.
    orphan_sweep_cursor: AtomicUsize,
    /// Round-robin cursor rotating `configs` across ticks for `network-slots` fairness.
    config_reconcile_cursor: AtomicUsize,
    /// Per-config exponential cooldown across consecutive unscheduled warming reaps.
    unscheduled_reap_backoff: Mutex<UnscheduledReapBackoffState>,
    /// Cross-tick keyset cursors and cadence gate for the two receipt
    /// backstops; see [`sweeps::RECEIPT_BACKSTOP_INTERVAL`]. Reset to the table
    /// start on process restart, which only shortens the current lap.
    receipt_backstops: Mutex<ReceiptBackstopState>,
    /// When each worker was first seen without the egress forward-rules
    /// label. In memory only, so a restarted controller waits the full
    /// period again before evicting slots for a missing label.
    forward_rules_label_absence: Mutex<ForwardRulesLabelAbsence>,
    /// Resolves each config's node-group candidate set, once per config per
    /// tick. Gated by `pod_config.node_group_placement` — the same
    /// `SPACE_SANDBOX_NODE_GROUP_PLACEMENT` the API reads, from the same chart
    /// key — in which case a warm pod renders no node-group constraints and no
    /// query is issued.
    node_group_placement: NodeGroupPlacementResolver,
    /// The running pass's stage results, which its summary line reports.
    pass_report: Mutex<PassReport>,
    /// Whether slot Pods carry the reference of a template policy without
    /// forward rules (`SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES`); a policy
    /// with forward rules carries one either way.
    guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites,
    /// Optional upper bound overriding post-`SIGTERM` grace budgets in tests.
    shutdown_grace: Option<Duration>,
    /// Cancelled when the controller loses leadership or receives `SIGTERM`.
    shutdown_token: CancellationToken,
}

/// Slot-lifecycle tuning knobs for the reconciler. Grouped so
/// `Reconciler::new` stays under clippy's `too_many_arguments` ceiling as
/// knobs are added.
struct ReconcilerTuning {
    warming_slot_timeout: Duration,
    unscheduled_warming_slot_timeout: Option<Duration>,
    claimed_slot_timeout: Duration,
    max_concurrent_configs: usize,
    io_timeouts: ReconcileIoTimeouts,
    orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig,
    shutdown_token: CancellationToken,
}

pub(crate) struct PodCache {
    pub(crate) store: Store<SandboxPodView>,
    pub(crate) ready: ReflectorReady,
}

pub(crate) struct WarmPoolKubeCache {
    pub(crate) pods: PodCache,
    pub(crate) nodes: Store<Node>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileSummary {
    pub enabled_pool_configs: usize,
    pub template_write_annotations: usize,
    pub created_slots: usize,
    pub marked_ready_slots: usize,
    pub deleted_missing_pods: usize,
    pub deleted_unready_pods: usize,
    pub deleted_excess_slots: usize,
    pub deleted_mismatched_slots: usize,
    pub deleted_stale_claimed_slots: usize,
    pub deleted_dead_claimed_slots: usize,
    pub deleted_orphaned_receipts: usize,
    pub deleted_cleanup_pending_slots: usize,
    pub deleted_cordoned_slots: usize,
    pub deleted_unhealthy_node_slots: usize,
    pub deleted_unlabeled_node_slots: usize,
    pub deferred_refill_configs: usize,
    reconciled_slot_counts: Option<PoolSlotCounts>,
    failed_required_operations: usize,
}

impl Reconciler {
    fn new(
        kube: Client,
        cache: WarmPoolKubeCache,
        pool: impl Into<Db>,
        substrate: Arc<Substrate>,
        namespace: String,
        pod_config: SandboxPodConfigValues,
        tuning: ReconcilerTuning,
    ) -> Self {
        let pool = pool.into();
        let node_group_placement =
            NodeGroupPlacementResolver::new(pool.clone(), pod_config.node_group_placement);
        Self {
            kube,
            pod_cache: cache.pods,
            node_store: cache.nodes,
            store: WarmPoolStore::new(pool.clone()),
            pool,
            substrate,
            namespace,
            pod_config,
            warming_slot_timeout: tuning.warming_slot_timeout,
            unscheduled_warming_slot_timeout: tuning.unscheduled_warming_slot_timeout,
            claimed_slot_timeout: tuning.claimed_slot_timeout,
            max_concurrent_configs: tuning.max_concurrent_configs,
            create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
            observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
            io_timeouts: tuning.io_timeouts,
            ready_probe: SbxManagerWarmSlotReadyProbe::new(DEFAULT_SANDBOX_PROXY_PORT),
            inventory_publications: Mutex::new(HashMap::new()),
            orphan_sweep: tuning.orphan_sweep,
            orphan_sweep_cursor: AtomicUsize::new(0),
            config_reconcile_cursor: AtomicUsize::new(0),
            unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
            receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
            forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
            node_group_placement,
            pass_report: Mutex::new(PassReport::default()),
            guarded_cluster_policy_writes:
                pplx_space_policy_authority::GuardedClusterPolicyWrites::from_env(),
            shutdown_grace: None,
            shutdown_token: tuning.shutdown_token,
        }
    }

    pub(super) fn post_sigterm_grace(&self, default: Duration) -> Duration {
        self.shutdown_grace.map_or(default, |cap| default.min(cap))
    }

    /// The finished pass's report, leaving an empty one for the next pass.
    fn take_pass_report(&self) -> PassReport {
        std::mem::take(&mut *self.pass_report.lock().expect("pass report mutex poisoned"))
    }

    fn pass_report(&self) -> std::sync::MutexGuard<'_, PassReport> {
        self.pass_report.lock().expect("pass report mutex poisoned")
    }

    async fn timed_postgres<T, E, F>(
        &self,
        operation: &'static str,
        future: F,
    ) -> Result<T, WarmPoolError>
    where
        E: std::error::Error + Send + Sync + 'static,
        F: Future<Output = Result<T, E>>,
    {
        Ok(timed_io_cancellable(
            operation,
            self.io_timeouts.postgres(),
            &self.shutdown_token,
            future,
        )
        .await?)
    }

    /// Postgres operation keeping `io_timeouts.postgres()` in steady state and
    /// bounding post-`SIGTERM` drain to `FINALIZE_AFTER_K8S_MUTATION_TIMEOUT`.
    pub(super) async fn timed_postgres_finalize<T, E, F>(
        &self,
        operation: &'static str,
        future: F,
    ) -> Result<T, WarmPoolError>
    where
        E: std::error::Error + Send + Sync + 'static,
        F: Future<Output = Result<T, E>>,
    {
        self.timed_finalize_block(operation, 1, async {
            future.await.map_err(WarmPoolError::io)
        })
        .await
    }

    /// Multi-statement DB finalize block (`steps * io_timeouts.postgres()` in
    /// steady state; `FINALIZE_AFTER_K8S_MUTATION_TIMEOUT` post-`SIGTERM`).
    pub(super) async fn timed_finalize_block<T, F>(
        &self,
        operation: &'static str,
        steps: u32,
        future: F,
    ) -> Result<T, WarmPoolError>
    where
        F: Future<Output = Result<T, WarmPoolError>>,
    {
        let steady = self.io_timeouts.postgres().saturating_mul(steps.max(1));
        let grace = self
            .io_timeouts
            .postgres()
            .min(self.post_sigterm_grace(FINALIZE_AFTER_K8S_MUTATION_TIMEOUT));
        let fut = tokio::time::timeout(steady, future);
        tokio::pin!(fut);
        let to_err = |d: std::time::Duration| {
            WarmPoolError::io(ReconcileIoTimeout {
                operation,
                timeout_ms: d.as_millis(),
            })
        };
        tokio::select! {
            biased;
            () = self.shutdown_token.cancelled() => {
                tokio::time::timeout(grace, &mut fut)
                    .await
                    .map_err(|_| to_err(grace))?
                    .map_err(|_| to_err(steady))?
            }
            inner = &mut fut => inner.map_err(|_| to_err(steady))?,
        }
    }

    async fn timed_k8s<T, F>(
        &self,
        operation: &'static str,
        future: F,
    ) -> Result<T, TimedIoError<KubeError>>
    where
        F: Future<Output = Result<T, KubeError>>,
    {
        timed_io_cancellable(
            operation,
            self.io_timeouts.k8s(),
            &self.shutdown_token,
            future,
        )
        .await
    }

    async fn timed_grpc_substrate<T, E, F>(
        &self,
        operation: &'static str,
        future: F,
    ) -> Result<T, WarmPoolError>
    where
        E: std::error::Error + Send + Sync + 'static,
        F: Future<Output = Result<T, E>>,
    {
        Ok(timed_io_cancellable(
            operation,
            self.io_timeouts.grpc_substrate(),
            &self.shutdown_token,
            future,
        )
        .await?)
    }

    /// Runs the autoscale step and reports what it skipped. Autoscaling adds,
    /// resizes and retires policy-owned configs; the configs already stored
    /// still need their slots reconciled, so a failed step does not end the
    /// pass unless the reconciler is shutting down. Returns the configs it retired.
    async fn autoscale(&self) -> Result<PoolConfigRead, WarmPoolError> {
        // Pools follow the release creates of each build resolve to, which
        // may be a twin, where creates boot the twin they resolve to;
        // unbound releases count as the initial environment's. Anywhere else
        // creates run the named release, and its pools stay.
        let initial_environment =
            pplx_space_execution_catalog::catalog::initial_environment_reference().to_string();
        let resolving = self
            .substrate
            .boots_template_twins()
            .then_some(initial_environment.as_str());
        let (outcome, retired) = match self
            .timed_postgres(
                "autoscale-configs",
                self.store.autoscale_configs(&self.namespace, resolving),
            )
            .await
        {
            Ok(run) => (report_autoscale_run(&run), run.retired),
            Err(err) if err.is_shutdown() => return Err(WarmPoolError::Shutdown),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "warm pool: autoscaling failed; reconciling the stored pool configs without it"
                );
                (AutoscaleOutcome::Failed, PoolConfigRead::default())
            }
        };
        self.pass_report().autoscale = outcome;
        crate::metrics::warm_pool::autoscale(outcome.as_str());
        Ok(retired)
    }

    async fn reconcile_once(&self) -> Result<ReconcileSummary, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        let deleted_configs = self.autoscale().await?;
        let reconcilable = self
            .timed_postgres("reconcilable-configs", self.store.reconcilable_configs())
            .await?;
        let recently_disabled = self
            .timed_postgres(
                "recently-disabled-configs",
                self.store
                    .recently_disabled_configs(RECONCILE_CONFIG_RETIREMENT_GRACE),
            )
            .await?;
        // Do not stop the pass for an invalid config row. Report the row and
        // reconcile the other configs.
        report_invalid_config_rows("autoscale-configs", &deleted_configs.invalid_rows);
        report_invalid_config_rows("reconcilable-configs", &reconcilable.invalid_rows);
        report_invalid_config_rows("recently-disabled-configs", &recently_disabled.invalid_rows);
        let invalid_config_ids: Vec<Uuid> =
            reconcilable.invalid_rows.iter().map(|row| row.id).collect();
        let invalid_reconcilable_rows = invalid_config_ids.len();
        let deleted_configs = deleted_configs.configs;
        let mut configs = reconcilable.configs;
        let recently_disabled_configs = recently_disabled.configs;
        let inventory_config_ids = configs
            .iter()
            .chain(&recently_disabled_configs)
            .map(|config| config.id)
            .collect::<HashSet<_>>();
        let reconcilable_config_ids = configs
            .iter()
            .map(|config| config.id)
            .collect::<HashSet<_>>();
        self.emit_retired_config_states(retired_configs_to_emit(
            deleted_configs,
            recently_disabled_configs,
            &reconcilable_config_ids,
        ));
        self.inventory_publications
            .lock()
            .expect("config inventory publication mutex poisoned")
            .retain(|config_id, _| inventory_config_ids.contains(config_id));
        self.prune_unscheduled_reap_backoff(&reconcilable_config_ids);
        configs.sort_by(|left, right| {
            left.template_name
                .as_str()
                .cmp(right.template_name.as_str())
                .then_with(|| right.created_at.cmp(&left.created_at))
                .then_with(|| right.id.cmp(&left.id))
        });
        if !configs.is_empty() {
            let off = self.config_reconcile_cursor.fetch_add(1, Ordering::Relaxed) % configs.len();
            configs.rotate_left(off);
        }
        let mut summary = ReconcileSummary {
            enabled_pool_configs: configs.iter().filter(|config| config.enabled).count(),
            ..Default::default()
        };
        summary += self.delete_cleanup_pending_slots().await?;
        summary += self.delete_stale_claimed_slots().await?;
        summary += self.sweep_receipt_backstops().await?;

        let mut nh =
            NodeHealthSnapshot::capture(&self.node_store, &self.pod_cache.store, &self.pod_config);
        nh.record_forward_rules_label_absence(
            &mut self
                .forward_rules_label_absence
                .lock()
                .expect("forward-rules label absence mutex poisoned"),
            &self.pod_config,
            Instant::now(),
        );
        self.record_invalid_configs_unbound_warming_slots(&invalid_config_ids, &nh)
            .await?;
        let mut config_results = reconcile_configs(configs, self.max_concurrent_configs, |c| {
            let nh = &nh;
            async move { self.reconcile_config_deferred(&c, nh, None).await }
        })
        .await;
        if self.shutdown_token.is_cancelled()
            || config_results
                .iter()
                .any(ConfigReconcileResult::is_shutdown)
        {
            return Err(WarmPoolError::Shutdown);
        }
        config_results.sort_by_key(|entry| entry.rotated_order);
        summary.deferred_refill_configs +=
            self.finalize_pass_creates(&mut config_results, &nh).await?;
        {
            let mut report = self.pass_report();
            report.configs = config_results.len() + invalid_reconcilable_rows;
            report.failed_configs = config_results
                .iter()
                .filter(|result| !result.succeeded())
                .count()
                + invalid_reconcilable_rows;
        }
        let emitted_at = Instant::now();
        for config_result in config_results {
            self.emit_config_result(&config_result, emitted_at);
            let (config, result) = config_result.into_parts();
            match result {
                Ok(config_summary) => summary += config_summary,
                Err(err) => tracing::warn!(
                    config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    template = %config.template_name,
                    error = %err,
                    "warm pool: config reconcile failed; continuing with remaining configs"
                ),
            }
        }

        // Reverse (actual→desired) orphan-pod sweep: reclaim terminal warm pods
        // the pool no longer tracks. A bounded stage reusing this reconciler's
        // reflector cache, store, kube client, and cadence. Runs independently
        // of pool configs (it scans all warm pods); no-op unless enabled.
        self.reconcile_orphan_pods().await?;

        Ok(summary)
    }

    fn emit_config_result(&self, result: &ConfigReconcileResult, now: Instant) {
        let succeeded = result.succeeded();
        let counts = result.slot_counts();
        if self.should_emit_config_inventory(&result.config, succeeded, now) {
            emit_config_inventory(&result.config, counts, succeeded);
        }
        emit_reconcile_config_states(&result.config, succeeded);
    }

    fn should_emit_config_inventory(
        &self,
        config: &PoolConfig,
        succeeded: bool,
        now: Instant,
    ) -> bool {
        let mut publications = self
            .inventory_publications
            .lock()
            .expect("config inventory publication mutex poisoned");
        let config_state = ConfigInventoryState::from_config(config);
        let should_emit = publications.get(&config.id).is_none_or(|previous| {
            previous.config != config_state
                || previous.succeeded != succeeded
                || now.saturating_duration_since(previous.emitted_at) >= CONFIG_INVENTORY_HEARTBEAT
        });
        if should_emit {
            publications.insert(
                config.id,
                ConfigInventoryPublication {
                    config: config_state,
                    succeeded,
                    emitted_at: now,
                },
            );
        }
        should_emit
    }

    fn emit_retired_config_states(&self, configs: impl IntoIterator<Item = PoolConfig>) {
        for config in configs {
            if self.should_emit_config_inventory(&config, false, Instant::now()) {
                emit_config_inventory(&config, Some(PoolSlotCounts::default()), false);
            }
            emit_reconcile_config_states(&config, false);
        }
    }

    /// Invoke the orphan-pod sweep stage with this reconciler's handles and
    /// log its summary. Kept as a thin method so `reconcile_once` reads as a
    /// list of stages; the logic lives in [`crate::warm_pool_orphan_sweep`].
    async fn reconcile_orphan_pods(&self) -> Result<(), WarmPoolError> {
        if !self.orphan_sweep.enabled {
            return Ok(());
        }
        let started = Instant::now();
        let sweep_fut = crate::warm_pool_orphan_sweep::sweep(
            &self.kube,
            &self.pod_cache,
            &self.store,
            &self.namespace,
            &self.orphan_sweep,
            &self.orphan_sweep_cursor,
            crate::warm_pool_orphan_sweep::StageTimeouts {
                k8s: self.io_timeouts.k8s(),
                postgres: self.io_timeouts.postgres(),
            },
        );
        let report = tokio::select! {
            biased;
            () = self.shutdown_token.cancelled() => {
                return Err(WarmPoolError::Shutdown);
            }
            report = sweep_fut => report,
        };
        crate::metrics::cluster_reconciler::loop_latency(
            crate::metrics::cluster_reconciler::Loop::WarmPoolOrphanGc,
            started,
        );
        tracing::info!(
            scanned_warm_pods = report.scanned_warm_pods,
            candidates = report.candidates,
            too_young = report.too_young,
            deleted_or_would_delete = report.deleted,
            sandbox_bound = report.sandbox_bound,
            slot_row_live = report.slot_row_live,
            deferred = report.deferred,
            errors = report.errors,
            db_error = report.db_error,
            dry_run = self.orphan_sweep.dry_run,
            "warm pool: orphan sweep stage complete"
        );
        Ok(())
    }

    /// Run one per-config stage, timing it into the stage metric and the
    /// pass summary. Its start and end are logged at DEBUG, and a failure at
    /// WARN with the config and the error. Shutdown cancellation propagates
    /// immediately without recording a stage failure.
    async fn reconcile_config_stage<T, F>(
        &self,
        config: &PoolConfig,
        stage: ConfigStage,
        future: F,
    ) -> Result<T, WarmPoolError>
    where
        F: Future<Output = Result<T, WarmPoolError>>,
    {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        let content_hash = config.content_hash.to_string();
        let template = config.template_name.as_str();
        let stage_name = stage.as_str();
        tracing::debug!(
            config_id = %config.id,
            content_hash = %content_hash,
            template = %template,
            stage = stage_name,
            duration_ms = 0_u128,
            result = "started",
            "warm pool: stage start"
        );

        let started_at = Instant::now();
        let result = future.await;
        if matches!(&result, Err(err) if err.is_shutdown()) {
            return result;
        }
        let elapsed = started_at.elapsed();
        let duration_ms = elapsed.as_millis();
        crate::metrics::warm_pool::reconcile_stage_duration(
            stage_name,
            &content_hash,
            template,
            config.vcpu.get().get(),
            config.memory.as_mib_floor(),
            started_at,
        );
        self.pass_report()
            .record_stage(stage, elapsed, result.is_ok());

        match result {
            Ok(value) => {
                tracing::debug!(
                    config_id = %config.id,
                    content_hash = %content_hash,
                    template = %template,
                    stage = stage_name,
                    duration_ms,
                    result = "ok",
                    "warm pool: stage done"
                );
                Ok(value)
            }
            Err(err) => {
                tracing::warn!(
                    config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    content_hash = %content_hash,
                    template = %template,
                    stage = stage_name,
                    duration_ms,
                    result = "err",
                    error = %err,
                    "warm pool: stage done"
                );
                Err(err)
            }
        }
    }

    pub(super) async fn reconcile_config_deferred(
        &self,
        config: &PoolConfig,
        node_health: &NodeHealthSnapshot,
        override_now: Option<Instant>,
    ) -> Result<(ReconcileSummary, Option<DeferredConfigRefill>), WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        // Resolved ahead of every stage that *adds* capacity, because the
        // candidate set gates this config's growth and not merely its refill.
        //
        // `ensure_template_write_annotations` below patches an exact-template
        // pull onto every worker matching the sandbox selector, and node-ctl
        // acts on it. Resolving after that stage would mean an incompatible
        // config — an org-specific template, which an org-less pooled pod can
        // never legally host — had already fanned its private rootfs across
        // shared capacity by the time the resolver refused to fill it: the pod
        // would fail closed and the *data* would not.
        //
        // A refusal blocks the annotation write and the refill — the two
        // stages that *add* — and leaves every stage that removes alone. It
        // deliberately does not abort the tick: those stages are each
        // error-isolated (`reconcile_config_stage_or_continue`) because a
        // config that cannot grow still has to be able to shrink. Propagating
        // here would take out `evict_slots_on_unhealthy_nodes` — which node
        // drain waits on — and `delete_excess_open_slots`, which is how an
        // operator drains a config to zero by disabling it. A template row that
        // is absent or org-specific is a standing condition, so that would be a
        // permanent freeze, not a skipped tick.
        //
        // It is not *only* those two stages, though: booking
        // `failed_required_operations` also publishes this config as failing
        // (`ConfigReconcileResult::succeeded`), so its inventory and state
        // gauges report unhealthy for as long as the condition stands. That is
        // reporting rather than capacity, and it is the intended signal.
        //
        // The `Err` arm is not only the standing conditions. A Postgres
        // timeout or connection failure lands here too, and is treated the
        // same on purpose: under an unknown template visibility, not fanning a
        // pull is the conservative reading, and the cost is one tick's delay
        // (the reconcile interval) rather than a permanent freeze. If DB blips
        // ever show up as warm-capacity lag, splitting the transient arm to
        // skip only the refill is the change to make.
        //
        // Once per config per tick, not once per slot: every slot shares this
        // config's template and the org-less warm-pool subject, so the answer
        // is identical across the fan-out, and resolving per slot would also
        // hold a create permit — a budget that exists to bound Kubernetes
        // create concurrency — while waiting on Postgres.
        //
        // Wrapped unconditionally rather than behind a gate check, which keeps
        // one reader of the gate rather than two: while the gate is closed the
        // resolver returns without querying at all.
        //
        // `timed_io` rather than `timed_postgres`, whose `Io` return erases
        // the variant: the log level below turns on whether the refusal is
        // standing or fresh, and recovering that through a type-erased chain
        // would mean downcasting past the wrapper itself. The two are otherwise
        // the same — `timed_postgres` is `timed_io` plus that conversion, and
        // neither emits a metric, so nothing observable changes by switching.
        let placement = timed_io_cancellable(
            "resolve-node-group-placement",
            self.io_timeouts.postgres(),
            &self.shutdown_token,
            self.node_group_placement.resolve(
                NodeGroupResolvePath::WarmPool,
                PlacementSubject::WarmPool,
                config.template_name.as_str(),
            ),
        )
        .await;
        let mut summary = ReconcileSummary::default();
        // With the gate on, the pods' environment decides which build nodes
        // are asked for, so it's read here too. The create stage reads it
        // again: a release without a binding takes its build's holders', and
        // a holder can report one while this tick's I/O runs.
        //
        // Whether that first read failed, and so already warned: a failing
        // read keeps failing, and one warn per config per tick says it.
        let mut environment_read_warned = false;
        let node_group_placement = match placement {
            Ok(resolved) => {
                let read = if self.substrate.environment_placement().refuses() {
                    Some(self.pool_environment(config).await?)
                } else {
                    None
                };
                environment_read_warned = matches!(read, Some(Err(_)));
                let required = read
                    .as_ref()
                    .and_then(|read| required_pool_environment(config, read));
                let annotation_result = self
                    .ensure_template_write_annotations(config, required)
                    .await;
                if matches!(&annotation_result, Err(err) if err.is_shutdown()) {
                    return Err(WarmPoolError::Shutdown);
                }
                summary += template_write_annotation_result(config, annotation_result);
                Some(resolved)
            }
            Err(error) => {
                // The disposition is the same for every variant — see above —
                // but the log level is not, because the two classes need
                // different attention.
                //
                // A standing condition (an org-specific template on a pool
                // config, a reaped `templates` row) recurs every tick until an
                // operator acts, so a warn per config per tick is an unbounded
                // stream saying one thing. `info` there, with the durable
                // signals carrying it:
                // `warm_pool.reconcile.config_state{state:succeeded}`, which
                // the `failed_required_operations` booking below drives to 0
                // for this config, and
                // `node_group_placement.resolved{path:warm_pool}`.
                //
                // A catalog failure or a timeout is not standing — a Postgres
                // blip is news, and one tick later it is usually gone — so
                // those get `warn` rather than joining the stream a
                // misconfiguration creates.
                //
                // `Invariant` is grouped with them for a different reason. It
                // is not transient at all: the resolver and
                // `NodeGroupPlacement::for_caller` disagreeing about the same
                // candidate is deterministic and would recur every tick. It is
                // also unreachable by construction — the constructor re-checks
                // the predicate the resolver filtered with — so a warn stream
                // is the correct outcome if it ever appears, because the
                // premise that it cannot has been broken.
                match &error {
                    TimedIoError::Operation(
                        NodeGroupPlacementResolveError::NoCompatibleNodeGroup { .. }
                        | NodeGroupPlacementResolveError::TemplateAbsent { .. },
                    ) => {
                        tracing::info!(
                            config_id = %config.id,
                            template = %config.template_name,
                            %error,
                            "warm pool: no node-group candidate set for this config, so it \
                             neither pulls its template nor fills; teardown stages still run"
                        );
                    }
                    TimedIoError::Operation(
                        NodeGroupPlacementResolveError::Catalog(_)
                        | NodeGroupPlacementResolveError::Invariant(_),
                    )
                    | TimedIoError::Timeout(_) => {
                        tracing::warn!(
                            config_id = %config.id,
                            template = %config.template_name,
                            %error,
                            "warm pool: could not resolve this config's node-group candidate \
                             set, so it neither pulls its template nor fills this tick; \
                             teardown stages still run"
                        );
                    }
                    TimedIoError::Shutdown => return Err(WarmPoolError::Shutdown),
                }
                summary.failed_required_operations += 1;
                None
            }
        };
        summary += self
            .reconcile_config_stage_or_continue(
                config,
                ConfigStage::DeleteMismatchedOpenSlots,
                self.delete_mismatched_open_slots(config),
            )
            .await?;
        let placement_ref = node_group_placement
            .as_ref()
            .and_then(ResolvedPlacement::placement);
        // Re-read the build's environment after annotations for NotReady
        // eviction and unlabeled-node retirement; refill reads again
        // immediately before creating pods so bindings reported during
        // observation/count I/O are never missed.
        let scoped_eviction_candidates = node_health
            .has_not_ready_eviction_candidates(&self.pod_config)
            || node_health.has_unlabeled_retirement_candidates();
        let eviction_environment = if node_group_placement.is_some()
            && self.substrate.environment_placement().refuses()
            && scoped_eviction_candidates
        {
            let read = self.pool_environment(config).await?;
            if let Err(error) = &read
                && !environment_read_warned
            {
                environment_read_warned = true;
                tracing::warn!(
                    pool_config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    %error,
                    "warm pool: the template build's environment could not be read; \
                     skipping NotReady eviction and unlabeled-node retirement for this \
                     config this tick"
                );
            }
            Some(read)
        } else {
            None
        };
        // `None` when the template's policy could not be read: NotReady
        // eviction then runs as for a policy without forward rules, and
        // nothing is retired for a missing forward-rules label.
        let eviction_forward_rules = if node_group_placement.is_some() && scoped_eviction_candidates
        {
            self.eviction_egress_forward_rules(config).await?
        } else {
            Some(false)
        };
        let allow_not_ready_eviction =
            node_group_placement.is_some() && !matches!(eviction_environment, Some(Err(_)));
        let egress_forward_rules = eviction_forward_rules == Some(true);
        let eviction_required_env = eviction_environment
            .as_ref()
            .and_then(|read| read.as_ref().ok().copied().flatten())
            .filter(|env| env.required)
            .map(|env| env.reference);
        let eviction_scope = NodeEvictionScope {
            node_health,
            allow_not_ready_eviction,
            placement: placement_ref,
            required_environment: eviction_required_env.as_ref(),
            egress_forward_rules,
            allow_unlabeled_retirement: allow_not_ready_eviction && egress_forward_rules,
        };
        // Evict unclaimed slots on cordoned/unhealthy workers before probing or refill.
        summary += self
            .reconcile_config_stage_or_continue(
                config,
                ConfigStage::EvictSlotsOnCordonedNodes,
                self.evict_slots_on_unhealthy_nodes(config, eviction_scope),
            )
            .await?;
        summary += self
            .reconcile_config_stage_or_continue(
                config,
                ConfigStage::ObserveReadySlots,
                self.observe_ready_slots(config),
            )
            .await?;
        let mut obs = ObserveWarmingOutcome::default();
        let obs_stage = self
            .reconcile_config_stage_or_continue(config, ConfigStage::ObserveWarmingSlots, async {
                self.observe_warming_slots_into(config, eviction_scope, &mut obs)
                    .await?;
                Ok(std::mem::take(&mut obs.summary))
            })
            .await?;
        let obs_failed = obs_stage.failed_required_operations > 0;
        summary += obs_stage;
        summary += obs.summary;
        let reap_now = override_now.unwrap_or_else(Instant::now);
        let obs_complete = self.pod_cache.ready.is_ready() && !obs_failed;
        self.record_unscheduled_reaps(config, &obs, obs_complete, reap_now);
        summary += self
            .reconcile_config_stage_or_continue(
                config,
                ConfigStage::DeleteExcessOpenSlots,
                self.delete_excess_open_slots(config),
            )
            .await?;
        let counts = self
            .reconcile_config_stage(
                config,
                ConfigStage::SlotCounts,
                self.timed_postgres("slot-counts", self.store.slot_counts(config.id)),
            )
            .await?;
        summary.reconciled_slot_counts = Some(counts);
        self.maybe_clear_unscheduled_reap_backoff(config, &obs, obs_failed, counts);
        let resolved_pl = node_group_placement.as_ref().map(|p| p.placement());
        if !self
            .record_surviving_unbound_warming_slots(config, counts, resolved_pl, node_health)
            .await?
        {
            summary.failed_required_operations += 1;
        }
        // Zero when placement failed or the pod cache is cold; budgeted in rotated order later.
        let refills = node_group_placement.is_some() && self.pod_cache.ready.is_ready();
        let wanted = refills
            .then(|| usize::try_from(slots_to_create(config, counts.warming, counts.open())).ok())
            .flatten()
            .unwrap_or(0);
        let retire = if refills && obs.reaped_unscheduled_slots == 0 {
            let most = retirement_room(config, counts, wanted);
            match self
                .unlabeled_retirement_candidates(config, eviction_scope, most)
                .await
            {
                Ok(retire) => retire,
                Err(err) if err.is_shutdown() => return Err(WarmPoolError::Shutdown),
                Err(error) => {
                    tracing::warn!(
                        config_id = %config.id,
                        template = %config.template_name,
                        %error,
                        "warm pool: could not read open slots on workers without the \
                         forward-rules label; retiring none this tick"
                    );
                    summary.failed_required_operations += 1;
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };
        if (wanted == 0 && retire.is_empty()) || obs.reaped_unscheduled_slots > 0 {
            emit_slot_gauges(config, counts);
            return Ok((summary, None));
        }
        Ok((
            summary,
            Some(DeferredConfigRefill {
                counts_before_create: counts,
                desired_creates: wanted,
                retire,
                placement: placement_ref.cloned(),
                environment_read_warned,
                override_now,
            }),
        ))
    }

    async fn reconcile_config_stage_or_continue<F>(
        &self,
        config: &PoolConfig,
        stage: ConfigStage,
        future: F,
    ) -> Result<ReconcileSummary, WarmPoolError>
    where
        F: Future<Output = Result<ReconcileSummary, WarmPoolError>>,
    {
        match self.reconcile_config_stage(config, stage, future).await {
            Ok(summary) => Ok(summary),
            Err(err) if err.is_shutdown() => Err(WarmPoolError::Shutdown),
            Err(_) => Ok(ReconcileSummary {
                failed_required_operations: 1,
                ..Default::default()
            }),
        }
    }

    /// The environment the config's pods run under
    /// ([`pool_pod_environment`]): the template build's binding, while the
    /// environment placement gate evaluates. Bounded by the Postgres I/O
    /// timeout like the placement read: with the gate on it runs before the
    /// teardown stages, which a stalled query must not hold up, and a timeout
    /// is a failed read. In shadow a timeout reads as unbound, as the
    /// resolver's own read failures do there, so shadow places as off would.
    pub(super) async fn pool_environment(
        &self,
        config: &PoolConfig,
    ) -> Result<PoolEnvironmentRead, WarmPoolError> {
        let gate = self.substrate.environment_placement();
        let read = timed_io_cancellable(
            "read-pool-environment",
            self.io_timeouts.postgres(),
            &self.shutdown_token,
            pool_pod_environment(
                gate,
                &self.pool,
                config.template_release_id,
                config.template_name.as_str(),
                &config.content_hash.to_string(),
            ),
        )
        .await;
        match read {
            Err(TimedIoError::Shutdown) => Err(WarmPoolError::Shutdown),
            Err(TimedIoError::Timeout(timeout)) if !gate.refuses() => {
                tracing::warn!(
                    pool_config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    error = %timeout,
                    "warm pool: the template build's environment read timed out; \
                     shadow places as off"
                );
                Ok(Ok(None))
            }
            read => Ok(read),
        }
    }
}

async fn reconcile_configs<F, Fut>(
    configs: Vec<PoolConfig>,
    concurrency: usize,
    reconcile_config: F,
) -> Vec<ConfigReconcileResult>
where
    F: Fn(PoolConfig) -> Fut,
    Fut: Future<Output = Result<(ReconcileSummary, Option<DeferredConfigRefill>), WarmPoolError>>,
{
    stream::iter(configs.into_iter().enumerate())
        .map(|(rotated_order, config)| {
            let result_config = config.clone();
            let future = reconcile_config(config);
            async move {
                let (result, deferred) = match AssertUnwindSafe(future).catch_unwind().await {
                    Ok(Ok((summary, deferred))) => (Ok(summary), deferred),
                    Ok(Err(err)) => (Err(err), None),
                    Err(p) => (
                        Err(WarmPoolError::WorkerPanicked(panic_payload_message(&p))),
                        None,
                    ),
                };
                ConfigReconcileResult {
                    rotated_order,
                    config: result_config,
                    result,
                    deferred,
                }
            }
        })
        .buffer_unordered(reconcile_config_concurrency(concurrency))
        .collect()
        .await
}

fn slots_to_create(config: &PoolConfig, warming_slots: i64, open_slots: i64) -> i64 {
    if !config.enabled {
        return 0;
    }

    let target = target_open_slots(config);
    let refill = i64::from(config.refill_per_tick).max(0);
    let max_warming = i64::from(config.max_warming_slots).max(0);
    let open_deficit = target.saturating_sub(open_slots);
    let warming_budget = max_warming.saturating_sub(warming_slots);

    open_deficit.min(refill).min(warming_budget)
}

fn slot_matches_config(slot: &PoolSlot, config: &PoolConfig, namespace: &str) -> bool {
    slot.template_release_id == config.template_release_id
        && slot.vcpu == config.vcpu
        && slot.memory == config.memory
        && slot.disk_mib == config.disk_mib
        && slot.disk_io_limits == config.disk_io_limits
        && slot.pod_namespace == namespace
}

fn target_open_slots(config: &PoolConfig) -> i64 {
    // An encryptable pool must stay memberless until provisioning carries the
    // encryptable member shape: filling it would strand plaintext members that
    // only encrypted creates could claim. Target zero even if a row is enabled
    // out of band; the drain path still reclaims any slots it acquired.
    if config.enabled && !config.encryptable {
        i64::from(config.target_ready_slots).max(0)
    } else {
        0
    }
}

/// How many open slots the refill may retire on top of `wanted` creates and
/// rebuild in the same pass: at most [`MAX_UNLABELED_RETIREMENTS_PER_CONFIG`],
/// and only as many as [`slots_to_create`] would create for the open
/// inventory left after them, so the replacements stay within the config's
/// refill and warming limits.
fn retirement_room(config: &PoolConfig, counts: PoolSlotCounts, wanted: usize) -> usize {
    (1..=MAX_UNLABELED_RETIREMENTS_PER_CONFIG)
        .rev()
        .find(|&retired| {
            let open = counts
                .open()
                .saturating_sub(i64::try_from(retired).unwrap_or(i64::MAX));
            usize::try_from(slots_to_create(config, counts.warming, open))
                .is_ok_and(|creates| creates >= wanted.saturating_add(retired))
        })
        .unwrap_or(0)
}

/// `counts` after the refill retired `retired` open slots and created
/// `created_slots` warming ones.
fn counts_after_create(
    counts: PoolSlotCounts,
    retired: &[PoolSlotState],
    created_slots: usize,
) -> PoolSlotCounts {
    let retired_in = |state: PoolSlotState| {
        i64::try_from(retired.iter().filter(|s| **s == state).count()).unwrap_or(i64::MAX)
    };
    PoolSlotCounts {
        warming: counts
            .warming
            .saturating_sub(retired_in(PoolSlotState::Warming))
            .saturating_add(i64::try_from(created_slots).unwrap_or(i64::MAX)),
        ready: counts
            .ready
            .saturating_sub(retired_in(PoolSlotState::Ready)),
    }
}

fn is_not_found(err: &KubeError) -> bool {
    matches!(
        err,
        KubeError::Api(response) if response.code == 404 && response.reason == "NotFound"
    )
}

fn is_not_found_error(err: &TimedIoError<KubeError>) -> bool {
    matches!(err, TimedIoError::Operation(error) if is_not_found(error))
}

fn is_conflict_error(err: &TimedIoError<KubeError>) -> bool {
    matches!(
        err,
        TimedIoError::Operation(KubeError::Api(response)) if response.code == 409
    )
}

fn should_delete_unready_warming_pod(
    pod: &SandboxPodView,
    slot: &PoolSlot,
    timeout: Duration,
) -> bool {
    if pod.is_terminal() {
        return true;
    }

    warming_slot_timed_out(slot.created_at, timeout)
}

fn warming_slot_timed_out(created_at: OffsetDateTime, timeout: Duration) -> bool {
    let Ok(timeout) = TimeDuration::try_from(timeout) else {
        return false;
    };

    created_at + timeout <= OffsetDateTime::now_utc()
}

#[cfg(test)]
mod readiness_tests;
#[cfg(test)]
mod seeded_slot_tests;
#[cfg(test)]
mod shutdown_tests;
#[cfg(test)]
mod tests;
