//! Periodic reconciler that hard-deletes `nodes` rows whose backing EC2
//! instance has been force-terminated outside the drain path.
//!
//! ## Why this exists
//!
//! `node_drain` hard-deletes a `nodes` row on `:terminate` success. Anything
//! that bypasses that path — manual `aws ec2 terminate-instances`,
//! `terminate-instance-in-auto-scaling-group` from a rollout, ASG-driven AMI
//! rollouts pre-`SPACE_NODE_DRAIN_ENABLED=true` — leaves the row behind with
//! `deleted_at IS NULL` forever. The orphans mislead operators doing pre-run
//! sanity checks, get reused via `k8s_node_name` lookup when IPs are recycled
//! (`nodes.id` is `Uuid::new_v5(k8s_node_name, role)`), and eventually slow
//! down `/admin/v1/nodes` queries.
//!
//! ## Design
//!
//! Sibling to `orphaned_sandboxes` / `node_drain` / `drained_node_terminator`,
//! shaped after `drained_node_terminator`:
//!
//! - One env-driven [`ReconcilerConfig`] with a master enable gate. Off by
//!   default everywhere; flip on per-environment once durable suspend / drain
//!   is live so we never delete a row that the drain pipeline still owns.
//! - Two pluggable seams:
//!   - [`OrphanedNodesSink`] — Postgres queries (candidate scan + conditional
//!     DELETE). Production impl in [`store`]; in-process fakes in tests.
//!   - [`InstanceLookup`] — EC2 `DescribeInstances`. Production impl in
//!     [`aws`]; in-process fakes in tests.
//! - The reconciler walks candidates (`managed_by='k8s'`, `drain_phase IS NULL`,
//!   empty or only durably-portable `suspended` sandboxes with no in-flight
//!   uploads) and for each one:
//!   1. Fails closed when the Kubernetes `Node` reflector is cold or empty, and
//!      skips any candidate still present in the warm reflector (preventing
//!      false deletion of live workers whose `k8s_node_name` isn't an EC2
//!      private-DNS hostname).
//!   2. Calls `InstanceLookup::lookup_by_private_dns` against
//!      `node_k8s.k8s_node_name`. **Fails closed**: anything other than an
//!      explicit `terminated` EC2 state — including unknown / newly-introduced
//!      state names — counts as live.
//!   3. Confirms Kubernetes `Node` absence with a bounded direct `Node` GET
//!      (`KubePresenceDetector::probe_direct`), failing closed on a present
//!      node, lookup error, or timeout.
//!   4. Calls `OrphanedNodesSink::delete_node_if_orphan` with the
//!      `(node_id, expected_k8s_node_uid)` we observed. The DELETE locks
//!      `nodes` `FOR UPDATE` then `node_k8s` `FOR SHARE` matching the UID, so
//!      a same-private-DNS ASG replacement that landed on the same `nodes.id`
//!      between candidate-scan and DELETE is detected (`node_k8s.k8s_node_uid`
//!      flips on the upsert) and the row is left alone.
//!
//! ## Lifecycle scope
//!
//! Only rows with `drain_phase IS NULL` are touched. Rows in `draining` /
//! `drained` / `terminating` belong to `node_drain` / `drained_node_terminator`
//! and have their own (live) instance to manage; deleting one out from under
//! those reconcilers would strand the drain pipeline.
//!
//! Like `node_drain`, the reconciler is gated on `SPACE_NODE_DRAIN_ENABLED` at
//! the call site so the AWS SDK init is skipped entirely on environments that
//! don't want to use this path. The master enable gate
//! `SPACE_ORPHANED_NODES_ENABLED` is the per-environment opt-in.
//! When `SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED` is also on, non-empty
//! Kubernetes workers confirmed gone in Kubernetes and `terminated` in EC2 are
//! handed into a v1 `forced` drain under `share_lock_k8s_identity`.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_postgres_pool::DbError;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;

use crate::env_config;
use crate::reconcile_queue_gc::GoneCandidate;
use crate::reconcile_queue_gc::detector::{
    DEFAULT_ABSENCE_GRACE, GoneDetector, GoneVerdict, KubeNodePresence, KubePresenceDetector,
};

#[cfg(feature = "kubernetes")]
pub mod aws;
pub mod store;

#[cfg(test)]
mod tests;

#[cfg(feature = "kubernetes")]
pub use aws::Ec2InstanceLookup;
pub use store::NodeDbStore;

pub const FORCED_DRAIN_ENABLED_ENV: &str = "SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED";

pub(crate) const DEFAULT_TICK: Duration = Duration::from_secs(300);
pub(crate) const DEFAULT_MAX_PER_TICK: u32 = 25;
pub(crate) const DEFAULT_PINNED_SCAN_LIMIT: u32 = 500;
pub(crate) const DEFAULT_PINNED_PASS_BUDGET: Duration = Duration::from_secs(30);
pub(crate) const EC2_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    /// Master enable gate (`SPACE_ORPHANED_NODES_ENABLED`, default `false`).
    pub enabled: bool,
    /// Separate opt-in (`SPACE_ORPHANED_NODES_FORCED_DRAIN_ENABLED`, default
    /// `false`) gating automatic `forced` drains on pinned gone workers.
    pub forced_drain_enabled: bool,
    pub tick: Duration,
    /// Hard cap on how many state-mutating actions (`deleted + drains_started`)
    /// a single tick may issue.
    pub max_per_tick: u32,
    pub absence_grace: Duration,
    pub pinned_scan_limit: u32,
    pub pinned_pass_budget: Duration,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            forced_drain_enabled: false,
            tick: DEFAULT_TICK,
            max_per_tick: DEFAULT_MAX_PER_TICK,
            absence_grace: DEFAULT_ABSENCE_GRACE,
            pinned_scan_limit: DEFAULT_PINNED_SCAN_LIMIT,
            pinned_pass_budget: DEFAULT_PINNED_PASS_BUDGET,
        }
    }
}

impl ReconcilerConfig {
    /// Read config from env vars. Helm renders these under
    /// `clusterController.reconcilers.orphanedNodes.*`.
    pub fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let config = env_config::EnvConfig(env);
        let default = Self::default();
        Self {
            enabled: config.truthy_default("SPACE_ORPHANED_NODES_ENABLED", default.enabled),
            forced_drain_enabled: config
                .flag(FORCED_DRAIN_ENABLED_ENV, default.forced_drain_enabled),
            ..default
        }
    }
}

/// Candidate orphan row surfaced by the sink scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanCandidate {
    pub node_id: NodeId,
    /// `node_k8s.k8s_node_name`, which is the EC2 `PrivateDnsName` on EKS.
    /// `None` here means the row has no kube registration and we can't
    /// verify with EC2 — the sink filters those out, so production code
    /// always sees `Some(_)`.
    pub k8s_node_name: String,
    /// `node_k8s.k8s_node_uid` at scan time. Passed into the DELETE so the
    /// SQL guard refuses to delete if a replacement kube Node bumped the UID
    /// between scan and delete.
    pub k8s_node_uid: Option<String>,
}

/// Candidate row surfaced by the pinned-worker scan (already filtered to names
/// absent from the live Kubernetes `Node` reflector).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedOrphanCandidate {
    pub node_id: NodeId,
    pub k8s_node_name: String,
    pub k8s_node_uid: Option<String>,
    pub instance_id: Option<String>,
}

/// EC2 verdict for a single private DNS name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceLookupOutcome {
    /// No matching instance, or every match is in EC2 state `terminated`.
    /// Safe to delete the row.
    Gone,
    /// At least one matching instance is in a non-`terminated` state
    /// (including unknown / newly-introduced state names — we fail closed).
    Live { instance_id: String, state: String },
}

/// EC2 verdict for a recorded `node_k8s.instance_id` on a pinned worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceIdVerdict {
    /// EC2 listed `instance_id` in state `terminated`.
    Gone,
    /// EC2 listed `instance_id` in a non-`terminated` state (or multiple times).
    Live { state: String },
    /// `instance_id` was absent from `DescribeInstances` or malformed.
    Unconfirmed,
}

#[derive(Debug, thiserror::Error)]
pub enum InstanceLookupError {
    #[error("ec2 describe-instances failed: {0}")]
    Backend(String),
}

/// Postgres-side surface. Production impl: [`NodeDbStore`].
pub trait OrphanedNodesSink: Send + Sync + 'static {
    /// Return up to `limit` rows that look like orphan candidates:
    /// `managed_by='k8s'`, `drain_phase IS NULL`, `drain_engine IS NULL`,
    /// joined `node_k8s` row with a non-NULL `k8s_node_name`, and unheld by
    /// sandboxes (`node_unheld_by_sandbox`: empty or only durably-portable
    /// `suspended` sandboxes with no in-flight snapshot uploads). Filtered to
    /// rows with `nodes.id > after` so the reconciler can cursor through the
    /// full candidate set across ticks without re-checking the same prefix
    /// each tick (which would permanently starve later candidates whenever
    /// the prefix held more `Live` rows than `max_per_tick`). Ordered by
    /// `nodes.id` ASC.
    fn list_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
    ) -> impl std::future::Future<Output = Result<Vec<OrphanCandidate>, DbError>> + Send;

    /// Conditional DELETE. Returns `Ok(true)` if the row was deleted.
    /// Returns `Ok(false)` (without error) if any of these atomic guards
    /// failed:
    /// - the row no longer exists,
    /// - `nodes.drain_phase` is no longer NULL (someone started a drain),
    /// - `node_k8s.k8s_node_uid` differs from `expected_uid` (same-DNS
    ///   ASG replacement landed on the same `nodes.id`),
    /// - a sandbox in a non-terminal lifecycle has been pinned to the row
    ///   since the scan.
    fn delete_node_if_orphan(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
    ) -> impl std::future::Future<Output = Result<bool, DbError>> + Send;

    /// Undrained v1 Kubernetes workers absent from `live_k8s_node_names` and
    /// held by at least one non-terminal sandbox (`nodes.id > after`).
    fn list_pinned_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
        live_k8s_node_names: &[String],
    ) -> impl std::future::Future<Output = Result<Vec<PinnedOrphanCandidate>, DbError>> + Send;

    /// Guarded `NULL -> draining` (`forced`) transition re-checking both
    /// `k8s_node_uid` and `instance_id` under `share_lock_k8s_identity`.
    fn start_forced_drain_if_gone(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
        expected_instance_id: String,
    ) -> impl std::future::Future<Output = Result<bool, DbError>> + Send;
}

/// EC2 lookup surface. Production impl: [`Ec2InstanceLookup`].
pub trait InstanceLookup: Send + Sync + 'static {
    fn lookup_by_private_dns(
        &self,
        private_dns_name: String,
    ) -> impl std::future::Future<Output = Result<InstanceLookupOutcome, InstanceLookupError>> + Send;

    fn lookup_by_instance_id(
        &self,
        instance_id: String,
    ) -> impl std::future::Future<Output = Result<InstanceIdVerdict, InstanceLookupError>> + Send
    {
        let _ = instance_id;
        std::future::ready(Ok(InstanceIdVerdict::Unconfirmed))
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TickReport {
    pub scanned: usize,
    pub deleted: usize,
    /// Candidates found live in the warm Kubernetes `Node` reflector, EC2
    /// lookup (any non-`terminated` state, including unknown / newly
    /// introduced ones), or direct Kubernetes `Node` GET.
    pub skipped_live: usize,
    /// Candidates whose DELETE returned `rows_affected = 0` (UID changed,
    /// drain phase flipped, sandbox got pinned to the row, etc.). The next
    /// tick will re-scan; the row may or may not still be a candidate.
    pub skipped_drift: usize,
    /// Candidates that the per-tick cap rate-limited; the next tick picks
    /// them up.
    pub rate_limited: usize,
    /// EC2 or direct Kubernetes `Node` GET lookup errors. Surface in metrics
    /// but don't bail the whole tick — one row's failure shouldn't block the
    /// rest.
    pub lookup_errors: usize,
    /// DB DELETE errors. Same shape as `lookup_errors`.
    pub delete_errors: usize,
    /// Pinned gone workers parked without starting a forced drain, surfaced via
    /// `node_drain.kube_node_gone_parked{phase:undrained}`.
    pub pinned_parked: usize,
}

struct DrainHandoff<P: KubeNodePresence> {
    detector: KubePresenceDetector<P>,
    seen_in_sweep: HashSet<String>,
    tracked_names: HashSet<String>,
    /// `(k8s_node_uid, instance_id)` last observed per `k8s_node_name`, so a
    /// same-name worker replacement that registers and vanishes between
    /// reflector snapshots resets its absence timer rather than inheriting the
    /// prior worker's accrued grace.
    last_seen_identity: HashMap<String, (Option<String>, Option<String>)>,
    sweep_parked: usize,
}

impl<P: KubeNodePresence> DrainHandoff<P> {
    fn new(presence: P, grace: Duration) -> Self {
        Self {
            detector: KubePresenceDetector::with_grace(presence, grace),
            seen_in_sweep: HashSet::new(),
            tracked_names: HashSet::new(),
            last_seen_identity: HashMap::new(),
            sweep_parked: 0,
        }
    }

    async fn refresh_live(&mut self) -> Option<&HashSet<String>> {
        if !self.detector.begin_tick().await {
            self.reset_sweep();
            return None;
        }
        self.detector.live_snapshot()
    }

    fn clear_name(&mut self, k8s_node_name: &str) {
        self.detector.forget(k8s_node_name);
        self.tracked_names.remove(k8s_node_name);
        self.seen_in_sweep.remove(k8s_node_name);
        self.last_seen_identity.remove(k8s_node_name);
    }

    fn reset_sweep(&mut self) {
        self.seen_in_sweep.clear();
        self.tracked_names.clear();
        self.last_seen_identity.clear();
        self.sweep_parked = 0;
    }
}

pub struct Reconciler<S: OrphanedNodesSink, L: InstanceLookup, P: KubeNodePresence> {
    config: ReconcilerConfig,
    sink: Arc<S>,
    lookup: Arc<L>,
    scan_after: Option<NodeId>,
    drain_handoff: DrainHandoff<P>,
    pinned_scan_after: Option<NodeId>,
    pinned_first: bool,
}

impl<S: OrphanedNodesSink, L: InstanceLookup, P: KubeNodePresence> Reconciler<S, L, P> {
    pub fn new_with_presence(config: ReconcilerConfig, sink: S, lookup: L, presence: P) -> Self {
        let grace = config.absence_grace;
        Self {
            config,
            sink: Arc::new(sink),
            lookup: Arc::new(lookup),
            scan_after: None,
            drain_handoff: DrainHandoff::new(presence, grace),
            pinned_scan_after: None,
            pinned_first: false,
        }
    }

    #[cfg(test)]
    pub async fn tick(&mut self) -> TickReport {
        self.tick_until(&CancellationToken::new()).await
    }

    pub async fn tick_until(&mut self, shutdown_token: &CancellationToken) -> TickReport {
        let mut report = TickReport::default();
        let cap = usize::try_from(self.config.max_per_tick).unwrap_or(usize::MAX);
        let mut actions_taken = 0usize;

        if self.config.forced_drain_enabled && self.pinned_first {
            self.tick_pinned_gone_workers(cap, &mut actions_taken, shutdown_token, &mut report)
                .await;
            self.tick_empty_orphans(cap, &mut actions_taken, shutdown_token, &mut report)
                .await;
        } else {
            self.tick_empty_orphans(cap, &mut actions_taken, shutdown_token, &mut report)
                .await;
            if self.config.forced_drain_enabled {
                self.tick_pinned_gone_workers(cap, &mut actions_taken, shutdown_token, &mut report)
                    .await;
            }
        }
        if self.config.forced_drain_enabled && !shutdown_token.is_cancelled() {
            self.pinned_first = !self.pinned_first;
        }

        report
    }

    async fn tick_empty_orphans(
        &mut self,
        cap: usize,
        actions_taken: &mut usize,
        shutdown_token: &CancellationToken,
        report: &mut TickReport,
    ) {
        if shutdown_token.is_cancelled() {
            return;
        }
        if self.drain_handoff.refresh_live().await.is_none() {
            self.pinned_scan_after = None;
            return;
        }
        let limit = i64::from(self.config.max_per_tick.saturating_mul(2));
        let Some(list_res) = shutdown_token
            .run_until_cancelled(self.sink.list_candidates(limit, self.scan_after))
            .await
        else {
            return;
        };
        let candidates = match list_res {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!(error = %err, "orphaned_nodes: list_candidates failed");
                return;
            }
        };
        report.scanned = candidates.len();

        let mut cursor_before_cap = self.scan_after;
        let mut stopped_on_cap = false;
        for candidate in candidates {
            if shutdown_token.is_cancelled() {
                self.scan_after = cursor_before_cap;
                return;
            }
            if *actions_taken >= cap {
                stopped_on_cap = true;
                report.rate_limited += 1;
                continue;
            }

            let Some(fresh_live) = self.drain_handoff.refresh_live().await else {
                self.scan_after = cursor_before_cap;
                self.pinned_scan_after = None;
                return;
            };
            if fresh_live.contains(&candidate.k8s_node_name) {
                self.drain_handoff.clear_name(&candidate.k8s_node_name);
                cursor_before_cap = Some(candidate.node_id);
                tracing::info!(
                    node_id = %candidate.node_id,
                    k8s_node_name = %candidate.k8s_node_name,
                    "orphaned_nodes: kubernetes node present in warm reflector; skipping"
                );
                report.skipped_live += 1;
                continue;
            }

            let lookup_fut = self
                .lookup
                .lookup_by_private_dns(candidate.k8s_node_name.clone());
            let Some(lookup_res) = shutdown_token.run_until_cancelled(lookup_fut).await else {
                self.scan_after = cursor_before_cap;
                return;
            };
            let verdict = match lookup_res {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(
                        node_id = %candidate.node_id,
                        k8s_node_name = %candidate.k8s_node_name,
                        error = %err,
                        "orphaned_nodes: ec2 lookup failed; will retry next tick"
                    );
                    report.lookup_errors += 1;
                    cursor_before_cap = Some(candidate.node_id);
                    continue;
                }
            };
            if let InstanceLookupOutcome::Live { instance_id, state } = verdict {
                cursor_before_cap = Some(candidate.node_id);
                tracing::info!(
                    node_id = %candidate.node_id,
                    k8s_node_name = %candidate.k8s_node_name,
                    instance_id,
                    state,
                    "orphaned_nodes: ec2 lookup returned live instance; skipping"
                );
                report.skipped_live += 1;
                continue;
            }

            let gone_candidate = GoneCandidate {
                node_id: candidate.node_id,
                k8s_node_name: candidate.k8s_node_name.clone(),
                k8s_node_uid: candidate.k8s_node_uid.clone(),
            };
            let probe_fut = self.drain_handoff.detector.probe_direct(&gone_candidate);
            let Some(kube_verdict) = shutdown_token.run_until_cancelled(probe_fut).await else {
                self.scan_after = cursor_before_cap;
                return;
            };
            match kube_verdict {
                GoneVerdict::Gone => {}
                GoneVerdict::Live => {
                    self.drain_handoff.clear_name(&candidate.k8s_node_name);
                    cursor_before_cap = Some(candidate.node_id);
                    tracing::info!(
                        node_id = %candidate.node_id,
                        k8s_node_name = %candidate.k8s_node_name,
                        "orphaned_nodes: direct kubernetes node lookup found live node; skipping"
                    );
                    report.skipped_live += 1;
                    continue;
                }
                GoneVerdict::Unknown => {
                    report.lookup_errors += 1;
                    cursor_before_cap = Some(candidate.node_id);
                    continue;
                }
            }

            let delete_fut = self
                .sink
                .delete_node_if_orphan(candidate.node_id, candidate.k8s_node_uid.clone());
            let Some(delete_res) = shutdown_token.run_until_cancelled(delete_fut).await else {
                self.scan_after = cursor_before_cap;
                return;
            };
            cursor_before_cap = Some(candidate.node_id);
            match delete_res {
                Ok(true) => {
                    self.drain_handoff.clear_name(&candidate.k8s_node_name);
                    tracing::info!(
                        node_id = %candidate.node_id,
                        k8s_node_name = %candidate.k8s_node_name,
                        "orphaned_nodes: deleted orphan row"
                    );
                    report.deleted += 1;
                    *actions_taken = actions_taken.saturating_add(1);
                }
                Ok(false) => {
                    tracing::info!(
                        node_id = %candidate.node_id,
                        k8s_node_name = %candidate.k8s_node_name,
                        "orphaned_nodes: DELETE refused (uid changed, drain started, or sandbox pinned)"
                    );
                    report.skipped_drift += 1;
                }
                Err(err) => {
                    tracing::warn!(
                        node_id = %candidate.node_id,
                        k8s_node_name = %candidate.k8s_node_name,
                        error = %err,
                        "orphaned_nodes: DELETE failed; will retry next tick"
                    );
                    report.delete_errors += 1;
                }
            }
        }
        self.scan_after = if stopped_on_cap {
            cursor_before_cap
        } else if (report.scanned as i64) < limit {
            None
        } else {
            cursor_before_cap
        };
    }

    async fn tick_pinned_gone_workers(
        &mut self,
        cap: usize,
        actions_taken: &mut usize,
        shutdown_token: &CancellationToken,
        report: &mut TickReport,
    ) {
        if !self.config.forced_drain_enabled || shutdown_token.is_cancelled() {
            return;
        }
        let handoff = &mut self.drain_handoff;
        let Some(live_set) = handoff.refresh_live().await else {
            self.pinned_scan_after = None;
            return;
        };
        let live_names: Vec<String> = live_set.iter().cloned().collect();

        let limit = i64::from(self.config.pinned_scan_limit.max(1));
        let fut = self
            .sink
            .list_pinned_candidates(limit, self.pinned_scan_after, &live_names);
        let Some(list_res) = shutdown_token.run_until_cancelled(fut).await else {
            return;
        };
        let candidates = match list_res {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!(error = %err, "orphaned_nodes: list_pinned_candidates failed");
                return;
            }
        };

        let pass_started = Instant::now();
        let budget = self.config.pinned_pass_budget;
        let stop_now = || shutdown_token.is_cancelled() || pass_started.elapsed() >= budget;
        let mut cursor_before_cap = self.pinned_scan_after;
        for c in &candidates {
            if stop_now() || *actions_taken >= cap {
                self.pinned_scan_after = cursor_before_cap;
                return;
            }

            let Some(fresh_live) = handoff.refresh_live().await else {
                self.pinned_scan_after = None;
                return;
            };
            if fresh_live.contains(&c.k8s_node_name) {
                handoff.clear_name(&c.k8s_node_name);
                cursor_before_cap = Some(c.node_id);
                continue;
            }

            handoff.seen_in_sweep.insert(c.k8s_node_name.clone());
            let current_identity = (c.k8s_node_uid.clone(), c.instance_id.clone());
            if handoff
                .last_seen_identity
                .insert(c.k8s_node_name.clone(), current_identity.clone())
                .is_some_and(|prev| prev != current_identity)
            {
                handoff.detector.forget(&c.k8s_node_name);
            }

            handoff.tracked_names.insert(c.k8s_node_name.clone());
            let gone_candidate = GoneCandidate {
                node_id: c.node_id,
                k8s_node_name: c.k8s_node_name.clone(),
                k8s_node_uid: c.k8s_node_uid.clone(),
            };
            let classify_fut = handoff.detector.classify(&gone_candidate);
            let Some(verdict) = shutdown_token.run_until_cancelled(classify_fut).await else {
                self.pinned_scan_after = cursor_before_cap;
                return;
            };
            match verdict {
                GoneVerdict::Gone => {}
                GoneVerdict::Live | GoneVerdict::Unknown => {
                    cursor_before_cap = Some(c.node_id);
                    continue;
                }
            }

            let Some(instance_id) = c
                .instance_id
                .as_deref()
                .filter(|raw| Ec2InstanceId::parse(raw).is_some())
            else {
                report.pinned_parked += 1;
                handoff.sweep_parked += 1;
                tracing::warn!(
                    node_id = %c.node_id,
                    k8s_node_name = %c.k8s_node_name,
                    instance_id = ?c.instance_id,
                    reason = "orphaned_node_missing_instance_id",
                    "orphaned_nodes: pinned worker has no valid recorded EC2 instance_id; parking without forced drain"
                );
                cursor_before_cap = Some(c.node_id);
                continue;
            };

            if stop_now() {
                self.pinned_scan_after = cursor_before_cap;
                return;
            }
            let ec2_probe = self.lookup.lookup_by_instance_id(instance_id.to_owned());
            let ec2_fut = timeout(EC2_LOOKUP_TIMEOUT, ec2_probe);
            let Some(ec2_res) = shutdown_token.run_until_cancelled(ec2_fut).await else {
                self.pinned_scan_after = cursor_before_cap;
                return;
            };
            let Ok(Ok(ec2_verdict)) = ec2_res else {
                report.pinned_parked += 1;
                handoff.sweep_parked += 1;
                if let Ok(Err(err)) = ec2_res {
                    tracing::warn!(node_id = %c.node_id, k8s_node_name = %c.k8s_node_name, instance_id, error = %err, "orphaned_nodes: ec2 lookup failed on pinned worker");
                } else {
                    tracing::warn!(node_id = %c.node_id, k8s_node_name = %c.k8s_node_name, instance_id, "orphaned_nodes: ec2 lookup timed out on pinned worker");
                }
                cursor_before_cap = Some(c.node_id);
                continue;
            };
            match ec2_verdict {
                InstanceIdVerdict::Gone => {}
                InstanceIdVerdict::Live { state } => {
                    report.pinned_parked += 1;
                    handoff.sweep_parked += 1;
                    cursor_before_cap = Some(c.node_id);
                    tracing::info!(
                        node_id = %c.node_id,
                        k8s_node_name = %c.k8s_node_name,
                        instance_id,
                        state,
                        "orphaned_nodes: pinned worker absent from k8s but live in ec2; skipping"
                    );
                    continue;
                }
                // Entry requires positive `terminated` confirmation so a wrong AWS account/region can't mass-start forced drains; instances aged past EC2's ~1h visibility window park for operator forced drain.
                InstanceIdVerdict::Unconfirmed => {
                    report.pinned_parked += 1;
                    handoff.sweep_parked += 1;
                    cursor_before_cap = Some(c.node_id);
                    tracing::warn!(
                        node_id = %c.node_id,
                        k8s_node_name = %c.k8s_node_name,
                        instance_id,
                        reason = "orphaned_node_instance_unconfirmed",
                        "orphaned_nodes: EC2 did not list recorded instance_id as terminated; parking without forced drain"
                    );
                    continue;
                }
            }
            if stop_now() {
                self.pinned_scan_after = cursor_before_cap;
                return;
            }
            let confirm_fut = handoff.detector.probe_direct(&gone_candidate);
            let Some(post_ec2_verdict) = shutdown_token.run_until_cancelled(confirm_fut).await
            else {
                self.pinned_scan_after = cursor_before_cap;
                return;
            };
            if post_ec2_verdict != GoneVerdict::Gone {
                if post_ec2_verdict == GoneVerdict::Live {
                    handoff.clear_name(&c.k8s_node_name);
                }
                cursor_before_cap = Some(c.node_id);
                continue;
            }

            let drain_fut = self.sink.start_forced_drain_if_gone(
                c.node_id,
                c.k8s_node_uid.clone(),
                instance_id.to_owned(),
            );
            let Some(drain_res) = shutdown_token.run_until_cancelled(drain_fut).await else {
                self.pinned_scan_after = cursor_before_cap;
                return;
            };
            cursor_before_cap = Some(c.node_id);
            match drain_res {
                Ok(true) => {
                    handoff.clear_name(&c.k8s_node_name);
                    tracing::warn!(
                        node_id = %c.node_id,
                        k8s_node_name = %c.k8s_node_name,
                        instance_id,
                        reason = "orphaned_node_gone_with_sandboxes",
                        "orphaned_nodes: worker confirmed gone in Kubernetes and EC2 while sandboxes still reference it; started forced drain"
                    );
                    *actions_taken = actions_taken.saturating_add(1);
                }
                Ok(false) => {
                    handoff.clear_name(&c.k8s_node_name);
                    tracing::info!(
                        node_id = %c.node_id,
                        k8s_node_name = %c.k8s_node_name,
                        instance_id,
                        "orphaned_nodes: start_forced_drain_if_gone refused"
                    );
                }
                Err(err) => {
                    report.pinned_parked += 1;
                    handoff.sweep_parked += 1;
                    tracing::warn!(
                        node_id = %c.node_id,
                        k8s_node_name = %c.k8s_node_name,
                        instance_id,
                        error = %err,
                        "orphaned_nodes: start_forced_drain_if_gone failed"
                    );
                }
            }
        }

        if (candidates.len() as i64) < limit {
            for name in handoff.tracked_names.difference(&handoff.seen_in_sweep) {
                handoff.detector.forget(name);
            }
            handoff.tracked_names.clone_from(&handoff.seen_in_sweep);
            handoff
                .last_seen_identity
                .retain(|name, _| handoff.seen_in_sweep.contains(name));
            handoff.seen_in_sweep.clear();
            crate::metrics::node_drain::kube_node_gone_parked(
                "undrained",
                handoff.sweep_parked as u64,
            );
            handoff.sweep_parked = 0;
            self.pinned_scan_after = None;
        } else {
            self.pinned_scan_after = candidates.last().map(|c| c.node_id);
        }
    }
}

/// Drive the reconciler loop. Returns when `shutdown_token` fires.
pub async fn run<S, L, P>(
    config: ReconcilerConfig,
    sink: S,
    lookup: L,
    presence: P,
    shutdown_token: CancellationToken,
) where
    S: OrphanedNodesSink,
    L: InstanceLookup,
    P: KubeNodePresence,
{
    if !config.enabled {
        tracing::info!(
            "orphaned-nodes reconciler is disabled \
             (SPACE_ORPHANED_NODES_ENABLED unset); \
             waiting on shutdown without running any ticks"
        );
        shutdown_token.cancelled().await;
        tracing::info!("orphaned-nodes reconciler stopping");
        return;
    }

    tracing::info!(
        tick_secs = config.tick.as_secs(),
        max_per_tick = config.max_per_tick,
        forced_drain_enabled = config.forced_drain_enabled,
        "starting orphaned-nodes reconciler"
    );
    let mut reconciler = Reconciler::new_with_presence(config.clone(), sink, lookup, presence);
    let mut interval = tokio::time::interval(config.tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;

    loop {
        tokio::select! {
            _ = interval.tick() => {
                let _ = reconciler.tick_until(&shutdown_token).await;
            }
            _ = shutdown_token.cancelled() => {
                break;
            }
        }
    }

    tracing::info!("orphaned-nodes reconciler stopping");
}
