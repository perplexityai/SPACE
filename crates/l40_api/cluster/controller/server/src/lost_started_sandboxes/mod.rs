//! Periodic give-up for `started` sandboxes whose source node is gone and
//! that no snapshot can restore without rolling them back.
//!
//! ## Why this exists
//!
//! When a started sandbox's pod disappears, started recovery re-arms its
//! active execution as `recovering` and looks for a restore source. It
//! accepts only the current suspend snapshot, and only if that snapshot
//! covers `last_command_at` and `last_access_at`: an older one would silently
//! roll the user back. With no such snapshot, the recovery fails, the
//! execution drops back to `recovery_failed`, and the wake answers
//! `RestoreContextUnavailable`. Nothing makes the sandbox terminal, so every
//! later wake runs the same cycle.
//!
//! Most of those failures are transient: the sandbox later suspends normally
//! once its node finishes the snapshot it was taking. They aren't transient
//! when the node the sandbox ran on is gone. Its VM memory and local disk
//! died with the instance, so no later snapshot can appear. The drain and
//! drained-node paths already give up on sandboxes pinned to a node that a
//! drain was managing; a node that dies outside a drain has no such path.
//!
//! ## What the loop does
//!
//! Each tick scans `started` Kubernetes sandboxes whose active execution is
//! `recovery_failed`, whose `active_node_id` names a node outside any drain
//! phase, and which have no snapshot that could restore them without a
//! rollback (see
//! [`pplx_space_sandbox_portability::started_restore_source_absent`]).
//! For each one it establishes that the source node is gone:
//!
//! - no `nodes` row has the sandbox's `active_node_id`, or
//! - the node row is registered and three independent checks agree:
//!   - its name has been absent from a warm, non-empty kube Node reflector for
//!     at least the absence grace (10 minutes by default, the gone-node queue
//!     GC's; sampled once a tick, so the actual wait can run up to two ticks
//!     past it), so
//!     a Node that is deleted and re-registered between two ticks is never
//!     judged on one snapshot;
//!   - EC2 has no live instance for it. Any instance state but `terminated`,
//!     including an unknown one, counts as live: the `orphaned_nodes` verdict.
//!     An empty answer counts as gone, because EC2 stops listing terminated
//!     instances a while after they terminate;
//!   - a direct Node GET returns NotFound.
//!
//!   Requiring the Kubernetes checks as well as EC2 keeps an EC2 answer that
//!   comes back empty for the wrong reason, such as a lookup against the
//!   wrong region or account, from failing the sandboxes of a live node.
//!   A cold or empty reflector defers every registered candidate.
//!
//! A gone source node flips the sandbox to `failed`, retires its execution,
//! and emits `sandbox_lost` and `sandbox_failed` events. The flip re-checks
//! every scan condition under the sandbox row lock, so a wake that re-armed
//! the execution in the meantime, a node re-registration, or a snapshot that
//! became ready all refuse it. Once the sandbox is `failed`, wakes answer
//! with the terminal-lifecycle rejection instead of re-running recovery, and
//! the node row stops being pinned for `orphaned_nodes`.
//!
//! ## Stranded-sandbox census
//!
//! Every tick also counts the sandboxes still pinned to a node that is gone,
//! not ready, or can't be checked, whether or not any wake has run recovery
//! for them. It groups Kubernetes sandboxes by the node holding them: live
//! residents and `stopped` rows by `active_node_id`, `suspended` rows by
//! `target_node_id` (a suspend clears `active_node_id`), and in-flight full
//! uploads by their source node. Other lifecycles, `quarantined`, `created`
//! and `deleting` included, are not counted. Nodes in a drain phase are
//! excluded; the drain reports those. A deleted node's suspends and uploads
//! count for [`DELETED_NODE_AT_REST_WINDOW`] after this controller sees its
//! row go, or, for a node it never saw registered, only those from within
//! the window: `target_node_id` is never cleared, so most suspended rows
//! name long-deleted nodes. It judges each node that the reflector doesn't list
//! as live and ready with the same verdict the give-up uses, and publishes,
//! per node:
//!
//! - `sandbox.stranded{node,verdict,reason,residency}`, a gauge.
//!   `verdict:gone` is the give-up's proof (row deleted, or absent from
//!   Kubernetes past the grace with no live EC2 instance and a NotFound GET).
//!   `verdict:not_ready` is a listed Node whose `Ready` condition has not been
//!   `True` for the grace. `verdict:unverifiable` is everything the checks
//!   couldn't settle (still inside the grace, a failed lookup, no Kubernetes
//!   name, the lookup budget spent; the next census resumes after the last
//!   node it looked up). A monitor should page on `gone` only.
//!   `residency:running` counts the node's residents as the drain gate
//!   defines them (`pplx_space_sandbox_residency::resident_lifecycle` and
//!   `occupies_node_predicate`), whose state lived only on the node.
//!   `residency:at_rest` counts the admin console's local snapshots for the
//!   node (`pplx_space_sandbox_store::admin_occupancy`: suspended sandboxes
//!   targeting it and uploads from it, without a durable copy), plus
//!   `stopped` residents without one, whose copy stays on the node. A series
//!   that stops applying is published once more as 0.
//! - `sandbox.stranded.nodes{verdict}`, the number of such nodes, published
//!   every census for every verdict, 0 included, so a monitor always has
//!   data. A census is skipped, publishing nothing, while the Node reflector
//!   is cold or empty, so a no-data alert catches a stalled census.
//!
//! The census only reads, so it runs even when the give-up is disabled.
//! `SPACE_STRANDED_SANDBOX_CENSUS_ENABLED=false` turns it off.
//!
//! ## Gating
//!
//! The give-up is off by default; `SPACE_LOST_STARTED_SANDBOXES_ENABLED=true`
//! turns it on. With it off the loop still ticks for the census, scanning no
//! candidates and flipping nothing. The registered-node arm needs AWS
//! credentials, so the AWS SDK is initialized when either the give-up or the
//! census is on. Without EC2 access the lookup errors defer each candidate,
//! only the deleted-node-row arm can act, and the census reports registered
//! absent nodes as `unverifiable`.

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::metrics::cluster_reconciler::{self as metrics, Loop, LostStartedOutcome, OutcomeEvent};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::env_config;
use crate::orphaned_nodes::{InstanceLookup, InstanceLookupOutcome};
use crate::reconcile_queue_gc::detector::{
    DEFAULT_ABSENCE_GRACE, DIRECT_NODE_LOOKUP_TIMEOUT, KubeNodePresence,
};

pub mod store;

#[cfg(test)]
mod tests;

pub use store::LostStartedDbStore;

pub(crate) const DEFAULT_TICK: Duration = Duration::from_secs(300);
pub(crate) const DEFAULT_BATCH_SIZE: u32 = 200;
/// Cap on terminal flips per tick, so at most 300 an hour at the default tick.
/// Limits the rate of damage if the gone-node checks regressed and suddenly
/// reported every node gone.
pub(crate) const DEFAULT_MAX_LOST_PER_TICK: u32 = 25;
/// Cap on EC2 lookups the census may add to a tick. Nodes past it read as
/// `unverifiable` with `reason:lookup_budget` until a later tick.
pub(crate) const DEFAULT_MAX_CENSUS_LOOKUPS_PER_TICK: u32 = 25;
/// Server-side `statement_timeout` on each census read, so Postgres cancels a
/// slow one instead of letting it hold a connection and a snapshot.
pub(crate) const CENSUS_STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
/// Client-side backstop over one census read, for a stall the statement
/// timeout can't see (a pool acquire, a dead connection). Past it the read's
/// future is dropped and the census is skipped for the tick.
pub(crate) const CENSUS_READ_DEADLINE: Duration = Duration::from_secs(15);
/// How long the census keeps counting a deleted node's suspends and uploads.
/// The clock starts when this controller first sees the row gone, after
/// having seen it registered. For a node it never saw registered, such as one
/// deleted before a restart, it counts only suspends and upload heartbeats
/// from within the window. `target_node_id` is never cleared, so without a
/// bound every node that ever held a suspend would be checked every tick.
pub(crate) const DELETED_NODE_AT_REST_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// How long the census skips a deleted node it found holding nothing
/// stranded, at an unchanged resident count, before counting it again.
pub(crate) const DELETED_NODE_CLEAR_RECHECK: Duration = Duration::from_secs(6 * 60 * 60);

#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    /// Give-up gate. Off by default; the operator opts in with
    /// `SPACE_LOST_STARTED_SANDBOXES_ENABLED=true`.
    pub enabled: bool,
    /// Stranded-sandbox census gate, read-only. On by default;
    /// `SPACE_STRANDED_SANDBOX_CENSUS_ENABLED=false` turns it off.
    pub census_enabled: bool,
    pub max_census_lookups_per_tick: u32,
    pub tick: Duration,
    pub batch_size: u32,
    pub max_lost_per_tick: u32,
    /// How long a registered node's name must stay absent from the reflector
    /// before EC2 and the API server are asked about it.
    pub absence_grace: Duration,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            census_enabled: true,
            max_census_lookups_per_tick: DEFAULT_MAX_CENSUS_LOOKUPS_PER_TICK,
            tick: DEFAULT_TICK,
            batch_size: DEFAULT_BATCH_SIZE,
            max_lost_per_tick: DEFAULT_MAX_LOST_PER_TICK,
            absence_grace: DEFAULT_ABSENCE_GRACE,
        }
    }
}

impl ReconcilerConfig {
    pub fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let config = env_config::EnvConfig(env);
        let default = Self::default();
        Self {
            enabled: config.truthy_default("SPACE_LOST_STARTED_SANDBOXES_ENABLED", default.enabled),
            census_enabled: config.truthy_default(
                "SPACE_STRANDED_SANDBOX_CENSUS_ENABLED",
                default.census_enabled,
            ),
            ..default
        }
    }
}

/// The source node as the scan found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceNode {
    /// No `nodes` row has the sandbox's `active_node_id`.
    RowDeleted,
    /// A Kubernetes node row with its registered name, which is the EC2
    /// private DNS name on EKS, and the kube uid observed at scan time.
    Registered {
        k8s_node_name: String,
        k8s_node_uid: Option<String>,
    },
    /// The row exists but has no `node_k8s` name to look up.
    Unverifiable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostCandidate {
    pub sandbox_id: SandboxId,
    /// Generation of the active `recovery_failed` execution. The flip
    /// requires it unchanged, so a wake that re-armed the execution refuses.
    pub generation: i64,
    pub source_node_id: NodeId,
    pub source_node: SourceNode,
}

impl SourceNode {
    /// The `reason` a flip records for a source node it found gone.
    pub fn gone_reason(&self) -> &'static str {
        match self {
            Self::RowDeleted => "source_node_row_deleted",
            Self::Registered { .. } => "source_node_instance_terminated",
            Self::Unverifiable => "source_node_unverifiable",
        }
    }
}

/// How many non-terminal sandboxes a node outside any drain still holds, from
/// the census's first pass. A registered node's uid isn't read: the census
/// never acts on the verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeResidents {
    pub node_id: NodeId,
    pub source_node: SourceNode,
    pub residents: u64,
    /// `residents` less the suspends and uploads older than
    /// [`DELETED_NODE_AT_REST_WINDOW`].
    pub recent_residents: u64,
}

/// A suspect node's residents that lose state with it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StrandedCounts {
    /// Residents by `active_node_id` in a resident lifecycle that the node
    /// has not proven absent: the state lived on the node.
    pub running: u64,
    /// Local snapshots with no durable copy in object storage: `suspended`
    /// rows targeting the node and uploads from it, as the admin console
    /// counts them, plus `stopped` residents.
    pub at_rest_without_copy: u64,
}

/// The census's verdict on a node, the `verdict` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrandedVerdict {
    Gone,
    NotReady,
    Unverifiable,
}

impl StrandedVerdict {
    pub const ALL: [Self; 3] = [Self::Gone, Self::NotReady, Self::Unverifiable];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gone => "gone",
            Self::NotReady => "not_ready",
            Self::Unverifiable => "unverifiable",
        }
    }
}

/// One published `sandbox.stranded` series, kept so a series that stops
/// applying is published once more as 0.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StrandedSeries {
    node: String,
    verdict: StrandedVerdict,
    reason: &'static str,
    residency: &'static str,
}

pub trait LostStartedSink: Send + Sync + 'static {
    /// The census's first pass: per-node resident counts for every node
    /// outside a drain, deleted node rows included, ordered by node id.
    fn node_residents(
        &self,
    ) -> impl std::future::Future<Output = Result<Vec<NodeResidents>, sqlx::Error>> + Send;

    /// The census's second pass, batched over the suspect nodes. A node
    /// holding nothing stranded may be missing from the map.
    fn stranded_counts(
        &self,
        node_ids: &[NodeId],
    ) -> impl std::future::Future<Output = Result<HashMap<NodeId, StrandedCounts>, sqlx::Error>> + Send;

    /// Up to `limit` candidates with `sandboxes.id > after`, ordered by id.
    fn list_candidates(
        &self,
        limit: u32,
        after: Option<SandboxId>,
    ) -> impl std::future::Future<Output = Result<Vec<LostCandidate>, sqlx::Error>> + Send;

    /// Flip the candidate to `failed`, once the tick established its source
    /// node is gone, if every scan condition still holds and the node is still
    /// gone the way `candidate.source_node` describes: no row for
    /// [`SourceNode::RowDeleted`], or the scanned uid outside any drain for
    /// [`SourceNode::Registered`]. `Ok(false)` means a guard refused.
    fn mark_lost(
        &self,
        candidate: &LostCandidate,
    ) -> impl std::future::Future<Output = Result<bool, sqlx::Error>> + Send;
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TickReport {
    pub scanned: u32,
    pub marked_lost: u32,
    pub source_live: u32,
    pub unverifiable: u32,
    pub lookup_errors: u32,
    pub cas_lost: u32,
    pub rate_limited: u32,
    pub errors: u32,
    /// Census: nodes per verdict, and their stranded sandboxes.
    pub stranded_nodes: HashMap<StrandedVerdict, u32>,
    pub stranded_sandboxes: HashMap<StrandedVerdict, u64>,
    /// Set when a census read failed or ran past its deadline, so the census
    /// published nothing this tick.
    pub census_skipped: Option<CensusSkip>,
}

/// Why a tick's census published nothing, the `stage` and `reason` tags of
/// `sandbox.stranded.census_skipped`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CensusSkip {
    pub stage: CensusStage,
    pub reason: CensusSkipReason,
}

/// The census read that failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CensusStage {
    /// The first pass, [`LostStartedSink::node_residents`].
    Residents,
    /// The second pass, [`LostStartedSink::stranded_counts`].
    Counts,
}

impl CensusStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Residents => "residents",
            Self::Counts => "counts",
        }
    }
}

/// How a census read failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CensusSkipReason {
    /// Postgres cancelled it at [`CENSUS_STATEMENT_TIMEOUT`], or it ran past
    /// [`CENSUS_READ_DEADLINE`].
    Timeout,
    /// Any other error.
    Error,
}

impl CensusSkipReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }
}

/// Runs one census read under [`CENSUS_READ_DEADLINE`]. On failure logs it,
/// counts `sandbox.stranded.census_skipped`, records the skip on the
/// report and returns `None`; the caller then returns without publishing, and
/// the next tick tries again on its normal schedule.
async fn census_read<T>(
    stage: CensusStage,
    report: &mut TickReport,
    read: impl std::future::Future<Output = Result<T, sqlx::Error>>,
) -> Option<T> {
    let reason = match timeout(CENSUS_READ_DEADLINE, read).await {
        Ok(Ok(value)) => return Some(value),
        Ok(Err(err)) => {
            let reason = if pplx_space_postgres_pool::contention::is_query_canceled(&err) {
                CensusSkipReason::Timeout
            } else {
                CensusSkipReason::Error
            };
            tracing::warn!(
                stage = stage.as_str(),
                reason = reason.as_str(),
                error = %err,
                "lost_started_sandboxes: census read failed; census skipped this tick"
            );
            reason
        }
        Err(_) => {
            tracing::warn!(
                stage = stage.as_str(),
                deadline_secs = CENSUS_READ_DEADLINE.as_secs(),
                "lost_started_sandboxes: census read ran past its deadline; census skipped this tick"
            );
            CensusSkipReason::Timeout
        }
    };
    metrics::census_skipped(stage.as_str(), reason.as_str());
    report.census_skipped = Some(CensusSkip { stage, reason });
    None
}

/// Whether a candidate's source node is gone. Answers are cached per node
/// name for the tick: every stuck sandbox from one dead node shares one.
#[derive(Debug, Clone, Copy)]
enum CachedVerdict {
    Gone,
    Live,
    /// The node row has no Kubernetes name to check.
    Unverifiable,
    /// The kube Node reflector is cold or empty, so absence means nothing.
    MembershipUnknown,
    /// Absent from the reflector, but not yet for the absence grace.
    AbsenceSettling,
    InstanceLookupFailed,
    NodeLookupFailed,
}

pub struct Reconciler<S: LostStartedSink, L: InstanceLookup, P: KubeNodePresence> {
    config: ReconcilerConfig,
    sink: S,
    lookup: L,
    presence: P,
    scan_after: Option<SandboxId>,
    /// When each registered node name was first seen absent from the
    /// reflector. Cleared for names a tick's sample lists again, and entirely
    /// on a tick whose membership is unknown. Samples are a tick apart, so a
    /// Node that returns and leaves again between two of them isn't seen; the
    /// EC2, direct GET and uid checks still apply.
    absent_since: HashMap<String, tokio::time::Instant>,
    /// When each listed Node was first seen not ready. Same sampling and
    /// clearing rules as `absent_since`.
    not_ready_since: HashMap<String, tokio::time::Instant>,
    /// The `sandbox.stranded` series the last census published nonzero.
    published_stranded: HashSet<StrandedSeries>,
    /// Nodes the last census found registered and holding something, so the
    /// next one can tell that a missing row was deleted in between.
    census_registered: HashSet<NodeId>,
    /// When the census first found each such node's row deleted. Dropped once
    /// past [`DELETED_NODE_AT_REST_WINDOW`] or once the node holds nothing.
    census_row_gone_since: HashMap<NodeId, tokio::time::Instant>,
    /// The last node a census spent an EC2 lookup on, when the budget ran
    /// out. The next census starts after it, so every absent node gets
    /// judged in turn.
    census_lookup_after: Option<NodeId>,
    /// The last verdict a census settled for each absent registered node,
    /// other than `lookup_budget`. A node the budget defers keeps it, so
    /// rotating the lookups doesn't zero a node already judged gone.
    census_verdicts: HashMap<NodeId, (StrandedVerdict, &'static str)>,
    /// Deleted nodes a census found holding nothing stranded, with when and
    /// at what resident count. A deleted node gains no residents, so each is
    /// skipped until its count changes, it leaves the scan, or
    /// [`DELETED_NODE_CLEAR_RECHECK`] passes. The recheck catches a retention
    /// delete removing a ready copy, which changes no resident count.
    census_deleted_clear: HashMap<NodeId, (tokio::time::Instant, u64)>,
}

impl<S: LostStartedSink, L: InstanceLookup, P: KubeNodePresence> Reconciler<S, L, P> {
    pub fn new(config: ReconcilerConfig, sink: S, lookup: L, presence: P) -> Self {
        Self {
            config,
            sink,
            lookup,
            presence,
            scan_after: None,
            absent_since: HashMap::new(),
            not_ready_since: HashMap::new(),
            published_stranded: HashSet::new(),
            census_registered: HashSet::new(),
            census_row_gone_since: HashMap::new(),
            census_lookup_after: None,
            census_verdicts: HashMap::new(),
            census_deleted_clear: HashMap::new(),
        }
    }

    pub async fn tick(&mut self) -> TickReport {
        let mut report = TickReport::default();
        // With the give-up off the tick only runs the census.
        let candidates = if !self.config.enabled {
            Vec::new()
        } else {
            match self
                .sink
                .list_candidates(self.config.batch_size, self.scan_after)
                .await
            {
                Ok(rows) => {
                    // A short page ends the sweep; the next tick starts from
                    // the beginning. Advance before acting so a tick that
                    // rate-limits still moves forward.
                    self.scan_after = if rows.len() < self.config.batch_size as usize {
                        None
                    } else {
                        rows.last().map(|candidate| candidate.sandbox_id)
                    };
                    rows
                }
                Err(err) => {
                    // Keep the cursor, so the next tick retries this page
                    // rather than restarting the sweep. The census still runs.
                    tracing::warn!(error = %err, "lost_started_sandboxes: list_candidates failed");
                    Vec::new()
                }
            }
        };
        report.scanned = u32::try_from(candidates.len()).unwrap_or(u32::MAX);

        // One reflector snapshot per tick. An empty set fails closed like a
        // cold one: a real cluster always has nodes, so empty means the
        // reflector froze, not that every node left.
        let live_nodes = self
            .presence
            .live_node_names()
            .filter(|names| !names.is_empty());
        // Sampled with the membership, before any await, so the census judges
        // a node's readiness and its presence from the same reflector state.
        let not_ready = self.presence.not_ready_node_names();
        match &live_nodes {
            Some(names) => self.absent_since.retain(|name, _| !names.contains(name)),
            None => self.absent_since.clear(),
        }
        let mut absent_since = std::mem::take(&mut self.absent_since);
        let mut verdicts: HashMap<String, CachedVerdict> = HashMap::new();
        for candidate in candidates {
            // Checked before the lookup, so a capped tick spends no EC2 calls
            // on candidates it can't act on.
            if report.marked_lost >= self.config.max_lost_per_tick {
                report.rate_limited += 1;
                continue;
            }
            let verdict = self
                .source_verdict(
                    &candidate,
                    live_nodes.as_ref(),
                    &mut absent_since,
                    &mut verdicts,
                )
                .await;
            let (outcome, reason) = match verdict {
                CachedVerdict::Gone => match self.sink.mark_lost(&candidate).await {
                    Ok(true) => {
                        report.marked_lost += 1;
                        OutcomeEvent::lost_started_sandbox(
                            LostStartedOutcome::GaveUpSourceNodeGone,
                        )
                        .reason(candidate.source_node.gone_reason())
                        .sandbox_id(candidate.sandbox_id)
                        .generation(candidate.generation)
                        .node(candidate.source_node_id.to_string())
                        .warn();
                        continue;
                    }
                    Ok(false) => {
                        report.cas_lost += 1;
                        (LostStartedOutcome::CasLost, None)
                    }
                    Err(err) => {
                        report.errors += 1;
                        OutcomeEvent::lost_started_sandbox(LostStartedOutcome::Error)
                            .sandbox_id(candidate.sandbox_id)
                            .generation(candidate.generation)
                            .error(&err)
                            .warn();
                        continue;
                    }
                },
                CachedVerdict::Live => {
                    report.source_live += 1;
                    (LostStartedOutcome::Skipped, Some("source_node_live"))
                }
                CachedVerdict::Unverifiable => {
                    report.unverifiable += 1;
                    (
                        LostStartedOutcome::Deferred,
                        Some("source_node_unverifiable"),
                    )
                }
                CachedVerdict::AbsenceSettling => {
                    report.unverifiable += 1;
                    (LostStartedOutcome::Deferred, Some("kube_absence_settling"))
                }
                CachedVerdict::MembershipUnknown => {
                    report.unverifiable += 1;
                    (
                        LostStartedOutcome::Deferred,
                        Some("kube_membership_unknown"),
                    )
                }
                CachedVerdict::InstanceLookupFailed => {
                    report.lookup_errors += 1;
                    (LostStartedOutcome::Deferred, Some("instance_lookup_failed"))
                }
                CachedVerdict::NodeLookupFailed => {
                    report.lookup_errors += 1;
                    (
                        LostStartedOutcome::Deferred,
                        Some("kube_node_lookup_failed"),
                    )
                }
            };
            let mut event = OutcomeEvent::lost_started_sandbox(outcome)
                .sandbox_id(candidate.sandbox_id)
                .generation(candidate.generation)
                .node(candidate.source_node_id.to_string());
            if let Some(reason) = reason {
                event = event.reason(reason);
            }
            event.debug();
        }

        if self.config.census_enabled {
            self.census(
                live_nodes.as_ref(),
                not_ready,
                &mut absent_since,
                &mut verdicts,
                &mut report,
            )
            .await;
        }

        self.absent_since = absent_since;
        metrics::scanned(Loop::LostStartedSandboxes, u64::from(report.scanned));
        report
    }

    /// Count the sandboxes pinned to nodes that are gone, not ready or
    /// unverifiable, and publish them. Read-only: it never calls the sink's
    /// flip, so it is safe with the give-up disabled. Shares the tick's
    /// reflector sample, absence clock and per-node verdicts with the
    /// give-up, so both always agree on a node.
    async fn census(
        &mut self,
        live_nodes: Option<&HashSet<String>>,
        not_ready: Option<HashSet<String>>,
        absent_since: &mut HashMap<String, tokio::time::Instant>,
        verdicts: &mut HashMap<String, CachedVerdict>,
        report: &mut TickReport,
    ) {
        // A cold or empty reflector says nothing about which nodes left.
        // Publish nothing rather than a misleading 0; the gaps are visible.
        let Some(live_nodes) = live_nodes else {
            self.not_ready_since.clear();
            tracing::debug!("lost_started_sandboxes: census skipped; node membership unknown");
            return;
        };
        match &not_ready {
            Some(names) => self.not_ready_since.retain(|name, _| names.contains(name)),
            None => self.not_ready_since.clear(),
        }
        let Some(mut nodes) =
            census_read(CensusStage::Residents, report, self.sink.node_residents()).await
        else {
            return;
        };
        // Resume after the node the last census stopped at, so a lookup
        // budget smaller than the absent nodes still reaches all of them.
        nodes.sort_by_key(|node| node.node_id);
        if let Some(after) = self.census_lookup_after {
            let split = nodes.partition_point(|node| node.node_id <= after);
            nodes.rotate_left(split);
        }

        let now = tokio::time::Instant::now();
        let mut registered = HashSet::new();
        let mut row_gone_since = HashMap::new();
        let mut lookups_left = self.config.max_census_lookups_per_tick;
        let mut last_lookup = None;
        let mut budget_spent = false;
        let mut settled_verdicts = HashMap::new();
        let mut suspects = Vec::new();
        let mut deleted_clear = HashMap::new();
        let mut deleted_suspects = HashMap::new();
        for node in nodes {
            let residents = match &node.source_node {
                SourceNode::RowDeleted => {
                    let since = self
                        .census_row_gone_since
                        .get(&node.node_id)
                        .copied()
                        .or_else(|| {
                            self.census_registered
                                .contains(&node.node_id)
                                .then_some(now)
                        })
                        .filter(|since| {
                            now.saturating_duration_since(*since) < DELETED_NODE_AT_REST_WINDOW
                        });
                    match since {
                        Some(since) => {
                            row_gone_since.insert(node.node_id, since);
                            node.residents
                        }
                        None => node.recent_residents,
                    }
                }
                SourceNode::Registered { .. } | SourceNode::Unverifiable => {
                    registered.insert(node.node_id);
                    node.residents
                }
            };
            if residents == 0 {
                continue;
            }
            if matches!(node.source_node, SourceNode::RowDeleted) {
                if let Some(&(since, count)) = self.census_deleted_clear.get(&node.node_id)
                    && count == residents
                    && now.saturating_duration_since(since) < DELETED_NODE_CLEAR_RECHECK
                {
                    deleted_clear.insert(node.node_id, (since, count));
                    continue;
                }
                deleted_suspects.insert(node.node_id, residents);
            }
            let (verdict, reason, tag_node) = match &node.source_node {
                SourceNode::RowDeleted => (
                    StrandedVerdict::Gone,
                    node.source_node.gone_reason(),
                    node.node_id.to_string(),
                ),
                SourceNode::Unverifiable => (
                    StrandedVerdict::Unverifiable,
                    "source_node_unverifiable",
                    node.node_id.to_string(),
                ),
                SourceNode::Registered { k8s_node_name, .. } => {
                    let budget_before = lookups_left;
                    let judged = self
                        .census_registered_verdict(
                            k8s_node_name,
                            live_nodes,
                            not_ready.as_ref(),
                            absent_since,
                            verdicts,
                            &mut lookups_left,
                        )
                        .await;
                    if lookups_left < budget_before {
                        last_lookup = Some(node.node_id);
                    }
                    let Some(mut judged) = judged else {
                        continue;
                    };
                    if judged.1 == "lookup_budget" {
                        budget_spent = true;
                        if let Some(last) = self.census_verdicts.get(&node.node_id) {
                            judged = *last;
                        }
                    }
                    if judged.1 != "lookup_budget" {
                        settled_verdicts.insert(node.node_id, judged);
                    }
                    (judged.0, judged.1, k8s_node_name.clone())
                }
            };
            suspects.push((node.node_id, verdict, reason, tag_node));
        }
        self.census_registered = registered;
        self.census_row_gone_since = row_gone_since;
        self.census_lookup_after = if budget_spent { last_lookup } else { None };
        self.census_verdicts = settled_verdicts;
        self.census_deleted_clear = deleted_clear;

        let suspect_ids: Vec<NodeId> = suspects.iter().map(|suspect| suspect.0).collect();
        let stranded_by_node = if suspect_ids.is_empty() {
            HashMap::new()
        } else {
            // Keep the last published series rather than zero them on a read
            // error; the skip counter and the missing node gauges show the gap.
            let read = self.sink.stranded_counts(&suspect_ids);
            match census_read(CensusStage::Counts, report, read).await {
                Some(counts) => counts,
                None => return,
            }
        };

        let mut published = HashSet::new();
        for (node_id, verdict, reason, tag_node) in suspects {
            let counts = stranded_by_node.get(&node_id).copied().unwrap_or_default();
            let stranded = counts.running + counts.at_rest_without_copy;
            if stranded == 0 {
                if let Some(&residents) = deleted_suspects.get(&node_id) {
                    self.census_deleted_clear.insert(node_id, (now, residents));
                }
                continue;
            }
            *report.stranded_nodes.entry(verdict).or_default() += 1;
            *report.stranded_sandboxes.entry(verdict).or_default() += stranded;
            for (residency, count) in [
                ("running", counts.running),
                ("at_rest", counts.at_rest_without_copy),
            ] {
                if count == 0 {
                    continue;
                }
                let series = StrandedSeries {
                    node: tag_node.clone(),
                    verdict,
                    reason,
                    residency,
                };
                metrics::stranded_sandboxes(
                    &series.node,
                    verdict.as_str(),
                    reason,
                    residency,
                    count,
                );
                published.insert(series);
            }
            if verdict == StrandedVerdict::Gone {
                tracing::warn!(
                    node_id = %node_id,
                    node = %tag_node,
                    reason,
                    running = counts.running,
                    at_rest_without_copy = counts.at_rest_without_copy,
                    "lost_started_sandboxes: sandboxes stranded on a gone node"
                );
            }
        }
        for stale in self.published_stranded.difference(&published) {
            metrics::stranded_sandboxes(
                &stale.node,
                stale.verdict.as_str(),
                stale.reason,
                stale.residency,
                0,
            );
        }
        self.published_stranded = published;
        for verdict in StrandedVerdict::ALL {
            metrics::stranded_nodes(
                verdict.as_str(),
                u64::from(report.stranded_nodes.get(&verdict).copied().unwrap_or(0)),
            );
        }
    }

    /// The census verdict for a registered node, or `None` when it is live
    /// and ready. Listed nodes cost no lookup; an absent one past the grace
    /// spends one unit of the census lookup budget unless the give-up
    /// already judged it this tick.
    async fn census_registered_verdict(
        &mut self,
        k8s_node_name: &str,
        live_nodes: &HashSet<String>,
        not_ready: Option<&HashSet<String>>,
        absent_since: &mut HashMap<String, tokio::time::Instant>,
        verdicts: &mut HashMap<String, CachedVerdict>,
        lookups_left: &mut u32,
    ) -> Option<(StrandedVerdict, &'static str)> {
        if live_nodes.contains(k8s_node_name) {
            if !not_ready.is_some_and(|names| names.contains(k8s_node_name)) {
                return None;
            }
            let first = *self
                .not_ready_since
                .entry(k8s_node_name.to_string())
                .or_insert_with(tokio::time::Instant::now);
            return (first.elapsed() >= self.config.absence_grace)
                .then_some((StrandedVerdict::NotReady, "kube_node_not_ready"));
        }
        let verdict = match verdicts.get(k8s_node_name) {
            Some(verdict) => *verdict,
            None => {
                // Whether `registered_node_verdict` would stop at the grace
                // without an EC2 call; a first sighting starts the clock.
                let settling = absent_since
                    .get(k8s_node_name)
                    .map_or(!self.config.absence_grace.is_zero(), |first| {
                        first.elapsed() < self.config.absence_grace
                    });
                if !settling {
                    if *lookups_left == 0 {
                        return Some((StrandedVerdict::Unverifiable, "lookup_budget"));
                    }
                    *lookups_left -= 1;
                }
                let verdict = self
                    .registered_node_verdict(k8s_node_name, Some(live_nodes), absent_since)
                    .await;
                verdicts.insert(k8s_node_name.to_string(), verdict);
                verdict
            }
        };
        match verdict {
            CachedVerdict::Gone => Some((StrandedVerdict::Gone, "source_node_instance_terminated")),
            CachedVerdict::Live => None,
            CachedVerdict::Unverifiable => {
                Some((StrandedVerdict::Unverifiable, "source_node_unverifiable"))
            }
            CachedVerdict::MembershipUnknown => {
                Some((StrandedVerdict::Unverifiable, "kube_membership_unknown"))
            }
            CachedVerdict::AbsenceSettling => {
                Some((StrandedVerdict::Unverifiable, "kube_absence_settling"))
            }
            CachedVerdict::InstanceLookupFailed => {
                Some((StrandedVerdict::Unverifiable, "instance_lookup_failed"))
            }
            CachedVerdict::NodeLookupFailed => {
                Some((StrandedVerdict::Unverifiable, "kube_node_lookup_failed"))
            }
        }
    }

    /// Whether the candidate's source node is gone. A registered node is gone
    /// only when the reflector, EC2 and a direct Node GET all agree; the
    /// first one that says otherwise decides, so a node the reflector still
    /// lists costs no EC2 call.
    async fn source_verdict(
        &self,
        candidate: &LostCandidate,
        live_nodes: Option<&HashSet<String>>,
        absent_since: &mut HashMap<String, tokio::time::Instant>,
        verdicts: &mut HashMap<String, CachedVerdict>,
    ) -> CachedVerdict {
        let k8s_node_name = match &candidate.source_node {
            SourceNode::RowDeleted => return CachedVerdict::Gone,
            SourceNode::Unverifiable => return CachedVerdict::Unverifiable,
            SourceNode::Registered { k8s_node_name, .. } => k8s_node_name,
        };
        if let Some(verdict) = verdicts.get(k8s_node_name) {
            return *verdict;
        }
        let verdict = self
            .registered_node_verdict(k8s_node_name, live_nodes, absent_since)
            .await;
        verdicts.insert(k8s_node_name.clone(), verdict);
        verdict
    }

    async fn registered_node_verdict(
        &self,
        k8s_node_name: &str,
        live_nodes: Option<&HashSet<String>>,
        absent_since: &mut HashMap<String, tokio::time::Instant>,
    ) -> CachedVerdict {
        let Some(live_nodes) = live_nodes else {
            return CachedVerdict::MembershipUnknown;
        };
        if live_nodes.contains(k8s_node_name) {
            return CachedVerdict::Live;
        }
        let first_absent = *absent_since
            .entry(k8s_node_name.to_string())
            .or_insert_with(tokio::time::Instant::now);
        if first_absent.elapsed() < self.config.absence_grace {
            return CachedVerdict::AbsenceSettling;
        }
        // Bounded like the direct GET below, so one slow EC2 call can't hold
        // the whole tick.
        match timeout(
            DIRECT_NODE_LOOKUP_TIMEOUT,
            self.lookup.lookup_by_private_dns(k8s_node_name.to_string()),
        )
        .await
        {
            Ok(Ok(InstanceLookupOutcome::Gone)) => {}
            Ok(Ok(InstanceLookupOutcome::Live { .. })) => return CachedVerdict::Live,
            Ok(Err(err)) => {
                tracing::warn!(
                    k8s_node_name,
                    error = %err,
                    "lost_started_sandboxes: ec2 lookup failed; deferring its sandboxes"
                );
                return CachedVerdict::InstanceLookupFailed;
            }
            Err(_) => {
                tracing::warn!(
                    k8s_node_name,
                    timeout_secs = DIRECT_NODE_LOOKUP_TIMEOUT.as_secs(),
                    "lost_started_sandboxes: ec2 lookup timed out; deferring its sandboxes"
                );
                return CachedVerdict::InstanceLookupFailed;
            }
        }
        // The reflector can lag; only the API server's NotFound confirms it.
        match timeout(
            DIRECT_NODE_LOOKUP_TIMEOUT,
            self.presence.node_exists(k8s_node_name.to_string()),
        )
        .await
        {
            Ok(Ok(false)) => CachedVerdict::Gone,
            Ok(Ok(true)) => CachedVerdict::Live,
            Ok(Err(err)) => {
                tracing::warn!(
                    k8s_node_name,
                    error = %err,
                    "lost_started_sandboxes: direct node lookup failed; deferring its sandboxes"
                );
                CachedVerdict::NodeLookupFailed
            }
            Err(_) => {
                tracing::warn!(
                    k8s_node_name,
                    timeout_secs = DIRECT_NODE_LOOKUP_TIMEOUT.as_secs(),
                    "lost_started_sandboxes: direct node lookup timed out; deferring its sandboxes"
                );
                CachedVerdict::NodeLookupFailed
            }
        }
    }
}

/// Drive the loop until `shutdown_token` fires. A disabled config waits on
/// the token without ticking.
pub async fn run<S: LostStartedSink, L: InstanceLookup, P: KubeNodePresence>(
    config: ReconcilerConfig,
    sink: S,
    lookup: L,
    presence: P,
    shutdown_token: CancellationToken,
) {
    if !config.enabled && !config.census_enabled {
        tracing::info!(
            "lost_started_sandboxes and the stranded-sandbox census are disabled; \
             waiting for shutdown"
        );
        shutdown_token.cancelled().await;
        return;
    }

    tracing::info!(
        give_up_enabled = config.enabled,
        census_enabled = config.census_enabled,
        tick_secs = config.tick.as_secs(),
        batch_size = config.batch_size,
        max_lost_per_tick = config.max_lost_per_tick,
        "starting lost_started_sandboxes"
    );
    let tick = config.tick;
    let mut reconciler = Reconciler::new(config, sink, lookup, presence);
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick so node sync settles after a restart.
    interval.tick().await;
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let started = Instant::now();
                // A tick of slow lookups can outlast the leader lease. Stop
                // mid-tick on cancellation. Dropping the tick drops any open
                // flip transaction, which rolls back; a flip whose commit was
                // already sent may still land, without its events.
                let report = tokio::select! {
                    report = reconciler.tick() => report,
                    _ = shutdown_token.cancelled() => {
                        tracing::info!("lost_started_sandboxes stopping mid-tick");
                        return;
                    }
                };
                tracing::info!(
                    scanned = report.scanned,
                    marked_lost = report.marked_lost,
                    source_live = report.source_live,
                    unverifiable = report.unverifiable,
                    lookup_errors = report.lookup_errors,
                    cas_lost = report.cas_lost,
                    rate_limited = report.rate_limited,
                    errors = report.errors,
                    stranded_gone_nodes = report
                        .stranded_nodes
                        .get(&StrandedVerdict::Gone)
                        .copied()
                        .unwrap_or(0),
                    stranded_gone_sandboxes = report
                        .stranded_sandboxes
                        .get(&StrandedVerdict::Gone)
                        .copied()
                        .unwrap_or(0),
                    "lost_started_sandboxes tick complete"
                );
                metrics::loop_latency(Loop::LostStartedSandboxes, started);
            }
            _ = shutdown_token.cancelled() => {
                tracing::info!("lost_started_sandboxes stopping");
                return;
            }
        }
    }
}
