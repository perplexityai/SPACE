//! Which local sandboxes the cluster has deleted may be evicted, and how fast: the per-sync budget,
//! backoff and candidate selection. The eviction loop itself runs in the sandbox desired-state
//! facet.

use super::*;

/// Cap on successful cluster-deleted evictions per sync tick.
/// Bounds both the teardown work added to one facet pass and the blast
/// radius of a bad cluster answer; the backlog drains across syncs.
pub(super) const CLUSTER_DELETED_EVICTS_PER_SYNC: usize = 25;

/// Cap requests, not successful replies: a timed-out request can proceed detached.
const CLUSTER_DELETED_RESIDENT_REQUESTS_PER_SYNC: usize = 5;

#[derive(Default)]
pub(super) struct ClusterDeletedEvictBudget {
    evicted: u64,
    resident_requests: usize,
    widening_unavailable: bool,
}

impl ClusterDeletedEvictBudget {
    pub(super) fn evicted(&self) -> u64 {
        self.evicted
    }

    pub(super) fn success_cap_reached(&self) -> bool {
        self.evicted >= CLUSTER_DELETED_EVICTS_PER_SYNC as u64
    }

    pub(super) fn admit_request(&mut self, widened: bool, resident: bool) -> bool {
        if (widened && self.widening_unavailable)
            || (resident && self.resident_requests >= CLUSTER_DELETED_RESIDENT_REQUESTS_PER_SYNC)
        {
            return false;
        }
        if resident {
            self.resident_requests += 1;
        }
        true
    }

    pub(super) fn record_success(&mut self) {
        self.evicted += 1;
    }

    /// Returns whether this refusal means the manager cannot accept the new path.
    pub(super) fn record_refusal(&mut self, status: &tonic::Status) -> bool {
        let unavailable = status.code() == Code::Unimplemented
            || status.metadata().contains_key(
                pplx_space_sbx_mgr_client::IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA,
            );
        self.widening_unavailable |= unavailable;
        unavailable
    }
}

/// How many candidates one sync may examine while filling the eviction
/// cap. Wider than the cap so rows that defer within one sync cannot
/// monopolize the window; the per-candidate backoff below handles rows
/// that keep deferring across syncs.
pub(super) const CLUSTER_DELETED_CANDIDATE_WINDOW: usize = 100;

/// Per-candidate retry backoff: a candidate that deferred or failed is
/// skipped by selection for this long, mirroring the disk-pressure
/// eviction loop's candidate backoff, so a permanently-deferring oldest
/// prefix (e.g. malformed `updated_at` rows) rotates out of the window
/// instead of starving the drainable backlog sorted behind it. Process
/// lifetime, in-memory: a node-ctl restart merely retries earlier.
pub(super) const CLUSTER_DELETED_EVICT_BACKOFF: std::time::Duration =
    std::time::Duration::from_secs(30 * 60);

/// What one refused `EvictClusterDeletedSandbox` means for the per-id retry
/// schedule (a successful claim needs no schedule: the teardown runs
/// detached). Pure so the routing is testable without a live sbx-manager.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ClusterDeletedEvictDisposition {
    /// Retry on the very next sync, no back-off: sbx-manager found a
    /// restore staging pull live on the row at claim time (`Aborted`),
    /// which ends on the pull's own timescale.
    RetryNextSync,
    /// Skip the id for this long, then retry. Not an element failure.
    Deferred(std::time::Duration),
    /// The eviction failed outright; back off and report an element error.
    Failed(std::time::Duration),
}

/// Route a refused eviction RPC. `NotFound` (the local row vanished),
/// `FailedPrecondition` (row transitioned / inside the quiescence window /
/// refused as local-provenance or pool), `Unimplemented` (rollout skew),
/// `Unavailable` (sbx-manager draining) and `DeadlineExceeded` (teardown
/// still running detached) all defer. A refusal that carries a retry
/// horizon — sbx-manager's quiescence refusal says how long the window has
/// left — defers exactly that long plus one sync of slack, so a fresh
/// cluster-deleted row is reclaimed at quiescence end (~11 min after the
/// delete) instead of after the flat 30 min back-off that stays in place
/// for refusals with no horizon. Everything else is a failure.
///
/// The slack added to a horizon is `sync_interval`, node-ctl's configured
/// poll, so the retry waits for the window's end plus one poll: it lands on
/// the first sync after that, normally the second sync after the window ends,
/// never on one racing the end itself. Sized to the configured poll rather
/// than the 60 s default, so a node polling every 20 s retries a refused
/// eviction 20-40 s after the window ends instead of 60-80 s.
pub(super) fn cluster_deleted_evict_refusal_disposition(
    status: &tonic::Status,
    sync_interval: std::time::Duration,
) -> ClusterDeletedEvictDisposition {
    match status.code() {
        Code::Aborted => ClusterDeletedEvictDisposition::RetryNextSync,
        Code::NotFound
        | Code::FailedPrecondition
        | Code::Unimplemented
        | Code::Unavailable
        | Code::DeadlineExceeded => ClusterDeletedEvictDisposition::Deferred(
            pplx_space_common_grpc::retry_after(status)
                .map(|horizon| horizon.saturating_add(sync_interval))
                .map_or(CLUSTER_DELETED_EVICT_BACKOFF, |until| {
                    until.min(CLUSTER_DELETED_EVICT_BACKOFF)
                }),
        ),
        _ => ClusterDeletedEvictDisposition::Failed(CLUSTER_DELETED_EVICT_BACKOFF),
    }
}

pub(super) static CLUSTER_DELETED_EVICT_BACKOFF_UNTIL: std::sync::LazyLock<
    dashmap::DashMap<String, std::time::Instant>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// Separate backoff map for `irrelevant_sandboxes` so deferrals on one list
/// never interfere with the other.
pub(super) static IRRELEVANT_SANDBOX_EVICT_BACKOFF_UNTIL: std::sync::LazyLock<
    dashmap::DashMap<String, std::time::Instant>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// Separate candidate window for `irrelevant_sandboxes` so absent-list
/// candidates and irrelevant-list candidates never starve each other.
pub(super) const IRRELEVANT_SANDBOX_CANDIDATE_WINDOW: usize = 100;

/// Build `local_sandbox_facts` for `GetNodeSandboxDesiredStateRequest` from
/// the node's local sandbox states. Only platform-owned, non-pool rows in
/// `Created`, unmarked `Restoring`, or `Started`/`Paused` with a positive
/// execution generation are reported; `Suspended` is never reported.
pub(super) fn build_local_sandbox_facts(
    local_states: &BTreeMap<String, SandboxInfo>,
) -> Vec<NodeLocalSandboxFact> {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    local_states
        .iter()
        .filter_map(|(sandbox_id, state)| {
            if state.pool_template.is_some() {
                return None;
            }
            let is_platform = state
                .owner
                .as_deref()
                .and_then(|owner| SandboxOwner::parse(owner).ok())
                .is_some_and(|owner| owner.is_platform_user());
            if !is_platform {
                return None;
            }
            match state
                .observed_status()
                .ok()
                .and_then(|status| status.unowned())
            {
                Some(SandboxLifecycleState::Created) => Some(NodeLocalSandboxFact {
                    sandbox_id: sandbox_id.clone(),
                    lifecycle: NodeLocalSandboxLifecycle::Created as i32,
                    execution_generation: None,
                }),
                Some(SandboxLifecycleState::Restoring)
                    if state.current_local_artifact_id.is_none()
                        && !state
                            .failure_reason
                            .as_deref()
                            .is_some_and(|reason| !reason.trim().is_empty()) =>
                {
                    Some(NodeLocalSandboxFact {
                        sandbox_id: sandbox_id.clone(),
                        lifecycle: NodeLocalSandboxLifecycle::Restoring as i32,
                        execution_generation: None,
                    })
                }
                Some(SandboxLifecycleState::Started) => {
                    let generation = state.execution_generation.filter(|g| *g > 0)?;
                    Some(NodeLocalSandboxFact {
                        sandbox_id: sandbox_id.clone(),
                        lifecycle: NodeLocalSandboxLifecycle::Started as i32,
                        execution_generation: Some(generation),
                    })
                }
                Some(SandboxLifecycleState::Paused) => {
                    let generation = state.execution_generation.filter(|g| *g > 0)?;
                    Some(NodeLocalSandboxFact {
                        sandbox_id: sandbox_id.clone(),
                        lifecycle: NodeLocalSandboxLifecycle::Paused as i32,
                        execution_generation: Some(generation),
                    })
                }
                _ => None,
            }
        })
        .collect()
}

/// Evaluate the shared resident-runtime suppression ceiling (`max(10, half)`)
/// across both cluster-deleted resident candidates and superseded-execution
/// resident candidates.
pub(super) fn resident_eviction_suppression(
    deleted_sandbox_ids: &[String],
    irrelevant_sandboxes: &[IrrelevantSandbox],
    local_states: &BTreeMap<String, SandboxInfo>,
    irrelevant_local_sandbox_eviction_enabled: bool,
) -> Option<ResidentEvictionSuppression> {
    if !irrelevant_local_sandbox_eviction_enabled {
        return None;
    }
    let resident_total = local_states
        .values()
        .filter(|state| is_resident(state))
        .count();
    let mut resident_candidate_ids = BTreeSet::new();
    for sandbox_id in deleted_sandbox_ids {
        if let Some(state) = local_states.get(sandbox_id)
            && is_resident(state)
            && local_row_is_cluster_deleted_reclaimable(state, true)
            && state.pool_template.is_none()
            && state
                .owner
                .as_deref()
                .and_then(|owner| SandboxOwner::parse(owner).ok())
                .is_some_and(|owner| owner.is_platform_user())
        {
            resident_candidate_ids.insert(sandbox_id.as_str());
        }
    }
    for entry in irrelevant_sandboxes {
        if entry.reason == IrrelevantSandboxReason::ExecutionSuperseded as i32
            && let Some(state) = local_states.get(&entry.sandbox_id)
            && is_resident(state)
            && state.pool_template.is_none()
            && state
                .owner
                .as_deref()
                .and_then(|owner| SandboxOwner::parse(owner).ok())
                .is_some_and(|owner| owner.is_platform_user())
        {
            resident_candidate_ids.insert(entry.sandbox_id.as_str());
        }
    }
    let resident_candidates = resident_candidate_ids.len();
    let threshold = 10.max(resident_total / 2);
    (resident_candidates >= threshold).then_some(ResidentEvictionSuppression {
        resident_candidates,
        resident_total,
        threshold,
    })
}

/// Select `irrelevant_sandboxes` candidates on a window separate from
/// `deleted_sandbox_ids`, prioritizing `NOT_PLACED_HERE_NEVER_RAN` ahead of
/// `EXECUTION_SUPERSEDED` and respecting `suppress_residents`.
pub(super) fn select_irrelevant_sandbox_evict_candidates<'a>(
    irrelevant_sandboxes: &'a [IrrelevantSandbox],
    local_states: &BTreeMap<String, SandboxInfo>,
    window: usize,
    suppress_residents: bool,
    is_backed_off: impl Fn(&str) -> bool,
) -> Vec<&'a IrrelevantSandbox> {
    let mut seen = BTreeSet::new();
    let mut candidates = irrelevant_sandboxes
        .iter()
        .filter(|entry| {
            if !seen.insert(entry.sandbox_id.as_str()) || is_backed_off(&entry.sandbox_id) {
                return false;
            }
            let Some(state) = local_states.get(&entry.sandbox_id) else {
                return false;
            };
            if state.pool_template.is_some()
                || !state
                    .owner
                    .as_deref()
                    .and_then(|owner| SandboxOwner::parse(owner).ok())
                    .is_some_and(|owner| owner.is_platform_user())
            {
                return false;
            }
            if suppress_residents && is_resident(state) {
                return false;
            }
            match IrrelevantSandboxReason::try_from(entry.reason).ok() {
                Some(IrrelevantSandboxReason::NotPlacedHereNeverRan) => !is_resident(state),
                Some(IrrelevantSandboxReason::ExecutionSuperseded) => {
                    is_resident(state) && entry.execution_generation.is_some_and(|g| g > 0)
                }
                _ => false,
            }
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable_by_key(|entry| {
        (
            entry.reason != IrrelevantSandboxReason::NotPlacedHereNeverRan as i32,
            entry.sandbox_id.as_str(),
        )
    });
    candidates.truncate(window);
    candidates
}

/// Wall-clock budget for the eviction pass inside one facet sync. The
/// whole inbound facet races a 30s cancel-by-drop timeout in the work
/// loop; stopping well inside it leaves room for the desired-state applies
/// that share the tick and carries the remainder to the next sync.
pub(super) const CLUSTER_DELETED_EVICT_SYNC_BUDGET: std::time::Duration =
    std::time::Duration::from_secs(15);

/// Per-eviction RPC deadline. The teardown is detached server-side, so
/// this bounds slot occupancy, not the teardown itself.
pub(super) const CLUSTER_DELETED_EVICT_RPC_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Offer only non-pool platform sandboxes the control plane reports absent.
/// The manager rechecks the observed lifecycle, owner, age and local locks
/// before claiming a row; it relies on the report for cluster absence.
/// Try the original eligible shapes first, then the opt-in shapes, oldest
/// UUIDv7 first within each group.
pub(super) fn select_cluster_deleted_evict_candidates<'a>(
    deleted_sandbox_ids: &'a [String],
    local_states: &BTreeMap<String, SandboxInfo>,
    window: usize,
    irrelevant_local_sandbox_eviction_enabled: bool,
    is_backed_off: impl Fn(&str) -> bool,
) -> (Vec<&'a str>, Option<ResidentEvictionSuppression>) {
    let mut candidates = deleted_sandbox_ids
        .iter()
        .filter(|sandbox_id| {
            local_states.get(*sandbox_id).is_some_and(|state| {
                local_row_is_cluster_deleted_reclaimable(
                    state,
                    irrelevant_local_sandbox_eviction_enabled,
                ) && is_cluster_owned(state)
            })
        })
        .map(String::as_str)
        .collect::<Vec<_>>();
    candidates.sort_unstable();
    candidates.dedup();
    // Decide before per-id backoff and the window: neither should make an
    // implausible absent report look safe on the next sync. This is separate
    // from the control plane's ceiling on all absent IDs.
    let suppression = if irrelevant_local_sandbox_eviction_enabled {
        let resident_total = local_states
            .values()
            .filter(|state| is_resident(state) && is_cluster_owned(state))
            .count();
        let resident_candidates = candidates
            .iter()
            .filter(|id| is_resident(&local_states[**id]))
            .count();
        let threshold = 10.max(resident_total / 2);
        (resident_candidates >= threshold).then_some(ResidentEvictionSuppression {
            resident_candidates,
            resident_total,
            threshold,
        })
    } else {
        None
    };
    candidates.retain(|id| {
        !is_backed_off(id) && (suppression.is_none() || !is_resident(&local_states[*id]))
    });
    // Keep shipped cleanup ahead of opted-in shapes, even against an old
    // sbx-manager that does not know the disabled refusal signal.
    candidates.sort_unstable_by_key(|id| {
        (
            !local_row_is_cluster_deleted_reclaimable(&local_states[*id], false),
            *id,
        )
    });
    candidates.truncate(window);
    (candidates, suppression)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ResidentEvictionSuppression {
    pub(super) resident_candidates: usize,
    pub(super) resident_total: usize,
    pub(super) threshold: usize,
}

fn is_cluster_owned(state: &SandboxInfo) -> bool {
    state.pool_template.is_none()
        && state
            .owner
            .as_deref()
            .and_then(|owner| SandboxOwner::parse(owner).ok())
            .is_some_and(|owner| owner.is_platform_user())
}

pub(super) fn is_resident(state: &SandboxInfo) -> bool {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::{Paused, Started, Stopping};
    matches!(
        state
            .observed_status()
            .ok()
            .and_then(|status| status.unowned()),
        Some(Started | Paused | Stopping)
    )
}

/// The original row shapes a cluster-deleted report may reclaim: a
/// stopped rootfs, a suspended wake-cache copy, a failed cross-node restore's retained
/// `restoring` row (identified by any persisted `failure_reason`; a
/// whitespace-only reason is treated as no marker, matching sbx-manager),
/// or a `suspending` row whose teardown suspend had its durable backup
/// permanently refused, or a quarantined row retained for a deleted sandbox.
///
/// The opt-in also offers additional states. The manager requires the
/// relevant operation window to have expired before claiming those rows.
pub(super) fn local_row_is_cluster_deleted_reclaimable(
    state: &SandboxInfo,
    irrelevant_local_sandbox_eviction_enabled: bool,
) -> bool {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    match state
        .observed_status()
        .ok()
        .and_then(|status| status.unowned())
    {
        Some(
            SandboxLifecycleState::Stopped
            | SandboxLifecycleState::Suspended
            | SandboxLifecycleState::Quarantined,
        ) => true,
        Some(
            SandboxLifecycleState::Created
            | SandboxLifecycleState::Stopping
            | SandboxLifecycleState::Started
            | SandboxLifecycleState::Paused
            | SandboxLifecycleState::Failed,
        ) => irrelevant_local_sandbox_eviction_enabled,
        Some(SandboxLifecycleState::Restoring) => {
            irrelevant_local_sandbox_eviction_enabled
                || state
                    .failure_reason
                    .as_deref()
                    .is_some_and(|reason| !reason.trim().is_empty())
        }
        Some(SandboxLifecycleState::Suspending) => {
            state.failure_reason.as_deref()
                == Some(
                    pplx_space_sbx_mgr_client::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON,
                )
        }
        _ => false,
    }
}
