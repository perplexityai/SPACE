//! Substrate-aware worker twin-metadata readiness checks.
//!
//! On Direct, every non-deleted worker row in `nodes` is checked directly via
//! [`pplx_space_runtime_upgrade_campaign_store::workers_not_reading_twins`].
//!
//! On Kubernetes, historical `nodes` rows can remain non-deleted after their
//! underlying Kubernetes `Node` disappears outside drain. `kube-scheduler`
//! can't place pods on a deleted `Node`, so [`TwinWorkerReader`] checks
//! Kubernetes presence reflector-first and fails closed:
//!
//! 1. Cold reflector (`live_node_names() == None`) holds without querying the
//!    API server.
//! 2. Workers in `live_node_names()` are `Live` with zero API-server calls.
//! 3. Workers without `node_k8s.k8s_node_name` are `Unknown` and hold.
//! 4. Distinct reflector-absent `k8s_node_name`s are checked concurrently via
//!    bounded `GET /api/v1/nodes/{name}` (`kube_node_exists`) within an overall
//!    pass deadline: only `404` (`Ok(false)`) is ignored (`ConfirmedGone`),
//!    while `Ok(true)`, errors, and timeouts fail closed. Concurrent lookups
//!    for the same `k8s_node_name` coalesce across clones of a
//!    [`TwinWorkerReader`], and `ConfirmedGone` verdicts are cached per
//!    `(node_id, k8s_node_name, non-empty k8s_node_uid)` and pruned whenever a
//!    row leaves `statuses`, rotates UID, or reappears in `live_node_names()`.
//!    Pre-probed absence verdicts remain fenced by
//!    `(node_id, k8s_node_name, k8s_node_uid)` so a recreated `Node` registered
//!    before an in-transaction re-read holds.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_runtime_upgrade_campaign_store::{
    self as store, KubernetesWorkerPresence, TwinReaders, WorkerTwinStatus,
};
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, timeout, timeout_at};

/// Per-`Node` ceiling on a direct `GET /api/v1/nodes/{name}` check.
const DIRECT_NODE_LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);

/// End-to-end ceiling on one presence-probing pass across permit waits and
/// batches, keeping admin campaign reads well within the 10 s handler budget.
const PROBE_PASS_TIMEOUT: Duration = Duration::from_secs(6);

/// Maximum concurrent direct `Node` `GET`s shared across clones of a
/// [`TwinWorkerReader`].
const MAX_CONCURRENT_NODE_LOOKUPS: usize = 32;

/// Observed `(node_id, k8s_node_name, k8s_node_uid)` identity that fences a
/// pre-probed absence verdict across [`TwinWorkerReader::prepare`] and
/// [`PreparedTwinReaders::read_in_tx`].
type ProbedWorkerKey = (uuid::Uuid, String, Option<String>);

/// Non-empty `(node_id, k8s_node_name, k8s_node_uid)` identity eligible for
/// cross-call `ConfirmedGone` caching across clones of a [`TwinWorkerReader`].
type ConfirmedGoneKey = (uuid::Uuid, String, String);

struct InFlightLookup {
    rx: watch::Receiver<Option<KubernetesWorkerPresence>>,
    cache_keys: HashSet<ConfirmedGoneKey>,
}

#[derive(Default)]
struct ProbeCacheState {
    confirmed_gone: HashSet<ConfirmedGoneKey>,
    in_flight: HashMap<String, InFlightLookup>,
}

struct InFlightGuard {
    cache: Arc<Mutex<ProbeCacheState>>,
    name: String,
    armed: bool,
}

impl InFlightGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.armed
            && let Ok(mut state) = self.cache.lock()
        {
            state.in_flight.remove(&self.name);
        }
    }
}

/// Narrow Kubernetes `Node` presence seam used by [`TwinWorkerReader`].
pub trait KubernetesNodePresence: Send + Sync {
    /// Names of Kubernetes `Node` objects currently in the warm node reflector,
    /// or `None` before the reflector finishes its initial list.
    fn live_node_names(&self) -> Option<HashSet<String>>;

    /// Direct `GET /api/v1/nodes/{node_name}` check: `Ok(true)` if the `Node`
    /// exists, `Ok(false)` on `404 NotFound`, or `Err` on lookup failure.
    fn kube_node_exists<'a>(
        &'a self,
        node_name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>>;
}

#[cfg(feature = "kubernetes")]
impl KubernetesNodePresence for super::kubernetes::KubernetesSubstrate {
    fn live_node_names(&self) -> Option<HashSet<String>> {
        Self::live_node_names(self)
    }

    fn kube_node_exists<'a>(
        &'a self,
        node_name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        Box::pin(async move {
            Self::kube_node_exists(self, node_name)
                .await
                .map_err(|error| format_error_chain(&error))
        })
    }
}

#[cfg(feature = "kubernetes")]
fn format_error_chain(error: &dyn std::error::Error) -> String {
    let mut rendered = error.to_string();
    let mut current = error.source();
    while let Some(cause) = current {
        rendered.push_str(": ");
        rendered.push_str(&cause.to_string());
        current = cause.source();
    }
    rendered
}

/// Reads [`TwinReaders`] for a substrate, ignoring confirmed-gone `Node`s on
/// Kubernetes and checking every non-deleted worker row on Direct.
#[derive(Clone)]
pub struct TwinWorkerReader(ReaderInner);

#[derive(Clone)]
enum ReaderInner {
    Unfiltered {
        managed_by: &'static str,
    },
    Kubernetes {
        managed_by: &'static str,
        presence: Arc<dyn KubernetesNodePresence>,
        lookup_permits: Arc<Semaphore>,
        probe_cache: Arc<Mutex<ProbeCacheState>>,
    },
}

impl TwinWorkerReader {
    /// Unfiltered reader (Direct, or tests without Kubernetes `Node` presence).
    pub fn unfiltered(managed_by: &'static str) -> Self {
        Self(ReaderInner::Unfiltered { managed_by })
    }

    /// Kubernetes reader backed by `presence`.
    pub fn with_kubernetes_presence(
        managed_by: &'static str,
        presence: Arc<dyn KubernetesNodePresence>,
    ) -> Self {
        Self(ReaderInner::Kubernetes {
            managed_by,
            presence,
            lookup_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS)),
            probe_cache: Arc::new(Mutex::new(ProbeCacheState::default())),
        })
    }

    /// Evaluates whether the substrate's live workers report reading template
    /// twin metadata; takes at most [`PROBE_PASS_TIMEOUT`] on Kubernetes.
    pub async fn read<'a>(&self, executor: impl Executor<'a>) -> Result<TwinReaders, DbError> {
        match &self.0 {
            ReaderInner::Unfiltered { managed_by } => {
                store::workers_not_reading_twins(executor, managed_by).await
            }
            ReaderInner::Kubernetes {
                managed_by,
                presence,
                lookup_permits,
                probe_cache,
            } => {
                let Some(live_names) = presence.live_node_names() else {
                    return Ok(cold_reflector_twin_readers());
                };
                let statuses = store::worker_twin_statuses(executor, managed_by).await?;
                let probed = probe_absent_kubernetes_nodes(
                    presence,
                    lookup_permits,
                    probe_cache,
                    &live_names,
                    &statuses,
                )
                .await;
                Ok(classify_fenced_kubernetes_workers(
                    statuses,
                    &live_names,
                    &probed,
                ))
            }
        }
    }

    /// Probes reflector-absent Kubernetes `Node` names via `executor` before
    /// the caller opens a transaction (bounded by [`PROBE_PASS_TIMEOUT`]), so
    /// [`PreparedTwinReaders::read_in_tx`] runs no network I/O while holding
    /// database locks.
    pub async fn prepare<'a>(
        &self,
        executor: impl Executor<'a>,
    ) -> Result<PreparedTwinReaders, DbError> {
        match &self.0 {
            ReaderInner::Unfiltered { managed_by } => {
                Ok(PreparedTwinReaders(PreparedInner::Unfiltered {
                    managed_by,
                }))
            }
            ReaderInner::Kubernetes {
                managed_by,
                presence,
                lookup_permits,
                probe_cache,
            } => {
                let Some(live_names) = presence.live_node_names() else {
                    return Ok(PreparedTwinReaders(PreparedInner::ColdReflector));
                };
                let statuses = store::worker_twin_statuses(executor, managed_by).await?;
                let probed = probe_absent_kubernetes_nodes(
                    presence,
                    lookup_permits,
                    probe_cache,
                    &live_names,
                    &statuses,
                )
                .await;
                Ok(PreparedTwinReaders(PreparedInner::Kubernetes {
                    managed_by,
                    presence: Arc::clone(presence),
                    probed,
                }))
            }
        }
    }
}

/// Pre-probed Kubernetes presence state for a subsequent in-transaction
/// [`TwinReaders`] check.
pub struct PreparedTwinReaders(PreparedInner);

enum PreparedInner {
    Unfiltered {
        managed_by: &'static str,
    },
    ColdReflector,
    Kubernetes {
        managed_by: &'static str,
        presence: Arc<dyn KubernetesNodePresence>,
        probed: HashMap<ProbedWorkerKey, KubernetesWorkerPresence>,
    },
}

impl PreparedTwinReaders {
    /// Evaluates worker twin status inside `tx` at the database's
    /// `clock_timestamp()` without performing network I/O.
    pub async fn read_in_tx(&self, tx: &mut Tx<'_>) -> Result<TwinReaders, DbError> {
        match &self.0 {
            PreparedInner::Unfiltered { managed_by } => {
                store::workers_not_reading_twins(tx, managed_by).await
            }
            PreparedInner::ColdReflector => Ok(cold_reflector_twin_readers()),
            PreparedInner::Kubernetes {
                managed_by,
                presence,
                probed,
            } => {
                let Some(live_names) = presence.live_node_names() else {
                    return Ok(cold_reflector_twin_readers());
                };
                let statuses = store::worker_twin_statuses(tx, managed_by).await?;
                Ok(classify_fenced_kubernetes_workers(
                    statuses,
                    &live_names,
                    probed,
                ))
            }
        }
    }
}

fn cold_reflector_twin_readers() -> TwinReaders {
    tracing::warn!(
        "holding template twin readiness: Kubernetes node reflector has not completed initial sync"
    );
    TwinReaders {
        workers: 0,
        holding: 0,
        sample: Vec::new(),
    }
}

fn fence_probed_workers(
    statuses: &[WorkerTwinStatus],
    by_name: &HashMap<String, KubernetesWorkerPresence>,
) -> HashMap<ProbedWorkerKey, KubernetesWorkerPresence> {
    statuses
        .iter()
        .filter_map(|status| {
            let name = status.k8s_node_name.as_ref()?;
            let verdict = by_name.get(name).copied()?;
            Some((
                (status.id, name.clone(), status.k8s_node_uid.clone()),
                verdict,
            ))
        })
        .collect()
}

fn non_empty_uid(uid: Option<&str>) -> Option<&str> {
    uid.filter(|value| !value.trim().is_empty())
}

struct NameProbePlan {
    cache_keys: Vec<ConfirmedGoneKey>,
    all_cacheable: bool,
}

fn is_fully_cached(state: &ProbeCacheState, plan: &NameProbePlan) -> bool {
    plan.all_cacheable
        && !plan.cache_keys.is_empty()
        && plan
            .cache_keys
            .iter()
            .all(|key| state.confirmed_gone.contains(key))
}

fn log_lookup_timeout(name: &str) {
    tracing::warn!(
        k8s_node_name = %name,
        per_node_timeout_ms = DIRECT_NODE_LOOKUP_TIMEOUT.as_millis(),
        pass_timeout_ms = PROBE_PASS_TIMEOUT.as_millis(),
        "direct Kubernetes Node lookup timed out during template twin check; failing closed"
    );
}

fn classify_lookup_result(
    name: &str,
    lookup: Result<
        Result<Result<bool, String>, tokio::time::error::Elapsed>,
        tokio::time::error::Elapsed,
    >,
) -> KubernetesWorkerPresence {
    match lookup {
        Ok(Ok(Ok(true))) => KubernetesWorkerPresence::Live,
        Ok(Ok(Ok(false))) => KubernetesWorkerPresence::ConfirmedGone,
        Ok(Ok(Err(error))) => {
            tracing::warn!(
                k8s_node_name = %name,
                %error,
                "direct Kubernetes Node lookup failed during template twin check; failing closed"
            );
            KubernetesWorkerPresence::Unknown
        }
        Ok(Err(_)) | Err(_) => {
            log_lookup_timeout(name);
            KubernetesWorkerPresence::Unknown
        }
    }
}

async fn wait_for_verdict(
    rx: &mut watch::Receiver<Option<KubernetesWorkerPresence>>,
) -> KubernetesWorkerPresence {
    if let Some(verdict) = *rx.borrow() {
        return verdict;
    }
    loop {
        if rx.changed().await.is_err() {
            return rx.borrow().unwrap_or(KubernetesWorkerPresence::Unknown);
        }
        if let Some(verdict) = *rx.borrow() {
            return verdict;
        }
    }
}

async fn probe_single_node(
    presence: &Arc<dyn KubernetesNodePresence>,
    lookup_permits: &Arc<Semaphore>,
    probe_cache: &Arc<Mutex<ProbeCacheState>>,
    name: String,
    plan: NameProbePlan,
    pass_deadline: Instant,
) -> KubernetesWorkerPresence {
    let mut rx = {
        let mut state = probe_cache.lock().expect("probe cache mutex");
        if is_fully_cached(&state, &plan) {
            return KubernetesWorkerPresence::ConfirmedGone;
        }
        if Instant::now() >= pass_deadline {
            log_lookup_timeout(&name);
            return KubernetesWorkerPresence::Unknown;
        }
        if let Some(in_flight) = state.in_flight.get_mut(&name) {
            in_flight.cache_keys.extend(plan.cache_keys);
            in_flight.rx.clone()
        } else {
            let (tx, rx) = watch::channel(None);
            let cache_keys = plan.cache_keys.into_iter().collect();
            state.in_flight.insert(
                name.clone(),
                InFlightLookup {
                    rx: rx.clone(),
                    cache_keys,
                },
            );
            let presence = Arc::clone(presence);
            let lookup_permits = Arc::clone(lookup_permits);
            let probe_cache = Arc::clone(probe_cache);
            let task_name = name.clone();
            tokio::spawn(async move {
                let mut guard = InFlightGuard {
                    cache: Arc::clone(&probe_cache),
                    name: task_name.clone(),
                    armed: true,
                };
                let lookup = timeout(PROBE_PASS_TIMEOUT, async {
                    let _permit = lookup_permits
                        .acquire()
                        .await
                        .expect("TwinWorkerReader lookup semaphore stays open");
                    timeout(
                        DIRECT_NODE_LOOKUP_TIMEOUT,
                        presence.kube_node_exists(&task_name),
                    )
                    .await
                })
                .await;
                let verdict = classify_lookup_result(&task_name, lookup);
                {
                    let mut state = probe_cache.lock().expect("probe cache mutex");
                    let removed = state.in_flight.remove(&task_name);
                    match verdict {
                        KubernetesWorkerPresence::ConfirmedGone => {
                            if let Some(entry) = removed {
                                state.confirmed_gone.extend(entry.cache_keys);
                            }
                        }
                        KubernetesWorkerPresence::Live => {
                            state.confirmed_gone.retain(|key| key.1 != task_name);
                        }
                        KubernetesWorkerPresence::Unknown => {}
                    }
                    guard.disarm();
                }
                let _ = tx.send(Some(verdict));
            });
            rx
        }
    };

    match timeout_at(pass_deadline, wait_for_verdict(&mut rx)).await {
        Ok(verdict) => verdict,
        Err(_) => {
            log_lookup_timeout(&name);
            KubernetesWorkerPresence::Unknown
        }
    }
}

async fn probe_absent_kubernetes_nodes(
    presence: &Arc<dyn KubernetesNodePresence>,
    lookup_permits: &Arc<Semaphore>,
    probe_cache: &Arc<Mutex<ProbeCacheState>>,
    live_names: &HashSet<String>,
    statuses: &[WorkerTwinStatus],
) -> HashMap<ProbedWorkerKey, KubernetesWorkerPresence> {
    let mut by_name_plan: HashMap<String, NameProbePlan> = HashMap::new();
    let mut eligible_keys: HashSet<ConfirmedGoneKey> = HashSet::new();

    for status in statuses {
        let Some(name) = status.k8s_node_name.as_deref() else {
            continue;
        };
        if live_names.contains(name) {
            continue;
        }
        let plan = by_name_plan
            .entry(name.to_owned())
            .or_insert_with(|| NameProbePlan {
                cache_keys: Vec::new(),
                all_cacheable: true,
            });
        if let Some(uid) = non_empty_uid(status.k8s_node_uid.as_deref()) {
            let key = (status.id, name.to_owned(), uid.to_owned());
            eligible_keys.insert(key.clone());
            plan.cache_keys.push(key);
        } else {
            plan.all_cacheable = false;
        }
    }

    let mut by_name: HashMap<String, KubernetesWorkerPresence> = HashMap::new();
    let mut uncached: Vec<(String, NameProbePlan)> = Vec::new();
    {
        let mut state = probe_cache.lock().expect("probe cache mutex");
        // Prune any cached entry whose `(node_id, k8s_node_name, k8s_node_uid)`
        // left `statuses`, rotated UID, or reappeared in `live_names`.
        state
            .confirmed_gone
            .retain(|key| eligible_keys.contains(key));

        for (name, plan) in by_name_plan {
            if is_fully_cached(&state, &plan) {
                by_name.insert(name, KubernetesWorkerPresence::ConfirmedGone);
            } else {
                uncached.push((name, plan));
            }
        }
    }

    if !uncached.is_empty() {
        // Deterministic ordering lets concurrent callers coalesce onto the same
        // active lookup wave instead of racing on disjoint random subsets.
        uncached.sort_by(|left, right| left.0.cmp(&right.0));
        let pass_deadline = Instant::now() + PROBE_PASS_TIMEOUT;
        let probed_by_name: HashMap<String, KubernetesWorkerPresence> = stream::iter(uncached)
            .map(|(name, plan)| async move {
                let verdict = probe_single_node(
                    presence,
                    lookup_permits,
                    probe_cache,
                    name.clone(),
                    plan,
                    pass_deadline,
                )
                .await;
                (name, verdict)
            })
            .buffer_unordered(MAX_CONCURRENT_NODE_LOOKUPS)
            .collect()
            .await;
        by_name.extend(probed_by_name);
    }

    fence_probed_workers(statuses, &by_name)
}

fn classify_fenced_kubernetes_workers(
    statuses: Vec<WorkerTwinStatus>,
    live_names: &HashSet<String>,
    probed: &HashMap<ProbedWorkerKey, KubernetesWorkerPresence>,
) -> TwinReaders {
    TwinReaders::from_kubernetes_workers(statuses.into_iter().map(|status| {
        let presence = match status.k8s_node_name.as_deref() {
            None => KubernetesWorkerPresence::Unknown,
            Some(name) if live_names.contains(name) => KubernetesWorkerPresence::Live,
            Some(name) => probed
                .get(&(status.id, name.to_owned(), status.k8s_node_uid.clone()))
                .copied()
                .unwrap_or(KubernetesWorkerPresence::Unknown),
        };
        (status, presence)
    }))
}

#[cfg(test)]
mod tests;
