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
//!    while `Ok(true)`, errors, and timeouts fail closed. Pre-probed absence
//!    verdicts are fenced by `(node_id, k8s_node_name, k8s_node_uid)` so a
//!    recreated `Node` registered before an in-transaction re-read holds.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_runtime_upgrade_campaign_store::{
    self as store, KubernetesWorkerPresence, TwinReaders, WorkerTwinStatus,
};
use tokio::sync::Semaphore;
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
            } => {
                let Some(live_names) = presence.live_node_names() else {
                    return Ok(cold_reflector_twin_readers());
                };
                let statuses = store::worker_twin_statuses(executor, managed_by).await?;
                let probed = probe_absent_kubernetes_nodes(
                    presence.as_ref(),
                    lookup_permits,
                    &live_names,
                    &statuses,
                )
                .await;
                Ok(classify_kubernetes_workers(statuses, &live_names, &probed))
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
            } => {
                let Some(live_names) = presence.live_node_names() else {
                    return Ok(PreparedTwinReaders(PreparedInner::ColdReflector));
                };
                let statuses = store::worker_twin_statuses(executor, managed_by).await?;
                let by_name = probe_absent_kubernetes_nodes(
                    presence.as_ref(),
                    lookup_permits,
                    &live_names,
                    &statuses,
                )
                .await;
                let probed = fence_probed_workers(&statuses, &by_name);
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

async fn probe_absent_kubernetes_nodes(
    presence: &dyn KubernetesNodePresence,
    lookup_permits: &Semaphore,
    live_names: &HashSet<String>,
    statuses: &[WorkerTwinStatus],
) -> HashMap<String, KubernetesWorkerPresence> {
    let candidates: HashSet<String> = statuses
        .iter()
        .filter_map(|status| status.k8s_node_name.as_ref())
        .filter(|name| !live_names.contains(*name))
        .cloned()
        .collect();
    if candidates.is_empty() {
        return HashMap::new();
    }

    let pass_deadline = Instant::now() + PROBE_PASS_TIMEOUT;
    stream::iter(candidates)
        .map(|name| async move {
            let lookup = timeout_at(pass_deadline, async {
                let _permit = lookup_permits
                    .acquire()
                    .await
                    .expect("TwinWorkerReader lookup semaphore stays open");
                timeout(DIRECT_NODE_LOOKUP_TIMEOUT, presence.kube_node_exists(&name)).await
            })
            .await;
            let verdict = match lookup {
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
                    tracing::warn!(
                        k8s_node_name = %name,
                        per_node_timeout_ms = DIRECT_NODE_LOOKUP_TIMEOUT.as_millis(),
                        pass_timeout_ms = PROBE_PASS_TIMEOUT.as_millis(),
                        "direct Kubernetes Node lookup timed out during template twin check; failing closed"
                    );
                    KubernetesWorkerPresence::Unknown
                }
            };
            (name, verdict)
        })
        .buffer_unordered(MAX_CONCURRENT_NODE_LOOKUPS)
        .collect()
        .await
}

fn classify_kubernetes_workers(
    statuses: Vec<WorkerTwinStatus>,
    live_names: &HashSet<String>,
    by_name: &HashMap<String, KubernetesWorkerPresence>,
) -> TwinReaders {
    TwinReaders::from_kubernetes_workers(statuses.into_iter().map(|status| {
        let presence = match status.k8s_node_name.as_deref() {
            None => KubernetesWorkerPresence::Unknown,
            Some(name) if live_names.contains(name) => KubernetesWorkerPresence::Live,
            Some(name) => by_name
                .get(name)
                .copied()
                .unwrap_or(KubernetesWorkerPresence::Unknown),
        };
        (status, presence)
    }))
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
