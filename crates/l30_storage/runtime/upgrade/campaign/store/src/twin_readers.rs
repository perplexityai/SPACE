//! Whether a template campaign's twins would land only on nodes that read
//! them.

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

/// How many of the substrate's workers [`workers_not_reading_twins`] counted,
/// and which of them hold a template campaign.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TwinReaders {
    /// The substrate's workers.
    pub workers: u64,
    /// The workers whose status isn't evidence or that don't report reading
    /// twin metadata.
    pub holding: u64,
    /// Up to [`HOLDING_SAMPLE`] of the holding workers' ids, lowest first, for
    /// an operator to look at.
    pub sample: Vec<uuid::Uuid>,
}

/// The most holding worker ids [`TwinReaders::sample`] carries.
pub const HOLDING_SAMPLE: usize = 5;

/// One non-deleted worker row of a substrate, its Kubernetes `Node` name and
/// UID when `node_k8s` records them, and whether its status snapshot is current
/// evidence that its template-manager reads twin metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerTwinStatus {
    pub id: uuid::Uuid,
    pub k8s_node_name: Option<String>,
    pub k8s_node_uid: Option<String>,
    pub reads_twins: bool,
}

/// Whether a Kubernetes worker row still corresponds to a schedulable cluster
/// `Node`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KubernetesWorkerPresence {
    /// Present in the warm node reflector or confirmed present by a direct
    /// `Node` `GET`: count the worker and check [`WorkerTwinStatus::reads_twins`].
    Live,
    /// Absent from the warm node reflector and confirmed `404 NotFound` by a
    /// direct `Node` `GET`: `kube-scheduler` can't place pods on a deleted
    /// `Node`, so omit the historical row from `workers`, `holding`, and
    /// `sample`.
    ConfirmedGone,
    /// Presence couldn't be verified (no `node_k8s` row, or the direct `Node`
    /// `GET` failed or timed out): fail closed by counting the worker as
    /// holding regardless of its snapshot.
    Unknown,
}

impl TwinReaders {
    /// Whether a template campaign holds: a worker holds it, or the substrate
    /// has none. No registered worker isn't evidence that every worker reads
    /// twins: a node that joins later takes creates whatever it supports.
    pub fn holds(&self) -> bool {
        self.workers == 0 || self.holding > 0
    }

    /// Reduces ordered [`worker_twin_statuses`] rows on Kubernetes using each
    /// row's [`KubernetesWorkerPresence`].
    pub fn from_kubernetes_workers(
        statuses: impl IntoIterator<Item = (WorkerTwinStatus, KubernetesWorkerPresence)>,
    ) -> Self {
        let mut workers = 0u64;
        let mut holding = 0u64;
        let mut sample = Vec::new();
        for (status, presence) in statuses {
            let holds = match presence {
                KubernetesWorkerPresence::ConfirmedGone => continue,
                KubernetesWorkerPresence::Live => !status.reads_twins,
                KubernetesWorkerPresence::Unknown => true,
            };
            workers += 1;
            if holds {
                holding += 1;
                if sample.len() < HOLDING_SAMPLE {
                    sample.push(status.id);
                }
            }
        }
        Self {
            workers,
            holding,
            sample,
        }
    }
}

/// The substrate's (`managed_by`) worker nodes, and those that would hold a
/// template campaign: those whose status isn't evidence of their
/// environments (no snapshot, an incomplete inventory, or a stale one), and
/// those whose template-manager doesn't report reading a twin's own metadata
/// ([`pplx_space_node_status_store::reads_twin_metadata`]).
///
/// A twin wins resolution once it commits, so a create of its template can
/// land on any worker that can run the twin's environment and pull a build it
/// can't read. Which workers can is decided by node labels that node-ctl sets
/// from its own inventory read, not by the snapshot's usable environments,
/// and a draining node can still admit pods while its cordon is re-asserted.
/// So every worker counts, whatever its environments or drain phase: the
/// support is a property of the node's binaries, not of an environment. A
/// node with no `nodes` row yet isn't seen, and a deleted one's row isn't
/// counted. Takes no lock.
pub async fn workers_not_reading_twins(
    executor: impl Executor<'_>,
    managed_by: &str,
) -> Result<TwinReaders, DbError> {
    /// Built once: the node status predicates are the only interpolation.
    static COUNT: LazyLock<String> = LazyLock::new(|| {
        let holding = format!(
            "NOT {evidence} OR NOT {reads}",
            evidence = pplx_space_node_status_store::environment_evidence("nss"),
            reads = pplx_space_node_status_store::reads_twin_metadata("nss"),
        );
        sql!(format!(
            "SELECT count(*),
                    count(*) FILTER (WHERE {holding}),
                    COALESCE(
                        (array_agg(n.id ORDER BY n.id) FILTER (WHERE {holding}))[1:{HOLDING_SAMPLE}],
                        '{{}}'
                    )
             FROM nodes n
             LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
             WHERE n.managed_by = $1
               AND n.role = 'worker'
               AND COALESCE(n.state, 'registered') != 'deleted'"
        ))
    });
    let (workers, holding, sample) =
        sqlx::query_as::<_, (i64, i64, Vec<uuid::Uuid>)>(sqlx::AssertSqlSafe(COUNT.as_str()))
            .bind(managed_by)
            .fetch_one(executor.into_sqlx())
            .await?;
    Ok(TwinReaders {
        workers: u64::try_from(workers).unwrap_or_default(),
        holding: u64::try_from(holding).unwrap_or_default(),
        sample,
    })
}

/// Lists the substrate's (`managed_by`) non-deleted worker rows in ascending
/// `id` order alongside `node_k8s` identity (`k8s_node_name`, `k8s_node_uid`)
/// and whether each row's status snapshot is current evidence of twin-metadata
/// support.
///
/// Evaluates the same `nodes` filter and `node_status_snapshots` predicates as
/// [`workers_not_reading_twins`] at the database's `clock_timestamp()` so
/// Kubernetes callers can drop rows whose `Node` object is confirmed gone
/// without changing freshness semantics. Takes no lock.
pub async fn worker_twin_statuses(
    executor: impl Executor<'_>,
    managed_by: &str,
) -> Result<Vec<WorkerTwinStatus>, DbError> {
    /// Built once: the node status predicates are the only interpolation.
    static LIST: LazyLock<String> = LazyLock::new(|| {
        let reads_twins = format!(
            "{evidence} AND {reads}",
            evidence = pplx_space_node_status_store::environment_evidence("nss"),
            reads = pplx_space_node_status_store::reads_twin_metadata("nss"),
        );
        sql!(format!(
            "SELECT n.id,
                    nk.k8s_node_name,
                    nk.k8s_node_uid,
                    ({reads_twins})
             FROM nodes n
             LEFT JOIN node_k8s nk ON nk.node_id = n.id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
             WHERE n.managed_by = $1
               AND n.role = 'worker'
               AND COALESCE(n.state, 'registered') != 'deleted'
             ORDER BY n.id"
        ))
    });
    let rows = sqlx::query_as::<_, (uuid::Uuid, Option<String>, Option<String>, bool)>(
        sqlx::AssertSqlSafe(LIST.as_str()),
    )
    .bind(managed_by)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, k8s_node_name, k8s_node_uid, reads_twins)| WorkerTwinStatus {
                id,
                k8s_node_name,
                k8s_node_uid,
                reads_twins,
            },
        )
        .collect())
}
