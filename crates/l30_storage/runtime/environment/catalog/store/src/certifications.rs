//! The catalog writer: each node's certification of the environments its build
//! knows, and the catalog rows and edges aggregated from them.
//!
//! The catalog keeps one edge set per environment. Node builds can disagree,
//! so an edge counts only while every node whose build knows both of its ends
//! certifies it. A build that doesn't know the target can't certify the edge,
//! so it abstains rather than vetoes, and a fleet with several architectures or
//! builds keeps every edge the builds that can judge it agree on. Each node's
//! rows are kept in `node_environment_certifications`, so the aggregate is
//! recomputed from them when a node upgrades or withdraws, and an edge a newer
//! build certifies is added once every build that can judge it does.
//!
//! A publication recomputes the aggregate when its node's certifications
//! change: a build change, a node's first report, or an observation that stops
//! or starts decoding. A steady fleet's publications write nothing here. A
//! node's rows stay until it publishes a complete inventory without a valid
//! observation, or until the node is deleted (`ON DELETE CASCADE`), which
//! recomputes nothing itself; [`recompute_all_edges`], which the cluster
//! controller runs periodically, brings the aggregate back in line after
//! deletions. A node that stops publishing but stays registered keeps voting:
//! its vetoes hold, and an edge only it certifies stays until a node that knows
//! both ends says otherwise. An environment no node certifies any more keeps
//! the edges last aggregated for it, so its sandboxes keep their upgrade paths.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_accounts::NodeId;
use pplx_space_execution_spec::{EnvironmentReference, VersionSortKey};
use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::types::Json;

/// Separates these locks from every other advisory lock on the database.
pub(crate) const CATALOG_AGGREGATE_LOCK_SEED: i64 = 412_667_309;
/// One lock for the whole aggregate: a node's change can move the edges of any
/// environment it knows, and writers that each lock their own rows would read
/// each other's certifications before they commit.
const CATALOG_AGGREGATE_LOCK_KEY: &str = "runtime_environments edges";
/// Serializes first-time `runtime_environments` row insertions against
/// [`crate::unretired_environments_locked`] so an insert-only catalog
/// publication cannot miss or race an open completion reader that locked only
/// already-existing rows.
pub(crate) const CATALOG_PUBLICATION_FENCE_KEY: &str = "runtime_environments publication";

/// The catalog columns of an environment, taken from its definition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogIdentity {
    pub runtime: String,
    pub runtime_version: String,
    pub kernel_version: String,
    pub state_format_name: String,
    pub state_format_version: String,
}

/// One environment as a node's build certifies it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CertifiedEnvironment {
    pub reference: EnvironmentReference,
    /// `None` when the definition has no kernel or no state format, which the
    /// catalog's columns require. The environment then gets no catalog row,
    /// and so is in no recipe, but the node's certification still counts: it
    /// knows the environment, so it votes on edges to it.
    pub identity: Option<CatalogIdentity>,
    pub version_sort_key: Option<VersionSortKey>,
    pub upgrade_edges: BTreeSet<EnvironmentReference>,
    pub memory_edges: BTreeSet<EnvironmentReference>,
}

/// A certification as stored: the sort key and the edge texts. Only this
/// function writes the rows, and Postgres keeps array order, so a stored row
/// equals a report's form exactly when nothing changed.
type Stored = (Option<Vec<i32>>, Vec<String>, Vec<String>);

fn stored_form(environment: &CertifiedEnvironment) -> Stored {
    let strings = |edges: &BTreeSet<EnvironmentReference>| {
        edges.iter().map(ToString::to_string).collect::<Vec<_>>()
    };
    (
        sort_key_ints(environment.version_sort_key.as_ref()),
        strings(&environment.upgrade_edges),
        strings(&environment.memory_edges),
    )
}

fn sort_key_ints(key: Option<&VersionSortKey>) -> Option<Vec<i32>> {
    key.map(|key| {
        key.components()
            .iter()
            .map(|&component| {
                i32::try_from(component).expect("VersionSortKey keeps every component within INT")
            })
            .collect()
    })
}

/// What [`record_node_certifications`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CertificationOutcome {
    /// The report matched the stored rows; nothing was written or locked.
    Unchanged,
    /// The rows were replaced and the catalog brought in line.
    Recorded,
    /// Another node's change or the periodic recompute held the aggregate
    /// lock, so nothing was written.
    /// The stored rows still differ from the report, so the node's next
    /// complete inventory tries again.
    Deferred,
}

/// Replace `node_id`'s certifications with `certified`, its build's whole known
/// set (empty to withdraw them), and bring the catalog in line: add a row for
/// each new environment that has an identity, take the node's sort key, and
/// recompute the edges of every environment whose votes moved. A report
/// identical to the stored one writes nothing and takes no lock.
///
/// Run it in the publication's transaction, after the node's row lock, at
/// READ COMMITTED. A change takes a transaction-scoped advisory lock, so
/// recomputations are serialized, and each statement after it takes a fresh
/// snapshot that reads every certification committed before it; a REPEATABLE
/// READ caller would aggregate from a snapshot older than the lock. It only
/// tries the lock: a publication never waits on another node's change or on the
/// periodic recompute, which would hold its node and sandbox locks behind a
/// cluster-wide queue during a build rollout and fail it at the lock timeout.
/// Same-node publications serialize on the node row lock before reaching it.
/// The caller must pass its open transaction.
pub async fn record_node_certifications<C>(
    tx: &mut C,
    node_id: NodeId,
    certified: &[CertifiedEnvironment],
) -> Result<CertificationOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let desired: BTreeMap<String, Stored> = certified
        .iter()
        .map(|environment| (environment.reference.to_string(), stored_form(environment)))
        .collect();
    let stored: BTreeMap<String, Stored> =
        sqlx::query_as::<_, (String, Option<Vec<i32>>, Vec<String>, Vec<String>)>(sql!(
            "SELECT environment_ref, version_sort_key, upgrade_edges, memory_edges
             FROM node_environment_certifications
             WHERE node_id = $1"
        ))
        .bind(node_id)
        .fetch_all((&mut *tx).into_sqlx())
        .await?
        .into_iter()
        .map(|(reference, key, upgrade, memory)| (reference, (key, upgrade, memory)))
        .collect();
    if stored == desired {
        return Ok(CertificationOutcome::Unchanged);
    }

    if !try_aggregate_lock(&mut *tx).await? {
        return Ok(CertificationOutcome::Deferred);
    }

    // Acquire the exclusive publication fence before row locks whenever this
    // publication introduces an unretired `runtime_environments` row that
    // `unretired_environments_locked` could not yet lock via `FOR SHARE`.
    // Existing-row updates skip the exclusive fence so `FOR SHARE` vs
    // `FOR NO KEY UPDATE` row-order locking stays active.
    let candidate_refs: Vec<String> = certified
        .iter()
        .filter(|environment| environment.identity.is_some())
        .map(|environment| environment.reference.to_string())
        .collect();
    if !candidate_refs.is_empty() {
        let inserts_unretired_row: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1
                 FROM unnest($1::text[]) AS candidate(environment_ref)
                 WHERE NOT EXISTS (
                     SELECT 1
                     FROM runtime_environments re
                     WHERE re.environment_ref = candidate.environment_ref
                       AND re.retired_at IS NULL
                 )
             )"
        ))
        .bind(&candidate_refs)
        .fetch_one((&mut *tx).into_sqlx())
        .await?;
        if inserts_unretired_row {
            sqlx::query(sql!(
                "SELECT pg_advisory_xact_lock(hashtextextended($1::text, $2))"
            ))
            .bind(CATALOG_PUBLICATION_FENCE_KEY)
            .bind(CATALOG_AGGREGATE_LOCK_SEED)
            .execute((&mut *tx).into_sqlx())
            .await?;
        }
    }

    // Every environment this node certified before or certifies now may have
    // gained or lost a vote. Lock existing catalog rows across that sorted
    // union before the upsert below so withdrawing an earlier `environment_ref`
    // while still certifying a later one can't invert row-lock order against
    // `unretired_environments_locked` (`ORDER BY environment_ref FOR SHARE`).
    let affected: Vec<String> = stored
        .into_keys()
        .chain(desired.keys().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    sqlx::query(sql!(
        "SELECT environment_ref
         FROM runtime_environments
         WHERE environment_ref = ANY($1)
         ORDER BY environment_ref
         FOR NO KEY UPDATE"
    ))
    .bind(&affected)
    .fetch_all((&mut *tx).into_sqlx())
    .await?;

    let catalog_rows: Vec<serde_json::Value> = certified
        .iter()
        .filter_map(|environment| {
            let identity = environment.identity.as_ref()?;
            Some(serde_json::json!({
                "environment_ref": environment.reference.to_string(),
                "runtime": identity.runtime,
                "runtime_version": identity.runtime_version,
                "kernel_version": identity.kernel_version,
                "state_format_name": identity.state_format_name,
                "state_format_version": identity.state_format_version,
                "version_sort_key": sort_key_ints(environment.version_sort_key.as_ref()),
            }))
        })
        .collect();
    // Identity columns are a function of the reference, so an existing row
    // keeps them. The sort key is the one from the last node whose
    // certifications changed, for every environment that node knows.
    sqlx::query(sql!(
        "INSERT INTO runtime_environments (
             environment_ref, runtime, runtime_version, version_sort_key,
             kernel_version, state_format_name, state_format_version
         )
         SELECT environment_ref, runtime, runtime_version, version_sort_key,
                kernel_version, state_format_name, state_format_version
         FROM jsonb_to_recordset($1::jsonb) AS input(
             environment_ref TEXT, runtime TEXT, runtime_version TEXT,
             version_sort_key INT[], kernel_version TEXT,
             state_format_name TEXT, state_format_version TEXT
         )
         ORDER BY environment_ref
         ON CONFLICT (environment_ref) DO UPDATE
         SET version_sort_key = EXCLUDED.version_sort_key
         WHERE runtime_environments.version_sort_key
               IS DISTINCT FROM EXCLUDED.version_sort_key"
    ))
    .bind(Json(serde_json::Value::Array(catalog_rows)))
    .execute((&mut *tx).into_sqlx())
    .await?;

    let desired_refs: Vec<String> = desired.keys().cloned().collect();
    sqlx::query(sql!(
        "DELETE FROM node_environment_certifications
         WHERE node_id = $1 AND NOT (environment_ref = ANY($2))"
    ))
    .bind(node_id)
    .bind(&desired_refs)
    .execute((&mut *tx).into_sqlx())
    .await?;
    let certification_rows: Vec<serde_json::Value> = desired
        .iter()
        .map(|(reference, (key, upgrade, memory))| {
            serde_json::json!({
                "environment_ref": reference,
                "version_sort_key": key,
                "upgrade_edges": upgrade,
                "memory_edges": memory,
            })
        })
        .collect();
    sqlx::query(sql!(
        "INSERT INTO node_environment_certifications (
             node_id, environment_ref, version_sort_key, upgrade_edges, memory_edges
         )
         SELECT $1, environment_ref, version_sort_key, upgrade_edges, memory_edges
         FROM jsonb_to_recordset($2::jsonb) AS input(
             environment_ref TEXT, version_sort_key INT[],
             upgrade_edges TEXT[], memory_edges TEXT[]
         )
         ON CONFLICT (node_id, environment_ref) DO UPDATE
         SET version_sort_key = EXCLUDED.version_sort_key,
             upgrade_edges = EXCLUDED.upgrade_edges,
             memory_edges = EXCLUDED.memory_edges
         WHERE (node_environment_certifications.version_sort_key,
                node_environment_certifications.upgrade_edges,
                node_environment_certifications.memory_edges)
               IS DISTINCT FROM
               (EXCLUDED.version_sort_key, EXCLUDED.upgrade_edges, EXCLUDED.memory_edges)"
    ))
    .bind(node_id)
    .bind(Json(serde_json::Value::Array(certification_rows)))
    .execute((&mut *tx).into_sqlx())
    .await?;

    recompute_edges(&mut *tx, Some(&affected)).await?;
    Ok(CertificationOutcome::Recorded)
}

/// Recompute the edges of every environment some node certifies, as when a
/// node's rows are deleted with it. A deletion recomputes nothing itself, so
/// without this an edge whose only vetoing node was deleted would stay out of
/// the catalog until a node that knows its source changed its report, which in
/// a steady fleet may never happen. It takes the same aggregate lock as
/// [`record_node_certifications`] and only tries it, in its own transaction:
/// `Deferred` means a publication held it, and the next call recomputes.
pub async fn recompute_all_edges(db: &Db) -> Result<RecomputeOutcome, DbError> {
    let mut tx = db.begin().await?;
    if !try_aggregate_lock(&mut tx).await? {
        return Ok(RecomputeOutcome::Deferred);
    }
    let changed = recompute_edges(&mut tx, None).await?;
    tx.commit().await?;
    Ok(RecomputeOutcome::Recomputed { changed })
}

/// What [`recompute_all_edges`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecomputeOutcome {
    /// Another transaction held the aggregate lock; nothing was read or written.
    Deferred,
    /// Every certified environment was recomputed; `changed` catalog rows got
    /// new edges.
    Recomputed { changed: u64 },
}

async fn try_aggregate_lock<C>(tx: &mut C) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT pg_try_advisory_xact_lock(hashtextextended($1::text, $2))"
    ))
    .bind(CATALOG_AGGREGATE_LOCK_KEY)
    .bind(CATALOG_AGGREGATE_LOCK_SEED)
    .fetch_one(tx.into_sqlx())
    .await?)
}

/// Recompute the edges of `sources`, or of every certified environment when
/// it's `None`. An edge's voters are the nodes that know both of its ends; it's
/// kept when every one of them certifies it. Only an environment some node
/// still certifies is recomputed. Returns how many catalog rows changed. The
/// caller holds the aggregate lock.
async fn recompute_edges<C>(tx: &mut C, sources: Option<&[String]>) -> Result<u64, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let result = sqlx::query(sql!(
        "WITH source AS (
             SELECT DISTINCT environment_ref
             FROM node_environment_certifications
             WHERE ($1::TEXT[] IS NULL OR environment_ref = ANY($1::TEXT[]))
         ),
         -- Only an edge some node certifies can be kept.
         candidate AS (
             SELECT DISTINCT certifying.environment_ref AS source, edge.target
             FROM node_environment_certifications certifying
             CROSS JOIN LATERAL unnest(certifying.upgrade_edges) AS edge(target)
             WHERE ($1::TEXT[] IS NULL OR certifying.environment_ref = ANY($1::TEXT[]))
         ),
         -- Kept unless a voter, a node that knows both ends, leaves it out.
         verdict AS (
             SELECT candidate.source, candidate.target,
                    NOT EXISTS (
                        SELECT 1
                        FROM node_environment_certifications voter
                        JOIN node_environment_certifications knows
                          ON knows.node_id = voter.node_id
                         AND knows.environment_ref = candidate.target
                        WHERE voter.environment_ref = candidate.source
                          AND NOT (voter.upgrade_edges @> ARRAY[candidate.target])
                    ) AS upgrade,
                    NOT EXISTS (
                        SELECT 1
                        FROM node_environment_certifications voter
                        JOIN node_environment_certifications knows
                          ON knows.node_id = voter.node_id
                         AND knows.environment_ref = candidate.target
                        WHERE voter.environment_ref = candidate.source
                          AND NOT (voter.memory_edges @> ARRAY[candidate.target])
                    ) AS memory
             FROM candidate
         ),
         aggregate AS (
             SELECT source.environment_ref,
                    COALESCE(
                        array_agg(verdict.target ORDER BY verdict.target COLLATE \"C\")
                            FILTER (WHERE verdict.upgrade),
                        '{}'
                    ) AS upgrade_edges,
                    COALESCE(
                        array_agg(verdict.target ORDER BY verdict.target COLLATE \"C\")
                            FILTER (WHERE verdict.upgrade AND verdict.memory),
                        '{}'
                    ) AS memory_edges
             FROM source
             LEFT JOIN verdict ON verdict.source = source.environment_ref
             GROUP BY source.environment_ref
         ),
         locked AS (
             SELECT re.environment_ref
             FROM runtime_environments re
             JOIN aggregate ON re.environment_ref = aggregate.environment_ref
             WHERE (re.upgrade_edges, re.memory_edges)
                   IS DISTINCT FROM (aggregate.upgrade_edges, aggregate.memory_edges)
             ORDER BY re.environment_ref
             FOR NO KEY UPDATE
         )
         UPDATE runtime_environments re
         SET upgrade_edges = aggregate.upgrade_edges,
             memory_edges = aggregate.memory_edges
         FROM aggregate
         JOIN locked ON locked.environment_ref = aggregate.environment_ref
         WHERE re.environment_ref = aggregate.environment_ref
           AND (re.upgrade_edges, re.memory_edges)
               IS DISTINCT FROM (aggregate.upgrade_edges, aggregate.memory_edges)"
    ))
    .bind(sources)
    .execute(tx.into_sqlx())
    .await?;
    Ok(result.rows_affected())
}
