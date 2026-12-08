//! `sandbox_k8s_executions` rows: [`seed_execution`], and `force_execution`
//! for this crate's own tests.

use std::net::IpAddr;

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::{DbError, DbTime, Executor};

/// The execution row [`seed_execution`] inserts for a sandbox. [`Default`]
/// gives generation 1, a pod name unique to the row, namespace `space`, and
/// for every other field what the column default writes: state `creating`,
/// active, no pod identity, created and updated at `NOW()`, not terminated.
/// Columns not listed here take their column defaults.
///
/// `state` is the column's text: the executions table has no typed state
/// vocabulary for a fixture to borrow.
#[derive(Clone, Debug)]
pub struct ExecutionSeed {
    pub generation: i64,
    /// `None` writes `sbx-fixture-<uuid>`, unique across the table as the
    /// column's index requires.
    pub pod_name: Option<String>,
    pub pod_namespace: String,
    pub pod_uid: Option<String>,
    pub pod_ip: Option<IpAddr>,
    pub k8s_node_name: Option<String>,
    pub state: String,
    pub active: bool,
    pub created_at: DbTime,
    pub updated_at: DbTime,
    pub terminated_at: Option<DbTime>,
}

impl Default for ExecutionSeed {
    fn default() -> Self {
        Self {
            generation: 1,
            pod_name: None,
            pod_namespace: "space".to_owned(),
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating".to_owned(),
            active: true,
            created_at: DbTime::Now,
            updated_at: DbTime::Now,
            terminated_at: None,
        }
    }
}

/// Insert the execution row `seed` describes for `sandbox_id` and return
/// its id.
///
/// Stands in for an execution no store verb can create from a test in that
/// state: one created or last updated long ago (time passing), one a crash
/// left between a pod's creation and its retirement, or one an older
/// release recorded. A test that needs an execution a store verb creates or
/// moves, such as a claim, a pod placement or a retirement, should run that
/// verb.
pub async fn seed_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    seed: ExecutionSeed,
) -> Result<Uuid, DbError> {
    let id = Uuid::now_v7();
    let pod_name = seed.pod_name.unwrap_or_else(|| format!("sbx-fixture-{id}"));
    let id = sqlx::query_scalar::<_, Uuid>(sql!(
        "INSERT INTO sandbox_k8s_executions (
             id, sandbox_id, generation, pod_name, pod_namespace, pod_uid,
             pod_ip, k8s_node_name, state, active,
             created_at, updated_at, terminated_at
         )
         VALUES (
             $1, $2, $3, $4, $5, $6, $7::INET, $8, $9, $10,
             NOW() + $11::BIGINT * INTERVAL '1 microsecond',
             NOW() + $12::BIGINT * INTERVAL '1 microsecond',
             NOW() + $13::BIGINT * INTERVAL '1 microsecond'
         )
         RETURNING id"
    ))
    .bind(id)
    .bind(sandbox_id)
    .bind(seed.generation)
    .bind(pod_name)
    .bind(seed.pod_namespace)
    .bind(seed.pod_uid)
    .bind(seed.pod_ip.map(|ip| ip.to_string()))
    .bind(seed.k8s_node_name)
    .bind(seed.state)
    .bind(seed.active)
    .bind(seed.created_at.offset_micros())
    .bind(seed.updated_at.offset_micros())
    .bind(seed.terminated_at.map(DbTime::offset_micros))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(id)
}

/// The columns [`force_execution`] sets; `None` leaves a column as it is. A
/// nullable column takes `Some(None)` to write SQL NULL. The table has no
/// triggers, so `updated_at` changes only when forced.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct ExecutionForce {
    pub state: Option<String>,
    pub active: Option<bool>,
    pub pod_uid: Option<Option<String>>,
    pub pod_ip: Option<Option<IpAddr>>,
    pub k8s_node_name: Option<Option<String>>,
    pub created_at: Option<DbTime>,
    pub updated_at: Option<DbTime>,
    pub terminated_at: Option<Option<DbTime>>,
}

/// Set the columns `force` names on `sandbox_id`'s execution at
/// `generation`, with no guard. Fails if no such row exists.
///
/// Stands in for a state that only time passing, a crash between two
/// writes, or an older release could leave on an existing execution: an
/// execution aged past a deadline, a state or `active` flag a retirement or
/// recovery never finished, a pod identity an older release recorded. A
/// test should run the store verb that makes the transition whenever one
/// can produce the state; the guard it keeps is part of what the test
/// exercises.
///
/// Crate-private, and built only for this crate's tests: outside this crate,
/// the only raw writes it offers to an existing row are the reason modules'
/// scenarios, which name why.
#[cfg(test)]
pub(crate) async fn force_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    force: ExecutionForce,
) -> Result<(), DbError> {
    sqlx::query_scalar::<_, Uuid>(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = COALESCE($3, state),
                active = COALESCE($4, active),
                pod_uid = CASE WHEN $5 THEN $6 ELSE pod_uid END,
                pod_ip = CASE WHEN $7 THEN $8::INET ELSE pod_ip END,
                k8s_node_name = CASE WHEN $9 THEN $10 ELSE k8s_node_name END,
                created_at = COALESCE(
                    NOW() + $11::BIGINT * INTERVAL '1 microsecond',
                    created_at
                ),
                updated_at = COALESCE(
                    NOW() + $12::BIGINT * INTERVAL '1 microsecond',
                    updated_at
                ),
                terminated_at = CASE
                    WHEN $13 THEN NOW() + $14::BIGINT * INTERVAL '1 microsecond'
                    ELSE terminated_at
                END
          WHERE sandbox_id = $1
            AND generation = $2
          RETURNING id"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(force.state)
    .bind(force.active)
    .bind(force.pod_uid.is_some())
    .bind(force.pod_uid.flatten())
    .bind(force.pod_ip.is_some())
    .bind(force.pod_ip.flatten().map(|ip| ip.to_string()))
    .bind(force.k8s_node_name.is_some())
    .bind(force.k8s_node_name.flatten())
    .bind(force.created_at.map(DbTime::offset_micros))
    .bind(force.updated_at.map(DbTime::offset_micros))
    .bind(force.terminated_at.is_some())
    .bind(force.terminated_at.flatten().map(DbTime::offset_micros))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(())
}
