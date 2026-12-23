//! The records of a sandbox's execution: the execution an open activation
//! claim names, and the one the row's route columns name.

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxTransitionReceiptKind,
};

use crate::db::{Connection, OptionalExtension, Result};

/// The execution an open activation claim names: its execution generation,
/// its pod UID (none for a claim on another substrate) and its activation
/// attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenActivationExecution {
    pub execution_generation: ExecutionGeneration,
    pub pod_uid: Option<PodUid>,
    pub activation_attempt_id: SandboxActivationAttemptId,
}

/// The execution `sandbox_id`'s open activation claim names, `None` without
/// a claim.
pub fn open_activation_execution(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<OpenActivationExecution>> {
    fn parsed<T>(index: usize, value: String) -> rusqlite::Result<T>
    where
        T: std::str::FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        value.parse().map_err(|error: T::Err| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    }
    let claim = conn
        .query_row(
            "SELECT execution_generation, pod_uid, activation_attempt_id
               FROM sandbox_open_route_activations
              WHERE sandbox_id = ?1",
            [sandbox_id],
            |row| {
                Ok(OpenActivationExecution {
                    execution_generation: ExecutionGeneration::new(row.get(0)?).map_err(
                        |error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                0,
                                rusqlite::types::Type::Integer,
                                Box::new(error),
                            )
                        },
                    )?,
                    pod_uid: row
                        .get::<_, Option<String>>(1)?
                        .map(|value| parsed(1, value))
                        .transpose()?,
                    activation_attempt_id: parsed(2, row.get(2)?)?,
                })
            },
        )
        .optional()?;
    Ok(claim)
}

/// The execution a sandbox row's route columns name: the pod UID, execution
/// generation and activation attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteExecution {
    pub pod_uid: Option<PodUid>,
    pub execution_generation: Option<ExecutionGeneration>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
}

/// What a sandbox row records of its own execution, read from only the
/// columns that decide it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowExecution {
    /// The execution the route columns name. `None` when they name none, or
    /// when they were kept from an execution that has since finished (see
    /// [`row_execution`]).
    pub route: Option<RouteExecution>,
    /// Whether a cleanup episode holds the row: an activation, from its
    /// claim until it or its rollback completes, or a quarantine recovery.
    /// On a `quarantined` row only a recovery's episode counts; the other
    /// one a quarantined row can keep is a prepared pool clone's disposal,
    /// which launches nothing.
    pub episode: bool,
    /// Whether the row's open activation claim names an activation whose
    /// rollback has completed: the row's transition receipt is that
    /// rollback's, for the claim's execution generation. The rollback keeps
    /// the claim so the same attempt can be retried.
    pub claim_rolled_back: bool,
}

/// What `sandbox_id`'s row records of its own execution, `None` without a
/// row. Only the compared route columns (pod UID, execution generation,
/// activation attempt), the route's provenance, the `pid`, the row's
/// cleanup episode and its activation rollback receipt are read, so a
/// column outside them never fails the read; one of the compared columns
/// that doesn't decode does.
///
/// Route columns that were kept from a finished execution are left out. A
/// Stop or suspend completion keeps the route's execution generation and
/// pod UID, clears its provenance and clears the row's pid. An activation
/// keeps its episode, and the state the episode entered from, until the
/// activation or its rollback completes, and the runtime it records writes
/// the pid, the route columns and a provenance in one update. So while an
/// activation that began from `stopped` or `suspended` holds the row, a row
/// with neither a provenance nor a pid still holds the finished execution's
/// columns. Rows other episodes hold (a quarantine recovery, which records
/// its generation without a provenance), and rows whose runtime was recorded
/// without a provenance, keep their columns.
pub fn row_execution(conn: &Connection, sandbox_id: &str) -> Result<Option<RowExecution>> {
    fn parsed<T>(index: usize, value: Option<String>) -> rusqlite::Result<Option<T>>
    where
        T: std::str::FromStr,
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        value
            .map(|value| {
                value.parse().map_err(|error: T::Err| {
                    rusqlite::Error::FromSqlConversionFailure(
                        index,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            })
            .transpose()
    }
    let row = conn
        .query_row(
            "SELECT space_api_route_pod_uid,
                    space_api_route_execution_generation,
                    space_api_route_activation_attempt_id,
                    space_api_route_identity_provenance IS NULL
                    AND pid IS NULL
                    AND EXISTS (
                        SELECT 1 FROM sandbox_cleanup_episodes
                         WHERE sandbox_id = ?1
                           AND entered_from_state IN ('stopped', 'suspended')
                    ),
                    EXISTS (
                        SELECT 1 FROM sandbox_cleanup_episodes
                         WHERE sandbox_id = ?1
                           AND (sandboxes.state != 'quarantined'
                                OR recovery_local_artifact_id IS NOT NULL)
                    ),
                    EXISTS (
                        SELECT 1 FROM sandbox_open_route_activations
                         WHERE sandbox_id = ?1
                           AND execution_generation = sandboxes.transition_receipt_execution_generation
                    ) AND transition_receipt_kind = ?2
               FROM sandboxes
              WHERE id = ?1",
            rusqlite::params![
                sandbox_id,
                SandboxTransitionReceiptKind::ActivationRollback.as_str()
            ],
            |row| {
                let route = RouteExecution {
                    pod_uid: parsed(0, row.get(0)?)?,
                    execution_generation: row
                        .get::<_, Option<i64>>(1)?
                        .map(|value| {
                            ExecutionGeneration::new(value).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    1,
                                    rusqlite::types::Type::Integer,
                                    Box::new(error),
                                )
                            })
                        })
                        .transpose()?,
                    activation_attempt_id: parsed(2, row.get(2)?)?,
                };
                let kept: bool = row.get(3)?;
                let named = route.pod_uid.is_some()
                    || route.execution_generation.is_some()
                    || route.activation_attempt_id.is_some();
                Ok(RowExecution {
                    route: (named && !kept).then_some(route),
                    episode: row.get(4)?,
                    claim_rolled_back: row.get::<_, Option<bool>>(5)?.unwrap_or(false),
                })
            },
        )
        .optional()?;
    Ok(row)
}
