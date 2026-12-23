//! The execution an open activation claim names.

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId};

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

/// Whether `sandbox_id`'s route columns were kept from an execution that
/// has since finished, while an activation that began from `stopped` or
/// `suspended` holds the row. False without a row.
///
/// A Stop or suspend completion keeps the route's execution generation and
/// pod UID, clears its provenance and clears the row's pid. An activation
/// keeps its episode, and the state the episode entered from, until the
/// activation or its rollback completes, and the runtime it records writes
/// the pid, the route columns and a provenance in one update. So while such
/// an activation holds the row, a row with neither a provenance nor a pid
/// still holds the finished execution's columns. Rows other episodes hold
/// (a quarantine recovery, which records its generation without a
/// provenance), and rows whose runtime was recorded without a provenance,
/// are compared as they are.
pub fn route_kept_from_a_finished_execution(conn: &Connection, sandbox_id: &str) -> Result<bool> {
    let kept = conn
        .query_row(
            "SELECT space_api_route_identity_provenance IS NULL
                    AND pid IS NULL
                    AND EXISTS (
                        SELECT 1 FROM sandbox_cleanup_episodes
                         WHERE sandbox_id = ?1
                           AND entered_from_state IN ('stopped', 'suspended')
                    )
               FROM sandboxes
              WHERE id = ?1",
            [sandbox_id],
            |row| row.get::<_, bool>(0),
        )
        .optional()?;
    Ok(kept.unwrap_or(false))
}
