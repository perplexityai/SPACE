//! Durable local sandbox intent and Native-style idempotent operations.
//! Only the controller changes intent. Worker evidence is fenced by activation.

pub mod policy;

#[cfg(test)]
mod tests;

use pplx_space_public_api::{
    IdempotencyKey, OperationId, OperationKind, OperationState, PublicSandboxId,
    SandboxLifecycleState,
};
use pplx_space_sql_locator::sql;
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};
use std::path::Path;

#[derive(Clone, Debug)]
pub struct Store {
    pool: SqlitePool,
}

#[derive(Clone, Debug)]
pub struct Sandbox {
    pub activation_mode: ActivationMode,
    pub id: PublicSandboxId,
    pub template: String,
    pub runtime: String,
    pub state: SandboxLifecycleState,
}

#[derive(Clone, Debug)]
pub struct Operation {
    pub autostart: bool,
    pub id: OperationId,
    pub sandbox_id: PublicSandboxId,
    pub kind: OperationKind,
    pub state: OperationState,
    pub error: Option<String>,
}

pub struct Execution {
    pub generation: OperationId,
    pub socket: String,
}

pub struct CreateIntent<'a> {
    pub network: NetworkIntent<'a>,
    pub activation_mode: ActivationMode,
    pub template: &'a str,
    pub runtime: &'a str,
    pub autostart: bool,
}

#[derive(Clone, Copy)]
pub enum NetworkIntent<'a> {
    Offline,
    Inherit,
    Override(&'a str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivationMode {
    ExplicitStart,
    ExecOnDemand,
}
impl ActivationMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitStart => "explicit_start",
            Self::ExecOnDemand => "exec_on_demand",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("local database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    #[error("local database migration failed: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("local database contains an invalid {0}")]
    InvalidRecord(&'static str),
    #[error("idempotency key was already used with different input")]
    KeyConflict,
    #[error("sandbox does not exist")]
    NotFound,
    #[error("operation kind is not supported locally")]
    UnsupportedKind,
}

fn sandbox(row: sqlx::sqlite::SqliteRow) -> Result<Sandbox, StoreError> {
    Ok(Sandbox {
        activation_mode: match row.try_get::<String, _>("activation_mode")?.as_str() {
            "explicit_start" => ActivationMode::ExplicitStart,
            "exec_on_demand" => ActivationMode::ExecOnDemand,
            _ => return Err(StoreError::InvalidRecord("activation mode")),
        },
        id: row
            .try_get::<String, _>("sandbox_id")?
            .parse()
            .map_err(|_| StoreError::InvalidRecord("sandbox ID"))?,
        template: row.try_get("template")?,
        runtime: row.try_get("runtime")?,
        state: match row.try_get::<String, _>("state")?.as_str() {
            value @ ("created" | "ready") => SandboxLifecycleState::Other(value.into()),
            value => SandboxLifecycleState::parse_known(value)
                .map_err(|_| StoreError::InvalidRecord("sandbox state"))?,
        },
    })
}
fn operation(row: sqlx::sqlite::SqliteRow) -> Result<Operation, StoreError> {
    Ok(Operation {
        autostart: row.try_get("autostart")?,
        id: row
            .try_get::<String, _>("operation_id")?
            .parse()
            .map_err(|_| StoreError::InvalidRecord("operation ID"))?,
        sandbox_id: row
            .try_get::<String, _>("sandbox_id")?
            .parse()
            .map_err(|_| StoreError::InvalidRecord("sandbox ID"))?,
        kind: row
            .try_get::<String, _>("kind")?
            .parse()
            .map_err(|_| StoreError::InvalidRecord("operation kind"))?,
        state: OperationState::parse_known(&row.try_get::<String, _>("state")?)
            .map_err(|_| StoreError::InvalidRecord("operation state"))?,
        error: row.try_get("error")?,
    })
}

async fn replay<'e>(
    executor: impl sqlx::SqliteExecutor<'e>,
    kind: OperationKind,
    key: &IdempotencyKey,
    fingerprint: &str,
) -> Result<Option<Operation>, StoreError> {
    if let Some(row) = sqlx::query(sql!("SELECT operation_id, sandbox_id, kind, state, error, autostart, request_fingerprint FROM local_operations WHERE kind = ? AND idempotency_key = ?"))
        .bind(kind.as_str()).bind(key.as_str()).fetch_optional(executor).await? {
        if row.try_get::<String, _>("request_fingerprint")? != fingerprint { return Err(StoreError::KeyConflict); }
        return operation(row).map(Some);
    }
    Ok(None)
}

impl Store {
    pub async fn open(path: &Path) -> Result<Self, StoreError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Full);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::migrate!("../../../../db/local").run(&pool).await?;
        Ok(Self { pool })
    }

    /// Resolve admitted intent even when the backend is currently unavailable.
    pub async fn replay(
        &self,
        kind: OperationKind,
        key: &IdempotencyKey,
        fingerprint: &str,
    ) -> Result<Option<Operation>, StoreError> {
        replay(&self.pool, kind, key, fingerprint).await
    }

    pub async fn sandbox(&self, id: PublicSandboxId) -> Result<Option<Sandbox>, StoreError> {
        sqlx::query(sql!(
            "SELECT sandbox_id, template, runtime, state, activation_mode FROM local_sandboxes WHERE sandbox_id = ?"
        ))
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .map(sandbox)
        .transpose()
    }

    pub async fn operation(&self, id: OperationId) -> Result<Option<Operation>, StoreError> {
        sqlx::query(sql!("SELECT operation_id, sandbox_id, kind, state, error, autostart FROM local_operations WHERE operation_id = ?"))
            .bind(id.to_string()).fetch_optional(&self.pool).await?.map(operation).transpose()
    }

    pub async fn sandboxes(&self) -> Result<Vec<Sandbox>, StoreError> {
        sqlx::query(sql!("SELECT sandbox_id, template, runtime, state, activation_mode FROM local_sandboxes WHERE state != 'deleted'"))
            .fetch_all(&self.pool).await?.into_iter().map(sandbox).collect()
    }

    pub async fn pending(&self) -> Result<Vec<Operation>, StoreError> {
        sqlx::query(sql!("SELECT operation_id, sandbox_id, kind, state, error, autostart FROM local_operations WHERE state = 'running' ORDER BY rowid"))
            .fetch_all(&self.pool).await?.into_iter().map(operation).collect()
    }

    /// Called by the single controller: replay resolution precedes any new
    /// state transition, and sandbox intent and operation admission commit together.
    pub async fn admit(
        &self,
        kind: OperationKind,
        id: PublicSandboxId,
        create: Option<CreateIntent<'_>>,
        key: &IdempotencyKey,
        fingerprint: &str,
    ) -> Result<Operation, StoreError> {
        let state = match kind {
            OperationKind::CreateSandbox => SandboxLifecycleState::Creating,
            OperationKind::StartSandbox => SandboxLifecycleState::Starting,
            OperationKind::StopSandbox => SandboxLifecycleState::Stopping,
            OperationKind::DeleteSandbox => SandboxLifecycleState::Deleting,
            _ => return Err(StoreError::UnsupportedKind),
        };
        let mut tx = self.pool.begin().await?;
        if let Some(op) = replay(&mut *tx, kind, key, fingerprint).await? {
            return Ok(op);
        }
        if kind == OperationKind::CreateSandbox {
            let spec = create.as_ref().ok_or(StoreError::UnsupportedKind)?;
            let (revision, policy) = match spec.network {
                NetworkIntent::Offline => (None, None),
                NetworkIntent::Inherit => (Some(1i64), None),
                NetworkIntent::Override(p) => (Some(1), Some(p)),
            };
            sqlx::query(sql!("INSERT INTO local_sandboxes (sandbox_id, template, runtime, state, activation_mode, policy_revision, policy_override) VALUES (?, ?, ?, ?, ?, ?, ?)"))
                .bind(id.to_string()).bind(spec.template).bind(spec.runtime).bind(state.as_str()).bind(spec.activation_mode.as_str())
                .bind(revision).bind(policy).execute(&mut *tx).await?;
        } else {
            let changed = sqlx::query(sql!(
                "UPDATE local_sandboxes SET state = ? WHERE sandbox_id = ? AND state != 'deleted'"
            ))
            .bind(state.as_str())
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(StoreError::NotFound);
            }
        }
        let op_id = OperationId::new();
        let autostart = create.is_some_and(|spec| spec.autostart);
        sqlx::query(sql!("INSERT INTO local_operations (operation_id, sandbox_id, kind, idempotency_key, request_fingerprint, state, autostart) VALUES (?, ?, ?, ?, ?, 'running', ?)"))
            .bind(op_id.to_string()).bind(id.to_string()).bind(kind.as_str()).bind(key.as_str()).bind(fingerprint).bind(autostart).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Operation {
            autostart,
            id: op_id,
            sandbox_id: id,
            kind,
            state: OperationState::Running,
            error: None,
        })
    }

    pub async fn finish(
        &self,
        op: &Operation,
        state: SandboxLifecycleState,
        error: Option<&str>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(sql!(
            "UPDATE local_sandboxes SET state = ? WHERE sandbox_id = ?"
        ))
        .bind(state.as_str())
        .bind(op.sandbox_id.to_string())
        .execute(&mut *tx)
        .await?;
        sqlx::query(sql!(
            "UPDATE local_operations SET state = ?, error = ? WHERE operation_id = ?"
        ))
        .bind(if error.is_some() {
            OperationState::Failed.as_str()
        } else {
            OperationState::Succeeded.as_str()
        })
        .bind(error)
        .bind(op.id.to_string())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
    pub async fn record_worker_failure(&self, id: PublicSandboxId) -> Result<(), StoreError> {
        sqlx::query(sql!(
            "UPDATE local_sandboxes SET state = 'failed' WHERE sandbox_id = ? AND state = 'running'"
        ))
        .bind(id.to_string())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn execution(&self, id: PublicSandboxId) -> Result<Option<Execution>, StoreError> {
        let row = sqlx::query(sql!("SELECT execution_id, execution_socket FROM local_sandboxes WHERE sandbox_id = ? AND execution_id IS NOT NULL"))
            .bind(id.to_string()).fetch_optional(&self.pool).await?;
        row.map(|r| {
            Ok(Execution {
                generation: r
                    .try_get::<String, _>("execution_id")?
                    .parse()
                    .map_err(|_| StoreError::InvalidRecord("execution id"))?,
                socket: r.try_get("execution_socket")?,
            })
        })
        .transpose()
    }

    pub async fn reserve_execution(
        &self,
        id: PublicSandboxId,
        exec: &Execution,
    ) -> Result<(), StoreError> {
        let changed = sqlx::query(sql!("UPDATE local_sandboxes SET execution_id = ?, execution_socket = ?, gateway_pid = NULL, gateway_revision = NULL WHERE sandbox_id = ? AND execution_id IS NULL"))
            .bind(exec.generation.to_string()).bind(&exec.socket).bind(id.to_string()).execute(&self.pool).await?;
        if changed.rows_affected() != 1 {
            return Err(StoreError::InvalidRecord("execution already reserved"));
        }
        Ok(())
    }

    pub async fn retire_execution(
        &self,
        id: PublicSandboxId,
        generation: OperationId,
    ) -> Result<(), StoreError> {
        let changed = sqlx::query(sql!("UPDATE local_sandboxes SET execution_id = NULL, execution_socket = NULL WHERE sandbox_id = ? AND execution_id = ?"))
            .bind(id.to_string()).bind(generation.to_string()).execute(&self.pool).await?;
        if changed.rows_affected() != 1 {
            return Err(StoreError::InvalidRecord("execution changed"));
        }
        Ok(())
    }
}
