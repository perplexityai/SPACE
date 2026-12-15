//! Effective policy and gateway receipts. A template edit and all inherited
//! revision bumps commit atomically; override rows are not touched.
use super::{Store, StoreError};
use pplx_space_public_api::{OperationId, PublicSandboxId};
use pplx_space_sql_locator::sql;
use sqlx::{
    FromRow, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::path::Path;

#[derive(Clone, Copy)]
pub enum Target<'a> {
    Template(&'a str),
    Sandbox(PublicSandboxId),
}

#[derive(FromRow)]
pub struct Effective {
    pub policy: String,
    pub own: bool,
    pub revision: i64,
    pub gateway_revision: Option<i64>,
    pub gateway_pid: Option<u32>,
}

impl Store {
    pub async fn network_policy(
        &self,
        target: Target<'_>,
    ) -> Result<Option<Effective>, StoreError> {
        Ok(match target {
            Target::Template(name) => sqlx::query_as(sql!("SELECT policy, 0 AS own, revision, NULL AS gateway_revision, NULL AS gateway_pid FROM local_template_policies WHERE template = ?"))
                .bind(name).fetch_optional(&self.pool).await?,
            Target::Sandbox(id) => sqlx::query_as(sql!("SELECT coalesce(s.policy_override,t.policy) AS policy, s.policy_override IS NOT NULL AS own, s.policy_revision AS revision, s.gateway_revision, s.gateway_pid FROM local_sandboxes s JOIN local_template_policies t ON t.template = s.template WHERE s.sandbox_id = ? AND s.policy_revision IS NOT NULL AND s.state != 'deleted'"))
                .bind(id.to_string()).fetch_optional(&self.pool).await?,
        })
    }

    pub async fn set_network_policy(
        &self,
        target: Target<'_>,
        policy: Option<&str>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        match target {
            Target::Template(name) => {
                let p=policy.ok_or(StoreError::UnsupportedKind)?;
                if sqlx::query(sql!("UPDATE local_template_policies SET policy = ?, revision = revision + 1 WHERE template = ? AND policy != ?"))
                    .bind(p).bind(name).bind(p).execute(&mut *tx).await?.rows_affected() != 0 {
                    sqlx::query(sql!("UPDATE local_sandboxes SET policy_revision = policy_revision + 1 WHERE template = ? AND policy_override IS NULL AND policy_revision IS NOT NULL AND state != 'deleted'"))
                        .bind(name).execute(&mut *tx).await?;
                } else if !sqlx::query_scalar::<_,bool>(sql!("SELECT EXISTS(SELECT 1 FROM local_template_policies WHERE template = ?)")).bind(name).fetch_one(&mut *tx).await? { return Err(StoreError::NotFound) }
            }
            Target::Sandbox(id) => {
                if sqlx::query(sql!("UPDATE local_sandboxes SET policy_revision = policy_revision + (policy_override IS NOT ?), policy_override = ? WHERE sandbox_id = ? AND policy_revision IS NOT NULL AND state != 'deleted'"))
                    .bind(policy).bind(policy).bind(id.to_string()).execute(&mut *tx).await?.rows_affected()==0 {return Err(StoreError::NotFound)}
            }
        }
        tx.commit().await?;
        Ok(())
    }
}

/// A host VM worker (never the guest) reads intent and acknowledges enforcement.
/// It cannot migrate the database, change intent or refresh another activation.
pub struct WorkerPolicy {
    pool: SqlitePool,
    sandbox: String,
    execution: String,
}

impl WorkerPolicy {
    pub async fn open(
        db: &Path,
        sandbox: PublicSandboxId,
        execution: OperationId,
    ) -> Result<Self, StoreError> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(db)
                    .create_if_missing(false),
            )
            .await?;
        Ok(Self {
            pool,
            sandbox: sandbox.to_string(),
            execution: execution.to_string(),
        })
    }
    pub async fn desired(&self) -> Result<(i64, String), StoreError> {
        sqlx::query_as(sql!("SELECT s.policy_revision, coalesce(s.policy_override,t.policy) FROM local_sandboxes s JOIN local_template_policies t ON s.template = t.template WHERE s.sandbox_id = ? AND s.execution_id = ? AND s.policy_revision IS NOT NULL"))
            .bind(&self.sandbox).bind(&self.execution).fetch_optional(&self.pool).await?.ok_or(StoreError::NotFound)
    }
    pub async fn acknowledge(&self, revision: i64, pid: u32) -> Result<bool, StoreError> {
        Ok(sqlx::query(sql!("UPDATE local_sandboxes SET gateway_revision = ?, gateway_pid = ? WHERE sandbox_id = ? AND execution_id = ? AND policy_revision = ?"))
            .bind(revision).bind(pid).bind(&self.sandbox).bind(&self.execution).bind(revision).execute(&self.pool).await?.rows_affected()==1)
    }
    pub async fn revision(&self) -> Result<i64, StoreError> {
        sqlx::query_scalar(sql!("SELECT policy_revision FROM local_sandboxes WHERE sandbox_id = ? AND execution_id = ? AND policy_revision IS NOT NULL"))
            .bind(&self.sandbox).bind(&self.execution).fetch_optional(&self.pool).await?.ok_or(StoreError::NotFound)
    }
}
