//! The evidence a resume- or start-time runtime upgrade is decided from: the
//! execution a sandbox last ran or checkpointed under, and the environment
//! catalog's certified edges.

use super::*;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_substrate::runtime_upgrade::{CatalogEnvironment, RecordedExecution};

/// An execution the control plane recorded, with the identity of what it
/// records: the checkpoint's snapshot for a restore, the published execution
/// for a start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RecordedActivation {
    pub(crate) subject: String,
    /// The checkpoint's local artifact, for a restore whose snapshot row
    /// records one.
    pub(crate) local_artifact_id: Option<LocalArtifactId>,
    pub(crate) execution: RecordedExecution,
}

struct RecordedExecutionRow {
    subject: String,
    local_artifact_id: Option<LocalArtifactId>,
    execution_metadata: Option<serde_json::Value>,
    runtime: Option<String>,
    runtime_version: Option<String>,
    state_format_name: Option<String>,
    state_format_version: Option<String>,
}

impl From<pplx_space_sandbox_teardown::observed_states::PublishedExecution>
    for RecordedExecutionRow
{
    fn from(row: pplx_space_sandbox_teardown::observed_states::PublishedExecution) -> Self {
        Self {
            subject: row.subject,
            local_artifact_id: row.local_artifact_id,
            execution_metadata: row.execution_metadata,
            runtime: row.runtime,
            runtime_version: row.runtime_version,
            state_format_name: row.state_format_name,
            state_format_version: row.state_format_version,
        }
    }
}

impl From<RecordedExecutionRow> for RecordedActivation {
    fn from(row: RecordedExecutionRow) -> Self {
        Self {
            subject: row.subject,
            local_artifact_id: row.local_artifact_id,
            execution: RecordedExecution::from_record(
                row.execution_metadata.as_ref(),
                row.runtime,
                row.runtime_version,
                row.state_format_name,
                row.state_format_version,
            ),
        }
    }
}

impl K8sStore {
    /// The producer evidence of the checkpoint a restore of `sandbox_id`
    /// loads: the full snapshot stored at the restore's selected
    /// `storage_uri`, or, for a restore with none, the snapshot of the
    /// sandbox's current local artifact. `None` when no snapshot row records
    /// it. It doesn't select a checkpoint of its own: the restore plan did.
    pub(crate) async fn restore_checkpoint_execution(
        &self,
        sandbox_id: SandboxId,
        storage_uri: Option<&str>,
    ) -> Result<Option<RecordedActivation>, SubstrateError> {
        let row = pplx_space_snapshot_store::checkpoint::restore_execution(
            &self.pool,
            sandbox_id,
            storage_uri,
        )
        .await
        .db_context("failed to read the restore checkpoint's execution")?;
        Ok(row.map(|row| {
            RecordedExecutionRow {
                subject: row.subject,
                local_artifact_id: row.local_artifact_id,
                execution_metadata: row.execution_metadata,
                runtime: row.runtime,
                runtime_version: row.runtime_version,
                state_format_name: row.state_format_name,
                state_format_version: row.state_format_version,
            }
            .into()
        }))
    }

    /// The execution `sandbox_id` last published, which a start of the
    /// stopped sandbox boots under. The subject digests what it records and
    /// when the sandbox entered its lifecycle, so retries of one stopped
    /// period name the same upgrade, and a later stop names a new one even
    /// with the same execution. `None` when nothing is published, or the
    /// publish carried no execution.
    pub(crate) async fn last_published_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RecordedActivation>, SubstrateError> {
        let row = pplx_space_sandbox_teardown::observed_states::last_published_execution(
            &self.pool, sandbox_id,
        )
        .await
        .db_context("failed to read the sandbox's published execution")?;
        Ok(row.map(|row| RecordedExecutionRow::from(row).into()))
    }

    /// Whether the node last published `sandbox_id` stopped and bound to
    /// `environment`: a stopped sandbox's runtime upgrade to it has finished
    /// and its result is recorded. A boot publishes the sandbox started, and
    /// a rollback keeps the environment it left.
    #[allow(
        dead_code,
        reason = "wired by the stay-stopped runtime upgrade adapter"
    )]
    pub(crate) async fn published_stopped_under(
        &self,
        sandbox_id: SandboxId,
        environment: EnvironmentReference,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_teardown::observed_states::published_stopped_under(
            &self.pool,
            sandbox_id,
            &environment.to_string(),
        )
        .await
        .db_context("failed to read the sandbox's published environment")
    }

    /// Every environment in the catalog that isn't retired, with its edges.
    pub(crate) async fn unretired_runtime_environments(
        &self,
    ) -> Result<Vec<CatalogEnvironment>, SubstrateError> {
        let rows = pplx_space_runtime_environment_catalog_store::unretired_environments(&self.pool)
            .await
            .db_context("failed to read the runtime environment catalog")?;
        parse_catalog_rows(rows)
    }

    /// The cluster's runtime environment policy, with its row revision.
    pub(crate) async fn runtime_environment_policy_record(
        &self,
    ) -> Result<
        pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord,
        SubstrateError,
    > {
        pplx_space_runtime_environment_policy_store::get_record(&self.pool)
            .await
            .map_err(map_policy_err)
    }

    /// Read the cluster's runtime environment policy under `FOR KEY SHARE` so a
    /// restore-time check serializes behind any in-flight policy mutation.
    pub(crate) async fn runtime_environment_policy_serialized(
        &self,
    ) -> Result<
        pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord,
        SubstrateError,
    > {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to begin serialized runtime environment policy read")?;
        let record = pplx_space_runtime_environment_policy_store::get_key_share_locked(&mut tx)
            .await
            .map_err(map_policy_err)?;
        tx.commit()
            .await
            .db_context("failed to commit serialized runtime environment policy read")?;
        Ok(record)
    }

    /// Read both the cluster's runtime environment policy and its certified
    /// catalog edges in one serialized transaction (`FOR KEY SHARE` on
    /// `runtime_environment_policy` plus shared catalog edge lock).
    pub(crate) async fn runtime_environment_policy_and_catalog_serialized(
        &self,
    ) -> Result<
        (
            pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord,
            Vec<CatalogEnvironment>,
        ),
        SubstrateError,
    > {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to begin serialized runtime environment policy read")?;
        let (record, catalog) = read_policy_and_catalog_serialized_in_tx(&mut tx).await?;
        tx.commit()
            .await
            .db_context("failed to commit serialized runtime environment policy read")?;
        Ok((record, catalog))
    }

    /// The cluster's runtime environment policy.
    #[cfg(test)]
    pub(crate) async fn runtime_environment_policy(
        &self,
    ) -> Result<pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicy, SubstrateError>
    {
        Ok(self.runtime_environment_policy_record().await?.policy)
    }
}

/// Shared transaction body for `K8sStore::runtime_environment_policy_and_catalog_serialized`
/// and restore-upgrade admission: acquires `FOR KEY SHARE` on
/// `runtime_environment_policy`, holds the shared catalog edge lock, and reads
/// unretired catalog environments in one transaction.
pub(crate) async fn read_policy_and_catalog_serialized_in_tx(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
) -> Result<
    (
        pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord,
        Vec<CatalogEnvironment>,
    ),
    SubstrateError,
> {
    let record = pplx_space_runtime_environment_policy_store::get_key_share_locked(tx)
        .await
        .map_err(map_policy_err)?;
    pplx_space_runtime_environment_catalog_store::hold_certified_edges_shared(tx)
        .await
        .db_context("failed to lock certified runtime environment edges")?;
    let rows = pplx_space_runtime_environment_catalog_store::unretired_environments(tx)
        .await
        .db_context("failed to read the runtime environment catalog")?;
    Ok((record, parse_catalog_rows(rows)?))
}

/// Read the policy row's typed `config` inside an already-open serialized
/// policy transaction.
#[allow(
    dead_code,
    reason = "used by restore_upgrade_admission once dispatch wiring lands"
)]
pub(crate) async fn get_policy_config_in_tx(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
) -> Result<
    pplx_space_runtime_environment_policy_store::ClusterRuntimeEnvironmentConfig,
    pplx_space_runtime_environment_policy_store::GetRuntimeEnvironmentConfigError,
> {
    pplx_space_runtime_environment_policy_store::get_config(tx).await
}

fn parse_catalog_rows(
    rows: Vec<pplx_space_runtime_environment_catalog_store::CatalogEnvironmentRow>,
) -> Result<Vec<CatalogEnvironment>, SubstrateError> {
    rows.into_iter()
        .map(|row| {
            CatalogEnvironment::from_row(row).map_err(|error| SubstrateError::Failed {
                message: error.to_string(),
            })
        })
        .collect()
}

fn map_policy_err(
    error: pplx_space_runtime_environment_policy_store::GetPolicyError,
) -> SubstrateError {
    use pplx_space_runtime_environment_policy_store::GetPolicyError;
    match error {
        GetPolicyError::Database(error) => pplx_space_substrate::substrate_db_error(
            "failed to read the runtime environment policy",
            &error,
        ),
        error => SubstrateError::Failed {
            message: format!("failed to read the runtime environment policy: {error}"),
        },
    }
}
