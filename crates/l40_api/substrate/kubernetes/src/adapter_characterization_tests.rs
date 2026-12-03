//! Characterization tests for the Kubernetes substrate adapter: restore
//! hydration and generation-bound suspend, warm-pool adoption, and the
//! refusal and failure arms of execution create and teardown.
//!
//! Node-api calls go to the recording double in
//! [`pplx_space_node_api_sim::scripted_worker`], and Kubernetes calls go to
//! the scripted apiserver in [`super::test_fixtures`] except in
//! `suspend_execution_resumes_retirement_of_a_committed_suspend`, which uses
//! the non-recording `test_fixtures::deleted_pod_kubernetes_client`. Every
//! database write lands in a per-test Postgres database. A pod no test
//! intends to dial carries a TEST-NET address that nothing answers on.

mod create_and_teardown;
mod create_readiness;
mod drain_recovery_gate;
mod hydration_and_suspend;
mod pooled_adoption;
mod restoring_access;

use std::collections::BTreeMap;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_accounts::OrgId;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_sim::WORKER_NODE;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::debug_reads;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;

use super::test_fixtures::BoxError;
use super::test_fixtures::adapter_characterization_tests::*;
use super::test_fixtures::*;
use super::*;

/// The age limit the execution reads take for their `create_age_expired`
/// flag, which these tests don't read.
const IGNORED_AGE_SECS: i64 = 0;

async fn sandbox_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> Result<String, BoxError> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .lifecycle)
}

async fn active_execution_count(pool: &PgPool, sandbox_id: SandboxId) -> Result<i64, BoxError> {
    let executions = debug_reads::executions(pool, sandbox_id).await?;
    Ok(i64::try_from(
        executions
            .iter()
            .filter(|execution| execution.active)
            .count(),
    )?)
}
