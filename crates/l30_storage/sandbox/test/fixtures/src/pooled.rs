//! A sandbox adopted from the warm pool, written through
//! `pplx-space-sandbox-store`'s verbs: [`insert_pooled_sandbox`].
//!
//! Unlike the raw seeds, it reaches a state the verbs can produce, in the
//! order production writes it, for the lifecycle controller's tests in
//! `pplx-space-sandbox-lifecycle` and in `pplx-space-api`, which both seed
//! this row.

use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDbResult};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, insert_pooled};
use sqlx::PgPool;

/// Insert `sandbox_id` as a warm-pool adoption does, `paused` and `on_node`
/// with `active_node_id` as its active and target node
/// (`insert_pooled`), and then, with `stamp`, end that action on it
/// (`action_stamp::stamp_action_lifecycle`).
///
/// The row's fixed values: template `seed` at content hash `hash-seed`, the
/// migrations' seed user and org, no resources, env, metadata or egress
/// profiles, and auto lifecycle disabled.
///
/// Fails, naming the stamp, when the paused row refused it.
pub async fn insert_pooled_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    managed_by: &str,
    active_node_id: Option<NodeId>,
    network_policy_override_json: Option<&serde_json::Value>,
    stamp: Option<ActionStamp>,
) -> TestDbResult<()> {
    let mut tx = pool.begin().await?;
    insert_pooled(
        &mut *tx,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by,
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json,
            egress_profiles: &[],
            activating_client_id: None,
        },
        active_node_id,
    )
    .await?;
    tx.commit().await?;
    if let Some(stamp) = stamp
        && !stamp_action_lifecycle(pool, sandbox_id, stamp).await?
    {
        return Err(format!("the paused row takes {stamp:?}").into());
    }
    Ok(())
}
