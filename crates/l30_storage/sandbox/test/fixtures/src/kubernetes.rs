//! A Kubernetes sandbox's `sandboxes` row and its active
//! `sandbox_k8s_executions` row, written through
//! `pplx-space-sandbox-store`'s verbs: [`insert_unplaced_k8s_sandbox`] and
//! [`insert_running_k8s_execution`].
//!
//! Unlike the raw seeds, these reach a state the verbs can produce, in the
//! order production writes it, for the tests of `pplx-space-api` and of the
//! Kubernetes adapter, which both seed these rows.

use std::collections::BTreeMap;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire, started_recovery};
use pplx_space_sandbox_store::{SandboxCreate, create, insert_unplaced};
use sqlx::PgPool;
use uuid::Uuid;

use pplx_space_db_test_fixtures::TestDbResult;

/// Insert a Kubernetes sandbox in `lifecycle`, `on_node` with no active
/// node: the unplaced `creating` row a create inserts (`insert_unplaced`),
/// finished by a create's finalize (`create::finalize_created`). A real
/// create finalizes only into a lifecycle its substrate reports; for any
/// other `lifecycle` (`suspended`, `restoring`, `stopped`, …) the finalize
/// stands in for the step that reaches it in production, and the row has
/// none of the lease, marker, placement clock or execution that step would
/// leave.
///
/// The row's fixed values: `managed_by` `k8s`, template `seed` at content
/// hash `sha256:seed`, user `0x10` and org `1` (as UUIDs), the default
/// network policy, no resources, env, metadata or egress profiles, and auto
/// lifecycle disabled.
///
/// Fails, naming the sandbox and `lifecycle`, when the finalize refused the
/// row.
pub async fn insert_unplaced_k8s_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
) -> TestDbResult<()> {
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(Uuid::from_u128(0x10)),
            org_id: OrgId::from_uuid(Uuid::from_u128(1)),
            managed_by: "k8s",
            template: "seed",
            content_hash: "sha256:seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    if !create::finalize_created(pool, sandbox_id, lifecycle, "on_node", None, true, None).await? {
        return Err(format!("sandbox {sandbox_id} refused to finish as {lifecycle}").into());
    }
    Ok(())
}

/// Insert the sandbox's `running` execution at `generation`, tracking
/// `pod_uid` (a blank one records none) and `pod_ip`; with `active` `false`,
/// then retire it (`retire::finish_generation`), keeping its `running`
/// state.
///
/// With an IP, a create's writes: the `creating` claim
/// (`claim::insert_creating_claim`, namespace `space`), then its pod
/// recorded (`materialize::record_pod_metadata`), which makes it `running`.
/// Without one, a started recovery's: the claim, its UID recorded if it has
/// one, the recovery claimed (`started_recovery::claim`) and completed as
/// `running` (`started_recovery::complete`).
///
/// Fails, naming the sandbox and the step, when a verb refused the row.
pub async fn insert_running_k8s_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    pod_uid: &str,
    pod_ip: Option<&str>,
    active: bool,
) -> TestDbResult<()> {
    let pod_uid = (!pod_uid.is_empty()).then_some(pod_uid);
    claim::insert_creating_claim(pool, sandbox_id, generation, pod_name, "space")
        .await?
        .ok_or_else(|| {
            format!(
                "sandbox {sandbox_id} refused the creating claim at {generation} (an active execution, the generation or the pod name is taken)"
            )
        })?;
    if pod_ip.is_some() {
        record_pod(pool, sandbox_id, generation, pod_uid, pod_ip).await?;
    } else {
        if pod_uid.is_some() {
            record_pod(pool, sandbox_id, generation, pod_uid, None).await?;
        }
        started_recovery::claim(pool, sandbox_id, generation, pod_uid.is_none(), 0)
            .await?
            .ok_or_else(|| format!("sandbox {sandbox_id} refused the recovery claim"))?;
        if started_recovery::complete(pool, sandbox_id, generation, "running", "recovering").await?
            != 1
        {
            return Err(format!("sandbox {sandbox_id} did not complete its recovery").into());
        }
    }
    if !active && !retire::finish_generation(pool, sandbox_id, generation, "running").await? {
        return Err(format!("sandbox {sandbox_id} did not retire {generation}").into());
    }
    Ok(())
}

/// Record `pod_uid` and `pod_ip` on the execution at `generation`, as a
/// create does once its pod exists.
async fn record_pod(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> TestDbResult<()> {
    if !materialize::record_pod_metadata(pool, sandbox_id, generation, pod_uid, pod_ip).await? {
        return Err(format!("sandbox {sandbox_id} refused the pod at {generation}").into());
    }
    Ok(())
}
