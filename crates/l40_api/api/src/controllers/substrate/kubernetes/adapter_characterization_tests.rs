//! Characterization tests for the Kubernetes substrate adapter: restore
//! hydration and generation-bound suspend, warm-pool adoption, and the
//! refusal and failure arms of execution create and teardown.
//!
//! Node-api calls go to the recording double in
//! [`pplx_space_node_api_sim::scripted_worker`], and Kubernetes calls go to
//! the one in [`super::scripted_test_doubles`] except in
//! `suspend_execution_resumes_retirement_of_a_committed_suspend`, which uses
//! the non-recording `tests::deleted_pod_kubernetes_client`. Every database
//! write lands in a per-test Postgres database. A pod no test intends to dial
//! carries a TEST-NET address that nothing answers on.

mod create_and_teardown;
mod create_readiness;
mod drain_recovery_gate;
mod durable_snapshot;
mod hydration_and_suspend;
mod pooled_adoption;
mod restoring_access;

use std::collections::BTreeMap;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_accounts::{Email, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_sim::WORKER_NODE;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_ID_ANNOTATION};
use pplx_space_sandbox_store::debug_reads;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use sqlx::PgPool;

use super::scripted_test_doubles::BoxError;
use super::*;
use crate::controllers::substrate::{ActorRef, CreateBootMode, SandboxResources, TemplateRef};

type TestResult = Result<(), BoxError>;

/// A documentation-range (TEST-NET-1) address for pods no test intends to
/// dial, so a regression that reaches for a runtime fails to connect instead
/// of reaching whatever listens on this host's loopback.
const UNDIALED_POD_IP: &str = "192.0.2.1";

/// The age limit the execution reads take for their `create_age_expired`
/// flag, which these tests don't read.
const IGNORED_AGE_SECS: i64 = 0;

/// The columns these tests vary on an active `sandbox_k8s_executions` row.
struct ExecutionSeed<'a> {
    generation: i64,
    pod_name: &'a str,
    pod_uid: Option<&'a str>,
    pod_ip: Option<&'a str>,
    k8s_node_name: Option<&'a str>,
    state: &'a str,
}

impl<'a> ExecutionSeed<'a> {
    fn running(pod_name: &'a str, pod_uid: &'a str) -> Self {
        Self {
            generation: 1,
            pod_name,
            pod_uid: Some(pod_uid),
            pod_ip: Some(UNDIALED_POD_IP),
            k8s_node_name: Some(WORKER_NODE),
            state: "running",
        }
    }
}

/// Seed the active execution through the writes production makes: each
/// earlier generation claimed and replaced, then this one claimed, the pod
/// it tracks recorded, and its state moved by the writer that moves it there
/// (the replacement's recovery CAS for `recovering`, the suspend commit for
/// `suspended`).
async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    seed: ExecutionSeed<'_>,
) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{
        claim, materialize, retire, suspend, transition,
    };

    for generation in 1..seed.generation {
        let replaced = format!("{}-replaced-g{generation}", seed.pod_name);
        claim::insert_creating_claim(pool, sandbox_id, generation, &replaced, "space")
            .await?
            .ok_or("an earlier generation's claim conflicted")?;
        if !retire::finish_generation(pool, sandbox_id, generation, "replaced").await? {
            return Err("no earlier generation to replace".into());
        }
    }
    claim::insert_creating_claim(pool, sandbox_id, seed.generation, seed.pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    if seed.state == "recovering"
        && transition::compare_and_set_active_state(
            pool,
            sandbox_id,
            seed.generation,
            "recovering",
            "creating",
        )
        .await?
            != 1
    {
        return Err("no creating claim to mark recovering".into());
    }
    if (seed.pod_uid.is_some() || seed.pod_ip.is_some())
        && !materialize::record_pod_metadata(
            pool,
            sandbox_id,
            seed.generation,
            seed.pod_uid,
            seed.pod_ip,
        )
        .await?
    {
        return Err("no execution to record the pod on".into());
    }
    if let Some(node_name) = seed.k8s_node_name
        && !materialize::record_node_name(pool, sandbox_id, node_name).await?
    {
        return Err("no active execution to record the node on".into());
    }
    if seed.state == "suspended" {
        let pod_uid = seed.pod_uid.ok_or("a committed suspend tracks a pod")?;
        if suspend::mark_committed(
            pool,
            sandbox_id,
            seed.generation,
            pod_uid,
            "suspended",
            "running",
        )
        .await?
            != 1
        {
            return Err("no running execution to commit the suspend on".into());
        }
    }
    let state = execution_row(pool, sandbox_id, seed.generation).await?.0;
    if state != seed.state {
        return Err(format!("seeded {state}, not {}", seed.state).into());
    }
    Ok(())
}

async fn sandbox_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> Result<String, BoxError> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .lifecycle)
}

/// `(state, active, pod_uid, pod_ip)` of one execution generation, with a
/// blank UID read as absent.
async fn execution_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(String, bool, Option<String>, Option<String>), BoxError> {
    let execution = debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == generation)
        .ok_or("no execution at that generation")?;
    Ok((
        execution.state,
        execution.active,
        execution.pod_uid.map(|uid| uid.as_str().to_owned()),
        execution.pod_ip,
    ))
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

/// A sandbox pod stamped with the identity annotations the create path writes.
pub(crate) fn sandbox_pod(
    pod_name: &str,
    pod_uid: &str,
    sandbox_id: SandboxId,
    generation: i64,
    phase: &str,
    pod_ip: Option<&str>,
) -> Pod {
    use k8s_openapi::api::core::v1::{PodSpec, PodStatus};
    Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(pod_name.to_string()),
            namespace: Some("space".to_string()),
            uid: Some(pod_uid.to_string()),
            annotations: Some(BTreeMap::from([
                (SANDBOX_ID_ANNOTATION.to_string(), sandbox_id.to_string()),
                (
                    SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
                    generation.to_string(),
                ),
            ])),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some(WORKER_NODE.to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            pod_ip: pod_ip.map(str::to_string),
            ..Default::default()
        }),
    }
}

/// The caller-owned inputs a create or a warm-pool claim borrows.
struct CreateInputs {
    actor: ActorRef,
    template: TemplateName,
    resources: SandboxResources,
    env: BTreeMap<String, String>,
    auto_lifecycle: AutoLifecyclePolicy,
    template_policy: NetworkPolicyV1,
}

impl CreateInputs {
    fn new() -> Self {
        Self {
            actor: ActorRef::new(
                UserId::from_uuid(Uuid::from_u128(0x10)),
                OrgId::from_uuid(Uuid::from_u128(0x1)),
                Email::parse("user@example.com".to_string()).expect("static email parses"),
            ),
            template: TemplateName::parse("seed").expect("static template name parses"),
            resources: SandboxResources {
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
            },
            env: BTreeMap::new(),
            auto_lifecycle: AutoLifecyclePolicy::default(),
            template_policy: NetworkPolicyV1::default(),
        }
    }

    fn template_ref(&self) -> TemplateRef<'_> {
        TemplateRef {
            template: &self.template,
            content_hash: Some("sha256:seed"),
            boot_mode: CreateBootMode::Fallthrough,
            runtime: "fc",
        }
    }

    fn create_request<'a>(
        &'a self,
        sandbox_id: SandboxId,
        template_ref: &'a TemplateRef<'a>,
    ) -> CreateExecutionRequest<'a> {
        CreateExecutionRequest {
            metric_identity: SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            actor: &self.actor,
            template_ref,
            resources: &self.resources,
            disk_io_limits: Default::default(),
            env: &self.env,
            auto_lifecycle: &self.auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &self.template_policy,
            template_network_policy_generation: 1,
            restore_from: None,
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        }
    }
}
