use std::collections::BTreeMap;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_accounts::{Email, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_template_model::TemplateName;
use uuid::Uuid;

use super::*;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::{
    ActorRef, CreateBootMode, CreateExecutionRequest, PooledExecutionClaim,
    PooledExecutionClaimRequest, SandboxResources, TemplateRef,
};

fn actor() -> ActorRef {
    ActorRef::new(
        UserId::from_uuid(Uuid::from_u128(1)),
        OrgId::from_uuid(Uuid::from_u128(2)),
        Email::parse("user@example.com".to_string()).unwrap(),
    )
}

/// The structural guarantee: a cold create and a warm-pool adoption built
/// from equivalent inputs resolve to byte-identical per-sandbox setup. If a
/// new setup field is added but only wired into one path's resolver, this
/// equality breaks.
fn assert_cold_matches_adoption(
    network_policy_override: Option<&NetworkPolicyV1>,
    auto_lifecycle: &AutoLifecyclePolicy,
    template_network_policy: &NetworkPolicyV1,
) {
    let actor = actor();
    let env: BTreeMap<String, String> = BTreeMap::new();
    let template = TemplateName::parse("seed").unwrap();
    let resources = SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let template_ref = TemplateRef {
        template: &template,
        content_hash: Some("hash"),
        boot_mode: CreateBootMode::Fallthrough,
        runtime: "fc",
    };

    let cold = CreateExecutionRequest {
        usage_owner_json: None,
        metric_identity: SandboxApiMetricIdentity::native("create"),
        sandbox_id: SandboxId::from_uuid(Uuid::from_u128(3)),
        actor: &actor,
        template_ref: &template_ref,
        resources: &resources,
        env: &env,
        auto_lifecycle,
        network_policy_override,
        network_policy_generation: 1,
        template_network_policy,
        template_network_policy_generation: 7,
        disk_io_limits: Default::default(),
        restore_from: None,
        wait_until_ready: true,
        command_ready_wait: None,
        volume_encryption: false,
        node_pool: None,
        gpu: None,
        client_id: None,
        memory_declared: false,
    };

    let pooled = PooledExecutionClaimRequest {
        usage_owner_json: None,
        metric_identity: SandboxApiMetricIdentity::native("create"),
        actor: &actor,
        template: "seed",
        content_hash: Some("hash"),
        template_release_id: None,
        runtime: "fc",
        vcpu: None,
        memory_mib: None,
        env: &env,
        auto_lifecycle,
        network_policy_override,
        network_policy_generation: 1,
        template_network_policy,
        template_network_policy_generation: 7,
        volume_encryption: false,
        client_id: None,
    };
    let claim = PooledExecutionClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: Some(Uuid::now_v7()),
        sandbox_id: SandboxId::new(),
        content_hash: "hash".to_string(),
        template_release_id: None,
        pod_name: "space-sbx-test-g1".to_string(),
        pod_uid: None,
        execution_generation: 1,
        pod_ip: "10.0.0.2".to_string(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: Default::default(),
        active_node_id: None,
        route_identity: None,
    };

    assert_eq!(
        PerSandboxSetup::from_create_request(&cold),
        PerSandboxSetup::from_claim_request(&pooled, &claim),
        "warm-pool adoption must resolve the same per-sandbox setup as a cold create"
    );
}

#[test]
fn adoption_inherits_template_network_policy_setup_like_cold() {
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let template_policy = NetworkPolicyV1::deny_all();
    assert_cold_matches_adoption(None, &auto_lifecycle, &template_policy);
}

#[test]
fn adoption_applies_network_policy_override_setup_like_cold() {
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let template_policy = NetworkPolicyV1::deny_all();
    let override_policy = NetworkPolicyV1::allow_all();
    assert_cold_matches_adoption(Some(&override_policy), &auto_lifecycle, &template_policy);
}

#[test]
fn setup_captures_owner_and_effective_policy() {
    let actor = actor();
    let template_policy = NetworkPolicyV1::deny_all();
    let override_policy = NetworkPolicyV1::allow_all();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let mut env = BTreeMap::new();
    env.insert("SANDBOX_TYPE".to_string(), "example-workload".to_string());
    let setup = PerSandboxSetup::resolve(
        &actor,
        EnvMap::try_from(env).unwrap(),
        &auto_lifecycle,
        Some(&override_policy),
        &template_policy,
        true,
        Default::default(),
        None,
    );
    assert!(setup.volume_encryption);
    assert_eq!(setup.sandbox_owner, actor.sandbox_owner);
    assert_eq!(setup.process_env.as_map().len(), 1);
    assert!(!format!("{setup:?}").contains("example-workload"));
    assert_eq!(setup.network_policy.effective_policy, override_policy);
    assert_eq!(
        setup.network_policy.override_policy.as_ref(),
        Some(&override_policy)
    );
    assert_eq!(setup.network_policy.authority, PolicyAuthority::Cluster);
    assert_eq!(
        setup.node_fs,
        NodeFilesystemSetup::EnsureArtifactDirPermissions
    );
}

#[test]
fn runtime_metadata_wires_gvisor_and_gpu_orthogonally() {
    let actor = actor();
    let template_policy = NetworkPolicyV1::deny_all();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let setup = PerSandboxSetup::resolve(
        &actor,
        EnvMap::default(),
        &auto_lifecycle,
        None,
        &template_policy,
        false,
        Default::default(),
        None,
    );
    let cold = setup.into_cold_pod_metadata(1).unwrap();
    let resources = SandboxResources {
        vcpu: Some(4),
        memory_mib: Some(8192),
        disk_mib: None,
    };
    let gvisor_cfg = pplx_space_sandbox_pod::SandboxGvisorPodConfig::default();
    let gpu_spec = pplx_space_sandbox_pod::SandboxGpuPodSpec::new(2)
        .with_kueue_queue_name("space-gpu-eval")
        .with_kueue_priority_class("space-gpu-preemptible")
        .with_active_deadline_seconds(14_400);

    // gVisor without GPU
    let gvisor_cpu = cold.runtime_metadata(
        &resources,
        false,
        Some(pplx_space_execution_spec::RuntimeKind::Gvisor),
        Some(&gvisor_cfg),
        None,
    );
    assert_eq!(
        gvisor_cpu.runtime_kind,
        Some(pplx_space_execution_spec::RuntimeKind::Gvisor)
    );
    assert!(gvisor_cpu.gvisor.is_some());
    assert!(gvisor_cpu.gpu.is_none());

    // GPU without gVisor (e.g. Cloud Hypervisor / Firecracker)
    let ch_gpu = cold.runtime_metadata(
        &resources,
        false,
        Some(pplx_space_execution_spec::RuntimeKind::CloudHypervisor),
        None,
        Some(&gpu_spec),
    );
    assert_eq!(
        ch_gpu.runtime_kind,
        Some(pplx_space_execution_spec::RuntimeKind::CloudHypervisor)
    );
    assert!(ch_gpu.gvisor.is_none());
    assert_eq!(ch_gpu.gpu.map(|spec| spec.gpu_count), Some(2));

    // gVisor + GPU together
    let gvisor_gpu = cold.runtime_metadata(
        &resources,
        false,
        Some(pplx_space_execution_spec::RuntimeKind::Gvisor),
        Some(&gvisor_cfg),
        Some(&gpu_spec),
    );
    assert_eq!(
        gvisor_gpu.runtime_kind,
        Some(pplx_space_execution_spec::RuntimeKind::Gvisor)
    );
    assert!(gvisor_gpu.gvisor.is_some());
    assert_eq!(gvisor_gpu.gpu.map(|spec| spec.gpu_count), Some(2));
}
