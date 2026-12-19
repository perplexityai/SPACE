//! The policy reference `GetNodeNetworkPolicyState` sends with each sandbox's
//! policy: what the sandbox's gateway is expected to install, named by the
//! owner whose generation it carries.

use super::*;
use crate::guarded_policy_writes::GuardedClusterPolicyWrites;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, network_policy_hash,
};
use pplx_space_template_model::TemplateName;

const HOST_IP: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 0, 0, 60);

async fn sandbox_states(
    fixture: &ClusterFixture,
    node: NodeId,
    sandboxes: &[SandboxId],
) -> TestResult<std::collections::BTreeMap<String, SandboxNetworkPolicyState>> {
    let response = fixture
        .service
        .get_node_network_policy_state(request_from_node(
            GetNodeNetworkPolicyStateRequest {
                node_id: node.to_string(),
                templates: Vec::new(),
                sandbox_ids: sandboxes.iter().map(ToString::to_string).collect(),
                role: Some(ProtoNodeRole::Worker as i32),
                guarded_read: true,
            },
            std::net::IpAddr::V4(HOST_IP),
        ))
        .await?
        .into_inner();
    Ok(response
        .sandboxes
        .into_iter()
        .map(|state| (state.sandbox_id.clone(), state))
        .collect())
}

/// While the cluster emits guarded writes, an inheritor's reference names its
/// template at the template's generation, and an override's names the
/// sandbox at its own. With the setting off, no policy carries one.
#[tokio::test(flavor = "current_thread")]
async fn each_sandbox_policy_names_the_reference_it_installs_while_emitting() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Emit;
    let pool = fixture.db.pool.clone();
    register_template(&fixture.service, "refs-base").await?;
    let template_policy = NetworkPolicyV1::allow_all();
    let template_generation =
        pplx_space_template_store::templates::replace_network_policy_if_present(
            &pool,
            &TemplateName::parse("refs-base")?,
            &template_policy,
            None,
        )
        .await?
        .expect("registered template is present");
    let host = NodeId::from_uuid(insert_k8s_node(&pool, HOST_IP, "worker").await?);
    let inheritor = SandboxId::new();
    seed_started_sandbox(&pool, inheritor, seeded_owner(), "refs-base", host, false).await?;
    let overridden = SandboxId::new();
    let override_policy = NetworkPolicyV1::deny_all();
    create_sandbox(
        &pool,
        overridden,
        seeded_owner(),
        "k8s",
        "refs-base",
        Some(&serde_json::to_value(&override_policy)?),
    )
    .await?;
    start_created_sandbox_on(&pool, overridden, host, false).await?;

    let states = sandbox_states(&fixture, host, &[inheritor, overridden]).await?;
    assert_eq!(
        states[&inheritor.to_string()].expected_policy_ref,
        EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            "refs-base",
            u64::try_from(template_generation)?,
            network_policy_hash(&template_policy),
        )?
        .to_string()
    );
    let override_state = &states[&overridden.to_string()];
    assert_eq!(
        override_state.expected_policy_ref,
        EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            overridden.to_string(),
            override_state.generation,
            network_policy_hash(&override_policy),
        )?
        .to_string()
    );

    fixture.service.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Off;
    let states = sandbox_states(&fixture, host, &[inheritor, overridden]).await?;
    assert!(
        states
            .values()
            .all(|state| state.expected_policy_ref.is_empty()),
        "with the setting off, no policy names a reference: {states:?}"
    );
    Ok(())
}
