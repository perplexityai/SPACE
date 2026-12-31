//! The policy reference `GetNodeNetworkPolicyState` sends with each sandbox's
//! policy: what the sandbox's gateway is expected to install, named by the
//! owner whose generation it carries, and with each template's default. A
//! node's published applied reference is compared with a sandbox's.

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

/// While the cluster emits guarded writes, a template's default carries its
/// reference at its generation, the one its inheritors carry. With the
/// setting off, or at generation zero, it carries none.
#[tokio::test(flavor = "current_thread")]
async fn each_template_default_names_its_reference_while_emitting() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    register_template(&fixture.service, "refs-base").await?;
    let policy = NetworkPolicyV1::allow_all();
    let generation = pplx_space_template_store::templates::replace_network_policy_if_present(
        &pool,
        &TemplateName::parse("refs-base")?,
        &policy,
        None,
    )
    .await?
    .expect("registered template is present");
    let host = NodeId::from_uuid(insert_k8s_node(&pool, HOST_IP, "worker").await?);
    let expected = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "refs-base",
        u64::try_from(generation)?,
        network_policy_hash(&policy),
    )?
    .to_string();

    for (writes, zeroed, reference) in [
        (GuardedClusterPolicyWrites::Emit, false, expected.as_str()),
        (GuardedClusterPolicyWrites::Off, false, ""),
        (GuardedClusterPolicyWrites::Emit, true, ""),
    ] {
        if zeroed {
            sqlx::query("UPDATE templates SET network_policy_generation = 0 WHERE name = $1")
                .bind("refs-base")
                .execute(&pool)
                .await?;
        }
        fixture.service.guarded_cluster_policy_writes = writes;
        let response = fixture
            .service
            .get_node_network_policy_state(request_from_node(
                GetNodeNetworkPolicyStateRequest {
                    node_id: host.to_string(),
                    templates: vec!["refs-base".to_owned()],
                    sandbox_ids: Vec::new(),
                    role: Some(ProtoNodeRole::Worker as i32),
                    guarded_read: true,
                },
                std::net::IpAddr::V4(HOST_IP),
            ))
            .await?
            .into_inner();
        let [state] = response.templates.as_slice() else {
            return Err(format!("one template is answered: {response:?}").into());
        };
        assert_eq!(state.expected_policy_ref, reference, "{writes:?} {zeroed}");
    }
    Ok(())
}

/// A cluster-authority report from `host` that `sandbox`'s gateway installed
/// `policy` at `generation` from `source`, naming `reference`.
async fn publish_report(
    service: &ClusterApiService,
    host: NodeId,
    sandbox: SandboxId,
    generation: u64,
    source: pplx_space_net_common::proto::NetworkPolicySource,
    reference: &EffectiveNetworkPolicyRef,
    policy: &NetworkPolicyV1,
) -> TestResult {
    let report = PublishedSandboxState {
        template: Some("refs-base".to_string()),
        observed_network_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(policy)),
        observed_network_policy_generation: generation,
        observed_network_policy_source: source as i32,
        observed_network_policy_authority: pplx_space_policy_authority::PolicyAuthority::Cluster
            .as_proto_i32(),
        observed_network_policy_ref: reference.to_string(),
        ..published_sandbox_state(sandbox, "started")
    };
    service
        .publish_node_state(request_from_node(
            PublishNodeStateRequest {
                node_id: host.to_string(),
                role: Some(ProtoNodeRole::Worker as i32),
                sandboxes: vec![report],
                ..PublishNodeStateRequest::default()
            },
            std::net::IpAddr::V4(HOST_IP),
        ))
        .await?;
    Ok(())
}

/// The sandbox's own reference for `policy` at `generation`.
fn sandbox_ref(
    sandbox: SandboxId,
    generation: u64,
    policy: &NetworkPolicyV1,
) -> TestResult<EffectiveNetworkPolicyRef> {
    Ok(EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        sandbox.to_string(),
        generation,
        network_policy_hash(policy),
    )?)
}

/// A report that `sandbox`'s gateway installed its override `policy` at
/// `generation`, naming its reference.
async fn publish_applied(
    service: &ClusterApiService,
    host: NodeId,
    sandbox: SandboxId,
    generation: u64,
    policy: &NetworkPolicyV1,
) -> TestResult {
    publish_report(
        service,
        host,
        sandbox,
        generation,
        pplx_space_net_common::proto::NetworkPolicySource::Override,
        &sandbox_ref(sandbox, generation, policy)?,
        policy,
    )
    .await
}

/// While the cluster emits guarded writes, a node's report of the policy a
/// sandbox's gateway installed at the expected generation is recorded only
/// when the reference it names is the expected one. Other content, or a
/// reference at another generation than the report, retires the earlier
/// observation. A report at another generation is recorded. With the setting
/// off the same report is recorded.
#[tokio::test(flavor = "current_thread")]
async fn an_applied_policy_is_observed_only_under_the_expected_reference() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Emit;
    let pool = fixture.db.pool.clone();
    register_template(&fixture.service, "refs-base").await?;
    let host = NodeId::from_uuid(insert_k8s_node(&pool, HOST_IP, "worker").await?);
    let sandbox = SandboxId::new();
    let stored = NetworkPolicyV1::deny_all();
    create_sandbox(
        &pool,
        sandbox,
        seeded_owner(),
        "k8s",
        "refs-base",
        Some(&serde_json::to_value(&stored)?),
    )
    .await?;
    start_created_sandbox_on(&pool, sandbox, host, false).await?;
    let generation =
        sandbox_states(&fixture, host, &[sandbox]).await?[&sandbox.to_string()].generation;
    let element = format!("sandbox:{}", sandbox.as_uuid());
    let observed = || {
        pplx_space_sandbox_teardown::test_support::facet_status(
            &pool,
            host,
            pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
            &element,
        )
    };

    publish_applied(&fixture.service, host, sandbox, generation, &stored).await?;
    let matching = observed().await?.ok_or("the matching report is observed")?;
    assert_eq!(
        matching.observed_generation,
        Some(i64::try_from(generation)?)
    );

    publish_applied(
        &fixture.service,
        host,
        sandbox,
        generation,
        &NetworkPolicyV1::allow_all(),
    )
    .await?;
    assert!(
        observed().await?.is_none(),
        "other content retires the earlier observation"
    );

    publish_applied(&fixture.service, host, sandbox, generation, &stored).await?;
    publish_report(
        &fixture.service,
        host,
        sandbox,
        generation,
        pplx_space_net_common::proto::NetworkPolicySource::Override,
        &sandbox_ref(sandbox, generation + 1, &stored)?,
        &stored,
    )
    .await?;
    assert!(
        observed().await?.is_none(),
        "a reference at another generation than the report retires it"
    );

    // Another generation is recorded, so the status shows it stale.
    publish_applied(&fixture.service, host, sandbox, generation + 1, &stored).await?;
    let elsewhere = observed()
        .await?
        .ok_or("the other generation is observed")?;
    assert_eq!(
        elsewhere.observed_generation,
        Some(i64::try_from(generation + 1)?)
    );

    fixture.service.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Off;
    publish_applied(
        &fixture.service,
        host,
        sandbox,
        generation,
        &NetworkPolicyV1::allow_all(),
    )
    .await?;
    let unchecked = observed().await?.ok_or("the report is observed")?;
    assert_ne!(unchecked.observed_payload, matching.observed_payload);
    Ok(())
}

/// An inheritor whose gateway still holds an override at the template's
/// generation, after the cluster cleared the override, is recorded under the
/// override, so its status shows stale rather than the template's earlier
/// observation.
#[tokio::test(flavor = "current_thread")]
async fn an_override_at_the_templates_generation_replaces_its_observation() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    fixture.service.guarded_cluster_policy_writes = GuardedClusterPolicyWrites::Emit;
    let pool = fixture.db.pool.clone();
    register_template(&fixture.service, "refs-base").await?;
    let template_policy = NetworkPolicyV1::allow_all();
    let template_generation = u64::try_from(
        pplx_space_template_store::templates::replace_network_policy_if_present(
            &pool,
            &TemplateName::parse("refs-base")?,
            &template_policy,
            None,
        )
        .await?
        .expect("registered template is present"),
    )?;
    let host = NodeId::from_uuid(insert_k8s_node(&pool, HOST_IP, "worker").await?);
    let inheritor = SandboxId::new();
    seed_started_sandbox(&pool, inheritor, seeded_owner(), "refs-base", host, false).await?;
    let element = format!("sandbox:{}", inheritor.as_uuid());
    let observed = || {
        pplx_space_sandbox_teardown::test_support::facet_status(
            &pool,
            host,
            pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
            &element,
        )
    };
    publish_report(
        &fixture.service,
        host,
        inheritor,
        template_generation,
        pplx_space_net_common::proto::NetworkPolicySource::Template,
        &EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            "refs-base",
            template_generation,
            network_policy_hash(&template_policy),
        )?,
        &template_policy,
    )
    .await?;
    let template = observed().await?.ok_or("the template report is observed")?;
    let observed_source = || async {
        let [state] = <[_; 1]>::try_from(
            pplx_space_sandbox_teardown::direct::observed_reads::observed_states(
                &pool,
                &[inheritor],
                pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
            )
            .await?,
        )
        .map_err(|rows| format!("{} observed states of {inheritor}", rows.len()))?;
        TestResult::<_>::Ok(state.observed_network_policy_source)
    };
    assert_eq!(observed_source().await?.as_deref(), Some("template"));

    let held = NetworkPolicyV1::deny_all();
    publish_applied(
        &fixture.service,
        host,
        inheritor,
        template_generation,
        &held,
    )
    .await?;

    let after = observed().await?.ok_or("the override report is observed")?;
    assert_ne!(after.observed_payload, template.observed_payload);
    assert_eq!(
        after.observed_generation,
        Some(i64::try_from(template_generation)?)
    );
    // The status compares this source with the desired one, so it reads stale.
    assert_eq!(observed_source().await?.as_deref(), Some("override"));
    Ok(())
}
