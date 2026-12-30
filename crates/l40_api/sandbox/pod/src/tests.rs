fn placement_template() -> pplx_space_node_model::TemplateCompatSpec {
    pplx_space_node_model::TemplateCompatSpec {
        name: pplx_space_template_model::TemplateName::parse("seed").unwrap(),
        org_id: None,
        visibility: pplx_space_template_model::TemplateVisibility::Generic,
    }
}

fn node_group(name: &str) -> NodeGroupName {
    NodeGroupName::parse(name).unwrap()
}

fn shared_group(name: &str) -> pplx_space_node_model::NodeGroup {
    pplx_space_node_model::NodeGroup {
        id: pplx_space_node_model::NodeGroupId::new(),
        name: node_group(name),
        policy: pplx_space_node_model::NodeGroupPolicy::Generic { is_default: false },
        template_allowlist: std::collections::BTreeSet::new(),
    }
}

fn dedicated_group(name: &str, org_id: OrgId) -> pplx_space_node_model::NodeGroup {
    pplx_space_node_model::NodeGroup {
        id: pplx_space_node_model::NodeGroupId::new(),
        name: node_group(name),
        policy: pplx_space_node_model::NodeGroupPolicy::Dedicated {
            org_id,
            template_policy: pplx_space_node_model::NodeGroupTemplatePolicy::Default,
        },
        template_allowlist: std::collections::BTreeSet::new(),
    }
}

/// A placement for an org-specific template — the shape whose whole point is
/// that shared capacity is never offered. Distinct from a *generic* template
/// resolved to a dedicated-only candidate set, which renders the same boundary
/// for a different reason and is what `dedicated_node_group_placement(false)`
/// builds.
fn org_specific_node_group_placement() -> NodeGroupPlacement {
    let org = TEST_ORG_ID;
    let template = pplx_space_node_model::TemplateCompatSpec {
        name: pplx_space_template_model::TemplateName::parse(ORG_SPECIFIC_TEMPLATE).unwrap(),
        org_id: Some(org),
        visibility: pplx_space_template_model::TemplateVisibility::OrgSpecific,
    };
    NodeGroupPlacement::for_caller(
        Some(org),
        &template,
        &[dedicated_group("acme-dedicated", org)],
    )
    .unwrap()
}

fn shared_node_group_placement() -> NodeGroupPlacement {
    NodeGroupPlacement::for_caller(
        Some(TEST_ORG_ID),
        &placement_template(),
        &[shared_group("workers")],
    )
    .unwrap()
}

/// Placement whose candidate set is the caller's own dedicated group plus,
/// optionally, shared capacity. `include_shared` mirrors the generic-template
/// (may spill) versus org-specific-template (dedicated only) split.
fn dedicated_node_group_placement(include_shared: bool) -> NodeGroupPlacement {
    let org = TEST_ORG_ID;
    let mut candidates = vec![dedicated_group("acme-dedicated", org)];
    if include_shared {
        candidates.push(shared_group("workers"));
    }
    NodeGroupPlacement::for_caller(Some(org), &placement_template(), &candidates).unwrap()
}

use std::collections::BTreeMap;

use super::*;
use pplx_space_accounts::OrgId;
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage,
};
use pplx_space_node_model::NodeGroupName;
use pplx_space_template_model::TemplateCachePartition;

const TEST_SANDBOX_ID: pplx_space_sandbox_model::SandboxId =
    pplx_space_sandbox_model::SandboxId::from_uuid(Uuid::from_u128(
        0x019de67463d77ef0a5888e106a878093,
    ));
const TEST_POOL_SANDBOX_ID: pplx_space_sandbox_model::SandboxId =
    pplx_space_sandbox_model::SandboxId::from_uuid(Uuid::from_u128(
        0x019e5f38cd2e7400b3c8e33ae36692d7,
    ));
const TEST_USER_ID: pplx_space_accounts::UserId =
    pplx_space_accounts::UserId::from_uuid(Uuid::from_u128(0x00000000000000000000000000000020));
const TEST_ORG_ID: pplx_space_accounts::OrgId =
    pplx_space_accounts::OrgId::from_uuid(Uuid::from_u128(0x00000000000000000000000000000002));
const TEST_POOL_SLOT_ID: Uuid = Uuid::from_u128(0x019e5f38c3387c13a8d4587fd9fd8dd5);
const TEST_POOL_CONFIG_ID: Uuid = Uuid::from_u128(0x019e5f38c76e7e229b2fe389cc9dc6b3);
// This stable fixture is independent of deployed template releases.
const ORG_SPECIFIC_TEMPLATE: &str = "acme-secret";
// This stable fixture is independent of deployed template releases.
const TEST_CONTENT_HASH: &str =
    "sha256:969f3d03c5e44174169acb4fc5a8019590338e04aa48e5c11f0fd2e10716e254";

static TEST_EXTRA_NODE_SELECTOR_LABELS: std::sync::LazyLock<BTreeMap<String, String>> =
    std::sync::LazyLock::new(|| {
        BTreeMap::from([
            (
                "node.kubernetes.io/space-enabled".to_string(),
                "true".to_string(),
            ),
            (
                "space.pplx.net/subnet-tier".to_string(),
                "secondary".to_string(),
            ),
            ("workload".to_string(), "workers".to_string()),
        ])
    });
fn test_sandbox_owner() -> SandboxOwner {
    SandboxOwner::platform_user(TEST_USER_ID)
}

fn test_pod_config() -> SandboxPodConfig<'static> {
    SandboxPodConfig {
        namespace: "space",
        sandbox_image: DEFAULT_SANDBOX_POD_IMAGE,
        runtime_class_name: DEFAULT_SANDBOX_RUNTIME_CLASS,
        sandbox_node_selector_key: "space.pplx.net/node-pool",
        sandbox_node_selector_value: "workers",
        extra_node_selector_labels: &TEST_EXTRA_NODE_SELECTOR_LABELS,
        internal_secret_name: DEFAULT_SANDBOX_INTERNAL_SECRET_NAME,
        internal_token_key: DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY,
        internal_control_token_key: DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY,
        ssd_headroom_tier_affinity: DEFAULT_SANDBOX_SSD_HEADROOM_TIER_AFFINITY,
        restore_source_node_hard_pin: DEFAULT_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN,
        node_services_ready_affinity: DEFAULT_SANDBOX_NODE_SERVICES_READY_AFFINITY,
        sandbox_resource_requests: false,
        sandbox_memory_headroom_guest_mib_per_mib: None,
    }
}

#[test]
fn parse_node_selector_labels_parses_trimmed_pairs() {
    let labels =
        parse_node_selector_labels(" node.kubernetes.io/space-enabled = true , workload=workers ,")
            .unwrap();

    assert_eq!(
        labels,
        BTreeMap::from([
            (
                "node.kubernetes.io/space-enabled".to_string(),
                "true".to_string()
            ),
            ("workload".to_string(), "workers".to_string()),
        ])
    );
}

#[test]
fn parse_node_selector_labels_empty_is_empty_map() {
    assert!(parse_node_selector_labels("").unwrap().is_empty());
    assert!(parse_node_selector_labels("  , ").unwrap().is_empty());
}

#[test]
fn parse_node_selector_labels_rejects_entry_without_equals() {
    assert_eq!(
        parse_node_selector_labels("workload"),
        Err(NodeSelectorLabelsParseError::MissingEquals {
            entry: "workload".to_string(),
        })
    );
}

#[test]
fn parse_node_selector_labels_rejects_empty_key() {
    assert_eq!(
        parse_node_selector_labels("=workers"),
        Err(NodeSelectorLabelsParseError::EmptyKey {
            entry: "=workers".to_string(),
        })
    );
}

#[test]
fn build_sandbox_pod_merges_extra_node_selector_labels() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Pooled {
            common: test_common("space-sbx-pool-g1", TEST_POOL_SANDBOX_ID, 1, &env),
            pool: SandboxPoolPodMetadata {
                slot_id: TEST_POOL_SLOT_ID,
                config_id: TEST_POOL_CONFIG_ID,
                vcpu: VcpuCount::try_from_u32(2).unwrap(),
                memory: MemorySize::mib(8192).unwrap(),
                disk_mib: None,
                disk_io_limits: Default::default(),
            },
            node_group_placement: None,
            network_policy: None,
        },
    );

    let selector = pod.spec.unwrap().node_selector.unwrap();
    assert_eq!(
        selector,
        BTreeMap::from([
            (
                "space.pplx.net/node-pool".to_string(),
                "workers".to_string()
            ),
            (
                "node.kubernetes.io/space-enabled".to_string(),
                "true".to_string()
            ),
            (
                "space.pplx.net/subnet-tier".to_string(),
                "secondary".to_string()
            ),
            ("workload".to_string(), "workers".to_string()),
        ])
    );
}

/// The layering contract every node filter depends on: `build_sandbox_pod`
/// renders the shared base selector and adds *only* the create-time
/// isolation-pool pin, when the request carries one.
///
/// Scoped to the layering on purpose. Both sides of the comparison call
/// `base_node_selector()`, so this says nothing about what the base contains
/// — that is pinned against literal maps by
/// `build_sandbox_pod_merges_extra_node_selector_labels` above and by
/// `node_selector::tests`. What only this test can catch is a third
/// contributor sneaking into the rendered map, which would make every filter
/// that composes the base disagree with the pod the scheduler actually sees.
#[test]
fn rendered_pod_node_selector_is_the_base_selector_plus_the_pool_pin() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let base = config.base_node_selector().into_labels();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);

    let unpinned = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-unpinned-g1", TEST_SANDBOX_ID, 1, &env),
            runtime,
            node_pool: None,
            node_group_placement: None,
        },
    );
    let unpinned_selector = unpinned.spec.unwrap().node_selector.unwrap();
    assert_eq!(
        unpinned_selector, base,
        "an unpinned create must render the base selector unchanged"
    );
    // Literal anchor for the OnDemand shape: the comparison above holds even
    // if `base_node_selector` is wrong, since both sides call it. The
    // pre-existing literal assertion covers Pooled only.
    assert_eq!(
        unpinned_selector,
        BTreeMap::from([
            (
                "space.pplx.net/node-pool".to_string(),
                "workers".to_string()
            ),
            (
                "node.kubernetes.io/space-enabled".to_string(),
                "true".to_string()
            ),
            (
                "space.pplx.net/subnet-tier".to_string(),
                "secondary".to_string()
            ),
            ("workload".to_string(), "workers".to_string()),
        ])
    );

    let pool = NodePoolName::parse("isolated-test-pool").unwrap();
    let pinned = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-placed-g1", TEST_SANDBOX_ID, 1, &env),
            runtime,
            node_pool: Some(&pool),
            node_group_placement: None,
        },
    );
    let mut base_plus_pin = base.clone();
    base_plus_pin.insert(
        SANDBOX_PLACEMENT_POOL_LABEL_KEY.to_string(),
        "isolated-test-pool".to_string(),
    );
    assert_eq!(
        pinned.spec.unwrap().node_selector.unwrap(),
        base_plus_pin,
        "a pool-pinned create must add exactly the pool entry to the base selector"
    );
}

/// The pool pin is layered *after* the base selector, so it wins the pool key.
///
/// Only reachable by misconfiguration — an operator putting the pool
/// discriminator into `SPACE_SANDBOX_NODE_SELECTOR_LABELS` — but the
/// precedence decides where a pinned sandbox lands, so it should be the
/// documented one rather than whichever the composition order happens to give.
#[test]
fn the_pool_pin_overrides_an_extra_label_on_the_pool_key() {
    let env = BTreeMap::new();
    let extra = BTreeMap::from([(
        SANDBOX_PLACEMENT_POOL_LABEL_KEY.to_string(),
        "some-other-pool".to_string(),
    )]);
    let config = SandboxPodConfig {
        extra_node_selector_labels: &extra,
        ..test_pod_config()
    };
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pool = NodePoolName::parse("isolated-test-pool").unwrap();

    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-placed-g1", TEST_SANDBOX_ID, 1, &env),
            runtime,
            node_pool: Some(&pool),
            node_group_placement: None,
        },
    );

    assert_eq!(
        pod.spec
            .unwrap()
            .node_selector
            .unwrap()
            .get(SANDBOX_PLACEMENT_POOL_LABEL_KEY)
            .map(String::as_str),
        Some("isolated-test-pool"),
        "the create-time pin must decide the pool, not a configured extra label"
    );
}

#[test]
fn ssd_headroom_tier_buckets_free_fraction_by_usage_thresholds() {
    // (free_fraction, expected tier). Thresholds are easier to read as
    // disk usage (= 1 - free): < 80% -> 3, 80–90% -> 2, 90–95% -> 1,
    // >= 95% -> 0.
    for (free, tier) in [
        (1.00, 3), // empty fs
        (0.50, 3), // 50% used
        (0.21, 3), // 79% used
        (0.20, 2), // exactly 80% used
        (0.15, 2), // 85% used
        (0.10, 1), // exactly 90% used
        (0.06, 1), // 94% used
        (0.05, 0), // exactly 95% used
        (0.00, 0), // full
    ] {
        assert_eq!(
            SsdHeadroomTier::from_free_fraction(free).as_u8(),
            tier,
            "free fraction {free} must map to tier {tier}"
        );
    }
    // Nonsense measurements clamp to the conservative (near-full) end.
    assert_eq!(SsdHeadroomTier::from_free_fraction(f64::NAN).as_u8(), 0);
    assert_eq!(
        SsdHeadroomTier::from_free_fraction(f64::INFINITY).as_u8(),
        0
    );
    assert_eq!(SsdHeadroomTier::from_free_fraction(-0.3).as_u8(), 0);
    assert_eq!(SsdHeadroomTier::from_free_fraction(1.7).as_u8(), 3);
    assert_eq!(SsdHeadroomTier::MAX.to_string(), "3");
}

#[test]
fn ssd_headroom_terms_flatten_healthy_and_steepen_toward_disk_gate() {
    let terms: Vec<_> = ssd_headroom_tier_preferred_terms().collect();
    // One term per non-zero tier (`1..=MAX`); the near-full tier 0 emits
    // none.
    assert_eq!(terms.len(), usize::from(SsdHeadroomTier::MAX.as_u8()));
    for term in &terms {
        let expressions = term.preference.match_expressions.as_ref().unwrap();
        assert_eq!(expressions.len(), 1);
        let expression = expressions.first().expect("one SSD tier expression");
        assert_eq!(expression.key, SSD_HEADROOM_TIER_LABEL);
        assert_eq!(expression.operator, "In");
    }

    let weight_for = |tier: u8| -> Option<i32> {
        let want = tier.to_string();
        terms.iter().find_map(|term| {
            let expression = term.preference.match_expressions.as_ref()?.first()?;
            (expression.key == SSD_HEADROOM_TIER_LABEL
                && expression
                    .values
                    .as_ref()
                    .is_some_and(|vs| vs.contains(&want)))
            .then_some(term.weight)
        })
    };

    // The healthy band (the single top tier) scores the flat healthy
    // weight: a nearly-empty node never out-attracts the working bulk.
    assert_eq!(
        weight_for(SsdHeadroomTier::MAX.as_u8()),
        Some(SSD_HEADROOM_HEALTHY_WEIGHT)
    );
    // The sub-healthy tiers fall steeply and monotonically toward the disk
    // gate (the convex `healthy × (tier / max)²` ramp); the near-full tier
    // carries no preference at all. Tier 2 stays out of the healthy term on
    // purpose: the value `"2"` collides with a legacy *healthy* decile, but
    // a new-scheme `"2"` is a filling 80–90% node and must not score
    // healthy (see `SSD_HEADROOM_LEGACY_DECILE_MAX`).
    assert_eq!(weight_for(2), Some(22));
    assert_eq!(weight_for(1), Some(5));
    assert_eq!(weight_for(0), None);
    assert!(weight_for(1).unwrap() < weight_for(2).unwrap());
    assert!(weight_for(2).unwrap() < SSD_HEADROOM_HEALTHY_WEIGHT);

    // Rollout safety: a worker still carrying an old `0..=10` free-space
    // label (`4..=10`) keeps the healthy weight rather than matching no term
    // and dropping to zero — otherwise a mixed-version fleet would invert
    // the bias toward fuller nodes.
    for legacy in SsdHeadroomTier::MAX.as_u8()..=SSD_HEADROOM_LEGACY_DECILE_MAX {
        assert_eq!(
            weight_for(legacy),
            Some(SSD_HEADROOM_HEALTHY_WEIGHT),
            "legacy decile label {legacy} must still score the healthy weight"
        );
    }

    // Even the healthy weight stays below the weight-100 source-node and
    // default template-cache preferences.
    assert!(
        terms
            .iter()
            .all(|term| term.weight < RESTORE_SOURCE_NODE_PREFERENCE_WEIGHT)
    );
}

fn preferred_scheduling_terms(pod: &Pod) -> Vec<PreferredSchedulingTerm> {
    pod.spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .preferred_during_scheduling_ignored_during_execution
                .clone()
        })
        .unwrap_or_default()
}

fn required_node_selector_terms(pod: &Pod) -> Vec<NodeSelectorTerm> {
    pod.spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .clone()
        })
        .map(|selector| selector.node_selector_terms)
        .unwrap_or_default()
}

fn on_demand_request<'a>(
    common: SandboxPodCommon<'a>,
    runtime: SandboxRuntimePodMetadata<'a>,
) -> SandboxPodRequest<'a> {
    SandboxPodRequest::OnDemand {
        common,
        runtime,
        node_pool: None,
        node_group_placement: None,
    }
}

/// The activating client every test runtime is attributed to, so the golden
/// pod snapshots show the `space.pplx.net/client-id` label.
static TEST_CLIENT_ID: std::sync::LazyLock<pplx_space_accounts::ClientId> =
    std::sync::LazyLock::new(|| pplx_space_accounts::ClientId::from_header(Some("example-client")));

/// Exhaustive `SandboxRuntimePodMetadata` literal for tests to mutate or
/// struct-update from. Neither pod-render type derives `Default` (every field
/// is meant to be considered at the call site), so this is the one place the
/// common test values (cluster-authority policies, no vcpu/memory/disk pin, no
/// volume encryption) are written out; callers that need a different value
/// override it via `..test_runtime(...)`.
fn test_runtime<'a>(
    sandbox_owner: &'a SandboxOwner,
    auto_lifecycle_json: &'a str,
    network_policy_json: &'a str,
) -> SandboxRuntimePodMetadata<'a> {
    SandboxRuntimePodMetadata {
        sandbox_owner,
        user_id: TEST_USER_ID,
        org_id: TEST_ORG_ID,
        client_id: Some(&TEST_CLIENT_ID),
        auto_lifecycle_json,
        auto_lifecycle_authority: PolicyAuthority::Cluster,
        network_policy_json,
        network_policy_generation: 1,
        network_policy_authority: PolicyAuthority::Cluster,
        expected_network_policy_ref: None,
        egress_forward_rules: false,
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: Default::default(),
        volume_encryption: false,
        runtime_kind: None,
        gvisor: None,
        gpu: None,
        memory_declared: false,
    }
}

/// Exhaustive `SandboxPodCommon` literal for tests to mutate or struct-update
/// from. See [`test_runtime`] for why this isn't a `Default` impl.
fn test_common<'a>(
    pod_name: &'a str,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
    execution_generation: i64,
    env: &'a BTreeMap<String, String>,
) -> SandboxPodCommon<'a> {
    SandboxPodCommon {
        pod_name,
        sandbox_id,
        execution_generation,
        activation_attempt_id: None,
        template: "seed",
        content_hash: Some(TEST_CONTENT_HASH),
        env,
        traceparent: None,
        environment: None,
    }
}

#[test]
fn build_sandbox_pod_biases_scheduling_toward_free_ssd_tiers() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = test_common("space-sbx-tier-g1", TEST_SANDBOX_ID, 1, &env);

    let pod = build_sandbox_pod(&test_pod_config(), on_demand_request(common, runtime));
    let terms = preferred_scheduling_terms(&pod);
    let tier_terms: Vec<_> = terms
        .iter()
        .filter(|term| {
            term.preference
                .match_expressions
                .as_ref()
                .is_some_and(|exprs| exprs.iter().any(|expr| expr.key == SSD_HEADROOM_TIER_LABEL))
        })
        .collect();
    assert_eq!(tier_terms.len(), usize::from(SsdHeadroomTier::MAX.as_u8()));
    // The template-cache preference is still rendered alongside the bias.
    assert_eq!(terms.len(), tier_terms.len() + 1);
}

#[test]
fn build_sandbox_pod_kill_switch_disables_ssd_tier_bias() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = test_common("space-sbx-tier-g1", TEST_SANDBOX_ID, 1, &env);
    let config = SandboxPodConfig {
        ssd_headroom_tier_affinity: false,
        ..test_pod_config()
    };

    let pod = build_sandbox_pod(&config, on_demand_request(common, runtime));
    let terms = preferred_scheduling_terms(&pod);
    assert!(
        terms.iter().all(|term| {
            term.preference
                .match_expressions
                .as_ref()
                .is_none_or(|exprs| exprs.iter().all(|expr| expr.key != SSD_HEADROOM_TIER_LABEL))
        }),
        "kill switch must drop every ssd-headroom-tier term"
    );
    // The template-cache preference must survive the kill switch.
    assert_eq!(terms.len(), 1);
}

#[test]
fn build_sandbox_pod_direct_restore_keeps_artifact_kind_and_node_assignment() {
    for (artifact_kind, checkpoint) in [
        (pplx_space_snapshot_model::ArtifactKind::Full, "suspend"),
        (pplx_space_snapshot_model::ArtifactKind::Disk, "stopped"),
    ] {
        let env = BTreeMap::new();
        let auto_lifecycle_json = test_auto_lifecycle_json();
        let network_policy_json = test_network_policy_json();
        let sandbox_owner = test_sandbox_owner();
        let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
        let common = test_common("space-sbx-tier-g2", TEST_SANDBOX_ID, 2, &env);

        let pod = build_sandbox_pod(
            &test_pod_config(),
            SandboxPodRequest::Restore {
                stopped_materialization: None,
                artifact_kind,
                common,
                runtime,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
                fork_disk_restore: None,
                direct_node_name: Some("ip-10-0-0-1.ec2.internal"),
                preferred_node_name: None,
                restore_node_shortlist: Vec::new(),
                extra_tolerations: &[],
                extra_required_affinity: None,
                node_group_placement: None,
                runtime_upgrade: None,
                cold_boot_target_environment: None,
            },
        );

        let spec = pod.spec.as_ref().unwrap();
        assert_eq!(spec.node_name.as_deref(), Some("ip-10-0-0-1.ec2.internal"));
        assert!(
            spec.affinity.is_none(),
            "a scheduler-bypassing direct assignment must not render scoring terms"
        );
        assert_eq!(
            pod.metadata
                .annotations
                .as_ref()
                .unwrap()
                .get(SANDBOX_CHECKPOINT_ANNOTATION)
                .map(String::as_str),
            Some(checkpoint),
        );
    }
}

/// The *standalone* `node-services-ready` preference — the term whose only
/// requirement is readiness. Deliberately excludes the template-cache term,
/// which also carries the readiness requirement (ANDed) so that cache
/// locality cannot outrank readiness.
fn node_services_ready_terms(pod: &Pod) -> Vec<PreferredSchedulingTerm> {
    preferred_scheduling_terms(pod)
        .into_iter()
        .filter(|term| {
            term.preference
                .match_expressions
                .as_deref()
                .is_some_and(|exprs| exprs.len() == 1 && exprs[0].key == NODE_SERVICES_READY_LABEL)
        })
        .collect()
}

fn node_services_bias_test_pod(config: &SandboxPodConfig<'_>) -> Pod {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = test_common("space-sbx-services-g1", TEST_SANDBOX_ID, 1, &env);
    build_sandbox_pod(config, on_demand_request(common, runtime))
}

/// kube-scheduler's NodeAffinity score for a node with `labels`, before
/// normalization: the sum of the weights of every preferred term the node
/// matches. `matchExpressions` within one term are ANDed; `NotIn` is
/// satisfied by a node that lacks the key.
fn node_affinity_score(pod: &Pod, labels: &BTreeMap<&str, String>) -> i32 {
    preferred_scheduling_terms(pod)
        .iter()
        .filter(|term| {
            term.preference
                .match_expressions
                .as_deref()
                .unwrap_or_default()
                .iter()
                .all(|expr| {
                    let value = labels.get(expr.key.as_str()).map(String::as_str);
                    let listed = expr
                        .values
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .any(|candidate| Some(candidate.as_str()) == value);
                    match expr.operator.as_str() {
                        "In" => listed,
                        "NotIn" => !listed,
                        other => panic!("unhandled node selector operator {other}"),
                    }
                })
        })
        .map(|term| term.weight)
        .sum()
}

/// The readiness bias has to *strictly dominate* the other preferences, not
/// merely add to them. Both the template-cache term and this one cap at
/// weight 100, so a cached-but-rolling node scoring the cache term while a
/// healthy uncached node scores the readiness term would tie — and the
/// scheduler's remaining plugins would be free to pick the rolling node,
/// which is exactly the daemon wait this feature exists to avoid.
#[test]
fn node_services_readiness_outranks_every_other_placement_preference() {
    let pod = node_services_bias_test_pod(&SandboxPodConfig {
        node_services_ready_affinity: true,
        ..test_pod_config()
    });
    let template_label = preferred_scheduling_terms(&pod)
        .iter()
        .flat_map(|term| {
            term.preference
                .match_expressions
                .clone()
                .unwrap_or_default()
        })
        .find(|expr| expr.key.starts_with(TEMPLATE_BUILD_LABEL_KEY_PREFIX))
        .map(|expr| expr.key)
        .expect("the on-demand shape renders a template-cache preference");

    // Every combination of (services ready?, template cached?) at the
    // healthiest disk tier — the tier a rolling node most plausibly has.
    let mut worst_ready = i32::MAX;
    let mut best_not_ready = i32::MIN;
    for services_ready in [true, false] {
        for cached in [true, false] {
            let mut labels =
                BTreeMap::from([(SSD_HEADROOM_TIER_LABEL, SsdHeadroomTier::MAX.to_string())]);
            labels.insert(
                NODE_SERVICES_READY_LABEL,
                if services_ready {
                    NODE_SERVICES_READY_VALUE.to_string()
                } else {
                    NODE_SERVICES_NOT_READY_VALUE.to_string()
                },
            );
            if cached {
                labels.insert(
                    template_label.as_str(),
                    TEMPLATE_PRESENT_LABEL_VALUE.to_string(),
                );
            }
            let score = node_affinity_score(&pod, &labels);
            if services_ready {
                worst_ready = worst_ready.min(score);
            } else {
                best_not_ready = best_not_ready.max(score);
            }
        }
    }

    assert!(
        worst_ready > best_not_ready,
        "the worst serviced node ({worst_ready}) must outscore the best \
             not-ready node ({best_not_ready}); a tie lets the scheduler's other \
             plugins pick a node whose daemons are restarting"
    );
}

#[test]
fn build_sandbox_pod_deprioritizes_nodes_with_not_ready_node_services() {
    let pod = node_services_bias_test_pod(&SandboxPodConfig {
        node_services_ready_affinity: true,
        ..test_pod_config()
    });

    let terms = node_services_ready_terms(&pod);
    assert_eq!(terms.len(), 1, "exactly one readiness preference");
    let term = &terms[0];
    assert_eq!(term.weight, NODE_SERVICES_READY_PREFERENCE_WEIGHT);
    let expr = &term.preference.match_expressions.as_ref().unwrap()[0];
    // `NotIn` (rather than `In` the ready value) is load-bearing: a node
    // that has never been labelled — writer disabled, node just joined —
    // must keep the full weight instead of being deprioritized by default.
    assert_eq!(expr.operator, "NotIn");
    assert_eq!(
        expr.values.as_deref(),
        Some([NODE_SERVICES_NOT_READY_VALUE.to_string()].as_slice())
    );
    // The bias is additive: it must not displace the disk-headroom scoring
    // or the required placement-block exclusion.
    assert!(
        preferred_scheduling_terms(&pod).iter().any(|term| {
            term.preference
                .match_expressions
                .as_ref()
                .is_some_and(|exprs| exprs.iter().any(|expr| expr.key == SSD_HEADROOM_TIER_LABEL))
        }),
        "ssd-headroom-tier scoring must survive the readiness bias"
    );
}

#[test]
fn build_sandbox_pod_omits_node_services_bias_by_default() {
    let pod = node_services_bias_test_pod(&test_pod_config());
    assert!(
        node_services_ready_terms(&pod).is_empty(),
        "the readiness bias must stay off until it is explicitly enabled"
    );
}

#[test]
fn pooled_pod_requires_node_services_ready_when_affinity_enabled() {
    let env = BTreeMap::new();
    let render = |node_services_ready_affinity| {
        let common = SandboxPodCommon {
            pod_name: "space-sbx-pool-ready-g1",
            sandbox_id: TEST_POOL_SANDBOX_ID,
            execution_generation: 1,
            template: "seed",
            content_hash: Some(TEST_CONTENT_HASH),
            env: &env,
            traceparent: None,
            activation_attempt_id: None,
            environment: None,
        };
        let pool = SandboxPoolPodMetadata {
            slot_id: TEST_POOL_SLOT_ID,
            config_id: TEST_POOL_CONFIG_ID,
            vcpu: VcpuCount::try_from_u32(2).unwrap(),
            memory: MemorySize::mib(2048).unwrap(),
            disk_mib: None,
            disk_io_limits: Default::default(),
        };
        let cfg = SandboxPodConfig {
            node_services_ready_affinity,
            ..test_pod_config()
        };
        build_sandbox_pod(
            &cfg,
            SandboxPodRequest::Pooled {
                common,
                pool,
                node_group_placement: None,
                network_policy: None,
            },
        )
    };

    let disabled = render(false);
    let req_exprs = |pod: &Pod| -> Vec<_> {
        required_node_selector_terms(pod)
            .iter()
            .flat_map(|t| t.match_expressions.as_deref().unwrap_or_default())
            .filter(|e| e.key == NODE_SERVICES_READY_LABEL)
            .cloned()
            .collect()
    };
    assert!(req_exprs(&disabled).is_empty());

    let enabled = render(true);
    let ready_exprs = req_exprs(&enabled);
    assert_eq!(ready_exprs.len(), 1);
    assert_eq!(ready_exprs[0].operator, "NotIn");
    assert_eq!(
        ready_exprs[0].values.as_deref(),
        Some([NODE_SERVICES_NOT_READY_VALUE.into()].as_slice())
    );
    assert!(node_services_ready_terms(&enabled).is_empty());
}

/// A warm pod built with its template's policy carries it in its annotations:
/// the body at generation 0 with cluster authority, and the template reference
/// that names it. Without one, it carries no policy annotations.
#[test]
fn pooled_pod_carries_its_template_policy() {
    let env = BTreeMap::new();
    let policy_json = test_network_policy_json();
    let reference = pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template,
        "seed",
        3,
        pplx_space_net_common::network_policy_hash(
            &pplx_space_net_common::NetworkPolicyV1::deny_all(),
        ),
    )
    .unwrap();
    let render = |network_policy| {
        let common = SandboxPodCommon {
            pod_name: "space-sbx-pool-policy-g1",
            sandbox_id: TEST_POOL_SANDBOX_ID,
            execution_generation: 1,
            template: "seed",
            content_hash: Some(TEST_CONTENT_HASH),
            env: &env,
            traceparent: None,
            activation_attempt_id: None,
            environment: None,
        };
        let pool = SandboxPoolPodMetadata {
            slot_id: TEST_POOL_SLOT_ID,
            config_id: TEST_POOL_CONFIG_ID,
            vcpu: VcpuCount::try_from_u32(2).unwrap(),
            memory: MemorySize::mib(2048).unwrap(),
            disk_mib: None,
            disk_io_limits: Default::default(),
        };
        build_sandbox_pod(
            &test_pod_config(),
            SandboxPodRequest::Pooled {
                common,
                pool,
                node_group_placement: None,
                network_policy,
            },
        )
    };
    let policy_annotations = |pod: &Pod| -> BTreeMap<String, String> {
        pod.metadata
            .annotations
            .iter()
            .flatten()
            .filter(|(key, _)| {
                [
                    SANDBOX_NETWORK_POLICY_ANNOTATION,
                    SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
                    SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION,
                    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
                ]
                .contains(&key.as_str())
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    };

    let annotated = render(Some(PooledPodNetworkPolicy {
        network_policy_json: &policy_json,
        expected_network_policy_ref: &reference,
        egress_forward_rules: false,
    }));
    let bare = render(None);

    assert_eq!(
        policy_annotations(&annotated),
        BTreeMap::from([
            (
                SANDBOX_NETWORK_POLICY_ANNOTATION.to_string(),
                policy_json.clone()
            ),
            (
                SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION.to_string(),
                "0".to_string()
            ),
            (
                SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION.to_string(),
                "cluster".to_string()
            ),
            (
                SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION.to_string(),
                reference.to_string()
            ),
        ])
    );
    assert_eq!(policy_annotations(&bare), BTreeMap::new());
}

/// A warm pod whose template policy has egress forward rules requires the
/// forward-rules label in every required term, and differs from the same pod
/// without forward rules in nothing else.
#[test]
fn a_pooled_pod_with_forward_rules_requires_the_label() {
    let env = BTreeMap::new();
    let policy_json = test_network_policy_json();
    let reference = pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template,
        "seed",
        3,
        pplx_space_net_common::network_policy_hash(
            &pplx_space_net_common::NetworkPolicyV1::deny_all(),
        ),
    )
    .unwrap();
    let render = |egress_forward_rules: bool| {
        let common = SandboxPodCommon {
            pod_name: "space-sbx-pool-seed-g1",
            sandbox_id: TEST_POOL_SANDBOX_ID,
            execution_generation: 1,
            template: "seed",
            content_hash: Some(TEST_CONTENT_HASH),
            env: &env,
            traceparent: None,
            activation_attempt_id: None,
            environment: None,
        };
        let pool = SandboxPoolPodMetadata {
            slot_id: TEST_POOL_SLOT_ID,
            config_id: TEST_POOL_CONFIG_ID,
            vcpu: VcpuCount::try_from_u32(2).unwrap(),
            memory: MemorySize::mib(2048).unwrap(),
            disk_mib: None,
            disk_io_limits: Default::default(),
        };
        build_sandbox_pod(
            &test_pod_config(),
            SandboxPodRequest::Pooled {
                common,
                pool,
                node_group_placement: None,
                network_policy: Some(PooledPodNetworkPolicy {
                    network_policy_json: &policy_json,
                    expected_network_policy_ref: &reference,
                    egress_forward_rules,
                }),
            },
        )
    };
    let requirement = egress_forward_rules_requirement();
    let with = render(true);
    let without = render(false);

    let terms = required_node_terms(&with);
    assert!(!terms.is_empty());
    for term in &terms {
        assert!(
            term.match_expressions
                .as_deref()
                .unwrap_or_default()
                .contains(&requirement),
            "{term:?}"
        );
    }
    assert!(required_node_terms(&without).iter().all(|term| {
        term.match_expressions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .all(|expression| expression.key != EGRESS_FORWARD_RULES_NODE_LABEL)
    }));

    let mut stripped = with.clone();
    for term in stripped
        .spec
        .as_mut()
        .and_then(|spec| spec.affinity.as_mut())
        .and_then(|affinity| affinity.node_affinity.as_mut())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_mut()
        })
        .map(|selector| selector.node_selector_terms.iter_mut())
        .into_iter()
        .flatten()
    {
        if let Some(expressions) = term.match_expressions.as_mut() {
            expressions.retain(|expression| expression != &requirement);
        }
    }
    // The pod without forward rules may have no required affinity at all.
    let strip_empty = |pod: &mut Pod| {
        if let Some(node_affinity) = pod
            .spec
            .as_mut()
            .and_then(|spec| spec.affinity.as_mut())
            .and_then(|affinity| affinity.node_affinity.as_mut())
            && node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_ref()
                .is_some_and(|selector| {
                    selector.node_selector_terms.iter().all(|term| {
                        term.match_expressions
                            .as_deref()
                            .unwrap_or_default()
                            .is_empty()
                            && term.match_fields.as_deref().unwrap_or_default().is_empty()
                    })
                })
        {
            node_affinity.required_during_scheduling_ignored_during_execution = None;
        }
    };
    strip_empty(&mut stripped);
    let mut without = without;
    strip_empty(&mut without);
    assert_eq!(stripped, without);
}

#[test]
fn build_sandbox_pod_source_pinned_restore_skips_node_services_bias() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = test_common("space-sbx-services-g2", TEST_SANDBOX_ID, 2, &env);

    let pod = build_sandbox_pod(
        &SandboxPodConfig {
            node_services_ready_affinity: true,
            sandbox_resource_requests: false,
            restore_source_node_hard_pin: true,
            ..test_pod_config()
        },
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common,
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
            direct_node_name: None,
            preferred_node_name: Some("ip-10-0-0-1.ec2.internal"),
            restore_node_shortlist: vec![
                "ip-10-0-0-1.ec2.internal".to_string(),
                "ip-10-0-0-2.ec2.internal".to_string(),
            ],
            extra_tolerations: &[],
            extra_required_affinity: None,
            fork_disk_restore: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    // A shortlisted restore keeps the source preference as the only
    // NodeAffinity score; readiness is applied by the API when it builds
    // the shortlist, not as a competing weight here.
    assert!(node_services_ready_terms(&pod).is_empty());
}

fn assert_pod_yaml_snapshot(name: &'static str, pod: &Pod) {
    insta::with_settings!({ snapshot_path => "../fixtures", prepend_module_to_snapshot => false }, {
        insta::assert_yaml_snapshot!(name, pod);
    });
}

fn test_auto_lifecycle_json() -> String {
    let policy = AutoLifecyclePolicy {
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 60,
            action: AutoLifecycleIdleAction::Delete,
        }],
        ..Default::default()
    };

    serde_json::to_string(&policy).expect("auto lifecycle policy should serialize")
}

fn test_network_policy_json() -> String {
    let policy = pplx_space_net_common::NetworkPolicyV1::default();

    serde_json::to_string(&policy).expect("network policy should serialize")
}

#[test]
fn sandbox_pod_shapes_render_expected_yaml() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let shaped_runtime = SandboxRuntimePodMetadata {
        vcpu: Some(2),
        memory_mib: Some(8192),
        ..runtime
    };
    let activation_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        Uuid::from_u128(0x019f80000000700080000000000000aa),
    );
    let common = |pod_name, sandbox_id, execution_generation| SandboxPodCommon {
        activation_attempt_id: Some(activation_attempt_id),
        ..test_common(pod_name, sandbox_id, execution_generation, &env)
    };

    let on_demand_common = common(
        "space-sbx-019de67463d77ef0a5888e106a878093-g1",
        TEST_SANDBOX_ID,
        1,
    );
    let on_demand = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: on_demand_common,
            runtime: shaped_runtime,
            node_pool: None,
            node_group_placement: None,
        },
    );
    // Placed create: the same cold create pinned to an isolation node pool
    // renders a `nodeSelector` entry on the pool label plus a toleration for
    // the pool taint, on top of the usual cluster-wide selectors.
    let placement_pool = NodePoolName::parse("isolated-test-pool").unwrap();
    let on_demand_placed = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g8",
                TEST_SANDBOX_ID,
                8,
            ),
            runtime: shaped_runtime,
            node_pool: Some(&placement_pool),
            node_group_placement: None,
        },
    );
    let restore = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g2",
                TEST_SANDBOX_ID,
                2,
            ),
            runtime,
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            direct_node_name: Some("space-worker-a"),
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let restore_portable = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g3",
                TEST_SANDBOX_ID,
                3,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    // Source-aware hard pin on: the same portable restore renders a required
    // `matchFields: metadata.name` term instead of the weight-100 preferred
    // term, keeps the hard ssd-placement-block exclusion, and drops the soft
    // scoring terms (single-target node).
    let restore_source_pinned = build_sandbox_pod(
        &SandboxPodConfig {
            restore_source_node_hard_pin: true,
            ..test_pod_config()
        },
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g4",
                TEST_SANDBOX_ID,
                4,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    // Shortlist mode: ORed required terms for source + fallbacks, the
    // weight-100 preferred source term kept, scoring terms kept.
    let restore_source_shortlist = build_sandbox_pod(
        &SandboxPodConfig {
            restore_source_node_hard_pin: true,
            ..test_pod_config()
        },
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g6",
                TEST_SANDBOX_ID,
                6,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            restore_node_shortlist: vec![
                "space-worker-a".to_string(),
                "space-worker-b".to_string(),
                "space-worker-c".to_string(),
            ],
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let restore_storage_only = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g5",
                TEST_SANDBOX_ID,
                5,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    // Runtime upgrade pods: the shim calls `UpgradeRuntime` instead of
    // `Start`. A stopped source upgraded in place on its node and left
    // stopped, the same source upgraded as it starts, and a suspended source
    // staged from its checkpoint elsewhere and upgraded as it resumes.
    let upgrade_target = pplx_space_execution_spec::EnvironmentReference::new(
        pplx_space_content_digest::Digest::sha256([7; 32]),
    );
    let runtime_upgrade =
        |target_state,
         checkpoint_local_artifact_id: Option<pplx_space_snapshot_model::LocalArtifactId>| {
            PodRuntimeUpgrade {
                operation_id: Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0011),
                target_environment: upgrade_target,
                authorization_id: "environment-block-e0",
                authorization_reason: "e0 runs a blocked runtime",
                memory_loss: checkpoint_local_artifact_id.is_some(),
                target_state,
                checkpoint_local_artifact_id,
            }
        };
    let restore_runtime_upgrade =
        |name, generation, artifact_kind, storage_uri, source_node, upgrade| {
            build_sandbox_pod(
                &config,
                SandboxPodRequest::Restore {
                    stopped_materialization: None,
                    artifact_kind,
                    common: common(name, TEST_SANDBOX_ID, generation),
                    runtime,
                    suspend_restore_storage_uri: storage_uri,
                    suspend_restore_source_node: source_node,
                    fork_disk_restore: None,
                    direct_node_name: source_node,
                    preferred_node_name: None,
                    restore_node_shortlist: Vec::new(),
                    extra_tolerations: &[],
                    extra_required_affinity: None,
                    node_group_placement: None,
                    runtime_upgrade: Some(Box::new(upgrade)),
                    cold_boot_target_environment: None,
                },
            )
        };
    let restore_runtime_upgrade_stopped = restore_runtime_upgrade(
        "space-sbx-019de67463d77ef0a5888e106a878093-g21",
        21,
        pplx_space_snapshot_model::ArtifactKind::Disk,
        None,
        Some("worker-source"),
        runtime_upgrade(PodRuntimeUpgradeTargetState::Stopped, None),
    );
    let restore_runtime_upgrade_started = restore_runtime_upgrade(
        "space-sbx-019de67463d77ef0a5888e106a878093-g22",
        22,
        pplx_space_snapshot_model::ArtifactKind::Disk,
        None,
        Some("worker-source"),
        runtime_upgrade(PodRuntimeUpgradeTargetState::Started, None),
    );
    let restore_runtime_upgrade_suspended = restore_runtime_upgrade(
        "space-sbx-019de67463d77ef0a5888e106a878093-g23",
        23,
        pplx_space_snapshot_model::ArtifactKind::Full,
        Some("s3://space-test/suspend-snapshots/current?region=us-east-1"),
        None,
        runtime_upgrade(
            PodRuntimeUpgradeTargetState::Started,
            Some(pplx_space_snapshot_model::LocalArtifactId::from_uuid(
                Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0012),
            )),
        ),
    );
    // Evacuation pod with cohort placement: one Equal-operator toleration
    // and a matching required nodeAffinity term derived from the same
    // cohort key+value pair (the cluster-controller's
    // `drain_evacuation_placement` → `EvacuationPlacement::to_toleration()`
    // + `EvacuationPlacement::to_required_affinity()` path).
    let evacuation_toleration = PodToleration {
        key: Some("space.pplx.net/rollout-cohort".to_string()),
        operator: Some("Equal".to_string()),
        value: Some("test-2".to_string()),
        effect: Some("NoSchedule".to_string()),
        toleration_seconds: None,
    };
    let restore_evacuation = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g4",
                TEST_SANDBOX_ID,
                4,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: std::slice::from_ref(&evacuation_toleration),
            extra_required_affinity: Some(("space.pplx.net/rollout-cohort", "test-2")),
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let restore_fork_disk = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Disk,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g5",
                TEST_SANDBOX_ID,
                5,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/00/source/019f8000-0000-7000-8000-000000000003?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            fork_disk_restore: Some(Box::new(ForkDiskRestorePodContext {
                source_sandbox_id: "019f8000-0000-7000-8000-000000000002",
                artifact_snapshot_id: "019f8000-0000-7000-8000-000000000003",
                target_owner: "user:019f8000-0000-7000-8000-000000000004",
            })),
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    // BYOK: an encrypted cold create renders the volume-encryption
    // annotation the shim forwards into CreateRequest; every other shape
    // omits it entirely (absent = plaintext).
    let on_demand_encrypted = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g6",
                TEST_SANDBOX_ID,
                6,
            ),
            runtime: SandboxRuntimePodMetadata {
                volume_encryption: true,
                ..shaped_runtime
            },
            node_pool: None,
            node_group_placement: None,
        },
    );
    // Node-local-service readiness bias on: the cold create additionally
    // carries the weight-100 `node-services-ready NotIn ["false"]`
    // preference, so a node whose node-ctl/volume-manager pod is mid-restart
    // scores below the serviced fleet while staying schedulable.
    let on_demand_node_services_bias = build_sandbox_pod(
        &SandboxPodConfig {
            node_services_ready_affinity: true,
            ..test_pod_config()
        },
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g7",
                TEST_SANDBOX_ID,
                7,
            ),
            runtime: shaped_runtime,
            node_pool: None,
            node_group_placement: None,
        },
    );
    let mut pooled_common = common(
        "space-sbx-019e5f38cd2e7400b3c8e33ae36692d7-g1",
        TEST_POOL_SANDBOX_ID,
        1,
    );
    pooled_common.activation_attempt_id = None;
    let pooled = build_sandbox_pod(
        &config,
        SandboxPodRequest::Pooled {
            common: pooled_common,
            pool: SandboxPoolPodMetadata {
                slot_id: TEST_POOL_SLOT_ID,
                config_id: TEST_POOL_CONFIG_ID,
                vcpu: VcpuCount::try_from_u32(2).unwrap(),
                memory: MemorySize::mib(8192).unwrap(),
                disk_mib: None,
                disk_io_limits: Default::default(),
            },
            node_group_placement: None,
            network_policy: None,
        },
    );

    // The node-group placement shapes: a generic template on the shared pool, a
    // generic template from an org with dedicated capacity (spill to shared
    // still legal), the same generic template with no shared fallback offered,
    // and an org-specific template whose candidate set is the dedicated group.
    let shared_placement = shared_node_group_placement();
    let generic_on_shared = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g5",
                TEST_SANDBOX_ID,
                5,
            ),
            runtime: shaped_runtime,
            node_group_placement: Some(&shared_placement),
            node_pool: None,
        },
    );
    let generic_dedicated_placement = dedicated_node_group_placement(true);
    let generic_on_dedicated = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g6",
                TEST_SANDBOX_ID,
                6,
            ),
            runtime: shaped_runtime,
            node_group_placement: Some(&generic_dedicated_placement),
            node_pool: None,
        },
    );
    // A *generic* template whose org has dedicated capacity and no shared
    // fallback on offer: same boundary shape, reached for a different reason
    // than the org-specific case below.
    let dedicated_only_placement = dedicated_node_group_placement(false);
    let generic_on_dedicated_only = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g7",
                TEST_SANDBOX_ID,
                7,
            ),
            runtime: shaped_runtime,
            node_group_placement: Some(&dedicated_only_placement),
            node_pool: None,
        },
    );
    // The org-specific shape: the placement and the pod both name the
    // org-scoped template, so the cross-check passes and the render succeeds
    // — the success counterpart to `sandbox_pod_on_demand_org_mismatch`.
    let org_specific_placement = org_specific_node_group_placement();
    let org_specific_on_dedicated = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                template: ORG_SPECIFIC_TEMPLATE,
                ..common(
                    "space-sbx-019de67463d77ef0a5888e106a878093-g20",
                    TEST_SANDBOX_ID,
                    20,
                )
            },
            runtime: shaped_runtime,
            node_group_placement: Some(&org_specific_placement),
            node_pool: None,
        },
    );

    // Placement on the source-aware restore shapes: the boundary must appear in
    // every ORed shortlist term, and the pooled pod must render the boundary
    // with no dedicated toleration.
    let restore_shortlist_placed = build_sandbox_pod(
        &SandboxPodConfig {
            restore_source_node_hard_pin: true,
            ..test_pod_config()
        },
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g11",
                TEST_SANDBOX_ID,
                11,
            ),
            runtime,
            node_group_placement: Some(&generic_dedicated_placement),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            restore_node_shortlist: vec![
                "space-worker-a".to_string(),
                "space-worker-b".to_string(),
            ],
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            extra_tolerations: &[],
            extra_required_affinity: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let pooled_placed = build_sandbox_pod(
        &config,
        SandboxPodRequest::Pooled {
            common: common(
                "space-sbx-019e5f38cd2e7400b3c8e33ae36692d7-g2",
                TEST_POOL_SANDBOX_ID,
                2,
            ),
            pool: SandboxPoolPodMetadata {
                slot_id: TEST_POOL_SLOT_ID,
                config_id: TEST_POOL_CONFIG_ID,
                vcpu: VcpuCount::try_from_u32(2).unwrap(),
                memory: MemorySize::mib(8192).unwrap(),
                disk_mib: None,
                disk_io_limits: Default::default(),
            },
            node_group_placement: Some(&shared_placement),
            network_policy: None,
        },
    );

    // The pre-bound and org-mismatch shapes, so both wire forms are visible in
    // the diff rather than only asserted in a unit test.
    let restore_direct_placed = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g15",
                TEST_SANDBOX_ID,
                15,
            ),
            runtime,
            node_group_placement: Some(&dedicated_only_placement),
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            restore_node_shortlist: Vec::new(),
            direct_node_name: Some("space-worker-a"),
            preferred_node_name: None,
            extra_tolerations: &[],
            extra_required_affinity: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let mismatched_placement = NodeGroupPlacement::for_caller(
        Some(OrgId::from_uuid(Uuid::from_u128(0x999))),
        &placement_template(),
        &[
            shared_group("workers"),
            dedicated_group("acme-dedicated", OrgId::from_uuid(Uuid::from_u128(0x999))),
        ],
    )
    .unwrap();
    let on_demand_org_mismatch = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g16",
                TEST_SANDBOX_ID,
                16,
            ),
            runtime: shaped_runtime,
            node_group_placement: Some(&mismatched_placement),
            node_pool: None,
        },
    );

    for (name, pod) in [
        ("sandbox_pod_on_demand_create", on_demand),
        ("sandbox_pod_on_demand_create_placed", on_demand_placed),
        ("sandbox_pod_restore", restore),
        ("sandbox_pod_restore_portable", restore_portable),
        ("sandbox_pod_restore_source_pinned", restore_source_pinned),
        (
            "sandbox_pod_restore_source_shortlist",
            restore_source_shortlist,
        ),
        ("sandbox_pod_restore_storage_only", restore_storage_only),
        ("sandbox_pod_restore_evacuation", restore_evacuation),
        ("sandbox_pod_restore_fork_disk", restore_fork_disk),
        (
            "sandbox_pod_restore_runtime_upgrade_stopped",
            restore_runtime_upgrade_stopped,
        ),
        (
            "sandbox_pod_restore_runtime_upgrade_started",
            restore_runtime_upgrade_started,
        ),
        (
            "sandbox_pod_restore_runtime_upgrade_suspended",
            restore_runtime_upgrade_suspended,
        ),
        (
            "sandbox_pod_on_demand_create_encrypted",
            on_demand_encrypted,
        ),
        (
            "sandbox_pod_on_demand_create_node_services_bias",
            on_demand_node_services_bias,
        ),
        ("sandbox_pod_pooled", pooled),
        ("sandbox_pod_generic_on_shared", generic_on_shared),
        (
            "sandbox_pod_restore_shortlist_placed",
            restore_shortlist_placed,
        ),
        ("sandbox_pod_pooled_placed", pooled_placed),
        ("sandbox_pod_restore_direct_placed", restore_direct_placed),
        ("sandbox_pod_on_demand_org_mismatch", on_demand_org_mismatch),
        ("sandbox_pod_generic_on_dedicated", generic_on_dedicated),
        (
            "sandbox_pod_generic_on_dedicated_only",
            generic_on_dedicated_only,
        ),
        (
            "sandbox_pod_org_specific_on_dedicated",
            org_specific_on_dedicated,
        ),
    ] {
        assert_pod_yaml_snapshot(name, &pod);
    }
}

#[test]
fn on_demand_placed_pod_gets_pool_node_selector_and_toleration() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = test_common("space-sbx-placed-g1", TEST_SANDBOX_ID, 1, &env);
    let unpinned_common = test_common("space-sbx-unpinned-g1", TEST_SANDBOX_ID, 1, &env);
    let pool = NodePoolName::parse("isolated-test-pool").unwrap();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common,
            runtime,
            node_pool: Some(&pool),
            node_group_placement: None,
        },
    );
    let spec = pod.spec.as_ref().unwrap();

    // Plain nodeSelector entry on the pool label (NOT a nodeAffinity term).
    assert_eq!(
        spec.node_selector
            .as_ref()
            .and_then(|selector| selector.get(SANDBOX_PLACEMENT_POOL_LABEL_KEY))
            .map(String::as_str),
        Some("isolated-test-pool")
    );
    // Matching toleration for the pool taint.
    assert!(
        spec.tolerations.as_ref().is_some_and(|tolerations| {
            tolerations.iter().any(|tol| {
                tol.key.as_deref() == Some(SANDBOX_PLACEMENT_POOL_LABEL_KEY)
                    && tol.operator.as_deref() == Some("Exists")
                    && tol.effect.as_deref() == Some("NoSchedule")
            })
        }),
        "placed pod must tolerate the pool taint: {:?}",
        spec.tolerations
    );

    // Unpinned create carries neither.
    let unpinned = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: unpinned_common,
            runtime,
            node_pool: None,
            node_group_placement: None,
        },
    );
    let unpinned_spec = unpinned.spec.as_ref().unwrap();
    assert!(
        unpinned_spec
            .node_selector
            .as_ref()
            .is_none_or(|selector| !selector.contains_key(SANDBOX_PLACEMENT_POOL_LABEL_KEY))
    );
    assert!(unpinned_spec.tolerations.is_none());
}

#[test]
fn every_sandbox_pod_shape_requests_one_network_slot() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = SandboxOwner::parse("user@example.com").unwrap();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let common = |pod_name, sandbox_id, execution_generation| {
        test_common(pod_name, sandbox_id, execution_generation, &env)
    };
    let pods = [
        build_sandbox_pod(
            &config,
            SandboxPodRequest::OnDemand {
                common: common("space-sbx-on-demand-g1", TEST_SANDBOX_ID, 1),
                runtime,
                node_pool: None,
                node_group_placement: None,
            },
        ),
        build_sandbox_pod(
            &config,
            SandboxPodRequest::Restore {
                stopped_materialization: None,
                artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
                common: common("space-sbx-restore-g2", TEST_SANDBOX_ID, 2),
                runtime,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: None,
                fork_disk_restore: None,
                direct_node_name: None,
                preferred_node_name: None,
                restore_node_shortlist: Vec::new(),
                extra_tolerations: &[],
                extra_required_affinity: None,
                node_group_placement: None,
                runtime_upgrade: None,
                cold_boot_target_environment: None,
            },
        ),
        build_sandbox_pod(
            &config,
            SandboxPodRequest::Pooled {
                common: common("space-sbx-pooled-g1", TEST_POOL_SANDBOX_ID, 1),
                pool: SandboxPoolPodMetadata {
                    slot_id: TEST_POOL_SLOT_ID,
                    config_id: TEST_POOL_CONFIG_ID,
                    vcpu: VcpuCount::try_from_u32(2).unwrap(),
                    memory: MemorySize::mib(8192).unwrap(),
                    disk_mib: None,
                    disk_io_limits: Default::default(),
                },
                node_group_placement: None,
                network_policy: None,
            },
        ),
    ];

    let one = Quantity("1".to_string());
    for pod in &pods {
        let resources = pod
            .spec
            .as_ref()
            .unwrap()
            .containers
            .first()
            .expect("sandbox pod must have a container")
            .resources
            .as_ref()
            .expect("every sandbox pod must request the network-slot resource");
        // Request and limit are both exactly 1 so the extended resource is
        // never overcommitted: one sandbox pod == one node-manager slot.
        assert_eq!(
            resources
                .requests
                .as_ref()
                .and_then(|requests| requests.get(SANDBOX_NETWORK_SLOTS_RESOURCE)),
            Some(&one)
        );
        assert_eq!(
            resources
                .limits
                .as_ref()
                .and_then(|limits| limits.get(SANDBOX_NETWORK_SLOTS_RESOURCE)),
            Some(&one)
        );
    }
}

#[test]
fn sandbox_resource_requests_follow_the_shape_only_when_enabled() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = SandboxOwner::parse("user@example.com").unwrap();
    let unshaped = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let shaped = SandboxRuntimePodMetadata {
        vcpu: Some(4),
        memory_mib: Some(4096),
        ..unshaped
    };
    let resources = |config: &SandboxPodConfig, request: SandboxPodRequest<'_>| {
        let pod = build_sandbox_pod(config, request);
        let resources = pod.spec.unwrap().containers[0].resources.clone().unwrap();
        assert_eq!(resources.requests, resources.limits);
        resources
            .requests
            .unwrap()
            .into_iter()
            .map(|(name, Quantity(value))| (name, value))
            .collect::<Vec<_>>()
    };
    let on_demand = |runtime| SandboxPodRequest::OnDemand {
        common: test_common("space-sbx-shape-g1", TEST_SANDBOX_ID, 1, &env),
        runtime,
        node_pool: None,
        node_group_placement: None,
    };
    let pooled = || SandboxPodRequest::Pooled {
        common: test_common("space-sbx-pooled-g1", TEST_POOL_SANDBOX_ID, 1, &env),
        pool: SandboxPoolPodMetadata {
            slot_id: TEST_POOL_SLOT_ID,
            config_id: TEST_POOL_CONFIG_ID,
            vcpu: VcpuCount::try_from_u32(8).unwrap(),
            memory: MemorySize::mib(16_384).unwrap(),
            disk_mib: None,
            disk_io_limits: Default::default(),
        },
        node_group_placement: None,
        network_policy: None,
    };
    let expected = |vcpu: &str, memory_mib: &str| {
        vec![
            (SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(), "1".to_string()),
            (
                SANDBOX_MEMORY_MIB_RESOURCE.to_string(),
                memory_mib.to_string(),
            ),
            (SANDBOX_VCPU_RESOURCE.to_string(), vcpu.to_string()),
        ]
    };

    let disabled = test_pod_config();
    assert_eq!(
        resources(&disabled, on_demand(shaped)),
        vec![(SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(), "1".to_string())]
    );

    // Memory is requested in cgroup MiB, guest plus the fixed 128 MiB
    // headroom, the unit node-manager reserves and the node advertises.
    let enabled = SandboxPodConfig {
        sandbox_resource_requests: true,
        ..test_pod_config()
    };
    assert_eq!(
        resources(&enabled, on_demand(shaped)),
        expected("4", "4224")
    );
    assert_eq!(
        resources(&enabled, on_demand(unshaped)),
        expected("2", "8320")
    );
    assert_eq!(resources(&enabled, pooled()), expected("8", "16512"));

    // With the nodes' headroom scaling, ceil(4096 / 256) = 16 MiB more.
    let scaled = SandboxPodConfig {
        sandbox_memory_headroom_guest_mib_per_mib: std::num::NonZeroU64::new(256),
        ..enabled
    };
    assert_eq!(resources(&scaled, on_demand(shaped)), expected("4", "4240"));

    // A node advertising a 12288 MiB bound must not take two 6144 MiB guests:
    // each needs a 6272 MiB cgroup, and node-manager refuses the second.
    let six_gib_guest = SandboxRuntimePodMetadata {
        memory_mib: Some(6144),
        ..shaped
    };
    let requested: u64 = resources(&enabled, on_demand(six_gib_guest))
        .into_iter()
        .find(|(name, _)| name == SANDBOX_MEMORY_MIB_RESOURCE)
        .unwrap()
        .1
        .parse()
        .unwrap();
    assert_eq!(requested, 6272);
    assert!(2 * requested > 12_288);
}

#[test]
fn an_invalid_memory_headroom_scale_fails_the_pod_config() {
    for raw in ["0", "-1", "k"] {
        assert_eq!(
            parse_optional_positive_u64(
                SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV,
                Some(raw)
            ),
            Err(NodeSelectorLabelsParseError::InvalidPositiveInteger {
                name: SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV,
                value: raw.to_string(),
            })
        );
    }
    assert_eq!(
        parse_optional_positive_u64(SANDBOX_POD_MEMORY_HEADROOM_GUEST_MIB_PER_MIB_ENV, Some(" ")),
        Ok(None)
    );
}

#[test]
fn sandbox_pod_renders_local_policy_authorities_and_disk_io_limits() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g4",
                TEST_SANDBOX_ID,
                4,
                &env,
            ),
            runtime: SandboxRuntimePodMetadata {
                auto_lifecycle_authority: PolicyAuthority::Local,
                network_policy_authority: PolicyAuthority::Local,
                expected_network_policy_ref: None,
                disk_io_limits: pplx_space_execution_spec::DiskIoLimits::try_new(5_000, 200)
                    .unwrap(),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );
    let annotations = pod
        .metadata
        .annotations
        .as_ref()
        .expect("sandbox pod should include annotations");

    assert_eq!(
        annotations.get(SANDBOX_AUTO_LIFECYCLE_AUTHORITY_ANNOTATION),
        Some(&PolicyAuthority::Local.to_string())
    );
    assert_eq!(
        annotations.get(SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION),
        Some(&PolicyAuthority::Local.to_string())
    );
    assert_eq!(
        annotations.get(SANDBOX_DISK_IO_MAX_OPERATIONS_PER_SEC_ANNOTATION),
        Some(&"5000".to_string())
    );
    assert_eq!(
        annotations.get(SANDBOX_DISK_IO_MAX_BANDWIDTH_MIB_PER_SEC_ANNOTATION),
        Some(&"200".to_string())
    );
}

#[test]
fn portable_restore_prefers_source_node_and_carries_remote_fallback() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g3",
                TEST_SANDBOX_ID,
                3,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let spec = pod.spec.as_ref().unwrap();
    let annotations = pod
        .metadata
        .annotations
        .as_ref()
        .expect("sandbox pod should include annotations");
    assert_eq!(
        annotations.get(SANDBOX_CHECKPOINT_ANNOTATION),
        Some(&"suspend".to_string()),
        "restore pods must carry checkpoint intent to the shim"
    );
    assert_eq!(
        annotations.get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION),
        Some(&"s3://space-test/suspend-snapshots/current?region=us-east-1".to_string()),
        "restore pods must bind the node to the API-selected remote snapshot"
    );
    assert_eq!(
        annotations.get(SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION),
        Some(&"space-worker-a".to_string()),
        "restore pods must identify the only node trusted for local restore"
    );
    let node_affinity = spec
        .affinity
        .as_ref()
        .and_then(|a| a.node_affinity.as_ref())
        .expect("source-node preference should produce node affinity");
    // Portable restore must not *pin* to the previous node: the only required
    // term is the hard placement-block exclusion, never a metadata.name match.
    let required_term = node_affinity
        .required_during_scheduling_ignored_during_execution
        .as_ref()
        .expect("the placement-block exclusion should render a required term")
        .node_selector_terms
        .first()
        .expect("one required node selector term");
    assert!(
        required_term.match_fields.is_none(),
        "portable restore must not require the previous node"
    );
    let block = required_term
        .match_expressions
        .as_ref()
        .expect("required term must carry the placement-block exclusion");
    assert_eq!(block.len(), 1);
    assert_eq!(block[0].key, SSD_PLACEMENT_BLOCKED_LABEL);
    assert_eq!(block[0].operator, "NotIn");
    assert_eq!(
        block[0].values,
        Some(vec![SSD_PLACEMENT_BLOCKED_VALUE.to_string()])
    );
    let preferred = node_affinity
        .preferred_during_scheduling_ignored_during_execution
        .as_ref()
        .expect("portable restore should prefer the previous node");
    // Source-node preference first, then template-cache preference, then
    // the SSD-headroom tier bias terms.
    assert_eq!(
        preferred.len(),
        2 + usize::from(SsdHeadroomTier::MAX.as_u8())
    );
    assert_eq!(
        preferred
            .first()
            .expect("source-node preference must be first")
            .preference
            .match_fields
            .as_ref()
            .unwrap()
            .first()
            .expect("source-node preference must match metadata.name")
            .values,
        Some(vec!["space-worker-a".to_string()])
    );
    assert_eq!(
        preferred
            .first()
            .expect("source-node preference must be first")
            .weight,
        RESTORE_SOURCE_NODE_PREFERENCE_WEIGHT
    );
    let template_cache_preference = preferred
        .get(1)
        .expect("template-cache preference must follow source-node preference");
    let template_cache_match = template_cache_preference
        .preference
        .match_expressions
        .as_ref()
        .and_then(|expressions| expressions.first())
        .expect("template-cache preference must match the template-build label");
    assert_eq!(
        template_cache_match.key,
        template_build_presence_label_key("seed", TEST_CONTENT_HASH)
    );
    assert_eq!(template_cache_match.operator, "In");
    assert_eq!(
        template_cache_match.values,
        Some(vec![TEMPLATE_PRESENT_LABEL_VALUE.to_string()])
    );
    assert_eq!(
        template_cache_preference.weight,
        RESTORE_TEMPLATE_CACHE_PREFERENCE_WEIGHT
    );
    assert!(
        spec.tolerations.is_none(),
        "user-API Restore must not emit pod tolerations"
    );
}

/// Flag on: a portable restore that knows its source node renders a
/// **required** `matchFields: metadata.name` pin (not `spec.nodeName`),
/// keeps the hard ssd-placement-block exclusion in that same required term,
/// and drops every scoring term (single candidate node).
#[test]
fn build_sandbox_pod_hard_pins_portable_restore_to_source_node() {
    let env = BTreeMap::new();
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common("space-sbx-pin-g2", TEST_SANDBOX_ID, 2, &env),
            runtime,
            suspend_restore_storage_uri: Some("s3://space-test/suspend-snapshots/current"),
            suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("ip-10-0-0-1.ec2.internal"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let spec = pod.spec.as_ref().unwrap();
    assert_eq!(
        spec.node_name, None,
        "a required pin must schedule through kube-scheduler, not bypass it"
    );
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1, "exactly one required nodeAffinity term");
    let match_fields = terms[0]
        .match_fields
        .as_ref()
        .expect("required term pins via matchFields");
    assert_eq!(match_fields.len(), 1);
    assert_eq!(match_fields[0].key, "metadata.name");
    assert_eq!(match_fields[0].operator, "In");
    assert_eq!(
        match_fields[0].values.as_deref(),
        Some(["ip-10-0-0-1.ec2.internal".to_string()].as_slice())
    );
    // The hard disk-safety exclusion stays in the same required term even
    // for a single-target pin: a placement-blocked source must leave the pod
    // Unschedulable for the in-request cross-node re-drive rather than
    // overload that node.
    let exprs = terms[0]
        .match_expressions
        .as_ref()
        .expect("hard pin must keep the ssd-placement-blocked exclusion");
    assert_eq!(exprs.len(), 1);
    assert_eq!(exprs[0].key, SSD_PLACEMENT_BLOCKED_LABEL);
    assert_eq!(exprs[0].operator, "NotIn");
    assert_eq!(
        exprs[0].values.as_deref(),
        Some([SSD_PLACEMENT_BLOCKED_VALUE.to_string()].as_slice())
    );
    assert!(
        preferred_scheduling_terms(&pod).is_empty(),
        "a required pin targets one node, so no preferred scoring terms are rendered"
    );
}

/// The cross-node re-drive successor's shape: source node known (carried as
/// the trusted-local-bytes annotation) but **no** placement pin of any kind
/// — `preferred_node_name`/`direct_node_name` are both `None`, so even with
/// the hard-pin flag on, the pod renders the source annotation while
/// scheduling anywhere.
#[test]
fn build_sandbox_pod_source_annotation_without_pin_renders_no_source_affinity() {
    let env = BTreeMap::new();
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common("space-sbx-redrive-g3", TEST_SANDBOX_ID, 3, &env),
            runtime,
            suspend_restore_storage_uri: Some("s3://space-test/suspend-snapshots/current"),
            suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let annotations = pod
        .metadata
        .annotations
        .as_ref()
        .expect("re-drive successor should carry annotations");
    assert_eq!(
        annotations.get(SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION),
        Some(&"ip-10-0-0-1.ec2.internal".to_string()),
        "source provenance must survive the re-drive"
    );
    assert_eq!(pod.spec.as_ref().unwrap().node_name, None);
    for term in required_node_selector_terms(&pod) {
        assert!(
            term.match_fields.is_none(),
            "re-drive successor must not carry any metadata.name pin"
        );
    }
    assert!(
        preferred_scheduling_terms(&pod)
            .iter()
            .all(|term| term.preference.match_fields.is_none()),
        "re-drive successor must not carry a preferred source term either"
    );
}

/// Shortlist mode: source + fallbacks render as ORed required
/// `matchFields: metadata.name` terms (one node per term, each repeating
/// the hard ssd-placement-block exclusion), the source keeps its
/// weight-100 **preferred** term so it wins scoring whenever feasible,
/// and the scoring terms (template-cache, ssd tiers) stay on to rank the
/// fallbacks.
#[test]
fn build_sandbox_pod_shortlist_renders_or_terms_with_preferred_source() {
    let env = BTreeMap::new();
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common("space-sbx-shortlist-g2", TEST_SANDBOX_ID, 2, &env),
            runtime,
            suspend_restore_storage_uri: Some("s3://space-test/suspend-snapshots/current"),
            suspend_restore_source_node: Some("source-node"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("source-node"),
            restore_node_shortlist: vec![
                "source-node".to_string(),
                "fallback-a".to_string(),
                "fallback-b".to_string(),
            ],
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let spec = pod.spec.as_ref().unwrap();
    assert_eq!(spec.node_name, None);
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 3, "one ORed required term per shortlist node");
    let pinned_names: Vec<&str> = terms
        .iter()
        .map(|term| {
            let fields = term
                .match_fields
                .as_ref()
                .expect("every shortlist term pins one node via matchFields");
            assert_eq!(fields.len(), 1, "metadata.name allows a single value");
            assert_eq!(fields[0].key, "metadata.name");
            fields[0].values.as_ref().unwrap()[0].as_str()
        })
        .collect();
    assert_eq!(pinned_names, ["source-node", "fallback-a", "fallback-b"]);
    for term in &terms {
        let exprs = term
            .match_expressions
            .as_ref()
            .expect("every ORed term repeats the hard exclusions");
        assert_eq!(exprs.len(), 1);
        assert_eq!(exprs[0].key, SSD_PLACEMENT_BLOCKED_LABEL);
    }
    let preferred = preferred_scheduling_terms(&pod);
    let source_pref = preferred
        .first()
        .expect("shortlist keeps the weight-100 preferred source term");
    assert_eq!(source_pref.weight, RESTORE_SOURCE_NODE_PREFERENCE_WEIGHT);
    assert_eq!(
        source_pref.preference.match_fields.as_ref().unwrap()[0]
            .values
            .as_deref(),
        Some(["source-node".to_string()].as_slice())
    );
    // The source term must be the ONLY NodeAffinity preference: preferred
    // weights cap at 100, so a fallback matching template-cache + a top
    // ssd tier would otherwise tie the source and hand the decision to
    // the resource plugins even when the source fits.
    assert_eq!(
        preferred.len(),
        1,
        "no competing scoring terms in shortlist mode"
    );
}

/// A hard-pinned restore built with `ssd_headroom_tier_affinity` **off**
/// carries only the bare `metadata.name` pin — no disk-safety exclusion to
/// keep, no scoring terms — so the required term is a pure NodeNames match.
#[test]
fn build_sandbox_pod_hard_pin_without_ssd_affinity_omits_placement_block() {
    let env = BTreeMap::new();
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ssd_headroom_tier_affinity: false,
        ..test_pod_config()
    };
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common("space-sbx-pin-noheadroom-g2", TEST_SANDBOX_ID, 2, &env),
            runtime,
            suspend_restore_storage_uri: Some("s3://space-test/suspend-snapshots/current"),
            suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("ip-10-0-0-1.ec2.internal"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    assert!(
        terms[0]
            .match_fields
            .as_ref()
            .is_some_and(|fields| fields.iter().any(|field| field.key == "metadata.name")),
        "pin still renders the metadata.name matchField"
    );
    assert!(
        terms[0].match_expressions.is_none(),
        "no ssd affinity means no placement-block exclusion in the required term"
    );
}

#[test]
fn restore_with_extra_tolerations_renders_pod_tolerations() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let tolerations = vec![PodToleration {
        key: Some("space.pplx.net/cohort".to_string()),
        operator: Some("Equal".to_string()),
        value: Some("green".to_string()),
        effect: Some("NoSchedule".to_string()),
        toleration_seconds: None,
    }];
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g4",
                TEST_SANDBOX_ID,
                4,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &tolerations,
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let rendered = pod
        .spec
        .as_ref()
        .unwrap()
        .tolerations
        .as_ref()
        .expect("tolerations should render when extra_tolerations is non-empty");
    assert_eq!(rendered.len(), 1);
    let rendered = rendered.first().expect("one rendered toleration");
    assert_eq!(rendered.key.as_deref(), Some("space.pplx.net/cohort"));
    assert_eq!(rendered.operator.as_deref(), Some("Equal"));
    assert_eq!(rendered.value.as_deref(), Some("green"));
    assert_eq!(rendered.effect.as_deref(), Some("NoSchedule"));
    assert_eq!(rendered.toleration_seconds, None);
}

#[test]
fn pod_toleration_deserializes_kubernetes_camelcase_wire_format() {
    let json = r#"{
            "key": "space.pplx.net/cohort",
            "operator": "Equal",
            "value": "green",
            "effect": "NoExecute",
            "tolerationSeconds": 120
        }"#;
    let parsed: PodToleration = serde_json::from_str(json).expect("must parse");
    assert_eq!(parsed.key.as_deref(), Some("space.pplx.net/cohort"));
    assert_eq!(parsed.operator.as_deref(), Some("Equal"));
    assert_eq!(parsed.value.as_deref(), Some("green"));
    assert_eq!(parsed.effect.as_deref(), Some("NoExecute"));
    assert_eq!(parsed.toleration_seconds, Some(120));
}

#[test]
fn pod_toleration_to_k8s_toleration_preserves_all_fields() {
    let toleration = PodToleration {
        key: Some("k".to_string()),
        operator: Some("Exists".to_string()),
        value: None,
        effect: Some("NoSchedule".to_string()),
        toleration_seconds: Some(42),
    };
    let k8s = toleration.to_k8s_toleration();
    assert_eq!(k8s.key.as_deref(), Some("k"));
    assert_eq!(k8s.operator.as_deref(), Some("Exists"));
    assert_eq!(k8s.value, None);
    assert_eq!(k8s.effect.as_deref(), Some("NoSchedule"));
    assert_eq!(k8s.toleration_seconds, Some(42));
}

#[test]
fn evacuation_placement_from_parts_rejects_empty_fields() {
    assert!(EvacuationPlacement::from_parts("", "test-2").is_none());
    assert!(EvacuationPlacement::from_parts("space.pplx.net/rollout-cohort", "").is_none());
    assert!(EvacuationPlacement::from_parts("", "").is_none());
    assert!(EvacuationPlacement::from_parts("  ", "test-2").is_none());
}

#[test]
fn evacuation_placement_derives_toleration_and_affinity() {
    let p = EvacuationPlacement::from_parts("space.pplx.net/rollout-cohort", "test-2")
        .expect("non-empty fields must succeed");
    let tol = p.to_toleration();
    assert_eq!(tol.key.as_deref(), Some("space.pplx.net/rollout-cohort"));
    assert_eq!(tol.operator.as_deref(), Some("Equal"));
    assert_eq!(tol.value.as_deref(), Some("test-2"));
    assert_eq!(tol.effect.as_deref(), Some("NoSchedule"));
    assert_eq!(tol.toleration_seconds, None);
    let (key, value) = p.to_required_affinity();
    assert_eq!(key, "space.pplx.net/rollout-cohort");
    assert_eq!(value, "test-2");
}

#[test]
fn extra_required_affinity_renders_into_required_node_selector_term() {
    // When extra_required_affinity is Some, the rendered pod must carry
    // a required nodeAffinity term matching the label.
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let toleration = PodToleration {
        key: Some("space.pplx.net/rollout-cohort".to_string()),
        operator: Some("Equal".to_string()),
        value: Some("test-2".to_string()),
        effect: Some("NoSchedule".to_string()),
        toleration_seconds: None,
    };
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g5",
                TEST_SANDBOX_ID,
                5,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: std::slice::from_ref(&toleration),
            extra_required_affinity: Some(("space.pplx.net/rollout-cohort", "test-2")),
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let spec = pod.spec.as_ref().unwrap();
    let node_affinity = spec
        .affinity
        .as_ref()
        .and_then(|a| a.node_affinity.as_ref())
        .expect("affinity must be present");
    let required = node_affinity
        .required_during_scheduling_ignored_during_execution
        .as_ref()
        .expect("required affinity must be rendered for cohort placement");
    assert_eq!(required.node_selector_terms.len(), 1);
    let term = required
        .node_selector_terms
        .first()
        .expect("one required affinity term");
    // Cohort requirement first, then the hard placement-block exclusion,
    // ANDed in the single required term.
    let exprs = term
        .match_expressions
        .as_ref()
        .expect("required affinity expressions");
    assert_eq!(exprs.len(), 2);
    assert_eq!(exprs[0].key, "space.pplx.net/rollout-cohort");
    assert_eq!(exprs[0].operator, "In");
    assert_eq!(
        exprs[0].values.as_deref(),
        Some(["test-2".to_string()].as_slice())
    );
    assert_eq!(exprs[1].key, SSD_PLACEMENT_BLOCKED_LABEL);
    assert_eq!(exprs[1].operator, "NotIn");
    assert_eq!(
        exprs[1].values.as_deref(),
        Some([SSD_PLACEMENT_BLOCKED_VALUE.to_string()].as_slice())
    );
    // Source-node pin must NOT be added for evacuation restores.
    assert!(term.match_fields.is_none());
}

#[test]
fn template_build_label_key_is_kubernetes_safe() {
    let key = template_build_presence_label_key("app-runtime:some/release", "sha256:abc");
    let (_, name) = key.split_once('/').unwrap();
    assert!(key.starts_with("space.pplx.net/template-build-app-runtime-some-"));
    assert!(name.len() <= 63);
    assert!(is_template_presence_metadata_key(&key));
}

#[test]
fn template_build_label_key_includes_hash_dimension() {
    let first = template_build_presence_label_key("seed", "sha256:abc");
    let second = template_build_presence_label_key("seed", "sha256:def");
    assert_ne!(first, second);
}

#[test]
fn template_write_annotation_key_is_stable() {
    let key = template_write_annotation_key();

    assert_eq!(key, "space.pplx.net/template-write");
    assert!(is_template_write_annotation_key(key));
}

#[test]
fn template_write_annotation_key_for_reference_is_stable() {
    let reference = TemplateReference::from_str(
        "seed@sha256:862261dbcc1df1b313ac950b8b994ce4a1f800e7914ba63b358d52c38b441fde",
    )
    .unwrap();
    let key = template_write_annotation_key_for(&reference);

    assert!(key.starts_with("space.pplx.net/template-write-"));
    assert!(is_template_write_annotation_key(&key));
    assert_ne!(key, template_write_annotation_key());
}

#[test]
fn template_write_annotation_value_can_request_latest() {
    assert_eq!(
        parse_template_write_annotation(template_write_annotation_key(), "app-runtime:latest"),
        Some(TemplateReference::from_str("app-runtime:latest").unwrap())
    );
}

#[test]
fn template_write_annotation_value_can_request_a_specific_tag() {
    assert_eq!(
        parse_template_write_annotation(
            template_write_annotation_key(),
            "code-runtime:release-2026-05-03",
        ),
        Some(TemplateReference::from_str("code-runtime:release-2026-05-03").unwrap())
    );
}

#[test]
fn template_write_annotation_can_request_exact_artifact_digest() {
    assert_eq!(
        parse_template_write_annotation(
            template_write_annotation_key(),
            "seed@sha256:862261dbcc1df1b313ac950b8b994ce4a1f800e7914ba63b358d52c38b441fde",
        ),
        Some(
            TemplateReference::from_str(
                "seed@sha256:862261dbcc1df1b313ac950b8b994ce4a1f800e7914ba63b358d52c38b441fde",
            )
            .unwrap(),
        )
    );
}

#[test]
fn template_write_annotation_rejects_wrong_key_or_selector_only_value() {
    assert!(
        parse_template_write_annotation("space.pplx.net/template-writes", "seed:latest").is_none()
    );
    assert!(parse_template_write_annotation(template_write_annotation_key(), "latest").is_none());
}
#[test]
fn node_group_placement_renders_boundary_affinity_and_dedicated_toleration() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g1",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 1,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            node_pool: None,
        },
    );

    // Required boundary: one term, one In-expression over the whole
    // (sorted) candidate set.
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    // The boundary is AND-ed with the standing SSD placement-block exclusion.
    let expressions = terms[0].match_expressions.as_ref().unwrap();
    assert_eq!(expressions.len(), 2);
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
    assert_eq!(expressions[0].operator, "In");
    assert_eq!(
        expressions[0].values,
        Some(vec!["acme-dedicated".to_string(), "workers".to_string()])
    );
    assert_eq!(expressions[1].key, SSD_PLACEMENT_BLOCKED_LABEL);
    assert_eq!(expressions[1].operator, "NotIn");

    // Preferred bias toward the dedicated subset.
    let preferred = preferred_scheduling_terms(&pod);
    let dedicated_terms: Vec<_> = preferred
        .iter()
        .filter(|term| {
            term.preference
                .match_expressions
                .as_ref()
                .is_some_and(|exprs| {
                    exprs
                        .iter()
                        .any(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
                })
        })
        .collect();
    assert_eq!(dedicated_terms.len(), 1);
    assert_eq!(
        dedicated_terms[0].weight,
        DEDICATED_NODE_GROUP_PREFERENCE_WEIGHT
    );
    assert_eq!(
        dedicated_terms[0]
            .preference
            .match_expressions
            .as_ref()
            .unwrap()[0]
            .values,
        Some(vec!["acme-dedicated".to_string()])
    );

    // Toleration for the owning org's dedicated taint.
    let tolerations = pod.spec.as_ref().unwrap().tolerations.as_ref().unwrap();
    assert_eq!(tolerations.len(), 1);
    assert_eq!(
        tolerations[0].key.as_deref(),
        Some(DEDICATED_NODE_TAINT_KEY)
    );
    assert_eq!(tolerations[0].operator.as_deref(), Some("Equal"));
    assert_eq!(tolerations[0].value, Some(TEST_ORG_ID.to_string()));
    assert_eq!(tolerations[0].effect.as_deref(), Some("NoSchedule"));
}

#[test]
fn shared_only_node_group_placement_renders_no_dedicated_toleration() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = shared_node_group_placement();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g2",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 2,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            node_pool: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let expressions = terms[0].match_expressions.as_ref().unwrap();
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
    assert_eq!(expressions[0].values, Some(vec!["workers".to_string()]));
    // No dedicated target: the pod must not tolerate any dedicated taint
    // and must not carry a dedicated-group preference.
    assert!(pod.spec.as_ref().unwrap().tolerations.is_none());
    assert!(preferred_scheduling_terms(&pod).iter().all(|term| {
        term.preference
            .match_expressions
            .as_ref()
            .is_none_or(|exprs| {
                exprs
                    .iter()
                    .all(|expr| expr.key != SANDBOX_NODE_GROUP_LABEL)
            })
    }));
}

#[test]
fn node_group_placement_and_drain_cohort_are_anded_in_one_term() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let cohort_toleration = PodToleration {
        key: Some("space.pplx.net/rollout-cohort".to_string()),
        operator: Some("Equal".to_string()),
        value: Some("test-2".to_string()),
        effect: Some("NoSchedule".to_string()),
        toleration_seconds: None,
    };
    let placement = dedicated_node_group_placement(true);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g3",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 3,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: None,
            direct_node_name: None,
            preferred_node_name: None,
            extra_tolerations: std::slice::from_ref(&cohort_toleration),
            extra_required_affinity: Some(("space.pplx.net/rollout-cohort", "test-2")),
            fork_disk_restore: None,
            restore_node_shortlist: Vec::new(),
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    // Both constraints must land in a single node-selector term: terms
    // are OR-ed by kube-scheduler, so two separate terms would let the
    // pod escape the node-group boundary via the cohort term (or vice
    // versa).
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let expressions = terms[0].match_expressions.as_ref().unwrap();
    assert_eq!(expressions.len(), 3);
    assert_eq!(expressions[0].key, "space.pplx.net/rollout-cohort");
    assert_eq!(expressions[1].key, SANDBOX_NODE_GROUP_LABEL);
    assert_eq!(expressions[2].key, SSD_PLACEMENT_BLOCKED_LABEL);

    // Cohort toleration and dedicated toleration both render.
    let tolerations = pod.spec.as_ref().unwrap().tolerations.as_ref().unwrap();
    assert_eq!(tolerations.len(), 2);
    assert_eq!(
        tolerations[0].key.as_deref(),
        Some("space.pplx.net/rollout-cohort")
    );
    assert_eq!(
        tolerations[1].key.as_deref(),
        Some(DEDICATED_NODE_TAINT_KEY)
    );
}

#[test]
fn pooled_pod_renders_node_group_placement() {
    let env = BTreeMap::new();
    let placement = shared_node_group_placement();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Pooled {
            common: SandboxPodCommon {
                pod_name: "space-sbx-pool-node-group-g1",
                sandbox_id: TEST_POOL_SANDBOX_ID,
                execution_generation: 1,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            pool: SandboxPoolPodMetadata {
                slot_id: TEST_POOL_SLOT_ID,
                config_id: TEST_POOL_CONFIG_ID,
                vcpu: VcpuCount::try_from_u32(2).unwrap(),
                memory: MemorySize::mib(8192).unwrap(),
                disk_mib: None,
                disk_io_limits: Default::default(),
            },
            node_group_placement: Some(&placement),
            network_policy: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let expressions = terms[0].match_expressions.as_ref().unwrap();
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
    assert_eq!(expressions[0].values, Some(vec!["workers".to_string()]));
    // Warm pods are generic-only, so no dedicated taint toleration.
    assert!(pod.spec.as_ref().unwrap().tolerations.is_none());
}

fn placement_test_runtime<'a>(
    sandbox_owner: &'a SandboxOwner,
    auto_lifecycle_json: &'a str,
    network_policy_json: &'a str,
) -> SandboxRuntimePodMetadata<'a> {
    SandboxRuntimePodMetadata {
        sandbox_owner,
        user_id: TEST_USER_ID,
        org_id: TEST_ORG_ID,
        client_id: Some(&TEST_CLIENT_ID),
        auto_lifecycle_json,
        auto_lifecycle_authority: PolicyAuthority::Cluster,
        network_policy_json,
        network_policy_generation: 1,
        network_policy_authority: PolicyAuthority::Cluster,
        expected_network_policy_ref: None,
        egress_forward_rules: false,
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: Default::default(),
        volume_encryption: false,
        runtime_kind: None,
        gvisor: None,
        gpu: None,
        memory_declared: false,
    }
}

#[test]
fn local_only_restore_keeps_direct_node_assignment_under_placement() {
    // A local-only restore has no portable snapshot: its memory and disk live
    // on the source node only. Converting the `spec.nodeName` assignment into
    // a scheduler-filtered pin would subject the resume to cordons and
    // unrelated `NoSchedule` taints and strand a sandbox that has nowhere else
    // to go. So the assignment is preserved. The boundary is still rendered and
    // is *not* dormant: kubelet evaluates required nodeAffinity on admission,
    // so a source node outside the candidate set rejects this pod rather than
    // resuming it — and with no scheduler in the loop there is no other node to
    // fall to, making that terminal. Moving such a sandbox therefore takes a
    // portable snapshot and a re-place, which is a migration, not something the
    // renderer can paper over by relaxing the boundary.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(false);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g4",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 4,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: Some("ip-10-0-0-1.ec2.internal"),
            fork_disk_restore: None,
            restore_node_shortlist: Vec::new(),
            direct_node_name: Some("ip-10-0-0-1.ec2.internal"),
            preferred_node_name: None,
            extra_tolerations: &[],
            extra_required_affinity: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let spec = pod.spec.as_ref().unwrap();
    assert_eq!(
        spec.node_name.as_deref(),
        Some("ip-10-0-0-1.ec2.internal"),
        "a local-only restore must keep its direct source-node assignment"
    );
    // No required source-node matchFields term is synthesized from the direct
    // assignment: the pod is pre-bound, so the scheduler never evaluates it.
    let terms = required_node_selector_terms(&pod);
    assert!(
        terms.iter().all(|term| term.match_fields.is_none()),
        "a pre-bound pod must not also carry a scheduler source pin"
    );
    // The boundary IS rendered. kube-scheduler is skipped, but kubelet's
    // admission re-evaluates required node affinity against the node it is
    // bound to and rejects on a mismatch — the same path this pod's worker
    // `nodeSelector` relies on. Dropping the term here would discard the only
    // enforcement a pre-bound pod still has.
    assert!(
        terms.iter().any(|term| term
            .match_expressions
            .as_ref()
            .is_some_and(|exprs| exprs.iter().any(|e| e.key == SANDBOX_NODE_GROUP_LABEL))),
        "a pre-bound pod must still carry the boundary kubelet admission checks"
    );
}

#[test]
fn dedicated_org_mismatch_renders_an_unsatisfiable_boundary() {
    // Withholding the toleration is not enough: the candidate set still names
    // the other org's groups, and the label and the taint are independent
    // control-plane writes, so a labeled-but-not-yet-tainted node would admit
    // this pod. `In (C)` AND `NotIn (C)` in one term is satisfiable by no node,
    // so the pod stays Unschedulable instead.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = NodeGroupPlacement::for_caller(
        Some(OrgId::from_uuid(Uuid::from_u128(0x999))),
        &placement_template(),
        &[
            shared_group("workers"),
            dedicated_group("acme-dedicated", OrgId::from_uuid(Uuid::from_u128(0x999))),
        ],
    )
    .unwrap();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g12",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 12,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(boundary.len(), 2, "the boundary must contradict itself");
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
    assert_eq!(boundary[0].values, boundary[1].values);
    assert!(
        pod.spec.as_ref().unwrap().tolerations.is_none(),
        "a mismatched org must not be tolerated"
    );
}

#[test]
fn placement_boundary_survives_with_every_soft_bias_disabled() {
    // The boundary must not depend on the ssd or readiness biases: with both
    // off, the early return in `sandbox_node_affinity` is the only thing that
    // could drop it.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = shared_node_group_placement();
    let config = SandboxPodConfig {
        ssd_headroom_tier_affinity: false,
        node_services_ready_affinity: false,
        ..test_pod_config()
    };
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g13",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 13,
                activation_attempt_id: None,
                template: "seed",
                content_hash: None,
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let expressions = terms[0].match_expressions.as_ref().unwrap();
    assert_eq!(
        expressions.len(),
        1,
        "only the boundary should remain with both biases off"
    );
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
}

#[test]
fn soft_pinned_restore_suppresses_the_dedicated_preference() {
    // The default restore path (`restore_source_node_hard_pin` off) renders a
    // weight-100 preferred source term and no required pin. An unconditional
    // weight-100 dedicated term would tie it and hand the choice to the
    // resource plugins — an off-source restore that pulls from S3 for nothing.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g14",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 14,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("space-worker-a"),
            fork_disk_restore: None,
            restore_node_shortlist: Vec::new(),
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            extra_tolerations: &[],
            extra_required_affinity: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    assert!(
        dedicated_preferred_terms(&pod).is_empty(),
        "a soft source preference must also suppress the dedicated preference"
    );
    let tolerations = pod.spec.as_ref().unwrap().tolerations.as_ref().unwrap();
    assert_eq!(
        tolerations[0].key.as_deref(),
        Some(DEDICATED_NODE_TAINT_KEY)
    );
}

fn dedicated_preferred_terms(pod: &Pod) -> Vec<PreferredSchedulingTerm> {
    preferred_scheduling_terms(pod)
        .into_iter()
        .filter(|term| {
            term.preference
                .match_expressions
                .as_ref()
                .is_some_and(|exprs| {
                    exprs
                        .iter()
                        .any(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
                })
        })
        .collect()
}

#[test]
fn pooled_pod_never_renders_dedicated_toleration_or_preference() {
    // A pooled pod carries no org identity, so a placement that names a
    // dedicated target cannot belong to it: a generic warm pod that landed on
    // dedicated hardware could later be claimed by an unrelated org. That is
    // an org mismatch like any other, so it takes the same fail-closed path —
    // the boundary contradicts itself and the slot pod schedules **nowhere**,
    // not onto the shared candidates. A warm-pool reconciler handed a
    // dedicated placement therefore mints pods that never bind, which is the
    // loud outcome; the quiet one would be a warm pod sitting on reserved
    // hardware.
    let env = BTreeMap::new();
    let placement = dedicated_node_group_placement(true);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Pooled {
            common: SandboxPodCommon {
                pod_name: "space-sbx-pool-node-group-g2",
                sandbox_id: TEST_POOL_SANDBOX_ID,
                execution_generation: 1,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            pool: SandboxPoolPodMetadata {
                slot_id: TEST_POOL_SLOT_ID,
                config_id: TEST_POOL_CONFIG_ID,
                vcpu: VcpuCount::try_from_u32(2).unwrap(),
                memory: MemorySize::mib(8192).unwrap(),
                disk_mib: None,
                disk_io_limits: Default::default(),
            },
            node_group_placement: Some(&placement),
            network_policy: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 1);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(
        boundary.len(),
        2,
        "an org-less pod must get the self-contradicting boundary, not a \
         satisfiable one over the shared candidates"
    );
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
    assert!(pod.spec.as_ref().unwrap().tolerations.is_none());
    assert!(dedicated_preferred_terms(&pod).is_empty());
}

#[test]
fn dedicated_rendering_requires_matching_runtime_org() {
    // A placement resolved for the wrong actor must not mint a toleration for
    // that actor's dedicated taint: the pod's trusted org identity is
    // `SandboxRuntimePodMetadata::org_id`. What keeps the pod off the other
    // org's nodes is not the taint — a `NoSchedule` taint is scheduler-only and
    // an untolerated one still lets a pre-bound pod through — but the
    // deliberately unsatisfiable boundary the mismatch renders.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = NodeGroupPlacement::for_caller(
        Some(OrgId::from_uuid(Uuid::from_u128(0x999))),
        &placement_template(),
        &[
            shared_group("workers"),
            dedicated_group("acme-dedicated", OrgId::from_uuid(Uuid::from_u128(0x999))),
        ],
    )
    .unwrap();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g5",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 5,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            node_pool: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(
        boundary.len(),
        2,
        "a mismatched org must render the self-contradicting boundary"
    );
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
    assert!(
        pod.spec.as_ref().unwrap().tolerations.is_none(),
        "a dedicated org that differs from the pod's runtime org must not be tolerated"
    );
    assert!(dedicated_preferred_terms(&pod).is_empty());
}

#[test]
fn restore_shortlist_suppresses_dedicated_preference_but_keeps_toleration() {
    // On a source-aware shortlist the source's weight-100 preference must
    // be the only NodeAffinity score: an unconditional weight-100
    // dedicated term would let a dedicated fallback tie a feasible
    // source and force an off-source restore. The toleration stays — the
    // restore must still be able to land on a dedicated source.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g6",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 6,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                activation_attempt_id: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("node-a"),
            direct_node_name: None,
            preferred_node_name: Some("node-a"),
            restore_node_shortlist: vec!["node-a".to_string(), "node-b".to_string()],
            extra_tolerations: &[],
            extra_required_affinity: None,
            fork_disk_restore: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let tolerations = pod.spec.as_ref().unwrap().tolerations.as_ref().unwrap();
    assert_eq!(
        tolerations[0].key.as_deref(),
        Some(DEDICATED_NODE_TAINT_KEY),
        "the dedicated toleration must survive a shortlist restore"
    );
    assert!(
        dedicated_preferred_terms(&pod).is_empty(),
        "the dedicated preference must not compete with the source preference"
    );

    // The load-bearing invariant of the whole change: node-selector terms are
    // ORed, so a shortlist that repeats the source pin per term must repeat the
    // node-group boundary in *every* one of them. A term that carries only
    // `matchFields: metadata.name` is a hole — the scheduler would satisfy it on
    // a shared fallback while the pod carries the dedicated toleration — so the
    // boundary would stop constraining placement at all. (This fixture uses a
    // generic template, whose set legally includes `workers`; the same hole on
    // an org-specific template's set is what puts a private rootfs on shared
    // hardware.)
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 2, "one ORed term per shortlisted node");
    for (index, term) in terms.iter().enumerate() {
        let expressions = term
            .match_expressions
            .as_ref()
            .unwrap_or_else(|| panic!("term {index} carries no match expressions"));
        let boundary = expressions
            .iter()
            .find(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
            .unwrap_or_else(|| panic!("term {index} is missing the node-group boundary"));
        assert_eq!(boundary.operator, "In");
        assert_eq!(
            boundary.values,
            Some(vec!["acme-dedicated".to_string(), "workers".to_string()]),
            "term {index} must constrain the whole candidate set"
        );
        assert!(
            term.match_fields.is_some(),
            "term {index} must still pin one shortlisted node"
        );
    }
}

#[test]
fn dedicated_preference_is_gated_on_node_services_readiness() {
    // The dedicated preference is weight-100, the same cap as the readiness
    // preference, so leaving it ungated lets a not-ready dedicated node tie a
    // ready one and hand the choice to the remaining scoring plugins — the
    // daemon wait the readiness bias exists to avoid. Gate it the way the
    // template-cache preference is gated: AND the readiness requirement into
    // the term so a rolling dedicated node scores nothing here.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let config = SandboxPodConfig {
        node_services_ready_affinity: true,
        ..test_pod_config()
    };
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g9",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 9,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let dedicated = dedicated_preferred_terms(&pod);
    assert_eq!(dedicated.len(), 1);
    let expressions = dedicated[0].preference.match_expressions.as_ref().unwrap();
    assert_eq!(
        expressions.len(),
        2,
        "the dedicated preference must AND the readiness requirement when the bias is on"
    );
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
    // Spelled out rather than compared against `node_services_ready_requirement()`:
    // asserting a rendered value against the helper that rendered it passes even
    // if the helper inverts the sense, which is the one mistake worth catching
    // here — `NotIn ["false"]` and `In ["false"]` differ by every node.
    assert_eq!(expressions[1].key, NODE_SERVICES_READY_LABEL);
    assert_eq!(expressions[1].operator, "NotIn");
    assert_eq!(
        expressions[1].values.as_deref(),
        Some([NODE_SERVICES_NOT_READY_VALUE.to_string()].as_slice())
    );
}

#[test]
fn dedicated_preference_is_ungated_when_readiness_bias_is_off() {
    // With the bias off there is no readiness preference to tie, so the
    // dedicated term stays a plain node-group match.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g10",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 10,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let dedicated = dedicated_preferred_terms(&pod);
    assert_eq!(dedicated.len(), 1);
    let expressions = dedicated[0].preference.match_expressions.as_ref().unwrap();
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, SANDBOX_NODE_GROUP_LABEL);
}

#[test]
fn all_shared_placement_for_another_org_fails_closed() {
    // The case a dedicated-only org check misses entirely. "Shared" means
    // shared among the orgs a caller was cleared to include, so a candidate set
    // computed for the triggering actor's org rather than the sandbox's owning
    // org — the confusion `NodeGroup::compatible` warns about on restore and
    // drain-migrate paths — must not render a satisfiable boundary just because
    // it happens to contain no dedicated groups.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let other_org = OrgId::from_uuid(Uuid::from_u128(0x999));
    let placement = NodeGroupPlacement::for_caller(
        Some(other_org),
        &placement_template(),
        &[shared_group("other-orgs-shared")],
    )
    .unwrap();
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g17",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 17,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let terms = required_node_selector_terms(&pod);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(
        boundary.len(),
        2,
        "an all-shared placement for another org must still fail closed"
    );
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
    assert!(pod.spec.as_ref().unwrap().tolerations.is_none());
}

#[test]
fn org_less_placement_on_an_org_owned_pod_fails_closed() {
    // The other direction of the org cross-check, and the one no production
    // path produces today: an org-less candidate set — the shape the warm pool
    // resolves, generic groups only — rendered onto a pod that *does* carry an
    // org.
    //
    // The property: a set resolved without an org identity was not resolved for
    // this sandbox, so it must not render a satisfiable boundary even though it
    // is narrower than what that org would have got. Narrower is not the same
    // as "computed for the right question", and the boundary is not a place to
    // render an answer to a different one.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement =
        NodeGroupPlacement::for_caller(None, &placement_template(), &[shared_group("workers")])
            .expect("a generic group admits a generic template for an org-less caller");
    assert_eq!(placement.caller_org(), None);
    // No dedicated subset is even representable for an org-less caller, so the
    // toleration assertion at the end is about the *boundary* failing closed —
    // not about the toleration, which could not have been emitted either way.
    assert!(!placement.targets_dedicated_capacity());
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g18",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 18,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            // This runtime carries an org, which is what makes the pair a
            // mismatch — a pooled pod (the only org-less pod there is) renders
            // no runtime block at all.
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let terms = required_node_selector_terms(&pod);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(
        boundary.len(),
        2,
        "an org-less placement on an org-owned pod must fail closed"
    );
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
    assert!(pod.spec.as_ref().unwrap().tolerations.is_none());
}

#[test]
fn placement_for_a_different_template_fails_closed() {
    // A candidate set is derived from an (org, template) pair. A generic
    // template's set legally includes shared groups; reusing it for a pod whose
    // template is org-specific would put that rootfs on shared hardware, so the
    // template is cross-checked exactly like the org.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = shared_node_group_placement();
    assert_eq!(placement.template().as_str(), "seed");
    let pod = build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::OnDemand {
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g18",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 18,
                activation_attempt_id: None,
                // Not the template the placement was resolved for.
                template: "acme-secret",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_pool: None,
            node_group_placement: Some(&placement),
        },
    );

    let terms = required_node_selector_terms(&pod);
    let boundary: Vec<_> = terms[0]
        .match_expressions
        .as_ref()
        .unwrap()
        .iter()
        .filter(|expr| expr.key == SANDBOX_NODE_GROUP_LABEL)
        .collect();
    assert_eq!(
        boundary.len(),
        2,
        "a placement resolved for another template must fail closed"
    );
    let operators: Vec<&str> = boundary.iter().map(|e| e.operator.as_str()).collect();
    assert!(operators.contains(&"In") && operators.contains(&"NotIn"));
}

#[test]
fn an_empty_preferred_node_name_does_not_drop_the_required_shortlist() {
    // The dedicated-preference gate needs to know whether a *usable* source
    // preference exists, but that emptiness check must not be hoisted onto
    // `preferred_node_name` upstream: the hard-pin match reads it to decide
    // whether to emit the required shortlist at all, so filtering it there
    // would silently widen a required constraint to the whole fleet.
    //
    // The empty name is not a synthetic value with no path here: the caller
    // derives it from the source node's stored address via `Option::flatten`,
    // which drops `None` and passes `Some("")` straight through, and the field
    // is a plain `&str` rather than a validated node-name type.
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let placement = dedicated_node_group_placement(true);
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                pod_name: "space-sbx-node-group-g19",
                sandbox_id: TEST_SANDBOX_ID,
                execution_generation: 19,
                activation_attempt_id: None,
                template: "seed",
                content_hash: Some(TEST_CONTENT_HASH),
                env: &env,
                traceparent: None,
                environment: None,
            },
            runtime: placement_test_runtime(
                &sandbox_owner,
                &auto_lifecycle_json,
                &network_policy_json,
            ),
            node_group_placement: Some(&placement),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some(""),
            fork_disk_restore: None,
            restore_node_shortlist: vec![
                "space-worker-a".to_string(),
                "space-worker-b".to_string(),
            ],
            direct_node_name: None,
            preferred_node_name: Some(""),
            extra_tolerations: &[],
            extra_required_affinity: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    let terms = required_node_selector_terms(&pod);
    assert_eq!(
        terms.len(),
        2,
        "the required shortlist must survive an empty source-node name"
    );
    for term in &terms {
        assert!(
            term.match_fields.is_some(),
            "every ORed term must still pin one shortlisted node"
        );
    }
    // The dedicated preference stays suppressed here — not because the name is
    // empty, but because a required shortlist exists at all, and within one the
    // source preference owns the scoring. In this fixture the source name is
    // empty, so no source preference is rendered either and no affinity
    // preference orders the two shortlisted nodes; the required terms still
    // bound the choice to them, which is the property under test.
    assert!(dedicated_preferred_terms(&pod).is_empty());
    // The toleration survives, so a dedicated shortlisted node is reachable.
    let tolerations = pod.spec.as_ref().unwrap().tolerations.as_ref().unwrap();
    assert_eq!(
        tolerations[0].key.as_deref(),
        Some(DEDICATED_NODE_TAINT_KEY)
    );
}

#[test]
fn cold_create_env_reaches_infra_pod_contract() {
    let contract: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../shim/testdata/cold-create-env.json"
    ))
    .unwrap();
    let mut env = BTreeMap::from([
        ("EMPTY".to_string(), "".to_string()),
        (
            "FROZEN".to_string(),
            "original café 雪 / line\nbreak".to_string(),
        ),
        ("EQUALS".to_string(), "a=b=c".to_string()),
        ("MULTILINE".to_string(), "first\nsecond".to_string()),
        ("UNICODE".to_string(), "雪 café 🚀".to_string()),
        (
            "SPACE_INTERNAL_TOKEN".to_string(),
            "must-not-leak".to_string(),
        ),
        (
            "SPACE_INTERNAL_CONTROL_TOKEN".to_string(),
            "must-not-leak".to_string(),
        ),
    ]);
    let auto = test_auto_lifecycle_json();
    let network = test_network_policy_json();
    let owner = test_sandbox_owner();
    for case in ["frozen", "maximum", "empty"] {
        if case == "empty" {
            env.clear();
        }
        let maximum_control_values = case == "maximum";
        if maximum_control_values {
            // Existing EnvMap limits, including worst-case JSON escaping.
            env = (0..256)
                .map(|i| (format!("K{i:0127}"), "\u{1}".repeat(128)))
                .collect();
            pplx_space_guest_process::EnvMap::try_from(env.clone()).unwrap();
        }
        let runtime = test_runtime(&owner, &auto, &network);
        let common = test_common("space-sbx-env-g1", TEST_SANDBOX_ID, 1, &env);
        let pod = build_sandbox_pod(&test_pod_config(), on_demand_request(common, runtime));
        let annotations = pod.metadata.annotations.as_ref().unwrap();
        let wire = &annotations[SANDBOX_PROCESS_ENV_ANNOTATION];
        if maximum_control_values {
            use base64::Engine as _;
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(wire)
                .unwrap();
            let expected: String = env.iter().map(|(k, v)| format!("{k}={v}\0")).collect();
            assert_eq!(decoded, expected.as_bytes());
            // Kubernetes's existing total annotation cap, including the maximum
            // supported network policy, still admits this valid environment.
            let other_bytes: usize = annotations
                .iter()
                .filter(|(k, _)| k.as_str() != SANDBOX_NETWORK_POLICY_ANNOTATION)
                .map(|(k, v)| k.len() + v.len())
                .sum();
            assert!(
                other_bytes
                    + SANDBOX_NETWORK_POLICY_ANNOTATION.len()
                    + MAX_SANDBOX_NETWORK_POLICY_ANNOTATION_BYTES
                    < 256 * 1024
            );
        } else if case == "empty" {
            assert_eq!(wire, "");
        } else {
            assert_eq!(
                wire,
                contract["metadata"]["annotations"][SANDBOX_PROCESS_ENV_ANNOTATION]
                    .as_str()
                    .unwrap()
            );
            let rendered = serde_json::to_value(&pod).unwrap();
            assert_eq!(
                rendered["spec"]["containers"][0]["env"],
                contract["spec"]["containers"][0]["env"]
            );
        }
    }
}

/// A stopped re-placement pod names its materialization to the shim: the
/// `stopped-materialization` checkpoint, the exact artifact URI and the artifact
/// id. Without the id the same evacuation pod keeps the checkpoint its
/// artifact kind selects, so the field is what changes the shim's intent.
#[test]
fn a_stopped_re_placement_pod_names_its_materialization_to_the_shim() {
    let artifact_id = pplx_space_snapshot_model::LocalArtifactId::new();
    let materializing = render_stopped_re_placement(Some(StoppedMaterialization {
        artifact_id,
        excluded_node_names: &[],
    }))
    .metadata
    .annotations
    .expect("sandbox pod should include annotations");
    assert_eq!(
        materializing
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some(STOPPED_MATERIALIZATION_CHECKPOINT)
    );
    assert_eq!(
        materializing
            .get(SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION)
            .cloned(),
        Some(artifact_id.to_string())
    );
    assert_eq!(
        materializing
            .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
            .map(String::as_str),
        Some(STOPPED_RE_PLACEMENT_STORAGE_URI)
    );

    let restoring = render_stopped_re_placement(None)
        .metadata
        .annotations
        .expect("sandbox pod should include annotations");
    assert_eq!(
        restoring
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some("suspend")
    );
    assert!(!restoring.contains_key(SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION));
}

/// A stopped re-placement can't be scheduled onto a node an earlier execution
/// ran on: each one is a required `metadata.name NotIn`, one value per
/// requirement as Kubernetes validation requires. With nothing to exclude the
/// pod's affinity is exactly an ordinary evacuation pod's.
#[test]
fn a_stopped_re_placement_pod_is_kept_off_every_prior_host() {
    let excluded = vec!["worker-a".to_string(), "worker-b".to_string()];
    let pod = render_stopped_re_placement(Some(StoppedMaterialization {
        artifact_id: pplx_space_snapshot_model::LocalArtifactId::new(),
        excluded_node_names: &excluded,
    }));
    let terms = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node| {
            node.required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .map(|selector| selector.node_selector_terms.clone())
        .expect("an excluded host must render a required node affinity");
    assert!(!terms.is_empty());
    for term in &terms {
        let fields = term.match_fields.clone().unwrap_or_default();
        for node in &excluded {
            assert!(
                fields.iter().any(|field| field.key == NODE_NAME_MATCH_FIELD
                    && field.operator == "NotIn"
                    && field.values.as_deref() == Some(std::slice::from_ref(node))),
                "every required term must exclude {node}: {fields:?}"
            );
        }
    }

    let affinity = |pod: Pod| pod.spec.and_then(|spec| spec.affinity);
    assert_eq!(
        affinity(render_stopped_re_placement(Some(StoppedMaterialization {
            artifact_id: pplx_space_snapshot_model::LocalArtifactId::new(),
            excluded_node_names: &[],
        }))),
        affinity(render_stopped_re_placement(None)),
        "a re-placement with no prior host renders an ordinary evacuation pod's affinity"
    );
}

const STOPPED_RE_PLACEMENT_STORAGE_URI: &str = "s3://space-test/stopped-disk?region=us-east-1";

fn render_stopped_re_placement(stopped_materialization: Option<StoppedMaterialization<'_>>) -> Pod {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g4",
                TEST_SANDBOX_ID,
                4,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(STOPPED_RE_PLACEMENT_STORAGE_URI),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    )
}

fn environment_requirement(
    reference: &pplx_space_execution_spec::EnvironmentReference,
) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: environment_label_key(reference),
        operator: "In".to_string(),
        values: Some(vec![ENVIRONMENT_USABLE_LABEL_VALUE.to_string()]),
    }
}

fn bound_environment() -> pplx_space_execution_spec::EnvironmentReference {
    format!("sha256:{}", "e".repeat(64)).parse().unwrap()
}

#[test]
fn a_bound_pod_requires_its_environment_label_and_an_unbound_one_does_not() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let render = |environment| {
        build_sandbox_pod(
            &test_pod_config(),
            on_demand_request(
                SandboxPodCommon {
                    environment,
                    ..test_common("space-sbx-env-g1", TEST_SANDBOX_ID, 1, &env)
                },
                test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
            ),
        )
    };

    let bound = render(Some(PodEnvironment {
        reference: bound_environment(),
        required: true,
    }));
    let terms = required_node_selector_terms(&bound);
    assert_eq!(terms.len(), 1);
    assert!(
        terms[0]
            .match_expressions
            .as_ref()
            .unwrap()
            .contains(&environment_requirement(&bound_environment()))
    );

    let unbound = render(None);
    assert!(
        required_node_selector_terms(&unbound)
            .iter()
            .flat_map(|term| term.match_expressions.iter().flatten())
            .all(|expression| !is_environment_label_key(&expression.key)),
        "an unbound pod renders no environment term"
    );
}

/// The environment annotations a bound on-demand pod renders in shadow and
/// on are the ones `shim/testdata/bound-create-environment.json` gives the
/// shim, whose test reads the same file: shadow names the environment for
/// the census only, and on also tells the shim to require it at create.
#[test]
fn bound_create_environment_reaches_the_shim_contract() {
    let contract: BTreeMap<String, BTreeMap<String, String>> = serde_json::from_str(include_str!(
        "../../../../../shim/testdata/bound-create-environment.json"
    ))
    .unwrap();
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    for (mode, required) in [("shadow", false), ("on", true)] {
        let pod = build_sandbox_pod(
            &test_pod_config(),
            on_demand_request(
                SandboxPodCommon {
                    environment: Some(PodEnvironment {
                        reference: bound_environment(),
                        required,
                    }),
                    ..test_common("space-sbx-env-g1", TEST_SANDBOX_ID, 1, &env)
                },
                test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
            ),
        );
        let rendered: BTreeMap<String, String> = pod
            .metadata
            .annotations
            .unwrap()
            .into_iter()
            .filter(|(key, _)| {
                key == SANDBOX_ENVIRONMENT_ANNOTATION
                    || key == SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION
            })
            .collect();
        assert_eq!(rendered, contract[mode], "{mode}");
    }
}

/// A restore pre-bound to its source node renders no other affinity: the
/// scheduler is bypassed, so no scoring or exclusion term applies. Its
/// environment requirement still has to render, since kubelet checks required
/// node affinity at admission and refuses the pod on a node without the label.
#[test]
fn a_direct_assigned_restore_still_requires_its_environment() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let render = |environment| {
        build_sandbox_pod(
            &test_pod_config(),
            SandboxPodRequest::Restore {
                stopped_materialization: None,
                artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
                common: SandboxPodCommon {
                    environment,
                    ..test_common("space-sbx-env-g3", TEST_SANDBOX_ID, 3, &env)
                },
                runtime: test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: Some("node-a"),
                fork_disk_restore: None,
                direct_node_name: Some("node-a"),
                preferred_node_name: None,
                restore_node_shortlist: Vec::new(),
                extra_tolerations: &[],
                extra_required_affinity: None,
                node_group_placement: None,
                runtime_upgrade: None,
                cold_boot_target_environment: None,
            },
        )
    };

    let unbound = render(None);
    assert!(
        unbound.spec.as_ref().unwrap().affinity.is_none(),
        "the fixture renders no other affinity"
    );
    let bound = render(Some(PodEnvironment {
        reference: bound_environment(),
        required: true,
    }));
    let terms = required_node_selector_terms(&bound);
    assert_eq!(terms.len(), 1);
    assert_eq!(
        terms[0].match_expressions.as_deref(),
        Some([environment_requirement(&bound_environment())].as_slice())
    );
}

#[test]
fn every_shortlist_term_repeats_the_environment_requirement() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let pod = build_sandbox_pod(
        &SandboxPodConfig {
            restore_source_node_hard_pin: true,
            ..test_pod_config()
        },
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: SandboxPodCommon {
                environment: Some(PodEnvironment {
                    reference: bound_environment(),
                    required: true,
                }),
                ..test_common("space-sbx-env-g2", TEST_SANDBOX_ID, 2, &env)
            },
            runtime: test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
            suspend_restore_storage_uri: Some(
                "s3://space-test/suspend-snapshots/current?region=us-east-1",
            ),
            suspend_restore_source_node: Some("node-a"),
            direct_node_name: None,
            preferred_node_name: Some("node-a"),
            restore_node_shortlist: vec!["node-a".to_string(), "node-b".to_string()],
            extra_tolerations: &[],
            extra_required_affinity: None,
            fork_disk_restore: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );

    // Terms are ORed, so a term without the requirement would let the pod
    // land on a node without the environment through it.
    let terms = required_node_selector_terms(&pod);
    assert_eq!(terms.len(), 2);
    for term in terms {
        assert!(
            term.match_expressions
                .unwrap_or_default()
                .contains(&environment_requirement(&bound_environment()))
        );
    }
}

#[test]
fn a_shadowed_pod_records_its_environment_without_requiring_it() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let render = |environment| {
        build_sandbox_pod(
            &test_pod_config(),
            on_demand_request(
                SandboxPodCommon {
                    environment,
                    ..test_common("space-sbx-env-g3", TEST_SANDBOX_ID, 1, &env)
                },
                test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
            ),
        )
    };
    let annotation = |pod: &Pod| {
        pod.metadata
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(SANDBOX_ENVIRONMENT_ANNOTATION))
            .cloned()
    };
    let has_environment_term = |pod: &Pod| {
        required_node_selector_terms(pod)
            .iter()
            .flat_map(|term| term.match_expressions.iter().flatten())
            .any(|expression| is_environment_label_key(&expression.key))
    };

    for required in [false, true] {
        let pod = render(Some(PodEnvironment {
            reference: bound_environment(),
            required,
        }));
        assert_eq!(annotation(&pod), Some(bound_environment().to_string()));
        assert_eq!(has_environment_term(&pod), required, "required: {required}");
    }
    let unbound = render(None);
    assert_eq!(annotation(&unbound), None);
    assert!(!has_environment_term(&unbound));

    // Shadow places exactly as off: the PodSpec is the same, and the
    // metadata differs only by the recorded environment.
    let mut shadowed = render(Some(PodEnvironment {
        reference: bound_environment(),
        required: false,
    }));
    assert_eq!(shadowed.spec, unbound.spec, "shadow renders off's PodSpec");
    shadowed
        .metadata
        .annotations
        .as_mut()
        .unwrap()
        .remove(SANDBOX_ENVIRONMENT_ANNOTATION);
    assert_eq!(shadowed.metadata, unbound.metadata);
}

/// The partition-less presence key is the one every reader and older
/// publisher uses: pin its exact value so twin support can't move it.
#[test]
fn template_build_label_key_is_unchanged() {
    assert_eq!(
        template_build_presence_label_key("seed", "sha256:abc"),
        "space.pplx.net/template-build-seed-dde61e5dbf96b1909cdf1c6f"
    );
}

#[test]
fn template_partition_label_key_is_a_distinct_presence_key() {
    let environment: TemplateCachePartition =
        TemplateCachePartition::from_key(&format!("sha256:{}", "cd".repeat(32))).unwrap();
    let partition_less = template_build_presence_label_key("seed", "sha256:abc");
    let legacy =
        template_partition_presence_label_key("seed", "sha256:abc", TemplateCachePartition::Legacy);
    let bound = template_partition_presence_label_key("seed", "sha256:abc", environment);
    assert_ne!(legacy, partition_less);
    assert_ne!(bound, partition_less);
    assert_ne!(bound, legacy);
    for key in [&legacy, &bound] {
        let (_, name) = key.split_once('/').unwrap();
        assert!(key.starts_with("space.pplx.net/template-build-seed-"));
        assert!(name.len() <= 63);
        assert!(is_template_presence_metadata_key(key));
    }
}

/// A pod that requires its environment prefers a node holding the build in
/// that environment's cache partition, since a twin shares its original's
/// digest; an unbound or shadowed pod prefers a node holding the digest in
/// any partition.
#[test]
fn a_bound_pod_prefers_a_node_caching_its_environment_s_build() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let preferred_template_key = |environment: Option<PodEnvironment>| {
        let pod = build_sandbox_pod(
            &test_pod_config(),
            SandboxPodRequest::OnDemand {
                common: SandboxPodCommon {
                    environment,
                    ..test_common("space-sbx-bound-g1", TEST_SANDBOX_ID, 1, &env)
                },
                runtime: test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
                node_pool: None,
                node_group_placement: None,
            },
        );
        preferred_scheduling_terms(&pod)
            .into_iter()
            .flat_map(|term| term.preference.match_expressions.unwrap_or_default())
            .map(|expression| expression.key)
            .find(|key| is_template_presence_metadata_key(key))
            .expect("an on-demand create prefers a node caching its template")
    };
    let bound = PodEnvironment {
        reference: bound_environment(),
        required: true,
    };
    assert_eq!(
        preferred_template_key(Some(bound)),
        template_partition_presence_label_key("seed", TEST_CONTENT_HASH, bound.cache_partition())
    );
    assert_ne!(bound.cache_partition(), TemplateCachePartition::Legacy);
    let any_partition = template_build_presence_label_key("seed", TEST_CONTENT_HASH);
    assert_eq!(preferred_template_key(None), any_partition);
    let shadowed = PodEnvironment {
        required: false,
        ..bound
    };
    assert_eq!(preferred_template_key(Some(shadowed)), any_partition);
}

#[test]
fn an_environment_write_round_trips_and_stays_outside_the_template_write_prefix() {
    let reference = TemplateReference::from_str(&format!("seed@{TEST_CONTENT_HASH}")).unwrap();
    let write = TemplateEnvironmentWrite::new(reference.clone(), bound_environment()).unwrap();
    let key = write.annotation_key();
    let value = write.annotation_value();

    assert_eq!(
        parse_template_environment_write_annotation(&key, &value),
        Some(write.clone())
    );
    // A node-ctl that predates it doesn't parse it as a template write.
    assert!(!is_template_write_annotation_key(&key));
    assert_eq!(parse_template_write_annotation(&key, &value), None);
    // Each environment's request of a digest has its own key.
    let other = TemplateEnvironmentWrite::new(
        reference,
        format!("sha256:{}", "f".repeat(64)).parse().unwrap(),
    )
    .unwrap();
    assert_ne!(other.annotation_key(), key);
    // Only an exact digest names one build.
    assert_eq!(
        TemplateEnvironmentWrite::new(
            TemplateReference::from_str("seed:latest").unwrap(),
            bound_environment()
        ),
        None
    );
    // A tag after a valid environment reaches the digest check, and fails it.
    assert_eq!(
        parse_template_environment_write_annotation(
            &key,
            &format!("{} seed:latest", bound_environment())
        ),
        None
    );
}

#[test]
fn gvisor_runtime_renders_without_gpu_spec() {
    let config = test_pod_config();
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();

    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-gvisor-cpu-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );

    let spec = pod.spec.as_ref().expect("gvisor pod spec");
    assert_eq!(
        spec.runtime_class_name.as_deref(),
        Some(DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS)
    );
    assert_eq!(spec.active_deadline_seconds, None);

    let node_selector = spec.node_selector.as_ref().expect("node selector");
    assert_eq!(
        node_selector
            .get(GVISOR_READY_NODE_SELECTOR_KEY)
            .map(String::as_str),
        Some(GVISOR_READY_NODE_SELECTOR_VALUE)
    );
    assert_eq!(
        node_selector
            .get(config.sandbox_node_selector_key)
            .map(String::as_str),
        Some(config.sandbox_node_selector_value)
    );

    let labels = pod.metadata.labels.as_ref().expect("labels");
    assert!(!labels.contains_key(KUEUE_QUEUE_NAME_LABEL));
    assert!(!labels.contains_key(KUEUE_PRIORITY_CLASS_LABEL));

    let resources = spec.containers[0].resources.as_ref().expect("resources");
    assert!(
        !resources
            .requests
            .as_ref()
            .unwrap()
            .contains_key(NVIDIA_GPU_RESOURCE)
    );
    assert!(
        !resources
            .limits
            .as_ref()
            .unwrap()
            .contains_key(NVIDIA_GPU_RESOURCE)
    );
}

#[test]
fn gvisor_runtime_with_gpu_pod_spec_renders_runtime_class_resources_selector_kueue_and_deadline() {
    let config = test_pod_config();
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();
    let gpu = SandboxGpuPodSpec::new(2)
        .with_kueue_queue_name("gpu-local-queue")
        .with_kueue_priority_class("gpu-interactive")
        .with_active_deadline_seconds(3600);

    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-gpu-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                gpu: Some(&gpu),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );

    let spec = pod.spec.as_ref().expect("gpu pod spec");
    assert_eq!(
        spec.runtime_class_name.as_deref(),
        Some(DEFAULT_GVISOR_SANDBOX_RUNTIME_CLASS)
    );
    assert_eq!(spec.active_deadline_seconds, Some(3600));

    let node_selector = spec.node_selector.as_ref().expect("gpu pod node selector");
    assert_eq!(
        node_selector
            .get(GVISOR_READY_NODE_SELECTOR_KEY)
            .map(String::as_str),
        Some(GVISOR_READY_NODE_SELECTOR_VALUE)
    );
    assert_eq!(
        node_selector
            .get(config.sandbox_node_selector_key)
            .map(String::as_str),
        Some(config.sandbox_node_selector_value)
    );

    let labels = pod.metadata.labels.as_ref().expect("gpu pod labels");
    assert_eq!(
        labels.get(KUEUE_QUEUE_NAME_LABEL).map(String::as_str),
        Some("gpu-local-queue")
    );
    assert_eq!(
        labels.get(KUEUE_PRIORITY_CLASS_LABEL).map(String::as_str),
        Some("gpu-interactive")
    );

    let resources = spec.containers[0]
        .resources
        .as_ref()
        .expect("gpu container resources");
    let requests = resources.requests.as_ref().expect("requests");
    let limits = resources.limits.as_ref().expect("limits");
    assert_eq!(
        requests.get(NVIDIA_GPU_RESOURCE),
        Some(&Quantity("2".into()))
    );
    assert_eq!(limits.get(NVIDIA_GPU_RESOURCE), Some(&Quantity("2".into())));
    assert_eq!(
        requests.get(SANDBOX_NETWORK_SLOTS_RESOURCE),
        Some(&Quantity("1".into()))
    );
    assert_eq!(
        limits.get(SANDBOX_NETWORK_SLOTS_RESOURCE),
        Some(&Quantity("1".into()))
    );
}

#[test]
fn non_gvisor_runtime_with_gpu_spec_keeps_base_runtime_class_and_omits_gvisor_selector() {
    let config = test_pod_config();
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();
    let gpu = SandboxGpuPodSpec::new(1)
        .with_kueue_queue_name("gpu-local-queue")
        .with_active_deadline_seconds(1800);
    let gvisor_override = SandboxGvisorPodConfig::new()
        .with_runtime_class_name("gvisor-custom")
        .with_ready_node_selector("example.com/gvisor-ready", "enabled");

    for runtime_kind in [
        None,
        Some(RuntimeKind::Firecracker),
        Some(RuntimeKind::CloudHypervisor),
    ] {
        let pod = build_sandbox_pod(
            &config,
            SandboxPodRequest::OnDemand {
                common: test_common("space-sbx-ch-gpu-g1", TEST_SANDBOX_ID, 1, &env),
                runtime: SandboxRuntimePodMetadata {
                    runtime_kind,
                    gvisor: Some(&gvisor_override),
                    gpu: Some(&gpu),
                    ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
                },
                node_pool: None,
                node_group_placement: None,
            },
        );

        let spec = pod.spec.as_ref().expect("pod spec");
        assert_eq!(
            spec.runtime_class_name.as_deref(),
            Some(config.runtime_class_name),
            "non-gVisor runtime_kind {runtime_kind:?} must keep base runtimeClassName"
        );
        assert_eq!(spec.active_deadline_seconds, Some(1800));

        let node_selector = spec.node_selector.as_ref().expect("node selector");
        assert!(!node_selector.contains_key(GVISOR_READY_NODE_SELECTOR_KEY));
        assert!(!node_selector.contains_key("example.com/gvisor-ready"));

        let labels = pod.metadata.labels.as_ref().expect("labels");
        assert_eq!(
            labels.get(KUEUE_QUEUE_NAME_LABEL).map(String::as_str),
            Some("gpu-local-queue")
        );

        let resources = spec.containers[0].resources.as_ref().expect("resources");
        assert_eq!(
            resources
                .requests
                .as_ref()
                .unwrap()
                .get(NVIDIA_GPU_RESOURCE),
            Some(&Quantity("1".into()))
        );
        assert_eq!(
            resources.limits.as_ref().unwrap().get(NVIDIA_GPU_RESOURCE),
            Some(&Quantity("1".into()))
        );
    }
}

#[test]
fn gpu_pod_spec_zero_gpus_matches_cpu_only_pod_exactly() {
    let config = test_pod_config();
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();
    let zero_gpu = SandboxGpuPodSpec::new(0)
        .with_kueue_queue_name("gpu-local-queue")
        .with_kueue_priority_class("gpu-interactive")
        .with_active_deadline_seconds(1800);

    let cpu_only = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-cpu-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json),
            node_pool: None,
            node_group_placement: None,
        },
    );
    let zero_gpu_pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-cpu-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: SandboxRuntimePodMetadata {
                gpu: Some(&zero_gpu),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );

    assert_eq!(zero_gpu_pod, cpu_only);
    let spec = cpu_only.spec.as_ref().expect("cpu pod spec");
    assert_eq!(
        spec.runtime_class_name.as_deref(),
        Some(config.runtime_class_name)
    );
    assert_eq!(spec.active_deadline_seconds, None);
    assert!(
        !spec
            .node_selector
            .as_ref()
            .expect("node selector")
            .contains_key(GVISOR_READY_NODE_SELECTOR_KEY)
    );
    let labels = cpu_only.metadata.labels.as_ref().expect("labels");
    assert!(!labels.contains_key(KUEUE_QUEUE_NAME_LABEL));
    assert!(!labels.contains_key(KUEUE_PRIORITY_CLASS_LABEL));
    let resources = spec.containers[0].resources.as_ref().expect("resources");
    assert!(
        !resources
            .requests
            .as_ref()
            .unwrap()
            .contains_key(NVIDIA_GPU_RESOURCE)
    );
    assert!(
        !resources
            .limits
            .as_ref()
            .unwrap()
            .contains_key(NVIDIA_GPU_RESOURCE)
    );
}

#[test]
fn gvisor_config_supports_custom_runtime_class_and_omits_unset_optional_gpu_fields() {
    let config = test_pod_config();
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();
    let gvisor = SandboxGvisorPodConfig::new()
        .with_runtime_class_name("gvisor-nvproxy-v2")
        .with_ready_node_selector("example.com/gpu-ready", "enabled");
    let gpu = SandboxGpuPodSpec::new(1).with_active_deadline_seconds(0);

    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-gpu-custom-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                gvisor: Some(&gvisor),
                gpu: Some(&gpu),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );

    let spec = pod.spec.as_ref().expect("gpu pod spec");
    assert_eq!(
        spec.runtime_class_name.as_deref(),
        Some("gvisor-nvproxy-v2")
    );
    assert_eq!(spec.active_deadline_seconds, None);
    let node_selector = spec.node_selector.as_ref().expect("node selector");
    assert_eq!(
        node_selector
            .get("example.com/gpu-ready")
            .map(String::as_str),
        Some("enabled")
    );
    let labels = pod.metadata.labels.as_ref().expect("labels");
    assert!(!labels.contains_key(KUEUE_QUEUE_NAME_LABEL));
    assert!(!labels.contains_key(KUEUE_PRIORITY_CLASS_LABEL));
    let resources = spec.containers[0].resources.as_ref().expect("resources");
    assert_eq!(
        resources
            .requests
            .as_ref()
            .unwrap()
            .get(NVIDIA_GPU_RESOURCE),
        Some(&Quantity("1".into()))
    );
    assert_eq!(
        resources.limits.as_ref().unwrap().get(NVIDIA_GPU_RESOURCE),
        Some(&Quantity("1".into()))
    );
}

#[test]
fn gvisor_bootstrap_renders_init_container_empty_dir_and_command() {
    let config = test_pod_config();
    let sandbox_owner = test_sandbox_owner();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let env = BTreeMap::new();
    let gvisor = SandboxGvisorPodConfig::new().with_bootstrap(SandboxGvisorBootstrapConfig::new(
        "registry.example.com/space/spaced-init:v1",
    ));

    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common("space-sbx-gvisor-boot-g1", TEST_SANDBOX_ID, 1, &env),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                gvisor: Some(&gvisor),
                gpu: None,
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );

    let spec = pod.spec.as_ref().expect("gvisor pod spec");
    let init_containers = spec.init_containers.as_ref().expect("init containers");
    assert_eq!(init_containers.len(), 1);
    assert_eq!(init_containers[0].name, GVISOR_SPACED_INIT_CONTAINER_NAME);
    assert_eq!(
        init_containers[0].image.as_deref(),
        Some("registry.example.com/space/spaced-init:v1")
    );
    let volumes = spec.volumes.as_ref().expect("volumes");
    assert_eq!(volumes.len(), 1);
    assert_eq!(volumes[0].name, GVISOR_SPACED_BIN_VOLUME_NAME);
    assert!(volumes[0].empty_dir.is_some());

    let main = &spec.containers[0];
    assert_eq!(
        main.command.as_deref(),
        Some(&[format!("{GVISOR_SPACED_BIN_MOUNT_PATH}/spaced-svc")][..])
    );
    assert!(
        main.ports.is_none(),
        "must not expose unserved spaced-grpc TCP port before spaced-svc serves TCP"
    );
    let mounts = main.volume_mounts.as_ref().expect("main volume mounts");
    assert_eq!(mounts.len(), 1);
    assert_eq!(mounts[0].mount_path, GVISOR_SPACED_BIN_MOUNT_PATH);
    assert_eq!(mounts[0].read_only, Some(true));
}

#[test]
fn gvisor_bootstrap_renders_only_for_gvisor_runtime_kind() {
    let config = test_pod_config();
    let sandbox_owner = test_sandbox_owner();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let env = BTreeMap::new();
    let gvisor = SandboxGvisorPodConfig::new().with_bootstrap(SandboxGvisorBootstrapConfig::new(
        "registry.example.com/space/spaced-init:v1",
    ));

    let runtime_kinds: Vec<Option<RuntimeKind>> = std::iter::once(None)
        .chain(RuntimeKind::all().into_iter().map(Some))
        .collect();
    for runtime_kind in runtime_kinds {
        let expect_bootstrap = matches!(runtime_kind, Some(RuntimeKind::Gvisor));
        let pod = build_sandbox_pod(
            &config,
            SandboxPodRequest::OnDemand {
                common: test_common("space-sbx-boot-matrix-g1", TEST_SANDBOX_ID, 1, &env),
                runtime: SandboxRuntimePodMetadata {
                    runtime_kind,
                    gvisor: Some(&gvisor),
                    gpu: None,
                    ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
                },
                node_pool: None,
                node_group_placement: None,
            },
        );

        let spec = pod.spec.as_ref().expect("pod spec");
        assert_eq!(
            spec.init_containers.is_some(),
            expect_bootstrap,
            "init_containers mismatch for runtime_kind={runtime_kind:?}"
        );
        assert_eq!(
            spec.volumes.is_some(),
            expect_bootstrap,
            "volumes mismatch for runtime_kind={runtime_kind:?}"
        );
        assert_eq!(
            spec.containers[0].command.is_some(),
            expect_bootstrap,
            "command mismatch for runtime_kind={runtime_kind:?}"
        );
        assert!(spec.containers[0].ports.is_none());
        assert_eq!(
            spec.containers[0].volume_mounts.is_some(),
            expect_bootstrap,
            "volume_mounts mismatch for runtime_kind={runtime_kind:?}"
        );
    }
}

#[test]
fn gvisor_node_selector_does_not_overwrite_base_placement_constraints() {
    let mut extra = BTreeMap::new();
    extra.insert("space.pplx.net/tier".to_string(), "prod-only".to_string());
    let mut config = test_pod_config();
    config.extra_node_selector_labels = &extra;
    let env = BTreeMap::new();
    let sandbox_owner = SandboxOwner::try_from("alice".to_string()).unwrap();
    let auto_lifecycle_json = "{}".to_string();
    let network_policy_json = "{}".to_string();

    // Attempt to overwrite the configured worker discriminator key.
    let gvisor_conflicting_worker = SandboxGvisorPodConfig::new()
        .with_ready_node_selector(config.sandbox_node_selector_key, "rogue-value");
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common(
                "space-sbx-gvisor-conflict-worker-g1",
                TEST_SANDBOX_ID,
                1,
                &env,
            ),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                gvisor: Some(&gvisor_conflicting_worker),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );
    let node_selector = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.node_selector.as_ref())
        .expect("node selector");
    assert_eq!(
        node_selector
            .get(config.sandbox_node_selector_key)
            .map(String::as_str),
        Some(config.sandbox_node_selector_value),
        "gVisor node selector must preserve the deployment's base worker discriminator"
    );

    // Attempt to overwrite an extra base node selector label.
    let gvisor_conflicting_extra =
        SandboxGvisorPodConfig::new().with_ready_node_selector("space.pplx.net/tier", "rogue-tier");
    let pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::OnDemand {
            common: test_common(
                "space-sbx-gvisor-conflict-extra-g1",
                TEST_SANDBOX_ID,
                1,
                &env,
            ),
            runtime: SandboxRuntimePodMetadata {
                runtime_kind: Some(RuntimeKind::Gvisor),
                gvisor: Some(&gvisor_conflicting_extra),
                ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
            },
            node_pool: None,
            node_group_placement: None,
        },
    );
    let node_selector = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.node_selector.as_ref())
        .expect("node selector");
    assert_eq!(
        node_selector.get("space.pplx.net/tier").map(String::as_str),
        Some("prod-only"),
        "gVisor node selector must preserve extra base node selector labels"
    );
}

fn render_suspended_restore(
    cold_boot_target_environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> Pod {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g5",
                TEST_SANDBOX_ID,
                5,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(STOPPED_RE_PLACEMENT_STORAGE_URI),
            suspend_restore_source_node: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: cold_boot_target_environment.map(Box::new),
        },
    )
}

#[test]
fn a_cold_boot_restore_renders_its_own_checkpoint_and_exact_target() {
    let target = bound_environment();
    let pod = render_suspended_restore(Some(target));
    let annotations = pod.metadata.annotations.as_ref().unwrap();
    // A distinct checkpoint value, not "suspend": a sandbox-manager that
    // predates it only resumes memory for "suspend", so it refuses this one
    // instead of resuming the checkpoint's memory under its original
    // environment.
    assert_eq!(
        annotations
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some(SUSPEND_COLD_BOOT_CHECKPOINT)
    );
    assert_eq!(
        annotations
            .get(SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION)
            .map(String::as_str),
        Some(target.to_string().as_str())
    );
    // The checkpoint's storage URI still rides along: cold boot uses the
    // ordinary restore's staged disk.
    assert_eq!(
        annotations
            .get(SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION)
            .map(String::as_str),
        Some(STOPPED_RE_PLACEMENT_STORAGE_URI)
    );
}

#[test]
fn an_ordinary_suspended_restore_renders_no_cold_boot_intent() {
    let pod = render_suspended_restore(None);
    let annotations = pod.metadata.annotations.as_ref().unwrap();
    assert_eq!(
        annotations
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some("suspend")
    );
    assert!(!annotations.contains_key(SANDBOX_RESTORE_TARGET_ENVIRONMENT_ANNOTATION));
}

fn expected_policy_ref_test_value() -> pplx_space_net_common::EffectiveNetworkPolicyRef {
    pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox,
        TEST_SANDBOX_ID.to_string(),
        3,
        "a".repeat(64),
    )
    .unwrap()
}

fn expected_policy_ref_annotation(pod: &Pod) -> Option<&str> {
    pod.metadata
        .annotations
        .as_ref()?
        .get(SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION)
        .map(String::as_str)
}

fn expected_policy_ref_restore_pod(
    runtime: SandboxRuntimePodMetadata<'_>,
    runtime_upgrade: Option<PodRuntimeUpgrade<'_>>,
) -> Pod {
    let env = BTreeMap::new();
    build_sandbox_pod(
        &test_pod_config(),
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Disk,
            common: test_common("space-sbx-expected-ref-g2", TEST_SANDBOX_ID, 2, &env),
            runtime,
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: Some("worker-source"),
            fork_disk_restore: None,
            direct_node_name: Some("worker-source"),
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: runtime_upgrade.map(Box::new),
            cold_boot_target_environment: None,
        },
    )
}

/// A cold-create or restore Pod carries the expected reference in the form
/// the shim parses; a Pod without one renders no annotation.
#[test]
fn an_expected_policy_ref_renders_on_cold_create_and_restore_pods() {
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let expected = expected_policy_ref_test_value();
    let rendered = format!(
        "cluster:sandbox:{TEST_SANDBOX_ID}:generation:3:sha256:{}",
        "a".repeat(64)
    );
    let without = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let with = SandboxRuntimePodMetadata {
        expected_network_policy_ref: Some(&expected),
        ..without
    };
    let env = BTreeMap::new();

    let cold = |runtime| {
        build_sandbox_pod(
            &test_pod_config(),
            on_demand_request(
                test_common("space-sbx-expected-ref-g1", TEST_SANDBOX_ID, 1, &env),
                runtime,
            ),
        )
    };
    assert_eq!(
        expected_policy_ref_annotation(&cold(with)),
        Some(rendered.as_str())
    );
    assert_eq!(expected_policy_ref_annotation(&cold(without)), None);

    assert_eq!(
        expected_policy_ref_annotation(&expected_policy_ref_restore_pod(with, None)),
        Some(rendered.as_str())
    );
    assert_eq!(
        expected_policy_ref_annotation(&expected_policy_ref_restore_pod(without, None)),
        None
    );
}

/// Sandbox Manager refuses a reference on a runtime upgrade's Start, so an
/// upgrade Pod renders none even when its runtime carries one.
#[test]
fn a_runtime_upgrade_pod_renders_no_expected_policy_ref() {
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let expected = expected_policy_ref_test_value();
    let runtime = SandboxRuntimePodMetadata {
        expected_network_policy_ref: Some(&expected),
        ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
    };
    let upgrade = PodRuntimeUpgrade {
        operation_id: Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0011),
        target_environment: pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([7; 32]),
        ),
        authorization_id: "environment-block-e0",
        authorization_reason: "e0 runs a blocked runtime",
        memory_loss: false,
        target_state: PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };

    let pod = expected_policy_ref_restore_pod(runtime, Some(upgrade));

    assert_eq!(
        pod.metadata
            .annotations
            .as_ref()
            .unwrap()
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some(RUNTIME_UPGRADE_CHECKPOINT)
    );
    assert_eq!(expected_policy_ref_annotation(&pod), None);
}

/// The shim reads these annotations under its own constants; both name the
/// same keys. A declaration may stand alone or sit in a `const` block, where
/// gofmt aligns the `=`, so whitespace is collapsed before matching.
#[test]
fn the_shim_reads_the_policy_ref_and_pool_slot_annotations_by_the_same_name() {
    let shim = include_str!("../../../../../shim/guarded_policy.go");
    for (constant, key) in [
        (
            "sandboxExpectedNetworkPolicyRefAnnotation",
            SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
        ),
        ("sandboxPoolSlotIDAnnotation", SANDBOX_POOL_SLOT_ID_KEY),
    ] {
        let declaration = format!("{constant} = \"{key}\"");
        assert!(
            shim.lines().any(|line| {
                let line = line.split_whitespace().collect::<Vec<_>>().join(" ");
                !line.starts_with("//")
                    && (line == declaration || line == format!("const {declaration}"))
            }),
            "shim/guarded_policy.go must declare {declaration}"
        );
    }
}

/// The required node-affinity terms `pod` carries.
fn required_node_terms(pod: &Pod) -> Vec<NodeSelectorTerm> {
    pod.spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .map(|selector| selector.node_selector_terms.clone())
        .unwrap_or_default()
}

/// A Pod whose policy has egress forward rules carries the forward-rules
/// label in every required term, the ORed shortlist terms of a restore
/// included, and differs from the same Pod without forward rules in nothing
/// else.
#[test]
fn a_forward_rules_pod_requires_the_label_in_every_required_term() {
    let env = BTreeMap::new();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let config = SandboxPodConfig {
        restore_source_node_hard_pin: true,
        ..test_pod_config()
    };
    let build = |egress_forward_rules: bool, restore: bool| {
        let runtime = SandboxRuntimePodMetadata {
            egress_forward_rules,
            ..test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json)
        };
        let common = test_common("space-sbx-forward-rules-g2", TEST_SANDBOX_ID, 2, &env);
        let request = if restore {
            SandboxPodRequest::Restore {
                stopped_materialization: None,
                artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
                common,
                runtime,
                node_group_placement: None,
                suspend_restore_storage_uri: Some(
                    "s3://space-test/suspend-snapshots/current?region=us-east-1",
                ),
                suspend_restore_source_node: Some("space-worker-a"),
                fork_disk_restore: None,
                restore_node_shortlist: vec![
                    "space-worker-a".to_string(),
                    "space-worker-b".to_string(),
                    "space-worker-c".to_string(),
                ],
                extra_tolerations: &[],
                extra_required_affinity: None,
                runtime_upgrade: None,
                cold_boot_target_environment: None,
                direct_node_name: None,
                preferred_node_name: Some("space-worker-a"),
            }
        } else {
            SandboxPodRequest::OnDemand {
                common,
                runtime,
                node_pool: None,
                node_group_placement: None,
            }
        };
        build_sandbox_pod(&config, request)
    };
    let requirement = egress_forward_rules_requirement();

    for restore in [false, true] {
        let without = build(false, restore);
        let with = build(true, restore);
        let terms = required_node_terms(&with);
        assert_eq!(
            terms.len(),
            if restore { 3 } else { 1 },
            "restore {restore}: {terms:?}"
        );
        for term in &terms {
            assert!(
                term.match_expressions
                    .as_deref()
                    .unwrap_or_default()
                    .contains(&requirement),
                "restore {restore}: {term:?}"
            );
        }
        assert!(
            required_node_terms(&without).iter().all(|term| {
                term.match_expressions
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .all(|expression| expression.key != EGRESS_FORWARD_RULES_NODE_LABEL)
            }),
            "restore {restore}: a Pod without forward rules carries no requirement"
        );

        let mut stripped = with.clone();
        for term in stripped
            .spec
            .as_mut()
            .and_then(|spec| spec.affinity.as_mut())
            .and_then(|affinity| affinity.node_affinity.as_mut())
            .and_then(|node_affinity| {
                node_affinity
                    .required_during_scheduling_ignored_during_execution
                    .as_mut()
            })
            .map(|selector| selector.node_selector_terms.iter_mut())
            .into_iter()
            .flatten()
        {
            if let Some(expressions) = term.match_expressions.as_mut() {
                expressions.retain(|expression| expression != &requirement);
            }
        }
        assert_eq!(stripped, without, "restore {restore}");
    }
}

#[test]
fn node_publishes_egress_forward_rules_matches_only_the_published_value() {
    let labels = |value: Option<&str>| {
        value
            .map(|value| {
                BTreeMap::from([(
                    EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
                    value.to_string(),
                )])
            })
            .unwrap_or_default()
    };
    assert!(node_publishes_egress_forward_rules(&labels(Some(
        EGRESS_FORWARD_RULES_NODE_LABEL_VALUE
    ))));
    assert!(!node_publishes_egress_forward_rules(&labels(Some("false"))));
    assert!(!node_publishes_egress_forward_rules(&labels(None)));
}
