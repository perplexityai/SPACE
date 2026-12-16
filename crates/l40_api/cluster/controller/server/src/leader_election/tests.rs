//! Tests for the cluster controller's leader-election settings: what it reads
//! from the environment, and what `election_for`, which `run` calls, passes for
//! each substrate. The election itself is tested in
//! `pplx_space_kube_leader_election`.

use std::time::Duration;

use pplx_space_durations::PositiveDuration;

/// `run` decides through `election_for`, which passes the substrate's
/// `uses_kubernetes_api` as `election`'s `drives_kubernetes_api`. A
/// Kubernetes-substrate controller therefore contends outside a pod, and a
/// Direct one there runs without election. The config it decides on carries
/// the controller's lease name and the pod's `HOSTNAME` as its identity.
#[test]
fn each_substrate_passes_whether_it_drives_the_kubernetes_api() {
    use pplx_space_control_plane::controllers::substrate::SubstrateCapabilities;

    use super::{Election, ElectionSkip, ProcessHost};

    let mut env = pplx_space_test_env::TestEnv::default();
    env.set("HOSTNAME", "space-cluster-controller-abc123");
    let config = super::config_from_environment(&env);
    assert_eq!(config.lease_name, super::LEASE_NAME);
    assert_eq!(config.identity, "space-cluster-controller-abc123");
    for (substrate, capabilities, expected) in [
        (
            "direct",
            SubstrateCapabilities::DIRECT,
            Election::Skip(ElectionSkip::OutsideKubernetes),
        ),
        (
            "kubernetes",
            SubstrateCapabilities::KUBERNETES,
            Election::Contend,
        ),
    ] {
        assert_eq!(
            super::election_for(&config, ProcessHost::OutsideKubernetes, capabilities),
            expected,
            "{substrate} substrate outside a pod"
        );
    }
}

/// The test-hook budget is a request to `Timings::derive` like the default:
/// honoured between the floor and the ceiling, clamped outside them, and an
/// absent or unusable value leaves the default.
#[test]
fn the_liveness_budget_override_is_bounded_like_the_default() {
    use super::{
        DEFAULT_LEASE_FAILURE_GRACE, DEFAULT_LEASE_TTL, LEASE_FAILURE_GRACE_TEST_ENV,
        MAX_LEASE_FAILURE_GRACE, MIN_GRACE_LEASE_TTL_MULTIPLE,
    };

    let budget = |value: Option<&str>| {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("HOSTNAME", "space-cluster-controller-abc123");
        if let Some(value) = value {
            env.set(LEASE_FAILURE_GRACE_TEST_ENV, value);
        }
        super::config_from_environment(&env).lease_failure_grace
    };
    let floor = DEFAULT_LEASE_TTL * MIN_GRACE_LEASE_TTL_MULTIPLE;

    assert_budget_near(
        budget(Some("300")),
        Duration::from_secs(300),
        "a budget between the bounds is honoured",
    );
    assert_budget_near(
        budget(Some("10")),
        floor,
        "a budget below the floor is raised to it",
    );
    assert_budget_near(
        budget(Some("999999")),
        MAX_LEASE_FAILURE_GRACE,
        "a budget above the ceiling is lowered to it",
    );
    for unusable in [None, Some(""), Some("0"), Some("ten"), Some("-5")] {
        assert_budget_near(
            budget(unusable),
            DEFAULT_LEASE_FAILURE_GRACE,
            &format!("{unusable:?} leaves the default"),
        );
    }
}

/// The test-hook TTL is a request to `Timings::derive` like the default:
/// clamped into the TTL's range, and the retry interval and the budget's floor
/// follow the resolved TTL. At the TTL floor the brownout scenario's budget
/// floor is 72 s; an absent or unusable value leaves the default TTL.
#[test]
fn the_lease_ttl_override_is_bounded_like_the_default() {
    use super::{
        DEFAULT_LEASE_TTL, LEASE_FAILURE_GRACE_TEST_ENV, LEASE_TTL_TEST_ENV, MAX_LEASE_TTL,
        MIN_LEASE_TTL,
    };

    let config = |ttl: Option<&str>, budget: Option<&str>| {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("HOSTNAME", "space-cluster-controller-abc123");
        if let Some(ttl) = ttl {
            env.set(LEASE_TTL_TEST_ENV, ttl);
        }
        if let Some(budget) = budget {
            env.set(LEASE_FAILURE_GRACE_TEST_ENV, budget);
        }
        super::config_from_environment(&env)
    };

    let floor = config(Some("18"), Some("1"));
    assert_eq!(floor.lease_ttl, MIN_LEASE_TTL);
    assert_eq!(floor.renew_deadline, Duration::from_secs(6));
    assert_eq!(floor.retry_interval, Duration::from_secs(2));
    assert_budget_near(
        floor.lease_failure_grace,
        Duration::from_secs(72),
        "the budget's floor follows the TTL floor",
    );

    assert_eq!(config(Some("30"), None).lease_ttl, Duration::from_secs(30));
    assert_eq!(config(Some("5"), None).lease_ttl, MIN_LEASE_TTL);
    assert_eq!(config(Some("999999"), None).lease_ttl, MAX_LEASE_TTL);
    for unusable in [None, Some(""), Some("0"), Some("ten"), Some("-5")] {
        assert_eq!(
            config(unusable, None).lease_ttl,
            DEFAULT_LEASE_TTL,
            "{unusable:?} leaves the default"
        );
    }
}

/// The resolved budget must sit in `[base, base + spread]` — flooring picks the
/// base, then the election's per-identity spread adds up to a quarter on top, so
/// nothing downstream can assert equality.
fn assert_budget_near(actual: Option<PositiveDuration>, base: Duration, what: &str) {
    let actual = actual.expect("budget must be set").get();
    // A literal quarter, not `base / GRACE_SPREAD_DIVISOR`: deriving the
    // tolerance from the constant under test would let any spread size through.
    let ceiling = base + base / 4;
    assert!(
        actual >= base && actual <= ceiling,
        "{what}: {actual:?} must be within [{base:?}, {ceiling:?}]"
    );
}
