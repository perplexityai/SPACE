//! The cluster limiter's slot check, built on the adapter's network-slot
//! headroom read: a confident full cluster is a 503, anything less certain
//! admits.

use axum::http::StatusCode;

use super::*;
use crate::cluster_admission::{
    ClusterActivationClass, ClusterSandboxAdmission, ClusterSandboxAdmissionConfig,
};
use crate::controllers::ControllerError;
use crate::controllers::substrate::kubernetes::test_fixtures::slot_headroom::{
    running, substrate_with_caches, worker,
};
use crate::controllers::substrate::{
    ActivationAdmission, ActivationAdmissionClass, ActivationRejectionKind, Substrate,
};

/// Admission over `substrate` with no Redis, so anything the gates admit
/// falls through to the fail-open `misconfigured` path and returns `Ok`.
fn admission(substrate: KubernetesSubstrate, slot_check_enabled: bool) -> ClusterSandboxAdmission {
    ClusterSandboxAdmission::with_config(
        Substrate::from_kubernetes(substrate),
        ClusterSandboxAdmissionConfig {
            slot_check_enabled,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_cluster_refuses_a_new_pod_with_a_retryable_503() {
    let full = [worker("node-a", Some(1))];
    let held = [running("sbx-1", "node-a")];
    let error = admission(substrate_with_caches(&full, &held, true, true), true)
        .admit_cold_create()
        .await
        .expect_err("a full cluster must refuse a new pod");
    assert_eq!(
        error.kind(),
        ActivationRejectionKind::NoFreeSlot,
        "{error:?}"
    );
    let retry_after = error.retry_after();
    assert!(
        (Duration::from_secs(1)..=Duration::from_secs(5)).contains(&retry_after),
        "{retry_after:?}"
    );

    let controller = ControllerError::from(error);
    assert_eq!(controller.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(controller.retry_after_header(), Some(retry_after));
    // Not backpressure: the async dispatcher retries it against its bounded
    // budget, as it does an empty cluster.
    assert_eq!(controller.retry_after_cause(), None);
}

#[tokio::test(flavor = "current_thread")]
async fn slotless_nodes_beside_full_ones_refuse_and_a_free_node_admits() {
    let held = [running("sbx-1", "node-a")];
    let error = admission(
        substrate_with_caches(
            &[worker("node-a", Some(1)), worker("unadvertised", None)],
            &held,
            true,
            true,
        ),
        true,
    )
    .admit_cold_create()
    .await
    .expect_err("full and slotless nodes leave no slot");
    assert_eq!(
        error.kind(),
        ActivationRejectionKind::NoFreeSlot,
        "{error:?}"
    );
    assert_eq!(
        ControllerError::from(error).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    admission(
        substrate_with_caches(
            &[
                worker("node-a", Some(1)),
                worker("unadvertised", None),
                worker("node-b", Some(1)),
            ],
            &held,
            true,
            true,
        ),
        true,
    )
    .admit_cold_create()
    .await
    .expect("a free node admits beside a slotless one");
}

/// Every other charge may reuse an existing pod or be bound to one node, so a
/// full cluster doesn't refuse it.
#[tokio::test(flavor = "current_thread")]
async fn only_a_new_pod_activation_is_slot_checked() {
    let full = [worker("node-a", Some(1))];
    let held = [running("sbx-1", "node-a")];
    for class in [
        ClusterActivationClass::Cold,
        ClusterActivationClass::Restore,
    ] {
        admission(substrate_with_caches(&full, &held, true, true), true)
            .admit_activation(class)
            .await
            .unwrap_or_else(|error| panic!("{class:?}: {error:?}"));
    }
    for class in [
        ActivationAdmissionClass::Cold,
        ActivationAdmissionClass::Restore,
    ] {
        let admission = admission(substrate_with_caches(&full, &held, true, true), true);
        ActivationAdmission::admit(&admission, class)
            .await
            .unwrap_or_else(|error| panic!("{class:?}: a substrate charge: {error}"));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn the_slot_check_admits_when_off_or_when_headroom_is_not_confidently_full() {
    let full = [worker("node-a", Some(1))];
    let held = [running("sbx-1", "node-a")];
    // Off by default, and off it never reads the slots.
    assert!(!ClusterSandboxAdmissionConfig::default().slot_check_enabled);
    admission(substrate_with_caches(&full, &held, true, true), false)
        .admit_cold_create()
        .await
        .expect("the slot check is off");

    for (substrate, case) in [
        (substrate_with_caches(&full, &[], true, true), "free slot"),
        (
            substrate_with_caches(&full, &held, true, false),
            "pod cache cold",
        ),
        (
            substrate_with_caches(&full, &held, false, true),
            "node cache cold",
        ),
    ] {
        admission(substrate, true)
            .admit_cold_create()
            .await
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_empty_cluster_still_answers_429_with_the_slot_check_on() {
    let error = admission(substrate_with_caches(&[], &[], true, true), true)
        .admit_cold_create()
        .await
        .expect_err("no eligible node must refuse the activation");
    assert_eq!(
        error.kind(),
        ActivationRejectionKind::EmptyCluster,
        "{error:?}"
    );
    assert_eq!(
        ControllerError::from(error).status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

/// The slot check runs on its own switch: with the cluster activation limiter
/// off, a full cluster still refuses a cold create, and a free slot admits.
/// The refusal is metered once, as `no_free_slot`, not also as a `disabled`
/// admission.
#[tokio::test(flavor = "current_thread")]
async fn the_slot_check_runs_with_the_cluster_limiter_off() {
    let limiter_off = |substrate| {
        ClusterSandboxAdmission::with_config(
            Substrate::from_kubernetes(substrate),
            ClusterSandboxAdmissionConfig {
                enabled: false,
                slot_check_enabled: true,
                ..crate::test_support::enabled_config()
            },
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        )
    };
    let full = [worker("node-a", Some(1))];
    let held = [running("sbx-1", "node-a")];

    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let error = limiter_off(substrate_with_caches(&full, &held, true, true))
        .admit_cold_create()
        .await
        .expect_err("the slot check refuses with the limiter off");
    let decisions: Vec<Vec<String>> = capture
        .finish()
        .into_iter()
        .filter(|counter| counter.name == "cluster.sandbox_admission.rate.decision")
        .map(|counter| counter.tags)
        .collect();
    assert_eq!(
        error.kind(),
        ActivationRejectionKind::NoFreeSlot,
        "{error:?}"
    );
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert!(
        decisions[0].iter().any(|tag| tag == "reason:no_free_slot"),
        "{decisions:?}"
    );

    limiter_off(substrate_with_caches(&full, &[], true, true))
        .admit_cold_create()
        .await
        .expect("a free slot admits with the limiter off");
}

/// With the limiter off, its empty-cluster guard doesn't run, so a cluster
/// with no eligible node is refused by the slot check instead: a `503`, not
/// the limiter's `429`.
#[tokio::test(flavor = "current_thread")]
async fn an_empty_cluster_answers_503_with_only_the_slot_check_on() {
    let error = ClusterSandboxAdmission::with_config(
        Substrate::from_kubernetes(substrate_with_caches(&[], &[], true, true)),
        ClusterSandboxAdmissionConfig {
            enabled: false,
            slot_check_enabled: true,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
    .admit_cold_create()
    .await
    .expect_err("no eligible node has a free slot");
    assert_eq!(
        error.kind(),
        ActivationRejectionKind::NoFreeSlot,
        "{error:?}"
    );
    assert_eq!(
        ControllerError::from(error).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}
