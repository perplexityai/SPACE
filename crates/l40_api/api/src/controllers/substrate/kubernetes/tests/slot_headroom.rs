//! The network-slot headroom read and the cluster limiter's slot check built
//! on it: a confident full cluster is a 503, anything less certain admits.

use axum::http::StatusCode;

use super::*;
use crate::controllers::ControllerError;
use crate::controllers::substrate::kubernetes::test_fixtures::slot_headroom::*;
use crate::controllers::substrate::{NetworkSlotHeadroom, NetworkSlotHeadroomUnknown};

#[tokio::test(flavor = "current_thread")]
async fn headroom_is_full_only_when_every_eligible_node_is_full() {
    let full = [worker("node-a", Some(1)), worker("node-b", Some(2))];
    let held = [
        running("sbx-1", "node-a"),
        running("sbx-2", "node-b"),
        running("sbx-3", "node-b"),
    ];
    assert_eq!(
        substrate_with_caches(&full, &held, true, true).network_slot_headroom(),
        NetworkSlotHeadroom::Full {
            slotless_nodes: false
        },
    );

    // One free slot anywhere in the eligible set is headroom.
    assert_eq!(
        substrate_with_caches(&full, &held[..2], true, true).network_slot_headroom(),
        NetworkSlotHeadroom::Available {
            slotless_nodes: false
        },
    );

    // A terminal pod holds no slot.
    let finished = [sandbox_pod_on_node("sbx-1", "node-a", 1, "Succeeded")];
    assert_eq!(
        substrate_with_caches(&full[..1], &finished, true, true).network_slot_headroom(),
        NetworkSlotHeadroom::Available {
            slotless_nodes: false
        },
    );
}

#[tokio::test(flavor = "current_thread")]
async fn headroom_ignores_nodes_outside_the_eligible_set() {
    // A cordoned node with free slots isn't where a new pod can go.
    let config = SandboxPodConfigValues::default();
    let cordoned = node_with_network_slots(
        "cordoned",
        config.base_node_selector().into_labels(),
        Some(8),
        None,
        true,
        true,
    );
    let nodes = [worker("node-a", Some(1)), cordoned];
    assert_eq!(
        substrate_with_caches(&nodes, &[running("sbx-1", "node-a")], true, true)
            .network_slot_headroom(),
        NetworkSlotHeadroom::Full {
            slotless_nodes: false
        },
    );
}

#[tokio::test(flavor = "current_thread")]
async fn headroom_is_unknown_whenever_it_cannot_be_read() {
    let full = [worker("node-a", Some(1))];
    let held = [running("sbx-1", "node-a")];
    assert_eq!(
        substrate_with_caches(&full, &held, false, true).network_slot_headroom(),
        NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::NodeCacheCold),
    );
    assert_eq!(
        substrate_with_caches(&full, &held, true, false).network_slot_headroom(),
        NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::PodCacheCold),
    );
}

/// Every sandbox pod requests a slot, so a node that advertises none, or
/// zero, can't take one: it counts as full, and is reported so a slot device
/// plugin outage stays visible.
#[tokio::test(flavor = "current_thread")]
async fn a_slotless_node_adds_no_headroom_but_is_reported() {
    let held = [running("sbx-1", "node-a"), running("sbx-2", "node-b")];
    let full_and_slotless = [
        worker("node-a", Some(1)),
        worker("node-b", Some(1)),
        worker("unadvertised", None),
        worker("zero", Some(0)),
    ];
    assert_eq!(
        substrate_with_caches(&full_and_slotless, &held, true, true).network_slot_headroom(),
        NetworkSlotHeadroom::Full {
            slotless_nodes: true
        },
    );
    assert_eq!(
        substrate_with_caches(&[worker("unadvertised", None)], &[], true, true)
            .network_slot_headroom(),
        NetworkSlotHeadroom::Full {
            slotless_nodes: true
        },
    );

    // A free node anywhere is still headroom, even listed after the slotless
    // ones; the slotless node is still reported.
    let with_a_free_node = [
        worker("unadvertised", None),
        worker("node-a", Some(1)),
        worker("node-c", Some(2)),
    ];
    assert_eq!(
        substrate_with_caches(&with_a_free_node, &held[..1], true, true).network_slot_headroom(),
        NetworkSlotHeadroom::Available {
            slotless_nodes: true
        },
    );
}

/// A pod the scheduler found no node for answers like a capacity refusal: a
/// retryable 503 whose header-only hint spreads retries over 1 to 5 seconds.
#[test]
fn an_unschedulable_pod_answers_503_with_a_jittered_hint() {
    let hints: std::collections::BTreeSet<Duration> = (0..200)
        .map(|_| {
            let error = ControllerError::from(SubstrateError::Unschedulable {
                message: "sandbox pod is unschedulable: 0/3 nodes are available".to_string(),
            });
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(error.retry_after_cause(), None);
            assert_eq!(error.retry_after(), None, "not an ECW convergence wait");
            error.retry_after_header().expect("a capacity hint")
        })
        .collect();
    let window: std::collections::BTreeSet<Duration> = (1..=5).map(Duration::from_secs).collect();
    assert!(hints.is_subset(&window), "{hints:?}");
    assert!(hints.len() > 1, "the hint is jittered: {hints:?}");
}

/// Each reading is its own metric value, so slotless nodes stay visible
/// whether or not they tip the cluster into full.
#[test]
fn every_headroom_reading_has_its_own_metric_value() {
    use pplx_space_sandbox_metrics::admission::ClusterSlotHeadroom;
    let cases = [
        (
            NetworkSlotHeadroom::Available {
                slotless_nodes: false,
            },
            ClusterSlotHeadroom::Available,
        ),
        (
            NetworkSlotHeadroom::Available {
                slotless_nodes: true,
            },
            ClusterSlotHeadroom::AvailableWithSlotlessNodes,
        ),
        (
            NetworkSlotHeadroom::Full {
                slotless_nodes: false,
            },
            ClusterSlotHeadroom::Full,
        ),
        (
            NetworkSlotHeadroom::Full {
                slotless_nodes: true,
            },
            ClusterSlotHeadroom::FullWithSlotlessNodes,
        ),
        (
            NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::Unsupported),
            ClusterSlotHeadroom::Unsupported,
        ),
        (
            NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::NodeCacheCold),
            ClusterSlotHeadroom::NodeCacheCold,
        ),
        (
            NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::PodCacheCold),
            ClusterSlotHeadroom::PodCacheCold,
        ),
    ];
    for (headroom, metric) in cases {
        assert_eq!(headroom.metric(), metric, "{headroom:?}");
    }
    let values: std::collections::BTreeSet<&str> =
        cases.iter().map(|(_, metric)| metric.as_str()).collect();
    assert_eq!(values.len(), cases.len(), "{values:?}");
}
