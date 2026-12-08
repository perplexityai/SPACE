//! Cold-create admission against the unscheduled-pod reflector index: trips at
//! `max_unscheduled_pods`, excludes pods `kube-scheduler` already evaluated as
//! `Unschedulable`, holds across bounded apiserver brownouts when the last
//! snapshot was tripped, and fails open on healthy watch reconnects, expired
//! stale windows, cold caches, or unsupported substrates.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::{Node, Pod};
use pplx_space_sandbox_pod::{DEFAULT_SANDBOX_PROXY_PORT, SandboxPodConfigValues};
use tokio::time::Instant;

use super::*;
use crate::cluster_admission::{
    ClusterActivationClass, ClusterSandboxAdmission, ClusterSandboxAdmissionConfig,
};
use crate::controllers::ControllerError;
use crate::controllers::substrate::kubernetes::test_fixtures::seeded_substrate;
use crate::controllers::substrate::kubernetes::test_fixtures::unscheduled_backlog::substrate_with_caches;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    KubeReply, query_field_selectors, scripted_kube_client,
};
use crate::controllers::substrate::{
    ActivationAdmission, ActivationAdmissionClass, ActivationRejectionKind, Substrate,
    UnscheduledPodBacklog, UnscheduledPodBacklogUnknown,
};

fn worker(name: &str, slots: Option<u64>) -> Arc<Node> {
    let labels = SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    node_with_network_slots(name, labels, slots, None, true, false)
}

fn unscheduled_pod(name: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "metadata": { "name": name, "namespace": "space" },
        "spec": { "containers": [] },
        "status": { "phase": "Pending" },
    }))
    .expect("valid pod")
}

fn admission(
    substrate: KubernetesSubstrate,
    max_unscheduled_pods: Option<u64>,
    max_stale: Option<Duration>,
) -> ClusterSandboxAdmission {
    ClusterSandboxAdmission::with_config(
        Substrate::from_kubernetes(substrate),
        ClusterSandboxAdmissionConfig {
            max_unscheduled_pods: max_unscheduled_pods.and_then(NonZeroU64::new),
            unscheduled_pod_max_stale: max_stale,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn backlog_admits_below_ceiling_and_refuses_with_503_at_ceiling() {
    let nodes = [worker("node-a", Some(8))];

    admission(
        substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, true),
        Some(2),
        Some(Duration::from_secs(30)),
    )
    .admit_cold_create()
    .await
    .expect("count 1 below ceiling 2 admits");

    // At the ceiling, cold creates shed with 503 + jittered 1..=5s Retry-After.
    let tripped = admission(
        substrate_with_caches(
            &nodes,
            &[unscheduled_pod("pending-1"), unscheduled_pod("pending-2")],
            true,
            true,
        ),
        Some(2),
        Some(Duration::from_secs(30)),
    );
    let mut hints = BTreeSet::new();
    for _ in 0..80 {
        let error = tripped
            .admit_cold_create()
            .await
            .expect_err("count 2 at ceiling 2 must refuse");
        assert_eq!(error.kind(), ActivationRejectionKind::UnscheduledPodBacklog);
        let controller_error = ControllerError::from(error);
        assert_eq!(controller_error.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(controller_error.retry_after_cause(), None);
        assert_eq!(controller_error.retry_after(), None);
        hints.insert(controller_error.retry_after_header().expect("Retry-After"));
    }
    let window: BTreeSet<Duration> = (1..=5).map(Duration::from_secs).collect();
    assert!(hints.is_subset(&window), "{hints:?}");
    assert!(hints.len() > 1, "expected jittered hints, got {hints:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn substrate_with_seeded_caches_forwards_unscheduled_pod_count_to_admission() {
    let nodes = [worker("node-a", Some(8))];
    // Non-qualifying pod exclusions (bound, deleting, Unschedulable, gated,
    // terminal) are covered exhaustively in `unscheduled_pods/tests.rs`.
    let seeded = [
        (*sandbox_pod_on_node("bound-running", "node-a", 1, "Running")).clone(),
        unscheduled_pod("qualifying-pending"),
    ];
    let substrate = substrate_with_caches(&nodes, &seeded, true, true);
    assert_eq!(
        substrate.unscheduled_pod_backlog(),
        UnscheduledPodBacklog::Fresh(1)
    );
    let err = admission(substrate, Some(1), Some(Duration::from_secs(30)))
        .admit_cold_create()
        .await
        .expect_err("seeded qualifying pod trips admission ceiling");
    assert_eq!(err.kind(), ActivationRejectionKind::UnscheduledPodBacklog);
}

#[tokio::test(flavor = "current_thread")]
async fn stale_reflector_holds_active_trip_within_window_and_fails_open_past_it_or_when_healthy() {
    let nodes = [worker("node-a", Some(8))];
    let now = Instant::now();

    // 1. Active backlog + brief watch failure (10s <= 30s): stays closed across
    //    the bounded stale-hold window.
    let tripped = substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, true);
    tripped.mark_pod_watch_error_at_for_test(now - Duration::from_secs(10));
    let error = admission(tripped, Some(1), Some(Duration::from_secs(30)))
        .admit_cold_create()
        .await
        .expect_err("stale watch within max_stale must hold active trip");
    assert_eq!(error.kind(), ActivationRejectionKind::UnscheduledPodBacklog);

    // 2. Active backlog + expired stale window (35s > 30s): fails open so a
    //    permanently broken watch after recovery can't wedge cold creates.
    let expired = substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, true);
    expired.mark_pod_watch_error_at_for_test(now - Duration::from_secs(35));
    admission(expired, Some(1), Some(Duration::from_secs(30)))
        .admit_cold_create()
        .await
        .expect("stale watch past max_stale must fail open");

    // 3. `unscheduled_pod_max_stale = None` (`0` in env): fails open immediately on stale watch.
    let zero_hold = substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, true);
    zero_hold.mark_pod_watch_error_for_test();
    admission(zero_hold, Some(1), None)
        .admit_cold_create()
        .await
        .expect("max_stale None disables stale-trip hold");

    // 4. Healthy snapshot (`0 < 1`) + routine watch reconnect: fails open.
    let healthy_reconnect = substrate_with_caches(&nodes, &[], true, true);
    healthy_reconnect.mark_pod_watch_error_at_for_test(now - Duration::from_secs(2));
    admission(healthy_reconnect, Some(1), Some(Duration::from_secs(30)))
        .admit_cold_create()
        .await
        .expect("healthy cluster watch reconnect must not reject cold creates");
}

#[tokio::test(flavor = "current_thread")]
async fn cold_cache_direct_substrate_and_non_cold_activations_admit() {
    let nodes = [worker("node-a", Some(8))];

    // Cold pod reflector -> `PodCacheCold` -> fail open.
    let cold = substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, false);
    assert_eq!(
        cold.unscheduled_pod_backlog(),
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::PodCacheCold),
    );
    admission(cold, Some(1), Some(Duration::from_secs(30)))
        .admit_cold_create()
        .await
        .expect("cold pod cache fails open");

    // Direct substrate -> `Unsupported` -> fail open.
    let direct =
        Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
            pplx_space_postgres_pool::Db::unreachable_for_tests(),
        ));
    assert_eq!(
        direct.unscheduled_pod_backlog(),
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::Unsupported),
    );
    ClusterSandboxAdmission::with_config(
        direct,
        ClusterSandboxAdmissionConfig {
            enabled: false,
            max_unscheduled_pods: NonZeroU64::new(1),
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
    .admit_cold_create()
    .await
    .expect("Direct substrate fails open");

    // Non-cold-create activations (restores, warm-pool claims, substrate charges) bypass the gate.
    for (cluster_class, charge_class) in [
        (ClusterActivationClass::Cold, ActivationAdmissionClass::Cold),
        (
            ClusterActivationClass::Restore,
            ActivationAdmissionClass::Restore,
        ),
    ] {
        let adm = admission(
            substrate_with_caches(&nodes, &[unscheduled_pod("pending-1")], true, true),
            Some(1),
            Some(Duration::from_secs(30)),
        );
        adm.admit_activation(cluster_class)
            .await
            .expect("admit_activation");
        ActivationAdmission::admit(&adm, charge_class)
            .await
            .expect("ActivationAdmission::admit");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn gate_runs_with_limiter_off_and_orders_after_empty_cluster_and_no_free_slot() {
    // 1. Runs independently when the cluster token-bucket limiter is disabled.
    let error = ClusterSandboxAdmission::with_config(
        Substrate::from_kubernetes(substrate_with_caches(
            &[worker("node-a", Some(8))],
            &[unscheduled_pod("pending-1")],
            true,
            true,
        )),
        ClusterSandboxAdmissionConfig {
            enabled: false,
            max_unscheduled_pods: NonZeroU64::new(1),
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
    .admit_cold_create()
    .await
    .expect_err("backlog gate runs with cluster limiter disabled");
    assert_eq!(error.kind(), ActivationRejectionKind::UnscheduledPodBacklog);

    // 2. Empty cluster (`429 EmptyCluster`) wins when limiter is enabled.
    let empty_err = admission(
        substrate_with_caches(&[], &[unscheduled_pod("pending-1")], true, true),
        Some(1),
        Some(Duration::from_secs(30)),
    )
    .admit_cold_create()
    .await
    .expect_err("empty cluster refuses before backlog");
    assert_eq!(empty_err.kind(), ActivationRejectionKind::EmptyCluster);

    // 3. Full network slots (`503 NoFreeSlot`) wins when `slot_check_enabled` is also on.
    let full_err = ClusterSandboxAdmission::with_config(
        Substrate::from_kubernetes(substrate_with_caches(
            &[worker("node-a", Some(1))],
            &[
                (*sandbox_pod_on_node("bound-1", "node-a", 1, "Running")).clone(),
                unscheduled_pod("pending-1"),
            ],
            true,
            true,
        )),
        ClusterSandboxAdmissionConfig {
            slot_check_enabled: true,
            max_unscheduled_pods: NonZeroU64::new(1),
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
    .admit_cold_create()
    .await
    .expect_err("full slots refuses before unscheduled backlog");
    assert_eq!(full_err.kind(), ActivationRejectionKind::NoFreeSlot);
}

fn pod_list_reply(rv: &str, items: serde_json::Value) -> KubeReply {
    KubeReply::Json(
        StatusCode::OK,
        serde_json::json!({
            "apiVersion": "v1",
            "kind": "PodList",
            "metadata": { "resourceVersion": rv },
            "items": items,
        }),
    )
}

async fn advance_and_settle(secs: u64) {
    tokio::time::advance(Duration::from_secs(secs)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn silent_watch_reconfirms_drained_scheduler_queue_and_fails_open_if_reconfirm_stalls() {
    const MODE_PENDING: u8 = 0;
    const MODE_DRAINED: u8 = 1;
    const MODE_APISERVER_HUNG: u8 = 2;

    let nodes = [worker("node-a", Some(8))];
    let mode = Arc::new(AtomicU8::new(MODE_PENDING));
    let (_watch_tx, watch_rx) = tokio::sync::mpsc::unbounded_channel();
    let watch_rx = Arc::new(Mutex::new(Some(watch_rx)));

    let (client, kube_log) = {
        let mode = Arc::clone(&mode);
        let watch_rx = Arc::clone(&watch_rx);
        scripted_kube_client(move |request| {
            let query = request.query.as_deref().unwrap_or_default();
            if request.method == Method::GET && query.contains("watch=true") {
                return watch_rx
                    .lock()
                    .unwrap()
                    .take()
                    .map_or(KubeReply::Hang, KubeReply::WatchStream);
            }
            match mode.load(Ordering::SeqCst) {
                MODE_APISERVER_HUNG => KubeReply::Hang,
                MODE_DRAINED => {
                    let unbound_only = query_field_selectors(request.query.as_deref())
                        .iter()
                        .any(|selector| selector == "spec.nodeName=");
                    let items = if unbound_only {
                        serde_json::json!([])
                    } else {
                        serde_json::json!([{
                            "metadata": { "name": "pending-1", "namespace": "space", "resourceVersion": "2" },
                            "spec": { "nodeName": "node-a", "containers": [] },
                            "status": { "phase": "Running" },
                        }])
                    };
                    pod_list_reply("2", items)
                }
                _ => pod_list_reply(
                    "1",
                    serde_json::json!([{
                        "metadata": { "name": "pending-1", "namespace": "space", "resourceVersion": "1" },
                        "spec": { "containers": [] },
                        "status": { "phase": "Pending" },
                    }]),
                ),
            }
        })
    };

    let substrate = seeded_substrate(
        pplx_space_postgres_pool::Db::unreachable_for_tests(),
        client,
        DEFAULT_SANDBOX_PROXY_PORT,
        Vec::new(),
        nodes.iter().map(|node| (**node).clone()).collect(),
    )
    .with_pod_reflector();
    substrate
        .readiness()
        .wait_until_ready()
        .await
        .expect("initial reflector sync completes");
    let adm = admission(substrate, Some(1), Some(Duration::from_secs(30)));

    let initial_err = adm
        .admit_cold_create()
        .await
        .expect_err("initial unscheduled pod trips ceiling");
    assert_eq!(
        initial_err.kind(),
        ActivationRejectionKind::UnscheduledPodBacklog
    );

    // 1. `kube-scheduler` binds `pending-1`, while this replica's watch stream
    //    stays silent. Before the 5s reconfirmation cadence elapses, the breaker
    //    stays closed; once the bounded `spec.nodeName=` `LIST` runs, admission reopens.
    mode.store(MODE_DRAINED, Ordering::SeqCst);
    advance_and_settle(2).await;
    assert!(adm.admit_cold_create().await.is_err());

    advance_and_settle(4).await;
    adm.admit_cold_create()
        .await
        .expect("bounded background reconfirmation reopens cold creates despite watch silence");
    let unbound_list_count = || {
        kube_log
            .lock()
            .unwrap()
            .iter()
            .filter(|req| {
                req.method == Method::GET
                    && req.path == "/api/v1/namespaces/space/pods"
                    && query_field_selectors(req.query.as_deref())
                        .iter()
                        .any(|selector| selector == "spec.nodeName=")
            })
            .count()
    };
    let lists_after_drain = unbound_list_count();
    assert!(lists_after_drain >= 1);

    // 2. If another burst trips the replica (`_watch_tx` delivers `pending-2`)
    //    and BOTH the watch stream AND apiserver reconfirmation then stall,
    //    the replica holds within `max_stale` (30s) and fails open past it.
    _watch_tx
        .send(serde_json::json!({
            "type": "ADDED",
            "object": {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": { "name": "pending-2", "namespace": "space", "resourceVersion": "3" },
                "spec": { "containers": [] },
                "status": { "phase": "Pending" },
            },
        }))
        .expect("watch receiver open");
    advance_and_settle(0).await;
    mode.store(MODE_APISERVER_HUNG, Ordering::SeqCst);
    assert!(adm.admit_cold_create().await.is_err());

    advance_and_settle(20).await;
    assert!(
        unbound_list_count() > lists_after_drain,
        "hung phase must issue a new bounded spec.nodeName= LIST"
    );
    assert!(adm.admit_cold_create().await.is_err());

    advance_and_settle(15).await;
    adm.admit_cold_create()
        .await
        .expect("stalled watch + hung reconfirmation fails open once max_stale (30s) expires");
}

#[tokio::test]
async fn unscheduled_pod_backlog_refuses_before_spending_redis_bucket_token()
-> pplx_space_test_env::TestResult {
    let Some((_node, url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    // Isolate from the other tests that exercise the fixed activation bucket
    // key on logical DBs 0 and 1 of the shared test Redis server.
    let url = format!("{}/2", url.trim_end_matches('/'));
    let bucket = pplx_space_sandbox_admission_store::ActivationBucket::from_url(&url)?;
    bucket.clear().await?;
    let pool = sqlx::PgPool::connect_lazy("postgres://unused").expect("lazy pool");
    let labels = pplx_space_sandbox_pod::SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    let ready_node =
        crate::controllers::substrate::kubernetes::test_fixtures::node_with_network_slots(
            "ready-node",
            labels,
            Some(8),
            None,
            true,
            false,
        );
    let pending: k8s_openapi::api::core::v1::Pod = serde_json::from_value(serde_json::json!({
        "metadata": { "name": "pending-sbx", "namespace": "space" },
        "spec": { "containers": [] },
        "status": { "phase": "Pending" },
    }))
    .expect("valid pod");
    let substrate = crate::test_support::kubernetes::kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_inventory_caches_and_pool(
            vec![pending],
            vec![(*ready_node).clone()],
            pool,
        ),
    );
    let config = ClusterSandboxAdmissionConfig {
        refill_rps: 0.001,
        burst: 1.0,
        max_unscheduled_pods: std::num::NonZeroU64::new(1),
        ..crate::test_support::enabled_config()
    };
    let adm = pplx_space_sandbox_admission::cluster_admission::test_support::admission(
        substrate,
        config,
        Some(bucket.clone()),
    );

    let error = adm
        .admit_cold_create()
        .await
        .expect_err("backlog at ceiling must refuse before touching Redis");
    assert_eq!(error.kind(), ActivationRejectionKind::UnscheduledPodBacklog);

    // The single token in the bucket must still be available for a non-cold activation.
    adm.admit_activation(ClusterActivationClass::Cold).await?;
    // That activation spent it: with a working one-token bucket the next one is
    // refused, so the bucket really reached the limiter.
    let error = adm
        .admit_activation(ClusterActivationClass::Cold)
        .await
        .expect_err("the follow-up activation spent the bucket's only token");
    assert_eq!(error.kind(), ActivationRejectionKind::RateLimited);
    Ok(())
}
