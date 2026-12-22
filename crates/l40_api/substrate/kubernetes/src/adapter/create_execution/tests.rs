use std::sync::atomic::{AtomicBool, Ordering};

use k8s_openapi::api::core::v1::{Pod, PodSpec, PodStatus};
use kube::api::ObjectMeta;

use super::*;

fn pod_view_with_ip(pod_ip: Option<&str>) -> SandboxPodView {
    let pod = Pod {
        metadata: ObjectMeta {
            name: Some("sbx-pod".to_string()),
            uid: Some("uid-1".to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some("worker-node-1".to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            pod_ip: pod_ip.map(str::to_string),
            ..Default::default()
        }),
    };
    SandboxPodView::from(pod)
}

#[tokio::test]
async fn kueue_recovery_pod_ip_uses_published_ip_without_probing_worker() {
    let pod = pod_view_with_ip(Some("10.0.0.12"));
    let probed_worker = AtomicBool::new(false);
    let probed_proxy = AtomicBool::new(false);
    let ip = resolve_kueue_recovery_pod_ip(
        &pod,
        || {
            probed_worker.store(true, Ordering::SeqCst);
            async { Some(PodIp::parse("10.0.0.99").expect("valid fallback ip")) }
        },
        |_| {
            probed_proxy.store(true, Ordering::SeqCst);
            async { true }
        },
    )
    .await;
    assert_eq!(ip.map(|ip| ip.to_string()).as_deref(), Some("10.0.0.12"));
    assert!(!probed_worker.load(Ordering::SeqCst));
    assert!(!probed_proxy.load(Ordering::SeqCst));
}

#[tokio::test]
async fn kueue_recovery_pod_ip_falls_back_to_worker_when_proxy_confirms() {
    let pod = pod_view_with_ip(None);
    let ip = resolve_kueue_recovery_pod_ip(
        &pod,
        || async { Some(PodIp::parse("10.0.0.42").expect("valid worker ip")) },
        |candidate| async move { candidate.to_string() == "10.0.0.42" },
    )
    .await;
    assert_eq!(ip.map(|ip| ip.to_string()).as_deref(), Some("10.0.0.42"));
}

#[tokio::test]
async fn kueue_recovery_pod_ip_rejects_unconfirmed_worker_ip_before_persist() {
    let pod = pod_view_with_ip(None);
    let probed_proxy = AtomicBool::new(false);
    let ip = resolve_kueue_recovery_pod_ip(
        &pod,
        || async { Some(PodIp::parse("10.0.0.42").expect("valid worker ip")) },
        |_| {
            probed_proxy.store(true, Ordering::SeqCst);
            async { false }
        },
    )
    .await;
    assert!(ip.is_none());
    assert!(probed_proxy.load(Ordering::SeqCst));
}

#[tokio::test]
async fn kueue_recovery_pod_ip_returns_none_when_both_sources_missing() {
    let pod = pod_view_with_ip(None);
    let ip = resolve_kueue_recovery_pod_ip(&pod, || async { None }, |_| async { true }).await;
    assert!(ip.is_none());
}

#[tokio::test]
async fn kueue_recovery_pod_ip_rejects_invalid_published_ip() {
    let pod = pod_view_with_ip(Some("not-an-ip"));
    let probed = AtomicBool::new(false);
    let ip = resolve_kueue_recovery_pod_ip(
        &pod,
        || {
            probed.store(true, Ordering::SeqCst);
            async { Some(PodIp::parse("10.0.0.42").expect("valid worker ip")) }
        },
        |_| async { true },
    )
    .await;
    assert!(ip.is_none());
    assert!(!probed.load(Ordering::SeqCst));
}
