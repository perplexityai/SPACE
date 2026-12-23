use std::sync::atomic::{AtomicBool, Ordering};

use k8s_openapi::api::core::v1::{Pod, PodSpec, PodStatus};
use kube::api::ObjectMeta;

use super::*;

fn pod_view(uid: &str, node_name: Option<&str>, pod_ip: Option<&str>) -> Arc<SandboxPodView> {
    Arc::new(SandboxPodView::from(Pod {
        metadata: ObjectMeta {
            name: Some("sbx-pod".to_string()),
            uid: Some(uid.to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: node_name.map(str::to_string),
            ..Default::default()
        }),
        status: Some(PodStatus {
            pod_ip: pod_ip.map(str::to_string),
            ..Default::default()
        }),
    }))
}

#[tokio::test]
async fn preservable_pod_reuses_recovery_observation_when_reflector_stale_and_second_get_stalls() {
    let stale_reflector_pod = pod_view("uid-1", None, None);
    let recovery_get_pod = pod_view("uid-1", Some("worker-node-1"), Some("10.0.0.25"));
    let row_uid = PodUid::try_from("uid-1".to_string()).expect("valid pod uid");
    let second_get_called = AtomicBool::new(false);

    let resolved = tokio::time::timeout(
        Duration::from_millis(50),
        resolve_preservable_pod(
            Some(recovery_get_pod),
            Some(stale_reflector_pod),
            Some(&row_uid),
            || {
                second_get_called.store(true, Ordering::SeqCst);
                std::future::pending::<Option<Arc<SandboxPodView>>>()
            },
        ),
    )
    .await
    .expect("should not stall on second uncached GET")
    .expect("should return recovery pod observation");

    assert_eq!(assigned_pod_node_name(&resolved), Some("worker-node-1"));
    assert_eq!(resolved.pod_ip(), Some("10.0.0.25"));
    assert!(!second_get_called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn preservable_pod_fetches_uncached_when_reflector_stale_and_no_recovery_observation() {
    let stale_reflector_pod = pod_view("uid-1", Some("worker-node-1"), None);
    let live_pod = pod_view("uid-1", Some("worker-node-1"), Some("10.0.0.30"));
    let row_uid = PodUid::try_from("uid-1".to_string()).expect("valid pod uid");

    let resolved =
        resolve_preservable_pod(None, Some(stale_reflector_pod), Some(&row_uid), || async {
            Some(live_pod)
        })
        .await
        .expect("should return live uncached pod");

    assert_eq!(resolved.pod_ip(), Some("10.0.0.30"));
}
