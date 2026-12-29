use super::*;

#[test]
fn template_hash_display_shortens_the_image_hash_after_its_algorithm_prefix() {
    for algorithm in ["sha256", "blake3"] {
        let sandbox = SandboxInfo {
            image_hash: Some(format!("{algorithm}:abcdef0123459999")),
            ..Default::default()
        };
        assert_eq!(template_hash_display(&sandbox), "abcdef012345");
    }
}

#[test]
fn sandbox_health_renders_composed_status_for_running_states() {
    let healthy = SandboxInfo {
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started as i32),
        health_status: pplx_space_sbx_mgr_client::proto::SandboxHealthStatus::Healthy as i32,
        ..Default::default()
    };
    assert_eq!(sandbox_health(&healthy), "\u{2705}");

    let degraded = SandboxInfo {
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused as i32),
        health_status: pplx_space_sbx_mgr_client::proto::SandboxHealthStatus::Degraded as i32,
        ..Default::default()
    };
    assert_eq!(sandbox_health(&degraded), "\u{26a0}\u{fe0f}");

    let initializing = SandboxInfo {
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started as i32),
        health_status: pplx_space_sbx_mgr_client::proto::SandboxHealthStatus::Initializing as i32,
        ..Default::default()
    };
    assert_eq!(sandbox_health(&initializing), "\u{23f3}");

    let stopped = SandboxInfo {
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Stopped as i32),
        ..Default::default()
    };
    assert_eq!(sandbox_health(&stopped), "-");
}

#[test]
fn a_listed_sandbox_state_no_longer_finds_keeps_its_cleanup() {
    use pplx_space_sbx_mgr_client::proto::{
        SandboxCleanup, SandboxCleanupCompletion, SandboxCleanupState, SandboxLifecycleState,
        SandboxListElement,
    };
    let cleanup = SandboxCleanup {
        completion: SandboxCleanupCompletion::DeleteRow as i32,
        state: SandboxCleanupState::Failed as i32,
    };
    let info = listed_sandbox_info(&SandboxListElement {
        sandbox_id: "sbx".to_owned(),
        lifecycle: Some(SandboxLifecycleState::Stopping as i32),
        cleanup: Some(cleanup),
        ..Default::default()
    });
    assert_eq!(info.lifecycle, Some(SandboxLifecycleState::Stopping as i32));
    assert_eq!(info.cleanup, Some(cleanup));
}

#[test]
fn health_names_the_recorded_route_pod_uid_only_when_set() {
    assert_eq!(
        pod_uid_line(Some("7d4c1f2e-0b8a-4f39-9a51-3c2e8d6b9f10")).as_deref(),
        Some("Pod UID: 7d4c1f2e-0b8a-4f39-9a51-3c2e8d6b9f10")
    );
    assert_eq!(pod_uid_line(Some("")), None);
    assert_eq!(pod_uid_line(None), None);
}

#[tokio::test]
async fn health_is_read_again_once_when_the_route_pod_uid_changed() {
    // The UID before the first health read, the UID after each health read,
    // then the health read shown and the UID named with it.
    let cases = [
        (Some("a"), vec![Some("a")], 1, Some("a")),
        (Some("a"), vec![Some("b"), Some("b")], 2, Some("b")),
        (Some("a"), vec![Some("b"), Some("c")], 2, None),
        (None, vec![None], 1, None),
        (None, vec![Some("a"), Some("a")], 2, Some("a")),
        (Some("a"), vec![None, None], 2, None),
    ];
    for (before, after, expected_read, expected_uid) in cases {
        let mut reads = 0;
        let mut uids = after.iter();
        let (health, pod_uid) = health_with_pod_uid(
            before.map(str::to_owned),
            async || {
                reads += 1;
                reads
            },
            async || {
                uids.next()
                    .expect("the UID is read once per health read")
                    .map(str::to_owned)
            },
        )
        .await;
        assert_eq!(
            (health, pod_uid.as_deref(), uids.len()),
            (expected_read, expected_uid, 0),
            "{before:?} then {after:?}"
        );
    }
}
