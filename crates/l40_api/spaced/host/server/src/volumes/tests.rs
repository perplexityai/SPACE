use super::*;

#[tokio::test(start_paused = true)]
async fn a_volume_call_for_a_guest_that_is_gone_answers_unavailable_and_names_the_relay() {
    let directory = tempfile::tempdir().expect("directory");
    let mut service = SpacedHostService::new_with_config(
        CancellationToken::new(),
        SpacedHostServiceConfig {
            bridge_guest_connector: BridgeGuestConnector::Uds(directory.path().join("guest.sock")),
            ..Default::default()
        },
    );
    Arc::get_mut(&mut service.inner)
        .expect("unique service")
        .bridge_retry_policy = RetryPolicy {
        min_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(1),
        steps: 1,
        max_retry_count: 2,
    };

    for (command, answer) in [
        (
            "bridge_guest_check_volume_mount",
            service
                .check_mount(Request::new(CheckVolumeMountRequest::default()))
                .await
                .map(drop),
        ),
        (
            "bridge_guest_mount_volume",
            service
                .mount(Request::new(MountVolumeRequest::default()))
                .await
                .map(drop),
        ),
        (
            "bridge_guest_unmount_volume",
            service
                .unmount(Request::new(UnmountVolumeRequest::default()))
                .await
                .map(drop),
        ),
    ] {
        let error = answer.expect_err("no guest answers");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{command}");
        let tag = |key: &str| {
            error
                .metadata()
                .get(key)
                .and_then(|value| value.to_str().ok())
        };
        assert_eq!(tag("spaced-relay-command"), Some(command));
        assert_eq!(tag("spaced-relay-bridge"), Some("bridge_guest_volumes"));
    }
}

/// A guest that does not come back is asked for until the time of the call is
/// over: ten seconds for a check, a minute for a mount or an unmount.
#[tokio::test(start_paused = true)]
async fn a_volume_call_gives_up_on_a_guest_that_does_not_come_when_its_time_is_over() {
    let directory = tempfile::tempdir().expect("directory");
    let mut service = SpacedHostService::new_with_config(
        CancellationToken::new(),
        SpacedHostServiceConfig {
            bridge_guest_connector: BridgeGuestConnector::Uds(directory.path().join("guest.sock")),
            ..Default::default()
        },
    );
    Arc::get_mut(&mut service.inner)
        .expect("unique service")
        .bridge_retry_policy = RetryPolicy {
        min_delay: Duration::from_secs(1),
        max_delay: Duration::from_secs(1),
        steps: 1,
        max_retry_count: 1_000,
    };

    let started = tokio::time::Instant::now();
    let check = service
        .check_mount(Request::new(CheckVolumeMountRequest::default()))
        .await
        .expect_err("no guest answers");
    let after_check = started.elapsed();
    let mount = service
        .mount(Request::new(MountVolumeRequest::default()))
        .await
        .expect_err("no guest answers");
    let after_mount = started.elapsed();
    let unmount = service
        .unmount(Request::new(UnmountVolumeRequest::default()))
        .await
        .expect_err("no guest answers");
    let after_unmount = started.elapsed();

    for error in [&check, &mount, &unmount] {
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error:?}");
    }
    assert_eq!(after_check, Duration::from_secs(10));
    assert_eq!(after_mount - after_check, Duration::from_secs(60));
    assert_eq!(after_unmount - after_mount, Duration::from_secs(60));
}

/// No connection to the guest crosses a suspend. The volume client is dropped
/// with the other guest clients, so the next volume call connects again.
#[tokio::test]
async fn the_volume_client_is_dropped_with_the_other_guest_clients() {
    let service = SpacedHostService::new_with_config(
        CancellationToken::new(),
        SpacedHostServiceConfig::default(),
    );
    service.inner.bridge_guest_volumes_client.set_connected();

    service.clear_all_bridge_guest_clients().await;

    assert!(!service.inner.bridge_guest_volumes_client.is_connected());
}
