use super::*;

#[tokio::test(start_paused = true)]
async fn socket_wait_succeeds_when_the_listener_binds_late() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("late.sock");
    let bind_at = socket.clone();
    // Later than the old one-second budget, inside the current one.
    let listener = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let _listener = tokio::net::UnixListener::bind(&bind_at).unwrap();
        std::future::pending::<()>().await;
    });

    wait_for_unix_socket_accepting(
        socket.to_str().unwrap(),
        SPACED_HOST_SOCKET_READY_TIMEOUT,
        || false,
    )
    .await
    .unwrap();

    listener.abort();
}

#[tokio::test(start_paused = true)]
async fn socket_wait_times_out_while_the_process_is_alive() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("never.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(
        socket.to_str().unwrap(),
        SPACED_HOST_SOCKET_READY_TIMEOUT,
        || false,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert!(started.elapsed() >= SPACED_HOST_SOCKET_READY_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn socket_wait_fails_at_once_when_the_process_exited() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("exited.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(
        socket.to_str().unwrap(),
        SPACED_HOST_SOCKET_READY_TIMEOUT,
        || true,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(started.elapsed() < std::time::Duration::from_millis(1));
}
