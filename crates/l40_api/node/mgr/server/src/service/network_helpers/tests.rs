use super::*;

const BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

#[tokio::test(start_paused = true)]
async fn socket_wait_succeeds_when_the_listener_binds_within_the_budget() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("late.sock");
    let bind_at = socket.clone();
    let listener = tokio::spawn(async move {
        tokio::time::sleep(BUDGET / 2).await;
        let _listener = tokio::net::UnixListener::bind(&bind_at).unwrap();
        std::future::pending::<()>().await;
    });

    wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || false)
        .await
        .unwrap();

    listener.abort();
}

#[tokio::test(start_paused = true)]
async fn socket_wait_times_out_while_the_process_is_alive() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("never.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || false)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert!(started.elapsed() >= BUDGET);
}

#[tokio::test(start_paused = true)]
async fn socket_wait_fails_at_once_when_the_process_exited() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("exited.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || true)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(started.elapsed() < std::time::Duration::from_millis(1));
}
