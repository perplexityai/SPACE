use super::*;

const BUDGET: Duration = SPACED_HOST_SOCKET_TIMEOUT;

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

    let elapsed = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || Some(false))
        .await
        .unwrap();
    assert!(elapsed >= BUDGET / 2 && elapsed < BUDGET);

    listener.abort();
}

#[tokio::test(start_paused = true)]
async fn socket_wait_times_out_while_the_process_is_alive() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("never.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || Some(false))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert!(started.elapsed() >= BUDGET);
    let message = error.message();
    assert!(message.contains("never.sock"));
    assert!(message.contains(&format!("within {}ms", BUDGET.as_millis())));
    assert!(message.contains(&format!("waited {}ms", started.elapsed().as_millis())));
    assert!(message.contains("attempts, process state not exited, last connect error:"));
}

#[tokio::test(start_paused = true)]
async fn socket_timeout_distinguishes_an_unobservable_process() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("unknown.sock");
    let error = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(error.message().contains("process state unknown"));
}

#[tokio::test(start_paused = true)]
async fn socket_wait_fails_at_once_when_the_process_exited() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("exited.sock");
    let started = tokio::time::Instant::now();

    let error = wait_for_unix_socket_accepting(socket.to_str().unwrap(), BUDGET, || Some(true))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(started.elapsed() < std::time::Duration::from_millis(1));
}
