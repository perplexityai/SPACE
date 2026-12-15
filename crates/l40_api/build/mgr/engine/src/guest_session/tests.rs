use super::*;

#[tokio::test]
async fn drive_stdin_and_receive_accepts_close_stdin_not_found_when_guest_exits_zero() {
    let send = async {
        Ok(StdinSendOutcome::CloseStdinNotFound(
            tonic::Status::not_found("process already exited"),
        ))
    };
    let receive = async {
        tokio::task::yield_now().await;
        Ok::<_, SshError>(b"ok".to_vec())
    };

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .await;
    assert!(!send_failed);
    assert_eq!(result.expect("exit 0 after CloseStdin NotFound"), b"ok");
}

#[tokio::test]
async fn drive_stdin_and_receive_rejects_close_stdin_not_found_when_guest_exits_nonzero() {
    let send = async {
        Ok(StdinSendOutcome::CloseStdinNotFound(
            tonic::Status::not_found("process already exited"),
        ))
    };
    let receive = async {
        tokio::task::yield_now().await;
        Err::<(), _>(SshError::SpacedCommandExit { exit_code: 2 })
    };

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .await;
    assert!(!send_failed);
    assert!(matches!(
        result,
        Err(SshError::SpacedCommandExit { exit_code: 2 })
    ));
}

#[tokio::test]
async fn drive_stdin_and_receive_rejects_close_stdin_not_found_when_exit_times_out() {
    let send = async {
        Ok(StdinSendOutcome::CloseStdinNotFound(
            tonic::Status::not_found("process already exited"),
        ))
    };
    let receive = std::future::pending::<Result<(), SshError>>();

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(20),
        Duration::from_millis(200),
    )
    .await;
    assert!(!send_failed);
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("timed out"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn drive_stdin_and_receive_keeps_chunk_send_failure_fatal() {
    let send = async { Err(SshError::SpacedRpc("copy send_input failed: broken".into())) };
    let receive = std::future::pending::<Result<(), SshError>>();

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .await;
    assert!(send_failed);
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("copy send_input failed"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn drive_stdin_and_receive_propagates_send_error_when_guest_exits_zero_early() {
    let send = async {
        tokio::task::yield_now().await;
        Err(SshError::SpacedRpc("send_input failed: broken pipe".into()))
    };
    let receive = async { Ok::<_, SshError>(b"done".to_vec()) };

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .await;
    assert!(send_failed);
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("send_input failed"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn drive_stdin_and_receive_accepts_early_zero_exit_when_pending_close_stdin_returns_not_found()
 {
    let send = async {
        tokio::task::yield_now().await;
        Ok(StdinSendOutcome::CloseStdinNotFound(
            tonic::Status::not_found("process already exited"),
        ))
    };
    let receive = async { Ok::<_, SshError>(()) };

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .await;
    assert!(!send_failed);
    result.expect("pending close_stdin NotFound after exit 0 should succeed");
}

#[tokio::test]
async fn drive_stdin_and_receive_fails_when_send_stalls_after_zero_exit() {
    let send = std::future::pending::<Result<StdinSendOutcome, SshError>>();
    let receive = async { Ok::<_, SshError>(()) };

    let (result, send_failed) = drive_stdin_and_receive(
        send,
        receive,
        Duration::from_millis(200),
        Duration::from_millis(20),
    )
    .await;
    assert!(send_failed);
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("did not finish"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn run_with_deadline_releases_copy_receiver_and_unblocks_packer_on_expiry() {
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(1);
    let packer = tokio::task::spawn_blocking(move || {
        let mut writer = ChannelChunkWriter::new(tx);
        let chunk = vec![0xAB; STDIN_CHUNK_SIZE];
        // First write fills the channel; second blocks until rx is dropped on deadline expiry.
        writer.write_all(&chunk)?;
        writer.write_all(&chunk)?;
        writer.flush()
    });

    let deadline = tokio::time::Instant::now() + Duration::from_millis(25);
    let operation = async move {
        let _keep_rx_until_cancelled = &mut rx;
        std::future::pending::<Result<(), SshError>>().await
    };

    let result = run_with_deadline(deadline, operation, || SshError::SpacedCommandTimedOut).await;
    assert!(matches!(result, Err(SshError::SpacedCommandTimedOut)));

    let pack_err = tokio::time::timeout(Duration::from_secs(2), packer)
        .await
        .expect("packer should unblock after receiver drop")
        .expect("packer task should not panic")
        .expect_err("packer should observe BrokenPipe after receiver drop");
    assert_eq!(pack_err.kind(), std::io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn start_or_recover_process_stream_recovers_on_already_exists() {
    let mut recovered_id = None;
    let stream = start_or_recover_process_stream(
        "process start",
        "assigned-proc-1",
        || async { Err::<&'static str, _>(tonic::Status::already_exists("duplicate process id")) },
        |id| {
            recovered_id = Some(id);
            async { Ok("recovered-stream") }
        },
    )
    .await
    .expect("AlreadyExists should recover existing process stream");

    assert_eq!(stream, "recovered-stream");
    assert_eq!(recovered_id.as_deref(), Some("assigned-proc-1"));
}

#[tokio::test]
async fn start_or_recover_process_stream_does_not_recover_on_other_errors() {
    let mut connect_called = false;
    let err = start_or_recover_process_stream(
        "copy process start",
        "assigned-proc-2",
        || async { Err::<&'static str, _>(tonic::Status::permission_denied("denied")) },
        |_id| {
            connect_called = true;
            async { Ok("unexpected") }
        },
    )
    .await
    .unwrap_err();

    assert!(!connect_called);
    assert!(
        err.to_string().contains("copy process start failed"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn start_or_recover_process_stream_propagates_recovery_error() {
    let err = start_or_recover_process_stream(
        "process start",
        "assigned-proc-3",
        || async { Err::<&'static str, _>(tonic::Status::already_exists("duplicate process id")) },
        |_id| async { Err(tonic::Status::not_found("process gone")) },
    )
    .await
    .unwrap_err();

    assert!(
        err.to_string()
            .contains("stream recovery failed after AlreadyExists"),
        "unexpected error: {err}"
    );
}
