use std::collections::HashMap;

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
        Ok::<_, GuestError>(b"ok".to_vec())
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
        Err::<(), _>(GuestError::SpacedCommandExit { exit_code: 2 })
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
        Err(GuestError::SpacedCommandExit { exit_code: 2 })
    ));
}

#[tokio::test]
async fn drive_stdin_and_receive_rejects_close_stdin_not_found_when_exit_times_out() {
    let send = async {
        Ok(StdinSendOutcome::CloseStdinNotFound(
            tonic::Status::not_found("process already exited"),
        ))
    };
    let receive = std::future::pending::<Result<(), GuestError>>();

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
    let send = async {
        Err(GuestError::SpacedRpc(
            "copy send_input failed: broken".into(),
        ))
    };
    let receive = std::future::pending::<Result<(), GuestError>>();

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
        Err(GuestError::SpacedRpc(
            "send_input failed: broken pipe".into(),
        ))
    };
    let receive = async { Ok::<_, GuestError>(b"done".to_vec()) };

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
    let receive = async { Ok::<_, GuestError>(()) };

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
    let send = std::future::pending::<Result<StdinSendOutcome, GuestError>>();
    let receive = async { Ok::<_, GuestError>(()) };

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
        std::future::pending::<Result<(), GuestError>>().await
    };

    let result = run_with_deadline(deadline, operation, || GuestError::SpacedCommandTimedOut).await;
    assert!(matches!(result, Err(GuestError::SpacedCommandTimedOut)));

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

#[test]
fn environment_files_parse_as_pam_env_does() {
    // The expected values are what `pam_env` gave for this file in a guest.
    let vars = parse_environment_files(concat!(
        "A1=plain\nA2=a b\nA3=\"q r\"\nA4=x#y\nexport A5=e\n  A6=lead\nA7='s'\n#A8=c\n",
        "A9=\nA10=\"half\nA11=a=b\nA12 = sp\nA-13=x\nA1=second\n",
    ));
    let vars: Vec<_> = vars
        .iter()
        .map(|(key, value)| (key.as_str(), *value))
        .collect();
    assert_eq!(
        vars,
        [
            ("A1", "second"),
            ("A10", "half"),
            ("A11", "a=b"),
            ("A2", "a b"),
            ("A3", "q r"),
            ("A4", "x"),
            ("A5", "e"),
            ("A6", "lead"),
            ("A7", "s"),
            ("A9", ""),
        ]
    );
}

#[test]
fn an_oversized_login_value_fails_only_the_step_that_would_see_it() {
    let big = "x".repeat(8193);
    let step = EnvMap::try_from(HashMap::from([("SET".to_owned(), "step".to_owned())])).unwrap();
    let step = StepEnvironment::from_env(&step);
    for (files, expected) in [
        (format!("TOKEN={big}\n"), None),
        (format!("TOKEN=old\nTOKEN={big}\n"), None),
        (format!("TOKEN={big}\nTOKEN=new\n"), Some("new")),
        (format!("SET={big}\nTOKEN=new\n"), Some("new")),
    ] {
        match (merge_environment(&files, &step), expected) {
            (Ok(env), Some(token)) => {
                let env = StepEnvironment::from_env(&env);
                assert_eq!(env.get("TOKEN").unwrap().expose(), token);
                assert_eq!(env.get("SET").unwrap().expose(), "step");
            }
            (Err(error), None) => {
                assert!(error.contains("TOKEN") && !error.contains("xx"), "{error}");
            }
            (merged, _) => panic!("expected {expected:?}, merged: {}", merged.is_ok()),
        }
    }
}
#[test]
fn exchange_refuses_failed_commands_and_output_over_its_limit() {
    use proto::process_event::Event;
    use proto::process_exit::Outcome;

    let mut stdout = Vec::new();
    let output = Event::Stdout(proto::ProcessOutput {
        data: b"four".to_vec(),
        offset: None,
    });
    assert!(matches!(
        handle_exchange_event(Some(output.clone()), &mut stdout, 4),
        Ok(None)
    ));
    assert!(matches!(
        handle_exchange_event(Some(output), &mut stdout, 4),
        Err(GuestError::BoundedOperation)
    ));
    let exit = Event::Exit(proto::ProcessExit {
        outcome: Some(Outcome::Exited(proto::ProcessExited { exit_code: 42 })),
    });
    assert!(matches!(
        handle_exchange_event(Some(exit), &mut stdout, 4),
        Ok(Some(Err(GuestError::SpacedCommandExit { exit_code: 42 })))
    ));
}

#[test]
fn steps_start_in_the_accounts_home() {
    let check = r#"h=$(eval echo "~$(id -un)"); [ ! -d "$h" ] || [ . -ef "$h" ]"#;
    let status = std::process::Command::new("bash")
        .args(["-c", &step_script(check)])
        .current_dir("/")
        .env("HOME", "/tmp")
        .status()
        .unwrap();
    assert!(status.success());
}
