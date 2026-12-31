use super::*;
use nix::unistd::Pid;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::certificate::{Builder as CertBuilder, CertType};
use tokio::net::TcpListener;

struct AcceptAnyServerKey;

impl russh::client::Handler for AcceptAnyServerKey {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

fn current_unix_username() -> String {
    User::from_uid(nix::unistd::geteuid())
        .ok()
        .flatten()
        .map(|u| u.name)
        .expect("current uid should resolve to a Unix user")
}

fn sign_test_cert(
    ca_key: &PrivateKey,
    user_key: &PrivateKey,
    principal: &str,
    sandbox_id: &str,
    valid_after: u64,
    valid_before: u64,
) -> Certificate {
    sign_test_cert_of_type(
        CertType::User,
        ca_key,
        user_key,
        principal,
        sandbox_id,
        valid_after..valid_before,
    )
}

fn sign_test_cert_of_type(
    cert_type: CertType,
    ca_key: &PrivateKey,
    user_key: &PrivateKey,
    principal: &str,
    sandbox_id: &str,
    valid: std::ops::Range<u64>,
) -> Certificate {
    let mut builder = CertBuilder::new_with_random_nonce(
        &mut rand::rng(),
        user_key.public_key(),
        valid.start,
        valid.end,
    )
    .expect("cert builder");
    builder.serial(1).expect("serial");
    builder
        .key_id(format!("space:{sandbox_id}:test-session"))
        .expect("key_id");
    builder.cert_type(cert_type).expect("cert_type");
    builder.valid_principal(principal).expect("principal");
    builder.sign(ca_key).expect("sign cert")
}

fn with_hash_alg(key: PrivateKey) -> PrivateKeyWithHashAlg {
    PrivateKeyWithHashAlg::new(Arc::new(key), None)
}

fn test_launcher() -> SshLauncher {
    SshLauncher {
        execution: ExecutionService::with_config(
            CancellationToken::new(),
            pplx_space_spaced_guest_execution::ExecutionServiceConfig {
                filesystem_execution:
                    pplx_space_spaced_guest_execution::FilesystemExecutionMode::Direct,
                identity_policy: pplx_space_spaced_guest_execution::IdentityPolicy::Guest,
                ..Default::default()
            },
        )
        .expect("execution service"),
        sftp_worker: None,
    }
}

async fn start_test_ssh_pair(
    runtime: Arc<SshRuntime>,
) -> (
    tokio::task::JoinHandle<()>,
    tokio::io::DuplexStream,
    CancellationToken,
    ActiveChannels,
) {
    let server_config = runtime.build_server_config().expect("server config");
    let revoked = runtime.revocation_token();
    let cancel = revoked.child_token();
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let handler = SshSessionHandler::new(runtime, revoked, cancel.clone());
    let active = handler.active_channels.clone();
    let handle = tokio::spawn(serve_session(
        server_config,
        server_io,
        handler,
        cancel.clone(),
    ));
    (handle, client_io, cancel, active)
}

#[tokio::test]
async fn an_empty_trust_bundle_cannot_open_ssh() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = SshRuntime::with_host_key_path(dir.path().join("key"), test_launcher());
    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Enabled as i32,
            user_ca_public_key: " \n ".to_owned(),
            ..Default::default()
        })
        .expect_err("no CA");
    assert!(!runtime.is_enabled());
}

#[tokio::test]
async fn host_key_persists_across_reloads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key_path = dir.path().join("ssh/host_ed25519_key");

    let rt1 = SshRuntime::with_host_key_path(key_path.clone(), test_launcher());
    let (_, id1) = rt1.ensure_host_key().expect("first host key");
    assert!(id1.public_key_openssh.starts_with("ssh-ed25519 "));
    assert!(id1.fingerprint_sha256.starts_with("SHA256:"));

    let rt2 = SshRuntime::with_host_key_path(key_path, test_launcher());
    let (_, id2) = rt2.ensure_host_key().expect("reloaded host key");
    assert_eq!(id1, id2);
    let (_, parent) = rt2.key_for("parent").expect("parent");
    let (_, fork) = rt2.key_for("fork").expect("fork");
    assert_ne!(parent, fork);
    assert_eq!(rt2.key_for("parent").expect("original").1, parent);
}

#[test]
fn direct_tcpip_target_validation_enforces_loopback_and_u16_port() {
    assert_eq!(
        validate_direct_tcpip_target("127.0.0.1", 8080),
        Ok(("127.0.0.1".to_string(), 8080))
    );
    assert_eq!(
        validate_direct_tcpip_target("::1", 3000),
        Ok(("::1".to_string(), 3000))
    );
    assert_eq!(
        validate_direct_tcpip_target("localhost", 5432),
        Ok(("127.0.0.1".to_string(), 5432))
    );
    // Reject out-of-range u32 port (no silent truncation to u16).
    let _ = validate_direct_tcpip_target("127.0.0.1", 65536).unwrap_err();
    let _ = validate_direct_tcpip_target("127.0.0.1", 70000).unwrap_err();
    let _ = validate_direct_tcpip_target("127.0.0.1", 0).unwrap_err();
    // Reject non-loopback targets (cloud metadata, private/public IPs, domains).
    let _ = validate_direct_tcpip_target("169.254.169.254", 80).unwrap_err();
    let _ = validate_direct_tcpip_target("10.0.0.1", 22).unwrap_err();
    let _ = validate_direct_tcpip_target("example.com", 443).unwrap_err();
}

#[test]
fn env_request_allowlist_blocks_dangerous_variables() {
    assert!(is_allowed_env_var("TERM", "xterm-256color"));
    assert!(is_allowed_env_var("LANG", "en_US.UTF-8"));
    assert!(!is_allowed_env_var("LD_PRELOAD", "/tmp/evil.so"));
    assert!(!is_allowed_env_var("PATH", "/tmp"));
    assert!(!is_allowed_env_var("BASH_ENV", "/tmp/pwn.sh"));
    assert!(!is_allowed_env_var("TERM", "bad\0value"));
}

#[tokio::test]
async fn cert_auth_exec_env_and_disable_teardown_work_end_to_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = Arc::new(SshRuntime::with_host_key_path(
        dir.path().join("host_ed25519_key"),
        test_launcher(),
    ));
    let ca_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca");
    let wrong_ca = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca2");
    let user_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("user");
    let user_name = current_unix_username();
    let sandbox_id = "sbx-test-123";

    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Enabled as i32,
            // CI containers (e.g., BuildBuddy RBE) run unit tests as `root`, so
            // allow the current test user while keeping root disabled for non-root runs.
            allow_root: user_name == "root",
            user_ca_public_key: ca_key.public_key().to_openssh().expect("ca openssh"),
            sandbox_id: sandbox_id.to_string(),
        })
        .expect("apply enabled");

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_secs();

    // 1. Wrong CA is rejected.
    {
        let (_server_task, client_io, _cancel, _) = start_test_ssh_pair(Arc::clone(&runtime)).await;
        let mut client = russh::client::connect_stream(
            Arc::new(russh::client::Config::default()),
            client_io,
            AcceptAnyServerKey,
        )
        .await
        .expect("connect");
        let bad_cert = sign_test_cert(
            &wrong_ca,
            &user_key,
            &user_name,
            sandbox_id,
            now - 10,
            now + 60,
        );
        let auth = client
            .authenticate_openssh_cert(&user_name, with_hash_alg(user_key.clone()), bad_cert)
            .await
            .expect("auth call");
        assert!(!auth.success(), "wrong CA must be rejected");
    }

    // 2. Wrong sandbox_id is rejected.
    {
        let (_server_task, client_io, _cancel, _) = start_test_ssh_pair(Arc::clone(&runtime)).await;
        let mut client = russh::client::connect_stream(
            Arc::new(russh::client::Config::default()),
            client_io,
            AcceptAnyServerKey,
        )
        .await
        .expect("connect");
        let wrong_sbx_cert = sign_test_cert(
            &ca_key,
            &user_key,
            &user_name,
            "sbx-other",
            now - 10,
            now + 60,
        );
        let auth = client
            .authenticate_openssh_cert(&user_name, with_hash_alg(user_key.clone()), wrong_sbx_cert)
            .await
            .expect("auth call");
        assert!(!auth.success(), "wrong sandbox_id must be rejected");
    }

    // 3. A host certificate is not a login, even from the right CA.
    let host_cert = sign_test_cert_of_type(
        CertType::Host,
        &ca_key,
        &user_key,
        &user_name,
        sandbox_id,
        now - 10..now + 60,
    );
    let refusal = runtime
        .verify_user_certificate(&user_name, nix::unistd::geteuid().as_raw(), &host_cert)
        .err()
        .expect("a host certificate must be refused");
    assert_eq!(refusal, "certificate is not a user certificate");

    // 4. Nor is a certificate with a restriction that is not enforced.
    let mut restricted =
        CertBuilder::new_with_random_nonce(&mut rand::rng(), user_key.public_key(), now, now + 60)
            .expect("cert builder");
    restricted
        .valid_principal(user_name.as_str())
        .expect("principal");
    restricted
        .critical_option("force-command", "true")
        .expect("option");
    let restricted = restricted.sign(&ca_key).expect("sign cert");
    let refusal = runtime
        .verify_user_certificate(&user_name, nix::unistd::geteuid().as_raw(), &restricted)
        .err()
        .expect("a restricted certificate must be refused");
    assert_eq!(refusal, "certificate has critical options");

    // 5. Valid cert succeeds, executes command, respects env allowlist, and
    //    loopback direct-tcpip works while non-loopback is rejected.
    let (server_task, client_io, _cancel, _) = start_test_ssh_pair(Arc::clone(&runtime)).await;
    let mut client = russh::client::connect_stream(
        Arc::new(russh::client::Config::default()),
        client_io,
        AcceptAnyServerKey,
    )
    .await
    .expect("connect");
    let valid_cert = sign_test_cert(
        &ca_key,
        &user_key,
        &user_name,
        sandbox_id,
        now - 10,
        now + 300,
    );
    let auth = client
        .authenticate_openssh_cert(&user_name, with_hash_alg(user_key.clone()), valid_cert)
        .await
        .expect("auth call");
    assert!(auth.success(), "valid cert must authenticate");

    // Exec command with echo
    let mut channel = client.channel_open_session().await.expect("open session");
    channel
        .set_env(false, "TERM", "xterm-256color")
        .await
        .expect("allowed env");
    channel
        .exec(true, "printf 'hello-space-ssh %s' \"$TERM\"")
        .await
        .expect("exec");

    let mut stdout = Vec::new();
    let mut exit_status = None;
    while let Some(msg) = channel.wait().await {
        match msg {
            russh::ChannelMsg::Data { data } => stdout.extend_from_slice(&data),
            russh::ChannelMsg::ExitStatus { exit_status: code } => exit_status = Some(code),
            russh::ChannelMsg::Failure => panic!("exec refused"),
            russh::ChannelMsg::Close => break,
            _ => {}
        }
    }
    assert_eq!(
        String::from_utf8_lossy(&stdout),
        "hello-space-ssh xterm-256color"
    );
    assert_eq!(exit_status, Some(0));

    // Loopback direct-tcpip works
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.write_all(b"pong").await;
        }
    });
    let mut fwd = client
        .channel_open_direct_tcpip("127.0.0.1", u32::from(port), "127.0.0.1", 12345)
        .await
        .expect("loopback direct-tcpip");
    let mut fwd_bytes = Vec::new();
    while let Some(msg) = fwd.wait().await {
        match msg {
            russh::ChannelMsg::Data { data } => fwd_bytes.extend_from_slice(&data),
            russh::ChannelMsg::Eof | russh::ChannelMsg::Close => break,
            _ => {}
        }
    }
    assert_eq!(fwd_bytes, b"pong");

    // One channel starts one program; a second request must not replace it.
    let mut live = client.channel_open_session().await.expect("open session");
    live.exec(true, "echo $$; exec sleep 600")
        .await
        .expect("exec");
    let mut pid = None;
    while pid.is_none() {
        match live.wait().await.expect("channel stays open") {
            russh::ChannelMsg::Data { data } => {
                pid = Some(
                    String::from_utf8_lossy(&data)
                        .trim()
                        .parse::<i32>()
                        .expect("pid"),
                );
            }
            russh::ChannelMsg::Failure => panic!("first exec refused"),
            _ => {}
        }
    }
    let pid = Pid::from_raw(pid.expect("pid"));
    live.exec(true, "true").await.expect("send second exec");
    loop {
        match live.wait().await.expect("channel stays open") {
            russh::ChannelMsg::Failure => break,
            russh::ChannelMsg::Success => panic!("second exec accepted"),
            _ => {}
        }
    }
    nix::sys::signal::kill(pid, None).expect("first program survives");

    // Disabling SSH ends the authenticated session and its programs.
    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Disabled as i32,
            allow_root: false,
            user_ca_public_key: String::new(),
            sandbox_id: sandbox_id.to_string(),
        })
        .expect("apply disabled");
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("active SSH session must terminate promptly when disabled")
        .expect("server task join");
    tokio::time::timeout(Duration::from_secs(2), async {
        while live.wait().await.is_some() {}
        while nix::sys::signal::kill(pid, None).is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("client and program must observe the disable");
    client
        .channel_open_session()
        .await
        .map(drop)
        .expect_err("a disabled session accepts no channel");
}

/// A client signed in to a runtime with SSH enabled.
async fn signed_in_client(
    dir: &Path,
) -> (
    Arc<SshRuntime>,
    tokio::task::JoinHandle<()>,
    russh::client::Handle<AcceptAnyServerKey>,
    ActiveChannels,
) {
    let runtime = Arc::new(SshRuntime::with_host_key_path(
        dir.join("host_ed25519_key"),
        test_launcher(),
    ));
    let ca = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca");
    let user_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("user");
    let user = current_unix_username();
    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Enabled as i32,
            allow_root: user == "root",
            user_ca_public_key: ca.public_key().to_openssh().expect("ca openssh"),
            sandbox_id: "sbx".to_string(),
        })
        .expect("enable");
    let (server_task, client_io, _cancel, active) = start_test_ssh_pair(Arc::clone(&runtime)).await;
    let mut client = russh::client::connect_stream(
        Arc::new(russh::client::Config::default()),
        client_io,
        AcceptAnyServerKey,
    )
    .await
    .expect("connect");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_secs();
    let certificate = sign_test_cert(&ca, &user_key, &user, "sbx", now - 10, now + 60);
    let auth = client
        .authenticate_openssh_cert(&user, with_hash_alg(user_key), certificate)
        .await
        .expect("auth call");
    assert!(auth.success(), "certificate must authenticate");
    (runtime, server_task, client, active)
}

/// The session's task waits for room in the program's input queue. Disabling SSH
/// must end that wait, and with it the program.
#[tokio::test]
async fn disabling_ssh_ends_a_program_that_leaves_its_input_unread() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (runtime, server_task, client, _) = signed_in_client(dir.path()).await;
    let mut channel = client.channel_open_session().await.expect("open session");
    channel
        .exec(true, "echo $$; exec sleep 600")
        .await
        .expect("exec");
    let pid = loop {
        match channel.wait().await.expect("channel stays open") {
            russh::ChannelMsg::Data { data } => {
                let pid = String::from_utf8_lossy(&data);
                break Pid::from_raw(pid.trim().parse().expect("pid"));
            }
            russh::ChannelMsg::Failure => panic!("exec refused"),
            _ => {}
        }
    };
    // More than the queue and the pipe hold, so the send cannot finish.
    let input = vec![0u8; 16 * 1024 * 1024];
    tokio::time::timeout(Duration::from_secs(1), channel.data(&input[..]))
        .await
        .expect_err("input must back up");

    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Disabled as i32,
            sandbox_id: "sbx".to_string(),
            ..Default::default()
        })
        .expect("disable");
    tokio::time::timeout(Duration::from_secs(2), async {
        server_task.await.expect("server task");
        while nix::sys::signal::kill(pid, None).is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the session and its program must end");
}

#[tokio::test]
async fn a_forwarded_service_sees_the_end_of_client_input() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_runtime, _server_task, client, _) = signed_in_client(dir.path()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = Vec::new();
        socket.read_to_end(&mut request).await.expect("read to end");
        request.reverse();
        socket.write_all(&request).await.expect("reply");
    });
    let mut forward = client
        .channel_open_direct_tcpip("127.0.0.1", u32::from(port), "127.0.0.1", 1)
        .await
        .expect("forward");
    forward.data(&b"abc"[..]).await.expect("send");
    forward.eof().await.expect("half-close");
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = forward.wait().await {
            if let russh::ChannelMsg::Data { data } = message {
                reply.extend_from_slice(&data);
            }
        }
    })
    .await
    .expect("the service must answer");
    assert_eq!(reply, b"cba");
}

#[tokio::test]
async fn only_opening_ssh_needs_keys() {
    let dir = tempfile::tempdir().expect("tempdir");
    let not_a_directory = dir.path().join("file");
    std::fs::write(&not_a_directory, b"").expect("seed file");
    let runtime = SshRuntime::with_host_key_path(not_a_directory.join("key"), test_launcher());
    let config = |state: SshAccessState| SshAccessConfig {
        state: state as i32,
        ..Default::default()
    };
    let unreadable_ca = SshAccessConfig {
        user_ca_public_key: "not a key".to_string(),
        ..config(SshAccessState::Disabled)
    };
    runtime.apply_config(&unreadable_ca).expect("disable");
    runtime
        .apply_config(&config(SshAccessState::Enabled))
        .expect_err("enable needs a key");
    assert!(!runtime.is_enabled());
}

#[tokio::test]
async fn a_client_can_keep_sending_after_a_forwarded_service_stops() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_runtime, _server_task, client, _) = signed_in_client(dir.path()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let service = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        socket.shutdown().await.expect("half-close");
        let mut upload = Vec::new();
        socket.read_to_end(&mut upload).await.expect("read to end");
        upload
    });
    let mut forward = client
        .channel_open_direct_tcpip("127.0.0.1", u32::from(port), "127.0.0.1", 1)
        .await
        .expect("forward");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(forward.wait().await, Some(russh::ChannelMsg::Eof)) {}
        // Time for a wrongly sent close to arrive.
        tokio::time::sleep(Duration::from_millis(100)).await;
        forward.data(&b"abc"[..]).await.expect("send");
        forward.eof().await.expect("half-close");
        assert_eq!(service.await.expect("service"), b"abc");
        while forward.wait().await.is_some() {}
    })
    .await
    .expect("the upload must finish and the channel close");
}

/// An editor keeps one connection open for days and runs many programs on it.
#[tokio::test]
async fn a_finished_channel_leaves_nothing_behind_on_an_open_connection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_runtime, _server_task, client, active) = signed_in_client(dir.path()).await;
    for pty in [false, true] {
        let mut channel = client.channel_open_session().await.expect("open session");
        if pty {
            channel
                .request_pty(false, "xterm", 80, 24, 0, 0, &[])
                .await
                .expect("pty");
        }
        // The client never ends its input.
        channel.exec(true, "exit 3").await.expect("exec");
        let mut status = None;
        while let Some(message) = channel.wait().await {
            if let russh::ChannelMsg::ExitStatus { exit_status } = message {
                status = Some(exit_status);
            }
        }
        assert_eq!(status, Some(3));
        assert!(active.lock().is_empty(), "pty: {pty}");
    }
}

/// The program ends by itself when its output closes, before its session does.
#[tokio::test]
async fn disabling_ssh_ends_what_a_program_left_in_the_background() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (runtime, _server_task, client, _) = signed_in_client(dir.path()).await;
    let mut channel = client.channel_open_session().await.expect("open session");
    channel
        .exec(
            true,
            "sleep 600 >/dev/null 2>&1 & echo $!; while echo x; do sleep 0.01; done",
        )
        .await
        .expect("exec");
    let pid = loop {
        match channel.wait().await.expect("channel stays open") {
            russh::ChannelMsg::Data { data } => {
                let text = String::from_utf8_lossy(&data);
                let first = text.lines().next().expect("a line");
                break Pid::from_raw(first.parse().expect("pid"));
            }
            russh::ChannelMsg::Failure => panic!("exec refused"),
            _ => {}
        }
    };
    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Disabled as i32,
            sandbox_id: "sbx".to_string(),
            ..Default::default()
        })
        .expect("disable");
    tokio::time::timeout(Duration::from_secs(2), async {
        while nix::sys::signal::kill(pid, None).is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the background program must end");
}

/// An editor reconnects to the server it left running. A terminal's shell is
/// hung up instead, as it is by `sshd`.
#[tokio::test]
async fn a_lost_connection_ends_terminals_but_not_other_programs() {
    let dir = tempfile::tempdir().expect("tempdir");
    for pty in [false, true] {
        let (_runtime, server_task, client, _) = signed_in_client(dir.path()).await;
        let mut channel = client.channel_open_session().await.expect("open session");
        if pty {
            channel
                .request_pty(false, "xterm", 80, 24, 0, 0, &[])
                .await
                .expect("pty");
        }
        channel
            .exec(true, "echo $$; exec sleep 600")
            .await
            .expect("exec");
        let pid = loop {
            match channel.wait().await.expect("channel stays open") {
                russh::ChannelMsg::Data { data } => {
                    let pid = String::from_utf8_lossy(&data);
                    break Pid::from_raw(pid.trim().parse().expect("pid"));
                }
                russh::ChannelMsg::Failure => panic!("exec refused"),
                _ => {}
            }
        };
        drop((channel, client));
        tokio::time::timeout(Duration::from_secs(2), server_task)
            .await
            .expect("the session must end")
            .expect("server task");
        let ended = tokio::time::timeout(Duration::from_secs(1), async {
            while nix::sys::signal::kill(pid, None).is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok();
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
        assert_eq!(ended, pty, "pty: {pty}");
    }
}

/// The settings of a request that failed in part: root login ends, and SSH that
/// was closed stays closed.
#[tokio::test]
async fn revocations_alone_never_open_ssh() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = SshRuntime::with_host_key_path(dir.path().join("key"), test_launcher());
    let ca = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca");
    let enabled = |allow_root| SshAccessConfig {
        state: SshAccessState::Enabled as i32,
        allow_root,
        user_ca_public_key: ca.public_key().to_openssh().expect("ca openssh"),
        ..Default::default()
    };
    let revoked = |runtime: &SshRuntime| {
        let policy = runtime.policy.read().expect("policy");
        (
            policy.session_cancellation.clone(),
            policy.root_cancellation.clone(),
        )
    };

    runtime.apply_revocations(&enabled(true)).expect("nothing");
    assert!(!runtime.is_enabled());

    runtime.apply_config(&enabled(true)).expect("enable");
    let (sessions, root) = revoked(&runtime);
    runtime.apply_revocations(&enabled(false)).expect("no root");
    assert!(root.is_cancelled() && !sessions.is_cancelled());
    assert!(runtime.is_enabled());
    assert!(!runtime.policy.read().expect("policy").allow_root);

    runtime
        .apply_revocations(&SshAccessConfig {
            state: SshAccessState::Disabled as i32,
            ..Default::default()
        })
        .expect("disable");
    assert!(sessions.is_cancelled() && !runtime.is_enabled());
}

#[tokio::test]
async fn turning_root_login_off_revokes_root_logins_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime =
        SshRuntime::with_host_key_path(dir.path().join("host_ed25519_key"), test_launcher());
    let ca = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca");
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("key");
    let config = |ca: &PrivateKey, allow_root| SshAccessConfig {
        state: SshAccessState::Enabled as i32,
        allow_root,
        user_ca_public_key: ca.public_key().to_openssh().expect("ca openssh"),
        sandbox_id: "sbx".to_string(),
    };
    runtime
        .apply_config(&config(&ca, true))
        .expect("allow root");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_secs();
    let login = |user: &str| {
        let certificate = sign_test_cert(&ca, &key, user, "sbx", now - 10, now + 60);
        let verified = runtime.verify_user_certificate(
            user,
            if user == "user" { 1000 } else { 0 },
            &certificate,
        );
        verified.map(|verified| verified.revoked).expect("allowed")
    };
    let (root, user) = (login("root"), login("user"));
    let alias = login("administrator");
    runtime.apply_config(&config(&ca, true)).expect("repeat");
    assert!(!root.is_cancelled(), "repeating the policy changes nothing");
    runtime
        .apply_config(&config(&ca, false))
        .expect("refuse root");
    assert!(root.is_cancelled());
    assert!(alias.is_cancelled());
    let cert = sign_test_cert(&ca, &key, "administrator", "sbx", now - 10, now + 60);
    assert!(
        runtime
            .verify_user_certificate("administrator", 0, &cert)
            .is_err()
    );
    assert!(!user.is_cancelled());

    runtime
        .apply_config(&config(&ca, true))
        .expect("allow root again");
    let root = login("root");
    runtime
        .apply_config(&SshAccessConfig {
            user_ca_public_key: "not a key".to_string(),
            ..config(&ca, false)
        })
        .expect_err("the new CA cannot be read");
    assert!(root.is_cancelled(), "root login ends all the same");
}

#[tokio::test]
async fn turning_root_login_off_disconnects_root() {
    if !pplx_space_test_env::root_or_skip("sign in as root over SSH") {
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let (runtime, server_task, _client, _) = signed_in_client(dir.path()).await;
    let ca = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("ca");
    runtime
        .apply_config(&SshAccessConfig {
            state: SshAccessState::Enabled as i32,
            user_ca_public_key: ca.public_key().to_openssh().expect("ca openssh"),
            sandbox_id: "sbx".to_string(),
            ..Default::default()
        })
        .expect("refuse root");
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("the root session must end")
        .expect("server task");
}

/// `ssh -tt` from a script has no terminal and sends 0x0.
#[tokio::test]
async fn an_unknown_terminal_size_is_ignored() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_runtime, _server_task, client, _) = signed_in_client(dir.path()).await;
    let mut channel = client.channel_open_session().await.expect("open session");
    channel
        .request_pty(false, "xterm", 0, 0, 0, 0, &[])
        .await
        .expect("pty");
    channel
        .exec(true, "stty size; read -r _; stty size")
        .await
        .expect("exec");
    let mut output = String::new();
    let mut resized = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = channel.wait().await {
            if let russh::ChannelMsg::Data { data } = message {
                output.push_str(&String::from_utf8_lossy(&data));
            }
            if output.contains("24 80") && !resized {
                resized = true;
                channel.window_change(0, 0, 0, 0).await.expect("resize");
                channel.data(&b"\n"[..]).await.expect("continue");
            }
        }
    })
    .await
    .expect("the program must end");
    assert_eq!(output.matches("24 80").count(), 2, "{output:?}");
}
