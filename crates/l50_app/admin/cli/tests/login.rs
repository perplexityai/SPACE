#![cfg(test)]

use std::{
    io::Write,
    process::{Command, Stdio},
};

use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn command_with_proxy(proxy_url: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_space-admin-cli"));
    for variable in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
        command.env(variable, proxy_url);
    }
    command.env_remove("NO_PROXY").env_remove("no_proxy");
    command
}

async fn session(Json(body): Json<serde_json::Value>) -> (StatusCode, Json<serde_json::Value>) {
    assert_eq!(body["email"], "operator@example.com");
    let status = if body["password"] == "synthetic-password" {
        StatusCode::OK
    } else {
        StatusCode::UNAUTHORIZED
    };
    (status, Json(json!({"token": "synthetic-session"})))
}

#[tokio::test]
async fn login_reads_the_api_environment_and_prints_only_a_verified_token() {
    let router = Router::new()
        .route("/auth/v1/sessions", post(session))
        .route(
            "/admin/api/v1/templates",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers["authorization"], "Bearer synthetic-session");
                StatusCode::OK
            }),
        )
        .route(
            "/admin/api/v1/nodes",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers["authorization"], "Bearer synthetic-session");
                Json(json!([]))
            }),
        );
    // The auth origin serves only sessions, so an admin check sent to it gets
    // 404 and fails the row; its count shows which origin signed the row in.
    let auth_requests = Arc::new(AtomicUsize::new(0));
    let received = auth_requests.clone();
    let auth_router = Router::new().route(
        "/auth/v1/sessions",
        post(move |body| {
            received.fetch_add(1, Ordering::SeqCst);
            session(body)
        }),
    );
    let auth_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let auth_url = format!("http://{}", auth_listener.local_addr().unwrap());
    let auth_server =
        tokio::spawn(async move { axum::serve(auth_listener, auth_router).await.unwrap() });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let proxy_requests = Arc::new(AtomicUsize::new(0));
    let received = proxy_requests.clone();
    let proxy_router = Router::new().fallback(move || {
        let received = received.clone();
        async move {
            received.fetch_add(1, Ordering::SeqCst);
            StatusCode::BAD_GATEWAY
        }
    });
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy_listener.local_addr().unwrap());
    let proxy = tokio::spawn(async move {
        axum::serve(proxy_listener, proxy_router).await.unwrap();
    });

    let rows = [
        (
            true,
            "synthetic-password",
            false,
            true,
            "synthetic-session\n",
        ),
        (
            true,
            "synthetic-password",
            true,
            true,
            "synthetic-session\n",
        ),
        (false, "synthetic-password", false, true, ""),
        (true, "wrong-password", false, false, ""),
        (false, "wrong-password", false, false, ""),
    ];
    let auth_rows = rows.iter().filter(|(_, _, api_flag, ..)| *api_flag).count();
    for (print_token, password, api_flag, succeeds, expected_stdout) in rows {
        let url = url.clone();
        let auth_url = auth_url.clone();
        let proxy_url = proxy_url.clone();
        let output = tokio::task::spawn_blocking(move || {
            let mut command = command_with_proxy(&proxy_url);
            command.args([
                "login",
                "--email",
                "operator@example.com",
                "--password-stdin",
            ]);
            if print_token {
                command.arg("--print-token");
            }
            if api_flag {
                command.arg("--api-url").arg(&url);
                command.arg("--auth-url").arg(auth_url);
                command.env("SPACE_API_URL", "http://127.0.0.1:1");
            } else {
                command.env("SPACE_API_URL", &url);
            }
            let mut child = command
                .env_remove("SPACE_API_TOKEN")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            writeln!(child.stdin.take().unwrap(), "{password}").unwrap();
            child.wait_with_output().unwrap()
        })
        .await
        .unwrap();

        assert_eq!(
            output.status.success(),
            succeeds,
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected_stdout);
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(!stderr.contains("synthetic-session"));
        assert!(!stderr.contains(password));
    }
    let output = tokio::task::spawn_blocking(move || {
        command_with_proxy(&proxy_url)
            .args(["list-nodes", "--json"])
            .env("SPACE_API_URL", url)
            .env("SPACE_API_TOKEN", "synthetic-session")
            .output()
            .unwrap()
    })
    .await
    .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        json!([])
    );
    assert_eq!(proxy_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        auth_requests.load(Ordering::SeqCst),
        auth_rows,
        "each row passing --auth-url signs in at the auth origin, and only those rows"
    );
    proxy.abort();
    assert!(proxy.await.unwrap_err().is_cancelled());
    auth_server.abort();
    assert!(auth_server.await.unwrap_err().is_cancelled());
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

/// Bounded waits for a CLI on a pty, whose master never sees a hangup while
/// the test holds the slave to read its settings.
#[cfg(unix)]
mod terminal {
    use std::{
        fs::File,
        io::Read,
        process::{Child, ExitStatus, Output},
        sync::mpsc::Receiver,
        time::{Duration, Instant},
    };

    /// Each wait takes milliseconds; the bound only turns a regression that
    /// would hang the test into a failure.
    const DEADLINE: Duration = Duration::from_secs(20);

    pub(crate) const PROMPT: &[u8] = b"SPACE password: ";

    /// A spawned CLI, killed and reaped when dropped so that a failed wait or
    /// assertion cannot leave it running.
    pub(crate) struct Spawned(pub(crate) Child);

    impl Spawned {
        fn stop(&mut self) -> Option<ExitStatus> {
            let _ = self.0.kill();
            self.0.wait().ok()
        }

        /// Waits for the CLI to exit after `awaited`. On the deadline the
        /// failure shows its pipes and what it printed to `terminal` since
        /// the prompt.
        pub(crate) fn wait(
            &mut self,
            awaited: &str,
            terminal: Option<&Receiver<Vec<u8>>>,
        ) -> Output {
            let deadline = Instant::now() + DEADLINE;
            let status = loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    break status;
                }
                if Instant::now() > deadline {
                    self.stop();
                    let printed: Vec<u8> = terminal
                        .map(|terminal| terminal.try_iter().flatten().collect())
                        .unwrap_or_default();
                    panic!(
                        "space-admin-cli did not exit within {DEADLINE:?} after {awaited}; \
                         stdout {:?}, stderr {:?}, terminal {:?}",
                        String::from_utf8_lossy(&read_all(self.0.stdout.take())),
                        String::from_utf8_lossy(&read_all(self.0.stderr.take())),
                        String::from_utf8_lossy(&printed),
                    );
                }
                std::thread::sleep(Duration::from_millis(10));
            };
            Output {
                status,
                stdout: read_all(self.0.stdout.take()),
                stderr: read_all(self.0.stderr.take()),
            }
        }
    }

    impl Drop for Spawned {
        fn drop(&mut self) {
            self.stop();
        }
    }

    fn read_all(pipe: Option<impl Read>) -> Vec<u8> {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut bytes);
        }
        bytes
    }

    /// Copies what the CLI writes to a pty master onto a channel, so the test
    /// can wait for it with a deadline. The thread ends when the last slave
    /// closes.
    pub(crate) fn output(master: &File) -> Receiver<Vec<u8>> {
        let mut master = master.try_clone().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buffer = [0; 256];
            while let Ok(read @ 1..) = master.read(&mut buffer) {
                if sender.send(buffer[..read].to_vec()).is_err() {
                    break;
                }
            }
        });
        receiver
    }

    /// Returns what the CLI printed to `terminal` once it is at least as long
    /// as the prompt.
    pub(crate) fn read_prompt(cli: &mut Spawned, terminal: &Receiver<Vec<u8>>) -> Vec<u8> {
        let deadline = Instant::now() + DEADLINE;
        let mut printed = Vec::new();
        while printed.len() < PROMPT.len() {
            match terminal.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(bytes) => printed.extend(bytes),
                Err(error) => {
                    let status = cli.stop().map(|status| status.to_string());
                    panic!(
                        "space-admin-cli did not print the {}-byte password prompt within \
                         {DEADLINE:?} ({error}); it printed {:?} and was reaped with {}",
                        PROMPT.len(),
                        String::from_utf8_lossy(&printed),
                        status.as_deref().unwrap_or("no status"),
                    );
                }
            }
        }
        printed
    }
}

#[cfg(unix)]
#[test]
fn password_prompt_restores_terminal_settings_after_eof_read_error_or_signal() {
    use std::fs::File;

    use nix::{
        pty::openpty,
        sys::{
            signal::{Signal, kill},
            termios::{LocalFlags, tcgetattr},
        },
        unistd::Pid,
    };

    for (input, signal) in [
        (b"\x04".as_slice(), None),
        (b"\xff\n".as_slice(), None),
        (b"".as_slice(), Some(Signal::SIGINT)),
        (b"".as_slice(), Some(Signal::SIGTERM)),
        (b"".as_slice(), Some(Signal::SIGTSTP)),
    ] {
        let terminal = openpty(None, None).unwrap();
        let original = tcgetattr(&terminal.slave).unwrap();
        let mut master = File::from(terminal.master);
        let output = terminal::output(&master);
        let mut cli = terminal::Spawned(
            Command::new(env!("CARGO_BIN_EXE_space-admin-cli"))
                .args(["login", "--email", "operator@example.com", "--print-token"])
                .env("SPACE_API_URL", "http://127.0.0.1:1")
                .env_remove("SPACE_API_TOKEN")
                .stdin(Stdio::from(terminal.slave.try_clone().unwrap()))
                .stderr(Stdio::from(terminal.slave.try_clone().unwrap()))
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        assert_eq!(terminal::read_prompt(&mut cli, &output), terminal::PROMPT);
        assert!(
            !tcgetattr(&terminal.slave)
                .unwrap()
                .local_flags
                .contains(LocalFlags::ECHO)
        );

        if let Some(signal) = signal {
            kill(Pid::from_raw(cli.0.id() as i32), signal).unwrap();
        } else {
            master.write_all(input).unwrap();
        }
        let awaited = match signal {
            Some(signal) => signal.to_string(),
            None => format!("input {:?}", String::from_utf8_lossy(input)),
        };
        let output = cli.wait(&awaited, Some(&output));

        assert!(!output.status.success());
        if let Some(signal) = signal {
            assert_eq!(output.status.code(), Some(128 + signal as i32));
        }
        assert!(output.stdout.is_empty());
        assert_eq!(tcgetattr(&terminal.slave).unwrap(), original, "{signal:?}");
    }
}

#[cfg(unix)]
#[test]
fn password_stdin_rejects_a_terminal() {
    use nix::{pty::openpty, sys::termios::tcgetattr};
    use std::fs::File;

    let terminal = openpty(None, None).unwrap();
    let original = tcgetattr(&terminal.slave).unwrap();
    let mut master = File::from(terminal.master);
    let mut cli = terminal::Spawned(
        Command::new(env!("CARGO_BIN_EXE_space-admin-cli"))
            .args([
                "login",
                "--email",
                "operator@example.com",
                "--password-stdin",
            ])
            .env("SPACE_API_URL", "http://127.0.0.1:1")
            .stdin(Stdio::from(terminal.slave.try_clone().unwrap()))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );

    master.write_all(b"\x04").unwrap();
    let output = cli.wait("end of input on its terminal", None);

    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("--password-stdin requires piped input")
    );
    assert_eq!(tcgetattr(&terminal.slave).unwrap(), original);
}
