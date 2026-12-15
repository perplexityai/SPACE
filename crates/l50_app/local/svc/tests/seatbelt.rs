#![cfg(all(test, target_os = "macos"))]
// Integration-test helpers are outside the functions recognized by Clippy's
// allow-*-in-tests settings; their assertions must fail the test on error.
#![allow(clippy::unwrap_used, clippy::panic)]
use pplx_space_local_client::{LocalClient, proto};
use pplx_space_unix_socket_path::UnixSocketPath;
use std::{
    fs::File, io::Write, os::unix::fs::PermissionsExt, path::Path, process::Stdio, time::Duration,
};

struct Service {
    child: tokio::process::Child,
    client: LocalClient,
    terminal: Option<File>,
}
/// A test assertion must not leave launchd jobs behind after its TempDir goes away.
struct FixtureJobs<'a>(&'a Path);
impl Drop for FixtureJobs<'_> {
    fn drop(&mut self) {
        if let Ok(files) = std::fs::read_dir(self.0.join("jobs")) {
            for file in files
                .flatten()
                .filter(|f| f.path().extension().is_some_and(|s| s == "plist"))
            {
                // SAFETY: geteuid takes no arguments.
                let domain = format!("gui/{}", unsafe { libc::geteuid() });
                let _ = std::process::Command::new("/bin/launchctl")
                    .args(["bootout", &domain])
                    .arg(file.path())
                    .output();
            }
        }
    }
}
impl Service {
    async fn start(root: &Path) -> Self {
        Self::with_bundle(root, None).await
    }
    async fn with_bundle(root: &Path, bundle: Option<&Path>) -> Self {
        Self::configured(root, bundle, None).await
    }
    async fn configured(root: &Path, bundle: Option<&Path>, grace: Option<&str>) -> Self {
        let socket = UnixSocketPath::parse(root.join("api.sock")).unwrap();
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_space-local-svc"));
        if let Some(grace) = grace {
            command.args(["--controller-grace", grace]);
        }
        let terminal = if let Some(bundle) = bundle {
            command
                .args(["--runtimes", "seatbelt,libkrun", "--libkrun-bundle"])
                .arg(bundle);
            let tty = nix::pty::openpty(None, None).unwrap();
            // OwnedFd::try_clone sets close-on-exec: only the configured slave
            // is passed to the child. The test keeps the master to type Ctrl-C.
            let master = File::from(tty.master.try_clone().unwrap());
            // Drain the PTY as a terminal emulator would; verbose service logs
            // must not block startup or shutdown behind a full terminal buffer.
            let mut output = master.try_clone().unwrap();
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut output, &mut std::io::sink());
            });
            command.stdin(Stdio::from(tty.slave.try_clone().unwrap()));
            let attach_terminal = || {
                // SAFETY: stdin is the PTY slave in this child.
                if unsafe { libc::login_tty(0) } == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            };
            // SAFETY: only terminal/descriptor syscalls and errno in the child.
            unsafe {
                command.pre_exec(attach_terminal);
            }
            Some(master)
        } else {
            command
                .arg("--parent-lifetime")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit());
            None
        };
        let mut child = command
            .arg("--socket")
            .arg(socket.as_path())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let client = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "service exited during startup"
                );
                if let Ok(client) = LocalClient::connect(&socket).await
                    && client.is_serving().await.is_ok_and(|ready| ready)
                {
                    break client;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("service did not become ready");
        Self {
            child,
            client,
            terminal,
        }
    }
    async fn stop(mut self) {
        if let Some(terminal) = &mut self.terminal {
            terminal.write_all(b"\x03").unwrap();
        } else {
            drop(self.child.stdin.take());
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(20), self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
    }
}

async fn finish(client: &LocalClient, operation: proto::SandboxOperation) -> String {
    let id = operation.sandbox_id;
    let op = operation.operation.unwrap().operation_id;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let result = client
                .api()
                .get_operation(proto::GetOperationRequest {
                    operation_id: op.clone(),
                })
                .await
                .unwrap()
                .into_inner();
            match result.state.as_str() {
                "succeeded" => break,
                "running" | "queued" => tokio::time::sleep(Duration::from_millis(20)).await,
                _ => panic!("operation failed: {result:?}"),
            }
        }
    })
    .await
    .expect("operation did not finish");
    id
}
async fn execute(
    client: &LocalClient,
    id: &str,
    code: &str,
    timeout: u64,
) -> (Vec<u8>, Vec<u8>, proto::ExecExit) {
    let mut stream = client
        .api()
        .exec(proto::ExecRequest {
            sandbox_id: id.into(),
            argv: vec![
                "python3".into(),
                "-I".into(),
                "-S".into(),
                "-c".into(),
                code.into(),
            ],
            timeout_ms: Some(timeout),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    while let Some(event) = stream.message().await.unwrap() {
        match event.event.unwrap() {
            proto::exec_event::Event::Stdout(bytes) => out.extend(bytes),
            proto::exec_event::Event::Stderr(bytes) => err.extend(bytes),
            proto::exec_event::Event::Exit(exit) => return (out, err, exit),
        }
    }
    panic!("exec ended without an exit result");
}

async fn inventory(client: &LocalClient) -> Vec<proto::Sandbox> {
    client
        .api()
        .list_sandboxes(proto::ListSandboxesRequest {})
        .await
        .unwrap()
        .into_inner()
        .sandboxes
}

// A pipe read is not a line boundary. Validate resume cursors per record and
// process identity per complete line, irrespective of how stdout was chunked.
async fn read_token(
    stream: &mut tonic::Streaming<proto::ExecEvent>,
    mut previous: Option<u64>,
) -> (Vec<u8>, u64) {
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut line = Vec::new();
        loop {
            let event = stream.message().await.unwrap().unwrap();
            let Some(proto::exec_event::Event::Stdout(bytes)) = event.event else {
                panic!("expected process token on stdout")
            };
            let cursor = event.next_output_cursor.unwrap();
            if let Some(prev) = previous {
                assert_eq!(cursor, prev + 1);
            }
            previous = Some(cursor);
            line.extend(bytes);
            assert!(line.len() <= 64);
            if line.ends_with(b"\n") {
                return (line, cursor);
            }
        }
    })
    .await
    .unwrap()
}

fn job_target(response: &proto::SandboxOperation) -> String {
    let op = &response.operation.as_ref().unwrap().operation_id;
    format!(
        "gui/{}/ai.perplexity.space.local.{}",
        nix::unistd::geteuid(),
        op.strip_prefix("op_").unwrap().replace('-', "")
    )
}

async fn detail(client: &LocalClient, id: &str, processes: bool) -> proto::Sandbox {
    client
        .api()
        .get_sandbox(proto::GetSandboxRequest {
            sandbox_id: id.into(),
            include_processes: processes,
        })
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test]
async fn unused_on_demand_supervisor_retires_without_a_controller_stop() {
    let root = tempfile::Builder::new()
        .prefix("idle-")
        .tempdir_in("/tmp")
        .unwrap();
    let socket = root.path().join("worker.sock");
    let lock = root.path().join("ownership");
    let dispatch = std::fs::OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(lock.with_extension("dispatch"))
        .unwrap();
    dispatch.try_lock_shared().unwrap();
    let mut worker = tokio::process::Command::new(env!("CARGO_BIN_EXE_space-local-svc"))
        .arg("--socket")
        .arg(&socket)
        .arg("--worker-workspace")
        .arg(root.path())
        .arg("--worker-lock")
        .arg(&lock)
        .arg("--worker-on-demand")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !socket.exists() {
            assert!(worker.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    // A request routed by a controller but not yet delivered must protect the
    // supervisor even though its local registry has no published processes.
    tokio::time::timeout(Duration::from_secs(6), worker.wait())
        .await
        .expect_err("a pending dispatch must prevent retirement");
    drop(dispatch);
    assert!(
        tokio::time::timeout(Duration::from_secs(7), worker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(socket.with_extension("idle").exists());
    assert!(socket.with_extension("clean").exists());
    assert!(!socket.exists());
}

#[tokio::test]
async fn on_demand_workspace_is_workerless_until_exec_and_retains_named_processes() {
    let root = tempfile::Builder::new()
        .prefix("ws-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let _jobs = FixtureJobs(root.path());
    let service = Service::configured(root.path(), None, Some("4s")).await;
    let create = proto::CreateSandboxRequest {
        template: "host:default".into(),
        runtime: "seatbelt".into(),
        idempotency_key: "workspace".into(),
        activation_mode: proto::ActivationMode::ExecOnDemand.into(),
        autostart: Some(false),
    };
    let mut api = service.client.api();
    let original = api
        .create_sandbox(create.clone())
        .await
        .unwrap()
        .into_inner();
    let id = finish(&service.client, original.clone()).await;
    assert_eq!(
        api.create_sandbox(create.clone())
            .await
            .unwrap()
            .into_inner()
            .operation
            .unwrap()
            .operation_id,
        original.operation.unwrap().operation_id
    );
    assert_eq!(
        api.create_sandbox(proto::CreateSandboxRequest {
            activation_mode: 0,
            ..create.clone()
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::AlreadyExists
    );
    assert_eq!(
        api.create_sandbox(proto::CreateSandboxRequest {
            autostart: Some(true),
            ..create
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    let mutation = || proto::SandboxMutationRequest {
        sandbox_id: id.clone(),
        idempotency_key: "control".into(),
    };
    assert_eq!(
        api.start_sandbox(mutation()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        api.stop_sandbox(mutation()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let attach = |name: &str| proto::ConnectExecRequest {
        sandbox_id: id.clone(),
        process_id: name.into(),
        output_cursor: Some(0),
    };
    assert_eq!(
        api.connect_exec(attach("first")).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    assert!(
        detail(&service.client, &id, false)
            .await
            .running_processes
            .is_none()
    );
    let row = detail(&service.client, &id, true).await;
    assert_eq!(row.state, "ready");
    assert_eq!(row.host_runtime_pid, None);
    assert_eq!(row.activation_mode(), proto::ActivationMode::ExecOnDemand);
    assert_eq!(row.health(), proto::SandboxHealth::NotApplicable);
    assert!(row.host_components.unwrap().components.is_empty());
    assert!(row.running_processes.unwrap().processes.is_empty());
    let jobs = || std::fs::read_dir(root.path().join("jobs")).unwrap().count();
    assert_eq!(jobs(), 0);
    let workspace = std::path::PathBuf::from(row.host_path.unwrap());
    let start = |name: &str| proto::ExecRequest {
        sandbox_id: id.clone(),
        process_id: Some(name.into()),
        argv: vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "echo {name} >> runs; while [ ! -f release ]; do /bin/sleep 0.1; done; echo {name}"
            ),
        ],
        ..Default::default()
    };
    let mut second = service.client.api();
    let (one, two) = tokio::join!(api.exec(start("first")), second.exec(start("second")));
    let streams = (one.unwrap(), two.unwrap());
    let processes = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let row = detail(&service.client, &id, true).await;
            assert_eq!(row.host_runtime_pid, None);
            let processes = row.running_processes.unwrap().processes;
            if processes.len() == 2 {
                assert_eq!(row.health, Some(proto::SandboxHealth::Healthy.into()));
                let components = row.host_components.unwrap().components;
                assert_eq!(components.len(), 1);
                assert_eq!(components[0].kind(), proto::host_component::Kind::Worker);
                assert!(components[0].host_pid.is_some());
                break processes;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(jobs(), 1);
    assert_eq!(
        (
            processes[0].process_id.as_str(),
            processes[1].process_id.as_str()
        ),
        ("first", "second")
    );
    assert_ne!(processes[0].pid, processes[1].pid);
    assert!(
        processes
            .iter()
            .all(|p| p.pid.is_some() && p.argv[0] == "/bin/sh")
    );
    // When the assigned transport cannot be queried, don't invent an idle snapshot.
    let socket = std::fs::read_dir(root.path().join("workers"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.extension().is_some_and(|e| e == "sock")
                && p.file_stem().is_some_and(|s| s.len() == 32)
        })
        .unwrap();
    let hidden = socket.with_extension("hidden");
    tokio::fs::rename(&socket, &hidden).await.unwrap();
    assert!(
        detail(&service.client, &id, true)
            .await
            .running_processes
            .is_none()
    );
    tokio::fs::rename(&hidden, &socket).await.unwrap();
    drop(streams);
    service.stop().await;
    let service = Service::configured(root.path(), None, Some("4s")).await;
    assert_eq!(
        detail(&service.client, &id, true)
            .await
            .running_processes
            .unwrap()
            .processes,
        processes
    );
    tokio::fs::write(workspace.join("release"), b"")
        .await
        .unwrap();
    for name in ["first", "second"] {
        let mut stream = service
            .client
            .api()
            .connect_exec(attach(name))
            .await
            .unwrap()
            .into_inner();
        let mut output = Vec::new();
        while let Some(event) = stream.message().await.unwrap() {
            match event.event.unwrap() {
                proto::exec_event::Event::Stdout(bytes) => output.extend(bytes),
                proto::exec_event::Event::Exit(exit) => {
                    assert_eq!(exit.outcome, Some(proto::exec_exit::Outcome::ExitCode(0)))
                }
                _ => {}
            }
        }
        assert_eq!(output, format!("{name}\n").as_bytes());
    }
    assert_eq!(
        std::fs::read_to_string(workspace.join("runs"))
            .unwrap()
            .lines()
            .count(),
        2
    );
    assert!(
        detail(&service.client, &id, true)
            .await
            .running_processes
            .unwrap()
            .processes
            .is_empty()
    );
    service.stop().await;
    // Losing the controller beyond grace ends retention, not workspace admission.
    tokio::time::timeout(Duration::from_secs(12), async {
        while !socket.with_extension("clean").exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let service = Service::start(root.path()).await;
    let row = detail(&service.client, &id, true).await;
    assert_eq!(row.state, "ready");
    assert!(row.running_processes.unwrap().processes.is_empty());
    assert_eq!(
        service
            .client
            .api()
            .connect_exec(attach("first"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    assert_eq!(jobs(), 0);
    assert_eq!(
        execute(
            &service.client,
            &id,
            "print(len(open('runs').readlines()))",
            5000
        )
        .await
        .0,
        b"2\n"
    );
    let deleted = service
        .client
        .api()
        .delete_sandbox(mutation())
        .await
        .unwrap()
        .into_inner();
    finish(&service.client, deleted).await;
    service.stop().await;
}

// Read the launchd PID, not the last state recorded in SQLite.
fn job_pid(target: &str) -> Option<u32> {
    let out = std::process::Command::new("/bin/launchctl")
        .args(["print", target])
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("\tpid = ").and_then(|s| s.parse().ok()))
}

// Independent host observation: match the bundle executable and its launchd
// parent, without using the production libproc discovery code.
fn vm_pid(target: &str, bundle: &Path) -> u32 {
    let parent = job_pid(target).unwrap().to_string();
    let out = std::process::Command::new("/bin/ps")
        .args(["-axww", "-o", "pid=,ppid=,comm="])
        .output()
        .unwrap();
    assert!(out.status.success());
    let executable = bundle.join("space-libkrun-vm").canonicalize().unwrap();
    let listing = String::from_utf8(out.stdout).unwrap();
    let matches: Vec<u32> = listing
        .lines()
        .filter_map(|line| {
            let (pid, rest) = line.trim_start().split_once(char::is_whitespace)?;
            let (ppid, path) = rest.trim_start().split_once(char::is_whitespace)?;
            (ppid == parent && Path::new(path.trim_start()).canonicalize().ok()? == executable)
                .then(|| pid.parse().unwrap())
        })
        .collect();
    let [vm] = matches.as_slice() else {
        panic!("expected one VM host under launchd job PID {parent}, found {matches:?}");
    };
    *vm
}

#[tokio::test]
async fn detached_workers_reclaim_before_deadline_or_stop_without_controller() {
    let root = tempfile::Builder::new()
        .prefix("space-grace-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let _jobs = FixtureJobs(root.path());
    let bundle = std::env::var_os("SPACE_TEST_LIBKRUN_BUNDLE").map(std::path::PathBuf::from);
    let mut service = Service::configured(root.path(), bundle.as_deref(), Some("4s")).await;
    let mut ids = Vec::new();
    for (runtime, template) in [("seatbelt", "host:default"), ("libkrun", "linux:local")] {
        if runtime == "libkrun" && bundle.is_none() {
            continue;
        }
        let response = service
            .client
            .api()
            .create_sandbox(proto::CreateSandboxRequest {
                runtime: runtime.into(),
                template: template.into(),
                idempotency_key: format!("create-{runtime}"),
                activation_mode: 0,
                autostart: Some(true),
            })
            .await
            .unwrap()
            .into_inner();
        let generation = response
            .operation
            .as_ref()
            .unwrap()
            .operation_id
            .strip_prefix("op_")
            .unwrap()
            .to_owned();
        let label = job_target(&response);
        let id = finish(&service.client, response).await;
        let (_, _, exit) = execute(
            &service.client,
            &id,
            "open('saved','w').write('preserved')",
            5000,
        )
        .await;
        assert_eq!(exit.outcome, Some(proto::exec_exit::Outcome::ExitCode(0)));
        ids.push((id, generation, job_pid(&label).unwrap(), label));
    }
    service.child.kill().await.unwrap();
    drop(service);
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A new setting only applies to future activations. Keep these two alive
    // beyond their original deadline, then test a second, uninterrupted outage.
    let service = Service::configured(root.path(), bundle.as_deref(), Some("10m")).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    for (id, _, pid, target) in &ids {
        assert_eq!(job_pid(target), Some(*pid));
        assert_eq!(
            execute(&service.client, id, "print(open('saved').read())", 5000)
                .await
                .0,
            b"preserved\n"
        );
    }
    let mut active = service
        .client
        .api()
        .exec(proto::ExecRequest {
            sandbox_id: ids[0].0.clone(),
            process_id: Some("grace-drain".into()),
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "echo $$; exec /bin/sleep 29".into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let Some(proto::exec_event::Event::Stdout(pid)) =
        active.message().await.unwrap().unwrap().event
    else {
        panic!("missing process PID")
    };
    let pid = std::str::from_utf8(&pid)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    service.stop().await;
    drop(active);
    // No controller exists here to issue a stop, clean a disk, or fake a result.
    tokio::time::timeout(Duration::from_secs(16), async {
        while ids.iter().any(|(_, _, _, label)| job_pid(label).is_some()) {
            tokio::time::sleep(Duration::from_millis(70)).await;
        }
    })
    .await
    .expect("workers outlived their grace and shutdown budget");
    // SAFETY: signal zero checks this captured fixture PID without signaling it.
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
    for (id, generation, _, _) in &ids {
        let receipt = std::fs::read_to_string(
            root.path()
                .join("workers")
                .join(format!("{}.clean", generation.replace('-', ""))),
        )
        .unwrap();
        assert_eq!(
            receipt,
            format!("v1 {generation} controller_grace_expired\n")
        );
        let lock = File::open(root.path().join("locks").join(id)).unwrap();
        lock.try_lock()
            .expect("runtime still holds its activation lock");
    }
    let service = Service::with_bundle(root.path(), bundle.as_deref()).await;
    let rows = inventory(&service.client).await;
    assert_eq!(rows.len(), ids.len());
    assert!(
        rows.iter()
            .all(|r| r.state == "stopped" && r.host_runtime_pid.is_none())
    );
    assert!(
        std::fs::read_dir(root.path().join("jobs"))
            .unwrap()
            .next()
            .is_none()
    );
    for (id, _, _, _) in &ids {
        let op = |k: &str| proto::SandboxMutationRequest {
            sandbox_id: id.clone(),
            idempotency_key: format!("{k}-{id}"),
        };
        finish(
            &service.client,
            service
                .client
                .api()
                .start_sandbox(op("again"))
                .await
                .unwrap()
                .into_inner(),
        )
        .await;
        assert_eq!(
            execute(&service.client, id, "print(open('saved').read())", 5000)
                .await
                .0,
            b"preserved\n"
        );
        finish(
            &service.client,
            service
                .client
                .api()
                .delete_sandbox(op("remove"))
                .await
                .unwrap()
                .into_inner(),
        )
        .await;
    }
    service.stop().await;
}

#[tokio::test]
async fn mixed_runtime_private_disk_lifecycle() {
    let Some(bundle) = std::env::var_os("SPACE_TEST_LIBKRUN_BUNDLE") else {
        return;
    };
    let root = tempfile::Builder::new()
        .prefix("space-vm-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let marker = root.path().join("host-only");
    std::fs::write(&marker, b"host file").unwrap();
    let _jobs = FixtureJobs(root.path());
    let service = Service::with_bundle(root.path(), Some(bundle.as_ref())).await;
    let client = &service.client;
    assert!(inventory(client).await.is_empty());
    let reports = client
        .api()
        .list_runtimes(proto::ListRuntimesRequest {})
        .await
        .unwrap()
        .into_inner()
        .runtimes;
    assert_eq!(reports.len(), 2);
    for (report, (name, isolation)) in reports
        .iter()
        .zip([("seatbelt", "host_process"), ("libkrun", "hardware_vm")])
    {
        assert_eq!(report.runtime, name);
        assert_eq!(report.isolation_class, isolation);
        assert_eq!(
            report.status,
            proto::RuntimeStatus::Ready as i32,
            "{report:?}"
        );
    }
    let id = finish(
        client,
        client
            .api()
            .create_sandbox(proto::CreateSandboxRequest {
                autostart: Some(false),
                runtime: "libkrun".into(),
                template: "linux:local".into(),
                idempotency_key: "vm-lifecycle".into(),
                activation_mode: 0,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let row = |state: &str, host_runtime_pid| proto::Sandbox {
        sandbox_id: id.clone(),
        runtime: "libkrun".into(),
        state: state.into(),
        host_path: None,
        host_runtime_pid,
        activation_mode: proto::ActivationMode::ExplicitStart.into(),
        running_processes: None,
        health: Some(
            if state == "running" {
                proto::SandboxHealth::Healthy
            } else {
                proto::SandboxHealth::NotApplicable
            }
            .into(),
        ),
        host_components: None,
    };
    let host_id = finish(
        client,
        client
            .api()
            .create_sandbox(proto::CreateSandboxRequest {
                autostart: Some(false),
                runtime: "seatbelt".into(),
                template: "host:default".into(),
                idempotency_key: "host-lifecycle".into(),
                activation_mode: 0,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(
        inventory(client)
            .await
            .iter()
            .all(|s| s.state == "created" && s.host_runtime_pid.is_none())
    );
    assert_eq!(
        std::fs::read_dir(root.path().join("jobs")).unwrap().count(),
        0
    );
    assert!(
        root.path()
            .join("workspaces")
            .join(&id)
            .join("rootfs.ext4")
            .is_file()
    );
    service.stop().await;
    let service = Service::with_bundle(root.path(), Some(bundle.as_ref())).await;
    let client = &service.client;
    let mut targets = Vec::new();
    for sandbox_id in [&host_id, &id] {
        assert_eq!(
            client
                .api()
                .exec(proto::ExecRequest {
                    sandbox_id: sandbox_id.clone(),
                    argv: vec!["true".into()],
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let started = client
            .api()
            .start_sandbox(proto::SandboxMutationRequest {
                sandbox_id: sandbox_id.clone(),
                idempotency_key: format!("first-start-{sandbox_id}"),
            })
            .await
            .unwrap()
            .into_inner();
        targets.push(job_target(&started));
        finish(client, started).await;
    }
    let host = proto::Sandbox {
        sandbox_id: host_id.clone(),
        runtime: "seatbelt".into(),
        state: "running".into(),
        host_path: None,
        host_runtime_pid: Some(job_pid(&targets[0]).unwrap()),
        activation_mode: proto::ActivationMode::ExplicitStart.into(),
        running_processes: None,
        health: Some(proto::SandboxHealth::Healthy.into()),
        host_components: None,
    };
    let vm = vm_pid(&targets[1], bundle.as_ref());
    assert_eq!(
        inventory(client).await,
        [row("running", Some(vm)), host.clone()]
    );
    let instances = root.path().canonicalize().unwrap().join("workspaces");
    for (sandbox_id, expected) in [
        (&host_id, instances.join(&host_id)),
        (&id, instances.join(&id).join("rootfs.ext4")),
    ] {
        let detail = client
            .api()
            .get_sandbox(proto::GetSandboxRequest {
                sandbox_id: sandbox_id.clone(),
                include_processes: false,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            detail.host_path.as_deref().map(Path::new),
            Some(expected.as_path())
        );
        assert_eq!(
            detail.host_runtime_pid,
            if sandbox_id == &id {
                Some(vm)
            } else {
                host.host_runtime_pid
            }
        );
    }
    let host_os = "import os; print(os.uname().sysname)";
    assert_eq!(
        execute(client, &host_id, host_os, 5000).await.0,
        b"Darwin\n"
    );
    let code = format!(
        r#"import os, platform, pathlib, socket
assert platform.system() == 'Linux' and platform.machine() == 'aarch64' and os.getuid() == 2000
assert not os.path.exists({:?})
interfaces = os.listdir('/sys/class/net')
assert not any(os.path.exists('/sys/class/net/' + name + '/device') for name in interfaces), interfaces
assert len(open('/proc/net/route').read().splitlines()) == 1, (interfaces, open('/proc/net/route').read())
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.settimeout(1)
assert s.connect_ex(('192.0.2.1',443)) != 0
pathlib.Path('persistent').write_text('on disk')
print(os.getcwd())"#,
        marker.to_str().unwrap()
    );
    let (stdout, stderr, exit) = execute(client, &id, &code, 5000).await;
    assert_eq!(
        exit.outcome,
        Some(proto::exec_exit::Outcome::ExitCode(0)),
        "{}",
        String::from_utf8_lossy(&stderr)
    );
    assert_eq!(stdout, b"/workspace\n");
    let mut service = service;
    for round in 0..3 {
        let boot = execute(
            &service.client,
            &id,
            "print(open('/proc/sys/kernel/random/boot_id').read().strip())",
            5000,
        )
        .await
        .0;
        let mut starts = Vec::new();
        for sandbox_id in [&host_id, &id] {
            let process_id = format!("continuity-{round}-{sandbox_id}");
            let code = format!(
                "import os,time,pathlib,secrets,sys\ntoken=str(os.getpid())+':'+secrets.token_hex(10)\nprint(token,flush=True)\nwhile not pathlib.Path('release-{round}').exists(): time.sleep(.03)\nprint(token,flush=True)\nsys.exit(23)"
            );
            let mut stream = service
                .client
                .api()
                .exec(proto::ExecRequest {
                    sandbox_id: sandbox_id.clone(),
                    process_id: Some(process_id.clone()),
                    argv: vec!["python3".into(), "-c".into(), code],
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let (token, cursor) = read_token(&mut stream, None).await;
            starts.push((sandbox_id, process_id, cursor, token, stream));
        }
        match round {
            0 => service.stop().await, // actual Ctrl+C delivered through a PTY
            1 => {
                assert_eq!(
                    // SAFETY: this PID is the still-owned fixture controller.
                    unsafe { libc::kill(service.child.id().unwrap() as i32, libc::SIGTERM) },
                    0
                );
                assert!(
                    tokio::time::timeout(Duration::from_secs(10), service.child.wait())
                        .await
                        .unwrap()
                        .unwrap()
                        .success()
                );
                drop(service);
            }
            _ => {
                service.child.kill().await.unwrap();
                drop(service);
            }
        }
        service = Service::with_bundle(root.path(), Some(bundle.as_ref())).await;
        assert_eq!(
            execute(
                &service.client,
                &id,
                "print(open('/proc/sys/kernel/random/boot_id').read().strip())",
                5000
            )
            .await
            .0,
            boot
        );
        for (sandbox_id, process_id, cursor, token, old_stream) in starts {
            drop(old_stream);
            let mut stream = service
                .client
                .api()
                .connect_exec(proto::ConnectExecRequest {
                    sandbox_id: sandbox_id.clone(),
                    process_id,
                    output_cursor: Some(cursor),
                })
                .await
                .unwrap()
                .into_inner();
            execute(
                &service.client,
                sandbox_id,
                &format!("open('release-{round}','w').close()"),
                5000,
            )
            .await;
            let (resumed, _) = read_token(&mut stream, Some(cursor)).await;
            assert_eq!(resumed, token);
            let exit = stream.message().await.unwrap().unwrap();
            assert!(matches!(
                exit.event,
                Some(proto::exec_event::Event::Exit(proto::ExecExit {
                    outcome: Some(proto::exec_exit::Outcome::ExitCode(23)),
                    ..
                }))
            ));
            assert!(stream.message().await.unwrap().is_none());
        }
    }
    let client = &service.client;
    assert_eq!(
        inventory(client).await,
        [row("running", Some(vm)), host.clone()]
    );
    assert_eq!(
        execute(client, &id, "print(open('persistent').read())", 5000)
            .await
            .0,
        b"on disk\n"
    );
    let mutation = |key: &str| proto::SandboxMutationRequest {
        sandbox_id: id.clone(),
        idempotency_key: key.into(),
    };
    finish(
        client,
        client
            .api()
            .stop_sandbox(mutation("stop-vm"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(
        root.path()
            .join("workspaces")
            .join(&id)
            .join("rootfs.ext4")
            .is_file()
    );
    service.stop().await;
    let service = Service::with_bundle(root.path(), Some(bundle.as_ref())).await;
    let client = &service.client;
    assert_eq!(
        inventory(client).await,
        [row("stopped", None), host.clone()]
    );
    let started = client
        .api()
        .start_sandbox(mutation("start-vm"))
        .await
        .unwrap()
        .into_inner();
    let new_target = job_target(&started);
    finish(client, started).await;
    let new_vm = vm_pid(&new_target, bundle.as_ref());
    assert_eq!(
        inventory(client).await,
        [row("running", Some(new_vm)), host.clone()]
    );
    assert_eq!(
        execute(client, &id, "print(open('persistent').read())", 5000)
            .await
            .0,
        b"on disk\n"
    );
    let (_, _, timeout) = execute(client, &id, "import time; time.sleep(30)", 300).await;
    assert!(matches!(
        timeout.outcome,
        Some(proto::exec_exit::Outcome::TimedOut(_))
    ));
    finish(
        client,
        client
            .api()
            .delete_sandbox(mutation("delete-vm"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(!root.path().join("workspaces").join(&id).exists());
    assert_eq!(inventory(client).await, [host]);
    assert_eq!(
        execute(client, &host_id, host_os, 5000).await.0,
        b"Darwin\n"
    );
    finish(
        client,
        client
            .api()
            .delete_sandbox(proto::SandboxMutationRequest {
                sandbox_id: host_id,
                idempotency_key: "delete-host".into(),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(inventory(client).await.is_empty());
    service.stop().await;
}

#[tokio::test]
async fn missing_worker_is_failed_not_respawned_on_controller_restart() {
    let root = tempfile::Builder::new()
        .prefix("space-missing-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let _jobs = FixtureJobs(root.path());
    let service = Service::start(root.path()).await;
    let id = finish(
        &service.client,
        service
            .client
            .api()
            .create_sandbox(proto::CreateSandboxRequest {
                runtime: "seatbelt".into(),
                template: "host:default".into(),
                idempotency_key: "one".into(),
                activation_mode: 0,
                autostart: Some(true),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    service.stop().await;
    let mut plists = std::fs::read_dir(root.path().join("jobs")).unwrap();
    let plist = plists.next().unwrap().unwrap().path();
    assert!(plists.next().is_none());
    let domain = format!("gui/{}", nix::unistd::geteuid());
    assert!(
        std::process::Command::new("/bin/launchctl")
            .args(["bootout", &domain])
            .arg(&plist)
            .status()
            .unwrap()
            .success()
    );
    let service = Service::start(root.path()).await;
    let rows = inventory(&service.client).await;
    assert_eq!(rows[0].state, "failed");
    assert_eq!(rows[0].host_runtime_pid, None);
    assert_eq!(
        std::fs::read_dir(root.path().join("jobs")).unwrap().count(),
        1,
        "recovery allocated a replacement"
    );
    let op = |key: &str| proto::SandboxMutationRequest {
        sandbox_id: id.clone(),
        idempotency_key: key.into(),
    };
    finish(
        &service.client,
        service
            .client
            .api()
            .start_sandbox(op("recover"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(!plist.exists());
    assert_eq!(
        execute(&service.client, &id, "print('new activation')", 5000)
            .await
            .0,
        b"new activation\n"
    );
    finish(
        &service.client,
        service
            .client
            .api()
            .delete_sandbox(op("cleanup"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(
        std::fs::read_dir(root.path().join("jobs"))
            .unwrap()
            .next()
            .is_none()
    );
    service.stop().await;
}

#[tokio::test]
async fn lifecycle_exec_confinement_and_recovery_use_the_real_worker() {
    let root = tempfile::Builder::new()
        .prefix("space-seatbelt-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let _jobs = FixtureJobs(root.path());
    let service = Service::start(root.path()).await;
    let runtime = service
        .client
        .api()
        .list_runtimes(proto::ListRuntimesRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        runtime.runtimes[0].status,
        proto::RuntimeStatus::Ready as i32,
        "{runtime:?}"
    );
    let create = proto::CreateSandboxRequest {
        autostart: None,
        template: "host:default".into(),
        runtime: "seatbelt".into(),
        idempotency_key: "thread-one".into(),
        activation_mode: 0,
    };
    let original = service
        .client
        .api()
        .create_sandbox(create.clone())
        .await
        .unwrap()
        .into_inner();
    let id = finish(&service.client, original.clone()).await;
    let replay = service
        .client
        .api()
        .create_sandbox(create.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        original.operation.unwrap().operation_id,
        replay.operation.unwrap().operation_id
    );

    let (out, err, exit) = execute(
        &service.client,
        &id,
        "open('note','w').write('persistent'); print(6*7)",
        10_000,
    )
    .await;
    assert_eq!(
        exit.outcome,
        Some(proto::exec_exit::Outcome::ExitCode(0)),
        "{err:?}"
    );
    assert_eq!(out, b"42\n");
    let outside = root.path().join("secret");
    std::fs::write(&outside, b"private sentinel").unwrap();
    let code = format!(
        "import os,socket\nfor action in [lambda: open({:?}).read(), lambda: open({:?},'w'), lambda: socket.create_connection(('127.0.0.1',9),timeout=1)]:\n try: action()\n except PermissionError: print('blocked')\n else: raise RuntimeError('policy escaped')\nassert 'SSH_AUTH_SOCK' not in os.environ\n",
        outside.to_str().unwrap(),
        outside.to_str().unwrap()
    );
    let (out, err, exit) = execute(&service.client, &id, &code, 10_000).await;
    assert_eq!(
        exit.outcome,
        Some(proto::exec_exit::Outcome::ExitCode(0)),
        "{}",
        String::from_utf8_lossy(&err)
    );
    assert_eq!(out, b"blocked\nblocked\nblocked\n");
    assert_eq!(std::fs::read(outside).unwrap(), b"private sentinel");
    let (out, _, exit) = execute(&service.client, &id, "print('x'*100000)", 10_000).await;
    assert_eq!(out.len(), 32 * 1024);
    assert!(exit.output_truncated);
    let (_, _, exit) = execute(&service.client, &id, "import time; time.sleep(60)", 100).await;
    assert!(matches!(
        exit.outcome,
        Some(proto::exec_exit::Outcome::TimedOut(_))
    ));

    // Bounded stdin and disconnect cancellation cross the actual gRPC seam.
    let mut stream = service
        .client
        .api()
        .exec(proto::ExecRequest {
            sandbox_id: id.clone(),
            argv: vec!["/bin/cat".into()],
            stdin: b"input through SDK".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut echoed = Vec::new();
    while let Some(event) = stream.message().await.unwrap() {
        match event.event.unwrap() {
            proto::exec_event::Event::Stdout(data) => echoed.extend(data),
            proto::exec_event::Event::Exit(exit) => {
                assert_eq!(exit.outcome, Some(proto::exec_exit::Outcome::ExitCode(0)))
            }
            _ => {}
        }
    }
    assert_eq!(echoed, b"input through SDK");
    let workspace = root.path().join("workspaces").join(&id);
    let marker = workspace.join("child.pid");
    for cancel in [false, true] {
        let code = if cancel {
            "sleep 60 & echo $! > child.pid; echo ready; wait"
        } else {
            "sleep 60 & echo $! > child.pid; echo ready"
        };
        let mut stream = service
            .client
            .api()
            .exec(proto::ExecRequest {
                sandbox_id: id.clone(),
                argv: vec!["/bin/sh".into(), "-c".into(), code.into()],
                timeout_ms: Some(30_000),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(matches!(
            stream.message().await.unwrap().unwrap().event,
            Some(proto::exec_event::Event::Stdout(_))
        ));
        let pid: i32 = std::fs::read_to_string(&marker)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        if !cancel {
            while stream.message().await.unwrap().is_some() {}
        }
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            // SAFETY: signal zero only probes the child PID and does not change it.
            while unsafe { libc::kill(pid, 0) } == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("command descendant survived exit/cancellation");
    }

    let stop = proto::SandboxMutationRequest {
        sandbox_id: id.clone(),
        idempotency_key: "stop-one".into(),
    };
    finish(
        &service.client,
        service
            .client
            .api()
            .stop_sandbox(stop)
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(
        service
            .client
            .api()
            .exec(proto::ExecRequest {
                sandbox_id: id.clone(),
                argv: vec!["/usr/bin/true".into()],
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    finish(
        &service.client,
        service
            .client
            .api()
            .start_sandbox(proto::SandboxMutationRequest {
                sandbox_id: id.clone(),
                idempotency_key: "start-one".into(),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    // The independent worker retains the workspace after abrupt controller death.
    let mut stream = service
        .client
        .api()
        .exec(proto::ExecRequest {
            sandbox_id: id.clone(),
            argv: vec!["/bin/sh".into(), "-c".into(), "echo ready; sleep 60".into()],
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        stream.message().await.unwrap().unwrap().event,
        Some(proto::exec_event::Event::Stdout(_))
    ));
    let mut service = service;
    service.child.kill().await.unwrap();
    drop(stream);
    let service = Service::start(root.path()).await;
    let (out, _, exit) = execute(&service.client, &id, "print(open('note').read())", 10_000).await;
    assert_eq!(exit.outcome, Some(proto::exec_exit::Outcome::ExitCode(0)));
    assert_eq!(out, b"persistent\n");
    let delete = proto::SandboxMutationRequest {
        sandbox_id: id.clone(),
        idempotency_key: "delete-one".into(),
    };
    finish(
        &service.client,
        service
            .client
            .api()
            .delete_sandbox(delete.clone())
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    finish(
        &service.client,
        service
            .client
            .api()
            .delete_sandbox(delete)
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(!root.path().join("workspaces").join(&id).exists());
    assert_eq!(
        service
            .client
            .api()
            .get_sandbox(proto::GetSandboxRequest {
                sandbox_id: id,
                include_processes: false
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    service.stop().await;
}
