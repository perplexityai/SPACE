use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::time::Duration;

use futures_util::StreamExt;
use pplx_space_guest_process::{EnvMap, GuestUserName};
use pplx_space_spaced_guest_execution::{
    ExecutionService, ExecutionServiceConfig, WorkerExecutable,
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    SendInputRequest, StartRequest, StatRequest, WriteBatchEntry, WriteBatchRequest, WriteOpen,
    WriteRequest, filesystem_client::FilesystemClient, filesystem_server::Filesystem,
    process_event::Event, process_exit::Outcome, process_server::Process,
    write_request::Message as WriteMessage,
};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Server};

type ServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

async fn host(
    executable: WorkerExecutable,
) -> (
    ExecutionService,
    FilesystemClient<Channel>,
    CancellationToken,
    ServerTask,
) {
    let shutdown = CancellationToken::new();
    let service = ExecutionService::with_config(
        shutdown.clone(),
        ExecutionServiceConfig {
            default_operation_user: GuestUserName::parse("nobody").expect("account name"),
            worker_executable: Some(executable),
            ..Default::default()
        },
    )
    .expect("execution service");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener");
    let address = listener.local_addr().expect("listener address");
    let grpc = service.filesystem_grpc_service();
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(grpc)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.cancelled_owned(),
            )
            .await
    });
    let client = FilesystemClient::connect(format!("http://{address}"))
        .await
        .expect("connect host");
    (service, client, shutdown, server)
}

async fn stop(service: ExecutionService, shutdown: CancellationToken, server: ServerTask) {
    service.close();
    let error = service
        .filesystem_service()
        .stat_info(tonic::Request::new(StatRequest {
            resolve: false,
            path: "/".into(),
            user: None,
        }))
        .await
        .expect_err("closed identity service must reject new work");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    tokio::time::timeout(Duration::from_secs(3), service.drain())
        .await
        .expect("drain reaps workers promptly")
        .expect("cleanup complete");
    service.drain().await.expect("repeated drain");
    assert!(!shutdown.is_cancelled(), "drain must not cancel the host");
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("server stops")
        .expect("server task")
        .expect("server result");
    assert!(
        children().is_empty(),
        "drain must reap owned worker processes"
    );
}

fn children() -> Vec<u32> {
    let mut children = Vec::new();
    for task in std::fs::read_dir("/proc/self/task").expect("tasks") {
        let path = task.expect("task").path().join("children");
        if let Ok(value) = std::fs::read_to_string(path) {
            children.extend(
                value
                    .split_whitespace()
                    .map(|pid| pid.parse::<u32>().expect("pid")),
            );
        }
    }
    children.sort_unstable();
    children.dedup();
    children
}

/// Adopts orphaned descendants as their subreaper. Releasing it, or dropping
/// it during a failing case's unwind, kills and reaps every child and restores
/// the prior subreaper setting, so no adopted process outlives the case.
struct Adopted {
    previous: Option<bool>,
}

/// Each reaped child's outcome, and whether the prior subreaper setting was
/// restored.
type Released = (
    Vec<nix::Result<nix::sys::wait::WaitStatus>>,
    nix::Result<()>,
);

impl Adopted {
    fn adopt() -> Self {
        let previous = nix::sys::prctl::get_child_subreaper().expect("subreaper setting");
        nix::sys::prctl::set_child_subreaper(true).expect("socket holder subreaper");
        Self {
            previous: Some(previous),
        }
    }

    /// Kills and reaps the remaining children and restores the prior setting.
    fn release(mut self) -> Released {
        self.clean_up()
    }

    fn clean_up(&mut self) -> Released {
        let reaped = children()
            .into_iter()
            .map(|pid| {
                let pid = nix::unistd::Pid::from_raw(i32::try_from(pid).expect("child pid"));
                nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL)?;
                nix::sys::wait::waitpid(pid, None)
            })
            .collect();
        let restored = self
            .previous
            .take()
            .map_or(Ok(()), nix::sys::prctl::set_child_subreaper);
        (reaped, restored)
    }
}

impl Drop for Adopted {
    fn drop(&mut self) {
        if self.previous.is_some() {
            let _ = self.clean_up();
        }
    }
}

async fn confined_tree(root: &std::path::Path, executable: WorkerExecutable) {
    use pplx_space_spaced_guest_execution::{
        AttachedProgram, Confinement, ConfinementLevel, ConfinementMode, ConfinementState,
        CreateExecutionServiceError, LandlockPolicy,
    };
    use pplx_space_spaced_guest_protocol::proto::bridge_guest::ReadRequest;

    let allowed = root.join("allowed");
    let denied = root.join("denied");
    let existing = root.join("existing");
    std::fs::create_dir(&existing).unwrap();
    std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o777)).unwrap();
    let exact = existing.join("exact");
    let linked = root.join("linked");
    std::os::unix::fs::symlink(&existing, &linked).unwrap();
    std::fs::write(&exact, b"original").unwrap();
    let owner = std::fs::metadata(root).unwrap();
    std::os::unix::fs::chown(&exact, Some(owner.uid()), Some(owner.gid())).unwrap();
    let readable = root.join("readable");
    std::fs::write(&readable, b"public\n").unwrap();
    std::fs::set_permissions(&readable, std::fs::Permissions::from_mode(0o666)).unwrap();
    std::fs::create_dir(&allowed).unwrap();
    std::fs::set_permissions(&allowed, std::fs::Permissions::from_mode(0o777)).unwrap();
    std::fs::write(&denied, b"private\n").unwrap();
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o666)).unwrap();
    std::os::unix::fs::symlink(&denied, allowed.join("alias")).unwrap();
    std::os::unix::fs::symlink(root, allowed.join("outside")).unwrap();
    // A distinct inode even if sh and true are applets of one binary.
    std::fs::copy("/bin/true", allowed.join("other")).unwrap();
    let tools = root.join("tools");
    std::fs::create_dir(&tools).unwrap();
    let tool = tools.join("tool");
    std::fs::copy("/bin/true", &tool).unwrap();
    let outside_tool = tools.join("outside");
    std::os::unix::fs::symlink(allowed.join("other"), &outside_tool).unwrap();
    let mut limits = Confinement {
        landlock: LandlockPolicy::Required,
        read_only: ["/bin/sh", "/lib", "/lib64", "/usr/lib"]
            .into_iter()
            .map(std::path::PathBuf::from)
            .filter(|path| path.exists())
            .chain([readable.clone(), tools.clone()])
            .collect(),
        read_write: vec![allowed.clone(), exact.clone(), linked.join("exact")],
        execute_roots: vec![tools.clone()],
        // The ELF interpreter also needs execute permission.
        execute: [
            "/bin/sh",
            "/lib/ld-linux-aarch64.so.1",
            "/lib64/ld-linux-x86-64.so.2",
            "/lib/ld-musl-aarch64.so.1",
            "/lib/ld-musl-x86_64.so.1",
        ]
        .into_iter()
        .map(std::path::PathBuf::from)
        .filter(|path| path.exists())
        .collect(),
    };
    let fixed_config = |profile| ExecutionServiceConfig {
        default_operation_user: GuestUserName::parse("nobody").unwrap(),
        worker_executable: Some(executable.clone()),
        confinement: ConfinementMode::Fixed(profile),
        ..Default::default()
    };
    let expected = match ExecutionService::with_config(
        CancellationToken::new(),
        fixed_config(limits.clone()),
    ) {
        Ok(strict) => {
            strict.close();
            strict.drain().await.unwrap();
            ConfinementLevel::Landlock
        }
        Err(CreateExecutionServiceError::Confinement(error))
            if error.kind() == std::io::ErrorKind::Unsupported =>
        {
            ConfinementLevel::RpcOnly
        }
        Err(CreateExecutionServiceError::Confinement(error))
            if error.raw_os_error() == Some(nix::libc::EPERM) =>
        {
            limits.landlock = LandlockPolicy::BestEffort;
            assert!(
                matches!(ExecutionService::with_config(CancellationToken::new(), fixed_config(limits)),
                Err(CreateExecutionServiceError::Confinement(err)) if err.raw_os_error() == Some(nix::libc::EPERM))
            );
            return;
        }
        Err(error) => panic!("confined service: {error}"),
    };
    limits.landlock = LandlockPolicy::BestEffort;
    let alias = root.join("tool-alias");
    std::os::unix::fs::symlink(&tools, &alias).unwrap();
    for exact in [true, false] {
        let mut profile = limits.clone();
        if exact {
            profile.execute.push(tools.clone());
        } else {
            profile.execute_roots.push(alias.clone());
        }
        assert!(matches!(
            ExecutionService::with_config(CancellationToken::new(), fixed_config(profile)),
            Err(CreateExecutionServiceError::Confinement(_))
        ));
    }
    let mut invalid = limits.clone();
    invalid.read_only.push(root.join("missing"));
    assert!(matches!(
        ExecutionService::with_config(CancellationToken::new(), fixed_config(invalid)),
        Err(CreateExecutionServiceError::Confinement(error)) if error.kind() == std::io::ErrorKind::NotFound
    ));
    use pplx_space_spaced_guest_protocol::proto::operations::{
        ConfinementProfile, LaunchConfinement,
    };
    let wire = |profile: &Confinement| {
        let paths =
            |paths: &[std::path::PathBuf]| paths.iter().map(|p| p.display().to_string()).collect();
        ConfinementProfile {
            read_only: paths(&profile.read_only),
            read_write: paths(&profile.read_write),
            execute: paths(&profile.execute),
            execute_roots: paths(&profile.execute_roots),
            allow_rpc_only: true,
        }
    };
    let other = "unconfigured-account";
    let check_files = async |service: &ExecutionService| {
        let files = service.filesystem_service();
        let stat = files
            .stat_info(tonic::Request::new(StatRequest {
                resolve: false,
                path: denied.display().to_string(),
                user: None,
            }))
            .await;
        assert_eq!(stat.unwrap_err().code(), tonic::Code::PermissionDenied);
        let write = |path: &std::path::Path, key: &str| {
            tonic::Request::new(WriteBatchRequest {
                entries: vec![WriteBatchEntry {
                    path: path.display().to_string(),
                    data: b"granted\n".to_vec(),
                    append: true,
                }],
                idempotency_key: Some(key.into()),
                user: None,
            })
        };
        // A writable file alone cannot authorize publishing a sibling over it.
        let mut replace = write(&exact, "exact");
        replace.get_mut().entries[0].append = false;
        let result = files.write_batch(replace).await;
        if expected == ConfinementLevel::RpcOnly {
            assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
            assert_eq!(std::fs::read(&exact).unwrap(), b"original");
        } else {
            result.unwrap();
            // A parents-enabled batch retries mkdir for every candidate, even
            // when only the other entry has a missing directory.
            let mkdir = |path: &std::path::Path, parents| {
                files.mkdir(tonic::Request::new(
                    pplx_space_spaced_guest_protocol::proto::bridge_guest::MkdirRequest {
                        path: path.display().to_string(),
                        parents,
                        exist_ok: true,
                        user: None,
                    },
                ))
            };
            for parents in [true, false] {
                mkdir(root, parents).await.unwrap();
                mkdir(&existing, parents).await.unwrap();
                mkdir(&linked, parents).await.unwrap();
            }
            let removal = files
                .remove(tonic::Request::new(
                    pplx_space_spaced_guest_protocol::proto::bridge_guest::RemoveRequest {
                        path: allowed.display().to_string(),
                        recursive: true,
                        ..Default::default()
                    },
                ))
                .await;
            assert_eq!(removal.unwrap_err().code(), tonic::Code::PermissionDenied);
            assert!(
                allowed.join("other").exists(),
                "reject before walking the tree"
            );
            for parent in [root, &existing] {
                assert_eq!(
                    mkdir(&parent.join("sibling"), true)
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::PermissionDenied
                );
            }
            let missing = allowed.join("missing");
            mkdir(&missing, true).await.unwrap();
            assert!(missing.is_dir());
            std::fs::remove_dir(missing).unwrap();
        }
        // Refuse an override before account lookup or reserving a retry key.
        let input = allowed.join("input");
        let mut batch = write(&input, "partial");
        batch
            .get_mut()
            .entries
            .extend(write(&denied, "ignored").into_inner().entries);
        assert_eq!(
            files.write_batch(batch).await.unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert!(
            !input.exists(),
            "check the entire batch before its first write"
        );
        let mut override_write = write(&input, "ok");
        override_write.get_mut().user = Some(other.into());
        assert_eq!(
            files.write_batch(override_write).await.unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        files.write_batch(write(&input, "default")).await.unwrap();
        let mut granted = write(&input, "ok");
        granted.get_mut().user = Some("nobody".into());
        files.write_batch(granted).await.unwrap();
        let mut overwrite = write(&input, "overwrite");
        overwrite.get_mut().entries[0].append = false;
        files.write_batch(overwrite).await.unwrap();
        let mut contents = files
            .read(tonic::Request::new(ReadRequest {
                path: input.display().to_string(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            &contents.next().await.unwrap().unwrap().data[..],
            b"granted\n"
        );
        drop(contents);
        assert_eq!(
            files
                .write_batch(write(&denied, "denied"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        for path in [denied.clone(), allowed.join("alias")] {
            let read = files
                .read(tonic::Request::new(ReadRequest {
                    path: path.display().to_string(),
                    ..Default::default()
                }))
                .await;
            let error = match read {
                Err(error) => error,
                Ok(response) => response.into_inner().next().await.unwrap().unwrap_err(),
            };
            assert_eq!(error.code(), tonic::Code::PermissionDenied);
        }
        let upload = futures_util::stream::iter([Ok(WriteRequest {
            message: Some(WriteMessage::Open(WriteOpen {
                path: denied.display().to_string(),
                ..Default::default()
            })),
        })]);
        assert_eq!(
            files
                .write_file(tonic::Request::new(upload))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        for (key, path) in [
            ("ancestor", allowed.join("outside/denied")),
            ("parent", allowed.join("../denied")),
            ("readonly", readable.clone()),
        ] {
            assert_eq!(
                files
                    .write_batch(write(&path, key))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
        }
    };
    let start = |command: Vec<String>, key: &str| {
        tonic::Request::new(StartRequest {
            command,
            cwd: Some(root.display().to_string()),
            idempotency_key: Some(key.into()),
            ..Default::default()
        })
    };
    let check_processes = async |service: &ExecutionService| {
        let alias = start(vec![outside_tool.display().to_string()], "outside-tool");
        assert!(matches!(Process::start(service, alias).await,
            Err(error) if error.code() == tonic::Code::PermissionDenied));
        let refused = Process::start(service, start(vec!["/bin/true".into()], "blocked")).await;
        assert!(matches!(refused, Err(error) if error.code() == tonic::Code::PermissionDenied));
        let mut override_start = start(vec!["/bin/sh".into()], "tree");
        override_start.get_mut().user = Some(other.into());
        assert!(matches!(
            Process::start(service, override_start).await,
            Err(error) if error.code() == tonic::Code::PermissionDenied
        ));
        assert_eq!(
            service
                .attached_command(
                    GuestUserName::parse(other).unwrap(),
                    1,
                    AttachedProgram::LoginShell,
                    &[]
                )
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        // The second shell opens the files itself, without another service call.
        let script = match expected {
            ConfinementLevel::RpcOnly => {
                r#"
        read line < allowed/input && test "$line" = granted || exit 1
        echo success > allowed/result
    "#
            }
            ConfinementLevel::Landlock => {
                r#"
        read line < allowed/input && test "$line" = granted || exit 1
        read line < readable && test "$line" = public || exit 5
        (echo changed > readable) && exit 6
        (read line < allowed/alias) && exit 2
        (echo changed > denied) && exit 3
        allowed/other && exit 4
        tools/tool || exit 7
        echo success > allowed/result
    "#
            }
        };
        let mut events = Process::start(
            service,
            start(
                vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    r#"/bin/sh -c "$1""#.into(),
                    "probe".into(),
                    script.into(),
                ],
                "tree",
            ),
        )
        .await
        .unwrap()
        .into_inner();
        while let Some(event) = events.next().await {
            if let Some(Event::Exit(exit)) = event.unwrap().event {
                assert!(matches!(exit.outcome, Some(Outcome::Exited(exit)) if exit.exit_code == 0));
            }
        }
        assert_eq!(std::fs::read(allowed.join("result")).unwrap(), b"success\n");
        assert_eq!(std::fs::read(&denied).unwrap(), b"private\n");
        assert_eq!(std::fs::read(&readable).unwrap(), b"public\n");
        std::fs::remove_file(allowed.join("result")).unwrap();
    };
    let fixed =
        ExecutionService::with_config(CancellationToken::new(), fixed_config(limits.clone()))
            .unwrap();
    let check_candidate = async |service: &ExecutionService| {
        let files = service.filesystem_service();
        files.check_update_readiness().await.unwrap();
        let root = files
            .stat_info(tonic::Request::new(StatRequest {
                resolve: false,
                path: "/".into(),
                user: None,
            }))
            .await;
        assert_eq!(root.unwrap_err().code(), tonic::Code::PermissionDenied);
    };
    assert_eq!(
        fixed.confinement_state(),
        ConfinementState::Active(expected)
    );
    check_candidate(&fixed).await;
    check_files(&fixed).await;
    check_processes(&fixed).await;
    std::fs::remove_file(allowed.join("input")).unwrap();

    let config = ExecutionServiceConfig {
        confinement: ConfinementMode::HostManaged,
        default_operation_user: GuestUserName::parse("nobody").unwrap(),
        worker_executable: Some(executable),
        ..Default::default()
    };
    let service = ExecutionService::with_config(CancellationToken::new(), config).unwrap();
    assert_eq!(service.confinement_state(), ConfinementState::Pending);
    check_candidate(&service).await;
    let files = service.filesystem_service();
    let pending = files
        .read(tonic::Request::new(ReadRequest {
            path: readable.display().to_string(),
            ..Default::default()
        }))
        .await;
    assert!(matches!(pending, Err(e) if e.code() == tonic::Code::FailedPrecondition));
    let pending = service
        .start(tonic::Request::new(StartRequest {
            command: vec!["/bin/sh".into()],
            ..Default::default()
        }))
        .await;
    assert!(matches!(pending, Err(e) if e.code() == tonic::Code::FailedPrecondition));
    let install = |profile, generation| {
        service.install_confinement(profile, None, generation, "guest".into())
    };
    if expected == ConfinementLevel::RpcOnly {
        assert_eq!(
            install(ConfinementProfile::default(), 7)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert!(service.confinement_ack().unwrap().is_none());
    }
    let slot = allowed.join("slot");
    std::fs::write(&slot, b"").unwrap();
    limits.read_only.push(slot.clone());
    install(wire(&limits), 7).unwrap();
    install(wire(&limits), 7).unwrap();
    assert_eq!(
        install(wire(&limits), 8).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        install(ConfinementProfile::default(), 7)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let ack = service.confinement_ack().unwrap().unwrap();
    wire(&limits)
        .verify_ack(None, Some(&ack), 7, "guest")
        .unwrap();
    assert_eq!(
        service.confinement_state(),
        ConfinementState::Active(expected)
    );
    eprintln!("testing guest confinement: {expected:?}");
    check_files(&service).await;
    // A sandbox tree authorizes a direct launch. A launch can narrow it to
    // this regular file without granting the rest of the tree.
    let mut one_tool = wire(&limits);
    one_tool.execute_roots = vec![tool.display().to_string()];
    let link = tools.join("alias");
    std::os::unix::fs::symlink(&tool, &link).unwrap();
    let mut linked_tool = one_tool.clone();
    linked_tool.execute.push(link.display().to_string());
    let mut probe = start(vec![tool.display().to_string()], "linked_tool-grant");
    probe.get_mut().confinement = Some(LaunchConfinement {
        dispatch: None,
        expected: Some(ack.clone()),
        limits: Some(linked_tool),
    });
    assert!(matches!(service.start(probe).await,
        Err(error) if error.code() == tonic::Code::FailedPrecondition));
    let mut request = start(vec![tool.display().to_string()], "one-tool");
    request.get_mut().confinement = Some(LaunchConfinement {
        dispatch: None,
        expected: Some(ack.clone()),
        limits: Some(one_tool),
    });
    let events = service.start(request).await.unwrap().into_inner();
    let exit = events
        .filter_map(|event| async move {
            match event.unwrap().event {
                Some(Event::Exit(exit)) => exit.outcome,
                _ => None,
            }
        })
        .boxed()
        .next()
        .await;
    assert!(matches!(exit, Some(Outcome::Exited(status)) if status.exit_code == 0));
    // Remove one base read, narrow the output tree to read-only, and try
    // granting a file and executable that the base never authorized.
    limits
        .read_only
        .retain(|path| path != &readable && path != &slot);
    limits.read_only.push(allowed.clone());
    limits.read_write = vec![denied.clone()];
    limits.execute.push("/bin/true".into());
    limits.execute_roots.clear();
    let mut narrower = wire(&limits);
    narrower.read_write.clear();
    narrower.execute.retain(|path| path != "/bin/true");
    // The pinned file still owns its exact grant, not descendants of its replacement.
    std::fs::remove_file(&slot).unwrap();
    std::fs::create_dir(&slot).unwrap();
    let transient = slot.join("transient");
    std::fs::write(&transient, b"").unwrap();
    narrower.read_only.push(transient.display().to_string());
    let probe = match expected {
        ConfinementLevel::Landlock => {
            r#"
            read line < allowed/input && test "$line" = granted || exit 1
            (read line < readable) && exit 2
            (echo changed > allowed/result) && exit 3
            (read line < denied) && exit 4
            tools/tool && exit 5
            exit 0
        "#
        }
        // Only the initial program is checked without process-tree support.
        ConfinementLevel::RpcOnly => r#"read line < denied && test "$line" = private"#,
    };
    let scoped_start = || {
        start(
            vec![
                "/bin/sh".into(),
                "-c".into(),
                r#"/bin/sh -c "$1""#.into(),
                "probe".into(),
                probe.into(),
            ],
            "limited",
        )
    };
    let foreign = fixed.restrict_launch(limits.clone()).unwrap();
    assert!(
        matches!(service.start_restricted(&foreign, scoped_start()).await,
        Err(error) if error.code() == tonic::Code::InvalidArgument)
    );
    for service in [&fixed, &service] {
        if expected == ConfinementLevel::RpcOnly {
            assert!(matches!(service.restrict_launch(Confinement::default()),
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported));
        }
        let empty = service
            .restrict_launch(Confinement {
                landlock: LandlockPolicy::BestEffort,
                ..Default::default()
            })
            .unwrap();
        assert!(
            matches!(service.start_restricted(&empty, start(vec!["/bin/sh".into()], "limited")).await,
        Err(error) if error.code() == tonic::Code::PermissionDenied)
        );

        let limited = service.restrict_launch(limits.clone()).unwrap();
        assert!(
            matches!(service.start_restricted(&limited, start(vec![tool.display().to_string()], "limited")).await,
                Err(error) if error.code() == tonic::Code::PermissionDenied)
        );
        assert_eq!(limited.confinement_level(), expected);
        assert!(
            matches!(service.start_restricted(&limited, start(vec!["/bin/true".into()], "limited")).await,
        Err(error) if error.code() == tonic::Code::PermissionDenied)
        );
        let mut assigned = scoped_start();
        assigned.get_mut().process_id = Some("assigned".into());
        assert!(matches!(service.start_restricted(&limited, assigned).await,
            Err(error) if error.code() == tonic::Code::InvalidArgument));
        for _ in 0..2 {
            let mut events = service
                .start_restricted(&limited, scoped_start())
                .await
                .unwrap()
                .into_inner();
            let mut exited = false;
            while let Some(event) = events.next().await {
                if let Some(Event::Exit(exit)) = event.unwrap().event {
                    assert!(
                        matches!(exit.outcome, Some(Outcome::Exited(exit)) if exit.exit_code == 0)
                    );
                    exited = true;
                }
            }
            assert!(exited);
        }
        assert!(matches!(Process::start(service, scoped_start()).await,
        Err(error) if error.code() == tonic::Code::FailedPrecondition));
    }
    fixed.close();
    fixed.drain().await.unwrap();
    // The exact managed grant must use its installed object, not reopen
    // the launcher's alias after the guest filesystem has changed.
    std::fs::remove_file(&linked).unwrap();
    narrower
        .read_only
        .push(linked.join("exact").display().to_string());
    let attempt = |expected, limits| {
        let mut request = scoped_start().into_inner();
        request.idempotency_key = Some("wire".into());
        request.confinement = Some(LaunchConfinement {
            expected,
            limits,
            dispatch: None,
        });
        service.start(tonic::Request::new(request))
    };
    let mut stale = ack.clone();
    let mut outside_tree = narrower.clone();
    outside_tree.execute_roots.push(root.display().to_string());
    assert!(
        matches!(attempt(Some(ack.clone()), Some(outside_tree)).await,
        Err(e) if e.code() == tonic::Code::PermissionDenied)
    );
    let mut linked_grant = narrower.clone();
    linked_grant
        .read_only
        .push(allowed.join("outside").display().to_string());
    assert!(
        matches!(attempt(Some(ack.clone()), Some(linked_grant)).await,
        Err(e) if e.code() == tonic::Code::FailedPrecondition)
    );
    for outside in [denied.clone(), root.join("absent")] {
        let mut wider = narrower.clone();
        wider.read_only.push(outside.display().to_string());
        assert!(matches!(attempt(Some(ack.clone()), Some(wider)).await,
            Err(e) if e.code() == tonic::Code::PermissionDenied));
    }
    stale.generation -= 1;
    let mut restarted = ack.clone();
    restarted.service_generation = "other".into();
    let mut wrong_level = ack.clone();
    wrong_level.level = 0;
    for invalid in [None, Some(stale), Some(restarted), Some(wrong_level)] {
        assert!(
            matches!(attempt(invalid, Some(narrower.clone())).await, Err(e) if e.code() == tonic::Code::FailedPrecondition)
        );
    }
    let mut ids = Vec::new();
    for retry in [false, true] {
        if retry {
            std::fs::remove_file(&transient).unwrap();
        }
        let mut events = attempt(Some(ack.clone()), Some(narrower.clone()))
            .await
            .unwrap()
            .into_inner();
        while let Some(event) = events.next().await {
            let event = event.unwrap();
            if let Some(Event::Exit(exit)) = event.event {
                assert!(matches!(exit.outcome, Some(Outcome::Exited(exit)) if exit.exit_code == 0));
                ids.push(event.process_id);
            }
        }
    }
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
    assert!(
        matches!(attempt(Some(ack), None).await, Err(e) if e.code() == tonic::Code::FailedPrecondition)
    );
    assert!(!allowed.join("result").exists());
    check_processes(&service).await;
    service.close();
    service.drain().await.unwrap();
}

pub(super) async fn run() {
    let host_identity = super::identity::current_status();
    assert!(host_identity.len() > 1, "exercise a multithreaded host");
    let standalone = std::process::Command::new(env!("CARGO_BIN_EXE_spaced-filesystem-worker"))
        .env_clear()
        .output()
        .expect("worker without launch configuration");
    assert!(
        !standalone.status.success(),
        "worker must reject ordinary invocation"
    );
    let directory = tempfile::tempdir().expect("fixture directory");
    // Provisioned system account, not a root-only success path.
    let account = nix::unistd::User::from_name("nobody")
        .expect("account lookup")
        .expect("nobody account");
    assert!(!account.uid.is_root());
    nix::unistd::chown(directory.path(), Some(account.uid), Some(account.gid))
        .expect("fixture ownership");
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
        .expect("fixture mode");
    let path = directory.path().join("payload");
    let artifacts = tempfile::tempdir().expect("artifact directory");
    let artifact = artifacts.path().join("worker");
    std::fs::copy(env!("CARGO_BIN_EXE_spaced-filesystem-worker"), &artifact)
        .expect("worker artifact");
    let executable = WorkerExecutable::open(&artifact).expect("dedicated worker");
    confined_tree(directory.path(), executable.clone()).await;
    let replacement = artifacts.path().join("replacement");
    std::fs::copy("/bin/true", &replacement).expect("replacement artifact");
    std::fs::rename(&replacement, &artifact).expect("atomic replacement");
    let (service, mut client, shutdown, server) = host(executable).await;
    super::identity::check_cwd(&service, &account).await;
    let write = WriteBatchRequest {
        entries: vec![WriteBatchEntry {
            path: path.display().to_string(),
            data: b"once".to_vec(),
            append: true,
        }],
        idempotency_key: Some("embedding-write".into()),
        ..Default::default()
    };
    let native = service.filesystem_service();
    native
        .write_batch(tonic::Request::new(write.clone()))
        .await
        .expect("native write");
    client.write_batch(write).await.expect("transport replay");
    assert_eq!(std::fs::read(&path).expect("file"), b"once");
    let upload_path = directory.path().join("upload");
    let upload = [
        WriteRequest {
            message: Some(WriteMessage::Open(WriteOpen {
                path: upload_path.display().to_string(),
                append: true,
                idempotency_key: Some("embedding-upload".into()),
                ..Default::default()
            })),
        },
        WriteRequest {
            message: Some(WriteMessage::Data(b"streamed".to_vec())),
        },
    ];
    // Borrowed, !Unpin input exercises the native adapter without a transport stream.
    let input = futures_util::stream::iter(upload.iter())
        .then(|message| async move { Ok(message.clone()) });
    let filesystem: pplx_space_spaced_guest_execution::FilesystemHandle =
        service.filesystem_service();
    let upload_future = filesystem.write_file(tonic::Request::new(input));
    fn assert_send(_: &impl Send) {}
    assert_send(&upload_future);
    upload_future.await.expect("native upload");
    client
        .write(futures_util::stream::iter(upload))
        .await
        .expect("transport upload replay");
    assert_eq!(std::fs::read(&upload_path).expect("upload"), b"streamed");
    assert_eq!(
        std::fs::metadata(&upload_path).expect("upload owner").uid(),
        account.uid.as_raw()
    );
    let metadata = std::fs::metadata(&path).expect("metadata");
    assert_eq!(metadata.uid(), account.uid.as_raw());
    assert_eq!(metadata.gid(), account.gid.as_raw());
    assert_eq!(children().len(), 1, "one resident worker");
    let error = client
        .stat_info(StatRequest {
            resolve: false,
            path: "/".into(),
            user: Some("root".into()),
        })
        .await
        .expect_err("restricted root worker must be rejected");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        children().len(),
        1,
        "rejected identity must not spawn a worker"
    );
    for pid in children() {
        let status =
            std::fs::read_to_string(format!("/proc/{pid}/status")).expect("worker credentials");
        let status = super::identity::status(&status);
        let uid = status["Uid"]
            .split_whitespace()
            .next()
            .expect("uid")
            .parse()
            .expect("numeric uid");
        let selected = nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(uid))
            .expect("worker account")
            .expect("installed account");
        assert_eq!(selected.uid, account.uid);
        super::identity::assert_restricted(&status, &selected);
        assert_eq!(
            std::fs::read_to_string(format!("/proc/{pid}/comm"))
                .expect("worker name")
                .trim(),
            "spaced-fsworker",
            "worker name must remain recognizable when executing a pinned descriptor",
        );
        let command_line =
            std::fs::read(format!("/proc/{pid}/cmdline")).expect("worker command line");
        assert_eq!(
            command_line.split(|byte| *byte == 0).next(),
            Some(b"spaced-fsworker".as_slice())
        );
        // The executable pin is CLOEXEC; only the worker channel is deliberately inherited.
        for entry in std::fs::read_dir(format!("/proc/{pid}/fd")).expect("worker descriptors") {
            let target =
                std::fs::read_link(entry.expect("descriptor").path()).expect("descriptor target");
            assert!(
                !target.starts_with(artifacts.path()),
                "executable pin leaked into worker"
            );
        }
    }
    // EnvMap owns the size/count limits; this integration checks replacement and
    // snapshot semantics through native starts, including per-request precedence.
    let environment = |value: &str| {
        EnvMap::try_from(std::collections::HashMap::from([
            ("EMBEDDING_ENV".to_owned(), value.to_owned()),
            ("OVERRIDE".to_owned(), "configured".to_owned()),
        ]))
        .expect("bounded environment")
    };
    service
        .configure_process_env(environment("first"))
        .await
        .expect("configure environment");
    let command = concat!(
        "read marker; printf '%s/%s\\n' \"$EMBEDDING_ENV\" \"$OVERRIDE\"; ",
        "/usr/bin/id -u; exec /bin/cat \"$1\"",
    );
    for (case, expected) in ["first", "second", ""].into_iter().enumerate() {
        let mut events = Process::start(
            &service,
            tonic::Request::new(StartRequest {
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    command.into(),
                    "embedding".into(),
                    path.display().to_string(),
                ],
                cwd: Some(directory.path().display().to_string()),
                idempotency_key: Some(format!("embedding-process-{case}")),
                stdin: true,
                clean_env: case == 2,
                env: std::collections::HashMap::from([("OVERRIDE".into(), "request".into())]),
                ..Default::default()
            }),
        )
        .await
        .expect("start process")
        .into_inner();
        let started = events
            .next()
            .await
            .expect("started event")
            .expect("started response");
        service
            .configure_process_env(environment("second"))
            .await
            .expect("replace environment");
        service
            .send_input(tonic::Request::new(SendInputRequest {
                process_id: started.process_id,
                data: b"continue\n".to_vec(),
            }))
            .await
            .expect("release environment probe");
        let mut output = Vec::new();
        let mut exited = false;
        while let Some(event) = events.next().await {
            match event.expect("process event").event {
                Some(Event::Stdout(chunk)) => output.extend(chunk.data),
                Some(Event::Exit(exit)) => {
                    assert!(
                        matches!(exit.outcome, Some(Outcome::Exited(exit)) if exit.exit_code == 0)
                    );
                    exited = true;
                }
                _ => {}
            }
        }
        assert!(exited);
        assert_eq!(
            output,
            format!("{expected}/request\n{}\nonce", account.uid).as_bytes()
        );
    }
    super::identity::check_processes(&service, &account).await;
    drop(client);
    stop(service, shutdown, server).await;

    // Valid executable shape, wrong worker protocol: fail startup and reap.
    let (service, mut client, shutdown, server) =
        host(WorkerExecutable::open("/bin/true").expect("wrong artifact")).await;
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        client.stat_info(StatRequest {
            resolve: false,
            path: "/".into(),
            user: None,
        }),
    )
    .await
    .expect("startup fails promptly")
    .expect_err("non-worker must fail startup");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    drop(client);
    stop(service, shutdown, server).await;

    let incompatible = artifacts.path().join("incompatible-worker");
    std::fs::copy(
        std::env::current_exe().expect("test executable"),
        &incompatible,
    )
    .expect("incompatible artifact");
    let (service, mut client, shutdown, server) =
        host(WorkerExecutable::open(&incompatible).expect("incompatible artifact")).await;
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        client.stat_info(StatRequest {
            resolve: false,
            path: "/".into(),
            user: None,
        }),
    )
    .await
    .expect("startup fails promptly")
    .expect_err("mismatched protocol must fail before dispatch");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "incompatible filesystem worker protocol");
    drop(client);
    stop(service, shutdown, server).await;

    // A worker that exits while a descendant holds its socket open and never
    // answers: the transport never reports the exit, so only the reaped
    // worker can end startup before its deadline.
    let exiting = artifacts.path().join("exiting-worker");
    std::fs::copy(std::env::current_exe().expect("test executable"), &exiting)
        .expect("exiting artifact");
    // Adopt the orphaned holder so this test can remove it, and remove it
    // before asserting so a failing case leaves nothing behind.
    let adopted = Adopted::adopt();
    let (service, mut client, shutdown, server) =
        host(WorkerExecutable::open(&exiting).expect("exiting artifact")).await;
    let startup = tokio::time::timeout(
        Duration::from_secs(3),
        client.stat_info(StatRequest {
            resolve: false,
            path: "/".into(),
            user: None,
        }),
    )
    .await;
    let (reaped, restored) = adopted.release();
    let error = startup
        .expect("startup ends once its worker exits")
        .expect_err("exited worker must fail startup");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let [holder] = reaped.as_slice() else {
        panic!("only the adopted socket holder remains");
    };
    assert!(matches!(
        holder.as_ref().expect("stop and reap socket holder"),
        nix::sys::wait::WaitStatus::Signaled(_, nix::sys::signal::Signal::SIGKILL, _)
    ));
    restored.expect("restore prior reparenting");
    drop(client);
    stop(service, shutdown, server).await;

    // Caller cancellation must not detach startup ownership. A worker that
    // never speaks gRPC must be killed and reaped promptly on host shutdown.
    let (service, mut client, shutdown, server) =
        host(WorkerExecutable::open("/proc/self/exe").expect("unresponsive artifact")).await;
    let request = tokio::spawn(async move {
        client
            .stat_info(StatRequest {
                resolve: false,
                path: "/".into(),
                user: None,
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while children().is_empty() {
            // Poll an external process event without busy-reading procfs.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker spawned");
    request.abort();
    assert!(request.await.expect_err("caller cancelled").is_cancelled());
    stop(service, shutdown, server).await;
    super::identity::assert_host_unchanged(&host_identity);
}
