use super::*;
use crate::{AttachedProgram, ExecutionServiceConfig, WorkerExecutable};
use futures_util::StreamExt;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    ConnectProcessRequest, LaunchConfinement, ListProcessesRequest, ProcessDispatch, ReadRequest,
    filesystem_server::Filesystem, process_event::Event,
};
use tokio_util::sync::CancellationToken;

// Run in a private temporary directory with delegated cgroup v2. The report
// tool is a separate read-only static executable, not a test-only launch path.
#[tokio::test]
#[ignore = "requires read-only static test binary, root and Landlock ABI 3"]
async fn only_the_selected_child_gets_execute() {
    let path = PathBuf::from(std::env::var_os("SPACE_TEST_REPORT_TOOL").unwrap());
    let cgroup = std::fs::read_to_string("/proc/self/cgroup").unwrap();
    let root = Path::new("/sys/fs/cgroup").join(cgroup.trim().strip_prefix("0::/").unwrap());
    assert!(
        root.file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("space-report-")
    );
    let group = |name: &str| {
        let dir = root.join(name);
        std::fs::create_dir(&dir).unwrap();
        std::fs::File::options()
            .write(true)
            .open(dir.join("cgroup.procs"))
            .unwrap()
    };
    let groups = crate::ExecutionCgroups::new(group("workloads"), group("filesystem"));
    let output = "/tmp/report-export";
    std::fs::create_dir(output).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(output, std::fs::Permissions::from_mode(0o777)).unwrap();
    assert!(
        rustix::fs::statvfs(&path)
            .unwrap()
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY)
    );
    let worker = path.with_file_name("worker");
    let pin = WorkerExecutable::open(&worker).unwrap();
    let alias = "/tmp/report-tool";
    std::os::unix::fs::symlink(&path, alias).unwrap();
    let other = path.with_file_name("other").display().to_string();
    // A read-only bind of an ordinary writable file is not an immutable image.
    let mutable = "/tmp/report-bind";
    let source = "/tmp/report-source";
    std::fs::copy(&path, source).unwrap();
    std::fs::File::create(mutable).unwrap();
    let mount = |flags: &str| {
        assert!(
            std::process::Command::new("mount")
                .args(["-o", flags, source, mutable])
                .status()
                .unwrap()
                .success()
        );
    };
    mount("bind");
    mount("remount,bind,ro");
    assert!(
        rustix::fs::statvfs(mutable)
            .unwrap()
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY)
    );
    let user = GuestUserName::parse("nobody").unwrap();
    let uid = nix::unistd::User::from_name("nobody")
        .unwrap()
        .unwrap()
        .uid
        .as_raw();
    let service = ExecutionService::with_cgroups(
        CancellationToken::new(),
        ExecutionServiceConfig {
            default_operation_user: user.clone(),
            worker_executable: Some(pin),
            confinement: ConfinementMode::HostManaged,
            ..Default::default()
        },
        Some(Arc::new(groups)),
    )
    .unwrap();
    let input = "/tmp/report-input";
    std::fs::write(input, "input").unwrap();
    let normal = ConfinementProfile {
        read_only: vec![path.display().to_string(), input.into()],
        execute: vec![worker.display().to_string()],
        ..Default::default()
    };
    let maximum = ConfinementProfile {
        read_write: vec![output.into()],
        execute: vec![
            worker.display().to_string(),
            alias.into(),
            other.clone(),
            mutable.into(),
        ],
        ..normal.clone()
    };
    let install =
        |profile, ceiling| service.install_confinement(profile, Some(ceiling), 1, "fixture".into());
    install(maximum.clone(), normal.clone()).unwrap_err();
    assert_eq!(service.confinement_state(), ConfinementState::Pending);
    install(normal.clone(), maximum.clone()).unwrap();
    {
        let _publishing = service.managed_slot().unwrap().write().unwrap();
        assert_eq!(
            service.confinement_ack().unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }
    install(normal.clone(), normal.clone()).unwrap_err();
    normal
        .verify_ack(
            Some(&maximum),
            service.confinement_ack().unwrap().as_ref(),
            1,
            "fixture",
        )
        .unwrap();
    let read = |path: &str| {
        let fs = service.filesystem_service();
        let path = path.to_owned();
        async move {
            let mut stream = fs
                .read(Request::new(ReadRequest {
                    path,
                    ..Default::default()
                }))
                .await?
                .into_inner();
            while let Some(chunk) = stream.next().await {
                chunk?;
            }
            Ok::<_, Status>(())
        }
    };
    read(input).await.unwrap();
    let workers = root.join("filesystem/cgroup.procs");
    assert!(!std::fs::read_to_string(&workers).unwrap().is_empty());
    // Backpressure must not keep a duplicated descriptor or worker alive.
    std::fs::OpenOptions::new()
        .write(true)
        .open(input)
        .unwrap()
        .set_len(16 << 20)
        .unwrap();
    let mut stalled = service
        .filesystem_service()
        .read(Request::new(ReadRequest {
            path: input.into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    stalled.next().await.unwrap().unwrap();
    let mut child = tokio::process::Command::new("/bin/sleep");
    child.arg("60").kill_on_drop(true);
    service
        .inner
        .guest_cgroups
        .as_ref()
        .unwrap()
        .place_spawned_workload(&mut child);
    let mut child = child.spawn().unwrap();
    let mut reduced = normal.clone();
    reduced.read_only.pop();
    let busy = service.admit_external_operation().unwrap();
    // The gate has claimed the launch, but the child has not entered its leaf.
    let closing = ProcessDispatch {
        operation_id: vec![9; 16],
        daemon_id: "fixture".into(),
        withdraw_by: Some(
            (std::time::SystemTime::now() + std::time::Duration::from_secs(60)).into(),
        ),
        ..Default::default()
    };
    let progress = crate::process::SpawnProgress::new().unwrap();
    let (tree, _placement) = crate::placement::DispatchTree::create(
        service.inner.guest_cgroups.as_ref().unwrap(),
        uuid::Uuid::now_v7(),
        progress.clone(),
    )
    .unwrap();
    service
        .inner
        .start_gate
        .lock()
        .unwrap()
        .settle(&closing, Some(Arc::new(tree)))
        .unwrap();
    assert_eq!(
        service
            .install_confinement(reduced.clone(), Some(maximum.clone()), 2, "fixture".into())
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );
    service.admit_external_operation().unwrap_err();
    drop(service.admit_drain().unwrap());
    assert!(service.confinement_ack().unwrap().is_none());
    {
        use futures_util::FutureExt;
        let _publishing = service.managed_slot().unwrap().write().unwrap();
        let close = |binding| {
            service
                .close_dispatch(Request::new(binding))
                .now_or_never()
                .unwrap()
        };
        let mut wrong = closing.clone();
        wrong.daemon_id = "other".into();
        assert_eq!(
            close(wrong).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        let mut changed = closing.clone();
        changed.launch_digest = vec![1; 32];
        assert_eq!(
            close(changed).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        let closed = close(closing).unwrap().into_inner();
        assert!(closed.admission_closed && closed.tree_drained);
    }
    let mut resumed = tokio::process::Command::new("/bin/true");
    progress.record_exec(&mut resumed, None);
    assert_eq!(
        resumed.spawn().unwrap_err().raw_os_error(),
        Some(libc::ECANCELED)
    );
    install(normal.clone(), maximum.clone()).unwrap_err();
    service.admit_external_operation().unwrap_err();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child.wait().await.unwrap().signal(), Some(libc::SIGKILL));
        while stalled.next().await.unwrap().is_ok() {}
        while service.inner.filesystem.retire_for_profile(true).is_err() {
            tokio::task::yield_now().await;
        }
        // The admission is now the only remaining holder of the old profile.
        assert_eq!(
            service
                .install_confinement(reduced.clone(), Some(maximum.clone()), 2, "fixture".into())
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        drop(busy);
        while let Err(error) =
            service.install_confinement(reduced.clone(), Some(maximum.clone()), 2, "fixture".into())
        {
            assert_eq!(error.code(), tonic::Code::Unavailable);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(std::fs::read_to_string(&workers).unwrap().is_empty());
    drop(service.admit_external_operation().unwrap());
    // An alias change must not change which pinned artifact runs, even when
    // the replacement is itself an ordinary executable.
    std::fs::remove_file(alias).unwrap();
    std::os::unix::fs::symlink(&worker, alias).unwrap();
    install(normal.clone(), maximum.clone()).unwrap_err();
    assert_eq!(
        read(input).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    read(path.to_str().unwrap()).await.unwrap();
    let ordinary = |key: &'static str| {
        let service = &service;
        let path = path.display().to_string();
        let user = user.clone();
        async move {
            let request = StartRequest {
                command: vec![path],
                cwd: Some("/".into()),
                idempotency_key: Some(key.into()),
                ..Default::default()
            };
            assert_eq!(
                service
                    .start(Request::new(request))
                    .await
                    .err()
                    .unwrap()
                    .code(),
                tonic::Code::PermissionDenied
            );
            assert_eq!(
                service
                    .attached_command(user, uid, AttachedProgram::LoginShell, &[])
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
            assert_eq!(
                service
                    .filesystem_service()
                    .read(Request::new(ReadRequest {
                        path: "/etc/passwd".into(),
                        ..Default::default()
                    }))
                    .await
                    .err()
                    .unwrap()
                    .code(),
                tonic::Code::PermissionDenied
            );
        }
    };
    ordinary("before").await;
    std::fs::write(source, "changed").unwrap();
    assert_eq!(std::fs::read(mutable).unwrap(), b"changed");
    let digest = {
        let active = service.managed_slot().unwrap().read().unwrap();
        let launches = &active.as_ref().unwrap().ack.qualified_launches;
        assert!(!launches.contains_key(mutable));
        assert_eq!(launches.len(), 2);
        assert_ne!(launches[alias], launches[&other]);
        let tool = active
            .as_ref()
            .unwrap()
            .tools
            .iter()
            .find(|t| t.program == alias)
            .unwrap();
        assert!(tool.rules.write(output).is_err());
        tool.digest
    };
    let now = std::time::SystemTime::now();
    let binding = ProcessDispatch {
        process_id: pplx_space_guest_process::ProcessId::new().to_string(),
        dispatch_id: vec![1; 16],
        operation_id: vec![2; 16],
        activation_id: vec![3; 16],
        execution_generation: 1,
        policy_revision: 2,
        daemon_id: "fixture".into(),
        launch_digest: digest.to_vec(),
        withdraw_by: Some((now + std::time::Duration::from_secs(60)).into()),
    };
    let launch = |binding: &ProcessDispatch| {
        Request::new(StartRequest {
            confinement: Some(LaunchConfinement {
                expected: service.confinement_ack().unwrap(),
                limits: None,
                dispatch: Some(pplx_space_spaced_guest_protocol::proto::operations::DispatchStart {
                    target: Some(pplx_space_spaced_guest_protocol::proto::operations::dispatch_start::Target::Binding(binding.clone())),
                    start_by: Some((now + std::time::Duration::from_secs(30)).into()),
                }),
            }),
            ..Default::default()
        })
    };
    let mut mixed = launch(&binding);
    mixed.get_mut().command.push("/bin/true".into());
    assert!(
        matches!(service.start(mixed).await, Err(e) if e.code() == tonic::Code::InvalidArgument)
    );
    let mut altered = binding.clone();
    altered.launch_digest = vec![4; 32];
    let bare = launch(&altered);
    assert!(
        matches!(service.start(bare).await, Err(e) if e.code() == tonic::Code::PermissionDenied)
    );
    let mut expired = launch(&binding);
    expired
        .get_mut()
        .confinement
        .as_mut()
        .unwrap()
        .dispatch
        .as_mut()
        .unwrap()
        .start_by = Some(now.into());
    assert!(
        matches!(service.start(expired).await, Err(e) if e.code() == tonic::Code::DeadlineExceeded)
    );
    let mut cancelled = binding.clone();
    cancelled.operation_id = vec![5; 16];
    cancelled.dispatch_id = vec![6; 16];
    let closed = service
        .close_dispatch(Request::new(cancelled.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.admission_closed && closed.tree_drained);
    assert!(
        matches!(service.start(launch(&cancelled)).await, Err(e) if e.code() == tonic::Code::FailedPrecondition)
    );
    for withdraw in [true, false] {
        let mut binding = binding.clone();
        if !withdraw {
            binding.process_id = pplx_space_guest_process::ProcessId::new().to_string();
            binding.dispatch_id = vec![7; 16];
            binding.operation_id = vec![8; 16];
        }
        let mut stream = service.start(launch(&binding)).await.unwrap().into_inner();
        let pid = stream.next().await.unwrap().unwrap().pid.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let status = loop {
            let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
            if status.contains("State:\tT") {
                break status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };
        assert_ne!(uid, 0);
        assert!(status.lines().any(|line| line == format!("Uid:\t{uid}\t{uid}\t{uid}\t{uid}")));
        assert!(status.lines().any(|line| line == "NoNewPrivs:\t1"));
        ordinary("during").await;
        assert!(!Path::new("/tmp/report-export/result").try_exists().unwrap());
        for (id, visible) in [
            (None, false),
            (Some(vec![0; 16]), false),
            (Some(binding.dispatch_id.clone()), true),
        ] {
            let listed = service
                .list_processes(Request::new(ListProcessesRequest {
                    process_id: Some(binding.process_id.clone()),
                    dispatch_id: id.clone(),
                    include_exited: true,
                }))
                .await
                .unwrap()
                .into_inner()
                .next()
                .await;
            assert_eq!(
                listed.transpose().unwrap().map(|record| record.process_id),
                visible.then(|| binding.process_id.clone())
            );
            let connected = service
                .connect_process(Request::new(ConnectProcessRequest {
                    process_id: binding.process_id.clone(),
                    dispatch_id: id,
                    ..Default::default()
                }))
                .await;
            assert_eq!(connected.is_ok(), visible);
        }
        let close = || service.close_dispatch(Request::new(binding.clone()));
        if withdraw {
            let leaf = root.join("workloads").join(format!("dispatch-{}", uuid::Uuid::from_slice(&binding.dispatch_id).unwrap()));
            assert!(std::fs::read_to_string(leaf.join("cgroup.procs")).unwrap().lines().any(|p| p == pid.to_string()));
            // Close now actively kills the tree. Linux can finish before the
            // first reply; in either ordering drainage requires actual removal.
            loop {
                let closed = close().await.unwrap().into_inner();
                assert!(closed.admission_closed);
                if closed.tree_drained {
                    assert!(!leaf.try_exists().unwrap());
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(close().await.unwrap().into_inner().admission_closed);
        } else {
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid.try_into().unwrap()), nix::sys::signal::Signal::SIGCONT).unwrap();
        }
        while let Some(event) = stream.next().await {
            if let Some(Event::Exit(exit)) = event.unwrap().event {
                use pplx_space_spaced_guest_protocol::proto::bridge_guest::process_exit::Outcome;
                if withdraw {
                    assert!(matches!(exit.outcome, Some(Outcome::Signaled(signal)) if signal.signal == Some(libc::SIGKILL)));
                } else {
                    assert!(matches!(exit.outcome, Some(Outcome::Exited(e)) if e.exit_code == 0));
                }
                let mut replay = service.connect_process(Request::new(ConnectProcessRequest {
                    process_id: binding.process_id.clone(),
                    dispatch_id: Some(binding.dispatch_id.clone()),
                    output_cursor: Some(0),
                    ..Default::default()
                })).await.unwrap().into_inner();
                assert!(matches!(replay.next().await.unwrap().unwrap().event,
                    Some(Event::Connected(c)) if c.output_cursor == Some(0)));
                assert!(matches!(replay.next().await.unwrap().unwrap().event, Some(Event::Exit(_))));
                return;
            }
        }
        panic!("missing exit");
    })
    .await
    .unwrap();
    }
    ordinary("after").await;
    assert!(!Path::new("/tmp/report-export/result").try_exists().unwrap());
}
