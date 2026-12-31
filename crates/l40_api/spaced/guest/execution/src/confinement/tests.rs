use super::*;
use crate::{AttachedProgram, ExecutionServiceConfig, WorkerExecutable};
use futures_util::StreamExt;
use nix::sys::signal::{Signal, kill, raise};
use nix::unistd::Pid;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    ReadRequest, filesystem_server::Filesystem, process_event::Event, process_exit::Outcome,
};
use tokio_util::sync::CancellationToken;

#[test]
#[ignore = "invoked only by the read-only launch fixture"]
fn child() {
    assert!(!nix::unistd::geteuid().is_root());
    assert!(rustix::thread::no_new_privs().unwrap());
    assert_eq!(
        std::fs::read("/etc/passwd").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        std::process::Command::new("/bin/true")
            .status()
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    raise(Signal::SIGSTOP).unwrap();
}

// Run the statically linked musl test binary as root in a read-only image.
// The test binary itself is the trusted native artifact. No interpreter,
// sandbox environment, shell, stdin, terminal or caller-supplied arguments.
#[tokio::test]
#[ignore = "requires read-only static test binary, root and Landlock ABI 3"]
async fn only_the_selected_child_gets_execute() {
    let path = std::env::current_exe().unwrap();
    assert!(
        rustix::fs::statvfs(&path)
            .unwrap()
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY)
    );
    let pin = WorkerExecutable::open(&path).unwrap();
    let user = GuestUserName::parse("nobody").unwrap();
    let uid = nix::unistd::User::from_name("nobody")
        .unwrap()
        .unwrap()
        .uid
        .as_raw();
    let service = ExecutionService::with_config(
        CancellationToken::new(),
        ExecutionServiceConfig {
            default_operation_user: user.clone(),
            worker_executable: Some(pin),
            confinement: ConfinementMode::HostManaged,
            ..Default::default()
        },
    )
    .unwrap();
    let normal = ConfinementProfile {
        read_only: vec![path.display().to_string()],
        ..Default::default()
    };
    let maximum = ConfinementProfile {
        execute: vec![path.display().to_string()],
        ..normal.clone()
    };
    let install =
        |profile, ceiling| service.install_confinement(profile, Some(ceiling), 1, "fixture".into());
    install(maximum.clone(), normal.clone()).unwrap_err();
    assert_eq!(service.confinement_state(), ConfinementState::Pending);
    install(normal.clone(), maximum.clone()).unwrap();
    install(normal.clone(), normal.clone()).unwrap_err();
    normal
        .verify_ack(
            Some(&maximum),
            service.confinement_ack().as_ref(),
            1,
            "fixture",
        )
        .unwrap();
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
    let program = path.clone();
    let active = service.managed_slot().unwrap().get().unwrap();
    assert_eq!(
        active
            .rules
            .policy
            .matching_decision(Action::Execute, &path),
        Ok(None)
    );
    let mut profile = Confinement::from(active.profile.clone());
    profile.execute.push(program.clone());
    let rules = profile
        .compile_from(user.clone(), Source::Wire(&active.anchors))
        .unwrap();
    let mut request = Request::new(StartRequest {
        command: vec![
            program.display().to_string(),
            "--ignored".into(),
            "--exact".into(),
            "confinement::tests::child".into(),
        ],
        cwd: Some("/".into()),
        clean_env: true,
        idempotency_key: Some("selected".into()),
        ..Default::default()
    });
    request
        .extensions_mut()
        .insert(LaunchPolicy::Selected(LaunchLimits { id: [1; 32], rules }));
    let mut stream = service.start(request).await.unwrap().into_inner();
    let pid = stream.next().await.unwrap().unwrap().pid.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !std::fs::read_to_string(format!("/proc/{pid}/status"))
            .unwrap()
            .contains("State:\tT")
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        ordinary("during").await;
        kill(Pid::from_raw(pid.try_into().unwrap()), Signal::SIGCONT).unwrap();
        while let Some(event) = stream.next().await {
            if let Some(Event::Exit(exit)) = event.unwrap().event {
                assert!(matches!(exit.outcome, Some(Outcome::Exited(e)) if e.exit_code == 0));
                return;
            }
        }
        panic!("missing exit");
    })
    .await
    .unwrap();
    ordinary("after").await;
}
