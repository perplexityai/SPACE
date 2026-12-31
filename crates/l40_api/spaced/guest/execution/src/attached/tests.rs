use std::process::Stdio;

use tokio_util::sync::CancellationToken;

use super::*;
use crate::{ExecutionServiceConfig, FilesystemExecutionMode, IdentityPolicy};

fn current_user() -> GuestUserName {
    let user = nix::unistd::User::from_uid(nix::unistd::geteuid())
        .expect("look up the current uid")
        .expect("current uid has an account");
    GuestUserName::parse(user.name).expect("account name")
}

#[tokio::test]
async fn attached_command_runs_as_the_account_with_caller_env_over_sandbox_env() {
    let service = ExecutionService::with_config(
        CancellationToken::new(),
        ExecutionServiceConfig {
            filesystem_execution: FilesystemExecutionMode::Direct,
            identity_policy: IdentityPolicy::Guest,
            ..Default::default()
        },
    )
    .expect("service");
    let env = std::collections::HashMap::from([
        ("FROM_SANDBOX".to_owned(), "sandbox".to_owned()),
        ("TERM".to_owned(), "sandbox".to_owned()),
    ]);
    service
        .configure_process_env(crate::parse_env(env))
        .await
        .expect("configure env");

    let uid = nix::unistd::geteuid().as_raw();
    let refused = service
        .attached_command(current_user(), uid ^ 1, AttachedProgram::LoginShell, &[])
        .await
        .expect_err("a changed account must not launch");
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    let mut command = service
        .attached_command(
            current_user(),
            uid,
            AttachedProgram::ShellCommand(
                "printf '%s|%s|%s' \"$(id -u)\" \"$FROM_SANDBOX\" \"$TERM\"",
            ),
            &[("TERM".to_owned(), "caller".to_owned())],
        )
        .await
        .expect("prepare");
    command.command_mut().stdout(Stdio::piped());
    assert_eq!(
        output(command.spawn().await.expect("spawn")).await,
        format!("{}|sandbox|caller", nix::unistd::geteuid())
    );
}

/// What the command printed, once it has exited successfully.
async fn output(mut child: AttachedChild) -> String {
    use tokio::io::AsyncReadExt;
    let mut printed = String::new();
    let mut stdout = child.stdout.take().expect("piped stdout");
    stdout.read_to_string(&mut printed).await.expect("output");
    assert!(child.wait().await.expect("exit").success());
    printed
}

#[tokio::test]
async fn cancelling_an_attached_spawn_before_or_after_send_reaps_the_child() {
    use nix::{errno::Errno, sys::signal::kill, unistd::Pid};
    use std::time::Duration;

    for queued in [false, true] {
        let lifecycle = crate::lifecycle::Lifecycle::new(CancellationToken::new());
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let mut command = tokio::process::Command::new("/bin/sh");
        command.args(["-c", "exec sleep 30"]).process_group(0);
        let attached = AttachedCommand {
            command,
            admission: AttachedSpawn {
                _executable: None,
                _permit: slots.clone().try_acquire_owned().unwrap(),
                _operation: lifecycle.admit().unwrap(),
            },
        };
        // The rendezvous holds the spawn thread before send. Its sender
        // closes after send; never poll the future a second time.
        let (probe, rx) = std::sync::mpsc::sync_channel(0);
        crate::process::SPAWN_PROBE.set(Some(probe));
        let mut spawn = Box::pin(attached.spawn());
        assert!(futures_util::poll!(&mut spawn).is_pending());
        let limit = Duration::from_secs(5);
        let pid = if queued {
            let pid = rx.recv_timeout(limit).unwrap();
            assert_eq!(
                rx.recv_timeout(limit),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
            );
            drop(spawn);
            pid
        } else {
            drop(spawn);
            assert_eq!(lifecycle.admitted_count(), 1);
            assert_eq!(slots.available_permits(), 0);
            rx.recv_timeout(limit).unwrap()
        };
        tokio::time::timeout(limit, async {
            while kill(Pid::from_raw(pid.try_into().unwrap()), None) != Err(Errno::ESRCH) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("child still running or unreaped");
        tokio::time::timeout(limit, async {
            while lifecycle.admitted_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(slots.available_permits(), 1);
    }
}

#[tokio::test]
async fn wait_closes_unclaimed_stdin() {
    let service = ExecutionService::with_config(
        CancellationToken::new(),
        ExecutionServiceConfig {
            filesystem_execution: FilesystemExecutionMode::Direct,
            identity_policy: IdentityPolicy::Guest,
            ..Default::default()
        },
    )
    .unwrap();
    let mut command = service
        .attached_command(
            current_user(),
            nix::unistd::geteuid().as_raw(),
            AttachedProgram::ShellCommand("exec cat"),
            &[],
        )
        .await
        .unwrap();
    command.command_mut().stdin(Stdio::piped());
    let mut child = command.spawn().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

// An attached command spawns as a start does, on the thread that kills and
// reaps a child the runtime cannot take over. The process tests cover that
// cleanup; this one fails if an attached command spawns any other way.
#[tokio::test]
async fn an_attached_command_the_runtime_cannot_take_over_fails_to_spawn() {
    let service = ExecutionService::with_config(
        CancellationToken::new(),
        ExecutionServiceConfig {
            filesystem_execution: FilesystemExecutionMode::Direct,
            identity_policy: IdentityPolicy::Guest,
            ..Default::default()
        },
    )
    .expect("service");
    let uid = nix::unistd::geteuid().as_raw();
    let command = service
        .attached_command(
            current_user(),
            uid,
            AttachedProgram::ShellCommand("sleep 30"),
            &[],
        )
        .await
        .expect("prepare");
    crate::process::REFUSE_ADOPTION.set(true);
    let refused = command.spawn().await;
    crate::process::REFUSE_ADOPTION.set(false);
    let refused = refused.err().expect("the adoption must fail");
    assert_eq!(refused.raw_os_error(), Some(libc::EMFILE));
}

/// `id` stands in for the worker: launched by root for `nobody`, it must run
/// from the pinned descriptor with every root credential already gone.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn attached_worker_executes_the_pinned_file_without_root_credentials() {
    if !pplx_space_test_env::root_or_skip("launch a program for another account") {
        return;
    }
    let nobody = nix::unistd::User::from_name("nobody")
        .expect("look up nobody")
        .expect("nobody exists");
    let service = ExecutionService::with_config(
        CancellationToken::new(),
        ExecutionServiceConfig {
            filesystem_execution: FilesystemExecutionMode::Direct,
            identity_policy: IdentityPolicy::Guest,
            ..Default::default()
        },
    )
    .expect("service");
    let id = std::fs::canonicalize("/usr/bin/id").expect("id executable");
    let mut prepared = service
        .attached_command(
            GuestUserName::parse("nobody").expect("name"),
            nobody.uid.as_raw(),
            AttachedProgram::Worker {
                executable: &WorkerExecutable::open(id).expect("pin id"),
                mode_env: "SPACE_TEST_WORKER",
            },
            &[],
        )
        .await
        .expect("prepare");
    prepared.command_mut().stdout(Stdio::piped());
    let identity = output(prepared.spawn().await.expect("spawn")).await;
    assert!(
        identity.starts_with(&format!("uid={}(", nobody.uid)),
        "{identity}"
    );
    assert!(!identity.contains("(root)"), "{identity}");
}
