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
    let output = command
        .spawn()
        .expect("spawn")
        .wait_with_output()
        .await
        .expect("output");
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("{}|sandbox|caller", nix::unistd::geteuid())
    );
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
    let output = prepared
        .spawn()
        .expect("spawn")
        .wait_with_output()
        .await
        .expect("output");
    let identity = String::from_utf8_lossy(&output.stdout);
    assert!(
        identity.starts_with(&format!("uid={}(", nobody.uid)),
        "{identity}"
    );
    assert!(!identity.contains("(root)"), "{identity}");
}
