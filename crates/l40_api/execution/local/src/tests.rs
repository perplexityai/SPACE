use super::*;
use std::time::Duration;

#[cfg(target_os = "macos")]
#[tokio::test]
async fn commands_use_approved_tools_and_retire_background_children() {
    let sb = Space::local().create(context()).build().await.unwrap();
    let home = sb.workspace().await.unwrap();
    let cwd = home.join("sub");
    std::fs::create_dir(&cwd).unwrap();
    let output = sb
        .exec_with(
            [
                "bash",
                "-c",
                r#"echo "$HOME:$TMPDIR:$PWD"; sleep 30 </dev/null >/dev/null 2>&1 & echo $!"#,
            ],
            ExecOptions {
                cwd: Some(cwd.clone()),
                timeout: None,
            },
        )
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(output.exit, Exit::Code(0), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let mut lines = text.lines();
    assert_eq!(
        lines.next().unwrap(),
        format!("{0}:{0}:{1}", home.display(), cwd.display())
    );
    let pid = nix::unistd::Pid::from_raw(lines.next().unwrap().parse().unwrap());
    assert_eq!(
        nix::sys::signal::kill(pid, None),
        Err(nix::errno::Errno::ESRCH)
    );
    assert!(
        sb.exec_with(
            ["bash"],
            ExecOptions {
                cwd: Some("/".into()),
                timeout: None
            }
        )
        .await
        .is_err()
    );
    let timed = sb
        .exec_with(
            ["sleep", "30"],
            ExecOptions {
                cwd: None,
                timeout: Some(Duration::from_millis(100)),
            },
        )
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(timed.exit, Exit::TimedOut);
    sb.delete().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn only_the_session_gateway_accepts_connections() {
    let listen = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let gateway = listen();
    let other = listen();
    let port = gateway.local_addr().unwrap().port();
    let mut ctx = context();
    ctx.programs.push("/usr/bin/nc".into());
    let sb = Space::local().create(ctx.clone()).build().await.unwrap();
    let connect = async |port: u16| {
        sb.exec(["nc", "-z", "-w", "1", "127.0.0.1", &port.to_string()])
            .await
            .unwrap()
            .wait_with_output()
            .await
            .unwrap()
    };
    assert_ne!(connect(port).await.exit, Exit::Code(0));
    ctx.revision += 1;
    ctx.gateway = std::num::NonZeroU16::new(port);
    sb.update_policy(ctx).await.unwrap();
    let result = connect(port).await;
    assert_eq!(result.exit, Exit::Code(0), "{result:?}");
    assert_ne!(
        connect(other.local_addr().unwrap().port()).await.exit,
        Exit::Code(0)
    );
    sb.delete().await.unwrap();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn directory_grants_apply_to_commands_and_file_operations() {
    let source = tempfile::tempdir().unwrap();
    let root = source.path().canonicalize().unwrap();
    let protected = root.join("private");
    std::fs::write(&protected, b"private").unwrap();
    std::os::unix::fs::symlink(&protected, root.join("alias")).unwrap();
    let input = root.join("data");
    std::fs::write(&input, b"input").unwrap();
    let mut ctx = context();
    let dir = Directory {
        root: root.clone(),
        access: Access::ReadOnly,
    };
    ctx.directories.push(dir.clone());
    ctx.protected.push(protected.clone());
    let client = Space::local();
    let sb = client.create(ctx.clone()).build().await.unwrap();
    sb.read_file(&input).await.unwrap_err();
    assert!(
        sb.attach_volume(
            "bad",
            Directory {
                root: root.clone(),
                access: Access::ReadWrite
            }
        )
        .await
        .is_err()
    );
    let mount = sb.attach_volume("input", dir).await.unwrap();
    assert_eq!(sb.read_file(&input).await.unwrap(), b"input");
    sb.read_file(&protected).await.unwrap_err();
    sb.read_file(&root.join("alias")).await.unwrap_err();
    assert!(sb.write_file(&input, b"no".to_vec()).await.is_err());
    let output = sb.workspace().await.unwrap().join("output");
    sb.write_file(&output, b"output".to_vec()).await.unwrap();
    assert_eq!(sb.read_file(&output).await.unwrap(), b"output");
    let denied = sb
        .exec(["/bin/cat", protected.to_str().unwrap()])
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_ne!(denied.exit, Exit::Code(0));
    let active = sb.exec(["/bin/sleep", "30"]).await.unwrap();
    sb.detach_volume(mount.id).await.unwrap();
    sb.read_file(&input).await.unwrap_err();
    assert_ne!(active.wait_with_output().await.unwrap().exit, Exit::Code(0));
    assert!(sb.update_policy(ctx.clone()).await.is_err());
    ctx.revision += 1;
    ctx.programs.clear();
    sb.update_policy(ctx).await.unwrap();
    assert_eq!(sb.revision().await, 2);
    assert!(sb.exec(["/bin/bash"]).await.is_err());
    sb.delete().await.unwrap();
    assert_eq!(std::fs::read(input).unwrap(), b"input");
}

#[tokio::test]
async fn expired_session_cannot_reopen_or_widen_authority() {
    let mut ctx = context();
    let client = Space::local();
    let sb = client
        .create(ctx.clone())
        .runtime(Runtime::Fixture)
        .build()
        .await
        .unwrap();
    let mut replacement = ctx.clone();
    replacement.revision = 2;
    replacement.principal.user = Uuid::now_v7();
    assert!(sb.update_policy(replacement).await.is_err());
    ctx.expires = SystemTime::UNIX_EPOCH;
    ctx.revision = 2;
    assert!(sb.update_policy(ctx).await.is_err());
    assert_eq!(sb.state().await, State::Stopped);
    assert!(sb.start().await.is_err());
    sb.delete().await.unwrap();
}

pub(super) fn context() -> Context {
    Context {
        gateway: None,
        volumes: vec![],
        revision: 1,
        directories: vec![],
        protected: vec![],
        programs: vec!["/bin/bash".into(), "/bin/cat".into(), "/bin/sleep".into()],
        principal: Session {
            organization: Uuid::now_v7(),
            user: Uuid::now_v7(),
            session: Uuid::now_v7(),
        },
        expires: SystemTime::now() + Duration::from_secs(120),
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn commands_share_files_and_cancel_independently() {
    let space = Space::local();
    let sandbox = space.create(context()).build().await.unwrap();
    let sleeper = sandbox.exec(["/bin/sleep", "30"]).await.unwrap();
    let writer = sandbox
        .exec(["/bin/bash", "-c", "printf shared > result"])
        .await
        .unwrap();
    assert_ne!(sleeper.id(), writer.id());
    assert_eq!(writer.wait_with_output().await.unwrap().exit, Exit::Code(0));
    sleeper.kill().await.unwrap();
    assert_eq!(
        sleeper.wait_with_output().await.unwrap().exit,
        Exit::Signaled
    );
    let reader = sandbox.exec(["/bin/cat", "result"]).await.unwrap();
    let id = reader.id().clone();
    drop(reader);
    let result = sandbox
        .reconnect(id, 0)
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(result.stdout, b"shared");
    assert!(sandbox.exec(["/bin/echo"]).await.is_err());
    sandbox.stop().await.unwrap();
    assert!(sandbox.exec(["/bin/cat", "result"]).await.is_err());
    sandbox.start().await.unwrap();
    let result = sandbox
        .exec(["/bin/cat", "result"])
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(result.stdout, b"shared");
    sandbox.delete().await.unwrap();
}

#[tokio::test]
async fn identity_and_files_outlive_commands_but_not_deletion() {
    let client = Space::local();
    let ctx = context();
    let sandbox = client
        .create(ctx.clone())
        .runtime(Runtime::Fixture)
        .start(false)
        .build()
        .await
        .unwrap();
    let other = client
        .create(ctx.clone())
        .runtime(Runtime::Fixture)
        .build()
        .await
        .unwrap();
    assert_ne!(sandbox.id(), other.id());
    assert_eq!(sandbox.state().await, State::Stopped);
    sandbox.start().await.unwrap();
    assert_eq!(sandbox.state().await, State::Running);
    let file = sandbox.workspace().await.unwrap().join("result");
    tokio::fs::write(&file, b"retained").await.unwrap();
    let mut principal = ctx.principal;
    principal.organization = Uuid::now_v7();
    assert!(client.get(sandbox.id(), principal).await.is_err());
    let recovered = client.get(sandbox.id(), ctx.principal).await.unwrap();
    recovered.stop().await.unwrap();
    sandbox.start().await.unwrap();
    assert_eq!(tokio::fs::read(&file).await.unwrap(), b"retained");
    recovered.delete().await.unwrap();
    assert!(!file.exists());
    assert!(sandbox.start().await.is_err());
    assert!(client.get(sandbox.id(), ctx.principal).await.is_err());
    assert_eq!(other.state().await, State::Running);
    other.delete().await.unwrap();
}
