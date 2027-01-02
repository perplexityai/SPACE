use super::*;
use std::time::Duration;

fn context() -> Context {
    Context {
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
