use super::*;
use std::time::Duration;

fn context() -> Context {
    Context {
        principal: Session {
            organization: Uuid::now_v7(),
            user: Uuid::now_v7(),
            session: Uuid::now_v7(),
        },
        expires: SystemTime::now() + Duration::from_secs(120),
    }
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
