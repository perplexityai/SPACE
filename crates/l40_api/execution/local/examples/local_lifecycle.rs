use pplx_space_execution_local::*;
use std::time::{Duration, SystemTime};
use uuid::Uuid;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // Synthetic identity for this standalone example.
    let principal = Session {
        organization: Uuid::now_v7(),
        user: Uuid::now_v7(),
        session: Uuid::now_v7(),
    };
    let policy = Context {
        principal,
        revision: 1,
        expires: SystemTime::now() + Duration::from_secs(60),
        programs: vec!["/bin/bash".into(), "/bin/cat".into()],
        directories: vec![],
        protected: vec![],
        volumes: vec![],
        network: None,
    };
    let client = Space::local();
    let sb = client
        .create(policy)
        .runtime(Runtime::Seatbelt)
        .start(false)
        .build()
        .await?;
    sb.start().await?;
    let first = sb.exec(["bash", "-c", "printf hello > greeting"]).await?;
    assert_eq!(first.wait_with_output().await?.exit, Exit::Code(0));
    sb.stop().await?;
    sb.start().await?;
    let output = sb
        .exec(["cat", "greeting"])
        .await?
        .wait_with_output()
        .await?;
    assert_eq!(output.stdout, b"hello");
    println!(
        "Shared workspace after restart: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    sb.delete().await
}
