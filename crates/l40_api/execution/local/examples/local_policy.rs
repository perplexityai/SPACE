//! Exercise the actual Seatbelt profile without touching personal files or the internet.
use pplx_space_execution_local::*;
use std::net::TcpListener;
use std::time::{Duration, SystemTime};
use uuid::Uuid;

async fn connects(sb: &Sandbox, port: u16) -> Result<bool> {
    let command = sb
        .exec(["nc", "-z", "-w", "1", "127.0.0.1", &port.to_string()])
        .await?;
    Ok(command.wait_with_output().await?.exit == Exit::Code(0))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let source = tempfile::tempdir()?;
    let root = source.path().canonicalize()?;
    let input = root.join("input");
    let private = root.join("private");
    std::fs::write(&input, "public")?;
    std::fs::write(&private, "protected")?;
    let directory = Directory {
        root,
        access: Access::ReadOnly,
    };
    let mut policy = Context {
        principal: Session {
            organization: Uuid::now_v7(),
            user: Uuid::now_v7(),
            session: Uuid::now_v7(),
        },
        revision: 1,
        expires: SystemTime::now() + Duration::from_secs(60),
        programs: vec!["/bin/cat".into(), "/usr/bin/nc".into()],
        directories: vec![directory.clone()],
        protected: vec![private.clone()],
        volumes: vec![],
        network: None,
    };
    let client = Space::local();
    let sb = client.create(policy.clone()).build().await?;
    assert!(matches!(sb.read_file(&input).await, Err(Error::Denied)));
    sb.attach_volume("input", directory).await?;
    assert_eq!(sb.read_file(&input).await?, b"public");
    assert!(matches!(
        sb.write_file(&input, b"changed".to_vec()).await,
        Err(Error::Denied)
    ));
    let denied = sb
        .exec(["cat", private.to_str().ok_or(Error::Denied)?])
        .await?
        .wait_with_output()
        .await?;
    assert_ne!(denied.exit, Exit::Code(0));
    assert!(matches!(sb.exec(["/bin/bash"]).await, Err(Error::Denied)));
    println!("Read allowed; write, protected file and unapproved executable denied");

    // The example opens no upstream connections. The route exposes only a
    // private socket and only dials if a command actually connects to it.
    let other = TcpListener::bind("127.0.0.1:0")?;
    let port = other.local_addr()?.port();
    assert!(!connects(&sb, port).await?);
    let peer = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(192, 0, 2, 1), 443);
    let mut network = NetworkPolicy {
        organization: NetworkPolicyV1::allow_all(),
        template: NetworkPolicyV1::deny_all(),
        ..Default::default()
    };
    assert!(matches!(network.authorize(peer), Err(Error::Denied)));
    network.sandbox = Some(NetworkPolicyV1::allow_all());
    network.authorize(peer)?;
    policy.revision += 1;
    policy.network = Some(TcpRoute::new(peer, network.clone()));
    sb.update_policy(policy.clone()).await?;
    assert!(matches!(sb.read_file(&input).await, Err(Error::Denied)));
    assert!(!connects(&sb, port).await?);
    network.organization = NetworkPolicyV1::deny_all();
    policy.network = Some(TcpRoute::new(peer, network));
    policy.revision += 1;
    assert!(matches!(
        sb.update_policy(policy.clone()).await,
        Err(Error::Denied)
    ));
    assert_eq!(sb.state().await, State::Stopped);
    policy.network = None;
    policy.revision += 1;
    sb.update_policy(policy).await?;
    sb.start().await?;
    assert!(!connects(&sb, port).await?);
    println!("Template replaced; organization denial stopped the sandbox; restarted offline");
    sb.delete().await
}
