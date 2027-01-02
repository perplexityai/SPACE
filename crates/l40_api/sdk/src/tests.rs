use super::*;
use anyhow::{Context, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

#[cfg(unix)]
mod measure;
#[cfg(unix)]
mod sessions;

// A real component, including canonical lowering of the host result. Byte 0
// selects count, GET, loop, grow or trap. Return count plus a two-byte status.
const COUNTER: &str = r#"
(component
  (import "get" (func $get (result (result (list u8) (error u16)))))
  (core module $mem
    (memory (export "memory") 1)
    (func (export "realloc") (param i32 i32 i32 i32) (result i32)
      i32.const 1024))
  (core instance $m (instantiate $mem))
  (alias core export $m "memory" (core memory $memory))
  (alias core export $m "realloc" (core func $alloc))
  (core func $lower (canon lower (func $get) (memory $memory) (realloc $alloc)))
  (core module $guest
    (import "env" "memory" (memory 1))
    (import "env" "get" (func $get (param i32)))
    (global $count (mut i32) (i32.const 0))
    (func (export "invoke") (param $ptr i32) (param $len i32) (result i32)
      (local $op i32)
      local.get $len if local.get $ptr i32.load8_u local.set $op end
      global.get $count i32.const 1 i32.add global.set $count
      i32.const 32 global.get $count i32.const 255 i32.and i32.store
      local.get $op i32.const 1 i32.eq if
        i32.const 16 call $get
        i32.const 16 i32.load8_u if
          i32.const 33 i32.const 20 i32.load16_u i32.store16
        else
          i32.const 33 i32.const 20 i32.load i32.load8_u i32.store8
        end
      end
      local.get $op i32.const 2 i32.eq if loop $spin br $spin end end
      local.get $op i32.const 3 i32.eq if i32.const 1 memory.grow drop end
      local.get $op i32.const 4 i32.eq if unreachable end
      i32.const 0 i32.const 32 i32.store
      i32.const 4 i32.const 3 i32.store
      i32.const 0))
  (core instance $i (instantiate $guest
    (with "env" (instance (export "memory" (memory $memory)) (export "get" (func $lower))))))
  (func (export "invoke") (param "input" (list u8)) (result (list u8))
    (canon lift (core func $i "invoke") (memory $memory) (realloc $alloc))))
"#;

fn counter() -> Result<Template> {
    Ok(Template::component(wat::parse_str(COUNTER)?))
}

#[tokio::test]
async fn preparation_tracks_content_and_client() -> Result<()> {
    let space = Space::embedded().build()?;
    let file = tempfile::NamedTempFile::new()?;
    let template = Template::wasm(file.path());
    tokio::fs::write(file.path(), wat::parse_str(COUNTER)?).await?;
    let old = space.prepare(template.clone()).await?;
    let cached = space.prepare(template.clone()).await?;
    assert!(Component::same(&old.component, &cached.component));
    let changed = COUNTER.replace("(mut i32) (i32.const 0)", "(mut i32) (i32.const 10)");
    tokio::fs::write(file.path(), wat::parse_str(changed)?).await?;
    let new = space.create(template).await?;
    assert_eq!(new.invoke(&[]).await?, [11, 0, 0]);
    assert_eq!(space.create(&old).await?.invoke(&[]).await?, [1, 0, 0]);
    let other = Space::embedded().build()?;
    assert!(matches!(
        other.create(&old).await,
        Err(CreateError::ForeignComponent)
    ));
    let unsupported = wat::parse_str(r#"(component (import "socket" (func)))"#)?;
    assert!(matches!(
        other.create(Template::component(unsupported)).await,
        Err(CreateError::Execution(_))
    ));
    assert!(other.list().is_empty());
    Ok(())
}

#[tokio::test]
async fn deadline_and_caller_cancellation_do_not_leave_partial_state() -> Result<()> {
    let space = Space::embedded().build()?;
    let prepared = space.prepare(counter()?).await?;
    let limits = Limits {
        fuel: u64::MAX,
        deadline: Duration::from_millis(20),
        ..Limits::default()
    };
    let guest = space.create(&prepared).limits(limits).await?;
    assert!(matches!(
        guest.invoke(&[2]).await,
        Err(ExecutionError::Deadline(_))
    ));
    assert!(space.list().is_empty());
    let guest = space.create(&prepared).await?;
    tokio::select! {
        biased;
        result = guest.invoke(&[2]) => anyhow::bail!("did not yield: {result:?}"),
        () = std::future::ready(()) => {}
    }
    assert!(space.list().is_empty());
    Ok(())
}

#[tokio::test]
async fn failed_instances_retire_and_release_capacity() -> Result<()> {
    let space = Space::embedded()
        .capacity(NonZeroUsize::new(2).context("capacity")?)
        .build()?;
    let prepared = space.prepare(counter()?).await?;
    let peer = space.create(&prepared).await?;
    let limits = Limits {
        memory: pplx_space_byte_size::MemorySize::kib(64)?,
        ..Limits::default()
    };
    for op in [2, 3, 4] {
        let guest = space.create(&prepared).limits(limits).await?;
        assert!(matches!(
            space.create(&prepared).await,
            Err(CreateError::Busy)
        ));
        let stale = space.get(guest.id()).context("registered")?;
        let input = [op];
        let (failed, progress) = tokio::join!(guest.invoke(&input), peer.invoke(&[]));
        assert!(matches!(failed, Err(ExecutionError::Component(_))));
        assert_eq!(progress?, [op - 1, 0, 0]);
        assert!(matches!(
            stale.invoke(&[]).await,
            Err(ExecutionError::Deleted)
        ));
        assert_eq!(space.list(), [peer.id()]);
    }
    for _ in 0..32 {
        let guest = space.create(&prepared).await?;
        assert_eq!(guest.invoke(&[]).await?, [1, 0, 0]);
        guest.delete().await;
    }
    peer.delete().await;
    assert!(space.list().is_empty());
    Ok(())
}

/// The first response can be held after headers to prove revocation does not
/// wait for guest completion. Only fully received HTTPS requests are counted.
struct Origin {
    space: Space,
    policy: Policy,
    calls: Arc<AtomicUsize>,
    received: Arc<Notify>,
    release: Arc<Notify>,
    server: tokio::task::JoinHandle<Result<()>>,
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Origin {
    async fn start() -> Result<Self> {
        Self::serve(b"X", Space::embedded(), Config::new()).await
    }

    async fn serve(body: &'static [u8], mut builder: Embedded, config: Config) -> Result<Self> {
        let key = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
        let cert = reqwest::Certificate::from_der(key.cert.der())?;
        builder.http = builder.http.tls_certs_only([cert]);
        let space = builder.build_with_config(config)?;
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![key.cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
        )?;
        let tls = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let policy = Policy::allow_get(&format!("https://{}/allowed", listener.local_addr()?))?;
        let calls = Arc::new(AtomicUsize::new(0));
        let received = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let server = tokio::spawn({
            let (calls, received, release) = (calls.clone(), received.clone(), release.clone());
            async move {
                loop {
                    let mut stream = tls.accept(listener.accept().await?.0).await?;
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") && request.len() < 4096 {
                        request.push(stream.read_u8().await?);
                    }
                    anyhow::ensure!(request.starts_with(b"GET /allowed HTTP/1.1\r\n"));
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    stream.write_all(headers.as_bytes()).await?;
                    stream.flush().await?;
                    if n == 0 {
                        received.notify_one();
                        release.notified().await;
                    }
                    stream.write_all(body).await?;
                    stream.shutdown().await?;
                }
            }
        });
        Ok(Self {
            space,
            policy,
            calls,
            received,
            release,
            server,
        })
    }
}

#[tokio::test]
async fn revocation_rechecks_queued_work_without_touching_peers() -> Result<()> {
    let origin = Origin::start().await?;
    let space = &origin.space;
    let prepared = space.prepare(counter()?).await?;
    let a = space
        .create(&prepared)
        .policy(origin.policy.clone())
        .await?;
    let b = space
        .create(&prepared)
        .policy(origin.policy.clone())
        .await?;
    let other = Policy::allow_get("https://example.org/another")?;
    assert!(matches!(
        a.update_policy(other).await,
        Err(PolicyError::OutsideGrant)
    ));
    assert_eq!(a.effective_policy().await?.revision, 1);
    let running = tokio::spawn({
        let a = a.clone();
        async move { a.invoke(&[1]).await }
    });
    timeout(Duration::from_secs(5), origin.received.notified()).await?;
    let queued = a.invoke(&[1]);
    tokio::pin!(queued);
    tokio::select! {
        biased;
        result = &mut queued => anyhow::bail!("unexpected completion: {result:?}"),
        () = std::future::ready(()) => {}
    }
    assert!(matches!(a.invoke(&[]).await, Err(ExecutionError::Busy)));
    let applied = a.update_policy(Policy::default()).await?;
    assert_eq!(applied.revision, 2);
    assert_eq!(a.effective_policy().await?, applied);
    origin.release.notify_one();
    assert_eq!(running.await??, [1, b'X', 0]);
    assert_eq!(queued.await?, [2, 147, 1]); // 403, little endian
    assert_eq!(a.invoke(&[1]).await?, [3, 147, 1]);
    assert_eq!(b.invoke(&[1]).await?, [1, b'X', 0]);
    a.delete().await;
    let c = space.create(&prepared).await?;
    assert_eq!(c.invoke(&[1]).await?, [1, 147, 1]);
    assert!(matches!(
        c.update_policy(origin.policy.clone()).await,
        Err(PolicyError::OutsideGrant)
    ));
    assert_eq!(b.invoke(&[1]).await?, [2, b'X', 0]);
    assert_eq!(origin.calls.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn delete_interrupts_a_stalled_host_call() -> Result<()> {
    let origin = Origin::start().await?;
    let a = origin
        .space
        .create(counter()?)
        .policy(origin.policy.clone())
        .await?;
    let invocation = a.invoke(&[1]);
    let delete = async {
        origin.received.notified().await;
        a.delete().await;
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(invocation, delete)
    })
    .await?;
    assert!(matches!(result, Err(ExecutionError::Deleted)));
    assert!(origin.space.get(a.id()).is_none());
    Ok(())
}
