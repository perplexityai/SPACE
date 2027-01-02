use super::*;
use futures_util::future::BoxFuture;
pub use pplx_space_volmgr_client::proto::VolumeSpec;
pub use pplx_space_volume_object_store::ObjectCredentials;
use pplx_space_volume_object_store::VolumeReader;
use tokio_util::sync::CancellationToken;

pub(super) struct AttachedObject {
    pub name: String,
    pub revoked: CancellationToken,
}

/// Host authority, not a mount. The resolver must issue fresh, prefix-scoped
/// temporary credentials for this session or refuse the operation.
#[derive(Clone)]
pub struct S3Grant {
    volume: VolumeSpec,
    resolve:
        Arc<dyn Fn(Session, u64) -> BoxFuture<'static, Result<ObjectCredentials>> + Send + Sync>,
    store: Arc<VolumeReader>,
    endpoint: Option<String>,
}

fn relative(key: &str) -> bool {
    key.len() <= 1024
        && key.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

impl S3Grant {
    pub fn new(
        volume: VolumeSpec,
        resolve: impl Fn(Session, u64) -> BoxFuture<'static, Result<ObjectCredentials>>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self> {
        if !volume.read_only || volume.byok_key_id.is_some() {
            return Err(Error::Unsupported);
        }
        if volume.name.is_empty()
            || volume.name.len() > 128
            || !volume
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            || volume.s3_bucket.is_empty()
            || volume.s3_region.is_empty()
            || !volume.s3_prefix.strip_suffix('/').is_some_and(relative)
        {
            return Err(Error::Denied);
        }
        Ok(Self {
            volume,
            resolve: Arc::new(resolve),
            store: Arc::new(VolumeReader::default()),
            endpoint: None,
        })
    }
}

impl Sandbox {
    /// Select a named grant. The caller cannot substitute a bucket, prefix or endpoint.
    pub async fn attach_s3(&self, name: &str) -> Result<Uuid> {
        let mut record = self.record.lock().await;
        record.context.check()?;
        if !matches!(record.state, State::Running | State::Stopped)
            || record
                .context
                .volumes
                .iter()
                .filter(|g| g.volume.name == name)
                .count()
                != 1
            || record.attached.values().any(|a| a.name == name)
            || record.objects.values().any(|a| a.name == name)
        {
            return Err(Error::Denied);
        }
        let id = Uuid::now_v7();
        record.objects.insert(
            id,
            AttachedObject {
                name: name.to_owned(),
                revoked: CancellationToken::new(),
            },
        );
        Ok(id)
    }

    /// Return at most 1 MiB to the trusted caller. Never hold admission over I/O.
    pub async fn read_object(&self, id: Uuid, key: &str) -> Result<Vec<u8>> {
        if !relative(key) {
            return Err(Error::Denied);
        }
        let record = self.record.lock().await;
        record.context.check()?;
        if record.state != State::Running {
            return Err(Error::State(record.state));
        }
        let attached = record.objects.get(&id).ok_or(Error::Denied)?;
        let revoked = attached.revoked.clone();
        let grant = record
            .context
            .volumes
            .iter()
            .find(|g| g.volume.name == attached.name)
            .cloned()
            .ok_or(Error::Denied)?;
        let shutdown = record
            .engine
            .as_ref()
            .ok_or(Error::Unsupported)?
            .shutdown
            .clone();
        let principal = record.context.principal;
        let revision = record.context.revision;
        drop(record);
        let read = async {
            let creds = (grant.resolve)(principal, revision).await?;
            if creds.session_token.is_empty() {
                return Err(Error::Denied);
            }
            let volume = &grant.volume;
            let key = format!("{}{key}", volume.s3_prefix);
            grant
                .store
                .read(
                    creds,
                    &volume.s3_bucket,
                    &volume.s3_region,
                    &key,
                    grant.endpoint.as_deref(),
                )
                .await
                .map_err(|_| Error::ObjectRead)
        };
        let bytes = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Err(Error::Denied),
            () = revoked.cancelled() => return Err(Error::Denied),
            result = tokio::time::timeout(std::time::Duration::from_secs(30), read) => result.map_err(|_| Error::ObjectRead)??,
        };
        let record = self.record.lock().await;
        record.context.check()?;
        if shutdown.is_cancelled()
            || record.state != State::Running
            || !record.objects.contains_key(&id)
        {
            return Err(Error::Denied);
        }
        Ok(bytes)
    }
}

#[cfg(all(test, target_os = "macos"))]
#[tokio::test]
async fn session_volume_is_mediated_and_revocable() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    let mut context = tests::context();
    let local = tempfile::tempdir().unwrap();
    let directory = Directory {
        root: local.path().canonicalize().unwrap(),
        access: Access::ReadOnly,
    };
    context.directories.push(directory.clone());
    let principal = context.principal;
    let mut volume = VolumeSpec {
        name: "data".into(),
        s3_bucket: "example-bucket".into(),
        s3_region: "us-east-1".into(),
        s3_prefix: "approved/".into(),
        read_only: false,
        byok_key_id: None,
    };
    let resolve =
        move |session: Session, revision| -> BoxFuture<'static, Result<ObjectCredentials>> {
            assert!(session == principal && revision == 1);
            Box::pin(async {
                Ok(ObjectCredentials {
                    access_key_id: "fixture".into(),
                    secret_access_key: "fixture".into(),
                    session_token: "fixture".into(),
                })
            })
        };
    assert!(matches!(
        S3Grant::new(volume.clone(), resolve),
        Err(Error::Unsupported)
    ));
    volume.read_only = true;
    volume.byok_key_id = Some("fixture".into());
    assert!(matches!(
        S3Grant::new(volume.clone(), resolve),
        Err(Error::Unsupported)
    ));
    volume.byok_key_id = None;
    let mut grant = S3Grant::new(volume, resolve).unwrap();
    grant.endpoint = Some(format!("http://{addr}"));
    context.volumes.push(grant);
    context.programs.push("/usr/bin/nc".into());
    let client = Space::local();
    let sb = client
        .create(context.clone())
        .start(false)
        .build()
        .await
        .unwrap();
    let id = sb.attach_s3("data").await.unwrap();
    sb.attach_s3("data").await.unwrap_err();
    sb.read_object(id, "input").await.unwrap_err();
    assert!(sb.attach_volume("data", directory.clone()).await.is_err());
    sb.attach_volume("local", directory).await.unwrap();
    sb.start().await.unwrap();
    for key in ["../other", "/other", "a//b", "%2e%2e/other"] {
        assert!(matches!(sb.read_object(id, key).await, Err(Error::Denied)));
    }
    let probe = sb
        .exec(["nc", "-z", "-w", "1", "127.0.0.1", &addr.port().to_string()])
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_ne!(probe.exit, Exit::Code(0));
    let serve = async {
        let (socket, _) = server.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("GET /example-bucket/approved/input"));
        loop {
            line.clear();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
        }
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata")
            .await
            .unwrap();
    };
    let (bytes, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(sb.read_object(id, "input"), serve)
    })
    .await
    .unwrap();
    sb.write_file(&sb.workspace().await.unwrap().join("input"), bytes.unwrap())
        .await
        .unwrap();
    let output = sb
        .exec([
            "bash",
            "-c",
            r#"test -z "$AWS_SESSION_TOKEN$AWS_SECRET_ACCESS_KEY$AWS_ACCESS_KEY_ID" && cat input"#,
        ])
        .await
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(output.stdout, b"data");
    let withdraw = async {
        let (_socket, _) = server.accept().await.unwrap();
        sb.detach_volume(id).await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(sb.read_object(id, "input"), withdraw)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Denied)));
    let next = sb.attach_s3("data").await.unwrap();
    sb.stop().await.unwrap();
    sb.start().await.unwrap();
    context.revision += 1;
    context.volumes.clear();
    sb.update_policy(context).await.unwrap();
    sb.read_object(next, "input").await.unwrap_err();
    sb.attach_s3("data").await.unwrap_err();
    sb.delete().await.unwrap();
}
