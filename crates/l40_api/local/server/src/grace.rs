//! Host-only controller lifetime channel. Owning the deployment locks and an
//! admitted activation, not serving public API traffic, authorizes an adoption.
use crate::health::Gateway;
use crate::runtime_pid::Worker;
use pplx_space_public_api::{OperationId, PublicSandboxId};
use pplx_space_unix_socket_bind::{UnixSocketOptions, bind_unix_socket};
use std::{collections::HashMap, io, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{RwLock, Semaphore, watch},
    task::JoinSet,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tonic::Status;
use uuid::Uuid;

const ENDPOINT: &str = "owner.sock";
// Different endpoints keep v1's "any byte after ACK means revoke" contract.
const V2_ENDPOINT: &str = "owner2.sock";
const RETRY: Duration = Duration::from_millis(100);
const HANDSHAKE: Duration = Duration::from_secs(1);
struct Entry {
    sandbox: PublicSandboxId,
    exclusive: Arc<Semaphore>,
    attached: watch::Sender<Option<Arc<Attached>>>,
}
pub(crate) struct Attached {
    pub(super) peer: Worker,
    pub(super) gateway: watch::Receiver<Option<Gateway>>,
}
type Entries = Arc<RwLock<HashMap<Uuid, Arc<Entry>>>>;
/// Only admitted generations with an acknowledged, still-attached peer.
#[derive(Clone, Default)]
pub(crate) struct Inventory(Entries);
impl Inventory {
    pub(super) async fn worker(&self, id: PublicSandboxId) -> Option<Arc<Attached>> {
        self.0
            .read()
            .await
            .values()
            .find(|e| e.sandbox == id)?
            .attached
            .borrow()
            .clone()
    }
    pub(super) async fn snapshot(&self) -> HashMap<PublicSandboxId, Arc<Attached>> {
        self.0
            .read()
            .await
            .values()
            .filter_map(|e| Some((e.sandbox, e.attached.borrow().clone()?)))
            .collect()
    }
}
pub(super) struct Host {
    entries: Entries,
    _listener: AbortOnDropHandle<()>,
}
impl Host {
    pub fn open(
        controls: &Path,
        ownership: Arc<crate::DeploymentLocks>,
        shutdown: CancellationToken,
    ) -> Result<Self, Status> {
        let listener = bind_unix_socket(&controls.join(ENDPOINT), UnixSocketOptions::new(0o600))
            .map_err(|e| Status::unavailable(format!("bind controller lifetime socket: {e}")))?;
        let v2 = bind_unix_socket(&controls.join(V2_ENDPOINT), UnixSocketOptions::new(0o600))
            .map_err(|e| Status::unavailable(format!("bind controller observation socket: {e}")))?;
        let entries = Entries::default();
        let registry = entries.clone();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    ()=shutdown.cancelled()=>break,
                    Some(_)=sessions.join_next(),if !sessions.is_empty()=>{},
                    (result, reports)=async {
                        tokio::select! {
                            r=listener.accept()=>(r, false),
                            r=v2.accept()=>(r, true),
                        }
                    }=>match result {
                        Ok((stream,_))=>{
                            // A cancelled JoinSet requests abort; it is not a synchronous join.
                            // A session still issuing a grant must retain deployment ownership.
                            sessions.spawn(host_session(registry.clone(), stream, ownership.clone(), reports));
                        }
                        Err(error)=>{tracing::warn!(%error,"controller lifetime accept failed");tokio::time::sleep(RETRY).await;}
                    }
                }
            }
            sessions.shutdown().await;
        });
        Ok(Self {
            entries,
            _listener: AbortOnDropHandle::new(task),
        })
    }
    pub fn inventory(&self) -> Inventory {
        Inventory(self.entries.clone())
    }
    pub async fn worker(&self, id: PublicSandboxId) -> Option<Arc<Attached>> {
        self.inventory().worker(id).await
    }
    pub async fn allow(&self, sandbox: PublicSandboxId, generation: OperationId) {
        self.entries
            .write()
            .await
            .entry(generation.as_uuid())
            .or_insert_with(|| {
                Arc::new(Entry {
                    sandbox,
                    exclusive: Arc::new(Semaphore::new(1)),
                    attached: watch::channel(None).0,
                })
            });
    }
    pub async fn forget(&self, generation: OperationId) {
        self.entries.write().await.remove(&generation.as_uuid());
    }
    pub async fn subscription(
        &self,
        generation: OperationId,
    ) -> Result<watch::Receiver<Option<Arc<Attached>>>, Status> {
        self.entries
            .read()
            .await
            .get(&generation.as_uuid())
            .map(|v| v.attached.subscribe())
            .ok_or_else(|| {
                Status::failed_precondition("worker generation not admitted for adoption")
            })
    }
}
fn same_user(stream: &UnixStream) -> bool {
    stream
        .peer_cred()
        .is_ok_and(|cred| cred.uid() == nix::unistd::geteuid().as_raw())
}
async fn host_session(
    entries: Entries,
    mut socket: UnixStream,
    _ownership: Arc<crate::DeploymentLocks>,
    reports: bool,
) {
    let Ok(peer) = socket.peer_cred() else {
        return;
    };
    if peer.uid() != nix::unistd::geteuid().as_raw() {
        return;
    }
    let adopted = tokio::time::timeout(HANDSHAKE, async {
        let mut id = [0; 16];
        socket.read_exact(&mut id).await.ok()?;
        let entry = entries.read().await.get(&Uuid::from_bytes(id))?.clone();
        let permit = entry.exclusive.clone().try_acquire_owned().ok()?;
        let initial = if reports {
            Some(Gateway::read(&mut socket).await.ok()?)
        } else {
            None
        };
        socket.write_all(&id).await.ok()?;
        if socket.read_u8().await.ok()? != 1 {
            return None;
        }
        Some((entry, permit, initial))
    })
    .await;
    if let Ok(Some((entry, _permit, initial))) = adopted {
        let (tx, gateway) = watch::channel(initial);
        entry.attached.send_replace(Some(Arc::new(Attached {
            peer: Worker::from_peer(peer.pid()),
            gateway,
        })));
        if reports {
            while let Ok(state) = Gateway::read(&mut socket).await {
                tx.send_replace(Some(state));
            }
        } else {
            let _ = socket.read_u8().await; // Legacy: EOF, errors and unexpected bytes revoke.
        }
        tx.send_replace(None);
        entry.attached.send_replace(None);
    }
}

#[cfg(target_os = "macos")]
fn awake_now() -> io::Result<Duration> {
    let mut ts = std::mem::MaybeUninit::uninit();
    // SAFETY: CLOCK_UPTIME_RAW is a Darwin monotonic clock excluding sleep;
    // ts is writable and only read after the successful call.
    if unsafe { libc::clock_gettime(libc::CLOCK_UPTIME_RAW, ts.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful clock_gettime initialized both fields.
    let ts = unsafe { ts.assume_init() };
    Ok(Duration::new(
        u64::try_from(ts.tv_sec).map_err(io::Error::other)?,
        u32::try_from(ts.tv_nsec).map_err(io::Error::other)?,
    ))
}
#[cfg(not(target_os = "macos"))]
fn awake_now() -> io::Result<Duration> {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    Ok(ORIGIN.get_or_init(std::time::Instant::now).elapsed())
}
pub(super) fn generation(socket: &Path) -> io::Result<Uuid> {
    socket
        .file_stem()
        .and_then(|v| v.to_str())
        .and_then(|v| Uuid::parse_str(v).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid activation socket"))
}
pub(super) fn receipt(id: Uuid) -> String {
    format!("v1 {id} controller_grace_expired\n")
}

/// Starts armed, including when the launching controller never acknowledged us.
/// No polling/timers while attached. The worker alone orders expiry vs adoption.
pub(super) async fn until_expired(
    socket: &Path,
    grace: Duration,
    mut report: watch::Receiver<Gateway>,
) -> io::Result<()> {
    let id = generation(socket)?;
    let owner = socket.with_file_name(ENDPOINT);
    let versioned = socket.with_file_name(V2_ENDPOINT);
    let mut lost = awake_now()?;
    loop {
        let remaining = grace.saturating_sub(awake_now()?.saturating_sub(lost));
        if remaining.is_zero() {
            return Ok(());
        }
        let hello = async {
            let (mut stream, reports) = match UnixStream::connect(&versioned).await {
                Ok(stream) => (stream, true),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    (UnixStream::connect(&owner).await?, false)
                }
                Err(e) => return Err(e),
            };
            if !same_user(&stream) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            stream.write_all(id.as_bytes()).await?;
            if reports {
                let frame = report.borrow_and_update().frame();
                stream.write_all(&frame).await?;
            }
            let mut ack = [0; 16];
            stream.read_exact(&mut ack).await?;
            if &ack != id.as_bytes() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok::<_, io::Error>((stream, reports))
        };
        if let Ok(Ok((mut stream, reports))) =
            tokio::time::timeout(remaining.min(HANDSHAKE), hello).await
        {
            if awake_now()?.saturating_sub(lost) >= grace {
                return Ok(());
            }
            if stream.try_write(&[1]).is_ok_and(|n| n == 1) {
                let (mut reader, mut writer) = stream.split();
                let publish = async {
                    while report.changed().await.is_ok() {
                        let frame = report.borrow_and_update().frame();
                        if writer.write_all(&frame).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::select! {
                    _ = reader.read_u8() => (),
                    () = publish, if reports => (),
                }
                lost = awake_now()?;
                continue;
            }
        }
        let left = grace.saturating_sub(awake_now()?.saturating_sub(lost));
        tokio::time::sleep(left.min(RETRY)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn mixed_versions_keep_one_lease_and_replay_only_current_observations() {
        let dir = tempfile::Builder::new()
            .prefix("lease-ver-")
            .tempdir_in("/tmp")
            .unwrap();
        let id = OperationId::new();
        let sandbox = PublicSandboxId::new();
        let path = dir.path().join(format!("{}.sock", id.as_uuid().simple()));
        let v1 = tokio::net::UnixListener::bind(dir.path().join(ENDPOINT)).unwrap();
        // A rolled-back service may leave the v2 pathname behind.
        drop(tokio::net::UnixListener::bind(dir.path().join(V2_ENDPOINT)).unwrap());
        let (tx, rx) = watch::channel(Gateway::Initializing);
        let monitor =
            tokio::spawn(async move { until_expired(&path, Duration::from_secs(3), rx).await });
        let monitor = AbortOnDropHandle::new(monitor);
        let exercise = async {
            let (mut legacy, _) = v1.accept().await.unwrap();
            let mut uuid = [0; 16];
            legacy.read_exact(&mut uuid).await.unwrap();
            assert_eq!(uuid, *id.as_uuid().as_bytes());
            legacy.write_all(&uuid).await.unwrap();
            assert_eq!(legacy.read_u8().await.unwrap(), 1);
            tx.send_replace(Gateway::Restarting);
            // A v1 receiver treats any application byte after ACK as revocation.
            tokio::time::timeout(Duration::from_millis(30), legacy.read_u8())
                .await
                .expect_err("v1 must stay silent until EOF");
            drop(v1);
            let shutdown = CancellationToken::new();
            let host = Host::open(
                dir.path(),
                Arc::new(crate::DeploymentLocks { _guards: vec![] }),
                shutdown.clone(),
            )
            .unwrap();
            host.allow(sandbox, id).await;
            let mut subscribed = host.subscription(id).await.unwrap();
            // New controller adopts legacy worker with no gateway evidence.
            let mut old_worker = UnixStream::connect(dir.path().join(ENDPOINT))
                .await
                .unwrap();
            old_worker.write_all(&uuid).await.unwrap();
            let mut echo = [0; 16];
            old_worker.read_exact(&mut echo).await.unwrap();
            assert_eq!(echo, uuid);
            old_worker.write_all(&[1]).await.unwrap();
            let old = subscribed
                .wait_for(Option::is_some)
                .await
                .unwrap()
                .clone()
                .unwrap();
            assert!(old.gateway.borrow().is_none());
            drop(old_worker);
            drop(subscribed.wait_for(Option::is_none).await.unwrap());
            drop(legacy);
            // Same new worker now negotiates v2 and replays the change made on v1.
            let current = subscribed
                .wait_for(Option::is_some)
                .await
                .unwrap()
                .clone()
                .unwrap();
            assert_eq!(*current.gateway.borrow(), Some(Gateway::Restarting));
            let mut reports = current.gateway.clone();
            tx.send_replace(Gateway::NotConfigured);
            drop(
                reports
                    .wait_for(|v| *v == Some(Gateway::NotConfigured))
                    .await
                    .unwrap(),
            );
            assert!(!monitor.is_finished());
            shutdown.cancel();
        };
        tokio::time::timeout(Duration::from_secs(4), exercise)
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn unclaimed_activation_expires_despite_wrong_or_late_ack() {
        let dir = tempfile::Builder::new()
            .prefix("grace-hello-")
            .tempdir_in("/tmp")
            .unwrap();
        let listener = tokio::net::UnixListener::bind(dir.path().join(ENDPOINT)).unwrap();
        let id = Uuid::now_v7();
        let socket = dir.path().join(format!("{}.sock", id.simple()));
        let (_tx, report) = watch::channel(Gateway::NotConfigured);
        let monitor = tokio::spawn(async move {
            until_expired(&socket, Duration::from_millis(400), report).await
        });
        let (mut wrong, _) = listener.accept().await.unwrap();
        let mut request = [0; 16];
        wrong.read_exact(&mut request).await.unwrap();
        assert_eq!(request, *id.as_bytes());
        wrong.write_all(Uuid::nil().as_bytes()).await.unwrap();
        let (mut late, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        late.read_exact(&mut request).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), monitor)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // A delayed owner cannot receive final acceptance after the worker chose stop.
        let _ = late.write_all(id.as_bytes()).await;
        late.read_u8()
            .await
            .expect_err("expired worker acknowledged a late controller");
    }
}
