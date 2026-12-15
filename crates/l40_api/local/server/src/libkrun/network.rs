//! One activation owns the NIC and both children. Only a
//! granted gateway reads guest frames; losing the controller does not revoke
//! that grant until the outer worker cancels its single grace token.
use super::{WorkerError, run_vm};
use crate::health::Gateway as GatewayReport;
use pplx_space_local_store::policy::WorkerPolicy;
use std::{
    ffi::{OsStr, OsString},
    io,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::{UnixDatagram, UnixStream},
    },
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::sync::watch;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const START: Duration = Duration::from_secs(5);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

pub(super) async fn run(
    mut vm: Command,
    bundle: &Path,
    workspace: &Path,
    policy: WorkerPolicy,
    report: &watch::Sender<GatewayReport>,
    outer: &CancellationToken,
) -> Result<(), WorkerError> {
    let id = workspace
        .file_name()
        .ok_or_else(|| io::Error::other("missing sandbox ID"))?;

    let (device, anchor) = UnixDatagram::pair()?;
    device.set_nonblocking(true)?;
    anchor.set_nonblocking(true)?;
    vm.arg("--nic-dgram-fd").arg(device.as_raw_fd().to_string());
    let inherit_device = move || {
        // SAFETY: the closure owns this descriptor. F_SETFD takes an integer.
        if unsafe { libc::fcntl(device.as_raw_fd(), libc::F_SETFD, 0) } == -1 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    };
    // SAFETY: the child only calls async-signal-safe fcntl and reads errno
    // before exec. Unrelated children retain their normal close-on-exec flag.
    unsafe { vm.pre_exec(inherit_device) };
    let stop = outer.child_token();
    let (tx, rx) = oneshot::channel();
    let gateway = Supervisor {
        sink: tokio::net::UnixDatagram::from_std(anchor.try_clone()?)?,
        anchor,
        policy: Feed::Managed(policy),
        binary: bundle.join("space-netgtw-svc"),
        sandbox: id.to_owned(),
    };
    let vm_lifetime = async {
        let result = if rx.await.is_ok() {
            run_vm(vm, &stop).await
        } else {
            Ok(())
        };
        stop.cancel();
        result
    };
    let gateway_lifetime = async {
        let result = gateway.supervise(tx, &stop, report).await;
        stop.cancel();
        result
    };
    // Do not cancel/drop either owner on sibling failure. A clean receipt is
    // legal only once both owners have waited for their respective children.
    let (vm_result, gateway_result) = tokio::join!(vm_lifetime, gateway_lifetime);
    gateway_result?;
    vm_result
}

struct Supervisor {
    anchor: UnixDatagram,
    sink: tokio::net::UnixDatagram,
    policy: Feed,
    binary: PathBuf,
    sandbox: OsString,
}
struct Gateway {
    child: Child,
    owner: tokio::net::UnixStream,
}

enum Feed {
    Managed(WorkerPolicy),
    #[cfg(test)]
    Fixture,
}
const READ_DEADLINE: Duration = Duration::from_secs(1);
impl Feed {
    async fn snapshot(&self) -> io::Result<(i64, String)> {
        match self {
            Self::Managed(p) => timeout(READ_DEADLINE, p.desired())
                .await?
                .map_err(io::Error::other),
            #[cfg(test)]
            Self::Fixture => Ok((1, "{}".into())),
        }
    }
    async fn matches(&self, revision: i64) -> bool {
        match self {
            Self::Managed(p) => {
                matches!(timeout(READ_DEADLINE,p.revision()).await,Ok(Ok(r)) if r==revision)
            }
            #[cfg(test)]
            Self::Fixture => revision == 1,
        }
    }
    async fn changed(&self, revision: i64) {
        loop {
            sleep(Duration::from_millis(500)).await;
            if !self.matches(revision).await {
                return;
            }
        }
    }
    async fn acknowledge(&self, revision: i64, pid: u32) -> bool {
        match self {
            Self::Managed(p) => matches!(
                timeout(READ_DEADLINE, p.acknowledge(revision, pid)).await,
                Ok(Ok(true))
            ),
            #[cfg(test)]
            Self::Fixture => revision == 1,
        }
    }
}
impl Supervisor {
    fn spawn(&self) -> io::Result<Gateway> {
        let (owner, peer) = UnixStream::pair()?;
        owner.set_nonblocking(true)?;
        let owner = tokio::net::UnixStream::from_std(owner)?;
        // Private stdio ABI avoids addressable sockets and inheriting unrelated
        // worker descriptors. stdout is duplex control, never a log stream.
        let mut launch = Command::new(&self.binary);
        launch.env_clear().args([
            OsStr::new("libkrun-dgram"),
            OsStr::new("--sandbox-id"),
            self.sandbox.as_os_str(),
        ]);
        let child = launch
            .stdin(Stdio::from(OwnedFd::from(self.anchor.try_clone()?)))
            .stdout(Stdio::from(OwnedFd::from(peer)))
            .kill_on_drop(true)
            .spawn()?;
        Ok(Gateway { child, owner })
    }

    /// Only ever polled while no gateway is granted. Even a one-byte receive
    /// discards the entire datagram; there is no framing state to transfer.
    async fn discard(&self) -> io::Result<()> {
        loop {
            self.sink.recv(&mut [0; 1]).await?;
        }
    }

    async fn grant(
        &self,
        owner: &mut tokio::net::UnixStream,
        revision: i64,
        snapshot: &[u8],
    ) -> io::Result<()> {
        if snapshot.len() > 65536 {
            return Err(io::Error::other("oversize network policy"));
        }
        let ready = async {
            owner.write_u32(snapshot.len() as u32).await?;
            owner.write_all(snapshot).await?;
            if owner.read_u8().await? != b'R' {
                return Err(io::Error::other("gateway rejected policy snapshot"));
            }
            if !self.policy.matches(revision).await {
                return Err(io::Error::other("policy changed before gateway grant"));
            }
            Ok(())
        };
        tokio::select! {biased; result=ready=>result?, result=self.discard()=>return result}
        // Use an actual nonblocking recv (not cached reactor readiness).
        // Seeing EAGAIN here is the cutover: later frames belong to the new
        // incarnation. Yield in bounded batches so a busy NIC cannot mask stop.
        loop {
            for _ in 0..64 {
                match self.anchor.recv(&mut [0; 1]) {
                    Ok(_) => (),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        return owner.write_all(b"G").await;
                    }
                    Err(e) => return Err(e),
                }
            }
            tokio::task::yield_now().await;
        }
    }

    async fn supervise(
        &self,
        ready: oneshot::Sender<()>,
        stop: &CancellationToken,
        report: &watch::Sender<GatewayReport>,
    ) -> io::Result<()> {
        let mut initial = Some(ready);
        let mut backoff = MIN_BACKOFF;
        loop {
            if stop.is_cancelled() {
                return Ok(());
            }
            if initial.is_none() {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return Ok(()),
                    () = sleep(backoff) => (),
                    result = self.discard() => return result,
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
            if stop.is_cancelled() {
                return Ok(());
            }
            let (revision, snapshot) = match self.policy.snapshot().await {
                Ok(s) => s,
                Err(e) if initial.is_none() => {
                    tracing::warn!(error=%e,"policy unavailable; withholding gateway grant");
                    continue;
                }
                Err(e) => return Err(e),
            };
            let mut gateway = match self.spawn() {
                Ok(gateway) => gateway,
                Err(e) if initial.is_none() => {
                    tracing::warn!(error=%e,"retrying degraded libkrun gateway");
                    continue;
                }
                Err(e) => return Err(e),
            };
            let grant = tokio::select! {biased;
                ()=stop.cancelled()=>return gateway.stop().await,
                res=timeout(START,self.grant(&mut gateway.owner,revision,snapshot.as_bytes()))=>res.unwrap_or_else(|_|Err(io::Error::new(io::ErrorKind::TimedOut,"gateway readiness timed out"))),
            };
            if let Err(e) = grant {
                gateway.stop().await?;
                if initial.is_some() {
                    return Err(e);
                }
                tracing::warn!(error=%e,"gateway replacement not ready; egress remains degraded");
                continue;
            }
            tracing::info!(gateway_pid=?gateway.child.id(),"libkrun network ready");
            let pid = gateway
                .child
                .id()
                .and_then(std::num::NonZeroU32::new)
                .ok_or_else(|| io::Error::other("granted gateway has no PID"))?;
            if !self.policy.acknowledge(revision, pid.get()).await {
                gateway.stop().await?;
                if initial.is_some() {
                    return Err(io::Error::other(
                        "could not acknowledge initial network policy",
                    ));
                }
                continue;
            }
            report.send_replace(GatewayReport::Ready(pid));
            if let Some(sender) = initial.take() {
                let _ = sender.send(());
            }
            let since = Instant::now();
            tokio::select! {biased;
                ()=stop.cancelled()=>return gateway.stop().await,
                ()=self.policy.changed(revision)=>{
                    report.send_replace(GatewayReport::Restarting);
                    gateway.stop().await?;
                    backoff=MIN_BACKOFF;
                }
                status = gateway.child.wait() => {
                    report.send_replace(GatewayReport::Restarting);
                    let status = status?;
                    tracing::warn!(%status, "libkrun egress degraded: gateway exited");
                }
            }
            if since.elapsed() >= Duration::from_secs(30) {
                backoff = MIN_BACKOFF;
            }
        }
    }
}

impl Gateway {
    async fn stop(mut self) -> io::Result<()> {
        drop(self.owner);
        match timeout(Duration::from_secs(1), self.child.wait()).await {
            Ok(status) => {
                status?;
            }
            Err(_) => {
                timeout(Duration::from_secs(2), self.child.kill())
                    .await
                    .map_err(|_| io::Error::other("gateway could not be reaped"))??;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
