//! A scripted guest-update server on a sandbox's spaced-host socket, and the
//! private root the driver tests serve it from.
//!
//! The driver dials the sandbox's fixed spaced-host socket and reads its
//! update authority from root-owned files under `/etc/space` and
//! `/opt/space`. On a node those paths are live, so each test runs on a thread
//! whose private mount namespace has an empty tmpfs as its root: nothing it
//! creates reaches the host.

use super::*;
use pplx_space_spaced_protocol::proto::host::guest_update_server::{
    GuestUpdate, GuestUpdateServer,
};
use std::collections::{HashMap, VecDeque};
use std::os::unix::fs::PermissionsExt as _;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use tokio_util::task::AbortOnDropHandle;

/// Runs `test` in a private root, on a current-thread runtime whose clock is
/// paused. The runtime starts its blocking threads from this thread, so they
/// share its root.
pub(super) fn in_private_root<F: std::future::Future<Output = ()>>(
    test: impl FnOnce() -> F + Send,
) {
    let root = tempfile::tempdir().unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            enter_private_root(root.path());
            let temp = std::env::temp_dir();
            std::fs::create_dir_all(&temp).unwrap();
            std::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o1777)).unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(test());
        });
    });
}

/// Unsharing the mount namespace also unshares this thread's root directory,
/// so the chroot changes no other thread. Private propagation keeps the tmpfs
/// out of the host's namespace, and it disappears with this thread.
fn enter_private_root(root: &std::path::Path) {
    use nix::mount::{MsFlags, mount};
    use nix::sched::{CloneFlags, unshare};

    unshare(CloneFlags::CLONE_NEWNS).unwrap();
    mount(
        None::<&str>,
        "/",
        None::<&str>,
        MsFlags::MS_REC | MsFlags::MS_PRIVATE,
        None::<&str>,
    )
    .unwrap();
    mount(
        Some("tmpfs"),
        root,
        Some("tmpfs"),
        MsFlags::MS_NOSUID | MsFlags::MS_NODEV,
        Some("mode=0755"),
    )
    .unwrap();
    nix::unistd::chroot(root).unwrap();
    nix::unistd::chdir("/").unwrap();
}

/// What a scripted call does in place of the guest's own answer.
pub(super) enum Reply {
    /// Fail with this code and leave the guest unchanged.
    Fail(tonic::Code),
    /// Report the call's arrival, then answer once the test resumes it.
    Gate {
        arrived: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    },
}

/// A [`Reply::Gate`], the receiver its arrival is reported on, and the sender
/// that resumes it.
pub(super) fn gate() -> (Reply, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (arrived, arrival) = oneshot::channel();
    let (resumer, resume) = oneshot::channel();
    (Reply::Gate { arrived, resume }, arrival, resumer)
}

/// Each call's method and the operation's stored phase when it arrived.
pub(super) type Calls = Vec<(&'static str, Option<Phase>)>;

struct State {
    status: wire::Status,
    silent: bool,
    subscription: Option<tokio::sync::mpsc::Sender<Result<wire::Status, Status>>>,
    script: HashMap<&'static str, VecDeque<Reply>>,
    phase: Box<dyn Fn() -> Option<Phase> + Send>,
}

/// The guest a spaced-host serves: its current status, which the calls move
/// through the transitions the driver tests read, and the calls it received.
#[derive(Clone)]
pub(super) struct FakeGuest {
    state: Arc<Mutex<State>>,
    calls: Arc<tokio::sync::watch::Sender<Calls>>,
}

impl FakeGuest {
    /// A guest in `status` whose calls record the phase `phase` reads.
    pub(super) fn new(
        status: wire::Status,
        phase: impl Fn() -> Option<Phase> + Send + 'static,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                status,
                silent: false,
                subscription: None,
                script: HashMap::new(),
                phase: Box::new(phase),
            })),
            calls: Arc::new(tokio::sync::watch::channel(Vec::new()).0),
        }
    }

    /// Answer the next `method` call with `reply`.
    pub(super) fn script(&self, method: &'static str, reply: Reply) {
        let mut state = self.state.lock().unwrap();
        state.script.entry(method).or_default().push_back(reply);
    }

    /// Leave every call that arrives from now on unanswered.
    pub(super) fn fall_silent(&self) {
        self.state.lock().unwrap().silent = true;
    }

    pub(super) fn status(&self) -> wire::Status {
        self.state.lock().unwrap().status.clone()
    }

    /// Every call received, status reads included.
    pub(super) fn calls(&self) -> Calls {
        self.calls.borrow().clone()
    }

    /// The calls other than status reads and subscriptions.
    pub(super) fn mutations(&self) -> Calls {
        let mut calls = self.calls();
        calls.retain(|(method, _)| !matches!(*method, "GetStatus" | "Subscribe"));
        calls
    }

    /// Sends the current status on the open subscription, as spaced-host
    /// relays a guest that has just become reachable.
    pub(super) async fn publish(&self) {
        let (subscription, status) = {
            let state = self.state.lock().unwrap();
            (state.subscription.clone().unwrap(), state.status.clone())
        };
        subscription.send(Ok(status)).await.unwrap();
    }

    /// Changes the guest's status without a call.
    pub(super) fn update(&self, change: impl FnOnce(&mut wire::Status)) {
        change(&mut self.state.lock().unwrap().status);
    }

    /// Returns once a `method` call has arrived.
    pub(super) async fn received(&self, method: &'static str) {
        self.calls
            .subscribe()
            .wait_for(|calls| calls.iter().any(|(called, _)| *called == method))
            .await
            .unwrap();
    }

    /// Serve this guest on `sandbox_id`'s spaced-host socket until the handle
    /// drops.
    pub(super) fn serve(&self, sandbox_id: &str) -> AbortOnDropHandle<()> {
        let socket = pplx_space_host_layout::paths::spaced_host_socket(sandbox_id);
        let socket = std::path::Path::new(&socket);
        std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
        match std::fs::remove_file(socket) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("{error}"),
            _ => {}
        }
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let service = GuestUpdateServer::new(self.clone());
        AbortOnDropHandle::new(tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                .await
                .unwrap();
        }))
    }

    async fn answer(
        &self,
        method: &'static str,
        transition: impl FnOnce(&mut wire::Status) -> Result<(), Status>,
    ) -> Result<Response<wire::Status>, Status> {
        let (silent, reply) = {
            let mut state = self.state.lock().unwrap();
            let phase = (state.phase)();
            self.calls.send_modify(|calls| calls.push((method, phase)));
            let reply = state.script.get_mut(method).and_then(VecDeque::pop_front);
            (state.silent, reply)
        };
        if silent {
            std::future::pending::<()>().await;
        }
        match reply {
            Some(Reply::Fail(code)) => return Err(Status::new(code, "scripted guest reply")),
            Some(Reply::Gate { arrived, resume }) => {
                let _ = arrived.send(());
                resume.await.unwrap();
            }
            None => {}
        }
        let mut state = self.state.lock().unwrap();
        transition(&mut state.status)?;
        Ok(Response::new(state.status.clone()))
    }
}

fn new_incarnation(status: &mut wire::Status) {
    status.incarnation = Uuid::now_v7().to_string();
}

#[tonic::async_trait]
impl GuestUpdate for FakeGuest {
    type SubscribeStream = tokio_stream::wrappers::ReceiverStream<Result<wire::Status, Status>>;

    async fn get_status(
        &self,
        _: Request<wire::StatusRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        // A started candidate or a restarted service is a new incarnation.
        self.answer("GetStatus", |status| {
            match phase(status)? {
                wire::Phase::Armed => {
                    new_incarnation(status);
                    status.phase = wire::Phase::Trial as i32;
                    let attempt = status.attempt.as_mut().unwrap();
                    attempt.incarnation = status.incarnation.clone();
                }
                wire::Phase::Restarting => {
                    new_incarnation(status);
                    status.phase = wire::Phase::Restarted as i32;
                }
                _ => {}
            }
            Ok(())
        })
        .await
    }

    /// Opens a subscription that stays silent, as spaced-host's does while the
    /// guest is unreachable, until the test publishes a status.
    async fn subscribe(
        &self,
        _: Request<wire::StatusRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let mut state = self.state.lock().unwrap();
        let phase = (state.phase)();
        self.calls
            .send_modify(|calls| calls.push(("Subscribe", phase)));
        state.subscription = Some(sender);
        Ok(Response::new(receiver.into()))
    }

    async fn hold(&self, _: Request<wire::HoldRequest>) -> Result<Response<wire::Status>, Status> {
        self.answer("Hold", |status| {
            status.customer_admission_held = true;
            Ok(())
        })
        .await
    }

    async fn release(
        &self,
        _: Request<wire::ReleaseRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        self.answer("Release", |status| {
            status.customer_admission_held = false;
            Ok(())
        })
        .await
    }

    async fn stage(
        &self,
        request: Request<tonic::Streaming<wire::StageRequest>>,
    ) -> Result<Response<wire::Status>, Status> {
        let mut parts = request.into_inner();
        let mut attempt = None;
        while let Some(part) = parts.message().await? {
            if let Some(wire::stage_request::Part::Header(header)) = part.part {
                attempt = header.attempt;
            }
        }
        self.answer("Stage", |status| {
            status.phase = wire::Phase::Staged as i32;
            status.attempt = attempt;
            Ok(())
        })
        .await
    }

    async fn arm(&self, _: Request<wire::ArmRequest>) -> Result<Response<wire::Status>, Status> {
        self.answer("Arm", |status| {
            status.phase = wire::Phase::Armed as i32;
            Ok(())
        })
        .await
    }

    async fn configure(
        &self,
        request: Request<wire::ConfigureRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        let trial = request.into_inner().attempt.is_some();
        self.answer("Configure", |status| {
            if trial && !status.customer_admission_held {
                return Err(Status::failed_precondition("trial admission is not held"));
            }
            Ok(())
        })
        .await
    }

    async fn commit(
        &self,
        _: Request<wire::CommitRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        self.answer("Commit", |status| {
            let target = status.attempt.as_ref().unwrap().target.clone();
            status.phase = wire::Phase::Committed as i32;
            status.committed = target.clone();
            status.running = target;
            Ok(())
        })
        .await
    }

    async fn abort(
        &self,
        _: Request<wire::AbortRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        self.answer("Abort", |status| {
            status.phase = wire::Phase::RolledBack as i32;
            status.running = status.committed.clone();
            Ok(())
        })
        .await
    }

    async fn restart(
        &self,
        request: Request<wire::RestartRequest>,
    ) -> Result<Response<wire::Status>, Status> {
        let request = request.into_inner();
        self.answer("Restart", |status| {
            status.phase = wire::Phase::Restarting as i32;
            status.restart = Some(wire::RestartReceipt {
                operation_id: request.operation_id,
                execution_id: request.execution_id,
                boot_id: request.expected_boot_id,
                previous_incarnation: request.expected_incarnation,
            });
            Ok(())
        })
        .await
    }
}
