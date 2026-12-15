//! Activation-owned transport. Neither the SSH NIC nor the reverse spaced
//! bridge is handed to the policy gateway or the foreground controller.
use super::WorkerError;
use pplx_space_spaced_common::proto::bridge_host as host;
use std::{future::Future, io, os::fd::AsRawFd, path::Path};
use tokio::{
    net::{UnixDatagram, UnixListener},
    process::Command,
};
use tonic::{Request, Response, Status};

pub(super) struct Endpoints {
    ssh: Option<(UnixDatagram, UnixListener)>,
    host: Option<UnixListener>,
}
impl Endpoints {
    pub fn prepare(vm: &mut Command, socket: &Path, ssh: bool, reverse: bool) -> io::Result<Self> {
        let host = reverse
            .then(|| UnixListener::bind(socket.with_extension("host")))
            .transpose()?;
        let ssh = if ssh {
            let (nic, peer) = std::os::unix::net::UnixDatagram::pair()?;
            nic.set_nonblocking(true)?;
            peer.set_nonblocking(true)?;
            vm.env("SPACE_LOCAL_SSH_NIC_FD", peer.as_raw_fd().to_string());
            let inherit = move || {
                // SAFETY: the closure owns the descriptor throughout the call.
                if unsafe { libc::fcntl(peer.as_raw_fd(), libc::F_SETFD, 0) } < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            };
            // SAFETY: only this child inherits the descriptor; fcntl is async-signal-safe.
            unsafe {
                vm.pre_exec(inherit);
            }
            Some((
                UnixDatagram::from_std(nic)?,
                UnixListener::bind(socket.with_extension("ssh"))?,
            ))
        } else {
            None
        };
        Ok(Self { ssh, host })
    }

    pub async fn while_running(
        self,
        vm: impl Future<Output = Result<(), WorkerError>>,
    ) -> Result<(), WorkerError> {
        let ssh = async {
            if let Some((nic, listener)) = self.ssh
                && let Err(error) =
                    pplx_space_net_gateway::packet::PacketGateway::serve_operator_ssh(nic, listener)
                        .await
            {
                tracing::error!(%error, "operator SSH link failed");
            }
            std::future::pending::<()>().await
        };
        let reverse = async {
            if let Some(listener) = self.host
                && let Err(error) = tonic::transport::Server::builder()
                    .max_concurrent_streams(8)
                    .concurrency_limit_per_connection(8)
                    .add_service(
                        host::meta_server::MetaServer::new(ExplicitStart)
                            .max_decoding_message_size(4096),
                    )
                    .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                    .await
            {
                tracing::error!(%error, "spaced host bridge failed");
            }
            std::future::pending::<()>().await
        };
        tokio::select! { result = vm => result, () = ssh => unreachable!(), () = reverse => unreachable!() }
    }
}

// A local explicit-start VM has no guest-directed idle or shutdown policy.
// Return the existing wire-level policy denial, never a fabricated lease.
struct ExplicitStart;
fn denied() -> host::Denied {
    host::Denied {
        reason: "local lifecycle is operator-managed".into(),
    }
}
#[tonic::async_trait]
impl host::meta_server::Meta for ExplicitStart {
    async fn set_activity_state(
        &self,
        _: Request<host::SetActivityStateRequest>,
    ) -> Result<Response<host::SetActivityStateResponse>, Status> {
        Ok(Response::new(host::SetActivityStateResponse {
            outcome: Some(host::set_activity_state_response::Outcome::Denied(denied())),
        }))
    }
    async fn request_active_for(
        &self,
        _: Request<host::RequestActiveForRequest>,
    ) -> Result<Response<host::RequestActiveForResponse>, Status> {
        Ok(Response::new(host::RequestActiveForResponse {
            outcome: Some(host::request_active_for_response::Outcome::Denied(denied())),
        }))
    }
    async fn request_shutdown(
        &self,
        _: Request<host::RequestShutdownRequest>,
    ) -> Result<Response<host::RequestShutdownResponse>, Status> {
        Ok(Response::new(host::RequestShutdownResponse {
            outcome: Some(host::request_shutdown_response::Outcome::Denied(denied())),
        }))
    }
}
