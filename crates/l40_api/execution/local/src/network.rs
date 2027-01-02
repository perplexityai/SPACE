use super::*;
use std::net::SocketAddrV4;
use std::time::Duration;
use tokio::net::{TcpStream, UnixListener};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub use pplx_space_net_common::NetworkPolicyV1;
pub use pplx_space_net_egress_profiles::EgressProfiles;

/// Trusted session inputs. Supply selected profiles, not the profile catalog.
/// Neither an explicit replacement nor a profile can grant past the ceiling.
#[derive(Clone, Default)]
pub struct NetworkPolicy {
    pub organization: NetworkPolicyV1,
    pub template: NetworkPolicyV1,
    pub sandbox: Option<NetworkPolicyV1>,
    pub selected: EgressProfiles,
}

impl NetworkPolicy {
    /// The host dials a numeric peer. Never infer DNS evidence or add DNS servers.
    pub fn authorize(&self, destination: SocketAddrV4) -> Result<()> {
        let ip = destination.ip();
        if destination.port() == 0 || ip.octets()[0] == 0 || ip.is_multicast() || ip.is_broadcast()
        {
            return Err(Error::Denied);
        }
        let projected = self
            .selected
            .project_override(
                self.sandbox.clone(),
                Some(&self.template),
                None,
                std::convert::identity,
            )
            .map_err(|_| Error::Denied)?;
        for policy in [
            &self.organization,
            projected.as_ref().unwrap_or(&self.template),
        ] {
            let egress = &policy.egress;
            if !policy.tls_interception.is_off()
                || !policy.network_credential_rules.is_empty()
                || !policy.tls_interception_exemptions.is_empty()
                || policy.has_egress_forward_rules()
                || [egress.allow_counts(), egress.deny_counts()]
                    .iter()
                    .any(|c| c.domains + c.wildcard_domains > 0)
            {
                return Err(Error::Unsupported);
            }
            if !policy
                .egress_decision_for_socket(destination.into(), false)
                .is_allowed()
            {
                return Err(Error::Denied);
            }
        }
        Ok(())
    }
}

/// A single pinned TCP service, not a general proxy. The workload cannot
/// choose an upstream or supply a hostname.
#[derive(Clone)]
pub struct TcpRoute {
    pub destination: SocketAddrV4,
    pub policy: NetworkPolicy,
    #[cfg(test)]
    pub(super) fixture: Option<SocketAddrV4>,
}

impl TcpRoute {
    pub fn new(destination: SocketAddrV4, policy: NetworkPolicy) -> Self {
        Self {
            destination,
            policy,
            #[cfg(test)]
            fixture: None,
        }
    }
}

pub(super) struct Gateway {
    pub socket: String,
    tasks: TaskTracker,
    _directory: TempDir,
}

impl Gateway {
    pub async fn open(route: &TcpRoute, shutdown: CancellationToken) -> Result<Self> {
        route.policy.authorize(route.destination)?;
        let destination = route.destination;
        #[cfg(test)]
        let destination = route.fixture.unwrap_or(destination);
        // Outside the writable workspace. Keep the directory until both the
        // relay and the old process group have drained.
        let directory = tokio::task::spawn_blocking(|| {
            use std::os::unix::fs::PermissionsExt;
            tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .prefix("space-net-")
                .tempdir_in("/private/tmp")
        })
        .await
        .map_err(|_| Error::Interrupted)??;
        let socket = directory
            .path()
            .join("service")
            .to_str()
            .ok_or(Error::Denied)?
            .to_owned();
        let listener = UnixListener::bind(&socket)?;
        let tasks = TaskTracker::new();
        tasks.spawn(async move {
            let serve = async {
                // Bound resource use to one live connection per sandbox. Do not
                // detach relays: cancellation drops both ends, including on expiry.
                while let Ok((mut client, _)) = listener.accept().await {
                    let relay = async {
                        let mut upstream = TcpStream::connect(destination).await?;
                        tokio::io::copy_bidirectional(&mut client, &mut upstream).await
                    };
                    let _ = tokio::time::timeout(Duration::from_secs(60), relay).await;
                }
            };
            tokio::select! {
                biased;
                () = shutdown.cancelled() => (),
                () = serve => shutdown.cancel(),
            }
        });
        tasks.close();
        Ok(Self {
            socket,
            tasks,
            _directory: directory,
        })
    }

    pub async fn drain(&self) {
        self.tasks.wait().await;
    }
}
