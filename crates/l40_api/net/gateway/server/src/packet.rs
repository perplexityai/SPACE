//! Standalone IPv4 ingress and egress over a private libkrun Ethernet socket. No host
//! interface, transparent listener, NAT fallback, or guest-accessible control socket.
mod domain;
mod link;
mod tcp;
mod udp;

use crate::{
    dns::DnsAllowCache,
    egress::{self, EgressContext, EgressProtocol},
    reserved_dns::{BuildReservedDnsCoreError, ReservedDnsCore, ReservedResolver, ResolveOutcome},
};
use bytes::BytesMut;
use pplx_space_net_common::{NetworkPolicyV1, guest_link};
use smoltcp::{
    iface::{Config, Interface, SocketSet},
    wire::{IpAddress, IpCidr},
};
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixDatagram, UnixStream},
};

const OPERATOR_HOST: Ipv4Addr = Ipv4Addr::new(169, 254, 0, 26);
const OPERATOR_GUEST: Ipv4Addr = Ipv4Addr::new(169, 254, 0, 25);
const MAX_FLOWS: usize = 64;
const IDLE: Duration = Duration::from_secs(60);
const MAX_FRAME: usize = 1514;
#[derive(Debug, thiserror::Error)]
pub enum PacketError {
    #[error("gateway I/O: {0}")]
    Io(#[from] io::Error),
    #[error("invalid SPACE network policy: {0}")]
    Policy(#[from] serde_json::Error),
    #[error(
        "local gateway supports egress rules, but not TLS interception, exemptions or credentials"
    )]
    UnsupportedPolicy,
    #[error(transparent)]
    Resolver(#[from] BuildReservedDnsCoreError),
}

pub struct PacketGateway {
    policy: Arc<NetworkPolicyV1>,
    dns: ReservedDnsCore,
    cache: DnsAllowCache,
    sandbox_id: Arc<str>,
}

impl PacketGateway {
    fn from_snapshot(data: &[u8], sandbox_id: String) -> Result<Self, PacketError> {
        let policy = serde_json::from_slice(data)?;
        // The shared decoder accepts future top-level fields for compatibility.
        // A standalone gateway must not silently ignore unknown requirements.
        let fields: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(data)?;
        if fields.keys().any(|field| {
            !matches!(
                field.as_str(),
                "version"
                    | "egress"
                    | "tls_interception"
                    | "tls_interception_exemptions"
                    | "network_credential_rules"
            )
        }) {
            return Err(PacketError::UnsupportedPolicy);
        }
        Self::new(policy, sandbox_id)
    }

    fn new(policy: NetworkPolicyV1, sandbox_id: String) -> Result<Self, PacketError> {
        if !policy.egress_rules_only() {
            return Err(PacketError::UnsupportedPolicy);
        }
        // No TPROXY chain in the host namespace: sockets must not use SO_MARK.
        Ok(Self {
            policy: Arc::new(policy),
            sandbox_id: sandbox_id.into(),
            cache: DnsAllowCache::default(),
            dns: ReservedDnsCore::with_outbound_mark(None)?,
        })
    }

    fn allows(&self, target: SocketAddrV4, protocol: EgressProtocol) -> bool {
        let ip = *target.ip();
        let [a, b, ..] = ip.octets();
        if a == 0
            || a >= 224
            || ip.is_private()
            || ip.is_loopback()
            || ip.is_link_local()
            || (a == 100 && (64..128).contains(&b))
            || target.port() == 0
            || (matches!(protocol, EgressProtocol::Udp) && target.port() == 443)
            || (self.dns.resolver_for(ip.into()).is_some() && target.port() != 53)
        {
            return false;
        }
        if self.dns.resolver_for(ip.into()).is_some() {
            // Transport access to a reserved resolver is an address decision;
            // permission to ask it a particular name is decided by resolve().
            return egress::evaluate_egress(
                EgressContext::Admission(protocol),
                target.into(),
                false,
                &self.policy,
            )
            .is_allowed();
        }
        match protocol {
            // Only accept the guest-side handshake here. Admission using the
            // actual ClientHello/HTTP authority precedes the upstream dial.
            EgressProtocol::Tcp => egress::evaluate_egress_unmetered(
                target.into(),
                self.cache.allows_ip(ip.into(), &self.policy),
                &self.policy,
            ),
            EgressProtocol::Udp => egress::admit_udp(&self.cache, target.into(), &self.policy),
        }
        .is_allowed()
    }

    async fn resolve(
        &self,
        resolver: ReservedResolver,
        query: &[u8],
        cancel: &tokio_util::sync::CancellationToken,
    ) -> ResolveOutcome {
        let outcome = self
            .dns
            .resolve(&self.sandbox_id, resolver, query, &self.policy, cancel)
            .await;
        if let ResolveOutcome::Reply(reply) = &outcome {
            self.cache.observe_response(reply, &self.policy);
        }
        outcome
    }

    /// The host may have a globally routable address. Do not treat a local
    /// service as Internet egress just because its address is outside RFC1918.
    fn remote(ip: Ipv4Addr) -> bool {
        matches!(std::net::UdpSocket::bind((ip, 0)), Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable)
    }

    /// Private worker protocol. No packet reads or upstream I/O before the worker
    /// explicitly grants this incarnation the NIC. EOF at any stage revokes it.
    pub async fn serve(
        nic: UnixDatagram,
        mut owner: UnixStream,
        sandbox_id: String,
    ) -> Result<(), PacketError> {
        let len = owner.read_u32().await? as usize;
        if len > 65536 {
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "local policy exceeds 64 KiB").into(),
            );
        }
        let mut data = vec![0; len];
        owner.read_exact(&mut data).await?;
        let gateway = Self::from_snapshot(&data, sandbox_id)?;
        owner.write_all(b"R").await?;
        if owner.read_u8().await? != b'G' {
            return Err(io::Error::other("invalid NIC grant").into());
        }
        tokio::select! {
            biased;
            // EOF, errors and unexpected bytes all terminate this process.
            _ = owner.read_u8() => Ok(()),
            result = Self::run(Some(Arc::new(gateway)), nic, None) => result,
        }
    }

    /// A point-to-point operator NIC inside the activation worker: no egress proxy,
    /// routing, or passive TCP sockets. It outlives a replaced gateway.
    pub async fn serve_operator_ssh(
        nic: UnixDatagram,
        ssh: tokio::net::UnixListener,
    ) -> Result<(), PacketError> {
        Self::run(None, nic, Some(ssh)).await
    }

    async fn run(
        gateway: Option<Arc<Self>>,
        nic: UnixDatagram,
        ssh: Option<tokio::net::UnixListener>,
    ) -> Result<(), PacketError> {
        let local_ip = if ssh.is_some() {
            OPERATOR_HOST
        } else {
            guest_link::GATEWAY
        };
        let mut buf = [0; MAX_FRAME + 1];
        let mut device = link::Nic::default();
        let mut config = Config::new(link::ROUTER.into());
        config.random_seed = rand::random();
        let epoch = std::time::Instant::now();
        let now = || smoltcp::time::Instant::from_millis(epoch.elapsed().as_millis() as i64);
        let mut iface = Interface::new(config, &mut device, now());
        iface.update_ip_addrs(|ips| {
            ips.push(IpCidr::new(IpAddress::Ipv4(local_ip), 30))
                .expect("one address")
        });
        if gateway.is_some() {
            iface
                .routes_mut()
                .add_default_ipv4_route(guest_link::GATEWAY)
                .expect("one route");
            iface.set_any_ip(true);
        }
        let mut sockets = SocketSet::new(vec![]);
        let mut tcp = tcp::Flows::default();
        let mut udp = udp::Flows::new();
        let relay_wake = Arc::new(tcp::RelayWake::default());
        let waker = std::task::Waker::from(relay_wake.clone());
        loop {
            // Wake for retransmissions and idle expiry, but not periodically on an empty NIC.
            let tick = Duration::from_secs(1);
            let delay = iface
                .poll_delay(now(), &sockets)
                .map(Duration::from)
                .unwrap_or(tick)
                .min(tick);
            tokio::select! {
                accepted = async { ssh.as_ref().expect("guarded ingress").accept().await }, if ssh.is_some() => {
                    let (stream, _) = accepted?;
                    // The endpoint, not the client, selects the admitted guest port.
                    tcp.ingress(&mut iface, &mut sockets, stream, 22);
                }
                received = nic.recv(&mut buf) => {
                    let n = received?;
                    let Some(frame) = buf.get(..n).filter(|f| f.len()<=MAX_FRAME) else {continue};
                    if ssh.is_some() {
                        device.input = Some(BytesMut::from(frame));
                    } else if let Some(gateway) = &gateway { match link::parse(frame) {
                        Some(link::Input::Arp) => device.input = Some(BytesMut::from(frame)),
                        Some(link::Input::Tcp { key, syn }) if tcp.accept(key, syn, &mut sockets, gateway) => device.input = Some(BytesMut::from(frame)),
                        Some(link::Input::Udp { key, payload }) => udp.send(key, payload, gateway),
                        _ => {}
                    } }
                }
                Some(frame) = udp.replies.recv() => device.output.push(frame),
                () = relay_wake.0.notified() => {}
                () = tokio::time::sleep(delay), if !tcp.is_empty() => {}
            }
            iface.poll(now(), &mut device, &mut sockets);
            tcp.pump(&mut sockets, gateway.as_ref(), &waker);
            iface.poll(now(), &mut device, &mut sockets);
            for frame in device.output.drain(..) {
                // Datagram writes are atomic. Drop on congestion; never wedge the
                // lease channel or restart the gateway just because the guest is slow.
                match nic.try_send(&frame) {
                    Ok(_) => (),
                    Err(e)
                        if e.kind() == io::ErrorKind::WouldBlock
                            || e.raw_os_error() == Some(libc::ENOBUFS) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
