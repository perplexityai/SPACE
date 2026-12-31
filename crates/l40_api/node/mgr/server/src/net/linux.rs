use std::fs;
use std::net::{IpAddr, Ipv4Addr};

pub use pplx_space_netns::{
    add_netns, add_tproxy_rule_tolerant, clear_tproxy_policy_routing, default_iface,
    delete_default_route_for_link, delete_link, delete_netns, flush_conntrack, flush_neighbours,
    link_exists, ns_exists, read_sysctl, replace_tproxy_route, try_link_exists, try_tap_ownership,
    write_sysctl,
};
pub(crate) use pplx_space_netns::{
    command_output_in_ns, command_output_in_pinned_ns, command_output_with_stdin_in_ns,
    command_status_in_ns,
};
use pplx_space_netns::{
    create_persistent_tap, netns_path, run_in_netns, try_link_host_route_exists,
    try_root_default_route_uses_link, with_netlink,
};

use super::{DefaultIfaceError, NetId, NetworkOpError, NetworkProbeError, TAP_DEVICE, TAP_IP};

pub fn setup_host_veth(
    sandbox_ns: &str,
    net: &NetId,
    pod_netns: Option<&str>,
) -> Result<(), NetworkOpError> {
    let sveth = net.sveth();
    let vpeer = net.vpeer();
    let sandbox_ns_path = netns_path(sandbox_ns).map_err(NetworkOpError::from_io_error)?;
    let (sveth_addr, sveth_prefix) =
        parse_cidr(&net.sveth_ip()).map_err(NetworkOpError::permanent)?;

    let configure = move || {
        with_netlink(move |netlink| {
            Box::pin(async move {
                netlink
                    .add_veth(&sveth, &vpeer)
                    .await
                    .map_err(|e| format!("failed to create veth pair {sveth}/{vpeer}: {e}"))?;

                let vpeer_index = netlink.require_link_index(&vpeer).await?;
                let sandbox_ns_file = fs::File::open(&sandbox_ns_path)
                    .map_err(|e| format!("failed to open sandbox netns {sandbox_ns_path}: {e}"))?;
                netlink
                    .move_link_to_netns(vpeer_index, &sandbox_ns_file)
                    .await
                    .map_err(|e| format!("failed to move {vpeer} into sandbox netns: {e}"))?;

                let sveth_index = netlink.require_link_index(&sveth).await?;
                netlink
                    .replace_address(sveth_index, IpAddr::V4(sveth_addr), sveth_prefix)
                    .await
                    .map_err(|e| {
                        format!("failed to add {sveth_addr}/{sveth_prefix} to {sveth}: {e}")
                    })?;
                netlink.set_link_up(sveth_index, &sveth).await?;
                Ok(())
            })
        })
        .map_err(NetworkOpError::transient)
    };

    if let Some(pod_ns) = pod_netns {
        run_in_netns(pod_ns, configure)
    } else {
        configure()
    }
}

pub fn setup_namespace_links(ns: &str, net: &NetId) -> Result<(), NetworkOpError> {
    let net = NetId::from_slot(net.slot);
    let uid = super::sandbox_uid_for_slot(net.slot);
    run_in_netns(ns, move || {
        create_persistent_tap(TAP_DEVICE, uid, uid).map_err(NetworkOpError::transient)?;
        configure_namespace_links(&net)
    })
}

pub fn reset_namespace_links(ns: &str, net: &NetId) -> Result<(), String> {
    let net = NetId::from_slot(net.slot);
    let uid = super::sandbox_uid_for_slot(net.slot);
    run_in_netns(ns, move || {
        create_persistent_tap(TAP_DEVICE, uid, uid)?;
        configure_namespace_links(&net).map_err(|error| error.to_string())
    })
}

fn configure_namespace_links(net: &NetId) -> Result<(), NetworkOpError> {
    let vpeer = net.vpeer();
    let (vpeer_addr, vpeer_prefix) =
        parse_cidr(&net.vpeer_ip()).map_err(NetworkOpError::permanent)?;
    let (tap_addr, tap_prefix) = parse_cidr(TAP_IP).map_err(NetworkOpError::permanent)?;
    let sveth_addr = parse_ipv4(&net.sveth_ip_bare()).map_err(NetworkOpError::permanent)?;

    with_netlink(move |netlink| {
        Box::pin(async move {
            let vpeer_index = netlink.require_link_index(&vpeer).await?;
            netlink
                .replace_address(vpeer_index, IpAddr::V4(vpeer_addr), vpeer_prefix)
                .await
                .map_err(|e| {
                    format!("failed to add {vpeer_addr}/{vpeer_prefix} to {vpeer}: {e}")
                })?;
            netlink.set_link_up(vpeer_index, &vpeer).await?;

            let lo_index = netlink.require_link_index("lo").await?;
            netlink.set_link_up(lo_index, "lo").await?;

            let tap_index = netlink.require_link_index(TAP_DEVICE).await?;
            netlink
                .replace_address(tap_index, IpAddr::V4(tap_addr), tap_prefix)
                .await
                .map_err(|e| {
                    format!("failed to add {tap_addr}/{tap_prefix} to {TAP_DEVICE}: {e}")
                })?;
            netlink.set_link_up(tap_index, TAP_DEVICE).await?;

            netlink
                .add_route_to_link(sveth_addr, 32, vpeer_index)
                .await
                .map_err(|e| format!("failed to add route to {sveth_addr} via {vpeer}: {e}"))?;
            netlink
                .add_default_route(sveth_addr)
                .await
                .map_err(|e| format!("failed to add default route via {sveth_addr}: {e}"))?;
            Ok(())
        })
    })
    .map_err(NetworkOpError::transient)
}

pub const NAMESPACE_ICMP_RATEMASK: &str = "6168";

pub fn setup_namespace_sysctls(ns: &str) -> Result<(), NetworkOpError> {
    write_sysctl(Some(ns), "net.ipv4.icmp_ratemask", NAMESPACE_ICMP_RATEMASK)
        .map_err(NetworkOpError::transient)?;
    write_sysctl(Some(ns), "net.ipv4.ip_forward", "1").map_err(NetworkOpError::transient)?;
    write_sysctl(Some(ns), "net.ipv4.conf.tap0.rp_filter", "0")
        .map_err(NetworkOpError::transient)?;
    write_sysctl(Some(ns), "net.ipv4.conf.all.rp_filter", "0")
        .map_err(NetworkOpError::transient)?;
    // A host's src_valid_mark=1 (Tailscale, wg-quick) carries into the namespace and makes the
    // TPROXY'd guest packets martians. Either all or tap0 counts (IN_DEV_ORCONF), so pin both.
    write_sysctl(Some(ns), "net.ipv4.conf.tap0.src_valid_mark", "0")
        .map_err(NetworkOpError::transient)?;
    write_sysctl(Some(ns), "net.ipv4.conf.all.src_valid_mark", "0")
        .map_err(NetworkOpError::transient)?;
    write_sysctl(Some(ns), "net.mptcp.enabled", "0").map_err(NetworkOpError::transient)
}

pub fn add_host_route(net: &NetId, ns: Option<&str>) -> Result<(), NetworkOpError> {
    let sveth = net.sveth();
    let dest = parse_ipv4(&net.vpeer_ip_bare()).map_err(NetworkOpError::permanent)?;
    let configure = move || {
        with_netlink(move |netlink| {
            Box::pin(async move {
                let sveth_index = netlink.require_link_index(&sveth).await?;
                netlink.add_route_to_link(dest, 32, sveth_index).await
            })
        })
        .map_err(NetworkOpError::transient)
    };

    if let Some(ns) = ns {
        run_in_netns(ns, configure)
    } else {
        configure()
    }
}

pub fn delete_host_route(net: &NetId, ns: Option<&str>) -> Result<(), String> {
    let sveth = net.sveth();
    let dest = parse_ipv4(&net.vpeer_ip_bare())?;
    let configure = move || {
        with_netlink(move |netlink| {
            Box::pin(async move {
                let Some(sveth_index) = netlink.link_index(&sveth).await? else {
                    return Ok(());
                };
                let _ = netlink.delete_link_route(dest, 32, sveth_index).await;
                Ok(())
            })
        })
    };

    if let Some(ns) = ns {
        run_in_netns(ns, configure)
    } else {
        configure()
    }
}

pub fn external_ipv4(ns: &str) -> Result<Ipv4Addr, DefaultIfaceError> {
    pplx_space_netns::external_ipv4(ns, super::SANDBOX_LINK_PREFIX)
}

pub fn host_route_exists(net: &NetId, ns: Option<&str>) -> bool {
    try_host_route_exists(net, ns).unwrap_or(false)
}

pub fn try_host_route_exists(net: &NetId, ns: Option<&str>) -> Result<bool, NetworkProbeError> {
    let dest = parse_ipv4(&net.vpeer_ip_bare())
        .map_err(|detail| NetworkProbeError::RouteDump { detail })?;
    try_link_host_route_exists(&net.sveth(), dest, ns)
}

pub fn root_default_route_uses_space_link() -> bool {
    try_root_default_route_uses_space_link().unwrap_or(false)
}

pub fn try_root_default_route_uses_space_link() -> Result<bool, NetworkProbeError> {
    try_root_default_route_uses_link(&["sveth-", "vpeer-"])
}

fn parse_cidr(value: &str) -> Result<(Ipv4Addr, u8), String> {
    let (addr, prefix) = value
        .split_once('/')
        .ok_or_else(|| format!("invalid IPv4 CIDR {value}"))?;
    let addr = parse_ipv4(addr)?;
    let prefix = prefix
        .parse::<u8>()
        .map_err(|e| format!("invalid IPv4 prefix in {value}: {e}"))?;
    Ok((addr, prefix))
}

fn parse_ipv4(value: &str) -> Result<Ipv4Addr, String> {
    value
        .parse::<Ipv4Addr>()
        .map_err(|e| format!("invalid IPv4 address {value}: {e}"))
}

pub(crate) fn guest_tcp_stream(
    ns: &str,
    port: std::num::NonZeroU16,
) -> std::io::Result<std::net::TcpStream> {
    run_in_netns(ns, move || {
        let address =
            std::net::SocketAddr::from((pplx_space_net_common::guest_link::GUEST, port.get()));
        let stream =
            std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_secs(1))?;
        stream.set_nonblocking(true)?;
        Ok(stream)
    })
}

pub(crate) fn guest_dhcp_socket(ns: &str) -> std::io::Result<std::net::UdpSocket> {
    run_in_netns(ns, move || {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )?;
        socket.bind_device(Some(TAP_DEVICE.as_bytes()))?;
        socket.set_broadcast(true)?;
        socket.set_nonblocking(true)?;
        socket.bind(&std::net::SocketAddr::from(([0, 0, 0, 0], 67)).into())?;
        Ok(socket.into())
    })
}
