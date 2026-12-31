use crate::host_command::Command;
use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::pin::Pin;
use std::process::{ExitStatus, Output};
use std::time::Duration;
use std::{fs, thread};

use futures_util::stream::TryStreamExt;
use nix::mount::{MntFlags, MsFlags, mount, umount2};
use nix::sched::{CloneFlags, setns, unshare};
use rtnetlink::packet_core::Nla;
use rtnetlink::packet_route::AddressFamily;
use rtnetlink::packet_route::address::AddressAttribute;
use rtnetlink::packet_route::link::{InfoData, LinkAttribute, LinkFlags, LinkInfo, LinkMessage};
use rtnetlink::packet_route::neighbour::NeighbourState;
use rtnetlink::packet_route::route::{
    RouteAddress, RouteAttribute, RouteMessage, RouteScope, RouteType,
};
use rtnetlink::packet_route::rule::{RuleAction, RuleAttribute, RuleMessage};
use rtnetlink::{Handle, IpVersion, LinkUnspec, LinkVeth, RouteMessageBuilder, new_connection};

use crate::{DefaultIfaceError, NetnsEnterError, NetworkOpError, NetworkProbeError, TapOwnership};

const NETNS_DIR: &str = "/run/netns";
const NETLINK_TIMEOUT: Duration = Duration::from_secs(5);
/// Linux UAPI `IFLA_TUN_OWNER` (`include/uapi/linux/if_link.h`).
const IFLA_TUN_OWNER: u16 = 1;
/// Linux UAPI `IFLA_TUN_GROUP` (`include/uapi/linux/if_link.h`).
const IFLA_TUN_GROUP: u16 = 2;

thread_local! {
    pub(super) static IN_NETNS_THREAD: Cell<bool> = const { Cell::new(false) };
}

/// Creates the named network namespace `ns`: a new namespace bind-mounted at
/// [`netns_path`]`(ns)`, which stays until [`delete_netns`] removes it. Refuses
/// a name [`netns_path`] refuses.
pub fn add_netns(ns: &str) -> Result<(), NetworkOpError> {
    check_netns_name(ns).map_err(NetworkOpError::from_io_error)?;
    let path = entry_path(ns);
    fs::create_dir_all(NETNS_DIR).map_err(NetworkOpError::from_io_error)?;
    if Path::new(&path).exists() {
        return Err(NetworkOpError::transient(format!(
            "network namespace {ns} already exists"
        )));
    }
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(NetworkOpError::from_io_error)?;

    let path_for_thread = path.clone();
    let result = thread::spawn(move || {
        unshare(CloneFlags::CLONE_NEWNET)
            .map_err(|error| NetworkOpError::transient(error.to_string()))?;
        // This runs in a spawned thread. /proc/self follows the thread-group
        // leader, so use thread-self to bind the namespace we just unshared.
        bind_mount("/proc/thread-self/ns/net", &path_for_thread).map_err(NetworkOpError::transient)
    })
    .join()
    .map_err(|_| {
        NetworkOpError::transient(format!(
            "network namespace creation thread panicked for {ns}"
        ))
    })?;

    if result.is_err() {
        let _ = fs::remove_file(&path);
    }
    result
}

/// Removes the named network namespace `ns`; one that does not exist is
/// already removed. Refuses a name [`netns_path`] refuses.
pub fn delete_netns(ns: &str) -> Result<(), String> {
    check_netns_name(ns).map_err(|error| error.to_string())?;
    let path = entry_path(ns);
    if !Path::new(&path).exists() {
        return Ok(());
    }

    if let Err(error) = umount2(path.as_str(), MntFlags::MNT_DETACH)
        && error != nix::errno::Errno::EINVAL
    {
        return Err(format!("failed to unmount namespace {ns}: {error}"));
    }

    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("failed to remove namespace file {path}: {err}")),
    }
}

pub fn delete_default_route_for_link(name: &str, ns: Option<&str>) -> Result<(), String> {
    let name = name.to_string();
    let configure = move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let Some(index) = link_index(&handle, &name).await? else {
                    return Ok(());
                };
                let route = RouteMessageBuilder::<Ipv4Addr>::new()
                    .destination_prefix(Ipv4Addr::UNSPECIFIED, 0)
                    .output_interface(index)
                    .build();
                let _ = handle.route().del(route).execute().await;
                Ok(())
            })
            .await
        })
    };

    if let Some(ns) = ns {
        run_in_netns(ns, configure)
    } else {
        configure()
    }
}

pub fn delete_link(name: &str, ns: Option<&str>) -> Result<(), String> {
    let name = name.to_string();
    let configure = move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let Some(index) = link_index(&handle, &name).await? else {
                    return Ok(());
                };
                handle
                    .link()
                    .del(index)
                    .execute()
                    .await
                    .map_err(|e| format!("failed to delete link {name}: {e}"))
            })
            .await
        })
    };

    if let Some(ns) = ns {
        run_in_netns(ns, configure)
    } else {
        configure()
    }
}

pub fn add_tproxy_rule_tolerant(ns: &str, mark: u32, table: u32) {
    let ns = ns.to_string();
    let _ = run_in_netns(&ns, move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let _ = handle
                    .rule()
                    .add()
                    .v4()
                    .action(RuleAction::ToTable)
                    .fw_mark(mark)
                    .table_id(table)
                    .execute()
                    .await;
                Ok(())
            })
            .await
        })
    });
}

pub fn replace_tproxy_route(ns: &str, table: u32) -> Result<(), String> {
    run_in_netns(ns, move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let lo_index = require_link_index(&handle, "lo").await?;
                let route = RouteMessageBuilder::<Ipv4Addr>::new()
                    .destination_prefix(Ipv4Addr::UNSPECIFIED, 0)
                    .output_interface(lo_index)
                    .table_id(table)
                    .kind(RouteType::Local)
                    .scope(RouteScope::Host)
                    .build();
                handle
                    .route()
                    .add(route)
                    .replace()
                    .execute()
                    .await
                    .map_err(|e| format!("failed to replace TPROXY local route: {e}"))
            })
            .await
        })
    })
}

pub fn clear_tproxy_policy_routing(ns: &str, mark: u32, table: u32) -> Result<(), String> {
    run_in_netns(ns, move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let mut rules = handle.rule().get(IpVersion::V4).execute();
                while let Some(rule) = rules
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump IPv4 rules: {e}"))?
                {
                    if rule_fwmark(&rule) == Some(mark) && rule_table(&rule) == Some(table) {
                        let _ = handle.rule().del(rule).execute().await;
                    }
                }

                let mut routes = handle
                    .route()
                    .get(RouteMessageBuilder::<Ipv4Addr>::new().build())
                    .execute();
                while let Some(route) = routes
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump IPv4 routes: {e}"))?
                {
                    if route_table(&route) == Some(table) {
                        let _ = handle.route().del(route).execute().await;
                    }
                }
                Ok(())
            })
            .await
        })
    })
}

/// Deletes every connection tracking entry in the named namespace `ns`, as
/// `conntrack -F` does: a ctnetlink delete without a tuple flushes the table
/// of every address family. The kernel answers before it returns, so no entry
/// that existed at the call survives a success.
pub fn flush_conntrack(ns: &str) -> Result<(), String> {
    run_in_netns(ns, flush_current_conntrack)
}

/// Linux UAPI `NFNL_SUBSYS_CTNETLINK` (`include/uapi/linux/netfilter/nfnetlink.h`).
const NFNL_SUBSYS_CTNETLINK: u16 = 1;
/// Linux UAPI `IPCTNL_MSG_CT_DELETE`
/// (`include/uapi/linux/netfilter/nfnetlink_conntrack.h`).
const IPCTNL_MSG_CT_DELETE: u16 = 2;
/// `struct nlmsghdr` followed by `struct nfgenmsg`.
const CONNTRACK_FLUSH_LEN: usize = 16 + 4;

fn flush_current_conntrack() -> Result<(), String> {
    let failed = |step: &str| format!("conntrack flush: {step}: {}", io::Error::last_os_error());
    // SAFETY: socket(2) takes no pointers; the result is checked below.
    let fd = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::NETLINK_NETFILTER,
        )
    };
    if fd < 0 {
        return Err(failed("open netfilter netlink socket"));
    }
    // SAFETY: `fd` is a new descriptor nothing else owns.
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    let timeout = libc::timeval {
        tv_sec: libc::time_t::try_from(NETLINK_TIMEOUT.as_secs()).unwrap_or(libc::time_t::MAX),
        tv_usec: 0,
    };
    // SAFETY: `timeout` is a valid timeval for SO_RCVTIMEO and outlives the call.
    if unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&raw const timeout).cast(),
            socklen_of::<libc::timeval>(),
        )
    } != 0
    {
        return Err(failed("set receive timeout"));
    }

    let kind = (NFNL_SUBSYS_CTNETLINK << 8) | IPCTNL_MSG_CT_DELETE;
    let flags = u16::try_from(libc::NLM_F_REQUEST | libc::NLM_F_ACK).unwrap_or(u16::MAX);
    let mut request = Vec::with_capacity(CONNTRACK_FLUSH_LEN);
    request.extend_from_slice(
        &u32::try_from(CONNTRACK_FLUSH_LEN)
            .unwrap_or(u32::MAX)
            .to_ne_bytes(),
    );
    request.extend_from_slice(&kind.to_ne_bytes());
    request.extend_from_slice(&flags.to_ne_bytes());
    // Sequence 1, port id 0 (the kernel), then an all-zero nfgenmsg:
    // AF_UNSPEC selects every family, NFNETLINK_V0, resource id 0.
    request.extend_from_slice(&1_u32.to_ne_bytes());
    request.resize(CONNTRACK_FLUSH_LEN, 0);
    // SAFETY: an all-zero sockaddr_nl is valid; it names the kernel.
    let mut kernel: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    kernel.nl_family = libc::sa_family_t::try_from(libc::AF_NETLINK).unwrap_or_default();
    // SAFETY: `request` and `kernel` are valid for their stated lengths.
    let sent = unsafe {
        libc::sendto(
            socket.as_raw_fd(),
            request.as_ptr().cast(),
            request.len(),
            0,
            (&raw const kernel).cast(),
            socklen_of::<libc::sockaddr_nl>(),
        )
    };
    if usize::try_from(sent).ok() != Some(request.len()) {
        return Err(failed("send flush request"));
    }

    let mut reply = [0_u8; 256];
    // SAFETY: `reply` is writable for its full length.
    let received = unsafe {
        libc::recv(
            socket.as_raw_fd(),
            reply.as_mut_ptr().cast(),
            reply.len(),
            0,
        )
    };
    let Ok(received) = usize::try_from(received) else {
        return Err(failed("receive flush answer"));
    };
    let reply = reply.get(..received).unwrap_or_default();
    let answer = reply
        .get(4..6)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u16::from_ne_bytes);
    let code = reply
        .get(16..20)
        .and_then(|bytes| bytes.try_into().ok())
        .map(i32::from_ne_bytes);
    let acknowledged = answer.is_some_and(|answer| i32::from(answer) == libc::NLMSG_ERROR);
    match code {
        Some(0) if acknowledged => Ok(()),
        Some(code) if acknowledged => Err(format!(
            "conntrack flush: kernel refused: {}",
            io::Error::from_raw_os_error(code.saturating_neg())
        )),
        _ => Err(format!(
            "conntrack flush: unexpected netlink answer of {received} bytes"
        )),
    }
}

fn socklen_of<T>() -> libc::socklen_t {
    libc::socklen_t::try_from(std::mem::size_of::<T>()).unwrap_or(libc::socklen_t::MAX)
}

pub fn flush_neighbours(ns: &str) -> Result<(), String> {
    run_in_netns(ns, move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let mut neighbours = handle
                    .neighbours()
                    .get()
                    .set_address_family(AddressFamily::Inet)
                    .execute();
                while let Some(neighbour) = neighbours
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump IPv4 neighbours: {e}"))?
                {
                    if neighbour.header.state == NeighbourState::Permanent {
                        continue;
                    }
                    let _ = handle.neighbours().del(neighbour).execute().await;
                }
                Ok(())
            })
            .await
        })
    })
}

pub fn command_output_in_ns(ns: &str, program: &str, args: &[&str]) -> io::Result<Output> {
    command_output_with_budget(ns, program, args, &[], crate::host_command::PROBE_BUDGET)
}

pub fn command_status_in_ns(ns: &str, program: &str, args: &[&str]) -> io::Result<ExitStatus> {
    command_output_with_stdin_in_ns(ns, program, args, &[]).map(|output| output.status)
}

pub fn command_output_with_stdin_in_ns(
    ns: &str,
    program: &str,
    args: &[&str],
    stdin: &[u8],
) -> io::Result<Output> {
    command_output_with_budget(
        ns,
        program,
        args,
        stdin,
        crate::host_command::MUTATION_BUDGET,
    )
}

fn command_output_with_budget(
    ns: &str,
    program: &str,
    args: &[&str],
    stdin: &[u8],
    budget: std::time::Duration,
) -> io::Result<Output> {
    let program = program.to_string();
    let args = owned_args(args);
    let stdin = stdin.to_vec();
    run_in_netns(ns, move || {
        crate::host_command::output(Command::new(&program).args(&args), budget, &stdin)
    })
}

pub fn default_iface(ns: Option<&str>) -> Result<String, DefaultIfaceError> {
    let read = || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let route = RouteMessageBuilder::<Ipv4Addr>::new().build();
                let mut routes = handle.route().get(route).execute();
                while let Some(route) = routes
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump routes: {e}"))?
                {
                    if route.header.destination_prefix_length != 0 {
                        continue;
                    }
                    if let Some(index) = route.attributes.iter().find_map(route_oif) {
                        return link_name_by_index(&handle, index).await?.ok_or_else(|| {
                            format!("default route output interface {index} not found")
                        });
                    }
                }
                Err("default network interface not found".to_string())
            })
            .await
        })
    };

    if let Some(ns) = ns {
        run_in_netns(ns, move || read().map_err(DefaultIfaceError::Other))
    } else {
        read().map_err(DefaultIfaceError::Other)
    }
}

/// The first IPv4 address in the named network namespace `ns`, in interface
/// index order, that is neither loopback nor link-local, on a non-loopback
/// interface whose name does not start with `skip_link_prefix`.
pub fn external_ipv4(ns: &str, skip_link_prefix: &str) -> Result<Ipv4Addr, DefaultIfaceError> {
    let skip_link_prefix = skip_link_prefix.to_string();
    run_in_netns(ns, move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let mut links = Vec::new();
                let mut dump = handle.link().get().execute();
                while let Some(link) = dump
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump links: {e}"))?
                {
                    let skipped_link = link.attributes.iter().any(|attr| {
                        matches!(attr, LinkAttribute::IfName(name) if name.starts_with(&skip_link_prefix))
                    });
                    if !link.header.flags.contains(LinkFlags::Loopback) && !skipped_link {
                        links.push(link.header.index);
                    }
                }
                links.sort_unstable();
                for index in links {
                    let mut addresses = handle
                        .address()
                        .get()
                        .set_link_index_filter(index)
                        .execute();
                    while let Some(address) = addresses
                        .try_next()
                        .await
                        .map_err(|e| format!("failed to dump addresses of link {index}: {e}"))?
                    {
                        let local = address.attributes.iter().find_map(|attr| match attr {
                            AddressAttribute::Local(IpAddr::V4(ip)) => Some(*ip),
                            _ => None,
                        });
                        let ip = local.or_else(|| {
                            address.attributes.iter().find_map(|attr| match attr {
                                AddressAttribute::Address(IpAddr::V4(ip)) => Some(*ip),
                                _ => None,
                            })
                        });
                        if let Some(ip) = ip.filter(|ip| !ip.is_loopback() && !ip.is_link_local()) {
                            return Ok(ip);
                        }
                    }
                }
                Err("no external IPv4 address".to_string())
            })
            .await
        })
        .map_err(DefaultIfaceError::Other)
    })
}

/// Whether the named network namespace `name` exists. A name [`netns_path`]
/// refuses names none.
pub fn ns_exists(name: &str) -> bool {
    if check_netns_name(name).is_err() {
        return false;
    }
    Path::new(&entry_path(name)).exists()
}

pub fn link_exists(name: &str, ns: Option<&str>) -> bool {
    try_link_exists(name, ns).unwrap_or(false)
}

pub fn try_link_exists(name: &str, ns: Option<&str>) -> Result<bool, NetworkProbeError> {
    let name = name.to_string();
    let query_name = name.clone();
    let read = move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                link_index(&handle, &name)
                    .await
                    .map(|index| index.is_some())
            })
            .await
        })
    };

    if let Some(ns) = ns {
        probe_in_netns(ns, read)
    } else {
        read().map_err(|detail| NetworkProbeError::LinkQuery {
            name: query_name,
            detail,
        })
    }
}

/// Returns the configured owner UID and group GID of the TUN/TAP link `name`
/// in the named network namespace `ns` (or, without one, the calling thread's),
/// via `RTM_GETLINK`. Returns `Ok(None)` if the link does not exist.
pub fn try_tap_ownership(
    name: &str,
    ns: Option<&str>,
) -> Result<Option<TapOwnership>, NetworkProbeError> {
    let name = name.to_string();
    let query_name = name.clone();
    let read = move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                link_message(&handle, &name)
                    .await
                    .map(|link| link.map(|msg| parse_tap_ownership(&msg.attributes)))
            })
            .await
        })
    };

    if let Some(ns) = ns {
        probe_in_netns(ns, read)
    } else {
        read().map_err(|detail| NetworkProbeError::LinkQuery {
            name: query_name,
            detail,
        })
    }
}

pub(super) fn parse_tap_ownership(attributes: &[LinkAttribute]) -> TapOwnership {
    let mut ownership = TapOwnership {
        owner: None,
        group: None,
    };
    for attr in attributes {
        let LinkAttribute::LinkInfo(infos) = attr else {
            continue;
        };
        for info in infos {
            let LinkInfo::Data(InfoData::Tun(nlas)) = info else {
                continue;
            };
            for nla in nlas {
                if nla.value_len() == 4 {
                    let mut bytes = [0u8; 4];
                    nla.emit_value(&mut bytes);
                    let id = u32::from_ne_bytes(bytes);
                    match nla.kind() {
                        IFLA_TUN_OWNER => ownership.owner = Some(id),
                        IFLA_TUN_GROUP => ownership.group = Some(id),
                        _ => {}
                    }
                }
            }
        }
    }
    ownership
}

/// Whether a host route, a /32 route to `dest` through the link `link`,
/// exists in the named network namespace `ns` or, without one, the calling
/// thread's. A missing link has no route.
pub fn try_link_host_route_exists(
    link: &str,
    dest: Ipv4Addr,
    ns: Option<&str>,
) -> Result<bool, NetworkProbeError> {
    let link = link.to_string();
    let read = move || {
        block_on_netlink(async move {
            with_handle(|handle| async move {
                let oif = match link_index(&handle, &link).await {
                    Ok(Some(index)) => index,
                    Ok(None) => return Ok(false),
                    Err(error) => return Err(error),
                };
                let route = RouteMessageBuilder::<Ipv4Addr>::new().build();
                let mut routes = handle.route().get(route).execute();
                while let Some(route) = routes
                    .try_next()
                    .await
                    .map_err(|e| format!("failed to dump routes: {e}"))?
                {
                    if route.header.destination_prefix_length == 32
                        && route
                            .attributes
                            .iter()
                            .any(|attr| route_destination(attr) == Some(dest))
                        && route
                            .attributes
                            .iter()
                            .any(|attr| route_oif(attr) == Some(oif))
                    {
                        return Ok(true);
                    }
                }
                Ok(false)
            })
            .await
        })
    };

    if let Some(ns) = ns {
        probe_in_netns(ns, read)
    } else {
        read().map_err(|detail| NetworkProbeError::RouteDump { detail })
    }
}

/// Whether a default route of the calling thread's network namespace leaves
/// through a link whose name starts with one of `link_prefixes`.
pub fn try_root_default_route_uses_link(link_prefixes: &[&str]) -> Result<bool, NetworkProbeError> {
    let link_prefixes: Vec<String> = link_prefixes
        .iter()
        .map(|prefix| prefix.to_string())
        .collect();
    block_on_netlink(async move {
        with_handle(|handle| async move {
            let route = RouteMessageBuilder::<Ipv4Addr>::new().build();
            let mut routes = handle.route().get(route).execute();
            while let Some(route) = routes
                .try_next()
                .await
                .map_err(|e| format!("failed to dump routes: {e}"))?
            {
                if route.header.destination_prefix_length != 0 {
                    continue;
                }
                let Some(index) = route.attributes.iter().find_map(route_oif) else {
                    continue;
                };
                let Some(name) = link_name_by_index(&handle, index).await? else {
                    continue;
                };
                if link_prefixes
                    .iter()
                    .any(|prefix| name.starts_with(prefix.as_str()))
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
    })
    .map_err(|detail| NetworkProbeError::RootDefaultRoute { detail })
}

/// Reads the sysctl `key`, in the named network namespace `ns` or, without
/// one, the calling thread's. A key is a sysctl name spelled with `.`
/// (`net.ipv4.ip_forward`) or `/` (`net/ipv4/conf/all/rp_filter`) between its
/// pieces; each `.` becomes `/` under `/proc/sys`. An empty key, one with a
/// NUL, and one with an empty piece (a leading, trailing or doubled `.` or
/// `/`, which covers `..`) is refused before any namespace is entered.
pub fn read_sysctl(ns: Option<&str>, key: &str) -> Result<String, String> {
    check_sysctl_key(key)?;
    let path = sysctl_path(key);
    let read = move || {
        fs::read_to_string(&path)
            .map_err(|e| format!("failed to read sysctl {}: {e}", path.display()))
    };

    if let Some(ns) = ns {
        run_in_netns(ns, read)
    } else {
        read()
    }
}

/// Writes `value` to the sysctl `key`, in the named network namespace `ns`
/// or, without one, the calling thread's. A key is spelled and refused as
/// [`read_sysctl`] says, before any namespace is entered.
pub fn write_sysctl(ns: Option<&str>, key: &str, value: &str) -> Result<(), String> {
    check_sysctl_key(key)?;
    let path = sysctl_path(key);
    let value = value.to_string();
    let write = move || {
        fs::write(&path, &value)
            .map_err(|e| format!("failed to write sysctl {}={value}: {e}", path.display()))
    };

    if let Some(ns) = ns {
        run_in_netns(ns, write)
    } else {
        write()
    }
}

async fn add_route_to_link(
    handle: &Handle,
    destination: Ipv4Addr,
    prefix: u8,
    oif: u32,
) -> Result<(), String> {
    let route = RouteMessageBuilder::<Ipv4Addr>::new()
        .destination_prefix(destination, prefix)
        .output_interface(oif)
        .scope(RouteScope::Link)
        .build();
    handle
        .route()
        .add(route)
        .replace()
        .execute()
        .await
        .map_err(|e| format!("failed to add route {destination}/{prefix}: {e}"))
}

async fn add_default_route(handle: &Handle, gateway: Ipv4Addr) -> Result<(), String> {
    let route = RouteMessageBuilder::<Ipv4Addr>::new()
        .destination_prefix(Ipv4Addr::UNSPECIFIED, 0)
        .gateway(gateway)
        .build();
    handle
        .route()
        .add(route)
        .replace()
        .execute()
        .await
        .map_err(|e| format!("failed to add default route via {gateway}: {e}"))
}

async fn set_link_up(handle: &Handle, index: u32, name: &str) -> Result<(), String> {
    handle
        .link()
        .set(LinkUnspec::new_with_index(index).up().build())
        .execute()
        .await
        .map_err(|e| format!("failed to set link {name} up: {e}"))
}

async fn require_link_index(handle: &Handle, name: &str) -> Result<u32, String> {
    link_index(handle, name)
        .await?
        .ok_or_else(|| format!("link {name} not found"))
}

async fn link_message(handle: &Handle, name: &str) -> Result<Option<LinkMessage>, String> {
    let mut links = handle.link().get().match_name(name.to_string()).execute();
    match links.try_next().await {
        Ok(link) => Ok(link),
        Err(rtnetlink::Error::NetlinkError(error))
            if error
                .code
                .is_some_and(|code| code.get().abs() == libc::ENODEV) =>
        {
            Ok(None)
        }
        Err(error) => Err(format!("failed to query link {name}: {error}")),
    }
}

async fn link_index(handle: &Handle, name: &str) -> Result<Option<u32>, String> {
    link_message(handle, name)
        .await
        .map(|link| link.map(|link| link.header.index))
}

async fn link_name_by_index(handle: &Handle, index: u32) -> Result<Option<String>, String> {
    let mut links = handle.link().get().match_index(index).execute();
    let Some(link) = links
        .try_next()
        .await
        .map_err(|e| format!("failed to query link index {index}: {e}"))?
    else {
        return Ok(None);
    };
    Ok(link.attributes.iter().find_map(|attr| {
        if let LinkAttribute::IfName(name) = attr {
            Some(name.clone())
        } else {
            None
        }
    }))
}

async fn with_handle<F, Fut, T>(f: F) -> Result<T, String>
where
    F: FnOnce(Handle) -> Fut,
    Fut: Future<Output = Result<T, String>>,
{
    let (connection, handle, _) =
        new_connection().map_err(|e| format!("failed to open rtnetlink socket: {e}"))?;
    let connection_task = tokio::spawn(connection);
    let result = f(handle).await;
    connection_task.abort();
    result
}

pub(super) fn block_on_netlink<F, T>(future: F) -> Result<T, String>
where
    F: Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    if IN_NETNS_THREAD.with(Cell::get) {
        // A runtime already running here is a [`with_netlink`] callback's;
        // blocking on another inside it would panic.
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err("netlink call made from inside a netlink callback".to_string());
        }
        return run_netlink_runtime(future);
    }

    if tokio::runtime::Handle::try_current().is_ok() {
        return thread::spawn(move || run_netlink_runtime(future))
            .join()
            .map_err(|_| "netlink runtime thread panicked".to_string())?;
    }

    run_netlink_runtime(future)
}

fn run_netlink_runtime<F, T>(future: F) -> Result<T, String>
where
    F: Future<Output = Result<T, String>>,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|e| format!("failed to build netlink runtime: {e}"))?
        .block_on(async {
            tokio::time::timeout(NETLINK_TIMEOUT, future)
                .await
                .map_err(|_| {
                    format!(
                        "netlink operation timed out after {}s",
                        NETLINK_TIMEOUT.as_secs()
                    )
                })?
        })
}

/// Runs `f` with one rtnetlink connection, on a runtime of its own, within
/// one timeout that covers every request `f` makes. Inside [`run_in_netns`]
/// it runs on the entered thread, so the requests are made in that namespace;
/// elsewhere, in the calling thread's. `f` borrows the connection for the
/// future it returns, which is all the connection lives for.
///
/// `f` must not call the functions of this crate that open a connection of
/// their own ([`try_link_exists`], [`delete_link`], `with_netlink` itself and
/// the like). Such a call that names no namespace returns an error when `f`
/// runs on a thread [`run_in_netns`] entered (the `bool` probes, such as
/// [`link_exists`], report it as `false`); any other such call runs on another
/// thread while this connection's runtime waits.
pub fn with_netlink<F, T>(f: F) -> Result<T, String>
where
    F: for<'a> FnOnce(&'a Netlink) -> Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>
        + Send
        + 'static,
    T: Send + 'static,
{
    block_on_netlink(async move {
        with_handle(|handle| async move {
            let netlink = Netlink { handle };
            f(&netlink).await
        })
        .await
    })
}

/// The rtnetlink connection [`with_netlink`] lends its closure for one call.
/// Each method sends one request and waits for the kernel's answer.
pub struct Netlink {
    handle: Handle,
}

/// An rtnetlink request the kernel refused or that could not be sent; it
/// displays as the underlying error does.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct NetlinkError(rtnetlink::Error);

impl Netlink {
    /// `RTM_GETLINK` for the link named `name`. A missing link (`ENODEV`)
    /// is `Ok(None)`.
    pub async fn link_index(&self, name: &str) -> Result<Option<u32>, String> {
        link_index(&self.handle, name).await
    }

    /// `RTM_GETLINK` for the link named `name`. A missing link is
    /// `Err("link {name} not found")`.
    pub async fn require_link_index(&self, name: &str) -> Result<u32, String> {
        require_link_index(&self.handle, name).await
    }

    /// `RTM_SETLINK` setting `IFF_UP` on the link `index`; `name` is only for
    /// the message. A missing link is the kernel's error.
    pub async fn set_link_up(&self, index: u32, name: &str) -> Result<(), String> {
        set_link_up(&self.handle, index, name).await
    }

    /// `RTM_NEWLINK` with `NLM_F_CREATE | NLM_F_EXCL` for the veth pair
    /// `name`/`peer`. An existing link of either name is the kernel's error.
    pub async fn add_veth(&self, name: &str, peer: &str) -> Result<(), NetlinkError> {
        self.handle
            .link()
            .add(LinkVeth::new(name, peer).build())
            .execute()
            .await
            .map_err(NetlinkError)
    }

    /// `RTM_SETLINK` moving the link `index` into the network namespace that
    /// `netns` is open on. A missing link is the kernel's error. The request
    /// names the namespace by this descriptor's number, and the connection
    /// sends it when the callback next yields: await the call to completion,
    /// and do not drop its future while `netns` could be closed.
    pub async fn move_link_to_netns(
        &self,
        index: u32,
        netns: &fs::File,
    ) -> Result<(), NetlinkError> {
        self.handle
            .link()
            .set(
                LinkUnspec::new_with_index(index)
                    .setns_by_fd(netns.as_raw_fd())
                    .build(),
            )
            .execute()
            .await
            .map_err(NetlinkError)
    }

    /// `RTM_NEWADDR` with `NLM_F_CREATE | NLM_F_REPLACE` adding
    /// `address`/`prefix_len` to the link `index`. A missing link is the
    /// kernel's error.
    pub async fn replace_address(
        &self,
        index: u32,
        address: IpAddr,
        prefix_len: u8,
    ) -> Result<(), NetlinkError> {
        self.handle
            .address()
            .add(index, address, prefix_len)
            .replace()
            .execute()
            .await
            .map_err(NetlinkError)
    }

    /// `RTM_NEWROUTE` with `NLM_F_CREATE | NLM_F_REPLACE`: a link-scope route
    /// to `dest`/`prefix_len` through the link `oif`. A missing link is the
    /// kernel's error.
    pub async fn add_route_to_link(
        &self,
        dest: Ipv4Addr,
        prefix_len: u8,
        oif: u32,
    ) -> Result<(), String> {
        add_route_to_link(&self.handle, dest, prefix_len, oif).await
    }

    /// `RTM_NEWROUTE` with `NLM_F_CREATE | NLM_F_REPLACE`: the IPv4 default
    /// route via `gateway`. An unreachable gateway is the kernel's error.
    pub async fn add_default_route(&self, gateway: Ipv4Addr) -> Result<(), String> {
        add_default_route(&self.handle, gateway).await
    }

    /// `RTM_DELROUTE` for the link-scope route to `dest`/`prefix_len` through
    /// the link `oif`. A missing route (`ESRCH`) is the kernel's error.
    pub async fn delete_link_route(
        &self,
        dest: Ipv4Addr,
        prefix_len: u8,
        oif: u32,
    ) -> Result<(), NetlinkError> {
        let route = RouteMessageBuilder::<Ipv4Addr>::new()
            .destination_prefix(dest, prefix_len)
            .output_interface(oif)
            .scope(RouteScope::Link)
            .build();
        self.handle
            .route()
            .del(route)
            .execute()
            .await
            .map_err(NetlinkError)
    }
}

/// Keeps a namespace-entry failure typed so a probe can report a missing or
/// unmounted /run/netns entry apart from every other failure.
enum NamespaceProbeError {
    Enter(NetnsEnterError),
    Probe(String),
}

impl From<NetnsEnterError> for NamespaceProbeError {
    fn from(error: NetnsEnterError) -> Self {
        Self::Enter(error)
    }
}

fn probe_in_netns<T: Send + 'static>(
    ns: &str,
    read: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, NetworkProbeError> {
    run_in_netns(ns, move || read().map_err(NamespaceProbeError::Probe)).map_err(|error| {
        let ns = ns.to_string();
        match error {
            NamespaceProbeError::Enter(error) if error.is_target_missing() => {
                NetworkProbeError::NamespaceMissing {
                    ns,
                    detail: error.to_string(),
                }
            }
            NamespaceProbeError::Enter(error) => NetworkProbeError::Namespace {
                ns,
                detail: error.to_string(),
            },
            NamespaceProbeError::Probe(detail) => NetworkProbeError::Namespace { ns, detail },
        }
    })
}

/// Runs `f` on a thread of its own that has entered the named network
/// namespace `ns`, then returns that thread to the namespace it started in.
/// Threads and processes `f` starts inherit the namespace, and
/// [`with_netlink`] called from `f` runs on this thread, so its requests are
/// made in `ns`. A name [`netns_path`] refuses fails as
/// [`NetnsEnterError::OpenTarget`] with [`io::ErrorKind::InvalidInput`].
pub fn run_in_netns<F, T, E>(ns: &str, f: F) -> Result<T, E>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: From<NetnsEnterError> + Send + 'static,
{
    if let Err(source) = check_netns_name(ns) {
        return Err(E::from(NetnsEnterError::OpenTarget {
            path: entry_path(ns),
            source,
        }));
    }
    let ns = ns.to_string();
    let thread_ns = ns.clone();
    thread::spawn(move || {
        let target_path = entry_path(&thread_ns);
        let target = fs::File::open(&target_path).map_err(|source| {
            E::from(NetnsEnterError::OpenTarget {
                path: target_path.clone(),
                source,
            })
        })?;
        run_entered(&target_path, &target, f)
    })
    .join()
    .map_err(|_| E::from(NetnsEnterError::ThreadPanicked { ns }))?
}

/// Runs `program` in the namespace `netns` pins, so a namespace removed or
/// renamed meanwhile is never confused with another.
pub fn command_output_in_pinned_ns(
    netns: &fs::File,
    program: &str,
    args: &[&str],
    stdin: &[u8],
    budget: Duration,
) -> io::Result<Output> {
    let path = format!("/proc/self/fd/{}", netns.as_raw_fd());
    let run = || crate::host_command::output(Command::new(program).args(args), budget, stdin);
    // A thread of its own, so a failed restore never strands a caller's thread.
    thread::scope(|scope| {
        scope
            .spawn(|| run_entered(&path, netns, run))
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("pinned namespace thread panicked")))
    })
}

/// Runs `f` with this thread in `target`'s network namespace, then returns it
/// to the namespace it started in.
fn run_entered<T, E: From<NetnsEnterError>>(
    path: &str,
    target: &fs::File,
    f: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let original = fs::File::open("/proc/thread-self/ns/net")
        .map_err(|source| E::from(NetnsEnterError::OpenCurrent { source }))?;
    enter_netns_file(path, target).map_err(E::from)?;
    IN_NETNS_THREAD.with(|cell| cell.set(true));
    let result = f();
    IN_NETNS_THREAD.with(|cell| cell.set(false));
    let restore_result =
        setns_file(&original).map_err(|detail| E::from(NetnsEnterError::SetNs { detail }));
    match (result, restore_result) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(err), _) => Err(err),
        (Ok(_), Err(err)) => Err(err),
    }
}

/// Enter the namespace an opened /run/netns entry names. Removing a named
/// namespace unmounts the entry before unlinking it; an entry opened in
/// between is a plain file, which setns refuses. The kernel refuses it with
/// EINVAL, but a seccomp filter can refuse setns first, so a refusal is
/// classified by the file rather than the errno.
pub(super) fn enter_netns_file(path: &str, target: &fs::File) -> Result<(), NetnsEnterError> {
    match setns(target, CloneFlags::CLONE_NEWNET) {
        Ok(()) => Ok(()),
        Err(_)
            if nix::sys::statfs::fstatfs(target)
                .is_ok_and(|stat| stat.filesystem_type() != nix::sys::statfs::NSFS_MAGIC) =>
        {
            Err(NetnsEnterError::TargetUnmounted {
                path: path.to_string(),
            })
        }
        Err(error) => Err(NetnsEnterError::SetNs {
            detail: format!("failed to switch network namespace: {error}"),
        }),
    }
}

fn setns_file(file: &fs::File) -> Result<(), String> {
    setns(file, CloneFlags::CLONE_NEWNET)
        .map_err(|error| format!("failed to switch network namespace: {error}"))
}

/// Creates (or re-opens an existing unattached) persistent TAP device `name` in
/// the calling thread's network namespace, owned by `owner:group` so an
/// unprivileged process running as that UID/GID can attach without
/// `CAP_NET_ADMIN` (required on Linux kernels with the CVE-2026-99281 fix).
/// It outlives the descriptor that created it, until something deletes the link.
pub fn create_persistent_tap(name: &str, owner: u32, group: u32) -> Result<(), String> {
    check_tap_name(name)?;

    let tun = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/net/tun")
        .map_err(|e| format!("failed to open /dev/net/tun: {e}"))?;

    let mut req = libc::ifreq {
        ifr_name: [0; libc::IFNAMSIZ],
        ifr_ifru: libc::__c_anonymous_ifr_ifru {
            ifru_flags: (libc::IFF_TAP | libc::IFF_NO_PI) as libc::c_short,
        },
    };
    for (idx, byte) in name.as_bytes().iter().enumerate() {
        if let Some(slot) = req.ifr_name.get_mut(idx) {
            *slot = *byte as libc::c_char;
        }
    }

    // SAFETY: `tun` is an open /dev/net/tun fd and `req` points to a valid
    // full kernel ifreq buffer, including its union, for TUNSETIFF output.
    if unsafe { libc::ioctl(tun.as_raw_fd(), libc::TUNSETIFF, &mut req) } != 0 {
        return Err(format!(
            "failed to create tap device {name}: {}",
            io::Error::last_os_error()
        ));
    }

    // Set owner and group before persisting so a failure on a newly created
    // TAP cleans up the device when `tun` is dropped instead of leaking an
    // ownerless persistent link.
    let owner_arg = libc::c_ulong::from(owner);
    // SAFETY: `tun` is the fd returned by TUNSETIFF above; TUNSETOWNER takes
    // the numeric UID by value.
    if unsafe { libc::ioctl(tun.as_raw_fd(), libc::TUNSETOWNER, owner_arg) } != 0 {
        return Err(format!(
            "failed to set owner {owner} on tap device {name}: {}",
            io::Error::last_os_error()
        ));
    }

    let group_arg = libc::c_ulong::from(group);
    // SAFETY: `tun` is the fd returned by TUNSETIFF above; TUNSETGROUP takes
    // the numeric GID by value.
    if unsafe { libc::ioctl(tun.as_raw_fd(), libc::TUNSETGROUP, group_arg) } != 0 {
        return Err(format!(
            "failed to set group {group} on tap device {name}: {}",
            io::Error::last_os_error()
        ));
    }

    let persist: libc::c_int = 1;
    // SAFETY: `tun` is the fd returned by TUNSETIFF above; TUNSETPERSIST
    // takes an integer flag by value.
    if unsafe { libc::ioctl(tun.as_raw_fd(), libc::TUNSETPERSIST, persist) } != 0 {
        return Err(format!(
            "failed to persist tap device {name}: {}",
            io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Refuses a TAP device name the kernel would not take as given: one too
/// long for an interface name, an empty one, one with a NUL, or a name
/// template (a `%`).
pub(super) fn check_tap_name(name: &str) -> Result<(), String> {
    if name.len() >= libc::IFNAMSIZ {
        return Err(format!("tap device name {name} is too long"));
    }
    if name.is_empty() || name.contains(['\0', '%']) {
        return Err(format!("invalid tap device name {name:?}"));
    }
    Ok(())
}

fn bind_mount(source: &str, target: &str) -> Result<(), String> {
    mount(
        Some(source),
        target,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .map_err(|error| format!("failed to bind mount namespace: {error}"))
}

fn route_oif(attr: &RouteAttribute) -> Option<u32> {
    if let RouteAttribute::Oif(index) = attr {
        Some(*index)
    } else {
        None
    }
}

fn route_destination(attr: &RouteAttribute) -> Option<Ipv4Addr> {
    if let RouteAttribute::Destination(RouteAddress::Inet(addr)) = attr {
        Some(*addr)
    } else {
        None
    }
}

fn route_table(route: &RouteMessage) -> Option<u32> {
    route
        .attributes
        .iter()
        .find_map(|attr| {
            if let RouteAttribute::Table(table) = attr {
                Some(*table)
            } else {
                None
            }
        })
        .or_else(|| Some(route.header.table.into()))
}

fn rule_fwmark(rule: &RuleMessage) -> Option<u32> {
    rule.attributes.iter().find_map(|attr| {
        if let RuleAttribute::FwMark(mark) = attr {
            Some(*mark)
        } else {
            None
        }
    })
}

fn rule_table(rule: &RuleMessage) -> Option<u32> {
    rule.attributes
        .iter()
        .find_map(|attr| {
            if let RuleAttribute::Table(table) = attr {
                Some(*table)
            } else {
                None
            }
        })
        .or_else(|| Some(rule.header.table.into()))
}

/// Refuses a sysctl key whose path would not stay under `/proc/sys`: an
/// empty key, one with a NUL, or one with an empty piece between separators.
pub(super) fn check_sysctl_key(key: &str) -> Result<(), String> {
    if key.contains('\0') || key.split(['.', '/']).any(str::is_empty) {
        return Err(format!("invalid sysctl key {key:?}"));
    }
    Ok(())
}

pub(super) fn sysctl_path(key: &str) -> std::path::PathBuf {
    Path::new("/proc/sys").join(key.replace('.', "/"))
}

/// The path of the named network namespace `ns` under `/run/netns`. `ns` must
/// be exactly one normal path component: not empty, not `.` or `..`, and
/// without `/` or NUL. Any other name is refused with
/// [`io::ErrorKind::InvalidInput`].
pub fn netns_path(ns: &str) -> io::Result<String> {
    check_netns_name(ns)?;
    Ok(entry_path(ns))
}

/// Refuses a namespace name that is not exactly one normal path component:
/// empty, `.`, `..`, or containing `/` or NUL. Every public function that
/// turns a name into a path calls this first.
pub(super) fn check_netns_name(ns: &str) -> io::Result<()> {
    if ns.is_empty() || ns == "." || ns == ".." || ns.contains(['/', '\0']) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid network namespace name {ns:?}"),
        ));
    }
    Ok(())
}

/// The entry `ns` names in the namespace directory, unchecked: do not open,
/// create or remove the result unless [`check_netns_name`] accepted `ns`.
fn entry_path(ns: &str) -> String {
    format!("{NETNS_DIR}/{ns}")
}

fn owned_args(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| (*arg).to_string()).collect()
}
