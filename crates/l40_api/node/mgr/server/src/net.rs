use crate::host_command::Command;
use pplx_space_linux_ids::LinuxNetworkSlot;
use std::io;
use std::process::{ExitStatus, Output};
use std::sync::OnceLock;

pub use native::NAMESPACE_ICMP_RATEMASK;
use pplx_space_host_layout::paths::SANDBOX_NETNS_DIR_ENV;
use pplx_space_netns::RUN_NETNS;
pub(crate) use pplx_space_netns::is_namespace_missing_io_error;
use pplx_space_netns::is_transient_io_error;
pub use pplx_space_netns::{
    DefaultIfaceError, Netns, NetnsEnterError, NetworkErrorPersistence, NetworkOpError,
    NetworkProbeError,
};

pub const DEFAULT_MAX_SLOTS: u32 = 300;
pub const SANDBOX_UID_RANGE_START: u32 = pplx_space_host_layout::gateway::SANDBOX_UID_BASE;

#[derive(Debug, thiserror::Error)]
pub enum NetworkTeardownError {
    #[error(transparent)]
    Probe(#[from] NetworkProbeError),
    #[error("network teardown left {resource}")]
    Remaining { resource: String },
    #[error("network teardown ingress cleanup failed: {0}")]
    Ingress(#[from] crate::firewall::FirewallError),
}

impl NetworkTeardownError {
    fn is_namespace_missing(&self) -> bool {
        match self {
            Self::Probe(NetworkProbeError::NamespaceMissing { .. }) => true,
            Self::Ingress(error) => error.is_namespace_missing(),
            Self::Probe(_) | Self::Remaining { .. } => false,
        }
    }
}

fn require_network_absent(
    resource: String,
    present: Result<bool, NetworkProbeError>,
) -> Result<(), NetworkTeardownError> {
    if present? {
        return Err(NetworkTeardownError::Remaining { resource });
    }
    Ok(())
}

fn try_namespace_exists(ns: Netns<'_>) -> Result<bool, NetworkProbeError> {
    let error = |detail: String| NetworkProbeError::Namespace {
        ns: ns.name().to_owned(),
        detail,
    };
    let path = pplx_space_netns::netns_path(ns).map_err(|e| error(e.to_string()))?;
    std::path::Path::new(&path)
        .try_exists()
        .map_err(|e| error(e.to_string()))
}

static SANDBOX_NETNS_DIR: OnceLock<String> = OnceLock::new();

#[derive(Debug, thiserror::Error)]
#[error("{SANDBOX_NETNS_DIR_ENV}={value:?} {reason}")]
pub struct InvalidSandboxNetnsDir {
    value: String,
    reason: &'static str,
}

/// Reads [`SANDBOX_NETNS_DIR_ENV`] once at startup, before any namespace work.
/// Set, every sandbox namespace lives in that directory instead of
/// /run/netns, and it is declared the directory only they occupy.
pub(crate) fn configure_sandbox_netns_dir() -> Result<(), InvalidSandboxNetnsDir> {
    let raw = std::env::var_os(SANDBOX_NETNS_DIR_ENV);
    let value = raw.as_ref().map(|raw| {
        raw.to_str().ok_or_else(|| InvalidSandboxNetnsDir {
            value: raw.to_string_lossy().into_owned(),
            reason: "is not UTF-8",
        })
    });
    let dir = parse_sandbox_netns_dir(
        value.transpose()?,
        std::path::Path::new(RUN_NETNS),
        cfg!(target_os = "linux"),
    )?;
    tracing::info!(
        setting = SANDBOX_NETNS_DIR_ENV,
        raw = ?raw,
        managed_dir = ?dir,
        "resolved the sandbox network namespace directory; unset keeps sandbox namespaces in \
         /run/netns and declares no managed directory"
    );
    if let Some(dir) = dir {
        SANDBOX_NETNS_DIR
            .set(dir)
            .map_err(|value| InvalidSandboxNetnsDir {
                value,
                reason: "was already applied",
            })?;
    }
    Ok(())
}

/// The directory `value` names, if set: an existing absolute directory,
/// spelled without `.`, `..` or a repeated or trailing `/`, that neither is,
/// contains nor lies in `host_dir`, where CNI keeps its namespaces.
fn parse_sandbox_netns_dir(
    value: Option<&str>,
    host_dir: &std::path::Path,
    linux: bool,
) -> Result<Option<String>, InvalidSandboxNetnsDir> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let invalid = |reason| InvalidSandboxNetnsDir {
        value: value.to_owned(),
        reason,
    };
    if !linux {
        return Err(invalid("is supported only on Linux"));
    }
    if !pplx_space_host_layout::paths::is_plain_absolute_path(value) {
        return Err(invalid(
            "must be an absolute path without `.`, `..`, or a repeated or trailing `/`",
        ));
    }
    let dir = std::fs::canonicalize(value)
        .ok()
        .filter(|dir| dir.is_dir())
        .ok_or_else(|| invalid("must name an existing directory"))?;
    // /var/run is usually a link to /run, so compare where both resolve.
    let host = std::fs::canonicalize(host_dir).unwrap_or_else(|_| host_dir.to_path_buf());
    if dir.starts_with(&host) || host.starts_with(&dir) {
        return Err(invalid(
            "must not be, contain or lie in /run/netns, where CNI keeps its namespaces",
        ));
    }
    Ok(Some(value.to_owned()))
}

/// Sets the directory for this test process; nextest runs each test in its own.
#[cfg(test)]
pub(crate) fn set_sandbox_netns_dir_for_test(dir: &str) {
    SANDBOX_NETNS_DIR
        .set(dir.to_owned())
        .expect("one directory per test process");
}

/// The directory only node-manager's sandbox namespaces occupy, if set.
pub fn managed_netns_dir() -> Option<&'static str> {
    SANDBOX_NETNS_DIR.get().map(String::as_str)
}

/// A sandbox namespace node-manager names and owns.
pub fn sandbox_netns(name: &str) -> Netns<'_> {
    Netns::new(managed_netns_dir().unwrap_or(RUN_NETNS), name)
}

/// A namespace CNI or the host owns, such as a pod's.
pub fn host_netns(name: &str) -> Netns<'_> {
    Netns::new(RUN_NETNS, name)
}

/// The path handed to the runtime and in Allocate replies; unset, spelled
/// under /var/run/netns as before.
fn sandbox_ns_path(name: &str) -> String {
    let dir = managed_netns_dir().unwrap_or(pplx_space_host_layout::paths::HOST_NETNS_DIR);
    format!("{dir}/{name}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkSetupDisposition {
    RetryWithCap,
    Quarantine,
}

#[derive(Debug, thiserror::Error)]
pub enum NetworkSetupError {
    #[error("failed to determine default network interface: {source}")]
    DefaultInterface {
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to create network namespace {ns}: {source}")]
    Namespace {
        ns: String,
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to set up host veth pair: {source}")]
    HostVeth {
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to set up sandbox namespace links: {source}")]
    NamespaceLinks {
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to apply firewall rules: {source}")]
    Firewall {
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to apply sysctl {key}: {source}")]
    Sysctl {
        key: &'static str,
        #[source]
        source: NetworkOpError,
    },
    #[error("failed to add host route: {source}")]
    HostRoute {
        #[source]
        source: NetworkOpError,
    },
}

impl NetworkSetupError {
    pub fn disposition(&self) -> NetworkSetupDisposition {
        let source = match self {
            Self::DefaultInterface { source }
            | Self::Namespace { source, .. }
            | Self::HostVeth { source }
            | Self::NamespaceLinks { source }
            | Self::Firewall { source }
            | Self::Sysctl { source, .. }
            | Self::HostRoute { source } => source,
        };
        if source.is_transient() {
            NetworkSetupDisposition::RetryWithCap
        } else {
            NetworkSetupDisposition::Quarantine
        }
    }

    pub fn is_transient(&self) -> bool {
        self.disposition() == NetworkSetupDisposition::RetryWithCap
    }
}

fn is_transient_firewall_stderr(stderr: &str) -> bool {
    stderr.contains("netlink operation timed out")
}

fn classify_firewall_setup_error(error: crate::firewall::FirewallError) -> NetworkOpError {
    match error {
        crate::firewall::FirewallError::ListStart(error)
        | crate::firewall::FirewallError::DeleteStart(error)
        | crate::firewall::FirewallError::Exec(error) => NetworkOpError::from_io_error(error),
        crate::firewall::FirewallError::ReadPreTproxyPolicy { source, .. }
            if is_transient_io_error(&source) =>
        {
            NetworkOpError::transient(source.to_string())
        }
        crate::firewall::FirewallError::ReadPreTproxyPolicy { source, .. } => {
            NetworkOpError::permanent(source.to_string())
        }
        crate::firewall::FirewallError::ListFailed { stderr } => NetworkOpError::transient(stderr),
        error @ crate::firewall::FirewallError::MissingRuleHandle { .. } => {
            NetworkOpError::permanent(error.to_string())
        }
        error @ crate::firewall::FirewallError::GuestL2IngressMissing => {
            NetworkOpError::permanent(error.to_string())
        }
        crate::firewall::FirewallError::Apply { stderr, .. }
            if is_transient_firewall_stderr(&stderr) =>
        {
            NetworkOpError::transient(stderr)
        }
        crate::firewall::FirewallError::Apply { stderr, .. } => NetworkOpError::permanent(stderr),
        crate::firewall::FirewallError::DeleteFailed {
            family,
            table,
            chain,
            handle,
        } => NetworkOpError::permanent(format!(
            "nft delete rule {family} {table} {chain} handle {handle} failed"
        )),
        crate::firewall::FirewallError::ListJson(error) => {
            NetworkOpError::permanent(error.to_string())
        }
    }
}

pub fn sandbox_uid_for_slot(slot: u32) -> u32 {
    SANDBOX_UID_RANGE_START + slot
}

#[derive(Clone, Debug)]
pub struct SlotInfo {
    pub sandbox_id: String,
    pub slot: u32,
    pub generation: u64,
    pub sandbox_uid: u32,
    pub pid: Option<u32>,
    /// If set, the pod's network namespace name (from CNI). The sandbox namespace
    /// bridges to this namespace via a veth pair + MASQUERADE instead of to the
    /// root namespace.
    // TODO: rename to `external_netns`; the node manager needs no pod concept.
    pub pod_netns: Option<String>,
}

impl SlotInfo {
    pub fn slot_label(&self) -> String {
        slot_label(self.slot)
    }

    /// The SPACE-managed sandbox namespace name (always owned by SPACE).
    pub fn ns_name(&self) -> String {
        format!("sns-{}", self.slot_label())
    }

    /// The sandbox namespace path.
    pub fn ns_path(&self) -> String {
        sandbox_ns_path(&self.ns_name())
    }
}

/// Network identity for a sandbox slot. Computes all interface names and IPs.
pub struct NetId {
    pub label: String,
    pub slot: u32,
}

impl NetId {
    pub fn from_slot_info(info: &SlotInfo) -> Self {
        Self::from_slot(info.slot)
    }

    pub fn from_slot(slot: u32) -> Self {
        Self {
            label: slot_label(slot),
            slot,
        }
    }

    pub fn ns(&self) -> String {
        format!("sns-{}", self.label)
    }
    pub fn ns_path(&self) -> String {
        sandbox_ns_path(&self.ns())
    }
    pub fn sveth(&self) -> String {
        format!("{SANDBOX_LINK_PREFIX}{}", self.label)
    }
    pub fn vpeer(&self) -> String {
        format!("vpeer-{}", self.label)
    }
    pub fn sveth_ip(&self) -> String {
        format!(
            "{}/32",
            ipv4_from_offset(SANDBOX_IPV4_BASE, self.ip_slot_offset())
        )
    }
    pub fn vpeer_ip(&self) -> String {
        format!(
            "{}/31",
            ipv4_from_offset(
                SANDBOX_IPV4_BASE,
                VPEER_IPV4_BASE_OFFSET + self.ip_slot_offset() * 2
            )
        )
    }
    pub fn vpeer_ip_bare(&self) -> String {
        ipv4_from_offset(
            SANDBOX_IPV4_BASE,
            VPEER_IPV4_BASE_OFFSET + self.ip_slot_offset() * 2,
        )
    }
    pub fn sveth_ip_bare(&self) -> String {
        ipv4_from_offset(SANDBOX_IPV4_BASE, self.ip_slot_offset())
    }
    fn ip_slot_offset(&self) -> u32 {
        self.slot + 1
    }
    pub fn guest_mac_bytes(&self) -> [u8; 6] {
        let [_, b2, b1, b0] = self.slot.to_be_bytes();
        [0xaa, 0xfc, 0, b2, b1, b0]
    }
    pub fn guest_mac(&self) -> String {
        let [a, b, c, d, e, f] = self.guest_mac_bytes();
        format!("{a:02X}:{b:02X}:{c:02X}:{d:02X}:{e:02X}:{f:02X}")
    }
}

pub fn slot_label(slot: u32) -> String {
    LinuxNetworkSlot::try_from_u32(slot, pplx_space_linux_ids::MAX_LINUX_NETWORK_SLOT + 1)
        .map(|slot| slot.label())
        .unwrap_or_else(|_| format!("{slot:06}"))
}

/// Prefix of the sandbox-side veth node-mgr adds to the pod namespace. The
/// shim's redirect address selection skips the same prefix.
pub(crate) const SANDBOX_LINK_PREFIX: &str = "sveth-";
const SANDBOX_IPV4_BASE: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 12, 0, 0);
const VPEER_IPV4_BASE_OFFSET: u32 = 32_768;
pub const MAX_IPV4_NETWORK_SLOTS: u32 = 16_383;

fn ipv4_from_offset(base: std::net::Ipv4Addr, offset: u32) -> String {
    let base = u32::from(base);
    std::net::Ipv4Addr::from(base + offset).to_string()
}

pub fn is_slot_vpeer_ip(ip: std::net::Ipv4Addr) -> bool {
    let base = u32::from(SANDBOX_IPV4_BASE);
    let Some(offset) = u32::from(ip).checked_sub(base) else {
        return false;
    };
    let first_vpeer_offset = VPEER_IPV4_BASE_OFFSET + 2;
    let last_vpeer_offset = VPEER_IPV4_BASE_OFFSET + MAX_IPV4_NETWORK_SLOTS * 2;
    offset >= first_vpeer_offset && offset <= last_vpeer_offset && offset % 2 == 0
}

pub const SANDBOX_SUBNET: &str = "10.12.0.0";
pub const SANDBOX_SUBNET_PREFIX_LEN: u8 = 16;
pub const GUEST_IP: &str = pplx_space_net_common::guest_link::IPV4_ADDR;
pub const GUEST_GATEWAY: &str = pplx_space_net_common::guest_link::GATEWAY_IPV4_ADDR;
pub const TAP_IP: &str = pplx_space_net_common::guest_link::GATEWAY_IPV4_CIDR;
pub const TAP_DEVICE: &str = "tap0";

static ROOT_DEFAULT_IFACE: OnceLock<String> = OnceLock::new();
static ROOT_IP_FORWARD_ENABLED: OnceLock<()> = OnceLock::new();

/// Set up networking for a sandbox.
///
/// SPACE always creates its own network namespace. When `pod_netns` is provided
/// (CNI/K8s), the veth pair and host-side rules are created in the pod namespace
/// instead of the root namespace. The inner namespace setup is identical in both cases.
///
/// `ns` — the sandbox network namespace name.
/// `pod_netns` — if Some, the pod namespace to bridge to (CNI); if None, root namespace.
pub fn setup_network(
    ns: &str,
    net: &NetId,
    pod_netns: Option<&str>,
) -> Result<(), NetworkSetupError> {
    // Determine the default outgoing interface in the host namespace
    let host_iface = if let Some(pod_ns) = pod_netns {
        get_default_iface_in_ns(pod_ns)
    } else {
        get_default_iface_cached()
    }
    .map_err(|error| NetworkSetupError::DefaultInterface {
        source: NetworkOpError::transient(error.to_string()),
    })?;

    // Always create our own namespace
    native::add_netns(sandbox_netns(ns)).map_err(|source| NetworkSetupError::Namespace {
        ns: ns.to_string(),
        source,
    })?;

    // Create veth pair — in pod namespace (CNI) or root namespace (local)
    native::setup_host_veth(sandbox_netns(ns), net, pod_netns.map(host_netns))
        .map_err(|source| NetworkSetupError::HostVeth { source })?;

    // Inner namespace setup — identical regardless of pod_netns
    native::setup_namespace_links(sandbox_netns(ns), net)
        .map_err(|source| NetworkSetupError::NamespaceLinks { source })?;

    // Host-side rules — in pod namespace or root namespace
    crate::firewall::ensure_host_table(&host_iface, pod_netns).map_err(|error| {
        NetworkSetupError::Firewall {
            source: classify_firewall_setup_error(error),
        }
    })?;
    crate::firewall::setup_namespace_rules(ns, &net.vpeer(), &net.vpeer_ip_bare(), GUEST_IP)
        .map_err(|error| NetworkSetupError::Firewall {
            source: classify_firewall_setup_error(error),
        })?;
    if let Some(pod_ns) = pod_netns {
        native::write_sysctl(Some(host_netns(pod_ns)), "net.ipv4.ip_forward", "1").map_err(
            |detail| NetworkSetupError::Sysctl {
                key: "net.ipv4.ip_forward",
                source: NetworkOpError::permanent(detail),
            },
        )?;
    } else {
        ensure_root_ip_forward().map_err(|detail| NetworkSetupError::Sysctl {
            key: "net.ipv4.ip_forward",
            source: NetworkOpError::permanent(detail),
        })?;
    }
    native::add_host_route(net, pod_netns.map(host_netns))
        .map_err(|source| NetworkSetupError::HostRoute { source })?;
    native::setup_namespace_sysctls(sandbox_netns(ns)).map_err(|detail| {
        NetworkSetupError::Sysctl {
            key: "namespace",
            source: detail,
        }
    })?;
    Ok(())
}

/// Tear down networking for a sandbox.
///
/// `ns` — the sandbox network namespace name.
/// `pod_netns` — if Some, clean up the veth/route in the pod namespace; if None, root namespace.
pub fn teardown_network(
    ns: &str,
    net: &NetId,
    pod_netns: Option<&str>,
) -> Result<(), NetworkTeardownError> {
    crate::firewall::invalidate_host_table(pod_netns);
    finish_network_teardown(
        || teardown_network_links(ns, net, pod_netns),
        || {
            let remove = || {
                crate::firewall::remove_ingress_dnat_rules(
                    pod_netns,
                    crate::firewall::PortSelector::All,
                    "",
                    &net.vpeer_ip_bare(),
                )
                .map_err(NetworkTeardownError::from)
            };
            in_pod_namespace(pod_netns, remove)
        },
    )
}

/// Finish a teardown step that runs inside the sandbox's pod namespace. CNI
/// owns that namespace, and the sveth, host route and ingress rules SPACE adds
/// there go with it. CNI can remove it between the existence probe and the
/// step entering it; that leaves nothing to clean, so the step is done. Only a
/// missing or unmounted /run/netns entry counts: a namespace that exists but
/// cannot be entered, and every failure inside it, still fails the teardown.
fn finish_pod_namespace_step(
    step: impl FnOnce() -> Result<(), NetworkTeardownError>,
) -> Result<(), NetworkTeardownError> {
    match step() {
        Err(error) if error.is_namespace_missing() => Ok(()),
        result => result,
    }
}

/// Run a teardown step in the pod namespace, or on the host without one.
fn in_pod_namespace(
    pod_netns: Option<&str>,
    step: impl FnOnce() -> Result<(), NetworkTeardownError>,
) -> Result<(), NetworkTeardownError> {
    match pod_netns {
        // CNI has removed this namespace; there is no remaining host-side
        // addressable state to clean there. Only a missing /run/netns entry
        // counts as removed, whether seen here or when the step enters the
        // namespace, where an unmounted entry counts too
        // (finish_pod_namespace_step); every other probe error fails the
        // teardown.
        Some(namespace) if !try_namespace_exists(host_netns(namespace))? => Ok(()),
        Some(_) => finish_pod_namespace_step(step),
        None => step(),
    }
}

fn finish_network_teardown(
    links: impl FnOnce() -> Result<(), NetworkTeardownError>,
    ingress: impl FnOnce() -> Result<(), NetworkTeardownError>,
) -> Result<(), NetworkTeardownError> {
    // Independent obligations: a failed link/route probe must not suppress
    // ingress removal. Neither failure permits reuse of the slot identity.
    let links = links();
    let ingress = ingress().inspect_err(|error| {
        tracing::warn!(%error, "network teardown ingress cleanup incomplete");
    });
    links.and(ingress)
}

fn teardown_network_links(
    ns: &str,
    net: &NetId,
    pod_netns: Option<&str>,
) -> Result<(), NetworkTeardownError> {
    let mut removed_leaked_root_peer = false;

    if sandbox_ns_exists(ns) {
        crate::firewall::teardown_namespace_rules(ns);
        log_cleanup_result(
            "delete sandbox tap link",
            native::delete_link(TAP_DEVICE, Some(sandbox_netns(ns))),
        );
        // Always delete the sandbox namespace (SPACE always owns it)
        log_cleanup_result(
            "delete sandbox netns",
            native::delete_netns(sandbox_netns(ns)),
        );
    }

    // Clean up sveth and host route — in pod namespace or root
    if let Some(pod_ns) = pod_netns {
        // Delete sveth in pod namespace (also removes vpeer)
        log_cleanup_result(
            "delete pod namespace sveth",
            native::delete_link(&net.sveth(), Some(host_netns(pod_ns))),
        );
        log_cleanup_result(
            "delete pod namespace host route",
            native::delete_host_route(net, Some(host_netns(pod_ns))),
        );
    } else {
        if link_exists(&net.sveth()) {
            log_cleanup_result(
                "delete root namespace sveth",
                native::delete_link(&net.sveth(), None),
            );
        }
        // Defensive cleanup for malformed slots from failed/incomplete native
        // setup. These objects are namespace-owned and must never live in root.
        let leaked_peer = link_exists(&net.vpeer());
        removed_leaked_root_peer = leaked_peer;
        if leaked_peer {
            log_cleanup_result(
                "delete leaked root vpeer",
                native::delete_link(&net.vpeer(), None),
            );
        }
        if leaked_peer && link_exists(TAP_DEVICE) {
            log_cleanup_result(
                "delete leaked root tap",
                native::delete_link(TAP_DEVICE, None),
            );
        }
        log_cleanup_result(
            "delete root sveth default route",
            native::delete_default_route_for_link(&net.sveth(), None),
        );
        log_cleanup_result(
            "delete root vpeer default route",
            native::delete_default_route_for_link(&net.vpeer(), None),
        );
        log_cleanup_result(
            "delete root host route",
            native::delete_host_route(net, None),
        );
    }

    // Best-effort deletion is not completion evidence. In particular, native
    // route deletion can race or fail after a successful dump. Do not publish
    // missing/ready (and reuse the UID/address) until absence is verified.
    require_network_absent(
        format!("namespace {ns}"),
        try_namespace_exists(sandbox_netns(ns)),
    )?;
    if removed_leaked_root_peer {
        require_network_absent(
            format!("leaked root tap {TAP_DEVICE}"),
            try_link_exists_in(TAP_DEVICE, None),
        )?;
    }
    let verify = || {
        for name in [net.sveth(), net.vpeer()] {
            let present = try_link_exists_in(&name, pod_netns);
            require_network_absent(format!("interface {name}"), present)?;
        }
        require_network_absent(
            format!("route for {}", net.vpeer_ip_bare()),
            try_host_route_exists_in(net, pod_netns),
        )
    };
    in_pod_namespace(pod_netns, verify)
}

fn log_cleanup_result(operation: &str, result: Result<(), String>) {
    if let Err(error) = result {
        tracing::debug!(operation, %error, "best-effort network cleanup failed");
    }
}

/// Reset a reusable network slot in place.
///
/// This preserves the stable namespace/veth/tap objects and only scrubs
/// lease-scoped mutable state, including every SPACE-owned nftables table. If
/// core slot objects are missing, callers should fall back to full teardown +
/// setup.
pub fn reset_network_slot(ns: &str, net: &NetId, pod_netns: Option<&str>) -> Result<(), String> {
    if !sandbox_ns_exists(ns) {
        return Err(format!("missing namespace {ns}"));
    }
    if !link_exists_in(&net.sveth(), pod_netns) {
        return Err(format!("missing host-side interface {}", net.sveth()));
    }
    if !ns_link_exists(ns, &net.vpeer()) {
        return Err(format!("missing namespace interface {}", net.vpeer()));
    }
    if !ns_link_exists(ns, TAP_DEVICE) {
        return Err(format!("missing namespace tap {TAP_DEVICE}"));
    }
    let vpeer_ip = net.vpeer_ip_bare();
    crate::firewall::remove_ingress_dnat_rules(
        pod_netns,
        crate::firewall::PortSelector::All,
        "",
        &vpeer_ip,
    )
    .map_err(|e| e.to_string())?;
    crate::firewall::scrub_namespace_tables(ns).map_err(|e| e.to_string())?;
    clear_tproxy_policy_routing(ns);
    flush_namespace_transient_state(ns);
    native::reset_namespace_links(sandbox_netns(ns), net)?;
    crate::firewall::setup_namespace_rules(ns, &net.vpeer(), &net.vpeer_ip_bare(), GUEST_IP)
        .map_err(|e| e.to_string())?;
    if let Some(pod_ns) = pod_netns {
        native::write_sysctl(Some(host_netns(pod_ns)), "net.ipv4.ip_forward", "1")?;
    } else {
        ensure_root_ip_forward()?;
    }
    native::add_host_route(net, pod_netns.map(host_netns)).map_err(|error| error.to_string())?;
    native::setup_namespace_sysctls(sandbox_netns(ns)).map_err(|error| error.to_string())?;

    Ok(())
}

/// Set up TPROXY rules and policy routing in a namespace for net-gateway.
/// `ns` — the network namespace name.
/// `vpeer` — the vpeer interface name (for inbound DROP rule).
pub fn setup_tproxy(ns: &str, uid: u32, vpeer: &str, dhcp: bool) -> Result<(), String> {
    crate::firewall::setup_netgtw_tproxy_rules(ns, uid, vpeer, dhcp).map_err(|e| e.to_string())?;

    // Use "replace" to be idempotent — the rule/route may already exist if
    // the namespace was reused (e.g., suspend → restore reuses the same ns).
    native::add_tproxy_rule_tolerant(
        sandbox_netns(ns),
        crate::firewall::TPROXY_MARK,
        crate::firewall::TPROXY_RT_TABLE,
    );
    native::replace_tproxy_route(sandbox_netns(ns), crate::firewall::TPROXY_RT_TABLE)?;
    Ok(())
}

fn clear_tproxy_policy_routing(ns: &str) {
    log_cleanup_result(
        "clear tproxy policy routing",
        native::clear_tproxy_policy_routing(
            sandbox_netns(ns),
            crate::firewall::TPROXY_MARK,
            crate::firewall::TPROXY_RT_TABLE,
        ),
    );
}

fn flush_namespace_transient_state(ns: &str) {
    log_cleanup_result(
        "flush namespace neighbours",
        native::flush_neighbours(sandbox_netns(ns)),
    );
}

/// Get the default outgoing interface from the root namespace.
fn get_default_iface() -> Result<String, DefaultIfaceError> {
    native::default_iface(None)
}

pub fn host_network_ready() -> Result<(), String> {
    let iface = get_default_iface().map_err(|error| error.to_string())?;
    if iface == "lo" {
        return Err("default network interface is loopback".to_string());
    }
    if !link_exists(&iface) {
        return Err(format!("default network interface {iface} does not exist"));
    }
    Ok(())
}

fn get_default_iface_cached() -> Result<String, DefaultIfaceError> {
    if let Some(iface) = ROOT_DEFAULT_IFACE.get() {
        return Ok(iface.clone());
    }
    let iface = get_default_iface()?;
    let _ = ROOT_DEFAULT_IFACE.set(iface.clone());
    Ok(iface)
}

fn ensure_root_ip_forward() -> Result<(), String> {
    if ROOT_IP_FORWARD_ENABLED.get().is_some() {
        return Ok(());
    }
    native::write_sysctl(None, "net.ipv4.ip_forward", "1")?;
    let _ = ROOT_IP_FORWARD_ENABLED.set(());
    Ok(())
}

/// Get the default outgoing interface from inside the pod namespace `ns`.
fn get_default_iface_in_ns(ns: &str) -> Result<String, DefaultIfaceError> {
    native::default_iface(Some(host_netns(ns)))
}

/// The address the containerd shim redirects to the node-api proxy in the
/// external namespace `ns`: the first IPv4 address, in interface index order,
/// that is neither loopback nor link-local, on a non-loopback interface. It
/// must match the shim's `podIPFromCurrentNetns`.
pub fn external_ipv4(ns: &str) -> Result<std::net::Ipv4Addr, DefaultIfaceError> {
    native::external_ipv4(host_netns(ns))
}

/// Return the ingress interface to bind host-port DNAT rules to.
///
/// In Kubernetes/CNI mode the DNAT rule lives in the pod namespace, so the
/// namespace's default interface is the external ingress boundary. In local
/// mode the rule lives in the root namespace and uses the root default
/// interface cached during networking setup.
///
/// Returns [`DefaultIfaceError::NetnsMissing`] when the pod namespace's
/// entry is gone, so ExposePort can classify the failure as
/// terminal instead of retryable.
pub fn ingress_iface_for_namespace(ns: Option<&str>) -> Result<String, DefaultIfaceError> {
    match ns {
        Some(ns) => get_default_iface_in_ns(ns),
        None => get_default_iface_cached(),
    }
}

/// Whether the sandbox namespace `name` exists.
pub fn sandbox_ns_exists(name: &str) -> bool {
    native::ns_exists(sandbox_netns(name))
}

/// Whether the pod namespace `name` exists.
pub fn pod_ns_exists(name: &str) -> bool {
    native::ns_exists(host_netns(name))
}

pub fn link_exists(name: &str) -> bool {
    native::link_exists(name, None)
}

/// Check if a link exists — in a pod namespace, or root if None.
pub fn link_exists_in(name: &str, ns: Option<&str>) -> bool {
    native::link_exists(name, ns.map(host_netns))
}

/// In a pod namespace, or root if None.
pub fn try_link_exists_in(name: &str, ns: Option<&str>) -> Result<bool, NetworkProbeError> {
    native::try_link_exists(name, ns.map(host_netns))
}

/// In the sandbox namespace `ns`.
pub fn ns_link_exists(ns: &str, name: &str) -> bool {
    native::link_exists(name, Some(sandbox_netns(ns)))
}

/// In the sandbox namespace `ns`.
pub fn try_ns_link_exists(ns: &str, name: &str) -> Result<bool, NetworkProbeError> {
    native::try_link_exists(name, Some(sandbox_netns(ns)))
}

pub fn host_route_exists(net: &NetId) -> bool {
    host_route_exists_in(net, None)
}

/// Check if the host route exists — in a pod namespace, or root if None.
pub fn host_route_exists_in(net: &NetId, ns: Option<&str>) -> bool {
    native::host_route_exists(net, ns.map(host_netns))
}

pub fn try_host_route_exists_in(net: &NetId, ns: Option<&str>) -> Result<bool, NetworkProbeError> {
    native::try_host_route_exists(net, ns.map(host_netns))
}

pub fn root_default_route_uses_space_link() -> bool {
    native::root_default_route_uses_space_link()
}

pub fn try_root_default_route_uses_space_link() -> Result<bool, NetworkProbeError> {
    native::try_root_default_route_uses_space_link()
}

/// Check if a host nftables rule exists matching a pattern.
pub fn nft_rule_exists(table: &str, chain: &str, pattern: &str) -> bool {
    crate::host_command::output(
        Command::new("nft").args(["list", "chain", "inet", table, chain]),
        crate::host_command::PROBE_BUDGET,
        &[],
    )
    .map(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).contains(pattern))
    .unwrap_or(false)
}

pub(crate) fn command_output_in_ns(
    ns: Netns<'_>,
    program: &str,
    args: &[&str],
) -> io::Result<Output> {
    native::command_output_in_ns(ns, program, args)
}

pub(crate) fn command_status_in_ns(
    ns: Netns<'_>,
    program: &str,
    args: &[&str],
) -> io::Result<ExitStatus> {
    native::command_status_in_ns(ns, program, args)
}

pub(crate) fn command_output_with_stdin_in_ns(
    ns: Netns<'_>,
    program: &str,
    args: &[&str],
    stdin: &[u8],
) -> io::Result<Output> {
    native::command_output_with_stdin_in_ns(ns, program, args, stdin)
}

#[cfg(target_os = "linux")]
pub(crate) fn command_output_in_pinned_ns(
    netns: &std::fs::File,
    program: &str,
    args: &[&str],
    stdin: &[u8],
    budget: std::time::Duration,
) -> io::Result<Output> {
    native::command_output_in_pinned_ns(netns, program, args, stdin, budget)
}

pub fn sysctl_check(key: &str, expected: &str) -> bool {
    native::read_sysctl(None, key)
        .map(|value| value.trim() == expected)
        .unwrap_or(false)
}

pub fn ns_sysctl_check(ns: &str, key: &str, expected: &str) -> bool {
    native::read_sysctl(Some(sandbox_netns(ns)), key)
        .map(|value| value.trim() == expected)
        .unwrap_or(false)
}

pub fn try_ns_sysctl_check(ns: &str, key: &str, expected: &str) -> Result<bool, NetworkProbeError> {
    native::read_sysctl(Some(sandbox_netns(ns)), key)
        .map(|value| value.trim() == expected)
        .map_err(|detail| NetworkProbeError::Sysctl {
            key: key.to_string(),
            detail,
        })
}

#[cfg(target_os = "linux")]
#[path = "net/linux.rs"]
mod native;

#[cfg(not(target_os = "linux"))]
#[path = "net/fallback.rs"]
mod native;

#[cfg(test)]
mod tests;

/// Create a connected descriptor in the lease's namespace, with a bounded
/// connect. Call on the blocking host-work executor, never a Tokio worker.
pub(crate) fn guest_tcp_stream(
    ns: &str,
    port: std::num::NonZeroU16,
) -> io::Result<std::net::TcpStream> {
    native::guest_tcp_stream(sandbox_netns(ns), port)
}

pub(crate) fn guest_dhcp_socket(ns: &str) -> io::Result<std::net::UdpSocket> {
    native::guest_dhcp_socket(sandbox_netns(ns))
}
