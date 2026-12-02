//! Linux network namespaces and the rtnetlink operations made inside them:
//! creating, entering and removing named namespaces in a directory, by
//! convention [`RUN_NETNS`], running a closure or a bounded host command
//! inside one, links, addresses, routes, policy rules, neighbours and sysctls. The error types build on
//! every target; the operations are Linux-only.

use std::io;

/// Where `ip netns` and CNI keep named network namespaces.
pub const RUN_NETNS: &str = "/run/netns";

/// A named network namespace: the entry `name` in the directory `dir`, which
/// a bind mount of the namespace occupies while it exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Netns<'a> {
    dir: &'a str,
    name: &'a str,
}

impl<'a> Netns<'a> {
    pub const fn new(dir: &'a str, name: &'a str) -> Self {
        Self { dir, name }
    }

    pub const fn dir(self) -> &'a str {
        self.dir
    }

    pub const fn name(self) -> &'a str {
        self.name
    }

    /// The entry, unchecked: open, create or remove it only once the name
    /// is known to be one normal path component.
    #[cfg_attr(
        not(target_os = "linux"),
        expect(dead_code, reason = "only the Linux operations open an entry")
    )]
    fn entry(self) -> String {
        format!("{}/{}", self.dir, self.name)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum NetworkProbeError {
    #[error("failed to query link {name}: {detail}")]
    LinkQuery { name: String, detail: String },
    #[error("failed to dump routes: {detail}")]
    RouteDump { detail: String },
    #[error("failed to inspect root default route: {detail}")]
    RootDefaultRoute { detail: String },
    #[error("failed to read sysctl {key}: {detail}")]
    Sysctl { key: String, detail: String },
    #[error("failed to inspect nft rules: {detail}")]
    Nft { detail: String },
    #[error("failed to inspect network namespace {ns}: {detail}")]
    Namespace { ns: String, detail: String },
    /// The namespace's entry was gone, or no longer named a
    /// namespace, when the probe entered it.
    #[error("failed to inspect network namespace {ns}: {detail}")]
    NamespaceMissing { ns: String, detail: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkErrorPersistence {
    Transient,
    Permanent,
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("{detail}")]
pub struct NetworkOpError {
    detail: String,
    persistence: NetworkErrorPersistence,
}

impl NetworkOpError {
    pub fn transient(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
            persistence: NetworkErrorPersistence::Transient,
        }
    }

    pub fn permanent(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
            persistence: NetworkErrorPersistence::Permanent,
        }
    }

    pub fn is_transient(&self) -> bool {
        self.persistence == NetworkErrorPersistence::Transient
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }

    pub fn from_io_error(error: io::Error) -> Self {
        if is_transient_io_error(&error) {
            Self::transient(error.to_string())
        } else {
            Self::permanent(error.to_string())
        }
    }
}

impl From<String> for NetworkOpError {
    fn from(detail: String) -> Self {
        Self::transient(detail)
    }
}

/// Failure to enter a network namespace before running an operation inside
/// it. Kept typed (instead of a formatted string) so callers can distinguish
/// "the namespace's entry no longer exists" — which is terminal
/// until something recreates the namespace — from transient entry failures.
#[derive(Debug, thiserror::Error)]
pub enum NetnsEnterError {
    #[error("failed to open current network namespace: {source}")]
    OpenCurrent {
        #[source]
        source: io::Error,
    },
    #[error("failed to open network namespace {path}: {source}")]
    OpenTarget {
        path: String,
        #[source]
        source: io::Error,
    },
    /// The namespace entry exists but no longer names a namespace.
    #[error("network namespace {path} is unmounted")]
    TargetUnmounted { path: String },
    #[error("{detail}")]
    SetNs { detail: String },
    #[error("network namespace thread panicked for {ns}")]
    ThreadPanicked { ns: String },
}

impl NetnsEnterError {
    /// The target's entry no longer exists or no longer names a
    /// namespace. Every other entry failure, including a namespace that
    /// exists but cannot be entered, is not.
    pub fn is_target_missing(&self) -> bool {
        match self {
            Self::OpenTarget { source, .. } => source.kind() == io::ErrorKind::NotFound,
            Self::TargetUnmounted { .. } => true,
            Self::OpenCurrent { .. } | Self::SetNs { .. } | Self::ThreadPanicked { .. } => false,
        }
    }
}

/// Whether a command run in a namespace failed because that namespace's
/// namespace entry was gone or unmounted. Commands that never entered a
/// namespace never match.
pub fn is_namespace_missing_io_error(error: &io::Error) -> bool {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<NetnsEnterError>())
        .is_some_and(NetnsEnterError::is_target_missing)
}

impl From<NetnsEnterError> for String {
    fn from(error: NetnsEnterError) -> Self {
        error.to_string()
    }
}

impl From<NetnsEnterError> for NetworkOpError {
    /// Namespace-entry failures on the setup/teardown paths were historically
    /// formatted into strings and classified transient (retry with cap);
    /// preserve that disposition.
    fn from(error: NetnsEnterError) -> Self {
        Self::transient(error.to_string())
    }
}

impl From<NetnsEnterError> for io::Error {
    fn from(error: NetnsEnterError) -> Self {
        // Namespace entry/restore failures retain the setup retry policy;
        // command errors keep their original kind and errno independently.
        Self::new(io::ErrorKind::Interrupted, error)
    }
}

/// Failure to resolve the default interface of a namespace (or the root
/// namespace when `None`).
#[derive(Debug, thiserror::Error)]
pub enum DefaultIfaceError {
    /// The namespace's entry is gone (e.g. its owner removed it
    /// while a caller still holds its name). Terminal for
    /// the caller: retrying cannot succeed until the namespace is recreated.
    #[error("network namespace {path} is missing: {source}")]
    NetnsMissing {
        path: String,
        #[source]
        source: io::Error,
    },
    #[error("{0}")]
    Other(String),
}

impl From<NetnsEnterError> for DefaultIfaceError {
    fn from(error: NetnsEnterError) -> Self {
        match error {
            NetnsEnterError::OpenTarget { path, source }
                if source.kind() == io::ErrorKind::NotFound =>
            {
                Self::NetnsMissing { path, source }
            }
            other => Self::Other(other.to_string()),
        }
    }
}

pub fn is_transient_io_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    ) || matches!(
        error.raw_os_error(),
        Some(code) if code == libc::EMFILE || code == libc::ENFILE || code == libc::ENOMEM
    )
}

#[cfg(target_os = "linux")]
use pplx_space_host_command as host_command;

#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "linux")]
pub use linux::{
    Netlink, NetlinkError, add_netns, add_tproxy_rule_tolerant, clear_tproxy_policy_routing,
    command_output_in_ns, command_output_in_pinned_ns, command_output_with_stdin_in_ns,
    command_status_in_ns, create_persistent_tap, default_iface, delete_default_route_for_link,
    delete_link, delete_netns, external_ipv4, flush_neighbours, link_exists, netns_path, ns_exists,
    read_sysctl, replace_tproxy_route, run_in_netns, try_link_exists, try_link_host_route_exists,
    try_root_default_route_uses_link, with_netlink, write_sysctl,
};

#[cfg(test)]
mod tests;
