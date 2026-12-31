//! Operator exceptions to the guest's pre-TPROXY private-destination drops.
//!
//! The packaged pre-TPROXY policy drops guest connections to RFC1918
//! ranges. An operator can name exact TCP destinations that guests may
//! still reach, and more ranges to drop. An accept here only ends the
//! guardrail chain: the proxy table's TPROXY still sends the connection to the
//! gateway, and the sandbox's egress policy still decides it.

use std::ffi::OsString;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::OnceLock;

use pplx_space_net_common::platform_egress_hard_deny_for_ip;
use serde_json::{Value, json};

use super::{
    MPTCP_GUARD_COMMENT, PRE_TPROXY_GUARDRAILS_CHAIN, PackagedPolicyError, SANDBOX_TABLE,
    SOURCE_GUARD_COMMENT,
};

pub(crate) const ALLOW_ENV: &str = "SPACE_NODEMGR_GUEST_EGRESS_ALLOW_DESTINATIONS";
pub(crate) const DENY_ENV: &str = "SPACE_NODEMGR_GUEST_EGRESS_DENY_CIDRS";
pub(crate) const ALLOW_FILE_KEY: &str = "[guest_egress].allow_destinations";
pub(crate) const DENY_FILE_KEY: &str = "[guest_egress].deny_cidrs";
/// Each entry is one rule in every sandbox namespace, which every new guest
/// connection walks before TPROXY.
const MAX_ENTRIES: usize = 64;
const COMMENT_PREFIX: &str = "operator-egress-";
/// The packaged RFC1918 drops, which the accepts must precede.
const RFC1918_COMMENT_PREFIX: &str = "platform-egress-pre-tproxy-guardrail-rfc1918-";

static INSTALLED: OnceLock<GuestEgressExceptions> = OnceLock::new();

/// The exceptions every namespace this process builds gets. Empty until
/// [`install`] runs, as in tests and the example harnesses.
pub(crate) fn installed() -> &'static GuestEgressExceptions {
    static EMPTY: GuestEgressExceptions = GuestEgressExceptions {
        allow: Vec::new(),
        deny: Vec::new(),
    };
    INSTALLED.get().unwrap_or(&EMPTY)
}

/// A setting's variable, `None` when unset or blank. A value that is not
/// UTF-8 fails: read as unset, it would fall back to the TOML list.
pub(crate) fn env_value(
    setting: &'static str,
    value: Option<OsString>,
) -> Result<Option<String>, GuestEgressConfigError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value
        .into_string()
        .map_err(|value| GuestEgressConfigError::Invalid {
            setting,
            value: value.to_string_lossy().into_owned(),
            reason: "is not UTF-8".into(),
        })?;
    let value = value.trim();
    Ok((!value.is_empty()).then(|| value.to_string()))
}

/// Fixes the exceptions for the life of the process. Namespaces already built
/// keep the rules they were built with; validation finds them stale.
pub(crate) fn install(exceptions: GuestEgressExceptions) -> Result<(), GuestEgressConfigError> {
    INSTALLED
        .set(exceptions)
        .map_err(|_| GuestEgressConfigError::AlreadyInstalled)
}

#[derive(Debug, thiserror::Error)]
pub enum GuestEgressConfigError {
    #[error("{setting}: {value:?} {reason}")]
    Invalid {
        setting: &'static str,
        value: String,
        reason: String,
    },
    #[error("{setting} has {count} entries; at most {MAX_ENTRIES} are allowed")]
    TooMany { setting: &'static str, count: usize },
    #[error("guest egress exceptions are already installed in this process")]
    AlreadyInstalled,
}

#[derive(Debug, thiserror::Error)]
pub enum GuestEgressPolicyError {
    #[error(transparent)]
    PackagedPolicy(#[from] PackagedPolicyError),
    #[error(
        "packaged pre-TPROXY guardrails policy has no RFC1918 drop to put the operator accepts before"
    )]
    NoRfc1918Drop,
    #[error(
        "packaged pre-TPROXY guardrails policy has {comment:?} after its first RFC1918 drop; operator accepts go only before a closing run of RFC1918 drops"
    )]
    RuleAfterRfc1918Drop { comment: String },
}

/// One IPv4 range in canonical form: no host bits set.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DenyCidr {
    network: Ipv4Addr,
    len: u8,
}

impl DenyCidr {
    fn contains(self, ip: Ipv4Addr) -> bool {
        prefix_mask(self.len) & u32::from(ip) == u32::from(self.network)
    }
}

impl fmt::Display for DenyCidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.network, self.len)
    }
}

fn prefix_mask(len: u8) -> u32 {
    u32::MAX.checked_shl(32 - u32::from(len)).unwrap_or(0)
}

/// Exact TCP destinations accepted ahead of the packaged pre-TPROXY policy,
/// and ranges dropped after it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GuestEgressExceptions {
    allow: Vec<SocketAddrV4>,
    deny: Vec<DenyCidr>,
}

impl GuestEgressExceptions {
    /// Environment entries, comma-separated, replace the file's list of the
    /// same kind; an empty or unset variable keeps the file's list.
    pub(crate) fn resolve(
        file_allow: &[String],
        file_deny: &[String],
        env_allow: Option<&str>,
        env_deny: Option<&str>,
    ) -> Result<Self, GuestEgressConfigError> {
        let allow = match env_allow {
            Some(value) => parse_list(ALLOW_ENV, &split_env(value), parse_allow)?,
            None => parse_list(ALLOW_FILE_KEY, file_allow, parse_allow)?,
        };
        let deny = match env_deny {
            Some(value) => parse_list(DENY_ENV, &split_env(value), parse_deny)?,
            None => parse_list(DENY_FILE_KEY, file_deny, parse_deny)?,
        };
        Ok(Self { allow, deny })
    }

    pub(crate) fn allow_destinations(&self) -> impl Iterator<Item = String> + '_ {
        self.allow.iter().map(ToString::to_string)
    }

    pub(crate) fn deny_cidrs(&self) -> impl Iterator<Item = String> + '_ {
        self.deny.iter().map(ToString::to_string)
    }

    /// The packaged policy, unchanged when there are no exceptions, with the
    /// accepts just before its first RFC1918 drop and the drops after its
    /// last rule. A policy with any other rule after that drop is refused, so
    /// the accepts always follow every other packaged rule.
    /// The drops follow every packaged rule, so an accept also exempts a
    /// destination inside a denied range.
    pub(crate) fn wrap_pre_tproxy_policy(
        &self,
        packaged: &str,
    ) -> Result<String, GuestEgressPolicyError> {
        if self.allow.is_empty() && self.deny.is_empty() {
            return Ok(packaged.to_string());
        }
        let mut commands: Vec<Value> =
            serde_json::from_str(&format!("[{packaged}]")).map_err(PackagedPolicyError)?;
        if !self.allow.is_empty() {
            let rfc1918 = commands
                .iter()
                .position(|command| {
                    command
                        .pointer("/add/rule/comment")
                        .and_then(Value::as_str)
                        .is_some_and(|comment| comment.starts_with(RFC1918_COMMENT_PREFIX))
                })
                .ok_or(GuestEgressPolicyError::NoRfc1918Drop)?;
            if let Some(other) = commands.iter().skip(rfc1918).find_map(|command| {
                let comment = command
                    .pointer("/add/rule/comment")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                (!comment.starts_with(RFC1918_COMMENT_PREFIX)).then_some(comment)
            }) {
                return Err(GuestEgressPolicyError::RuleAfterRfc1918Drop {
                    comment: other.to_string(),
                });
            }
            commands.splice(rfc1918..rfc1918, self.allow_rules().map(command));
        }
        commands.extend(self.deny_rules().map(command));
        Ok(commands
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join(",\n  "))
    }

    fn allow_rules(&self) -> impl Iterator<Item = Value> + '_ {
        self.allow.iter().map(|destination| {
            rule(
                format!(
                    "{COMMENT_PREFIX}allow-{}-tcp-{}",
                    destination.ip(),
                    destination.port()
                ),
                [
                    json!({ "match": {
                        "left": { "ct": { "key": "state" } },
                        "right": { "set": ["new"] },
                        "op": "in",
                    } }),
                    tcp(),
                    json!({ "match": {
                        "left": { "payload": { "protocol": "ip", "field": "daddr" } },
                        "right": destination.ip().to_string(),
                        "op": "==",
                    } }),
                    json!({ "match": {
                        "left": { "payload": { "protocol": "tcp", "field": "dport" } },
                        "right": destination.port(),
                        "op": "==",
                    } }),
                    json!({ "accept": null }),
                ],
            )
        })
    }

    /// The drops follow the packaged established and related return, so
    /// replies and established flows return before them.
    fn deny_rules(&self) -> impl Iterator<Item = Value> + '_ {
        self.deny.iter().map(|cidr| {
            // nft lists a /32 prefix as its bare address; render it that way
            // so validation compares like with like.
            let right = if cidr.len == 32 {
                json!(cidr.network.to_string())
            } else {
                json!({ "prefix": { "addr": cidr.network.to_string(), "len": cidr.len } })
            };
            rule(
                format!("{COMMENT_PREFIX}deny-{}-{}", cidr.network, cidr.len),
                [
                    json!({ "match": {
                        "left": { "payload": { "protocol": "ip", "field": "daddr" } },
                        "right": right,
                        "op": "==",
                    } }),
                    json!({ "drop": null }),
                ],
            )
        })
    }

    /// Checks that a listed pre-TPROXY chain holds exactly these exceptions,
    /// in order and where [`Self::wrap_pre_tproxy_policy`] puts them, so a
    /// namespace built under other settings is rebuilt.
    pub(super) fn validate_chain(&self, chain: &Value) -> Result<(), String> {
        let rules: Vec<&Value> = chain
            .get("nftables")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.get("rule"))
            .collect();
        fn comment(rule: &Value) -> Option<&str> {
            rule.get("comment").and_then(Value::as_str)
        }
        let (operator, operator_rules): (Vec<usize>, Vec<&Value>) = rules
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, rule)| comment(rule).is_some_and(|c| c.starts_with(COMMENT_PREFIX)))
            .unzip();
        let expected: Vec<_> = self
            .allow_rules()
            .chain(self.deny_rules())
            .map(|rule| comparable(&rule))
            .collect();
        let actual: Vec<_> = operator_rules.into_iter().map(comparable).collect();
        if actual != expected {
            return Err(
                "namespace operator guest egress rules differ from node-manager configuration"
                    .into(),
            );
        }
        let mut placed = Vec::with_capacity(operator.len());
        if !self.allow.is_empty() {
            let position = |wanted: &dyn Fn(&str) -> bool| {
                rules.iter().position(|r| comment(r).is_some_and(wanted))
            };
            let (Some(source_guard), Some(mptcp_guard), Some(rfc1918)) = (
                position(&|c| c == SOURCE_GUARD_COMMENT),
                position(&|c| c == MPTCP_GUARD_COMMENT),
                position(&|c| c.starts_with(RFC1918_COMMENT_PREFIX)),
            ) else {
                return Err("namespace pre-TPROXY chain lacks a guard or an RFC1918 drop".into());
            };
            let first = rfc1918.saturating_sub(self.allow.len());
            if first <= source_guard.max(mptcp_guard) {
                return Err(
                    "namespace operator guest egress accepts precede the source or MPTCP guard"
                        .into(),
                );
            }
            placed.extend(first..rfc1918);
            let tail = rules
                .get(rfc1918..rules.len().saturating_sub(self.deny.len()))
                .unwrap_or_default();
            if !tail
                .iter()
                .all(|rule| comment(rule).is_some_and(|c| c.starts_with(RFC1918_COMMENT_PREFIX)))
            {
                return Err(
                    "namespace pre-TPROXY chain has rules other than RFC1918 drops after the operator accepts"
                        .into(),
                );
            }
        }
        placed.extend(rules.len().saturating_sub(self.deny.len())..rules.len());
        if operator != placed {
            return Err(
                "namespace operator guest egress rules are not where node-manager puts them".into(),
            );
        }
        Ok(())
    }
}

fn command(rule: Value) -> Value {
    json!({ "add": { "rule": rule } })
}

/// Explicit, though the `tcp dport` match implies it.
fn tcp() -> Value {
    json!({ "match": {
        "left": { "meta": { "key": "l4proto" } },
        "right": "tcp",
        "op": "==",
    } })
}

/// A rule for packets from the guest's TAP, spelled like the packaged rules.
fn rule<const N: usize>(comment: String, tail: [Value; N]) -> Value {
    let mut expr = vec![json!({ "match": {
        "left": { "meta": { "key": "iifname" } },
        "right": "tap0",
        "op": "==",
    } })];
    expr.extend(tail);
    json!({
        "family": "ip",
        "table": SANDBOX_TABLE,
        "chain": PRE_TPROXY_GUARDRAILS_CHAIN,
        "comment": comment,
        "expr": expr,
    })
}

/// A rule's comment and expressions, in the spelling nft lists them back.
// nft lists `meta l4proto tcp` folded into a later `tcp` match of the same
// rule that depends on it; the kernel rule is the same. Without one it stays.
fn comparable(rule: &Value) -> (Value, Option<Vec<Value>>) {
    let expr = rule["expr"].as_array().map(|expr| {
        let expr: Vec<&Value> = expr
            .iter()
            .filter(|expr| expr.get("counter").is_none())
            .collect();
        let mut kept = Vec::with_capacity(expr.len());
        for (index, current) in expr.iter().enumerate() {
            let folded = **current == tcp()
                && expr.iter().skip(index + 1).any(|later| {
                    later.pointer("/match/left/payload/protocol") == Some(&json!("tcp"))
                });
            if !folded {
                kept.push(super::normalize_set_membership_op(current));
            }
        }
        kept
    });
    (rule["comment"].clone(), expr)
}

fn split_env(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|entry| entry.trim().to_string())
        .collect()
}

fn parse_list<T: PartialEq>(
    setting: &'static str,
    entries: &[String],
    parse: fn(&str) -> Result<T, String>,
) -> Result<Vec<T>, GuestEgressConfigError> {
    if entries.len() > MAX_ENTRIES {
        return Err(GuestEgressConfigError::TooMany {
            setting,
            count: entries.len(),
        });
    }
    let mut parsed = Vec::with_capacity(entries.len());
    for entry in entries {
        let invalid = |reason: String| GuestEgressConfigError::Invalid {
            setting,
            value: entry.clone(),
            reason,
        };
        let value = parse(entry).map_err(invalid)?;
        if parsed.contains(&value) {
            return Err(invalid("is listed more than once".into()));
        }
        parsed.push(value);
    }
    Ok(parsed)
}

fn parse_allow(entry: &str) -> Result<SocketAddrV4, String> {
    if entry.contains('/') {
        return Err("is a range; name one IPv4 address and TCP port, as 10.0.0.5:443".into());
    }
    let destination: SocketAddrV4 = entry
        .parse()
        .map_err(|_| "must be one IPv4 address and TCP port, as 10.0.0.5:443".to_string())?;
    if destination.port() == 0 {
        return Err("names port 0; name one TCP port from 1 to 65535".into());
    }
    let ip = *destination.ip();
    if ip.is_loopback() || ip.is_link_local() {
        return Err("is a loopback or link-local address, which guests must never reach".into());
    }
    if ip.is_unspecified() || ip.is_broadcast() || ip.is_multicast() {
        return Err("is not a unicast address".into());
    }
    if let Some(range) = platform_egress_hard_deny_for_ip(ip.into()) {
        return Err(format!(
            "is in the platform hard-deny range {} ({})",
            range.cidr, range.description
        ));
    }
    Ok(destination)
}

fn parse_deny(entry: &str) -> Result<DenyCidr, String> {
    let syntax = || "must be an IPv4 range, as 100.64.0.0/10".to_string();
    let (network, len) = entry.split_once('/').ok_or_else(syntax)?;
    let network: Ipv4Addr = network.parse().map_err(|_| syntax())?;
    let len: u8 = len
        .parse()
        .ok()
        .filter(|len| (1..=32).contains(len))
        .ok_or_else(|| "must have a prefix length from 1 to 32".to_string())?;
    let cidr = DenyCidr { network, len };
    if u32::from(network) & !prefix_mask(len) != 0 {
        return Err(format!(
            "has host bits set; write it as {}/{len}",
            Ipv4Addr::from(u32::from(network) & prefix_mask(len))
        ));
    }
    let gateway = pplx_space_net_common::guest_link::GATEWAY;
    if cidr.contains(gateway) {
        return Err(format!(
            "contains the guest gateway {gateway}, which serves the guest's DNS and platform services"
        ));
    }
    Ok(cidr)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::listed_pre_tproxy_chain;
