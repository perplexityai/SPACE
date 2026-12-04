//! Kinds of rule, each tried by [`trial_with`] in a fresh scratch namespace
//! against its expected result. `space-nodemgr-nft-check` runs them on every
//! worker image build.

use std::fs::File;
use std::io;

use pplx_space_firewall_rules_model::{FirewallRuleRevision, Match, Rule, RuleId};
use serde_json::{Value, json};

use super::Nft;
use super::trial::{Trial, trial_with};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Expected {
    Holds,
    Refused,
}

/// One case's result, as the check prints it.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Ok,
    /// A case expected to be refused now holds: update its expectation.
    Notice,
    Fail,
}

fn read(protocol: &str, field: &str, right: impl Into<Value>) -> Value {
    let left = json!({"payload": {"protocol": protocol, "field": field}});
    json!({"left": left, "op": "==", "right": right.into()})
}

fn masked(protocol: &str, field: &str, mask: u64, right: u64) -> Value {
    let left = json!({"&": [{"payload": {"protocol": protocol, "field": field}}, mask]});
    json!({"left": left, "op": "==", "right": right})
}

fn option(name: &str) -> Value {
    json!({"left": {"tcp option": {"name": name}}, "op": "==", "right": true})
}

/// Each case's name, expected result and comparisons, as a revision holds them.
pub(crate) fn cases() -> Vec<(&'static str, Expected, Vec<Value>)> {
    use Expected::{Holds, Refused};
    // Left out until a separate change decodes them, as nft lists them back by
    // name: masked tcp flags, icmp type, ether type, igmp type, gre protocol.
    let ten = || json!({"prefix": {"addr": "10.0.0.0", "len": 8}});
    vec![
        ("ip daddr prefix", Holds, vec![read("ip", "daddr", ten())]),
        (
            "ip daddr addr",
            Holds,
            vec![read("ip", "daddr", "169.254.169.254")],
        ),
        (
            "tcp dport range",
            Holds,
            vec![read("tcp", "dport", json!({"range": [1024, 65535]}))],
        ),
        ("udp dport int", Holds, vec![read("udp", "dport", 53)]),
        (
            "masked tcp dport",
            Holds,
            vec![masked("tcp", "dport", 0xff00, 0x0100)],
        ),
        ("tcp option mptcp", Holds, vec![option("mptcp")]),
        ("tcp option sack-perm", Holds, vec![option("sack-perm")]),
        ("tcp option maxseg", Holds, vec![option("maxseg")]),
        ("tcp option timestamp", Holds, vec![option("timestamp")]),
        ("tcp option window", Holds, vec![option("window")]),
        ("tcp option fastopen", Holds, vec![option("fastopen")]),
        ("tcp option md5sig", Holds, vec![option("md5sig")]),
        ("th dport", Holds, vec![read("th", "dport", 22)]),
        ("sctp dport", Holds, vec![read("sctp", "dport", 9)]),
        ("dccp dport", Holds, vec![read("dccp", "dport", 9)]),
        ("udplite dport", Holds, vec![read("udplite", "dport", 9)]),
        ("esp spi", Holds, vec![read("esp", "spi", 1)]),
        ("ah spi", Holds, vec![read("ah", "spi", 1)]),
        ("comp cpi", Holds, vec![read("comp", "cpi", 1)]),
        ("vlan id", Holds, vec![read("vlan", "id", 5)]),
        ("vxlan vni (inner)", Refused, vec![read("vxlan", "vni", 5)]),
        (
            "geneve vni (inner)",
            Refused,
            vec![read("geneve", "vni", 5)],
        ),
        ("gretap vlan", Refused, vec![read("gretap", "vlan", 1)]),
        (
            "ip6 nexthdr in ip family",
            Refused,
            vec![read("ip6", "nexthdr", 6)],
        ),
        // nft lists it back as a prefix.
        (
            "masked ip daddr",
            Refused,
            vec![masked("ip", "daddr", 0xffff_ff00, 0x0a00_0000)],
        ),
        (
            "multi-match",
            Holds,
            vec![
                read("ip", "daddr", ten()),
                read("tcp", "dport", 443),
                option("mptcp"),
            ],
        ),
        // Past the kernel's 128 expressions in one rule; nft passes it on.
        (
            "62 comparisons",
            Refused,
            (0..62).map(|port| read("tcp", "dport", port)).collect(),
        ),
    ]
}

/// Tries every case with this host's nft, each in its own new namespace, all
/// at once: each install waits out a kernel grace period.
pub fn check() -> Vec<(Verdict, String)> {
    let host = crate::slot_pool::firewall_rules::live_host();
    check_with(&|| host.scratch_namespace(), &super::nft)
}

pub(crate) fn check_with(
    namespace: &(dyn Fn() -> io::Result<File> + Sync),
    nft: &Nft<'_>,
) -> Vec<(Verdict, String)> {
    let run = |name, expected, all_of| {
        let trial = match revision(all_of) {
            Err(error) => Trial::Untested(format!("not a revision: {error}")),
            Ok(revision) => match namespace() {
                Ok(netns) => trial_with(&revision, &netns, nft),
                Err(error) => Trial::Untested(format!("no scratch namespace: {error}")),
            },
        };
        verdict(name, expected, trial)
    };
    std::thread::scope(|scope| {
        let cases = cases().into_iter().map(|(name, expected, all_of)| {
            (name, scope.spawn(move || run(name, expected, all_of)))
        });
        let joined = cases.collect::<Vec<_>>().into_iter().map(|(name, case)| {
            case.join().unwrap_or_else(|_| {
                (
                    Verdict::Fail,
                    format!("FAIL: {name}: untested: the trial panicked"),
                )
            })
        });
        joined.collect()
    })
}

/// Whether any case failed, which fails the image build.
pub fn failed(results: &[(Verdict, String)]) -> bool {
    results.iter().any(|(verdict, _)| *verdict == Verdict::Fail)
}

fn revision(all_of: Vec<Value>) -> Result<FirewallRuleRevision, String> {
    let all_of: Vec<Match> =
        serde_json::from_value(Value::Array(all_of)).map_err(|e| e.to_string())?;
    let id = RuleId::new("case").map_err(|e| e.to_string())?;
    let rule = Rule::new(id, all_of).map_err(|e| e.to_string())?;
    FirewallRuleRevision::new(vec![rule]).map_err(|e| e.to_string())
}

pub(crate) fn verdict(name: &str, expected: Expected, trial: Trial) -> (Verdict, String) {
    match (expected, trial) {
        (Expected::Holds, Trial::Holds) => (Verdict::Ok, format!("ok: {name}: holds")),
        (Expected::Refused, Trial::Refused(error)) => (
            Verdict::Ok,
            format!("ok: {name}: refused as expected: {error}"),
        ),
        (Expected::Holds, Trial::Refused(error)) => {
            (Verdict::Fail, format!("FAIL: {name}: refused: {error}"))
        }
        (_, Trial::Untested(why)) => (Verdict::Fail, format!("FAIL: {name}: untested: {why}")),
        (Expected::Refused, Trial::Holds) => (
            Verdict::Notice,
            format!("notice: {name}: now holds; expected refused, so update its expectation"),
        ),
    }
}

#[cfg(test)]
mod tests;
