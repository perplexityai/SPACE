//! Kinds of rule, each with the result node-manager's trial should give on a
//! real nft. The privileged test in `tests::linux` tries them on the CI
//! runner's nft.

use pplx_space_firewall_rules_model::{FirewallRuleRevision, Match, Rule, RuleId};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expected {
    Holds,
    Refused,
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
fn cases() -> Vec<(&'static str, Expected, Vec<Value>)> {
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

fn revision(all_of: Vec<Value>) -> Result<FirewallRuleRevision, String> {
    let all_of: Vec<Match> =
        serde_json::from_value(Value::Array(all_of)).map_err(|e| e.to_string())?;
    let id = RuleId::new("case").map_err(|e| e.to_string())?;
    let rule = Rule::new(id, all_of).map_err(|e| e.to_string())?;
    FirewallRuleRevision::new(vec![rule]).map_err(|e| e.to_string())
}

mod tests;
