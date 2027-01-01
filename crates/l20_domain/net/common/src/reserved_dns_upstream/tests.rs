use super::*;

// The host drops gateway traffic to the hard-deny ranges, and the link-local
// carve-out is the guest's own address. A list either value accepts must
// reach a resolver the gateway can dial.
#[test]
fn upstream_list_accepts_only_dialable_distinct_ipv4_servers() {
    let ip = |value: &str| value.parse::<Ipv4Addr>().unwrap();
    for (value, expected) in [
        ("10.0.0.2", Ok(vec![ip("10.0.0.2")])),
        (
            " 10.0.0.2 , 172.31.0.2",
            Ok(vec![ip("10.0.0.2"), ip("172.31.0.2")]),
        ),
        ("", Err(ReservedDnsUpstreamError::NotIpv4(String::new()))),
        (
            "10.0.0.2,",
            Err(ReservedDnsUpstreamError::NotIpv4(String::new())),
        ),
        (
            "10.0.0.2:53",
            Err(ReservedDnsUpstreamError::NotIpv4("10.0.0.2:53".into())),
        ),
        (
            "fd00::2",
            Err(ReservedDnsUpstreamError::NotIpv4("fd00::2".into())),
        ),
        (
            "dns.example.com",
            Err(ReservedDnsUpstreamError::NotIpv4("dns.example.com".into())),
        ),
        (
            "0.0.0.0",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip("0.0.0.0"))),
        ),
        (
            "255.255.255.255",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip(
                "255.255.255.255",
            ))),
        ),
        (
            "224.0.0.251",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip("224.0.0.251"))),
        ),
        (
            "127.0.0.53",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip("127.0.0.53"))),
        ),
        (
            "169.254.169.253",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip(
                "169.254.169.253",
            ))),
        ),
        (
            "169.254.0.21",
            Err(ReservedDnsUpstreamError::SpecialAddress(ip("169.254.0.21"))),
        ),
        (
            "10.11.0.2",
            Err(ReservedDnsUpstreamError::HardDenied {
                ip: ip("10.11.0.2"),
                guardrail_id: "space-slots-a",
            }),
        ),
        (
            "10.0.0.2,10.0.0.2",
            Err(ReservedDnsUpstreamError::Duplicate(
                ReservedDnsUpstreamAddr(ip("10.0.0.2")),
            )),
        ),
        (
            "10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4,10.0.0.5",
            Err(ReservedDnsUpstreamError::TooMany(5)),
        ),
    ] {
        let parsed = value.parse::<ReservedDnsUpstreams>().map(|upstreams| {
            upstreams
                .servers()
                .iter()
                .map(|server| server.ip())
                .collect::<Vec<_>>()
        });
        assert_eq!(parsed, expected, "{value:?}");
    }
    assert_eq!(
        ReservedDnsUpstreams::new(Vec::new()),
        Err(ReservedDnsUpstreamError::Empty)
    );
}
