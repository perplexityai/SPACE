use super::*;

#[test]
fn ipv4_mapped_ipv6_cidr_normalizes_to_ipv4_cidr() {
    let cidr = "::ffff:1.2.3.0/120".parse::<IpCidr>().unwrap();

    assert_eq!(cidr.to_string(), "1.2.3.0/24");
    assert!(cidr.contains("1.2.3.4".parse().unwrap()));
    assert!(cidr.contains("::ffff:1.2.3.4".parse().unwrap()));
    assert!(!cidr.contains("1.2.4.4".parse().unwrap()));
}

#[test]
fn ipv4_mapped_ipv6_host_cidr_normalizes_to_ipv4_host() {
    let cidr = "::ffff:1.2.3.4/128".parse::<IpCidr>().unwrap();

    assert_eq!(cidr.to_string(), "1.2.3.4/32");
    assert!(cidr.contains("1.2.3.4".parse().unwrap()));
    assert!(!cidr.contains("1.2.3.5".parse().unwrap()));
}

#[test]
fn ip_cidr_without_leaves_exactly_the_addresses_outside_the_exclusion() {
    let probes: Vec<IpAddr> = (u32::from(Ipv4Addr::new(192, 0, 1, 0))
        ..=u32::from(Ipv4Addr::new(192, 0, 3, 255)))
        .map(|ip| IpAddr::V4(Ipv4Addr::from(ip)))
        .chain(
            [
                "2001:db8::1",
                "2001:db8:0:1::1",
                "2001:db8:0:1:ffff:ffff:ffff:ffff",
                "2001:db8:ffff::1",
                "2001:db9::1",
                "::fffd:0:1",
                "::fffe:102:304",
            ]
            .map(|ip| ip.parse().unwrap()),
        )
        .collect();
    for (network, excluded) in [
        ("192.0.2.0/24", "192.0.2.64/26"),
        ("192.0.2.0/24", "192.0.2.77/32"),
        ("192.0.2.0/24", "192.0.2.0/24"),
        ("192.0.2.64/26", "192.0.2.0/24"),
        ("192.0.2.0/25", "192.0.2.128/25"),
        ("192.0.2.0/24", "2001:db8::/32"),
        ("2001:db8::/32", "2001:db8:0:1::/64"),
        ("::/0", "::fffe:0:0/96"),
    ] {
        let network = network.parse::<IpCidr>().unwrap();
        let excluded = excluded.parse::<IpCidr>().unwrap();
        let remaining = network.without(excluded);
        for &ip in &probes {
            assert_eq!(
                remaining.iter().any(|cidr| cidr.contains(ip)),
                network.contains(ip) && !excluded.contains(ip),
                "{network} without {excluded} at {ip}"
            );
        }
        // Each part of the remainder must parse back from its text form.
        for &cidr in &remaining {
            assert_eq!(
                cidr.to_string().parse::<IpCidr>().unwrap(),
                cidr,
                "{network} without {excluded} after a text round trip"
            );
        }
    }
}

#[test]
fn ipv4_mapped_ipv6_cidr_rejects_prefix_before_mapped_space() {
    assert!(matches!(
        "::ffff:1.2.3.4/95".parse::<IpCidr>(),
        Err(IpCidrParseError::InvalidPrefixLength { .. })
    ));
}

#[test]
fn parse_errors_name_the_input_and_the_rule() {
    for (input, expected) in [
        (
            "10.0.0.0",
            "cidr '10.0.0.0' must be a valid IPv4 or IPv6 CIDR",
        ),
        (
            "10.0.0.0/33",
            "cidr '10.0.0.0/33' has invalid prefix length 33",
        ),
        (
            "::ffff:1.2.3.4/95",
            "cidr '::ffff:1.2.3.4/95' has invalid prefix length 95",
        ),
    ] {
        assert_eq!(
            input.parse::<IpCidr>().unwrap_err().to_string(),
            expected,
            "{input}"
        );
    }
}
