use super::*;

fn proxy(value: &str) -> UpstreamProxy {
    value.parse().expect("valid upstream proxy")
}

#[test]
fn accepts_an_ipv4_literal_with_a_port() {
    for value in [
        "http://10.0.0.5:3128",
        "http://10.0.0.5:3128/",
        "HTTP://203.0.113.7:8080",
    ] {
        let parsed = proxy(value);
        assert!(
            matches!(parsed.address().port(), 3128 | 8080),
            "{value}: {parsed:?}"
        );
    }
    assert_eq!(
        proxy("http://10.0.0.5:3128").address(),
        SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 3128)
    );
}

#[test]
fn rejects_values_the_gateway_cannot_use_safely() {
    for (value, expected) in [
        ("", UpstreamProxyError::Scheme),
        ("10.0.0.5:3128", UpstreamProxyError::Scheme),
        ("https://10.0.0.5:3128", UpstreamProxyError::Scheme),
        ("socks5://10.0.0.5:1080", UpstreamProxyError::Scheme),
        (
            "http://user:secret@10.0.0.5:3128",
            UpstreamProxyError::Credentials,
        ),
        (
            "http://user@10.0.0.5:3128/path",
            UpstreamProxyError::Credentials,
        ),
        ("http://10.0.0.5:3128/path", UpstreamProxyError::Path),
        ("http://10.0.0.5:3128?q", UpstreamProxyError::Path),
        ("http://10.0.0.5:3128#f", UpstreamProxyError::Path),
        ("http://10.0.0.5:3128//", UpstreamProxyError::Path),
        ("http://10.0.0.5", UpstreamProxyError::Address),
        ("http://10.0.0.5:0", UpstreamProxyError::Address),
        ("http://10.0.0.5:+3128", UpstreamProxyError::Address),
        ("http://10.0.0.5:70000", UpstreamProxyError::Address),
        ("http://proxy.example:3128", UpstreamProxyError::Address),
        ("http://proxy.example:3128/", UpstreamProxyError::Address),
        ("http://localhost:3128", UpstreamProxyError::Address),
        ("http://127.1:3128", UpstreamProxyError::Address),
        ("http://0177.0.0.1:3128", UpstreamProxyError::Address),
        ("http://[2001:db8::1]:3128", UpstreamProxyError::Address),
        ("http://[::1]:3128", UpstreamProxyError::Address),
        ("http:// 10.0.0.5:3128", UpstreamProxyError::Address),
        ("http://0.0.0.0:3128", UpstreamProxyError::ReservedAddress),
        ("http://127.0.0.1:3128", UpstreamProxyError::ReservedAddress),
        (
            "http://169.254.169.254:80",
            UpstreamProxyError::ReservedAddress,
        ),
        (
            "http://169.254.0.21:3128",
            UpstreamProxyError::ReservedAddress,
        ),
        ("http://10.11.0.1:3128", UpstreamProxyError::ReservedAddress),
        ("http://10.12.0.1:3128", UpstreamProxyError::ReservedAddress),
        ("http://224.0.0.1:3128", UpstreamProxyError::ReservedAddress),
        (
            "http://255.255.255.255:3128",
            UpstreamProxyError::ReservedAddress,
        ),
    ] {
        assert_eq!(value.parse::<UpstreamProxy>(), Err(expected), "{value}");
    }
}

#[test]
fn error_messages_never_repeat_the_value() {
    for (value, forbidden) in [
        ("http://user:hunter2@10.0.0.5:3128", ["hunter2", "user"]),
        ("http://proxy.example:3128", ["proxy.example", "3128"]),
    ] {
        let error = value.parse::<UpstreamProxy>().unwrap_err();
        let message = error.to_string();
        for secret in forbidden {
            assert!(!message.contains(secret), "{value}: {message}");
        }
    }
}

/// The reserved resolver addresses take the reserved DNS path, while every
/// guest flow to the proxy address is refused, so one address cannot be both.
#[test]
fn refuses_each_reserved_dns_resolver_address() {
    for value in ["http://1.1.1.1:3128", "http://8.8.8.8:3128"] {
        let error = value.parse::<UpstreamProxy>().unwrap_err();
        assert_eq!(error, UpstreamProxyError::ReservedDnsResolver, "{value}");
        let message = error.to_string();
        for part in ["1.1.1.1", "8.8.8.8", "3128"] {
            assert!(!message.contains(part), "{value}: {message}");
        }
    }
    let mut source = pplx_space_test_env::TestEnv::default();
    source.set(UPSTREAM_PROXY_ENV, "http://8.8.8.8:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Err(UpstreamProxyError::ReservedDnsResolver)
    );
}

#[test]
fn environment_unset_or_blank_means_no_proxy() {
    let mut source = pplx_space_test_env::TestEnv::default();
    assert_eq!(UpstreamProxy::from_environment(&source), Ok(None));
    source.set(UPSTREAM_PROXY_ENV, " ");
    assert_eq!(UpstreamProxy::from_environment(&source), Ok(None));
}

#[test]
fn environment_with_an_invalid_value_is_an_error() {
    let mut source = pplx_space_test_env::TestEnv::default();
    source.set(UPSTREAM_PROXY_ENV, "http://proxy.example:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Err(UpstreamProxyError::Address)
    );
    source.set(UPSTREAM_PROXY_ENV, "http://10.0.0.5:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Ok(Some(proxy("http://10.0.0.5:3128")))
    );
}

#[test]
fn routes_only_globally_routable_ipv4_through_the_proxy() {
    let configured = Some(proxy("http://10.0.0.5:3128"));
    let proxy_address = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 3128);
    let public: SocketAddr = "93.184.216.34:443".parse().unwrap();

    assert_eq!(UpstreamProxy::route(None, public), Route::Direct);
    for global in [
        "93.184.216.34:443",
        "1.1.1.1:53",
        "100.63.255.255:443",
        "100.128.0.0:443",
        "192.0.0.9:443",
        "192.88.99.1:443",
        "198.17.255.255:443",
        "198.20.0.0:443",
        "223.255.255.255:443",
        "[::ffff:93.184.216.34]:443",
    ] {
        assert_eq!(
            UpstreamProxy::route(configured, global.parse().unwrap()),
            Route::Proxy(proxy_address),
            "{global}"
        );
    }
    for direct in [
        "0.1.2.3:443",
        "10.1.2.3:443",
        "172.16.0.1:80",
        "192.168.1.1:22",
        "100.64.0.1:443",
        "100.127.255.255:443",
        "127.0.0.1:443",
        "169.254.0.21:443",
        "169.254.169.254:80",
        "192.0.0.8:443",
        "192.0.2.9:443",
        "192.88.99.2:443",
        "198.18.0.1:443",
        "198.19.255.255:443",
        "198.51.100.9:443",
        "203.0.113.9:443",
        "224.0.0.1:443",
        "240.0.0.1:443",
        "255.255.255.255:443",
        "[2606:4700::1111]:443",
        "[fd00::1]:443",
    ] {
        assert_eq!(
            UpstreamProxy::route(configured, direct.parse().unwrap()),
            Route::Direct,
            "{direct}"
        );
    }
}

#[test]
fn guest_flows_to_the_proxy_address_are_refused_on_every_port() {
    for configured in ["http://10.0.0.5:3128", "http://93.184.216.5:3128"] {
        let configured = proxy(configured);
        let ip = *configured.address().ip();
        for dst in [
            SocketAddr::from((ip, 3128)),
            SocketAddr::from((ip, 443)),
            SocketAddr::from((ip.to_ipv6_mapped(), 3128)),
        ] {
            assert_eq!(
                UpstreamProxy::route(Some(configured), dst),
                Route::ProxyAddress,
                "{dst}"
            );
        }
    }
}

#[test]
fn globally_routable_udp_is_refused_except_dns() {
    let configured = Some(proxy("http://10.0.0.5:3128"));
    for (dst, refused) in [
        ("93.184.216.34:443", true),
        ("93.184.216.34:123", true),
        ("93.184.216.34:53", false),
        ("10.1.2.3:443", false),
        ("192.168.1.1:5353", false),
        ("100.64.0.1:443", false),
        ("10.0.0.5:53", true),
        ("10.0.0.5:3128", true),
    ] {
        assert_eq!(
            UpstreamProxy::refuses_udp(configured, dst.parse().unwrap()),
            refused,
            "{dst}"
        );
    }
    assert!(!UpstreamProxy::refuses_udp(
        None,
        "93.184.216.34:443".parse().unwrap()
    ));
}
