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
        ("http://10.0.0.5:70000", UpstreamProxyError::Address),
        ("http://proxy.example:3128", UpstreamProxyError::Address),
        ("http://[2001:db8::1]:3128", UpstreamProxyError::Address),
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
    let value = "http://user:hunter2@10.0.0.5:3128";
    let error = value.parse::<UpstreamProxy>().unwrap_err();
    let message = error.to_string();
    assert!(!message.contains("hunter2"), "{message}");
    assert!(!message.contains("user"), "{message}");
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
fn routes_public_destinations_through_the_proxy_and_private_ones_direct() {
    let configured = Some(proxy("http://10.0.0.5:3128"));
    let public: SocketAddr = "203.0.113.9:443".parse().unwrap();
    let public_v6: SocketAddr = "[2001:db8::9]:443".parse().unwrap();
    let proxy_address = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 3128);

    assert_eq!(UpstreamProxy::route(None, public), Route::Direct);
    assert_eq!(
        UpstreamProxy::route(configured, public),
        Route::Proxy(proxy_address)
    );
    assert_eq!(
        UpstreamProxy::route(configured, public_v6),
        Route::Proxy(proxy_address)
    );
    for private in ["10.1.2.3:443", "172.16.0.1:80", "192.168.1.1:22"] {
        assert_eq!(
            UpstreamProxy::route(configured, private.parse().unwrap()),
            Route::Direct,
            "{private}"
        );
    }
}

#[test]
fn guest_flows_to_the_proxy_address_are_refused_on_every_port() {
    for configured in ["http://10.0.0.5:3128", "http://203.0.113.5:3128"] {
        let configured = proxy(configured);
        let ip = *configured.address().ip();
        for port in [3128, 80, 443, 22] {
            assert_eq!(
                UpstreamProxy::route(Some(configured), SocketAddr::from((ip, port))),
                Route::ProxyAddress,
                "{ip}:{port}"
            );
        }
    }
}

#[test]
fn public_udp_is_refused_except_dns_and_private_udp_stays_direct() {
    let configured = Some(proxy("http://10.0.0.5:3128"));
    for (dst, refused) in [
        ("203.0.113.9:443", true),
        ("203.0.113.9:123", true),
        ("[2001:db8::9]:443", true),
        ("203.0.113.9:53", false),
        ("10.1.2.3:443", false),
        ("192.168.1.1:5353", false),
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
        "203.0.113.9:443".parse().unwrap()
    ));
}
