use super::*;
use std::collections::VecDeque;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicUsize;

fn proxy(value: &str) -> UpstreamProxy {
    value.parse().expect("valid upstream proxy")
}

async fn resolved(value: &str) -> ResolvedUpstreamProxy {
    proxy(value).resolve().await.expect("valid static proxy")
}

fn scripted_resolver(
    replies: impl IntoIterator<Item = io::Result<Vec<IpAddr>>>,
) -> (ResolverFn, Arc<AtomicUsize>) {
    let queue = Arc::new(StdMutex::new(replies.into_iter().collect::<VecDeque<_>>()));
    let calls = Arc::new(AtomicUsize::new(0));
    let resolver_calls = Arc::clone(&calls);
    let resolver: ResolverFn = Arc::new(move |_host, _port| {
        resolver_calls.fetch_add(1, Ordering::SeqCst);
        let next = queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(io::Error::other("unexpected extra lookup")));
        Box::pin(async move { next })
    });
    (resolver, calls)
}

#[test]
fn accepts_ipv4_literals_and_hostnames_with_a_port() {
    for value in [
        "http://10.0.0.5:3128",
        "http://10.0.0.5:3128/",
        "HTTP://203.0.113.7:8080",
    ] {
        let parsed = proxy(value);
        assert!(matches!(parsed.port(), 3128 | 8080), "{value}: {parsed:?}");
        assert!(parsed.ipv4_address().is_some(), "{value}: {parsed:?}");
        assert!(parsed.hostname().is_none(), "{value}: {parsed:?}");
    }
    assert_eq!(
        proxy("http://10.0.0.5:3128").ipv4_address(),
        Some(SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 3128))
    );

    for (value, expected_host, expected_port) in [
        ("http://proxy.corp:3128", "proxy.corp", 3128),
        ("http://proxy.corp:3128/", "proxy.corp", 3128),
        ("HTTP://Proxy.CORP:8080", "proxy.corp", 8080),
        ("http://proxy.corp.:3128", "proxy.corp.", 3128),
        ("http://proxy:3128", "proxy", 3128),
        (
            "http://egress-proxy-1.corp.internal:3128",
            "egress-proxy-1.corp.internal",
            3128,
        ),
        ("http://123.proxy.corp:3128", "123.proxy.corp", 3128),
    ] {
        let parsed = proxy(value);
        assert_eq!(parsed.hostname(), Some(expected_host), "{value}");
        assert_eq!(parsed.port(), expected_port, "{value}");
        assert_eq!(parsed.ipv4_address(), None, "{value}");
    }
}

#[test]
fn rejects_values_the_gateway_cannot_use_safely() {
    let overlong_label = format!("http://{}.corp:3128", "a".repeat(64));
    let overlong_name = format!(
        "http://{}.{}.{}.{}.{}:3128",
        "a".repeat(60),
        "b".repeat(60),
        "c".repeat(60),
        "d".repeat(60),
        "e".repeat(20)
    );
    for (value, expected) in [
        ("", UpstreamProxyError::Scheme),
        ("10.0.0.5:3128", UpstreamProxyError::Scheme),
        ("proxy.corp:3128", UpstreamProxyError::Scheme),
        ("https://10.0.0.5:3128", UpstreamProxyError::Scheme),
        ("https://proxy.corp:3128", UpstreamProxyError::Scheme),
        ("socks5://10.0.0.5:1080", UpstreamProxyError::Scheme),
        (
            "http://user:secret@10.0.0.5:3128",
            UpstreamProxyError::Credentials,
        ),
        (
            "http://user:secret@proxy.corp:3128",
            UpstreamProxyError::Credentials,
        ),
        (
            "http://user@10.0.0.5:3128/path",
            UpstreamProxyError::Credentials,
        ),
        ("http://10.0.0.5:3128/path", UpstreamProxyError::Path),
        ("http://proxy.corp:3128/path", UpstreamProxyError::Path),
        ("http://10.0.0.5:3128?q", UpstreamProxyError::Path),
        ("http://proxy.corp:3128#f", UpstreamProxyError::Path),
        ("http://10.0.0.5:3128//", UpstreamProxyError::Path),
        ("http://10.0.0.5", UpstreamProxyError::Address),
        ("http://proxy.corp", UpstreamProxyError::Address),
        ("http://proxy.corp:", UpstreamProxyError::Address),
        ("http://10.0.0.5:0", UpstreamProxyError::Address),
        ("http://proxy.corp:0", UpstreamProxyError::Address),
        ("http://10.0.0.5:+3128", UpstreamProxyError::Address),
        ("http://10.0.0.5:70000", UpstreamProxyError::Address),
        ("http://[2001:db8::1]:3128", UpstreamProxyError::Address),
        ("http://[::1]:3128", UpstreamProxyError::Address),
        ("http:// 10.0.0.5:3128", UpstreamProxyError::Address),
        ("http://proxy.corp:3128 ", UpstreamProxyError::Address),
        ("http://127.1:3128", UpstreamProxyError::Address),
        ("http://2130706433:3128", UpstreamProxyError::Address),
        ("http://0177.0.0.1:3128", UpstreamProxyError::Address),
        ("http://10.0.0.256:3128", UpstreamProxyError::Address),
        ("http://10.0.0.5.:3128", UpstreamProxyError::Address),
        ("http://proxy.123:3128", UpstreamProxyError::Address),
        ("http://.:3128", UpstreamProxyError::Address),
        ("http://.proxy.corp:3128", UpstreamProxyError::Address),
        ("http://proxy..corp:3128", UpstreamProxyError::Address),
        ("http://proxy.corp..:3128", UpstreamProxyError::Address),
        ("http://-proxy.corp:3128", UpstreamProxyError::Address),
        ("http://proxy-.corp:3128", UpstreamProxyError::Address),
        ("http://proxy_1.corp:3128", UpstreamProxyError::Address),
        ("http://pr\u{00f6}xy.corp:3128", UpstreamProxyError::Address),
        (overlong_label.as_str(), UpstreamProxyError::Address),
        (overlong_name.as_str(), UpstreamProxyError::Address),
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
    for value in [
        "http://user:hunter2@10.0.0.5:3128",
        "http://user:hunter2@proxy.corp:3128",
    ] {
        let error = value.parse::<UpstreamProxy>().unwrap_err();
        let message = error.to_string();
        assert!(!message.contains("hunter2"), "{message}");
        assert!(!message.contains("user"), "{message}");
    }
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
    source.set(UPSTREAM_PROXY_ENV, "https://proxy.corp:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Err(UpstreamProxyError::Scheme)
    );
    source.set(UPSTREAM_PROXY_ENV, "http://10.0.0.5:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Ok(Some(proxy("http://10.0.0.5:3128")))
    );
    source.set(UPSTREAM_PROXY_ENV, "http://proxy.corp:3128");
    assert_eq!(
        UpstreamProxy::from_environment(&source),
        Ok(Some(proxy("http://proxy.corp:3128")))
    );
}

#[tokio::test]
async fn routes_only_globally_routable_ipv4_through_the_proxy() {
    let configured = resolved("http://10.0.0.5:3128").await;
    let proxy_address = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 5), 3128);
    let public: SocketAddr = "93.184.216.34:443".parse().unwrap();

    assert_eq!(ResolvedUpstreamProxy::route(None, public), Route::Direct);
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
            ResolvedUpstreamProxy::route(Some(&configured), global.parse().unwrap()),
            Route::Proxy(ProxyDialPlan {
                addresses: vec![proxy_address],
                attempt_seq: 0,
                is_dynamic: false,
            }),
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
            ResolvedUpstreamProxy::route(Some(&configured), direct.parse().unwrap()),
            Route::Direct,
            "{direct}"
        );
    }
}

#[tokio::test]
async fn guest_flows_to_the_proxy_address_are_refused_on_every_port() {
    for configured in ["http://10.0.0.5:3128", "http://93.184.216.5:3128"] {
        let configured = resolved(configured).await;
        let ip = *configured.addresses()[0].ip();
        for dst in [
            SocketAddr::from((ip, 3128)),
            SocketAddr::from((ip, 443)),
            SocketAddr::from((ip.to_ipv6_mapped(), 3128)),
        ] {
            assert_eq!(
                ResolvedUpstreamProxy::route(Some(&configured), dst),
                Route::ProxyAddress,
                "{dst}"
            );
        }
    }
}

#[tokio::test]
async fn globally_routable_udp_is_refused_except_dns() {
    let configured = resolved("http://10.0.0.5:3128").await;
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
            ResolvedUpstreamProxy::refuses_udp(Some(&configured), dst.parse().unwrap()),
            refused,
            "{dst}"
        );
    }
    assert!(!ResolvedUpstreamProxy::refuses_udp(
        None,
        "93.184.216.34:443".parse().unwrap()
    ));
}

#[tokio::test]
async fn hostname_resolution_deduplicates_ipv4_ignores_ipv6_and_blocks_all_resolved_ips() {
    let (resolver, calls) = scripted_resolver([Ok(vec![
        "2001:db8::1".parse().unwrap(),
        "10.0.0.5".parse().unwrap(),
        "10.0.0.6".parse().unwrap(),
        "10.0.0.5".parse().unwrap(),
        "::ffff:93.184.216.5".parse().unwrap(),
    ])]);

    let configured = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        HOSTNAME_REFRESH_INTERVAL,
        FAILED_REFRESH_RETRY_INTERVAL,
        RESOLVE_TIMEOUT,
        false,
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        configured.addresses(),
        vec![
            "10.0.0.5:3128".parse().unwrap(),
            "10.0.0.6:3128".parse().unwrap(),
            "93.184.216.5:3128".parse().unwrap(),
        ]
    );

    // Every resolved IPv4 address is refused as a guest destination for both
    // TCP and UDP on every port, while other private IPs stay direct.
    for blocked in [
        "10.0.0.5:3128",
        "10.0.0.5:443",
        "10.0.0.5:53",
        "[::ffff:10.0.0.5]:80",
        "10.0.0.6:22",
        "93.184.216.5:443",
        "93.184.216.5:53",
    ] {
        let dst: SocketAddr = blocked.parse().unwrap();
        assert_eq!(
            ResolvedUpstreamProxy::route(Some(&configured), dst),
            Route::ProxyAddress,
            "{blocked}"
        );
        assert!(
            ResolvedUpstreamProxy::refuses_udp(Some(&configured), dst),
            "{blocked}"
        );
    }
    assert_eq!(
        ResolvedUpstreamProxy::route(Some(&configured), "10.0.0.7:443".parse().unwrap()),
        Route::Direct
    );

    // Consecutive public routes rotate starting address across all A records.
    let public: SocketAddr = "93.184.216.34:443".parse().unwrap();
    let first = match ResolvedUpstreamProxy::route(Some(&configured), public) {
        Route::Proxy(plan) => plan.addresses,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let second = match ResolvedUpstreamProxy::route(Some(&configured), public) {
        Route::Proxy(plan) => plan.addresses,
        other => panic!("expected proxy route, got {other:?}"),
    };
    assert_eq!(first[0], "10.0.0.5:3128".parse().unwrap());
    assert_eq!(second[0], "10.0.0.6:3128".parse().unwrap());
    assert_eq!(first.len(), 3);
    assert_eq!(second.len(), 3);
}

#[tokio::test]
async fn startup_resolution_fails_loudly_on_error_ipv6_only_timeout_or_reserved_ip() {
    // Lookup error.
    let (resolver, _) = scripted_resolver([Err(io::Error::other("nxdomain"))]);
    let err = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        HOSTNAME_REFRESH_INTERVAL,
        FAILED_REFRESH_RETRY_INTERVAL,
        RESOLVE_TIMEOUT,
        false,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, UpstreamProxyResolveError::Lookup(_)),
        "{err:?}"
    );

    // IPv6-only answer yields no usable IPv4 address.
    let (resolver, _) = scripted_resolver([Ok(vec!["2001:db8::1".parse().unwrap()])]);
    let err = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        HOSTNAME_REFRESH_INTERVAL,
        FAILED_REFRESH_RETRY_INTERVAL,
        RESOLVE_TIMEOUT,
        false,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, UpstreamProxyResolveError::NoIpv4Addresses),
        "{err:?}"
    );

    // Any reserved address among multiple A records fails the whole startup.
    for reserved in [
        "127.0.0.1",
        "169.254.169.254",
        "10.11.0.1",
        "10.12.0.1",
        "0.0.0.0",
        "224.0.0.1",
    ] {
        let (resolver, _) = scripted_resolver([Ok(vec![
            "10.0.0.5".parse().unwrap(),
            reserved.parse().unwrap(),
        ])]);
        let err = ResolvedUpstreamProxy::for_test_hostname(
            "http://proxy.corp:3128",
            resolver,
            HOSTNAME_REFRESH_INTERVAL,
            FAILED_REFRESH_RETRY_INTERVAL,
            RESOLVE_TIMEOUT,
            false,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, UpstreamProxyResolveError::ReservedAddress),
            "{reserved}: {err:?}"
        );
    }

    // Timeout.
    let hanging: ResolverFn = Arc::new(|_, _| Box::pin(std::future::pending()));
    let err = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        hanging,
        HOSTNAME_REFRESH_INTERVAL,
        FAILED_REFRESH_RETRY_INTERVAL,
        Duration::from_millis(20),
        false,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, UpstreamProxyResolveError::TimedOut),
        "{err:?}"
    );
}

#[tokio::test]
async fn real_node_resolver_rejects_localhost_and_unresolvable_names() {
    let err = proxy("http://localhost:3128").resolve().await.unwrap_err();
    assert!(
        matches!(err, UpstreamProxyResolveError::ReservedAddress),
        "{err:?}"
    );

    let err = proxy("http://nonexistent.invalid:3128")
        .resolve()
        .await
        .unwrap_err();
    assert!(
        matches!(err, UpstreamProxyResolveError::Lookup(_)),
        "{err:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn refreshes_on_interval_expiry_and_keeps_last_good_on_later_failure() {
    let (resolver, calls) = scripted_resolver([
        Ok(vec!["10.0.0.5".parse().unwrap()]),
        // First refresh fails with lookup error -> keep 10.0.0.5.
        Err(io::Error::other("temporary servfail")),
        // Second refresh returns a reserved IP -> reject and keep 10.0.0.5.
        Ok(vec!["169.254.169.254".parse().unwrap()]),
        // Third refresh succeeds with rotated IP -> switch to 10.0.0.6.
        Ok(vec!["10.0.0.6".parse().unwrap()]),
    ]);

    let configured = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        RESOLVE_TIMEOUT,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        configured.addresses(),
        vec!["10.0.0.5:3128".parse().unwrap()]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Before the refresh interval elapses, no lookup occurs.
    tokio::time::advance(Duration::from_secs(29)).await;
    configured.refresh_if_stale().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Past the refresh interval: lookup fails, last good address stays active.
    tokio::time::advance(Duration::from_secs(2)).await;
    configured.refresh_if_stale().await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        configured.addresses(),
        vec!["10.0.0.5:3128".parse().unwrap()]
    );
    assert_eq!(
        ResolvedUpstreamProxy::route(Some(&configured), "10.0.0.5:3128".parse().unwrap()),
        Route::ProxyAddress
    );

    // Failed refresh backs off for 5s so normal traffic does not hammer DNS.
    tokio::time::advance(Duration::from_secs(4)).await;
    configured.refresh_if_stale().await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // After backoff, reserved IP answer is rejected and last good stays active.
    tokio::time::advance(Duration::from_secs(2)).await;
    configured.refresh_if_stale().await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        configured.addresses(),
        vec!["10.0.0.5:3128".parse().unwrap()]
    );

    // After backoff again, healthy update rotates to 10.0.0.6 and UDP check
    // immediately refuses the new proxy IP even without prior TCP traffic.
    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(
        configured
            .refuses_udp_async("10.0.0.6:3128".parse().unwrap())
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        configured.addresses(),
        vec!["10.0.0.6:3128".parse().unwrap()]
    );
    assert!(
        !configured
            .refuses_udp_async("10.0.0.5:3128".parse().unwrap())
            .await
    );
}

#[tokio::test]
async fn concurrent_connect_failure_refreshes_coalesce_to_one_lookup() {
    let calls = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Notify::new());
    let resolver_calls = Arc::clone(&calls);
    let resolver_gate = Arc::clone(&gate);
    let resolver: ResolverFn = Arc::new(move |_, _| {
        let count = resolver_calls.fetch_add(1, Ordering::SeqCst);
        let gate = Arc::clone(&resolver_gate);
        Box::pin(async move {
            if count == 0 {
                Ok(vec!["10.0.0.5".parse().unwrap()])
            } else {
                gate.notified().await;
                Ok(vec!["10.0.0.6".parse().unwrap()])
            }
        })
    });

    let configured = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        HOSTNAME_REFRESH_INTERVAL,
        FAILED_REFRESH_RETRY_INTERVAL,
        RESOLVE_TIMEOUT,
        false,
    )
    .await
    .unwrap();

    let plan =
        match ResolvedUpstreamProxy::route(Some(&configured), "93.184.216.34:443".parse().unwrap())
        {
            Route::Proxy(plan) => plan,
            other => panic!("expected proxy route, got {other:?}"),
        };

    let p1 = configured.clone();
    let p2 = configured.clone();
    let t1 = tokio::spawn(async move {
        p1.refresh_after_connect_failure(plan.attempt_seq, Duration::from_secs(5))
            .await;
    });
    let t2 = tokio::spawn(async move {
        p2.refresh_after_connect_failure(plan.attempt_seq, Duration::from_secs(5))
            .await;
    });
    tokio::task::yield_now().await;
    gate.notify_waiters();
    t1.await.unwrap();
    t2.await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        configured.addresses(),
        vec!["10.0.0.6:3128".parse().unwrap()]
    );
}
