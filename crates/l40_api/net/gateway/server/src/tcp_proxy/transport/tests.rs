use super::*;
use crate::upstream_proxy::UpstreamProxy;
use std::collections::VecDeque;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

const TARGET: &str = "203.0.113.9:443";
const GLOBAL_TARGET: &str = "93.184.216.34:443";

/// Runs [`connect_tunnel`] against a scripted proxy and returns the request
/// the proxy received, the outcome, and the bytes the client side can read
/// after the handshake.
async fn handshake(reply: &[u8]) -> (Vec<u8>, Result<Vec<u8>, Error>) {
    let (client, mut proxy) = tokio::io::duplex(64 * 1024);
    let reply = reply.to_vec();
    let proxy_side = tokio::spawn(async move {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0_u8; 1];
            if proxy.read(&mut byte).await.unwrap() == 0 {
                break;
            }
            request.push(byte[0]);
        }
        proxy.write_all(&reply).await.unwrap();
        request
    });
    let outcome = match connect_tunnel(client, TARGET.parse().unwrap()).await {
        Ok(mut stream) => {
            let request = proxy_side.await.unwrap();
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.unwrap();
            return (request, Ok(rest));
        }
        Err(error) => Err(error),
    };
    (proxy_side.await.unwrap(), outcome)
}

fn ok_proxy_stream(reply: &'static [u8]) -> tokio::io::DuplexStream {
    let (client, mut proxy) = tokio::io::duplex(4096);
    tokio::spawn(async move {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0_u8; 1];
            if proxy.read(&mut byte).await.unwrap() == 0 {
                return;
            }
            request.push(byte[0]);
        }
        let _ = proxy.write_all(reply).await;
    });
    client
}

type TestResolver = Arc<
    dyn Fn(&str, u16) -> Pin<Box<dyn Future<Output = io::Result<Vec<IpAddr>>> + Send>>
        + Send
        + Sync,
>;

fn scripted_resolver(
    replies: impl IntoIterator<Item = io::Result<Vec<IpAddr>>>,
) -> (TestResolver, Arc<AtomicUsize>) {
    let queue = Arc::new(StdMutex::new(replies.into_iter().collect::<VecDeque<_>>()));
    let calls = Arc::new(AtomicUsize::new(0));
    let resolver_calls = Arc::clone(&calls);
    let resolver: TestResolver = Arc::new(move |_host, _port| {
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

#[tokio::test]
async fn connect_names_only_the_admitted_ip_literal_and_keeps_tunnel_bytes() {
    let (request, outcome) =
        handshake(b"HTTP/1.1 200 Connection established\r\nVia: proxy\r\n\r\norigin-bytes").await;

    assert_eq!(
        request,
        b"CONNECT 203.0.113.9:443 HTTP/1.1\r\nHost: 203.0.113.9:443\r\n\r\n"
    );
    assert_eq!(outcome.unwrap(), b"origin-bytes");
}

#[tokio::test]
async fn connect_to_an_ipv6_target_brackets_the_address() {
    let (client, mut proxy) = tokio::io::duplex(4096);
    let proxy_side = tokio::spawn(async move {
        let mut request = vec![0_u8; 128];
        let read = proxy.read(&mut request).await.unwrap();
        request.truncate(read);
        proxy.write_all(b"HTTP/1.0 200 OK\r\n\r\n").await.unwrap();
        request
    });
    connect_tunnel(client, "[2001:db8::9]:443".parse().unwrap())
        .await
        .unwrap();

    assert_eq!(
        proxy_side.await.unwrap(),
        b"CONNECT [2001:db8::9]:443 HTTP/1.1\r\nHost: [2001:db8::9]:443\r\n\r\n"
    );
}

#[tokio::test]
async fn connect_fails_when_the_proxy_does_not_open_a_tunnel() {
    for (reply, expected) in [
        (
            &b"HTTP/1.1 403 Forbidden\r\n\r\n"[..],
            ProxyError::Refused(403),
        ),
        (
            b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n",
            ProxyError::Refused(407),
        ),
        (
            b"HTTP/1.1 302 Found\r\nLocation: x\r\n\r\n",
            ProxyError::Refused(302),
        ),
        (b"HTTP/2 200\r\n\r\n", ProxyError::Malformed),
        (b"HTTP/1.1 200\r\n\r\n", ProxyError::Malformed),
        (b"HTTP/1.1 +20 OK\r\n\r\n", ProxyError::Malformed),
        (b"SSH-2.0-x\r\n\r\n", ProxyError::Malformed),
        (
            b"HTTP/1.1 200 OK\r\nnot-a-header\r\n\r\n",
            ProxyError::Malformed,
        ),
        (
            b"HTTP/1.1 200 OK\r\nVia: proxy\r\n folded\r\n\r\n",
            ProxyError::Malformed,
        ),
        (
            b"HTTP/1.1 200 OK\r\nVia : proxy\r\n\r\n",
            ProxyError::Malformed,
        ),
        (b"HTTP/1.1 200 OK\r\n: proxy\r\n\r\n", ProxyError::Malformed),
        (
            b"HTTP/1.1 200 OK\nVia: proxy\r\n\r\n",
            ProxyError::Malformed,
        ),
        (
            b"HTTP/1.1 200 OK\r\nVia: a\rb\r\n\r\n",
            ProxyError::Malformed,
        ),
        (b"HTTP/1.1 200 O\x00K\r\n\r\n", ProxyError::Malformed),
        (b"\r\n\r\n", ProxyError::Malformed),
        (b"HTTP/1.1 200 OK\r\n", ProxyError::Closed),
        (b"", ProxyError::Closed),
    ] {
        let (_, outcome) = handshake(reply).await;
        match outcome {
            Err(Error::Proxy(error)) => assert_eq!(error, expected, "{reply:?}"),
            other => panic!("{reply:?}: unexpected outcome {other:?}"),
        }
    }
}

#[tokio::test]
async fn connect_accepts_well_formed_reply_heads() {
    for reply in [
        &b"HTTP/1.1 200 \r\n\r\n"[..],
        b"HTTP/1.0 204 No Content\r\nVia: 1.1 proxy\r\nX-Empty:\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nProxy-Agent: a\tb \xc3\xa9\r\n\r\n",
    ] {
        let (_, outcome) = handshake(reply).await;
        assert!(outcome.is_ok(), "{reply:?}: {outcome:?}");
    }
}

#[tokio::test]
async fn connect_stops_reading_an_unbounded_reply_head() {
    let mut reply = b"HTTP/1.1 200 OK\r\n".to_vec();
    reply.resize(MAX_PROXY_RESPONSE_HEAD_BYTES + 1024, b'a');
    let (_, outcome) = handshake(&reply).await;

    assert!(
        matches!(outcome, Err(Error::Proxy(ProxyError::HeadTooLarge))),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn dialer_refuses_the_proxy_address_without_dialing() {
    let proxy = "http://10.0.0.5:3128"
        .parse::<UpstreamProxy>()
        .unwrap()
        .resolve()
        .await
        .unwrap();
    let dialer = Dialer::new(Some(proxy));

    let error = dialer
        .connect("10.0.0.5:22".parse().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ProxyAddress), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn dialer_refuses_newly_resolved_proxy_address_after_refresh_interval() {
    let (resolver, calls) = scripted_resolver([
        Ok(vec!["10.0.0.5".parse().unwrap()]),
        Ok(vec!["10.0.0.6".parse().unwrap()]),
    ]);
    let proxy = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(5),
        false,
    )
    .await
    .unwrap();
    let dialer = Dialer::new(Some(proxy));

    let error = dialer
        .connect("10.0.0.5:22".parse().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ProxyAddress), "{error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // After the refresh interval expires, a guest trying to connect directly
    // to the newly rotated proxy IP must be refused immediately.
    tokio::time::advance(Duration::from_secs(31)).await;
    let error = dialer
        .connect("10.0.0.6:3128".parse().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ProxyAddress), "{error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn multi_a_failover_tries_other_records_then_re_resolves_on_connect_failure() {
    let (resolver, calls) = scripted_resolver([
        Ok(vec![
            "10.0.0.5".parse().unwrap(),
            "10.0.0.6".parse().unwrap(),
        ]),
        // Re-resolve after both cached addresses fail TCP connect.
        Ok(vec!["10.0.0.7".parse().unwrap()]),
    ]);
    let proxy = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(5),
        false,
    )
    .await
    .unwrap();
    let dst: SocketAddr = GLOBAL_TARGET.parse().unwrap();

    // First dial: 10.0.0.5 refuses TCP connect, falls over to cached 10.0.0.6
    // without triggering an unnecessary re-resolve.
    let plan = match ResolvedUpstreamProxy::route(Some(&proxy), dst) {
        Route::Proxy(plan) => plan,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let dialed = Arc::new(StdMutex::new(Vec::new()));
    let dialed_clone = Arc::clone(&dialed);
    let mut stream = connect_through_with(
        &proxy,
        plan,
        dst,
        Duration::from_secs(5),
        move |addr, _timeout| {
            dialed_clone.lock().unwrap().push(addr);
            async move {
                if *addr.ip() == std::net::Ipv4Addr::new(10, 0, 0, 6) {
                    Ok(ok_proxy_stream(b"HTTP/1.1 200 OK\r\n\r\npeer-ok"))
                } else {
                    Err(Error::Io(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "down",
                    )))
                }
            }
        },
    )
    .await
    .unwrap();
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await.unwrap();
    assert_eq!(rest, b"peer-ok");
    assert_eq!(
        *dialed.lock().unwrap(),
        vec![
            "10.0.0.5:3128".parse().unwrap(),
            "10.0.0.6:3128".parse().unwrap(),
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Second dial: both 10.0.0.5 and 10.0.0.6 fail TCP connect -> forces
    // re-resolve -> discovers 10.0.0.7 and succeeds on the same flow!
    let plan = match ResolvedUpstreamProxy::route(Some(&proxy), dst) {
        Route::Proxy(plan) => plan,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let dialed = Arc::new(StdMutex::new(Vec::new()));
    let dialed_clone = Arc::clone(&dialed);
    let mut stream = connect_through_with(
        &proxy,
        plan,
        dst,
        Duration::from_secs(5),
        move |addr, _timeout| {
            dialed_clone.lock().unwrap().push(addr);
            async move {
                if *addr.ip() == std::net::Ipv4Addr::new(10, 0, 0, 7) {
                    Ok(ok_proxy_stream(b"HTTP/1.1 200 OK\r\n\r\nrotated-ok"))
                } else {
                    Err(Error::Io(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "rotated",
                    )))
                }
            }
        },
    )
    .await
    .unwrap();
    let mut rest = Vec::new();
    stream.read_to_end(&mut rest).await.unwrap();
    assert_eq!(rest, b"rotated-ok");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(proxy.addresses(), vec!["10.0.0.7:3128".parse().unwrap()]);
    assert_eq!(
        dialed.lock().unwrap().last().copied(),
        Some("10.0.0.7:3128".parse().unwrap())
    );
    // And the newly resolved IP is immediately blocked as a guest destination.
    assert_eq!(
        ResolvedUpstreamProxy::route(Some(&proxy), "10.0.0.7:443".parse().unwrap()),
        Route::ProxyAddress
    );
}

#[tokio::test]
async fn proxy_http_refusal_does_not_fail_over_or_re_resolve() {
    let (resolver, calls) = scripted_resolver([Ok(vec![
        "10.0.0.5".parse().unwrap(),
        "10.0.0.6".parse().unwrap(),
    ])]);
    let proxy = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(5),
        false,
    )
    .await
    .unwrap();
    let dst: SocketAddr = GLOBAL_TARGET.parse().unwrap();
    let plan = match ResolvedUpstreamProxy::route(Some(&proxy), dst) {
        Route::Proxy(plan) => plan,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let dialed = Arc::new(StdMutex::new(Vec::new()));
    let dialed_clone = Arc::clone(&dialed);
    let err = connect_through_with(
        &proxy,
        plan,
        dst,
        Duration::from_secs(5),
        move |addr, _timeout| {
            dialed_clone.lock().unwrap().push(addr);
            async move { Ok(ok_proxy_stream(b"HTTP/1.1 403 Forbidden\r\n\r\n")) }
        },
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, Error::Proxy(ProxyError::Refused(403))),
        "{err:?}"
    );
    assert_eq!(
        *dialed.lock().unwrap(),
        vec!["10.0.0.5:3128".parse().unwrap()]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn re_resolve_on_connect_failure_blocks_target_if_it_becomes_proxy_ip() {
    let (resolver, calls) = scripted_resolver([
        Ok(vec!["10.0.0.5".parse().unwrap()]),
        Ok(vec!["93.184.216.34".parse().unwrap()]),
    ]);
    let proxy = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(5),
        false,
    )
    .await
    .unwrap();
    let dst: SocketAddr = GLOBAL_TARGET.parse().unwrap();
    let plan = match ResolvedUpstreamProxy::route(Some(&proxy), dst) {
        Route::Proxy(plan) => plan,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let err = connect_through_with(
        &proxy,
        plan,
        dst,
        Duration::from_secs(5),
        |_addr, _timeout| async move {
            Err::<tokio::io::DuplexStream, _>(Error::Io(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "down",
            )))
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, Error::ProxyAddress), "{err:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failed_re_resolve_on_connect_failure_keeps_last_good_and_returns_error() {
    let (resolver, calls) = scripted_resolver([
        Ok(vec!["10.0.0.5".parse().unwrap()]),
        Err(io::Error::other("dns unavailable")),
    ]);
    let proxy = ResolvedUpstreamProxy::for_test_hostname(
        "http://proxy.corp:3128",
        resolver,
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(5),
        false,
    )
    .await
    .unwrap();
    let dst: SocketAddr = GLOBAL_TARGET.parse().unwrap();
    let plan = match ResolvedUpstreamProxy::route(Some(&proxy), dst) {
        Route::Proxy(plan) => plan,
        other => panic!("expected proxy route, got {other:?}"),
    };
    let err = connect_through_with(
        &proxy,
        plan,
        dst,
        Duration::from_secs(5),
        |_addr, _timeout| async move {
            Err::<tokio::io::DuplexStream, _>(Error::Io(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                "down",
            )))
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, Error::Io(_)), "{err:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(proxy.addresses(), vec!["10.0.0.5:3128".parse().unwrap()]);
    assert_eq!(
        ResolvedUpstreamProxy::route(Some(&proxy), "10.0.0.5:3128".parse().unwrap()),
        Route::ProxyAddress
    );
}

/// A proxy that accepts the connection and never replies must not hold the
/// guest past the connect deadline. Needs `SO_MARK`, as every gateway dial.
#[tokio::test]
async fn a_proxy_that_accepts_and_stalls_fails_at_the_deadline() {
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(address) = proxy.local_addr().unwrap() else {
        panic!("the test proxy listens on IPv4");
    };
    let stalled = tokio::spawn(async move {
        let (connection, _) = proxy.accept().await.unwrap();
        std::future::pending::<()>().await;
        drop(connection);
    });

    let resolved = ResolvedUpstreamProxy::for_test(address);
    let plan = ProxyDialPlan {
        addresses: vec![address],
        attempt_seq: 0,
        is_dynamic: false,
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        connect_through(
            &resolved,
            plan,
            TARGET.parse().unwrap(),
            Duration::from_millis(200),
        ),
    )
    .await
    .expect("the deadline must end the stalled handshake");

    assert!(matches!(outcome, Err(Error::Timeout)), "{outcome:?}");
    stalled.abort();
}
