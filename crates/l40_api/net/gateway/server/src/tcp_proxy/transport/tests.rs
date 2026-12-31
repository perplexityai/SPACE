use super::*;

const TARGET: &str = "203.0.113.9:443";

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
    let dialer = Dialer::new(Some("http://10.0.0.5:3128".parse().unwrap()));

    let error = dialer
        .connect("10.0.0.5:22".parse().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ProxyAddress), "{error:?}");
}

/// A proxy that accepts the connection and never replies must fail at the
/// supplied connect deadline. Needs `SO_MARK`, as every gateway dial.
#[tokio::test]
async fn a_proxy_that_accepts_and_stalls_fails_at_the_deadline() {
    let deadline = Duration::from_millis(200);
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(address) = proxy.local_addr().unwrap() else {
        panic!("the test proxy listens on IPv4");
    };
    let (handshake_started, handshake_started_rx) = tokio::sync::oneshot::channel();
    let stalled = tokio::spawn(async move {
        let (mut connection, _) = proxy.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0_u8; 1];
            if connection.read(&mut byte).await.unwrap() == 0 {
                break;
            }
            request.push(byte[0]);
        }
        assert!(
            request.ends_with(b"\r\n\r\n"),
            "the stalled proxy must receive the CONNECT request head"
        );
        let _ = handshake_started.send(());
        std::future::pending::<()>().await;
        drop(connection);
    });

    let started = tokio::time::Instant::now();
    let attempt = tokio::spawn(connect_through(address, TARGET.parse().unwrap(), deadline));

    // Complete the real loopback dial and CONNECT write before pausing time so
    // Tokio's paused-clock auto-advance cannot race the socket setup.
    tokio::time::timeout(Duration::from_secs(5), handshake_started_rx)
        .await
        .expect("the stalled proxy must receive the CONNECT request")
        .expect("the stalled proxy task must stay alive");

    tokio::time::pause();
    let handshake_elapsed = started.elapsed();
    assert!(
        handshake_elapsed < deadline,
        "CONNECT handshake took {handshake_elapsed:?}, already past {deadline:?}"
    );
    assert!(
        !attempt.is_finished(),
        "the stalled handshake must still be waiting before the deadline"
    );

    let remaining = deadline.saturating_sub(handshake_elapsed);
    if let Some(before_deadline) = remaining.checked_sub(Duration::from_millis(10)) {
        tokio::time::advance(before_deadline).await;
        tokio::task::yield_now().await;
        assert!(
            !attempt.is_finished(),
            "the stalled handshake must not time out before the deadline"
        );
    }

    // `connect_through` armed its timeout between `started` and
    // `handshake_started`, so advancing past `handshake_elapsed + deadline`
    // (with 2 ms for timer-wheel granularity) crosses the supplied deadline.
    let deadline_ceiling = handshake_elapsed + deadline + Duration::from_millis(2);
    tokio::time::advance(deadline_ceiling.saturating_sub(started.elapsed())).await;
    tokio::task::yield_now().await;
    assert!(
        attempt.is_finished(),
        "the stalled handshake must complete at the supplied {deadline:?} deadline"
    );

    let outcome = tokio::time::timeout(Duration::from_secs(5), attempt)
        .await
        .expect("the deadline must end the stalled handshake")
        .expect("connect_through task must not panic");

    assert!(matches!(outcome, Err(Error::Timeout)), "{outcome:?}");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= deadline && elapsed <= deadline_ceiling,
        "stalled handshake timed out at {elapsed:?}, expected within [{deadline:?}, {deadline_ceiling:?}]"
    );
    stalled.abort();
}
