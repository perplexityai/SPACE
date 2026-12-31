use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures_util::future::join_all;
use hickory_resolver::proto::rr::rdata::A;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::*;

const UDP_ANSWER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
const TCP_ANSWER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
const TRUNCATED_ON_UDP: &str = "large.example.";

// Both reserved resolvers send admitted questions to the configured plain-DNS
// server. A truncated UDP answer must be asked again over TCP: the server has
// one UDP and one TCP connection config on the same port, and a dial for one
// must not reuse the other's connector.
#[tokio::test]
async fn plain_dns_upstream_answers_both_reserved_resolvers_with_tcp_fallback() {
    let upstream = PlainDnsUpstream::start().await;
    let core = plain_dns_core(&[upstream.addr]);

    tokio::time::timeout(Duration::from_secs(5), async {
        for (resolver, name) in [
            (ReservedResolver::Cloudflare, "small.example."),
            (ReservedResolver::Google, "small.example."),
            (ReservedResolver::Google, TRUNCATED_ON_UDP),
        ] {
            let expected = if name == TRUNCATED_ON_UDP {
                TCP_ANSWER
            } else {
                UDP_ANSWER
            };
            assert_eq!(
                answers(&core, resolver, name).await,
                vec![expected],
                "{resolver:?} {name}"
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(*upstream.tcp_queries.lock(), vec![TRUNCATED_ON_UDP]);
}

// Servers are asked in the operator's order, and a server that does not
// answer must leave time in the pool's single attempt deadline for the next.
// Each query is one datagram: a silent server is sent no retries.
#[tokio::test]
async fn a_silent_first_server_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(600);
    let silent = SilentUpstream::start().await;
    let healthy = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[silent.addr, healthy.addr], attempt_timeout);

    let started = Instant::now();
    for resolver in [ReservedResolver::Cloudflare, ReservedResolver::Google] {
        assert_eq!(
            answers(&core, resolver, "small.example.").await,
            vec![UDP_ANSWER],
            "{resolver:?}"
        );
    }
    assert!(started.elapsed() < 2 * attempt_timeout);
    assert_eq!(silent.names.lock().len(), 2);
}

// A server that truncates its UDP answer and then does not answer over TCP
// must leave time for the next server within the pool's single attempt
// deadline.
#[tokio::test]
async fn a_server_that_stalls_after_truncating_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(600);
    let stalling = StallingTcpUpstream::start().await;
    let healthy = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[stalling.addr, healthy.addr], attempt_timeout);

    let started = Instant::now();
    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
        vec![TCP_ANSWER]
    );
    let elapsed = started.elapsed();
    assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
    assert_eq!(stalling.tcp_connections.load(Ordering::SeqCst), 1);
}

// One server's stages (UDP answer, TCP connect, and TCP answer) must share a
// single deadline so a server that is slow in each stage still leaves time
// within the pool's attempt timeout for the next server.
#[tokio::test]
async fn a_server_that_is_slow_across_all_stages_leaves_time_for_the_next() {
    let attempt_timeout = Duration::from_millis(1_000);

    // Stage 1 (280ms) + stage 2 (280ms) already exceed the 500ms share: the
    // dial itself must stop at 500ms so the healthy second server is tried in
    // time.
    let exceeds_during_connect = async {
        let limits = Arc::new(PlainDnsLimits::new());
        let stalling = DelayedStallingTcpUpstream::start(
            Duration::from_millis(280),
            Duration::from_millis(280),
            limits.tcp_connections.clone(),
        )
        .await;
        let healthy = PlainDnsUpstream::start().await;
        let core = plain_dns_core_with_limits_and_timeout(
            &[stalling.addr, healthy.addr],
            limits,
            attempt_timeout,
        );

        let started = Instant::now();
        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
        let elapsed = started.elapsed();
        assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
    };

    // Stage 1 (200ms) + stage 2 (200ms) leave 100ms for the stalled TCP answer
    // so all three stages run and stop at the 500ms share, leaving time for a
    // second server that answers in 200ms within the 1s attempt.
    let exceeds_during_tcp_answer = async {
        let limits = Arc::new(PlainDnsLimits::new());
        let stalling = DelayedStallingTcpUpstream::start(
            Duration::from_millis(200),
            Duration::from_millis(200),
            limits.tcp_connections.clone(),
        )
        .await;
        let healthy = PlainDnsUpstream::start_with_tcp_delay(Duration::from_millis(200)).await;
        let core = plain_dns_core_with_limits_and_timeout(
            &[stalling.addr, healthy.addr],
            limits,
            attempt_timeout,
        );

        let started = Instant::now();
        assert_eq!(
            answers(&core, ReservedResolver::Cloudflare, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
        let elapsed = started.elapsed();
        assert!(elapsed < attempt_timeout, "answered after {elapsed:?}");
        assert_eq!(stalling.tcp_connections.load(Ordering::SeqCst), 1);
    };

    tokio::join!(exceeds_during_connect, exceeds_during_tcp_answer);
}

// Sharing one deadline across stages must not shrink a single stage below the
// server's full share of the attempt timeout.
#[tokio::test]
async fn a_slow_single_stage_answer_gets_the_servers_full_share() {
    let attempt_timeout = Duration::from_millis(800);
    let slow_udp = DelayedUdpUpstream::start(Duration::from_millis(250)).await;
    let backup = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_timeout(&[slow_udp.addr, backup.addr], attempt_timeout);

    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, "small.example.").await,
        vec![UDP_ANSWER]
    );
    assert_eq!(backup.udp_queries.load(Ordering::SeqCst), 0);
}

// A cold burst of truncated lookups leaves Hickory holding one pooled handle
// per lookup, all sharing one TCP exchange. When a later lookup times out on
// that exchange while the server keeps the connection open, the failed socket
// and its permit must close even though unused handles still reference it.
#[tokio::test]
async fn failed_shared_tcp_connection_closes_despite_unused_cold_burst_handles() {
    let limits = Arc::new(PlainDnsLimits::new());
    let upstream = ToggleableTcpUpstream::start().await;
    let core = plain_dns_core_with_limits_and_timeout(
        &[upstream.addr],
        limits.clone(),
        Duration::from_millis(400),
    );

    let burst = join_all((0..8).map(|index| {
        let core = &core;
        async move {
            let name = format!("large-burst-{index}.example.");
            answers(core, ReservedResolver::Cloudflare, &name).await
        }
    }))
    .await;
    for ips in burst {
        assert_eq!(ips, vec![TCP_ANSWER]);
    }
    assert_eq!(upstream.accepted(), 1);
    assert_eq!(
        limits.tcp_connections.available_permits(),
        MAX_UPSTREAM_TCP_CONNECTIONS - 1
    );

    upstream.set_stall(true);
    assert_eq!(
        response_code(
            &core,
            ReservedResolver::Cloudflare,
            "large-stall.example.".to_owned()
        )
        .await,
        ResponseCode::ServFail
    );

    tokio::time::timeout(Duration::from_secs(2), upstream.until_closed(1))
        .await
        .expect("failed shared TCP connection must close even while unused handles remain");
    assert_eq!(
        limits.tcp_connections.available_permits(),
        MAX_UPSTREAM_TCP_CONNECTIONS
    );

    upstream.set_stall(false);
    assert_eq!(
        answers(&core, ReservedResolver::Cloudflare, "large-after.example.").await,
        vec![TCP_ANSWER]
    );
    assert_eq!(upstream.accepted(), 2);
}

// A guest that keeps every lookup slot busy on a silent upstream must not
// open more upstream sockets than the gateway's file-descriptor budget counts.
// Each socket must come back when its query times out, and a silent server
// gets one datagram for each query.
#[tokio::test]
async fn upstream_udp_sockets_stay_within_their_budget() {
    let limits = Arc::new(PlainDnsLimits::new());
    let silent = SilentUpstream::start().await;
    let core = plain_dns_core_with_limits_and_timeout(
        &[silent.addr],
        limits.clone(),
        Duration::from_millis(400),
    );

    let lookups = (0..MAX_CONCURRENT_LOOKUPS).flat_map(|index| {
        [ReservedResolver::Cloudflare, ReservedResolver::Google]
            .map(|resolver| response_code(&core, resolver, format!("host-{index}.example.")))
    });
    let (codes, (ports, available_permits)) = tokio::join!(join_all(lookups), async {
        silent.until_received(MAX_UPSTREAM_UDP_SOCKETS).await;
        (
            silent.ports.lock().len(),
            limits.udp_sockets.available_permits(),
        )
    });
    assert_eq!(ports, MAX_UPSTREAM_UDP_SOCKETS);
    assert_eq!(available_permits, 0);
    assert!(codes.iter().all(|code| *code == ResponseCode::ServFail));
    assert_eq!(
        limits.udp_sockets.available_permits(),
        MAX_UPSTREAM_UDP_SOCKETS
    );

    limits.queries.refill_for_test();
    let lookups = (0..MAX_UPSTREAM_UDP_SOCKETS).map(|index| {
        let resolver = if index % 2 == 0 {
            ReservedResolver::Cloudflare
        } else {
            ReservedResolver::Google
        };
        response_code(&core, resolver, format!("again-{index}.example."))
    });
    join_all(lookups).await;
    let mut again: Vec<_> = silent
        .names
        .lock()
        .iter()
        .filter(|name| name.starts_with("again-"))
        .cloned()
        .collect();
    let sent = again.len();
    again.sort();
    again.dedup();
    // Every query was sent, so every socket came back, and none twice.
    assert_eq!(
        (sent, again.len()),
        (MAX_UPSTREAM_UDP_SOCKETS, MAX_UPSTREAM_UDP_SOCKETS)
    );
}

// One sandbox must not send a shared resolver more than its query rate, over
// UDP or TCP. After a rate refusal fails a UDP connection, Hickory sends the
// next queries on the TCP connection that a truncated answer opened. A query
// over the rate fails instead of moving to the next server, which may not
// know the first server's private zones.
#[tokio::test]
async fn plain_dns_queries_stay_within_the_query_rate() {
    let first = PlainDnsUpstream::start().await;
    let second = PlainDnsUpstream::start().await;
    let core = plain_dns_core(&[first.addr, second.addr]);

    let started = Instant::now();
    for resolver in [ReservedResolver::Cloudflare, ReservedResolver::Google] {
        assert_eq!(
            answers(&core, resolver, TRUNCATED_ON_UDP).await,
            vec![TCP_ANSWER]
        );
    }
    // Each batch fits in the lookup slots, so only the rate can refuse it.
    let mut codes = Vec::new();
    for batch in 0..16 {
        codes.extend(
            join_all((0..2 * MAX_CONCURRENT_LOOKUPS).map(|index| {
                let resolver = if index % 2 == 0 {
                    ReservedResolver::Cloudflare
                } else {
                    ReservedResolver::Google
                };
                response_code(&core, resolver, format!("host-{batch}-{index}.example."))
            }))
            .await,
        );
    }
    let elapsed = started.elapsed().as_secs_f64();

    let queries = first.udp_queries.load(Ordering::SeqCst) + first.tcp_queries.lock().len();
    let allowed = f64::from(PLAIN_DNS_QUERIES_PER_SECOND) * (1.0 + elapsed);
    assert!(
        queries as f64 <= allowed,
        "{queries} queries in {elapsed} s"
    );
    assert_eq!(second.udp_queries.load(Ordering::SeqCst), 0);
    assert!(second.tcp_queries.lock().is_empty());
    // Each truncated lookup sent two queries; each answered batch lookup one.
    assert_eq!(
        codes
            .iter()
            .filter(|code| **code == ResponseCode::NoError)
            .count()
            + 4,
        queries
    );
    assert!(codes.contains(&ResponseCode::ServFail));
}

// Hickory dials TCP for each truncated lookup that finds no pooled
// connection, so a cold burst dials many at once, and a rate refusal makes
// Hickory give up its connection. Neither may leave the upstream TCP
// connections held while the server keeps them open, or TCP fallback stays
// broken for the whole gateway. A refused query reports its reason.
#[tokio::test]
async fn truncated_bursts_with_rate_refusals_keep_tcp_fallback_working() {
    let limits = Arc::new(PlainDnsLimits::new());
    let upstream = PlainDnsUpstream::start().await;
    let core = plain_dns_core_with_limits(&[upstream.addr], limits.clone());
    let burst = |wave: &'static str, lookups: usize| {
        join_all((0..lookups).map(|index| {
            let resolver = if index % 2 == 0 {
                ReservedResolver::Cloudflare
            } else {
                ReservedResolver::Google
            };
            response_code(&core, resolver, format!("large-{wave}-{index}.example."))
        }))
    };

    let capture = pplx_space_metrics_emit::test_capture::capture_values_guard();
    let codes = burst("cold", 2 * MAX_CONCURRENT_LOOKUPS).await;
    let samples = capture.finish();
    assert!(codes.contains(&ResponseCode::ServFail));
    assert!(samples.iter().any(|sample| {
        sample.name == "gateway.reserved_dns.request.duration_ms"
            && sample
                .tags
                .contains(&"reason:upstream_rate_limited".to_owned())
    }));

    // Each lookup costs two queries; refill the bucket deterministically instead
    // of sleeping on wall-clock refill.
    limits.queries.refill_for_test();
    let codes = burst("warm", 32).await;
    assert!(
        codes.iter().all(|code| *code == ResponseCode::NoError),
        "{codes:?}"
    );
    // One connection for each reserved resolver.
    assert_eq!(upstream.tcp_connections.load(Ordering::SeqCst), 2);
}

#[test]
fn the_query_rate_refills_at_its_rate_up_to_its_burst() {
    let start = Instant::now();
    let rate = QueryRate::new(4, start);
    let acquired = |at| (0..8).filter(|_| rate.try_acquire_at(at)).count();

    assert_eq!(acquired(start), 4);
    assert_eq!(acquired(start + Duration::from_millis(500)), 2);
    assert_eq!(acquired(start + Duration::from_secs(60)), 4);
}

// Callers read the clock before they take the bucket's lock, so a caller can
// bring an earlier time than the last refill. It must not credit again.
#[test]
fn the_query_rate_does_not_credit_a_time_twice() {
    let start = Instant::now();
    let rate = QueryRate::new(4, start);
    let acquired = |at| (0..8).filter(|_| rate.try_acquire_at(at)).count();
    let later = start + Duration::from_millis(500);

    assert_eq!(acquired(start), 4);
    assert_eq!(acquired(later), 2);
    assert_eq!(acquired(start), 0);
    assert_eq!(acquired(later), 0);
}

/// A core whose two reserved resolvers ask `servers` over plain DNS, built as
/// [`ReservedDnsCore::new`] builds it except for the outbound mark.
fn plain_dns_core(servers: &[SocketAddr]) -> ReservedDnsCore {
    plain_dns_core_with_limits(servers, Arc::new(PlainDnsLimits::new()))
}

fn plain_dns_core_with_timeout(
    servers: &[SocketAddr],
    attempt_timeout: Duration,
) -> ReservedDnsCore {
    plain_dns_core_with_limits_and_timeout(
        servers,
        Arc::new(PlainDnsLimits::new()),
        attempt_timeout,
    )
}

fn plain_dns_core_with_limits(
    servers: &[SocketAddr],
    limits: Arc<PlainDnsLimits>,
) -> ReservedDnsCore {
    plain_dns_core_with_limits_and_timeout(servers, limits, ATTEMPT_TIMEOUT)
}

fn plain_dns_core_with_limits_and_timeout(
    servers: &[SocketAddr],
    limits: Arc<PlainDnsLimits>,
    attempt_timeout: Duration,
) -> ReservedDnsCore {
    ReservedDnsCore::with_resolver(
        Arc::new(
            HickoryResolverSet::new(
                &ResolverSlots::new(MAX_CONCURRENT_LOOKUPS),
                |_| plain_dns_servers(servers.iter().copied()),
                |lookup_slots| GatewayRuntimeProvider {
                    handle: TokioHandle::default(),
                    outbound_mark: None,
                    lookup_slots,
                    plain_dns: Some(limits.clone()),
                },
                attempt_timeout,
            )
            .unwrap(),
        ),
        MAX_CONCURRENT_LOOKUPS,
        |_, _| true,
    )
}

async fn answers(core: &ReservedDnsCore, resolver: ReservedResolver, name: &str) -> Vec<Ipv4Addr> {
    let reply = reply(core, resolver, name).await;
    assert_eq!(reply.metadata.response_code, ResponseCode::NoError);
    reply
        .answers
        .iter()
        .filter_map(|record| match record.data {
            RData::A(A(ip)) => Some(ip),
            _ => None,
        })
        .collect()
}

async fn response_code(
    core: &ReservedDnsCore,
    resolver: ReservedResolver,
    name: String,
) -> ResponseCode {
    reply(core, resolver, &name).await.metadata.response_code
}

async fn reply(core: &ReservedDnsCore, resolver: ReservedResolver, name: &str) -> Message {
    let mut message = Message::new(0x1234, MessageType::Query, OpCode::Query);
    message.metadata.recursion_desired = true;
    message
        .queries
        .push(Query::query(Name::from_ascii(name).unwrap(), RecordType::A));
    let ResolveOutcome::Reply(reply) = core
        .resolve(
            "test",
            resolver,
            &message.to_vec().unwrap(),
            &NetworkPolicyV1::allow_all(),
            &CancellationToken::new(),
        )
        .await
    else {
        panic!("resolution unexpectedly cancelled");
    };
    Message::from_vec(&reply).unwrap()
}

/// A UDP resolver that never answers, and records what it receives.
struct SilentUpstream {
    addr: SocketAddr,
    /// The question name of each datagram, in arrival order.
    names: Arc<parking_lot::Mutex<Vec<String>>>,
    /// The distinct source ports, one for each gateway socket.
    ports: Arc<parking_lot::Mutex<HashSet<u16>>>,
    received: watch::Sender<usize>,
}

impl SilentUpstream {
    async fn start() -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let names: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let ports: Arc<parking_lot::Mutex<HashSet<u16>>> = Arc::default();
        let (received, _) = watch::channel(0usize);
        let (recorded, seen, count) = (names.clone(), ports.clone(), received.clone());
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let query = Message::from_vec(&buffer[..length]).unwrap();
                recorded.lock().push(query.queries[0].name.to_ascii());
                seen.lock().insert(peer.port());
                count.send_modify(|received| *received += 1);
            }
        });
        Self {
            addr,
            names,
            ports,
            received,
        }
    }

    async fn until_received(&self, expected: usize) {
        self.received
            .subscribe()
            .wait_for(|received| *received >= expected)
            .await
            .unwrap();
    }
}

/// A resolver that truncates every UDP answer, and accepts TCP connections
/// but never answers on them.
struct StallingTcpUpstream {
    addr: SocketAddr,
    tcp_connections: Arc<AtomicUsize>,
}

impl StallingTcpUpstream {
    async fn start() -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let tcp = TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let tcp_connections = Arc::<AtomicUsize>::default();
        let count = tcp_connections.clone();
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(tcp.accept().await.unwrap().0);
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        Self {
            addr,
            tcp_connections,
        }
    }
}

/// A resolver that waits `udp_delay` before sending a truncated UDP answer,
/// holds all upstream TCP permits for `connect_delay` so the TCP connect waits,
/// and accepts TCP connections without answering.
struct DelayedStallingTcpUpstream {
    addr: SocketAddr,
    tcp_connections: Arc<AtomicUsize>,
}

impl DelayedStallingTcpUpstream {
    async fn start(
        udp_delay: Duration,
        connect_delay: Duration,
        tcp_permits: Arc<Semaphore>,
    ) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let tcp = TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                tokio::time::sleep(udp_delay).await;
                let permits = tcp_permits
                    .clone()
                    .acquire_many_owned(u32::try_from(MAX_UPSTREAM_TCP_CONNECTIONS).unwrap())
                    .await
                    .unwrap();
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(connect_delay).await;
                    drop(permits);
                });
            }
        });
        let tcp_connections = Arc::<AtomicUsize>::default();
        let count = tcp_connections.clone();
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(tcp.accept().await.unwrap().0);
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        Self {
            addr,
            tcp_connections,
        }
    }
}

/// A UDP resolver that waits `delay` before answering.
struct DelayedUdpUpstream {
    addr: SocketAddr,
}

impl DelayedUdpUpstream {
    async fn start(delay: Duration) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                answer(&mut response, UDP_ANSWER);
                tokio::time::sleep(delay).await;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        Self { addr }
    }
}

/// A resolver that truncates every UDP query, never closes a TCP connection
/// from the server side, and can be switched between answering and stalling on
/// TCP while reporting accepted and client-closed TCP connections.
struct ToggleableTcpUpstream {
    addr: SocketAddr,
    stall: Arc<AtomicBool>,
    connections: watch::Sender<(usize, usize)>,
}

impl ToggleableTcpUpstream {
    async fn start() -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let tcp = TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                response.metadata.truncation = true;
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let stall = Arc::new(AtomicBool::new(false));
        let (connections, _) = watch::channel((0usize, 0usize));
        let tcp_stall = stall.clone();
        let tcp_connections = connections.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                tcp_connections.send_modify(|(accepted, _)| *accepted += 1);
                let stall = tcp_stall.clone();
                let connections = tcp_connections.clone();
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        if stream.read_exact(&mut wire).await.is_err() {
                            break;
                        }
                        if stall.load(Ordering::Acquire) {
                            continue;
                        }
                        let mut response = Message::from_vec(&wire).unwrap().into_response();
                        answer(&mut response, TCP_ANSWER);
                        let wire = response.to_vec().unwrap();
                        let mut frame = u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                        frame.extend_from_slice(&wire);
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                    connections.send_modify(|(_, closed)| *closed += 1);
                });
            }
        });
        Self {
            addr,
            stall,
            connections,
        }
    }

    fn set_stall(&self, stall: bool) {
        self.stall.store(stall, Ordering::Release);
    }

    fn accepted(&self) -> usize {
        self.connections.borrow().0
    }

    async fn until_closed(&self, expected: usize) {
        self.connections
            .subscribe()
            .wait_for(|(_, closed)| *closed >= expected)
            .await
            .unwrap();
    }
}

/// A resolver on one loopback port that answers over UDP, except that it
/// truncates [`TRUNCATED_ON_UDP`] and other names that start with `large`,
/// and answers every question over TCP. It never closes a TCP connection.
struct PlainDnsUpstream {
    addr: SocketAddr,
    udp_queries: Arc<AtomicUsize>,
    tcp_queries: Arc<parking_lot::Mutex<Vec<String>>>,
    tcp_connections: Arc<AtomicUsize>,
}

impl PlainDnsUpstream {
    async fn start() -> Self {
        Self::start_with_tcp_delay(Duration::ZERO).await
    }

    async fn start_with_tcp_delay(tcp_delay: Duration) -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let tcp = TcpListener::bind(addr).await.unwrap();
        let tcp_queries: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let udp_queries = Arc::<AtomicUsize>::default();
        let count = udp_queries.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                if response.queries[0].name.to_ascii().starts_with("large") {
                    response.metadata.truncation = true;
                } else {
                    answer(&mut response, UDP_ANSWER);
                }
                udp.send_to(&response.to_vec().unwrap(), peer)
                    .await
                    .unwrap();
            }
        });
        let queries = Arc::clone(&tcp_queries);
        let tcp_connections = Arc::<AtomicUsize>::default();
        let accepted = tcp_connections.clone();
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                accepted.fetch_add(1, Ordering::SeqCst);
                let queries = Arc::clone(&queries);
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        stream.read_exact(&mut wire).await.unwrap();
                        if !tcp_delay.is_zero() {
                            tokio::time::sleep(tcp_delay).await;
                        }
                        let mut response = Message::from_vec(&wire).unwrap().into_response();
                        queries.lock().push(response.queries[0].name.to_ascii());
                        answer(&mut response, TCP_ANSWER);
                        let wire = response.to_vec().unwrap();
                        let mut frame = u16::try_from(wire.len()).unwrap().to_be_bytes().to_vec();
                        frame.extend_from_slice(&wire);
                        stream.write_all(&frame).await.unwrap();
                    }
                });
            }
        });
        Self {
            addr,
            udp_queries,
            tcp_queries,
            tcp_connections,
        }
    }
}

fn answer(response: &mut Message, ip: Ipv4Addr) {
    let name = response.queries[0].name.clone();
    response
        .answers
        .push(Record::from_rdata(name, 60, RData::A(A(ip))));
}
