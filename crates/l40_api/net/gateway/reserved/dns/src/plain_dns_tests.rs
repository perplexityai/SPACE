use hickory_resolver::proto::rr::rdata::A;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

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
    let core = ReservedDnsCore::with_resolver(
        Arc::new(
            HickoryResolverSet::new(
                &ResolverSlots::new(MAX_CONCURRENT_LOOKUPS),
                |_| plain_dns_servers(std::iter::once(upstream.addr)),
                |lookup_slots| GatewayRuntimeProvider {
                    handle: TokioHandle::default(),
                    outbound_mark: None,
                    lookup_slots,
                },
            )
            .unwrap(),
        ),
        MAX_CONCURRENT_LOOKUPS,
        |_, _| true,
    );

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

async fn answers(core: &ReservedDnsCore, resolver: ReservedResolver, name: &str) -> Vec<Ipv4Addr> {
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
    let reply = Message::from_vec(&reply).unwrap();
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

/// A resolver on one loopback port that answers over UDP, except that it
/// truncates [`TRUNCATED_ON_UDP`], and answers every question over TCP.
struct PlainDnsUpstream {
    addr: SocketAddr,
    tcp_queries: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl PlainDnsUpstream {
    async fn start() -> Self {
        let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = udp.local_addr().unwrap();
        let tcp = TcpListener::bind(addr).await.unwrap();
        let tcp_queries: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        tokio::spawn(async move {
            let mut buffer = vec![0; MAX_DNS_MESSAGE_BYTES];
            loop {
                let (length, peer) = udp.recv_from(&mut buffer).await.unwrap();
                let mut response = Message::from_vec(&buffer[..length])
                    .unwrap()
                    .into_response();
                if response.queries[0].name.to_ascii() == TRUNCATED_ON_UDP {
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
        tokio::spawn(async move {
            loop {
                let mut stream = tcp.accept().await.unwrap().0;
                let queries = Arc::clone(&queries);
                tokio::spawn(async move {
                    while let Ok(length) = stream.read_u16().await {
                        let mut wire = vec![0; usize::from(length)];
                        stream.read_exact(&mut wire).await.unwrap();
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
        Self { addr, tcp_queries }
    }
}

fn answer(response: &mut Message, ip: Ipv4Addr) {
    let name = response.queries[0].name.clone();
    response
        .answers
        .push(Record::from_rdata(name, 60, RData::A(A(ip))));
}
