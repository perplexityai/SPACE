use super::*;
use link::{Flow, Input};
use smoltcp::wire::{EthernetFrame, Ipv4Packet};
use tokio::time::timeout;

fn policy(egress: serde_json::Value) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({"version":"v1","egress":egress})).unwrap()
}

#[tokio::test]
async fn address_admission_and_local_guards() {
    use EgressProtocol::{Tcp, Udp};
    let gw = PacketGateway::new(
        policy(serde_json::json!({
            "default_action":"deny","allow":[{"cidr":"203.0.113.0/24"},{"ip":"1.1.1.1"}],
            "deny":[{"ip":"203.0.113.10"}]
        })),
        "test".into(),
    )
    .unwrap();
    for (dst, proto, expected) in [
        ("203.0.113.9:443", Tcp, true),
        ("203.0.113.9:443", Udp, false),
        ("203.0.113.9:123", Udp, true),
        ("203.0.113.10:80", Tcp, false),
        ("203.0.113.10:123", Udp, false),
        ("198.51.100.1:80", Tcp, false),
        ("198.51.100.1:123", Udp, false),
        ("1.1.1.1:53", Udp, true),
        ("1.1.1.1:53", Tcp, true),
        ("1.1.1.1:853", Tcp, false),
    ] {
        assert_eq!(
            gw.allows(dst.parse().unwrap(), proto),
            expected,
            "{proto} {dst}"
        );
    }
    let gw = PacketGateway::new(NetworkPolicyV1::allow_all(), "test".into()).unwrap();
    for dst in [
        "127.0.0.1:80",
        "10.0.0.2:443",
        "192.168.1.1:53",
        "172.16.0.1:80",
        "100.64.0.1:80",
        "169.254.169.254:80",
        "224.0.0.1:53",
        "255.255.255.255:9",
        "203.0.113.1:0",
    ] {
        for proto in [Tcp, Udp] {
            assert!(!gw.allows(dst.parse().unwrap(), proto), "{proto} {dst}");
        }
    }
    assert!(!PacketGateway::remote(Ipv4Addr::LOCALHOST));
}

#[tokio::test]
async fn refuses_policies_requiring_unimplemented_enforcement() {
    let mut p = NetworkPolicyV1::allow_all();
    p.tls_interception = pplx_space_net_common::TlsInterception::On;
    assert!(matches!(
        PacketGateway::new(p, "test".into()),
        Err(PacketError::UnsupportedPolicy)
    ));
    assert!(matches!(
        PacketGateway::from_snapshot(
            br#"{"version":"v1","egress":{"default_action":"allow"},"future_constraint":true}"#,
            "test".into()
        ),
        Err(PacketError::UnsupportedPolicy)
    ));
}

#[tokio::test]
async fn attributed_address_is_a_tcp_candidate_not_a_udp_grant() {
    let gw = PacketGateway::new(
        policy(serde_json::json!({
            "default_action": "deny", "allow": [{"domain":"example.org"}]
        })),
        "test".into(),
    )
    .unwrap();
    let dst: SocketAddrV4 = "203.0.113.9:8443".parse().unwrap();
    assert!(!gw.allows(dst, EgressProtocol::Tcp));
    let reply = crate::dns::test_fixtures::a_response("example.org", dst.ip().octets(), 120);
    gw.cache.observe_response(&reply, &gw.policy);
    assert!(gw.allows(dst, EgressProtocol::Tcp));
    assert!(!gw.allows(dst, EgressProtocol::Udp));
    // Domain permission alone does not give a native policy resolver transport.
    assert!(!gw.allows("1.1.1.1:53".parse().unwrap(), EgressProtocol::Tcp));
}

#[test]
fn datagram_keeps_both_endpoints_and_drops_invalid_frames() {
    let guest = SocketAddrV4::new(guest_link::GUEST, 30007);
    let peer: SocketAddrV4 = "203.0.113.9:123".parse().unwrap();
    // Use the encoder in the opposite direction to obtain a wire-valid guest IP packet.
    let mut frame = link::udp_reply(
        Flow {
            src: peer,
            dst: guest,
        },
        b"payload",
    )
    .unwrap();
    let mut eth = EthernetFrame::new_unchecked(&mut frame[..]);
    let guest_mac = eth.dst_addr();
    eth.set_dst_addr(link::ROUTER);
    eth.set_src_addr(guest_mac);
    let Some(Input::Udp { key, payload }) = link::parse(&frame) else {
        panic!("valid datagram rejected")
    };
    assert_eq!((key.src, key.dst, payload), (guest, peer, &b"payload"[..]));
    assert!(link::parse(&frame[..35]).is_none());
    let mut broken = frame.clone();
    *broken.last_mut().unwrap() ^= 1;
    assert!(link::parse(&broken).is_none());
    for offset in [0, 6, 12] {
        let mut broken = frame.clone();
        broken[offset] ^= 0xff;
        assert!(link::parse(&broken).is_none());
    }
    for fragment in [true, false] {
        let mut invalid = frame.clone();
        let mut v4 = Ipv4Packet::new_unchecked(&mut invalid[14..]);
        if fragment {
            v4.set_more_frags(true)
        } else {
            v4.set_src_addr(Ipv4Addr::LOCALHOST)
        }
        v4.fill_checksum();
        assert!(link::parse(&invalid).is_none());
    }
    assert!(link::udp_reply(key, &[0; 1473]).is_none());
}

#[tokio::test]
async fn control_eof_revokes_before_and_after_the_grant() {
    for granted in [false, true] {
        let (mut owner, control) = UnixStream::pair().unwrap();
        let (_vm, nic) = UnixDatagram::pair().unwrap();
        let task = tokio::spawn(PacketGateway::serve(nic, control, "test".into()));
        let policy = br#"{"version":"v1","egress":{"default_action":"deny"}}"#;
        owner.write_u32(policy.len() as u32).await.unwrap();
        owner.write_all(policy).await.unwrap();
        assert_eq!(owner.read_u8().await.unwrap(), b'R');
        if granted {
            owner.write_all(b"G").await.unwrap();
        }
        drop(owner);
        let result = timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.is_ok(), granted);
    }
}

#[test]
fn long_dns_answer_advertises_tcp_retry_on_the_original_tuple() {
    use hickory_resolver::proto::{
        op::{Message, OpCode, Query},
        rr::{Name, RData, Record, RecordType, rdata::A},
    };
    let name = Name::from_ascii("example.org.").unwrap();
    let mut answer = Message::response(42, OpCode::Query);
    answer.add_query(Query::query(name.clone(), RecordType::A));
    for i in 1..40 {
        answer.answers.push(Record::from_rdata(
            name.clone(),
            10,
            RData::A(A::new(203, 0, 113, i)),
        ));
    }
    let wire = answer.to_vec().unwrap();
    assert!(wire.len() > 512);
    let key = Flow {
        src: SocketAddrV4::new(guest_link::GUEST, 9000),
        dst: "1.1.1.1:53".parse().unwrap(),
    };
    let frame = udp::reserved_reply(key, &wire).unwrap();
    let eth = EthernetFrame::new_checked(frame.as_slice()).unwrap();
    let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
    let datagram = smoltcp::wire::UdpPacket::new_checked(ip.payload()).unwrap();
    assert_eq!(
        (
            ip.src_addr(),
            datagram.src_port(),
            ip.dst_addr(),
            datagram.dst_port()
        ),
        (*key.dst.ip(), 53, guest_link::GUEST, 9000)
    );
    let reply = Message::from_vec(datagram.payload()).unwrap();
    assert!(reply.metadata.truncation);
    assert_eq!(reply.metadata.id, 42);
    assert_eq!(reply.queries, answer.queries);
    assert!(reply.answers.is_empty());
}
