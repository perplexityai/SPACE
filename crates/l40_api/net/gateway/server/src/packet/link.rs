use super::{MAX_FRAME, guest_link};
use bytes::BytesMut;
use smoltcp::{
    phy::{self, ChecksumCapabilities, Device, DeviceCapabilities, Medium},
    time::Instant,
    wire::*,
};
use std::net::SocketAddrV4;

pub(super) const ROUTER: EthernetAddress = EthernetAddress([2, 0x53, 0x50, 0, 0, 2]);
const GUEST: EthernetAddress = EthernetAddress([2, 0x53, 0x50, 0, 0, 1]);
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub(super) struct Flow {
    pub src: SocketAddrV4,
    pub dst: SocketAddrV4,
}
pub(super) enum Input<'a> {
    Arp,
    Tcp { key: Flow, syn: bool },
    Udp { key: Flow, payload: &'a [u8] },
}

pub(super) fn parse(buf: &[u8]) -> Option<Input<'_>> {
    let eth = EthernetFrame::new_checked(buf).ok()?;
    if eth.src_addr() != GUEST {
        return None;
    }
    if eth.ethertype() == EthernetProtocol::Arp {
        let arp = ArpRepr::parse(&ArpPacket::new_checked(eth.payload()).ok()?).ok()?;
        return matches!(
            arp,
            ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Request | ArpOperation::Reply,
                source_hardware_addr: GUEST,
                source_protocol_addr: guest_link::GUEST,
                target_protocol_addr: guest_link::GATEWAY,
                ..
            }
        )
        .then_some(Input::Arp);
    }
    if eth.ethertype() != EthernetProtocol::Ipv4 || eth.dst_addr() != ROUTER {
        return None;
    }
    let ip = Ipv4Packet::new_checked(eth.payload()).ok()?;
    if ip.version() != 4
        || ip.header_len() != 20
        || !ip.verify_checksum()
        || ip.more_frags()
        || ip.frag_offset() != 0
        || ip.src_addr() != guest_link::GUEST
    {
        return None;
    }
    let key = |s, d| Flow {
        src: SocketAddrV4::new(ip.src_addr(), s),
        dst: SocketAddrV4::new(ip.dst_addr(), d),
    };
    let src = IpAddress::Ipv4(ip.src_addr());
    let dst = IpAddress::Ipv4(ip.dst_addr());
    match ip.next_header() {
        IpProtocol::Tcp => {
            let tcp = TcpPacket::new_checked(ip.payload()).ok()?;
            if !tcp.verify_checksum(&src, &dst) || tcp.src_port() == 0 {
                return None;
            }
            Some(Input::Tcp {
                key: key(tcp.src_port(), tcp.dst_port()),
                syn: tcp.syn() && !tcp.ack() && !tcp.rst() && !tcp.fin(),
            })
        }
        IpProtocol::Udp => {
            let udp = UdpPacket::new_checked(ip.payload()).ok()?;
            UdpRepr::parse(&udp, &src, &dst, &ChecksumCapabilities::default()).ok()?;
            if udp.src_port() == 0 {
                return None;
            }
            Some(Input::Udp {
                key: key(udp.src_port(), udp.dst_port()),
                payload: udp.payload(),
            })
        }
        _ => None,
    }
}

pub(super) fn udp_reply(key: Flow, data: &[u8]) -> Option<Vec<u8>> {
    if data.len() > MAX_FRAME - 42 {
        return None;
    }
    let mut bytes = vec![0; 42 + data.len()];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
    frame.set_src_addr(ROUTER);
    frame.set_dst_addr(GUEST);
    frame.set_ethertype(EthernetProtocol::Ipv4);
    let caps = ChecksumCapabilities::default();
    let ip = Ipv4Repr {
        src_addr: *key.dst.ip(),
        dst_addr: *key.src.ip(),
        next_header: IpProtocol::Udp,
        payload_len: 8 + data.len(),
        hop_limit: 64,
    };
    let mut packet = Ipv4Packet::new_unchecked(frame.payload_mut());
    ip.emit(&mut packet, &caps);
    UdpRepr {
        src_port: key.dst.port(),
        dst_port: key.src.port(),
    }
    .emit(
        &mut UdpPacket::new_unchecked(packet.payload_mut()),
        &ip.src_addr.into(),
        &ip.dst_addr.into(),
        data.len(),
        |out| out.copy_from_slice(data),
        &caps,
    );
    Some(bytes)
}

#[derive(Default)]
pub(super) struct Nic {
    pub input: Option<BytesMut>,
    pub output: Vec<Vec<u8>>,
}
pub(super) struct Rx(BytesMut);
pub(super) struct Tx<'a>(&'a mut Vec<Vec<u8>>);
impl phy::RxToken for Rx {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(&self.0)
    }
}
impl phy::TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut buf = vec![0; len];
        let result = f(&mut buf);
        self.0.push(buf);
        result
    }
}
impl Device for Nic {
    type RxToken<'a> = Rx;
    type TxToken<'a> = Tx<'a>;
    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ethernet;
        caps.max_transmission_unit = MAX_FRAME;
        caps
    }
    fn receive(&mut self, _: Instant) -> Option<(Rx, Tx<'_>)> {
        Some((Rx(self.input.take()?), Tx(&mut self.output)))
    }
    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        (self.output.len() < 128).then_some(Tx(&mut self.output))
    }
}
