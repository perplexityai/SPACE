use super::{
    EgressProtocol, IDLE, MAX_FLOWS, OPERATOR_GUEST, OPERATOR_HOST, PacketGateway, link::Flow,
};
use crate::reserved_dns::{MAX_DNS_MESSAGE_BYTES, ResolveOutcome};
use smoltcp::{
    iface::{SocketHandle, SocketSet},
    socket::tcp::{Socket, SocketBuffer, State},
};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf},
    sync::Notify,
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Flows(HashMap<Flow, Session>);
/// Either direction of any host relay can wake the single owner of the guest stack.
#[derive(Default)]
pub(super) struct RelayWake(pub Notify);
impl Wake for RelayWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_one();
    }
}
struct Session {
    handle: SocketHandle,
    last: Instant,
    relay: Option<(DuplexStream, JoinHandle<()>)>,
    write_closed: bool,
    read_closed: bool,
}
impl Drop for Session {
    fn drop(&mut self) {
        if let Some((_, task)) = &self.relay {
            task.abort();
        }
    }
}
impl Flows {
    /// Dial the selected service from the virtual router. Guest replies are
    /// admitted by the exact reverse four-tuple in the same flow table as egress.
    pub fn ingress(
        &mut self,
        iface: &mut smoltcp::iface::Interface,
        sockets: &mut SocketSet<'static>,
        mut local: tokio::net::UnixStream,
        port: u16,
    ) {
        if self.0.len() >= MAX_FLOWS {
            return;
        }
        let first = rand::random::<u16>() & 0x3fff;
        let Some(key) = (0..=MAX_FLOWS as u16)
            .map(|n| Flow {
                src: std::net::SocketAddrV4::new(OPERATOR_GUEST, port),
                dst: std::net::SocketAddrV4::new(OPERATOR_HOST, 49152 + ((first + n) & 0x3fff)),
            })
            .find(|key| !self.0.contains_key(key))
        else {
            return;
        };
        let mut sock = Socket::new(
            SocketBuffer::new(vec![0; 32768]),
            SocketBuffer::new(vec![0; 32768]),
        );
        sock.set_ack_delay(None);
        sock.set_timeout(Some(smoltcp::time::Duration::from_secs(60)));
        if sock.connect(iface.context(), key.src, key.dst).is_err() {
            return;
        }
        let (pipe, mut adapter) = tokio::io::duplex(32768);
        let task = tokio::spawn(async move {
            let _ = tokio::io::copy_bidirectional(&mut local, &mut adapter).await;
        });
        self.0.insert(
            key,
            Session {
                handle: sockets.add(sock),
                last: Instant::now(),
                relay: Some((pipe, task)),
                write_closed: false,
                read_closed: false,
            },
        );
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn accept(
        &mut self,
        key: Flow,
        syn: bool,
        sockets: &mut SocketSet<'static>,
        gateway: &PacketGateway,
    ) -> bool {
        if self.0.contains_key(&key) {
            return true;
        }
        if !syn || self.0.len() >= MAX_FLOWS || !gateway.allows(key.dst, EgressProtocol::Tcp) {
            return false;
        }
        let mut socket = Socket::new(
            SocketBuffer::new(vec![0; 32768]),
            SocketBuffer::new(vec![0; 32768]),
        );
        socket.set_ack_delay(None);
        socket.set_timeout(Some(smoltcp::time::Duration::from_secs(60)));
        if socket.listen(key.dst).is_err() {
            return false;
        }
        self.0.insert(
            key,
            Session {
                handle: sockets.add(socket),
                last: Instant::now(),
                relay: None,
                write_closed: false,
                read_closed: false,
            },
        );
        true
    }
    pub fn pump(
        &mut self,
        sockets: &mut SocketSet<'static>,
        gateway: Option<&Arc<PacketGateway>>,
        waker: &Waker,
    ) {
        let mut cx = Context::from_waker(waker);
        self.0.retain(|key, s| {
            let sock = sockets.get_mut::<Socket>(s.handle);
            let pending = s.relay.is_none();
            if s.last.elapsed()
                > if pending {
                    Duration::from_secs(10)
                } else {
                    IDLE
                }
            {
                sock.abort();
            }
            if sock.state() == State::Closed || sock.state() == State::TimeWait {
                sockets.remove(s.handle);
                return false;
            }
            if sock.state() == State::SynSent {
                // There is no readable half yet, not an EOF.
                return true;
            }
            if pending && matches!(sock.state(), State::Established | State::CloseWait) {
                if sock.remote_endpoint() != Some(key.src.into())
                    || sock.local_endpoint() != Some(key.dst.into())
                {
                    sock.abort();
                    return true;
                }
                let Some(gateway) = gateway else {
                    sock.abort();
                    return true;
                };
                s.relay = Some(start(*key, gateway.clone()));
            }
            if let Some((pipe, _)) = &mut s.relay {
                let mut failed = false;
                if sock.can_recv() {
                    let _ = sock.recv(|data| {
                        let n = match Pin::new(&mut *pipe).poll_write(&mut cx, data) {
                            Poll::Ready(Ok(n)) => n,
                            Poll::Pending => 0,
                            Poll::Ready(Err(_)) => {
                                failed = true;
                                0
                            }
                        };
                        if n > 0 {
                            s.last = Instant::now();
                            waker.wake_by_ref();
                        }
                        (n, ())
                    });
                }
                if !sock.may_recv() && !s.write_closed {
                    s.write_closed = Pin::new(&mut *pipe).poll_shutdown(&mut cx).is_ready();
                }
                if sock.can_send() && !s.read_closed {
                    let _ = sock.send(|buf| {
                        let mut read = ReadBuf::new(buf);
                        let n = match Pin::new(&mut *pipe).poll_read(&mut cx, &mut read) {
                            Poll::Ready(Ok(())) => {
                                let n = read.filled().len();
                                s.read_closed = n == 0;
                                n
                            }
                            Poll::Pending => 0,
                            Poll::Ready(Err(_)) => {
                                failed = true;
                                0
                            }
                        };
                        if n > 0 {
                            s.last = Instant::now();
                            waker.wake_by_ref();
                        }
                        (n, ())
                    });
                    if s.read_closed {
                        sock.close();
                    }
                }
                if failed {
                    sock.abort();
                }
            }
            true
        });
    }
}

fn start(key: Flow, gateway: Arc<PacketGateway>) -> (DuplexStream, JoinHandle<()>) {
    let (local, mut host) = tokio::io::duplex(32768);
    let task = tokio::spawn(async move {
        if let Some(resolver) = gateway.dns.resolver_for((*key.dst.ip()).into()) {
            let cancel = CancellationToken::new();
            loop {
                let Ok(Ok(len)) = timeout(Duration::from_secs(3), host.read_u16()).await else {
                    break;
                };
                if len == 0 || usize::from(len) > MAX_DNS_MESSAGE_BYTES {
                    break;
                }
                let mut wire = vec![0; usize::from(len)];
                if !matches!(
                    timeout(Duration::from_secs(3), host.read_exact(&mut wire)).await,
                    Ok(Ok(_))
                ) {
                    break;
                }
                let ResolveOutcome::Reply(reply) = gateway.resolve(resolver, &wire, &cancel).await
                else {
                    break;
                };
                if reply.is_empty()
                    || host.write_u16(reply.len() as u16).await.is_err()
                    || host.write_all(&reply).await.is_err()
                {
                    break;
                }
            }
        } else {
            super::domain::relay(host, key.dst, &gateway).await;
        }
    });
    (local, task)
}
