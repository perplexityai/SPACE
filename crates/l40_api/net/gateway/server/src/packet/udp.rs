use super::{
    EgressProtocol, IDLE, MAX_FLOWS, PacketGateway,
    link::{Flow, udp_reply},
};
use crate::reserved_dns::ResolveOutcome;
use hickory_resolver::proto::op::Message;
use std::{collections::HashMap, net::Ipv4Addr, sync::Arc};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(super) struct Flows {
    sessions: HashMap<Flow, Session>,
    output: mpsc::Sender<Vec<u8>>,
    pub replies: mpsc::Receiver<Vec<u8>>,
}
struct Session {
    packets: mpsc::Sender<Vec<u8>>,
    task: JoinHandle<()>,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Flows {
    pub fn new() -> Self {
        let (output, replies) = mpsc::channel(64);
        Self {
            sessions: HashMap::new(),
            output,
            replies,
        }
    }
    pub fn send(&mut self, key: Flow, payload: &[u8], gateway: &Arc<PacketGateway>) {
        if let Some(s) = self.sessions.get(&key)
            && !s.task.is_finished()
        {
            let _ = s.packets.try_send(payload.to_vec());
            return;
        }
        self.sessions.retain(|_, s| !s.task.is_finished());
        if self.sessions.len() >= MAX_FLOWS || !gateway.allows(key.dst, EgressProtocol::Udp) {
            return;
        }
        let (tx, rx) = mpsc::channel(8);
        let _ = tx.try_send(payload.to_vec());
        let task = tokio::spawn(serve(key, rx, self.output.clone(), gateway.clone()));
        self.sessions.insert(key, Session { packets: tx, task });
    }
}
async fn serve(
    key: Flow,
    mut rx: mpsc::Receiver<Vec<u8>>,
    tx: mpsc::Sender<Vec<u8>>,
    gw: Arc<PacketGateway>,
) {
    if let Some(resolver) = gw.dns.resolver_for((*key.dst.ip()).into()) {
        let cancel = CancellationToken::new();
        while let Ok(Some(query)) = tokio::time::timeout(IDLE, rx.recv()).await {
            if let ResolveOutcome::Reply(bytes) = gw.resolve(resolver, &query, &cancel).await
                && let Some(frame) = reserved_reply(key, &bytes)
            {
                let _ = tx.try_send(frame);
            }
        }
        return;
    }
    if !PacketGateway::remote(*key.dst.ip()) {
        return;
    }
    let Ok(socket) = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        return;
    };
    if socket.connect(key.dst).await.is_err() {
        return;
    }
    // One oversize byte distinguishes a datagram that cannot fit the guest MTU.
    let mut buffer = [0; 1473];
    loop {
        tokio::select! {
            packet = rx.recv() => {
                let Some(packet) = packet else { return };
                if socket.send(&packet).await.is_err() { return; }
            }
            received = socket.recv(&mut buffer) => {
                let Ok(len) = received else { return };
                if let Some(data) = buffer.get(..len)
                    && let Some(frame) = udp_reply(key, data) {
                    let _ = tx.try_send(frame);
                }
            }
            () = tokio::time::sleep(IDLE) => return,
        }
    }
}

/// Never fragment DNS or silently lose a large answer. The guest can retry
/// the same reserved resolver over TCP after a classic 512-byte UDP response.
pub(super) fn reserved_reply(key: Flow, bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.is_empty() {
        return None;
    }
    if bytes.len() <= 512 {
        return udp_reply(key, bytes);
    }
    let truncated = Message::from_vec(bytes).ok()?.truncate().to_vec().ok()?;
    udp_reply(key, &truncated)
}
