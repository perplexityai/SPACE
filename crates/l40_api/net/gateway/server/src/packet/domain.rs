//! TCP adaptation for a guest byte stream. Policy decisions and HTTP framing
//! are shared with the transparent proxy; only the guest transport and dial differ.
use super::PacketGateway;
use crate::{
    egress::{self, AdmittedTcp},
    sniff::{MissingClientHello, PEEK_MAX_BYTES, PeekBudget},
    tls_sni::{ClientHelloScan, scan_client_hello_with_detail},
};
use std::{io, net::SocketAddrV4, time::Duration};
use tokio::{
    io::{AsyncReadExt, DuplexStream},
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};

/// smoltcp supplies a byte stream without MSG_PEEK. Retain the exact prefix
/// for the relay; apply the cloud parser, size cap and two deadlines.
async fn read_prefix(guest: &mut DuplexStream) -> Option<(ClientHelloScan, Vec<u8>)> {
    let mut prefix = Vec::with_capacity(PEEK_MAX_BYTES);
    let mut deadline = Instant::now() + PeekBudget::DEFAULT.fail_closed_first_bytes;
    loop {
        let mut bounded = (&mut *guest).take((PEEK_MAX_BYTES - prefix.len()) as u64);
        let n = timeout_at(deadline, bounded.read_buf(&mut prefix))
            .await
            .ok()?
            .ok()?;
        if n == 0 {
            return None;
        }
        if prefix.len() == n {
            deadline = Instant::now() + PeekBudget::DEFAULT.completion;
        }
        let (scan, _, _) = scan_client_hello_with_detail(&prefix);
        if scan != ClientHelloScan::Incomplete {
            return Some((scan, prefix));
        }
        if prefix.len() == PEEK_MAX_BYTES {
            return None;
        }
    }
}

async fn connect(dst: SocketAddrV4) -> io::Result<TcpStream> {
    if !PacketGateway::remote(*dst.ip()) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    timeout(Duration::from_secs(10), TcpStream::connect(dst)).await?
}

pub(super) async fn relay(mut guest: DuplexStream, dst: SocketAddrV4, gw: &PacketGateway) {
    let (scan, prefix) = match egress::missing_client_hello(dst.into(), &gw.policy, &gw.cache) {
        MissingClientHello::Denied => match read_prefix(&mut guest).await {
            Some(observed) => observed,
            None => return,
        },
        // An independent address grant requires no hostname with interception
        // disabled. In particular, do not wait for a server-first protocol.
        MissingClientHello::Proceeds => (ClientHelloScan::Incomplete, Vec::new()),
    };
    let Ok(admission) = egress::admit_tcp(dst.into(), &scan, &gw.policy, &gw.cache) else {
        return;
    };
    let (reader, writer) = tokio::io::split(guest);
    let mut guest = tokio::io::join(io::Cursor::new(prefix).chain(reader), writer);
    match admission {
        AdmittedTcp::Tunnel(_) => {
            if let Ok(mut upstream) = connect(dst).await {
                let _ = tokio::io::copy_bidirectional(&mut guest, &mut upstream).await;
            }
        }
        AdmittedTcp::HostBoundHttp(_) => {
            crate::tcp_proxy::serve_snapshot_http(
                guest,
                dst.into(),
                &gw.sandbox_id,
                gw.policy.clone(),
                gw.cache.clone(),
                move || connect(dst),
            )
            .await;
        }
    }
}
