use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{RelayWitness, Side};

/// A stream whose every operation fails, so a relay's attribution has a peer
/// that is unambiguously at fault.
struct Broken;

impl AsyncRead for Broken {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionReset)))
    }
}

impl AsyncWrite for Broken {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn relay_attributes_a_failure_to_the_peer_that_produced_it() {
    for (name, downstream_broken) in [("downstream", true), ("upstream", false)] {
        let witness = RelayWitness::default();
        let (working, _keep_open) = tokio::io::duplex(64);
        let result = if downstream_broken {
            let mut downstream = witness.downstream(Broken);
            let mut upstream = witness.upstream(working);
            tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await
        } else {
            let mut downstream = witness.downstream(working);
            let mut upstream = witness.upstream(Broken);
            tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await
        };

        assert!(result.is_err(), "{name}: expected the relay to fail");
        let fault = witness.fault().expect("a failing peer must be recorded");
        let expected = if downstream_broken {
            Side::Downstream
        } else {
            Side::Upstream
        };
        assert_eq!(fault.side(), expected, "{name}: wrong peer blamed");
        assert_eq!(
            witness.closed_by(),
            None,
            "{name}: a failure is not an orderly close"
        );
    }
}

#[tokio::test]
async fn relay_records_the_peer_that_closed_first_and_the_bytes_it_sent() {
    let witness = RelayWitness::default();
    let (downstream_side, mut downstream_peer) = tokio::io::duplex(64);
    let (upstream_side, mut upstream_peer) = tokio::io::duplex(64);

    // The upstream stays readable until the relay shuts it down, so the
    // downstream is unambiguously the first peer to reach end-of-stream.
    let upstream = tokio::spawn(async move {
        let mut received = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut upstream_peer, &mut received)
            .await
            .expect("drain the upstream side of the relay");
        received
    });

    tokio::io::AsyncWriteExt::write_all(&mut downstream_peer, b"hello")
        .await
        .expect("write to the downstream side of the relay");
    drop(downstream_peer);

    let mut downstream = witness.downstream(downstream_side);
    let mut upstream_leg = witness.upstream(upstream_side);
    tokio::io::copy_bidirectional(&mut downstream, &mut upstream_leg)
        .await
        .expect("an orderly close is not a relay failure");

    assert_eq!(
        upstream.await.expect("upstream drain task"),
        b"hello",
        "the relay must forward the downstream payload"
    );
    assert_eq!(witness.closed_by(), Some(Side::Downstream));
    assert!(witness.fault().is_none(), "an orderly close is not a fault");
    let (downstream_bytes, upstream_bytes) = witness.bytes();
    assert_eq!(downstream_bytes, 5, "bytes the downstream sent");
    assert_eq!(upstream_bytes, 0, "the upstream sent nothing");
}
