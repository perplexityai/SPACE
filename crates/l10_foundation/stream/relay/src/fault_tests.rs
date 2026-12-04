use super::*;
use tokio::io::AsyncWriteExt;

/// A relay peer that fails only one operation. Its reads otherwise stay
/// pending, and its writes, flushes and shutdowns succeed.
struct FailsOn(Operation);

impl FailsOn {
    fn result(&self, operation: Operation) -> io::Result<()> {
        if self.0 == operation {
            Err(io::Error::from(io::ErrorKind::ConnectionReset))
        } else {
            Ok(())
        }
    }
}

impl AsyncRead for FailsOn {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.result(Operation::Read) {
            Ok(()) => std::task::Poll::Pending,
            Err(error) => std::task::Poll::Ready(Err(error)),
        }
    }
}

impl AsyncWrite for FailsOn {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::task::Poll::Ready(self.result(Operation::Write).map(|()| buffer.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(self.result(Operation::Flush))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(self.result(Operation::Shutdown))
    }
}

#[tokio::test]
async fn a_failure_is_attributed_to_the_side_and_operation_that_failed() {
    use Operation::{Flush, Read, Shutdown, Write};
    for (side, operation) in [
        (Side::Downstream, Read),
        (Side::Downstream, Write),
        (Side::Downstream, Flush),
        (Side::Downstream, Shutdown),
        (Side::Upstream, Read),
        (Side::Upstream, Write),
        (Side::Upstream, Flush),
        (Side::Upstream, Shutdown),
    ] {
        // The working peer sends a byte for the failing side to write and
        // flush, or ends at once so the relay shuts the failing side down.
        let (working, mut working_peer) = tokio::io::duplex(64);
        if matches!(operation, Write | Flush) {
            working_peer.write_all(b"x").await.unwrap();
        }
        let _keep_open = (operation != Shutdown).then_some(working_peer);
        let shutdown = CancellationToken::new();
        let relayed = async {
            match side {
                Side::Downstream => run(FailsOn(operation), working, &shutdown, None).await,
                Side::Upstream => run(working, FailsOn(operation), &shutdown, None).await,
            }
        };
        let report = tokio::time::timeout(Duration::from_secs(5), relayed)
            .await
            .unwrap_or_else(|_| panic!("{side:?} {operation:?}: the relay did not fail"));

        assert!(
            matches!(report.result, Err(Error::Io(_))),
            "{side:?} {operation:?}"
        );
        let fault = report.fault.expect("a failing leg must be recorded");
        assert_eq!(
            (fault.side(), fault.operation()),
            (side, operation),
            "{side:?} {operation:?}"
        );
    }
}
