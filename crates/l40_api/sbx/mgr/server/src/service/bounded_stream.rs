//! A bounded server-streaming response whose producer runs apart from the
//! consumer, as ScanCleanupTargets' inventory task does.

use tonic::Status;

#[cfg(test)]
mod tests;

/// The terminal status is separate from the bounded data queue. A stalled
/// consumer must not force a producer to wait forever just to report timeout,
/// or turn a failed stream into a clean EOF when the queue is full.
pub(crate) struct BoundedStreamSender<T> {
    data: tokio::sync::mpsc::Sender<Result<T, Status>>,
    outcome: std::sync::Arc<std::sync::Mutex<Option<Result<(), Status>>>>,
}

impl<T> Clone for BoundedStreamSender<T> {
    fn clone(&self) -> Self {
        Self {
            data: self.data.clone(),
            outcome: self.outcome.clone(),
        }
    }
}

impl<T> BoundedStreamSender<T> {
    pub(crate) fn is_closed(&self) -> bool {
        self.data.is_closed()
    }

    pub(crate) async fn closed(&self) {
        self.data.closed().await;
    }

    pub(crate) fn finish(&self, result: Result<(), Status>) {
        let mut outcome = self
            .outcome
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(*outcome, Some(Err(_))) {
            *outcome = Some(result);
        }
    }

    pub(crate) async fn send(&self, item: T) -> Result<(), Status> {
        self.send_with_timeout(item, std::time::Duration::from_secs(60))
            .await
    }

    async fn send_with_timeout(&self, item: T, timeout: std::time::Duration) -> Result<(), Status> {
        let result = match tokio::time::timeout(timeout, self.data.send(Ok(item))).await {
            Err(_) => Err(Status::deadline_exceeded(format!(
                "stream consumer made no progress for {} seconds",
                timeout.as_secs()
            ))),
            Ok(sent) => sent.map_err(|_| Status::cancelled("stream consumer disconnected")),
        };
        if let Err(error) = &result {
            self.finish(Err(error.clone()));
        }
        result
    }
}

pub(crate) type BoundedStream<T> =
    std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send>>;

pub(crate) fn bounded_stream_channel<T: Send + 'static>()
-> (BoundedStreamSender<T>, BoundedStream<T>) {
    use futures_util::StreamExt;
    let (data, receiver) = tokio::sync::mpsc::channel(4);
    let outcome = std::sync::Arc::new(std::sync::Mutex::new(None));
    let sender = BoundedStreamSender {
        data,
        outcome: outcome.clone(),
    };
    let terminal = futures_util::stream::once(async move {
        let result = outcome
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| {
                Err(Status::internal(
                    "stream producer exited without completion",
                ))
            });
        result.err().map(Err)
    })
    .filter_map(futures_util::future::ready);
    let stream = tokio_stream::wrappers::ReceiverStream::new(receiver).chain(terminal);
    (sender, Box::pin(stream))
}
