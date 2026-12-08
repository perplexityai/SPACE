use super::*;

#[tokio::test]
async fn stalled_consumer_releases_producer_and_delivers_terminal_error_after_buffer() {
    use tokio_stream::StreamExt;
    let (sender, mut stream) = bounded_stream_channel::<u8>();
    for byte in 0..4 {
        sender.send(byte).await.unwrap();
    }
    let result = sender.send_with_timeout(4, std::time::Duration::ZERO).await;
    assert_eq!(
        result.as_ref().unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );
    sender.finish(result);
    drop(sender);
    for byte in 0..4 {
        assert_eq!(stream.next().await.unwrap().unwrap(), byte);
    }
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );
    assert!(stream.next().await.is_none());
}
