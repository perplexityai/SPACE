use super::*;
use axum::{Router, routing::get};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Client frames, masked with a zero key: close with status 1000, and one byte
/// of binary data, which is the last byte of the frame.
const CLIENT_CLOSE: [u8; 8] = [0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8];
const CLIENT_DATA: [u8; 7] = [0x82, 0x81, 0, 0, 0, 0, b'x'];

/// Server frames: a close that echoes status 1000, and one without a status.
const CLOSE_ECHO: [u8; 4] = [0x88, 0x02, 0x03, 0xe8];
const SERVER_CLOSE: [u8; 2] = [0x88, 0x00];

type WorkerChunk = Result<SshRelayChunk, tonic::Status>;

/// The worker's two ends of a relay, and the client's socket after the
/// upgrade. The client reads raw frames, because a WebSocket library answers
/// the handshake itself and can hide a missing close frame.
struct Relay {
    from_client: mpsc::Receiver<SshRelayChunk>,
    to_client: mpsc::Sender<WorkerChunk>,
    client: TcpStream,
}

async fn open_relay() -> Relay {
    let (to_worker_tx, from_client) = mpsc::channel(4);
    let (to_client, from_worker_rx) = mpsc::channel::<WorkerChunk>(4);
    let ends = std::sync::Arc::new(Mutex::new(Some((to_worker_tx, from_worker_rx))));
    let app = Router::new().route(
        "/",
        get(move |ws: WebSocketUpgrade| async move {
            let (to_worker, from_worker) = ends.lock().await.take().expect("one relay per test");
            ws.on_upgrade(move |socket| {
                bridge_ssh_websocket(
                    socket,
                    to_worker,
                    ReceiverStream::new(from_worker),
                    OrgId::new(),
                    SandboxId::new(),
                )
            })
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    tokio::spawn(async move { axum::serve(listener, app).await });

    let mut client = TcpStream::connect(address).await.expect("connect");
    client
        .write_all(
            b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
              Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n",
        )
        .await
        .expect("request the upgrade");
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        response.push(client.read_u8().await.expect("upgrade response"));
    }
    assert!(response.starts_with(b"HTTP/1.1 101"), "{response:?}");
    Relay {
        from_client,
        to_client,
        client,
    }
}

/// The next server frame other than a ping. Every frame here is short and
/// unmasked, so its second byte is its payload length.
async fn next_frame(client: &mut TcpStream) -> Vec<u8> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let mut frame = vec![0; 2];
            client.read_exact(&mut frame).await.expect("a server frame");
            let mut payload = vec![0; usize::from(frame[1])];
            client.read_exact(&mut payload).await.expect("its payload");
            if frame[0] != 0x89 {
                frame.extend(payload);
                return frame;
            }
        }
    })
    .await
    .expect("the server sent no frame")
}

async fn assert_disconnected(client: &mut TcpStream) {
    let mut rest = Vec::new();
    tokio::time::timeout(TEST_TIMEOUT, client.read_to_end(&mut rest))
        .await
        .expect("the server kept the connection open")
        .expect("the server reset the connection");
    assert!(rest.is_empty(), "frames after the close: {rest:?}");
}

#[tokio::test]
async fn client_close_is_echoed_while_the_worker_stream_is_open() {
    let mut relay = open_relay().await;
    relay.client.write_all(&CLIENT_CLOSE).await.expect("close");

    assert_eq!(next_frame(&mut relay.client).await, CLOSE_ECHO);
    assert_disconnected(&mut relay.client).await;
}

#[tokio::test]
async fn worker_end_sends_close_and_waits_for_the_client_without_holding_the_worker() {
    let mut relay = open_relay().await;
    relay
        .to_client
        .send(Err(tonic::Status::unavailable("worker gone")))
        .await
        .expect("end the worker stream");

    assert_eq!(next_frame(&mut relay.client).await, SERVER_CLOSE);
    let worker_input = tokio::time::timeout(TEST_TIMEOUT, relay.from_client.recv())
        .await
        .expect("the relay held the worker while closing");
    assert!(worker_input.is_none());
    // Data already in flight when the server sent its close arrives after it,
    // and does not end the wait.
    relay.client.write_all(&CLIENT_DATA).await.expect("data");
    let mut byte = [0; 1];
    tokio::time::timeout(Duration::from_millis(200), relay.client.read(&mut byte))
        .await
        .expect_err("the server did not wait for the client's close");
    relay.client.write_all(&CLIENT_CLOSE).await.expect("reply");
    assert_disconnected(&mut relay.client).await;
}

#[tokio::test]
async fn worker_refusing_input_sends_close() {
    let mut relay = open_relay().await;
    drop(relay.from_client);
    relay.client.write_all(&CLIENT_DATA).await.expect("data");

    assert_eq!(next_frame(&mut relay.client).await, SERVER_CLOSE);
    assert!(relay.to_client.is_closed(), "the relay held the worker");
    relay.client.write_all(&CLIENT_CLOSE).await.expect("reply");
    assert_disconnected(&mut relay.client).await;
}

#[tokio::test]
async fn rejected_client_message_is_not_reported_as_a_normal_close() {
    let mut relay = open_relay().await;
    // The first ping, so that only a close frame could follow.
    let mut ping = [0; 2];
    relay.client.read_exact(&mut ping).await.expect("ping");
    assert_eq!(ping, [0x89, 0x00]);
    // Clients must mask their frames, so the server rejects this one.
    relay.client.write_all(&[0x82, 1, 0]).await.expect("data");

    assert_disconnected(&mut relay.client).await;
}

#[tokio::test]
async fn stalled_worker_neither_hides_the_client_close_nor_loses_earlier_input() {
    let mut relay = open_relay().await;
    // More messages than the queue to the worker holds.
    let input: Vec<u8> = (0..12).collect();
    for byte in &input {
        let mut frame = CLIENT_DATA;
        frame[6] = *byte;
        relay.client.write_all(&frame).await.expect("data");
    }
    relay.client.write_all(&CLIENT_CLOSE).await.expect("close");
    assert_eq!(next_frame(&mut relay.client).await, CLOSE_ECHO);
    assert_disconnected(&mut relay.client).await;

    let mut received = Vec::new();
    while let Some(chunk) = tokio::time::timeout(TEST_TIMEOUT, relay.from_client.recv())
        .await
        .expect("the relay held the worker")
    {
        // Like a shell's echo: the worker takes no more input until its output
        // is read. The relay drops the stream after the last input.
        let echo = relay.to_client.send(Ok(relay_input(chunk.data.clone())));
        let echoed = tokio::time::timeout(TEST_TIMEOUT, echo)
            .await
            .expect("the relay stopped reading worker output");
        // The relay still has input to send, so it must still take output.
        if received.len() < 5 {
            echoed.expect("the relay dropped worker output early");
        }
        received.extend(chunk.data);
    }
    assert_eq!(received, input);
}
