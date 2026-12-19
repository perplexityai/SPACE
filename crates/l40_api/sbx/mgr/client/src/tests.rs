use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

#[test]
fn list_paging_ends_on_an_empty_cursor_and_rejects_a_stalled_one() {
    assert_eq!(next_list_page_token("", String::new()).unwrap(), None);
    assert_eq!(
        next_list_page_token("", "a".to_owned()).unwrap(),
        Some("a".to_owned())
    );
    assert_eq!(
        next_list_page_token("a", "b".to_owned()).unwrap(),
        Some("b".to_owned())
    );
    assert_eq!(
        next_list_page_token("a", "a".to_owned())
            .unwrap_err()
            .code(),
        tonic::Code::Internal
    );
}

#[tokio::test]
async fn configured_endpoint_advertises_the_multiplexed_connection_window() {
    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const FRAME_SETTINGS: u8 = 0x4;
    const FRAME_WINDOW_UPDATE: u8 = 0x8;
    const FLAG_ACK: u8 = 0x1;
    const SETTINGS_INITIAL_WINDOW_SIZE: u16 = 0x4;
    const SETTINGS_MAX_FRAME_SIZE: u16 = 0x5;
    const DEFAULT_WINDOW: u32 = 65_535;
    const EXPECTED_STREAM_WINDOW: u32 = 2 * 1024 * 1024;

    let sockets = tempfile::tempdir().unwrap();
    let socket_path = sockets.path().join("sbx-mgr.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();

    let handshake = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut preface = [0; PREFACE.len()];
        socket.read_exact(&mut preface).await.unwrap();
        assert_eq!(preface, PREFACE);
        socket
            .write_all(&[0, 0, 0, FRAME_SETTINGS, 0, 0, 0, 0, 0])
            .await
            .unwrap();

        let mut initial_stream_window = None;
        let mut max_frame_size = None;
        let mut connection_window_increment = None;

        while initial_stream_window.is_none()
            || max_frame_size.is_none()
            || connection_window_increment.is_none()
        {
            let mut header = [0; 9];
            socket.read_exact(&mut header).await.unwrap();
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
            let frame_type = header[3];
            let flags = header[4];
            let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]);
            let mut payload = vec![0; len];
            socket.read_exact(&mut payload).await.unwrap();

            if frame_type == FRAME_SETTINGS && flags & FLAG_ACK == 0 {
                for entry in payload.as_chunks::<6>().0 {
                    let id = u16::from_be_bytes([entry[0], entry[1]]);
                    let value = u32::from_be_bytes([entry[2], entry[3], entry[4], entry[5]]);
                    match id {
                        SETTINGS_INITIAL_WINDOW_SIZE => initial_stream_window = Some(value),
                        SETTINGS_MAX_FRAME_SIZE => max_frame_size = Some(value),
                        _ => {}
                    }
                }
            } else if frame_type == FRAME_WINDOW_UPDATE && stream & 0x7fff_ffff == 0 {
                connection_window_increment =
                    Some(u32::from_be_bytes(payload[..4].try_into().unwrap()) & 0x7fff_ffff);
            }
        }

        (
            initial_stream_window.unwrap(),
            max_frame_size.unwrap(),
            connection_window_increment.unwrap(),
        )
    });

    let _channel = pplx_space_common_grpc::connect_uds_channel_with_endpoint(
        "sandbox-manager",
        &socket_path,
        configured_endpoint().unwrap(),
    )
    .await
    .expect("sandbox-manager UDS channel");

    let (initial_stream_window, max_frame_size, connection_window_increment) =
        tokio::time::timeout(Duration::from_secs(5), handshake)
            .await
            .expect("HTTP/2 handshake timed out")
            .expect("handshake task panicked");

    assert_eq!(initial_stream_window, EXPECTED_STREAM_WINDOW);
    assert_eq!(
        max_frame_size,
        pplx_space_common_grpc::BULK_HTTP2_MAX_FRAME_SIZE
    );
    assert_eq!(
        DEFAULT_WINDOW + connection_window_increment,
        pplx_space_common_grpc::MULTIPLEXED_CONNECTION_WINDOW_BYTES
    );
}

fn h2_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let l = (payload.len() as u32).to_be_bytes();
    let s = stream.to_be_bytes();
    let mut frame = vec![l[1], l[2], l[3], kind, flags, s[0], s[1], s[2], s[3]];
    frame.extend_from_slice(payload);
    frame
}

async fn serve_one_empty_grpc_ok(mut socket: tokio::net::UnixStream) {
    let mut preface = [0; 24];
    socket.read_exact(&mut preface).await.unwrap();
    socket.write_all(&h2_frame(0x4, 0, 0, &[])).await.unwrap();
    loop {
        let mut hdr = [0; 9];
        socket.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes([0, hdr[0], hdr[1], hdr[2]]) as usize;
        let stream = u32::from_be_bytes([hdr[5], hdr[6], hdr[7], hdr[8]]) & 0x7fff_ffff;
        let mut payload = vec![0; len];
        socket.read_exact(&mut payload).await.unwrap();
        if hdr[3] == 0x4 && hdr[4] & 0x1 == 0 {
            socket.write_all(&h2_frame(0x4, 0x1, 0, &[])).await.unwrap();
        } else if (hdr[3] == 0x1 || hdr[3] == 0x0) && hdr[4] & 0x1 != 0 && stream != 0 {
            let mut out = h2_frame(
                0x1,
                0x4,
                stream,
                b"\x88\x00\x0ccontent-type\x10application/grpc",
            );
            out.extend_from_slice(&h2_frame(0x0, 0x0, stream, &[0; 5]));
            out.extend_from_slice(&h2_frame(0x1, 0x5, stream, b"\x00\x0bgrpc-status\x010"));
            socket.write_all(&out).await.unwrap();
            return;
        }
    }
}

#[tokio::test]
async fn single_connection_channel_refuses_to_redial_after_server_swap() {
    let sockets = tempfile::tempdir().unwrap();
    let socket_path = sockets.path().join("sbx-mgr.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let first_server = tokio::spawn(async move {
        let (s1, _) = listener.accept().await.unwrap();
        let (s2, _) = listener.accept().await.unwrap();
        let (t1, t2) = (
            tokio::spawn(serve_one_empty_grpc_ok(s1)),
            tokio::spawn(serve_one_empty_grpc_ok(s2)),
        );
        t1.await.unwrap();
        t2.await.unwrap();
    });
    let mut pinned = connect_single_connection_at(&socket_path).await.unwrap();
    let mut reconnecting = client_from_channel(connect_channel_at(&socket_path).await.unwrap());
    let state_req = || proto::StateRequest {
        sandbox_ids: vec!["00000000-0000-0000-0000-000000000001".to_owned()],
    };
    pinned.state(state_req()).await.unwrap();
    reconnecting.state(state_req()).await.unwrap();
    first_server.await.unwrap();

    let _ = std::fs::remove_file(&socket_path);
    let replacement = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = std::sync::Arc::clone(&accepts);
    let replacement_task = tokio::spawn(async move {
        while let Ok((stream, _)) = replacement.accept().await {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(serve_one_empty_grpc_ok(stream));
        }
    });
    let delete_req = || proto::DeleteRequest {
        sandbox_id: "00000000-0000-0000-0000-000000000001".to_owned(),
        template_filter: None,
        blocking: false,
        discard_retained_filesystem_reason: Some("test".to_owned()),
    };
    let status = pinned.delete(delete_req()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 0);
    reconnecting.delete(delete_req()).await.unwrap();
    assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
    replacement_task.abort();
}
