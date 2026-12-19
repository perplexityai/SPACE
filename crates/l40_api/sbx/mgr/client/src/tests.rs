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
