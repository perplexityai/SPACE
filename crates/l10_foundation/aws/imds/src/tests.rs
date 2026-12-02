use super::*;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;

fn spawn_imdsv2_server(instance_type: &'static str) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let handle = std::thread::spawn(move || {
        let read_request = |stream: &mut std::net::TcpStream| {
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.ends_with(b"\r\n\r\n") {
                let read = stream.read(&mut buffer).unwrap();
                assert_ne!(read, 0, "request ended before the HTTP headers");
                request.extend_from_slice(&buffer[..read]);
            }
            String::from_utf8(request).unwrap()
        };

        let (mut token_stream, _) = listener.accept().unwrap();
        let token_request = read_request(&mut token_stream);
        assert!(token_request.starts_with("PUT /latest/api/token HTTP/1.1\r\n"));
        assert!(
            token_request
                .to_ascii_lowercase()
                .contains("x-aws-ec2-metadata-token-ttl-seconds: 60\r\n")
        );
        token_stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\ntest-token",
            )
            .unwrap();

        let (mut metadata_stream, _) = listener.accept().unwrap();
        let metadata_request = read_request(&mut metadata_stream);
        assert!(metadata_request.starts_with("GET /latest/meta-data/instance-type HTTP/1.1\r\n"));
        assert!(
            metadata_request
                .to_ascii_lowercase()
                .contains("x-aws-ec2-metadata-token: test-token\r\n")
        );
        write!(
            metadata_stream,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{instance_type}",
            instance_type.len()
        )
        .unwrap();
    });
    (endpoint, handle)
}

#[tokio::test]
async fn imds_provider_uses_v2_token_to_read_instance_type() {
    let (endpoint, server) = spawn_imdsv2_server("m5d.metal");
    let provider = AwsImdsInstanceTypeProvider::for_endpoint(endpoint).unwrap();

    assert_eq!(provider.instance_type().await.unwrap(), "m5d.metal");
    server.join().unwrap();
}
