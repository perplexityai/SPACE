use super::*;

#[test]
fn relay_uri_goes_only_to_the_host_that_passed_the_plaintext_check() {
    for (api_url, expected) in [
        (
            "https://api.example.test/",
            Some("wss://api.example.test/v1/sandboxes/sbx_1/ssh/relay"),
        ),
        (
            "https://api.example.test/base",
            Some("wss://api.example.test/base/v1/sandboxes/sbx_1/ssh/relay"),
        ),
        (
            "http://localhost:8080",
            Some("ws://localhost:8080/v1/sandboxes/sbx_1/ssh/relay"),
        ),
        (
            "ws://[::1]:8080",
            Some("ws://[::1]:8080/v1/sandboxes/sbx_1/ssh/relay"),
        ),
        ("http://api.example.test", None),
        ("http://localhost.example.test", None),
        // The host is what follows `@`, not the loopback name before it.
        ("http://localhost:80@api.example.test", None),
        ("https://user:secret@api.example.test", None),
        ("https://api.example.test?x=1", None),
        ("ftp://localhost", None),
        ("localhost:8080", None),
    ] {
        let built = build_relay_ws_uri(api_url, "sbx_1").map(|uri| uri.to_string());
        assert_eq!(built.as_deref().ok(), expected, "{api_url}: {built:?}");
    }
}

#[test]
fn a_pipe_that_ssh_closed_is_seen() {
    let (reader, writer) = std::io::pipe().expect("pipe");
    let inherited = reader.try_clone().expect("the end a forked ssh keeps");
    drop(reader);
    assert!(!reader_is_gone(writer.as_fd()));
    drop(inherited);
    assert!(reader_is_gone(writer.as_fd()));
}
