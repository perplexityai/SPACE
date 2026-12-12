use axum::http::{HeaderMap, HeaderValue};

use super::bearer_token;

#[test]
fn extracts_bearer_token_from_authorization_header() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer session-token"),
    );

    assert_eq!(bearer_token(&headers), Some("session-token"));
}

#[test]
fn rejects_non_bearer_authorization_header() {
    let mut headers = HeaderMap::new();
    headers.insert("authorization", HeaderValue::from_static("Basic abc123"));

    assert_eq!(bearer_token(&headers), None);
}
