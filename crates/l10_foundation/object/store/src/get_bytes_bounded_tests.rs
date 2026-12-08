//! [`ObjectStore::get_bytes_bounded`] and [`S3ObjectStore::get_bytes_bounded`]
//! against the crate's HTTP S3 stand-in and the default trait implementation.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::stream;
use tokio::sync::mpsc;

use crate::test_support::{credentials, serve, target};
use crate::{
    ObjectCredentials, ObjectMeta, ObjectStore, ObjectStoreError, ObjectTarget, S3ObjectStore,
};

const MAX_BYTES: u64 = 64;

#[tokio::test]
async fn s3_accepts_body_at_the_limit_and_refuses_one_byte_past_it() {
    let at_limit = vec![b'a'; MAX_BYTES as usize];
    let expected = at_limit.clone();
    let endpoint = serve(Router::new().fallback(move || {
        let body = at_limit.clone();
        async move { (StatusCode::OK, body) }
    }))
    .await;
    let store = S3ObjectStore::new();

    let got = store
        .get_bytes_bounded(&credentials(), target(&endpoint), MAX_BYTES)
        .await
        .expect("body at max_bytes succeeds");
    assert_eq!(got, expected);

    // A response whose `Content-Length` already exceeds `MAX_BYTES` is refused
    // from the header alone, before polling an open body stream.
    let over_endpoint = serve(Router::new().fallback(|| async move {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, (MAX_BYTES + 1).to_string())
            .body(Body::from_stream(stream::pending::<
                Result<Bytes, std::io::Error>,
            >()))
            .expect("oversized content-length response")
            .into_response()
    }))
    .await;
    let target = target(&over_endpoint);
    let expected_key = target.key.to_string();

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        store.get_bytes_bounded(&credentials(), target, MAX_BYTES),
    )
    .await
    .expect("oversized Content-Length refused without polling body")
    .expect_err("body past max_bytes is refused");
    assert!(
        matches!(
            err,
            ObjectStoreError::ObjectTooLarge { ref key, max_bytes }
                if key == &expected_key && max_bytes == MAX_BYTES
        ),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn s3_chunked_body_past_the_limit_stops_streaming_once_exceeded() {
    let store = S3ObjectStore::new();

    let exact_endpoint = serve(Router::new().fallback(|| async move {
        let chunks = vec![
            Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 32])),
            Ok(Bytes::from(vec![b'y'; 32])),
        ];
        Response::builder()
            .status(StatusCode::OK)
            .body(Body::from_stream(stream::iter(chunks)))
            .expect("chunked at-limit response")
            .into_response()
    }))
    .await;
    let exact = store
        .get_bytes_bounded(&credentials(), target(&exact_endpoint), MAX_BYTES)
        .await
        .expect("chunked body at max_bytes succeeds");
    assert_eq!(exact.len(), MAX_BYTES as usize);

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let done_tx = Arc::new(std::sync::Mutex::new(Some(done_tx)));

    let endpoint = serve(Router::new().fallback(move || {
        let done_tx = Arc::clone(&done_tx);
        async move {
            let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
            tokio::spawn(async move {
                // Two 32-byte chunks fill `MAX_BYTES`; the 1-byte chunk crosses
                // the cap, and `tx.closed()` holds the stream open past that
                // byte so a reader that waited for EOF (`ByteStream::collect`)
                // would block forever instead of dropping the response body.
                if tx.send(Ok(Bytes::from(vec![b'x'; 32]))).await.is_err() {
                    return;
                }
                if tx.send(Ok(Bytes::from(vec![b'y'; 32]))).await.is_err() {
                    return;
                }
                if tx.send(Ok(Bytes::from_static(b"!"))).await.is_err() {
                    return;
                }
                tx.closed().await;
                if let Some(done) = done_tx.lock().expect("lock").take() {
                    let _ = done.send(());
                }
            });
            let stream = stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|chunk| (chunk, rx))
            });
            Response::builder()
                .status(StatusCode::OK)
                .body(Body::from_stream(stream))
                .expect("chunked response")
                .into_response()
        }
    }))
    .await;

    let target = target(&endpoint);
    let expected_key = target.key.to_string();

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        store.get_bytes_bounded(&credentials(), target, MAX_BYTES),
    )
    .await
    .expect("chunked stream aborted as soon as max_bytes was exceeded")
    .expect_err("chunked body past max_bytes is refused");
    assert!(
        matches!(
            err,
            ObjectStoreError::ObjectTooLarge { ref key, max_bytes }
                if key == &expected_key && max_bytes == MAX_BYTES
        ),
        "unexpected error: {err:?}"
    );

    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("server stream closed after client stopped reading")
        .expect("producer observed closed channel");
}

struct FixedBodyStore(Vec<u8>);

#[async_trait]
impl ObjectStore for FixedBodyStore {
    async fn head(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
    ) -> Result<Option<ObjectMeta>, ObjectStoreError> {
        unreachable!()
    }

    async fn put_bytes(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _body: Bytes,
    ) -> Result<(), ObjectStoreError> {
        unreachable!()
    }

    async fn get_bytes(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
    ) -> Result<Vec<u8>, ObjectStoreError> {
        Ok(self.0.clone())
    }

    async fn put_file(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _src: &Path,
    ) -> Result<u64, ObjectStoreError> {
        unreachable!()
    }

    async fn get_file(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _dst: &Path,
    ) -> Result<u64, ObjectStoreError> {
        unreachable!()
    }
}

#[tokio::test]
async fn default_trait_method_enforces_the_same_bound() {
    let target = target("http://127.0.0.1:1");
    let ok = FixedBodyStore(vec![b'k'; MAX_BYTES as usize])
        .get_bytes_bounded(&credentials(), target, MAX_BYTES)
        .await
        .expect("body at max_bytes succeeds");
    assert_eq!(ok.len(), MAX_BYTES as usize);

    let err = FixedBodyStore(vec![b'k'; MAX_BYTES as usize + 1])
        .get_bytes_bounded(&credentials(), target, MAX_BYTES)
        .await
        .expect_err("body past max_bytes is refused");
    assert!(matches!(
        err,
        ObjectStoreError::ObjectTooLarge { ref key, max_bytes }
            if key == target.key && max_bytes == MAX_BYTES
    ));
}
