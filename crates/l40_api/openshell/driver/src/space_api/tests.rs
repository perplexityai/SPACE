use std::sync::{Arc, Mutex};

use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};

use super::*;

const TOKEN: &str = "test-space-token";

/// What the stand-in control plane saw of the last request.
#[derive(Debug, Default, Clone)]
struct Seen {
    authorization: Option<String>,
    idempotency_key: Option<String>,
    query: Option<String>,
    body: Option<Value>,
}

type Recorder = Arc<Mutex<Seen>>;

fn record(recorder: &Recorder, headers: &HeaderMap, query: Option<String>, body: Option<Value>) {
    let header = |name: &str| {
        headers
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    *recorder.lock().unwrap() = Seen {
        authorization: header("authorization"),
        idempotency_key: header("idempotency-key"),
        query,
        body,
    };
}

fn error(code: &str, retryable: bool) -> Json<Value> {
    Json(json!({
        "code": code,
        "message": format!("refused: {code}"),
        "request_id": "req-1",
        "retryable": retryable,
        "details": [],
    }))
}

/// Serves the SPACE routes the driver calls under `/base`, answering with the
/// wire shapes the public API documents.
async fn control_plane() -> (HttpSpaceApi, Recorder) {
    let recorder = Recorder::default();
    let sandbox_id = "sbx_00000000-0000-4000-8000-000000000001";
    let operation_id = "op_00000000-0000-4000-8000-000000000002";
    let accepted = json!({ "operation_id": operation_id, "sandbox_id": sandbox_id });
    let routes =
        Router::new()
            .route(
                "/v1/sandbox-create-lookups",
                post(
                    |State(recorder): State<Recorder>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        record(&recorder, &headers, None, Some(body));
                        Json(Value::Null)
                    },
                ),
            )
            .route(
                "/v1/sandboxes",
                post({
                    let accepted = accepted.clone();
                    move |State(recorder): State<Recorder>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        record(&recorder, &headers, None, Some(body));
                        (StatusCode::ACCEPTED, Json(accepted))
                    }
                })
                .get(
                    |State(recorder): State<Recorder>,
                     headers: HeaderMap,
                     RawQuery(query): RawQuery| async move {
                        record(&recorder, &headers, query, None);
                        Json(json!({ "data": [], "next_cursor": "page-2" }))
                    },
                ),
            )
            .route(
                "/v1/sandboxes/{id}",
                get(|Path(id): Path<String>| async move {
                    match id.as_str() {
                        // SPACE's own answer for a sandbox it does not have.
                        "sbx_00000000-0000-4000-8000-000000000404" => {
                            (StatusCode::NOT_FOUND, error("not_found", false))
                        }
                        "sbx_00000000-0000-4000-8000-000000000429" => {
                            (StatusCode::TOO_MANY_REQUESTS, error("rate_limited", true))
                        }
                        // A 404 that did not come from SPACE.
                        _ => (StatusCode::NOT_FOUND, Json(json!("no such route"))),
                    }
                })
                .delete(
                    move |State(recorder): State<Recorder>, headers: HeaderMap| async move {
                        let mut response_headers = HeaderMap::new();
                        if recorder.lock().unwrap().idempotency_key.as_deref()
                            == headers
                                .get("idempotency-key")
                                .and_then(|value| value.to_str().ok())
                        {
                            response_headers
                                .insert("idempotency-replayed", HeaderValue::from_static("true"));
                        }
                        record(&recorder, &headers, None, None);
                        (StatusCode::ACCEPTED, response_headers, Json(accepted))
                    },
                ),
            );
    let app = Router::new()
        .nest("/base", routes)
        .with_state(recorder.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/base", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let api = HttpSpaceApi::new(
        endpoint.parse().unwrap(),
        &SpaceApiToken::parse(TOKEN).unwrap(),
    )
    .unwrap();
    (api, recorder)
}

fn sandbox_id(suffix: &str) -> PublicSandboxId {
    format!("sbx_00000000-0000-4000-8000-000000000{suffix}")
        .parse()
        .unwrap()
}

#[tokio::test]
async fn create_sends_the_token_key_and_request_and_reads_the_accepted_operation() {
    let (api, recorder) = control_plane().await;
    let key = IdempotencyKey::parse("openshell-create-sb-1").unwrap();
    let request: CreateSandboxRequest =
        serde_json::from_value(json!({ "template": "seed", "metadata": { "k": "v" } })).unwrap();

    let accepted = api.create_sandbox(&key, &request).await.unwrap();

    assert_eq!(accepted.sandbox_id, sandbox_id("001"));
    assert!(accepted.operation.is_none());
    let seen = recorder.lock().unwrap().clone();
    assert_eq!(
        seen.authorization.as_deref(),
        Some("Bearer test-space-token")
    );
    assert_eq!(
        seen.idempotency_key.as_deref(),
        Some("openshell-create-sb-1")
    );
    let body = seen.body.unwrap();
    assert_eq!(body["template"], "seed:latest");
    assert_eq!(body["metadata"], json!({ "k": "v" }));
}

#[tokio::test]
async fn lookup_of_a_missing_create_sends_the_original_body_without_creating() {
    let (api, recorder) = control_plane().await;
    let key = IdempotencyKey::parse("lost-create").unwrap();
    let request = serde_json::from_value(json!({ "template": "seed" })).unwrap();
    assert!(api.lookup_create(&key, &request).await.unwrap().is_none());
    let seen = recorder.lock().unwrap();
    assert_eq!(seen.idempotency_key.as_deref(), Some("lost-create"));
    assert_eq!(seen.body, Some(serde_json::to_value(request).unwrap()));
}

#[tokio::test]
async fn delete_sends_the_idempotency_key_and_distinguishes_a_replay() {
    let (api, recorder) = control_plane().await;
    let key = IdempotencyKey::parse("openshell-delete-sb-1").unwrap();

    let accepted = api.delete_sandbox(&key, sandbox_id("001")).await.unwrap();

    assert!(!accepted.unwrap().replayed);
    let replay = api
        .delete_sandbox(&key, sandbox_id("001"))
        .await
        .unwrap()
        .unwrap();
    assert!(replay.replayed);
    let seen = recorder.lock().unwrap().clone();
    assert_eq!(
        seen.idempotency_key.as_deref(),
        Some("openshell-delete-sb-1")
    );
}

#[tokio::test]
async fn list_asks_for_the_page_after_the_cursor() {
    let (api, recorder) = control_plane().await;
    let cursor = PageCursor::parse("page 1&x").unwrap();

    let page = api.list_sandboxes(Some(&cursor)).await.unwrap();

    assert_eq!(page.next_cursor.unwrap().as_str(), "page-2");
    let query = recorder.lock().unwrap().query.clone().unwrap();
    let pairs: Vec<_> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    assert!(
        pairs.contains(&("cursor".to_owned(), "page 1&x".to_owned())),
        "{pairs:?}"
    );
}

#[tokio::test]
async fn only_spaces_own_not_found_means_the_sandbox_is_absent() {
    let (api, _) = control_plane().await;

    assert!(api.get_sandbox(sandbox_id("404")).await.unwrap().is_none());

    let foreign_404 = api.get_sandbox(sandbox_id("001")).await;
    assert!(
        matches!(
            foreign_404,
            Err(SpaceApiError::UnreadableResponse { status: 404, .. })
        ),
        "{foreign_404:?}"
    );
}

#[tokio::test]
async fn refusal_carries_spaces_code_and_retry_decision() {
    let (api, _) = control_plane().await;

    let refused = api.get_sandbox(sandbox_id("429")).await.unwrap_err();

    assert_eq!(refused.code(), Some(&PublicErrorCode::RateLimited));
    assert!(refused.is_retryable());
}

#[tokio::test]
async fn unreachable_endpoint_is_retryable_and_its_error_omits_the_url() {
    // Reserved, then released, so nothing listens on the port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}?token=hunter2", listener.local_addr().unwrap());
    drop(listener);
    let api = HttpSpaceApi::new(
        endpoint.parse().unwrap(),
        &SpaceApiToken::parse(TOKEN).unwrap(),
    )
    .unwrap();

    let error = api.list_sandboxes(None).await.unwrap_err();

    assert!(error.is_retryable());
    let rendered = format!("{error:?} {error} {:?}", std::error::Error::source(&error));
    assert!(!rendered.contains("hunter2"), "{rendered}");
}

#[test]
fn token_is_never_printed() {
    let token = SpaceApiToken::parse(TOKEN).unwrap();
    assert!(!format!("{token:?}").contains(TOKEN));
}

#[test]
fn token_must_be_usable_as_a_bearer_credential() {
    SpaceApiToken::parse("  token-ok\n").unwrap();
    for rejected in ["", "   ", "two words", "line\nbreak"] {
        assert_eq!(
            SpaceApiToken::parse(rejected).unwrap_err(),
            InvalidSpaceApiToken,
            "{rejected:?}"
        );
    }
}

#[test]
fn an_answer_without_spaces_envelope_is_retryable_by_its_status() {
    let retryable = |status| {
        SpaceApiError::UnreadableResponse {
            status,
            source: None,
        }
        .is_retryable()
    };

    // A server error, or an intermediary asking the caller to wait.
    for status in [408, 429, 500, 503] {
        assert!(retryable(status), "{status}");
    }
    for status in [200, 400, 401, 404] {
        assert!(!retryable(status), "{status}");
    }
}

#[tokio::test]
async fn list_drops_paging_parameters_the_endpoint_carries() {
    let (served, recorder) = control_plane().await;
    let endpoint = format!("{}?limit=1&cursor=stale&tenant=a", served.endpoint.as_url());
    let api = HttpSpaceApi::new(
        endpoint.parse().unwrap(),
        &SpaceApiToken::parse(TOKEN).unwrap(),
    )
    .unwrap();

    api.list_sandboxes(None).await.unwrap();

    let query = recorder.lock().unwrap().query.clone().unwrap();
    assert_eq!(query, "tenant=a&limit=1000");
}

#[tokio::test]
async fn a_body_that_stops_arriving_is_retryable() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        // Promise more of the body than is sent, then hang up.
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 64\r\n\r\n{\"id\":",
            )
            .await.unwrap();
    });
    let api = HttpSpaceApi::new(
        endpoint.parse().unwrap(),
        &SpaceApiToken::parse(TOKEN).unwrap(),
    )
    .unwrap();

    let interrupted = api.get_sandbox(sandbox_id("001")).await.unwrap_err();

    assert!(
        matches!(&interrupted, SpaceApiError::Transport(error) if error.is_body() || error.is_decode()),
        "{interrupted:?}"
    );
    assert!(interrupted.is_retryable());
    peer.await.unwrap();
}
