use axum::{
    extract::Request,
    http::{HeaderMap, HeaderName, HeaderValue},
    middleware::Next,
    response::Response,
};
use uuid::Uuid;

const REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-request-id");

tokio::task_local! {
    static PUBLIC_REQUEST_ID: String;
}

/// Echo a caller's valid request id, or issue a fresh `req_<uuid>`. The shared
/// parser rejects an oversized or malformed id, which is replaced rather than
/// echoed onto the response, the span and every log line.
pub async fn with_public_request_id(request: Request, next: Next) -> Response {
    let request_id = public_request_id(request.headers());
    let response = scope_request_id(request_id.clone(), next.run(request)).await;
    with_request_id_header(response, &request_id)
}

/// Render a Native response for a request [`with_public_request_id`] has not
/// reached, such as one refused by a layer outside it: its envelope and
/// `x-request-id` carry the id that layer would have given it.
pub fn respond_with_public_request_id(
    headers: &HeaderMap,
    render: impl FnOnce() -> Response,
) -> Response {
    let request_id = public_request_id(headers);
    let response = PUBLIC_REQUEST_ID.sync_scope(request_id.clone(), render);
    with_request_id_header(response, &request_id)
}

/// The caller's valid id or a fresh one, recorded on the current span. The
/// shared trace layer's `http.server` span is current in the routes' layers,
/// and has recorded only a caller-supplied id; record the one this API
/// returns.
fn public_request_id(headers: &HeaderMap) -> String {
    let request_id =
        pplx_space_request_id::request_id_from_headers(headers).unwrap_or_else(generate_request_id);
    tracing::Span::current().record("request_id", request_id.as_str());
    request_id
}

fn with_request_id_header(mut response: Response, request_id: &str) -> Response {
    if let Ok(header_value) = HeaderValue::from_str(request_id) {
        response
            .headers_mut()
            .insert(REQUEST_ID_HEADER, header_value);
    }
    response
}

/// The id of the Native request being answered, inside
/// [`with_public_request_id`] or [`scope_request_id`].
pub fn current_request_id() -> Option<String> {
    PUBLIC_REQUEST_ID.try_with(Clone::clone).ok()
}

/// Run `future` as the Native request `request_id`: the error envelopes it
/// renders carry that id.
pub async fn scope_request_id<F>(request_id: String, future: F) -> F::Output
where
    F: std::future::Future,
{
    PUBLIC_REQUEST_ID.scope(request_id, future).await
}

fn generate_request_id() -> String {
    format!("req_{}", Uuid::now_v7())
}
