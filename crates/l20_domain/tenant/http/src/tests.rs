use axum::{
    Extension, Router,
    body::Body,
    http::{HeaderValue, StatusCode},
    middleware,
    response::IntoResponse,
    routing::get,
};
use tower::ServiceExt;

use super::*;

const TENANT: &str = "7d444840-9dc0-11d1-b245-5ffdce74fad2";

fn headers(values: &[&'static str]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(TENANT_ID_HEADER, HeaderValue::from_static(value));
    }
    headers
}

#[test]
fn missing_header_is_unset() {
    assert!(matches!(
        tenant_from_headers(&HeaderMap::new()),
        Ok(Tenant::Unset)
    ));
}

#[test]
fn one_uuid_is_named() {
    let Ok(Tenant::Named(id)) = tenant_from_headers(&headers(&[TENANT])) else {
        panic!("one UUID names a tenant");
    };
    assert_eq!(id.to_string(), TENANT);
}

#[test]
fn refused_values() {
    for (values, expected) in [
        (&[""][..], InvalidTenant::Empty),
        (&[TENANT, TENANT][..], InvalidTenant::Repeated),
        (&["acme"][..], InvalidTenant::NotUuid),
        (&["12345"][..], InvalidTenant::NotUuid),
        (
            &["7d4448409dc011d1b2455ffdce74fad2"][..],
            InvalidTenant::NotUuid,
        ),
        (
            &["00000000-0000-0000-0000-000000000000"][..],
            InvalidTenant::Nil,
        ),
    ] {
        assert_eq!(
            tenant_from_headers(&headers(values)).unwrap_err(),
            expected,
            "{values:?}"
        );
    }
}

#[test]
fn static_messages_match_display() {
    for error in [
        InvalidTenant::Empty,
        InvalidTenant::Repeated,
        InvalidTenant::NotUuid,
        InvalidTenant::Nil,
    ] {
        assert_eq!(invalid_tenant_message(error), error.to_string());
    }
}

fn refuse(error: InvalidTenant) -> Response {
    (StatusCode::BAD_REQUEST, invalid_tenant_message(error)).into_response()
}

async fn echo(Extension(tenant): Extension<Tenant>) -> String {
    tenant
        .named()
        .map_or_else(|| "unset".to_owned(), |id| id.to_string())
}

async fn call(router: Router, values: &[&'static str]) -> (StatusCode, String) {
    let mut request = axum::http::Request::builder()
        .uri("/")
        .body(Body::empty())
        .unwrap();
    *request.headers_mut() = headers(values);
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn router() -> Router {
    Router::new()
        .route("/", get(echo))
        .layer(middleware::from_fn_with_state(
            TenantLayer::new("test", refuse),
            resolve_tenant,
        ))
}

#[tokio::test]
async fn the_layer_inserts_the_tenant() {
    assert_eq!(
        call(router(), &[]).await,
        (StatusCode::OK, "unset".to_owned())
    );
    assert_eq!(
        call(router(), &[TENANT]).await,
        (StatusCode::OK, TENANT.to_owned())
    );
}

#[tokio::test]
async fn the_layer_refuses_in_the_surface_envelope() {
    assert_eq!(
        call(router(), &["acme"]).await,
        (
            StatusCode::BAD_REQUEST,
            "x-tenant-id must be a hyphenated UUID".to_owned()
        )
    );
}

async fn echo_request_tenant(RequestTenant(tenant): RequestTenant) -> String {
    tenant
        .named()
        .map_or_else(|| "unset".to_owned(), |id| id.to_string())
}

#[tokio::test]
async fn request_tenant_reads_what_the_layer_resolved() {
    let router =
        Router::new()
            .route("/", get(echo_request_tenant))
            .layer(middleware::from_fn_with_state(
                TenantLayer::new("test", refuse),
                resolve_tenant,
            ));
    assert_eq!(
        call(router.clone(), &[]).await,
        (StatusCode::OK, "unset".to_owned())
    );
    assert_eq!(
        call(router, &[TENANT]).await,
        (StatusCode::OK, TENANT.to_owned())
    );
}

#[tokio::test]
async fn request_tenant_without_the_layer_is_a_500() {
    let router = Router::new().route("/", get(echo_request_tenant));
    let (status, _) = call(router, &[TENANT]).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}
