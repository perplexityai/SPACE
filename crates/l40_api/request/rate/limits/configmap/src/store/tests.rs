use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use http::{Method, StatusCode};
use http_body_util::{BodyExt, Full};
use serde_json::{Value, json};

use super::*;

const CONFIGMAP: &str = "/api/v1/namespaces/space/configmaps/space-api-rate-limits";
const CONFIGMAPS: &str = "/api/v1/namespaces/space/configmaps";
const DEPLOYMENTS: &str = "/apis/apps/v1/namespaces/space/deployments";

type Log = Arc<Mutex<Vec<(Method, String, Value)>>>;

/// A store whose apiserver records every request and answers it with
/// `reply(method, path)`: a status and a body.
fn store(
    reply: impl Fn(&Method, &str) -> (StatusCode, Value) + Send + Sync + 'static,
) -> (LimitsStore, Log) {
    let log = Log::default();
    let reply = Arc::new(reply);
    let seen = Arc::clone(&log);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let (reply, seen) = (Arc::clone(&reply), Arc::clone(&seen));
        async move {
            let (method, path) = (request.method().clone(), request.uri().path().to_owned());
            let bytes = request.into_body().collect().await?.to_bytes();
            let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let (status, answer) = reply(&method, &path);
            seen.lock().expect("log").push((method, path, body));
            http::Response::builder()
                .status(status)
                .body(
                    Full::from(serde_json::to_vec(&answer)?)
                        .map_err(|never: Infallible| match never {}),
                )
                .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
        }
    });
    let config = LimitsStoreConfig {
        configmap: "space-api-rate-limits".to_owned(),
        deployments: vec!["space-api".to_owned(), "space-api-canary".to_owned()],
    };
    (
        LimitsStore::new(kube::Client::new(service, "space"), config),
        log,
    )
}

fn status(code: StatusCode) -> (StatusCode, Value) {
    (
        code,
        json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                  "message": code.canonical_reason(),
            "reason": code.canonical_reason().map(|reason| reason.replace(' ', "")),
            "code": code.as_u16()}),
    )
}

fn configmap(limits: &str, version: &str) -> (StatusCode, Value) {
    (
        StatusCode::OK,
        json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "space-api-rate-limits", "resourceVersion": version,
                         "annotations": {UPDATED_BY_ANNOTATION: "ops@example.com"}},
            "data": {LIMITS_KEY: limits},
        }),
    )
}

fn deployment() -> (StatusCode, Value) {
    (
        StatusCode::OK,
        json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {}}),
    )
}

#[tokio::test]
async fn a_missing_configmap_reads_as_nothing_stored() {
    let (store, _) = store(|_, _| status(StatusCode::NOT_FOUND));
    assert_eq!(store.get().await.expect("read"), StoredLimits::default());
}

/// A replace at the loaded version patches the document and stamps in under
/// that version, then rotates every Deployment at the same instant.
#[tokio::test]
async fn a_replace_stores_stamps_and_rotates() {
    let limits = r#"{"default": 500}"#;
    let (store, log) = store(move |method, path| match (method, path) {
        (&Method::PATCH, CONFIGMAP) => configmap(limits, "8"),
        _ => deployment(),
    });
    let stored = store
        .replace(limits, Some("7"), "ops@example.com")
        .await
        .expect("replace");
    assert_eq!(stored.limits.as_deref(), Some(limits));
    assert_eq!(stored.version.as_deref(), Some("8"));

    let log = log.lock().expect("log");
    let paths: Vec<_> = log
        .iter()
        .map(|(method, path, _)| (method.clone(), path.clone()))
        .collect();
    assert_eq!(
        paths,
        [
            (Method::PATCH, CONFIGMAP.to_owned()),
            (Method::PATCH, format!("{DEPLOYMENTS}/space-api")),
            (Method::PATCH, format!("{DEPLOYMENTS}/space-api-canary")),
        ]
    );
    let written = &log[0].2;
    assert_eq!(written["metadata"]["resourceVersion"], "7");
    assert_eq!(
        written["metadata"]["annotations"][UPDATED_BY_ANNOTATION],
        "ops@example.com"
    );
    assert_eq!(written["data"][LIMITS_KEY], limits);
    let stamped = &written["metadata"]["annotations"][UPDATED_AT_ANNOTATION];
    assert_eq!(
        &log[1].2["spec"]["template"]["metadata"]["annotations"][RESTARTED_AT_ANNOTATION],
        stamped
    );
}

/// With nothing stored, a replace without a version creates the ConfigMap.
#[tokio::test]
async fn a_first_replace_creates_the_configmap() {
    let (store, log) = store(|method, path| match (method, path) {
        (&Method::POST, CONFIGMAPS) => configmap("{}", "1"),
        _ => deployment(),
    });
    store
        .replace("{}", None, "ops@example.com")
        .await
        .expect("create");
    assert_eq!(log.lock().expect("log")[0].0, Method::POST);
}

/// A view that is out of date, whatever the apiserver says made it so, is a
/// conflict and rotates nothing; an invalid document never reaches it.
#[tokio::test]
async fn an_out_of_date_view_conflicts_and_bad_documents_are_refused() {
    for code in [StatusCode::CONFLICT, StatusCode::NOT_FOUND] {
        let (store, log) = store(move |_, _| status(code));
        let error = store
            .replace("{}", Some("7"), "ops@example.com")
            .await
            .expect_err("stale");
        assert!(
            matches!(error, LimitsStoreError::Conflict),
            "{code}: {error}"
        );
        assert_eq!(log.lock().expect("log").len(), 1, "{code}");
    }
    // A blank or zero version would be no precondition at all.
    let oversized = format!(r#"{{"default": 1{}}}"#, " ".repeat(64 * 1024));
    for (document, version) in [
        ("", None),
        (" ", None),
        ("[]", None),
        (r#"{"a": 0}"#, None),
        (oversized.as_str(), None),
        ("{}", Some("")),
        ("{}", Some("0")),
        ("{}", Some("00")),
    ] {
        let (store, log) = store(|_, _| status(StatusCode::INTERNAL_SERVER_ERROR));
        let error = store
            .replace(document, version, "ops@example.com")
            .await
            .expect_err("refused");
        assert!(
            matches!(error, LimitsStoreError::Invalid(_)),
            "{version:?}: {error}"
        );
        assert!(log.lock().expect("log").is_empty());
    }
}

/// A refused rotation says the limits were already saved, so a reload and a
/// second save retries it.
#[tokio::test]
async fn a_failed_rotation_says_the_limits_were_saved() {
    let (store, _) = store(|method, path| match (method, path) {
        (&Method::PATCH, CONFIGMAP) => configmap("{}", "8"),
        _ => status(StatusCode::FORBIDDEN),
    });
    let error = store
        .replace("{}", Some("7"), "ops@example.com")
        .await
        .expect_err("refused");
    assert!(
        matches!(&error, LimitsStoreError::RotationFailed { deployment, .. } if deployment == "space-api")
    );
    assert!(error.to_string().contains("were saved"), "{error}");
}

/// space-api's environment with the limits mode on and `document` as its
/// limits, as the chart sets it from the ConfigMap.
struct StartupEnv<'a>(&'a str);

impl pplx_space_env_vars::Environment for StartupEnv<'_> {
    fn var_os(&self, name: &str) -> Option<std::ffi::OsString> {
        match name {
            pplx_space_request_rate_limits::MODE_ENV => Some("enforce".into()),
            pplx_space_request_rate_limits::LIMITS_ENV => Some(self.0.into()),
            _ => None,
        }
    }
}

/// Every document the editor stores is one space-api starts with, with the
/// same limits, and the editor refuses nothing else startup accepts but a
/// blank or oversized document. Without this, a save the editor accepted
/// could stop space-api starting on the restart the save triggers.
#[test]
fn the_editor_stores_only_documents_space_api_starts_with() {
    let oversized = format!(r#"{{"default": 1{}}}"#, " ".repeat(64 * 1024));
    let documents = [
        "",
        " \n",
        "{}",
        " {} ",
        r#"{"default": 50}"#,
        r#"{"default": 50, "POST /v1/sandboxes": 0.5}"#,
        r#"{"POST /v2/sandboxes/{sandboxID}/connect": 400}"#,
        r#"{"POST /v1/sandboxes": 0.001}"#,
        r#"{"POST /v1/sandboxes": 1e3}"#,
        r#"{"default": 5, "default": 7}"#,
        r#"{"POST /v1/sandboxes": 0}"#,
        r#"{"POST /v1/sandboxes": 0.0009}"#,
        r#"{"default": -5}"#,
        r#"{"POST /v1/sandboxes": "10"}"#,
        r#"{"POST /v1/sandboxes": null}"#,
        r#"{"POST /v1/sandboxes": {"cluster": 10}}"#,
        r#"{"POST /v1/sandboxes": 1e400}"#,
        "[]",
        "5",
        "null",
        "not json",
        r#"{"default": 50"#,
        oversized.as_str(),
    ];
    for document in documents {
        let startup = pplx_space_request_rate_limits::RequestRateLimitConfig::from_environment(
            &StartupEnv(document),
        )
        .map(|config| config.limits);
        match check_document(document) {
            Ok(limits) => assert_eq!(startup, Ok(limits), "{document:?}"),
            Err(error) => assert!(
                startup.is_err() || document.trim().is_empty() || document.len() > 64 * 1024,
                "{document:?}: startup accepts it, but the editor refused it: {error}"
            ),
        }
    }
}
