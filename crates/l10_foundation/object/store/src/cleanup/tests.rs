//! [`ObjectCleanup`] on the real client against an S3 stand-in that filters
//! uploads by prefix and pages them one at a time, as S3 may.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::extract::{Query, State};
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

use crate::test_support::{credentials, serve};
use crate::{ObjectCleanup, ObjectTarget, S3ObjectStore};

const KEY: &str = "layers/a";
const NEIGHBOUR: &str = "layers/ab";

#[derive(Clone, Default)]
struct PagedS3 {
    objects: Arc<Mutex<BTreeSet<String>>>,
    /// `(key, upload id)`.
    uploads: Arc<Mutex<BTreeSet<(String, String)>>>,
}

async fn handle(
    State(s3): State<PagedS3>,
    method: Method,
    uri: Uri,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let key = uri.path().trim_start_matches("/b/").to_string();
    match method {
        Method::GET if query.contains_key("uploads") => {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let after = (
                query.get("key-marker").cloned().unwrap_or_default(),
                query.get("upload-id-marker").cloned().unwrap_or_default(),
            );
            let uploads = s3.uploads.lock().unwrap();
            let mut left = uploads
                .iter()
                .filter(|upload| upload.0.starts_with(&prefix) && **upload > after);
            let page = left.next().map_or_else(String::new, |(key, id)| {
                format!(
                    "<Upload><Key>{key}</Key><UploadId>{id}</UploadId>\
                     <Initiated>2020-01-02T03:04:05.000Z</Initiated></Upload>\
                     <NextKeyMarker>{key}</NextKeyMarker>\
                     <NextUploadIdMarker>{id}</NextUploadIdMarker>"
                )
            });
            let truncated = left.next().is_some();
            (
                [("content-type", "application/xml")],
                format!(
                    "<ListMultipartUploadsResult><IsTruncated>{truncated}</IsTruncated>\
                     {page}</ListMultipartUploadsResult>"
                ),
            )
                .into_response()
        }
        Method::HEAD if s3.objects.lock().unwrap().contains(&key) => (
            StatusCode::OK,
            [
                ("last-modified", "Thu, 02 Jan 2020 03:04:05 GMT"),
                ("content-length", "5"),
            ],
        )
            .into_response(),
        Method::HEAD => StatusCode::NOT_FOUND.into_response(),
        Method::DELETE => {
            match query.get("uploadId") {
                Some(id) => s3.uploads.lock().unwrap().remove(&(key, id.clone())),
                None => s3.objects.lock().unwrap().remove(&key),
            };
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

#[tokio::test]
async fn clearing_one_key_leaves_a_neighbour_that_shares_its_prefix() {
    let s3 = PagedS3::default();
    for key in [KEY, NEIGHBOUR] {
        s3.objects.lock().unwrap().insert(key.to_string());
    }
    for (key, id) in [(KEY, "1"), (KEY, "2"), (NEIGHBOUR, "3")] {
        s3.uploads
            .lock()
            .unwrap()
            .insert((key.to_string(), id.to_string()));
    }
    let endpoint = serve(Router::new().fallback(handle).with_state(s3.clone())).await;
    let store = S3ObjectStore::new();
    let creds = credentials();
    let target = ObjectTarget {
        bucket: "b",
        key: KEY,
        region: "us-east-1",
        endpoint: Some(&endpoint),
        path_style: true,
    };

    let found = store.leftovers(&creds, target).await.expect("look");
    let age = SystemTime::now().duration_since(found.store_time.expect("a date"));
    assert!(age.is_ok_and(|age| age < Duration::from_secs(60)));
    assert_eq!(
        store.object_size(&creds, target).await.expect("size"),
        Some(5)
    );
    assert!(found.object.expect("object").last_modified.is_some());
    assert!(
        found
            .uploads
            .iter()
            .all(|upload| upload.initiated.is_some())
    );
    let ids: Vec<&str> = found.uploads.iter().map(|u| u.upload_id.as_str()).collect();
    assert_eq!(ids, ["1", "2"], "both pages, and only this key");

    for upload in &found.uploads {
        store
            .abort_upload(&creds, target, &upload.upload_id)
            .await
            .expect("abort");
    }
    store.delete_object(&creds, target).await.expect("delete");

    assert!(
        store
            .leftovers(&creds, target)
            .await
            .expect("look")
            .is_empty()
    );
    assert_eq!(store.object_size(&creds, target).await.expect("size"), None);
    assert_eq!(
        *s3.objects.lock().unwrap(),
        BTreeSet::from([NEIGHBOUR.to_string()])
    );
    assert_eq!(
        *s3.uploads.lock().unwrap(),
        BTreeSet::from([(NEIGHBOUR.to_string(), "3".to_string())])
    );
}

#[tokio::test]
async fn an_upload_listed_without_an_id_is_not_nothing() {
    let endpoint = serve(Router::new().fallback(|| async {
        (
            [("content-type", "application/xml")],
            format!(
                "<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>\
                 <Upload><Key>{KEY}</Key></Upload></ListMultipartUploadsResult>"
            ),
        )
    }))
    .await;
    let target = ObjectTarget {
        bucket: "b",
        key: KEY,
        region: "us-east-1",
        endpoint: Some(&endpoint),
        path_style: true,
    };

    let listed = S3ObjectStore::new().leftovers(&credentials(), target).await;

    let error = listed.expect_err("the upload was dropped");
    assert!(error.to_string().contains("has no id"), "{error}");
}

/// Set in the child process of the proxy test, to the endpoint it must reach.
const PROXIED_ENDPOINT: &str = "SPACE_TEST_PROXIED_ENDPOINT";

/// The environment is read when a connection is made, so the proxy is set for a
/// child process that runs this test again.
#[tokio::test]
async fn a_proxy_in_the_environment_is_not_used() {
    if let Ok(endpoint) = std::env::var(PROXIED_ENDPOINT) {
        let target = ObjectTarget {
            bucket: "b",
            key: KEY,
            region: "us-east-1",
            endpoint: Some(&endpoint),
            path_style: true,
        };
        let found = S3ObjectStore::without_proxy()
            .leftovers(&credentials(), target)
            .await
            .expect("straight to the endpoint");
        assert!(found.object.is_some());
        return;
    }
    let s3 = PagedS3::default();
    s3.objects.lock().unwrap().insert(KEY.to_string());
    let endpoint = serve(Router::new().fallback(handle).with_state(s3)).await;
    let (_, name) = concat!(module_path!(), "::a_proxy_in_the_environment_is_not_used")
        .split_once("::")
        .expect("a test path");
    let mut child = std::process::Command::new(std::env::current_exe().expect("test binary"));
    child
        .args(["--exact", name])
        .env(PROXIED_ENDPOINT, endpoint);
    for variable in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
        // Nothing listens here.
        child.env(variable, "http://127.0.0.1:1");
    }
    child.env_remove("NO_PROXY").env_remove("no_proxy");

    let output = tokio::task::spawn_blocking(move || child.output())
        .await
        .expect("wait for the child")
        .expect("run the child");

    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{printed}");
    assert!(printed.contains("1 passed"), "{printed}");
}
