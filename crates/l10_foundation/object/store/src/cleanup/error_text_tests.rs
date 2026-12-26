//! A store can quote the request in its reply. The errors of the clean-up
//! calls repeat none of that text.

use axum::Router;
use axum::http::StatusCode;

use crate::test_support::{credentials, serve};
use crate::{ObjectCleanup, ObjectTarget, S3ObjectStore};

const QUOTED: &str = "QuotedByTheStore";

#[tokio::test]
async fn an_error_repeats_no_text_of_the_reply() {
    let endpoint = serve(Router::new().fallback(|| async {
        (
            StatusCode::FORBIDDEN,
            [
                ("content-type", "application/xml".to_string()),
                ("x-amz-request-id", format!("{QUOTED} with spaces")),
            ],
            format!("<Error><Code>{QUOTED}</Code><Message>{QUOTED}</Message></Error>"),
        )
    }))
    .await;
    let store = S3ObjectStore::new();
    let creds = credentials();
    let target = ObjectTarget {
        bucket: "b",
        key: "k",
        region: "us-east-1",
        endpoint: Some(&endpoint),
        path_style: true,
    };

    let errors = [
        store.leftovers(&creds, target).await.map(drop),
        store.object_size(&creds, target).await.map(drop),
        store.abort_upload(&creds, target, "1").await,
        store.delete_object(&creds, target).await,
    ];

    for error in errors {
        let text = error.expect_err("the store refused").to_string();
        assert!(text.contains("status 403, request id not-shown"), "{text}");
        assert!(!text.contains(QUOTED), "{text}");
    }
}
