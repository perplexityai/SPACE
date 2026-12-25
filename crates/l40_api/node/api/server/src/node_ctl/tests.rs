use super::*;

/// node-api has no flag of its own to give: only the status node-ctl publishes says whether the
/// node serves S3-backed volumes.
#[tokio::test]
async fn node_apis_copy_of_the_status_says_nothing_about_s3_volumes() {
    for (answer, reachable) in [
        (Ok((Vec::new(), Vec::new())), true),
        (Err(Status::unavailable("no node-ctl")), false),
    ] {
        let status = TEST_ANSWER.scope(answer, node_ctl_status()).await;
        assert_eq!(status.reachable, reachable);
        assert_eq!(status.serves_s3_volumes, None, "reachable: {reachable}");
    }
}
