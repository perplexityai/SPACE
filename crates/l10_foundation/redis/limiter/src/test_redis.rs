//! The Redis server the limiters' tests run against.

use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::redis::Redis;

use pplx_space_test_env::TestResult;

/// A Redis URL, plus an optional container handle that must be kept alive for
/// as long as the URL is used.
///
/// Prefers `SPACE_TEST_REDIS_URL` (e.g. a locally running `redis-server`) so
/// the Lua can be exercised without Docker; otherwise starts a throwaway
/// Redis container. Returns `None` (skips the test) only when neither is
/// available and the run opted out of required test dependencies.
pub(crate) async fn try_redis_url() -> TestResult<Option<(Option<ContainerAsync<Redis>>, String)>> {
    if let Ok(url) = std::env::var("SPACE_TEST_REDIS_URL")
        && !url.trim().is_empty()
    {
        return Ok(Some((None, url.trim().to_string())));
    }
    // Start from the mirrored image (see `redis_image_ref`): the default
    // `redis:5.0` would be an anonymous Docker Hub pull, whose per-IP quota is
    // shared by every job on a CI agent.
    let (image_name, image_tag) = pplx_space_db_test_fixtures::redis_image_ref()?;
    let node = match Redis::default()
        .with_name(image_name)
        .with_tag(image_tag)
        .start()
        .await
    {
        Ok(node) => node,
        Err(error) => {
            pplx_space_db_test_fixtures::report_unavailable_dependency("redis", &error)?;
            return Ok(None);
        }
    };
    let port = node.get_host_port_ipv4(6379).await?;
    Ok(Some((Some(node), format!("redis://127.0.0.1:{port}"))))
}
