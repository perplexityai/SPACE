use pplx_space_api_route::ed25519::SPACE_API_ROUTE_ED25519_VERIFICATION_BUNDLE_PATH_ENV;

#[test]
fn net_gateway_route_env_forwards_verification_bundle_path() {
    let mut source = pplx_space_test_env::TestEnv::default();
    source.set(
        SPACE_API_ROUTE_ED25519_VERIFICATION_BUNDLE_PATH_ENV,
        "/run/route/verification-bundle.json",
    );
    let env = super::net_gateway_env_from_environment(&source).unwrap();

    assert_eq!(
        env.get(SPACE_API_ROUTE_ED25519_VERIFICATION_BUNDLE_PATH_ENV)
            .map(String::as_str),
        Some("/run/route/verification-bundle.json")
    );
}

#[test]
fn net_gateway_env_forwards_upstream_proxy_unchanged() {
    let mut source = pplx_space_test_env::TestEnv::default();
    // The raw value goes through unchanged: net-gateway owns validation and
    // must see an invalid value to refuse to start.
    source.set(
        pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV,
        "http://192.0.2.10:3128/x",
    );
    let env = super::net_gateway_env_from_environment(&source).unwrap();

    assert_eq!(
        env.get(pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV)
            .map(String::as_str),
        Some("http://192.0.2.10:3128/x")
    );
}

#[test]
fn net_gateway_env_refuses_a_non_unicode_upstream_proxy() {
    use std::os::unix::ffi::OsStrExt;
    let mut source = pplx_space_test_env::TestEnv::default();
    // To drop this value would start the gateway without the proxy, with
    // direct public egress.
    source.set(
        pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV,
        std::ffi::OsStr::from_bytes(b"http://192.0.2.10:3128\xff"),
    );

    let error = super::net_gateway_env_from_environment(&source).unwrap_err();

    assert_eq!(
        error.to_string(),
        format!(
            "{} is not valid Unicode",
            pplx_space_net_gateway_client::UPSTREAM_PROXY_ENV
        )
    );
}
