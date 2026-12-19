use super::*;

fn endpoint(raw: &str) -> SpaceApiEndpoint {
    raw.parse().expect("test endpoint is valid")
}

#[test]
fn valid_config_passes_validation_with_lifecycle_off() {
    let cfg = DriverConfig::new(
        PathBuf::from("/tmp/openshell-space.sock"),
        endpoint("https://space.example.invalid"),
    );
    assert_eq!(cfg.validate(), Ok(()));
    assert_eq!(cfg.default_image, DEFAULT_SANDBOX_IMAGE);
    assert!(!cfg.gateway_manages_lifecycle);
}

#[test]
fn empty_socket_path_is_rejected() {
    let cfg = DriverConfig::new(PathBuf::new(), endpoint("http://127.0.0.1:8080"));
    assert_eq!(cfg.validate(), Err(ConfigError::EmptySocketPath));
}

#[test]
fn http_and_https_endpoints_with_a_host_are_accepted() {
    for good in [
        "http://127.0.0.1:8080",
        "https://space.example.invalid",
        "https://space.example.invalid/base/path",
        "http://[::1]:8080",
        "  https://space.example.invalid  ",
    ] {
        assert!(
            SpaceApiEndpoint::parse(good).is_ok(),
            "expected {good:?} to be accepted"
        );
    }
}

#[test]
fn endpoints_without_an_http_scheme_or_host_are_rejected() {
    for bad in [
        "",
        "ftp://example.com",
        "space.example.invalid",
        "https://",
        "https:///path",
        "https:space.example.invalid",
        "https://?query",
        "https://#fragment",
        "http://:8080",
        "https://user:secret@",
        "https://user:secret@space.example",
        "https://user@space.example",
        "http://space-api:8080",
        "http://a b",
        "https://\t/path",
        "https://space.example.invalid\n.internal",
    ] {
        assert_eq!(
            SpaceApiEndpoint::parse(bad),
            Err(ConfigError::InvalidSpaceApiEndpoint),
            "expected {bad:?} to be rejected"
        );
    }
}

#[test]
fn log_and_debug_forms_omit_path_and_query() {
    let endpoint = endpoint("https://space.example.invalid:8443/v1?token=secret");
    assert_eq!(
        endpoint.origin_for_log(),
        "https://space.example.invalid:8443"
    );

    let cfg = DriverConfig::new(PathBuf::from("/tmp/d.sock"), endpoint);
    let debug = format!("{cfg:?}");
    assert!(debug.contains("https://space.example.invalid:8443"));
    assert!(!debug.contains("secret"), "{debug}");
}

#[test]
fn empty_default_image_is_rejected() {
    let mut cfg = DriverConfig::new(
        PathBuf::from("/tmp/d.sock"),
        endpoint("http://127.0.0.1:8080"),
    );
    cfg.default_image = "   ".to_owned();
    assert_eq!(cfg.validate(), Err(ConfigError::EmptyDefaultImage));
}

#[test]
fn default_image_that_is_not_a_template_reference_is_rejected() {
    let mut cfg = DriverConfig::new(
        PathBuf::from("/tmp/d.sock"),
        endpoint("http://127.0.0.1:8080"),
    );
    cfg.default_image = "docker.io/library/ubuntu:24.04".to_owned();
    assert_eq!(cfg.validate(), Err(ConfigError::InvalidDefaultImage));
}
