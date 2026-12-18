use super::*;

#[test]
fn valid_config_passes_validation() {
    let cfg = DriverConfig::new(
        PathBuf::from("/tmp/openshell-space.sock"),
        "https://space.example.invalid".to_owned(),
    );
    assert_eq!(cfg.validate(), Ok(()));
    assert_eq!(cfg.default_image, DEFAULT_SANDBOX_IMAGE);
    assert!(cfg.gateway_manages_lifecycle);
}

#[test]
fn empty_socket_path_is_rejected() {
    let cfg = DriverConfig::new(PathBuf::new(), "http://127.0.0.1:8080".to_owned());
    assert_eq!(cfg.validate(), Err(ConfigError::EmptySocketPath));
}

#[test]
fn invalid_space_api_endpoints_are_rejected() {
    for bad in [
        "",
        "ftp://example.com",
        "https://",
        "https:///path",
        "http://a b",
    ] {
        let cfg = DriverConfig::new(PathBuf::from("/tmp/d.sock"), bad.to_owned());
        assert_eq!(
            cfg.validate(),
            Err(ConfigError::InvalidSpaceApiEndpoint),
            "expected {bad:?} to be rejected"
        );
    }
}

#[test]
fn empty_default_image_is_rejected() {
    let mut cfg = DriverConfig::new(
        PathBuf::from("/tmp/d.sock"),
        "http://127.0.0.1:8080".to_owned(),
    );
    cfg.default_image = "   ".to_owned();
    assert_eq!(cfg.validate(), Err(ConfigError::EmptyDefaultImage));
}
