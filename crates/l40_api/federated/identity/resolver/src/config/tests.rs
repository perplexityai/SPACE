use super::*;

#[test]
fn enabled_input_controls_enabled_mode() {
    for enabled in [true, false] {
        let config = FederatedIdentityConfig::from_env(enabled).unwrap();

        assert_eq!(config.enabled, enabled);
        assert_eq!(
            config.policy.issuer.as_str(),
            DEFAULT_FEDERATED_IDENTITY_ISSUER
        );
    }
}

#[test]
fn disabled_config_uses_default_issuer() {
    let config = FederatedIdentityConfig::disabled();

    assert!(!config.enabled);
    assert_eq!(
        config.policy.issuer.as_str(),
        DEFAULT_FEDERATED_IDENTITY_ISSUER
    );
}
