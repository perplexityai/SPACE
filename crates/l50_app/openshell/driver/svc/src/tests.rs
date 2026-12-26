use clap::{CommandFactory, FromArgMatches};
use pplx_space_openshell_driver::capabilities::build_capabilities_response;

use super::*;

const ENDPOINT: &str = "http://127.0.0.1:8080";

/// Parses a command line with the required arguments and `extra`, ignoring
/// the process environment so an exported driver setting cannot change the
/// result.
fn parse(endpoint: &str, extra: &[&str]) -> Result<Cli, clap::Error> {
    let args = [
        "space-openshell-driver-svc",
        "--socket-path",
        "/tmp/space-driver.sock",
        "--space-api-endpoint",
        endpoint,
    ];
    let matches = Cli::command()
        .mut_args(|arg| arg.env(clap::builder::Resettable::Reset))
        .try_get_matches_from(args.iter().chain(extra))?;
    Cli::from_arg_matches(&matches)
}

fn advertised_lifecycle(extra: &[&str]) -> bool {
    let cli = parse(ENDPOINT, extra).expect("arguments parse");
    let config = driver_config(cli).expect("config is valid");
    build_capabilities_response(&config).gateway_manages_lifecycle
}

#[test]
fn session_recovery_is_opt_in_and_requires_a_gateway() {
    assert!(
        driver_config(parse(ENDPOINT, &[]).unwrap())
            .unwrap()
            .session_store
            .is_none()
    );
    assert_eq!(
        parse(ENDPOINT, &["--session-secret", "sessions"])
            .unwrap_err()
            .kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );
}

#[test]
fn revision_admission_is_opt_in_and_keeps_advertising_the_pin() {
    let default = driver_config(parse(ENDPOINT, &[]).unwrap()).unwrap();
    assert!(!default.admit_default_image_revisions);
    let cli = parse(
        ENDPOINT,
        &[
            "--default-image=seed:pinned",
            "--admit-default-image-revisions",
        ],
    )
    .unwrap();
    let enabled = driver_config(cli).unwrap();
    assert!(enabled.admit_default_image_revisions);
    assert_eq!(
        build_capabilities_response(&enabled).default_image,
        "seed:pinned"
    );
}

#[test]
fn lifecycle_management_is_not_advertised_by_default() {
    assert!(!advertised_lifecycle(&[]));
}

#[test]
fn lifecycle_flag_accepts_explicit_true_and_false() {
    assert!(advertised_lifecycle(&["--gateway-manages-lifecycle=true"]));
    assert!(!advertised_lifecycle(&[
        "--gateway-manages-lifecycle=false"
    ]));
    assert!(advertised_lifecycle(&[
        "--gateway-manages-lifecycle",
        "true"
    ]));
    assert!(!advertised_lifecycle(&[
        "--gateway-manages-lifecycle",
        "false"
    ]));
}

#[test]
fn lifecycle_flag_requires_a_value() {
    let err = parse(ENDPOINT, &["--gateway-manages-lifecycle"]).expect_err("bare flag is rejected");
    assert_eq!(err.kind(), clap::error::ErrorKind::InvalidValue);
}

#[test]
fn cluster_http_requires_deliberate_development_opt_in() {
    let cluster = "http://space-api:8080";
    driver_config(parse(cluster, &[]).unwrap()).unwrap_err();
    driver_config(parse(cluster, &["--allow-insecure-http"]).unwrap()).unwrap();
    driver_config(parse("http://user@space-api:8080", &["--allow-insecure-http"]).unwrap())
        .unwrap_err();
}

#[test]
fn invalid_endpoint_is_rejected_without_echoing_it() {
    let cli =
        parse("https://user:secret@?token=secret", &[]).expect("endpoint is parsed after clap");
    let err = driver_config(cli).expect_err("hostless endpoint is rejected");
    assert!(!format!("{err:#}").contains("secret"), "{err:#}");
}

#[test]
fn network_policy_defaults_to_deny_all() {
    let config = driver_config(parse(ENDPOINT, &[]).unwrap()).unwrap();
    assert_eq!(config.network_policy, NetworkPolicyV1::deny_all());
}

#[test]
fn network_policy_is_parsed_and_an_invalid_one_fails_startup() {
    let allow = r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"example.com"}],"deny":[]}}"#;
    let config = driver_config(parse(ENDPOINT, &["--network-policy", allow]).unwrap()).unwrap();
    assert_eq!(config.network_policy, parse_network_policy(allow).unwrap());
    assert_ne!(config.network_policy, NetworkPolicyV1::deny_all());

    for invalid in [
        "",
        "not json",
        r#"{"version":"v1"}"#,
        r#"{"version":"v1","egress":{"default_action":"sometimes","allow":[],"deny":[]}}"#,
    ] {
        let error = driver_config(parse(ENDPOINT, &["--network-policy", invalid]).unwrap())
            .expect_err(invalid);
        assert!(
            error
                .to_string()
                .contains("OPENSHELL_DRIVER_NETWORK_POLICY"),
            "{error:#}"
        );
    }
}

#[test]
fn gateway_sync_requires_a_complete_transport_and_deny_all_bootstrap() {
    let config = |extra: &[&str]| driver_config(parse(ENDPOINT, extra).unwrap());
    assert!(
        config(&["--gateway-endpoint", ENDPOINT])
            .unwrap()
            .gateway_endpoint
            .is_some()
    );
    for endpoint in ["https://127.0.0.1:8080", "http://gateway:8080"] {
        config(&["--gateway-endpoint", endpoint]).unwrap_err();
    }
    config(&[
        "--gateway-endpoint",
        ENDPOINT,
        "--gateway-client-key",
        "unused",
    ])
    .unwrap_err();
    config(&["--gateway-endpoint", ENDPOINT, "--network-policy", r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"example.com"}],"deny":[]}}"#]).unwrap_err();
}
