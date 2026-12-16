use super::super::{NetGatewayLaunchConfig, netgtw_launch_args};
use super::{PlatformAllowError, parse_platform_allow_domains};

fn flag_values<'a>(args: &'a [String], flag: &str) -> Vec<&'a str> {
    args.windows(2)
        .filter(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())
        .collect()
}

#[test]
fn configured_platform_domains_become_gateway_launch_arguments() {
    let domains =
        parse_platform_allow_domains(Some(" Releases.Example.Test , ,b.example.test")).unwrap();
    let args = netgtw_launch_args(
        "sbx-1",
        false,
        None,
        &NetGatewayLaunchConfig {
            platform_allow_domains: domains,
            ..Default::default()
        },
    );
    assert_eq!(
        flag_values(&args, "--platform-allow-domain"),
        ["releases.example.test", "b.example.test"]
    );
}

#[test]
fn unconfigured_platform_domains_add_no_launch_argument() {
    let domains = parse_platform_allow_domains(None).unwrap();
    let args = netgtw_launch_args(
        "sbx-1",
        false,
        None,
        &NetGatewayLaunchConfig {
            platform_allow_domains: domains,
            ..Default::default()
        },
    );
    assert!(!args.iter().any(|arg| arg == "--platform-allow-domain"));
}

#[test]
fn a_platform_domain_list_is_rejected_whole() {
    assert!(matches!(
        parse_platform_allow_domains(Some("releases.example.test,not a domain")),
        Err(PlatformAllowError::InvalidDomain { .. })
    ));
    assert!(matches!(
        parse_platform_allow_domains(Some(&["a.example.test"; 17].join(","))),
        Err(PlatformAllowError::TooManyDomains(17))
    ));
}
