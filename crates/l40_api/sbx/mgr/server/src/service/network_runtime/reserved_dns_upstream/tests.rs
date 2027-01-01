use super::super::{NetGatewayLaunchConfig, netgtw_launch_args};
use super::parse_reserved_dns_upstreams;

fn flag_values<'a>(args: &'a [String], flag: &str) -> Vec<&'a str> {
    args.windows(2)
        .filter(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())
        .collect()
}

// An unset list must add no argument: a gateway binary older than the flag
// rejects it and would not start. Address rules are net-common's; this checks
// only that a rejected list is rejected whole.
#[test]
fn configured_reserved_dns_upstreams_become_gateway_launch_arguments() {
    for (raw, expected) in [
        (None, Ok(Vec::new())),
        (Some(" "), Ok(Vec::new())),
        (Some("10.0.1.2, 10.0.0.2"), Ok(vec!["10.0.1.2", "10.0.0.2"])),
        (Some("10.0.0.2,169.254.169.253"), Err(())),
    ] {
        let args = parse_reserved_dns_upstreams(raw).map(|upstreams| {
            netgtw_launch_args(
                "sbx-1",
                false,
                None,
                &NetGatewayLaunchConfig {
                    reserved_dns_upstreams: upstreams,
                    ..Default::default()
                },
            )
        });
        assert_eq!(
            args.as_ref()
                .map(|args| flag_values(args, "--reserved-dns-upstream"))
                .map_err(|_| ()),
            expected,
            "{raw:?}"
        );
    }
}
