use std::io;

#[test]
fn network_teardown_attempts_independent_cleanup_and_requires_both() {
    for (links_ok, ingress_ok) in [(true, true), (false, true), (true, false), (false, false)] {
        let mut attempted = false;
        let outcome = |ok| {
            if ok {
                Ok(())
            } else {
                Err(super::NetworkTeardownError::Remaining {
                    resource: "fixture".into(),
                })
            }
        };
        let result = super::finish_network_teardown(
            || outcome(links_ok),
            || {
                attempted = true;
                outcome(ingress_ok)
            },
        );
        assert!(attempted);
        assert_eq!(result.is_ok(), links_ok && ingress_ok);
    }
}

/// The pod-namespace teardown steps finish only when the namespace's
/// /run/netns entry is gone or no longer names a namespace, as the probe and
/// nft paths report it.
#[cfg(target_os = "linux")]
#[test]
fn pod_namespace_step_is_done_only_when_the_namespace_entry_is_gone_or_unmounted() {
    use super::{NetworkProbeError, NetworkTeardownError, finish_pod_namespace_step};
    use crate::firewall::FirewallError;

    let gone = format!("space-test-gone-{}", std::process::id());
    let probe = super::try_link_exists_in("sveth0", Some(&gone)).unwrap_err();
    assert!(
        matches!(probe, NetworkProbeError::NamespaceMissing { .. }),
        "{probe:?}"
    );
    // nft runs in the namespace through this path; `true` keeps the fixture
    // read-only should that namespace ever exist.
    let ingress = FirewallError::Exec(super::command_output_in_ns(&gone, "true", &[]).unwrap_err());
    assert!(ingress.is_namespace_missing(), "{ingress:?}");
    let unmounted = || NetnsEnterError::TargetUnmounted {
        path: format!("/run/netns/{gone}"),
    };
    for error in [
        NetworkTeardownError::Probe(probe),
        NetworkTeardownError::Ingress(ingress),
        NetworkTeardownError::Ingress(FirewallError::Exec(io::Error::from(unmounted()))),
        NetworkTeardownError::Ingress(FirewallError::ListStart(io::Error::from(unmounted()))),
    ] {
        finish_pod_namespace_step(|| Err(error)).unwrap();
    }

    let target = |errno| NetnsEnterError::OpenTarget {
        path: format!("/run/netns/{gone}"),
        source: io::Error::from_raw_os_error(errno),
    };
    for error in [
        NetworkTeardownError::Probe(NetworkProbeError::Namespace {
            ns: gone.clone(),
            detail: "failed to switch network namespace".into(),
        }),
        NetworkTeardownError::Ingress(FirewallError::ListStart(io::Error::from(target(
            libc::EACCES,
        )))),
        // setns refusing a file that does name a namespace, EINVAL included.
        NetworkTeardownError::Ingress(FirewallError::Exec(io::Error::from(
            NetnsEnterError::SetNs {
                detail: "failed to switch network namespace: EINVAL: Invalid argument".into(),
            },
        ))),
        // nft itself missing is not a missing namespace.
        NetworkTeardownError::Ingress(FirewallError::Exec(io::Error::from_raw_os_error(
            libc::ENOENT,
        ))),
        NetworkTeardownError::Remaining {
            resource: "interface sveth0".into(),
        },
    ] {
        let context = format!("{error:?}");
        finish_pod_namespace_step(|| Err(error)).expect_err(&context);
    }
}

use crate::net::{
    NetnsEnterError, NetworkOpError, NetworkSetupDisposition, NetworkSetupError,
    classify_firewall_setup_error, is_slot_vpeer_ip,
};

#[test]
fn slot_vpeer_ip_predicate_matches_slot_address_range() {
    assert!(is_slot_vpeer_ip("10.12.128.2".parse().unwrap()));
    assert!(is_slot_vpeer_ip("10.12.255.254".parse().unwrap()));

    assert!(!is_slot_vpeer_ip("10.12.128.1".parse().unwrap()));
    assert!(!is_slot_vpeer_ip("10.12.128.3".parse().unwrap()));
    assert!(!is_slot_vpeer_ip("10.12.255.255".parse().unwrap()));
    assert!(!is_slot_vpeer_ip("10.13.0.0".parse().unwrap()));
}

#[test]
fn io_error_classification_drives_setup_disposition() {
    for kind in [
        io::ErrorKind::TimedOut,
        io::ErrorKind::Interrupted,
        io::ErrorKind::WouldBlock,
    ] {
        assert!(
            classify_firewall_setup_error(crate::firewall::FirewallError::Exec(io::Error::from(
                kind
            ),))
            .is_transient(),
            "{kind:?} must retain the bounded setup retry policy"
        );
    }
    let retryable = NetworkSetupError::HostVeth {
        source: NetworkOpError::from_io_error(io::Error::from_raw_os_error(libc::EMFILE)),
    };
    assert_eq!(
        retryable.disposition(),
        NetworkSetupDisposition::RetryWithCap
    );

    let permanent = NetworkSetupError::HostVeth {
        source: NetworkOpError::from_io_error(io::Error::from_raw_os_error(libc::EACCES)),
    };
    assert_eq!(permanent.disposition(), NetworkSetupDisposition::Quarantine);
}

#[test]
fn firewall_setup_classifier_preserves_transient_and_permanent_sources() {
    assert!(
        !classify_firewall_setup_error(crate::firewall::FirewallError::MissingRuleHandle {
            comment: "ct-inbound-replies",
        })
        .is_transient()
    );
    assert!(
        classify_firewall_setup_error(crate::firewall::FirewallError::ListStart(
            io::Error::from_raw_os_error(libc::EMFILE),
        ))
        .is_transient()
    );
    assert!(
        classify_firewall_setup_error(crate::firewall::FirewallError::ListFailed {
            stderr: "netlink operation timed out".to_string(),
        })
        .is_transient()
    );
    assert!(
        classify_firewall_setup_error(crate::firewall::FirewallError::ReadPreTproxyPolicy {
            path: "policy.json",
            source: io::Error::from_raw_os_error(libc::ENOMEM),
        },)
        .is_transient()
    );
    assert!(
        classify_firewall_setup_error(crate::firewall::FirewallError::Apply {
            stderr: "netlink operation timed out".to_string(),
            input: "{}".to_string(),
        })
        .is_transient()
    );

    assert!(
        !classify_firewall_setup_error(crate::firewall::FirewallError::Apply {
            stderr: "rule rejected by kernel".to_string(),
            input: "{}".to_string(),
        })
        .is_transient()
    );
    assert!(
        !classify_firewall_setup_error(crate::firewall::FirewallError::ReadPreTproxyPolicy {
            path: "policy.json",
            source: io::Error::from_raw_os_error(libc::EACCES),
        },)
        .is_transient()
    );
}

/// The external address is the one the shim redirects: the first eligible
/// address in interface index order, skipping the sandbox veth, even when the
/// default route uses another interface or a higher-index link is created
/// first. `TestPodIPFromNetnsMatchesNodeManager` in the shim pins the same
/// fixture.
#[cfg(target_os = "linux")]
#[test]
fn external_address_is_the_shim_redirect_address() {
    if !pplx_space_test_env::root_or_skip("create a network namespace") {
        return;
    }
    struct Namespace(String);
    impl Drop for Namespace {
        fn drop(&mut self) {
            let _ = std::process::Command::new("ip")
                .args(["netns", "delete", &self.0])
                .status();
        }
    }
    let ns = Namespace(format!("space-test-ext-addr-{}", std::process::id()));
    let ip = |args: &str| {
        let status = std::process::Command::new("ip")
            .args(args.replace("NS", &ns.0).split_whitespace())
            .status()
            .unwrap();
        assert!(status.success(), "ip {args}");
    };
    ip("netns add NS");
    ip("-n NS link add sveth-test index 2 type dummy");
    ip("-n NS addr add 10.12.0.5/32 dev sveth-test");
    ip("-n NS link set sveth-test up");
    ip("-n NS link add high0 index 256 type dummy");
    ip("-n NS addr add 198.51.100.4/24 dev high0");
    ip("-n NS link set high0 up");
    for (link, cidr) in [("other0", "192.0.2.9/24"), ("eth0", "10.244.3.7/24")] {
        ip(&format!("-n NS link add {link} type dummy"));
        ip(&format!("-n NS addr add {cidr} dev {link}"));
        ip(&format!("-n NS link set {link} up"));
    }
    ip("-n NS route add default via 10.244.3.1 dev eth0");

    assert_eq!(
        super::external_ipv4(&ns.0).unwrap(),
        "192.0.2.9".parse::<std::net::Ipv4Addr>().unwrap()
    );
}
