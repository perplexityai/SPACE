use super::*;

#[rstest::rstest]
#[case(Some("6144"), Some(4096), Some(2048), Some(4096))]
#[case(Some(" 6144 "), None, Some(2048), Some(6144))]
#[case(Some("6144"), None, None, Some(6144))]
#[case(None, None, Some(2048), Some(2048))]
#[case(Some(" "), None, Some(2048), Some(2048))]
#[case(None, None, None, crate::service::SandboxCgroupConfig::default().memory_mib)]
fn sandbox_memory_environment_precedence(
    #[case] env: Option<&str>,
    #[case] cli: Option<u64>,
    #[case] file: Option<u64>,
    #[case] expected: Option<u64>,
) {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_NODEMGR_SANDBOX_CGROUP_MEMORY_MIB",
        env.map(std::ffi::OsStr::new),
    )]) {
        return;
    }
    let config = resolve_sandbox_cgroup_config(
        &memory_cli_config(cli),
        &SandboxCgroupFileConfig {
            memory_mib: file,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(config.memory_mib, expected);
}

fn memory_cli_config(memory_mib: Option<u64>) -> NodeMgrRunConfig {
    NodeMgrRunConfig {
        socket_path: PathBuf::new(),
        health_socket_path: None,
        service_mutex_timeout: Duration::ZERO,
        config_path: PathBuf::new(),
        network_pool_max_slots: None,
        network_pool_target: None,
        network_pool_retain_ready: None,
        network_pool_min_ready: None,
        pod_netns_path: None,
        service_port_ingress_isolation: None,
        sandbox_cgroup_memory_mib: memory_mib,
        sandbox_cgroup_vcpu_count: None,
        sandbox_cgroup_parent_memory_reserve_mib: None,
        memory_admission_reserve_mib: None,
        vcpu_admission_max_configured_vcpus: None,
        memory_admission_max_configured_memory_mib: None,
    }
}

#[rstest::rstest]
#[case(Some("8192"), Some(4096), Some(2048), Some(4096))]
#[case(Some("invalid"), Some(4096), Some(2048), Some(4096))]
#[case(Some(" 8192 "), None, Some(2048), Some(8192))]
#[case(Some("8192"), None, None, Some(8192))]
#[case(None, None, Some(2048), Some(2048))]
#[case(Some(" "), None, Some(2048), Some(2048))]
#[case(None, None, None, None)]
fn parent_memory_reserve_precedence(
    #[case] env: Option<&str>,
    #[case] cli: Option<u64>,
    #[case] file: Option<u64>,
    #[case] expected: Option<u64>,
) {
    if !pplx_space_test_env::enter_test_process(&[(
        ENV_SANDBOX_CGROUP_PARENT_MEMORY_RESERVE_MIB,
        env.map(std::ffi::OsStr::new),
    )]) {
        return;
    }
    let mut cli_config = memory_cli_config(None);
    cli_config.sandbox_cgroup_parent_memory_reserve_mib = cli;
    let resolved = resolve_parent_memory_reserve_mib(
        &cli_config,
        &SandboxCgroupFileConfig {
            parent_memory_reserve_mib: file,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(resolved, expected);
}

#[rstest::rstest]
#[case("invalid")]
#[case("-1")]
#[case("18446744073709551616")]
fn parent_memory_reserve_environment_rejects_invalid_values(#[case] value: &str) {
    if !pplx_space_test_env::enter_test_process(&[(
        ENV_SANDBOX_CGROUP_PARENT_MEMORY_RESERVE_MIB,
        Some(std::ffi::OsStr::new(value)),
    )]) {
        return;
    }
    assert!(matches!(
        resolve_parent_memory_reserve_mib(&memory_cli_config(None), &Default::default()),
        Err(RunNodeMgrError::EnvNotU64 { .. })
    ));
}

#[rstest::rstest]
#[case("invalid")]
#[case("-1")]
#[case("18446744073709551616")]
#[case("0")]
#[case("128")]
fn sandbox_memory_environment_rejects_invalid_limits(#[case] value: &str) {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_NODEMGR_SANDBOX_CGROUP_MEMORY_MIB",
        Some(std::ffi::OsStr::new(value)),
    )]) {
        return;
    }
    assert!(matches!(
        resolve_sandbox_cgroup_config(&memory_cli_config(None), &Default::default()),
        Err(RunNodeMgrError::EnvNotU64 { .. }
            | RunNodeMgrError::SandboxCgroupMemoryBelowHeadroom { .. })
    ));
}

#[rstest::rstest]
#[case(None, None, None, Some(None))]
#[case(None, None, Some(65_536), Some(Some(65_536)))]
#[case(Some("49152"), None, Some(65_536), Some(Some(49_152)))]
#[case(Some("49152"), Some(32_768), Some(65_536), Some(Some(32_768)))]
#[case(None, None, Some(0), None)]
#[case(Some("0"), None, None, None)]
// A CLI override wins without parsing a malformed environment value.
#[case(Some("invalid"), Some(32_768), None, Some(Some(32_768)))]
fn configured_memory_bound_is_opt_in_and_rejects_zero(
    #[case] env: Option<&str>,
    #[case] cli: Option<u64>,
    #[case] file: Option<u64>,
    #[case] expected: Option<Option<u64>>,
) {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_NODEMGR_MEMORY_ADMISSION_MAX_CONFIGURED_MEMORY_MIB",
        env.map(std::ffi::OsStr::new),
    )]) {
        return;
    }
    let file_config: NodeConfig = toml::from_str(&file.map_or(String::new(), |mib| {
        format!("[memory_admission]\nmax_configured_memory_mib = {mib}")
    }))
    .unwrap();
    let mut cli_config = memory_cli_config(None);
    cli_config.memory_admission_max_configured_memory_mib = cli;

    let resolved = resolve_memory_admission_config(&cli_config, &file_config.memory_admission);

    match expected {
        Some(expected) => assert_eq!(resolved.unwrap().max_configured_memory_mib, expected),
        None => assert!(matches!(
            resolved,
            Err(RunNodeMgrError::MemoryAdmissionMaxZero)
        )),
    }
}

#[rstest::rstest]
#[case(None, None, None)]
#[case(Some("6"), None, Some(6))]
#[case(Some("6"), Some(4), Some(4))]
// A CLI override wins without parsing a malformed environment value.
#[case(Some("invalid"), Some(4), Some(4))]
fn configured_vcpu_bound_prefers_the_cli(
    #[case] env: Option<&str>,
    #[case] cli: Option<u32>,
    #[case] expected: Option<u32>,
) {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_NODEMGR_VCPU_ADMISSION_MAX_CONFIGURED_VCPUS",
        env.map(std::ffi::OsStr::new),
    )]) {
        return;
    }
    let mut cli_config = memory_cli_config(None);
    cli_config.vcpu_admission_max_configured_vcpus = cli;

    let resolved = resolve_vcpu_admission_config(&cli_config, &Default::default()).unwrap();

    assert_eq!(resolved.max_configured_vcpus, expected);
}

#[test]
fn configuration_precedence_and_owned_sections() {
    for (cli, env, file, expected) in [
        (Some(4), Some(3), Some(2), 4),
        (None, Some(3), Some(2), 3),
        (None, None, Some(2), 2),
        (None, None, None, 1),
        (Some(0), Some(3), Some(2), 0),
    ] {
        assert_eq!(setting("test", cli, env, file, 1), expected);
    }
    for section in [
        "network_pool",
        "sandbox_cgroup",
        "memory_admission",
        "disk_io_reservation",
        "guest_egress",
    ] {
        toml::from_str::<NodeConfig>(&format!("[{section}]\nmisspelled = 1")).unwrap_err();
    }
    // The shared file contains sections owned by other daemons.
    let config: NodeConfig = toml::from_str(
        "[other_service]\nnew_setting = true\n[network_pool]\ntarget = 3\nretain_ready = 2\nmin_ready = 1\n[sandbox_cgroup]\nparent_memory_reserve_mib = 4096",
    ).unwrap();
    assert_eq!(config.network_pool.target_ready_slots, Some(3));
    assert_eq!(config.network_pool.retained_ready_slots, Some(2));
    assert_eq!(config.network_pool.min_ready_slots, Some(1));
    assert_eq!(config.sandbox_cgroup.parent_memory_reserve_mib, Some(4096));
    let config: NodeConfig = toml::from_str(
        "[guest_egress]\nallow_destinations = [\"10.0.0.5:443\"]\ndeny_cidrs = [\"100.64.0.0/10\"]",
    )
    .unwrap();
    assert_eq!(config.guest_egress.allow_destinations, ["10.0.0.5:443"]);
    assert_eq!(config.guest_egress.deny_cidrs, ["100.64.0.0/10"]);
    toml::from_str::<NodeConfig>("[network_pool]\nmax_slots = -1").unwrap_err();
    toml::from_str::<NodeConfig>("[network_pool]\ntarget = 1\ntarget_ready_slots = 2").unwrap_err();
}

// Invoked in a separate test process by the handoff test; ordinary suite
// runs have no probe path and do nothing. Uses the real flock boundary.
#[test]
fn handoff_mutex_probe() {
    let Ok(path) = std::env::var("SPACE_NODEMGR_TEST_MUTEX") else {
        return;
    };
    let expect_busy = std::env::var("SPACE_NODEMGR_TEST_MUTEX_BUSY").unwrap() == "1";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(ServiceMutex::acquire(
        path,
        CancellationToken::new(),
        Duration::from_millis(1),
        Some(Duration::from_millis(20)),
    ));
    if expect_busy {
        assert!(matches!(
            result,
            Err(pplx_space_service_mutex::AcquireError::Timeout { .. })
        ));
    } else {
        assert!(
            result.is_ok(),
            "successor must acquire after complete drain: {result:?}"
        );
    }
}

#[tokio::test]
async fn drain_deadline_retains_mutex_until_owned_child_exits() {
    let path = std::env::temp_dir().join(format!(
        "space-nodemgr-handoff-{}-{}.lock",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mutex = ServiceMutex::acquire(
        &path,
        CancellationToken::new(),
        Duration::from_millis(1),
        None,
    )
    .await
    .unwrap();
    let tracker = TaskTracker::new();
    // cat exits only once this test closes stdin. No shell grandchildren and
    // no sleep-based guess about whether the owned child is still running.
    let mut child = std::process::Command::new("/bin/cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let child_input = child.stdin.take().unwrap();
    tracker.spawn_blocking(move || {
        assert!(child.wait().unwrap().success());
    });
    tracker.close();
    let drain = tokio::spawn(async move {
        drain_before_handoff(tracker.wait(), Duration::ZERO, || {}).await;
        drop(mutex);
    });
    let mut drain = Box::pin(drain);
    tokio::time::timeout(Duration::from_millis(30), &mut drain)
        .await
        .expect_err("drain deadline must retain ownership");
    let probe = |busy: bool| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "run::tests::handoff_mutex_probe", "--nocapture"])
            .env("SPACE_NODEMGR_TEST_MUTEX", &path)
            .env(
                "SPACE_NODEMGR_TEST_MUTEX_BUSY",
                if busy { "1" } else { "0" },
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    };
    probe(true);
    drop(child_input);
    drain.await.unwrap();
    probe(false);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn runtime_supervisor_activation_is_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("restart-required");
    for flag in [None, Some("false")] {
        assert!(!runtime_supervisor_activation_enabled(flag, &marker, true).unwrap());
    }
    assert!(runtime_supervisor_activation_enabled(Some("true"), &marker, true).unwrap());
    std::fs::write(&marker, "").unwrap();
    for flag in [None, Some("false")] {
        assert!(!runtime_supervisor_activation_enabled(flag, &marker, false).unwrap());
        assert!(matches!(
            runtime_supervisor_activation_enabled(flag, &marker, true),
            Err(RunNodeMgrError::RuntimeSupervisorStaged)
        ));
    }
    assert!(runtime_supervisor_activation_enabled(Some("true"), &marker, true).unwrap());
}

#[test]
fn service_port_ingress_isolation_auto_uses_ingress_sharing_signal() {
    assert_eq!(
        resolve_service_port_ingress_isolation(Some("auto"), true).unwrap(),
        ServicePortIngressIsolation::SharedHost
    );
    assert_eq!(
        resolve_service_port_ingress_isolation(Some("auto"), false).unwrap(),
        ServicePortIngressIsolation::ExclusiveHost
    );
    assert_eq!(
        resolve_service_port_ingress_isolation(None, true).unwrap(),
        ServicePortIngressIsolation::SharedHost
    );
    assert_eq!(
        resolve_service_port_ingress_isolation(None, false).unwrap(),
        ServicePortIngressIsolation::ExclusiveHost
    );
}

#[test]
fn service_port_ingress_isolation_explicit_values_override_auto() {
    assert_eq!(
        resolve_service_port_ingress_isolation(Some("shared_host"), false).unwrap(),
        ServicePortIngressIsolation::SharedHost
    );
    assert_eq!(
        resolve_service_port_ingress_isolation(Some("exclusive_host"), true).unwrap(),
        ServicePortIngressIsolation::ExclusiveHost
    );
    resolve_service_port_ingress_isolation(Some("k8s"), true).unwrap_err();
}

// A drain that outlasts its budget asks the remaining work to stop, and then
// keeps waiting for it rather than giving up ownership.
#[tokio::test(start_paused = true)]
async fn an_exhausted_drain_budget_asks_the_remaining_work_to_stop() {
    let stop = tokio_util::sync::CancellationToken::new();
    let work = {
        let stop = stop.clone();
        async move { stop.cancelled().await }
    };
    tokio::time::timeout(
        Duration::from_secs(60),
        drain_before_handoff(work, Duration::from_secs(25), || stop.cancel()),
    )
    .await
    .expect("the drain ends once its budget asks the work to stop");
}

const PANIC_CHILD_MUTEX_ENV: &str = "SPACE_NODEMGR_TEST_PANIC_MUTEX";

// The job is released only once the parent holds the lock, so any output from
// it is a write after the lock was freed. Where run creates the guard needs
// root and host paths, so no test covers it.
#[test]
fn main_loop_panic_exits_holding_the_service_mutex() {
    if let Ok(path) = std::env::var(PANIC_CHILD_MUTEX_ENV) {
        return panic_main_loop_during_blocking_job(path);
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("service.mutex");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "run::tests::main_loop_panic_exits_holding_the_service_mutex",
                "--nocapture",
            ])
            .env(PANIC_CHILD_MUTEX_ENV, &path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let job_input = child.stdin.take().unwrap();
        let mut lines = tokio::io::AsyncBufReadExt::lines(tokio::io::BufReader::new(
            child.stdout.take().unwrap(),
        ));
        let bound = Duration::from_secs(30);
        // Serial libtest prefixes the first output line with the test name.
        tokio::time::timeout(bound, async {
            while !lines
                .next_line()
                .await
                .unwrap()
                .expect("child ended early")
                .contains("job started")
            {}
        })
        .await
        .expect("child job never started");
        let _successor = ServiceMutex::acquire(
            &path,
            CancellationToken::new(),
            Duration::from_millis(1),
            Some(bound),
        )
        .await
        .expect("the panicked child must release the lock by exiting");
        drop(job_input);
        let output = tokio::time::timeout(bound, async {
            let mut output = Vec::new();
            while let Some(line) = lines.next_line().await.unwrap() {
                output.push(line);
            }
            output
        })
        .await
        .expect("child still running after the lock was free");
        assert!(
            !output.iter().any(|line| line.contains("job finished")),
            "job ran after the lock was free"
        );
        let status = tokio::time::timeout(bound, child.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(101),
            "a panicking main thread exits with 101"
        );
    });
}

// Mirrors main: run's future is block_on's, and the job ignores cancellation.
fn panic_main_loop_during_blocking_job(path: String) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mutex = ServiceMutex::acquire(
            path,
            CancellationToken::new(),
            Duration::from_millis(1),
            None,
        )
        .await
        .unwrap();
        let _service_mutex = ExitOnPanic(std::sync::Arc::new(mutex));
        let (started, job_started) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            std::io::Read::read_to_end(&mut std::io::stdin(), &mut Vec::new()).unwrap();
            println!("job finished");
        });
        job_started.await.unwrap();
        println!("job started");
        panic!("synthetic main-loop panic");
    });
}

// Clean shutdown drops the guard without a panic: no exit, and the lock is free.
#[test]
fn guard_dropped_without_a_panic_releases_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("service.mutex");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let acquire = || {
        runtime.block_on(ServiceMutex::acquire(
            &path,
            CancellationToken::new(),
            Duration::from_millis(1),
            Some(Duration::from_secs(30)),
        ))
    };
    drop(ExitOnPanic(std::sync::Arc::new(acquire().unwrap())));
    acquire().expect("a normal drop releases the lock");
}

/// An out-of-range weight must fail startup rather than writing a value
/// cgroupfs refuses at every launch.
#[rstest::rstest]
#[case(0)]
#[case(10_001)]
fn sandbox_cgroup_cpu_weight_rejects_out_of_range_settings(#[case] cpu_weight_per_vcpu: u32) {
    let file = SandboxCgroupFileConfig {
        cpu_weight_per_vcpu: Some(cpu_weight_per_vcpu),
        ..Default::default()
    };
    assert!(matches!(
        resolve_sandbox_cgroup_config(&memory_cli_config(None), &file),
        Err(RunNodeMgrError::SandboxCgroupCpuWeightOutOfRange(value))
            if value == cpu_weight_per_vcpu
    ));
}

// Catches startup, namespace setup or validation no longer sharing one set
// of exceptions: built namespaces would lack them, or validation would
// rebuild every namespace built with them.
#[test]
fn startup_installs_the_guest_egress_exceptions_namespaces_are_built_and_checked_with() {
    use crate::firewall::guest_egress::{ALLOW_ENV, DENY_ENV, listed_pre_tproxy_chain};
    if !pplx_space_test_env::enter_test_process(&[
        (ALLOW_ENV, Some(std::ffi::OsStr::new("10.0.0.5:443"))),
        (DENY_ENV, None),
    ]) {
        return;
    }
    let file: NodeConfig =
        toml::from_str("[guest_egress]\ndeny_cidrs = [\"100.64.0.0/10\"]").unwrap();
    let policy = crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test();
    install_guest_egress(&file.guest_egress, || Ok(policy.to_string())).unwrap();

    let built = crate::firewall::namespace_rules_with_installed_exceptions(
        "vpeer-000001",
        "10.12.0.1",
        crate::net::GUEST_IP,
        policy,
    )
    .unwrap();
    let chain = listed_pre_tproxy_chain(&built);
    let comments: Vec<_> = chain["nftables"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["rule"]["comment"].as_str())
        .filter(|comment| comment.starts_with("operator-egress-"))
        .collect();
    assert_eq!(
        comments,
        [
            "operator-egress-allow-10.0.0.5-tcp-443",
            "operator-egress-deny-100.64.0.0-10"
        ]
    );
    crate::firewall::validate_pre_tproxy_chain(&chain, crate::net::GUEST_IP, policy).unwrap();

    let mut without = chain.clone();
    without["nftables"].as_array_mut().unwrap().retain(|entry| {
        !entry["rule"]["comment"]
            .as_str()
            .is_some_and(|c| c.starts_with("operator-egress-"))
    });
    crate::firewall::validate_pre_tproxy_chain(&without, crate::net::GUEST_IP, policy).unwrap_err();
}

// Read as unset, a value that is not UTF-8 would silently fall back to the
// TOML list.
#[test]
fn guest_egress_variable_that_is_not_utf8_fails_startup() {
    use crate::firewall::guest_egress::{DENY_ENV, GuestEgressConfigError};
    use std::os::unix::ffi::OsStrExt;
    if !pplx_space_test_env::enter_test_process(&[(
        DENY_ENV,
        Some(std::ffi::OsStr::from_bytes(b"100.64.0.0/10\xff")),
    )]) {
        return;
    }
    let file: NodeConfig =
        toml::from_str("[guest_egress]\ndeny_cidrs = [\"100.64.0.0/10\"]").unwrap();
    let error = resolve_guest_egress(&file.guest_egress).unwrap_err();
    assert!(
        matches!(
            &error,
            RunNodeMgrError::GuestEgress(GuestEgressConfigError::Invalid { setting, .. })
                if *setting == DENY_ENV
        ),
        "{error}"
    );
}

// Catches exceptions checked only when a slot is built: every build would
// fail, after startup reported the node healthy.
#[test]
fn guest_egress_exceptions_the_packaged_policy_cannot_take_fail_startup() {
    use crate::firewall::guest_egress::{ALLOW_ENV, DENY_ENV, GuestEgressPolicyError};
    if !pplx_space_test_env::enter_test_process(&[(ALLOW_ENV, None), (DENY_ENV, None)]) {
        return;
    }
    let file: NodeConfig =
        toml::from_str("[guest_egress]\nallow_destinations = [\"10.0.0.5:443\"]").unwrap();
    let packaged: Vec<serde_json::Value> = serde_json::from_str(&format!(
        "[{}]",
        crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test()
    ))
    .unwrap();
    let without_rfc1918 = packaged
        .iter()
        .filter(|command| {
            !command["add"]["rule"]["comment"]
                .as_str()
                .is_some_and(|comment| comment.contains("-rfc1918-"))
        })
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");

    let error = install_guest_egress(&file.guest_egress, || Ok(without_rfc1918)).unwrap_err();
    assert!(
        matches!(
            error,
            RunNodeMgrError::GuestEgressPolicy(GuestEgressPolicyError::NoRfc1918Drop)
        ),
        "{error}"
    );
    let error = install_guest_egress(&file.guest_egress, || {
        Err(crate::firewall::FirewallError::ReadPreTproxyPolicy {
            path: "absent",
            source: std::io::ErrorKind::NotFound.into(),
        })
    })
    .unwrap_err();
    assert!(
        matches!(error, RunNodeMgrError::GuestEgressPackagedPolicy(_)),
        "{error}"
    );
    // Without exceptions the policy is not read.
    install_guest_egress(&NodeConfig::default().guest_egress, || {
        panic!("read the packaged policy without exceptions")
    })
    .unwrap();
}

#[tokio::test]
async fn a_wrong_volume_setting_reads_as_off_and_the_start_goes_past_config_parsing() {
    if !pplx_space_test_env::enter_test_process(&[(
        pplx_space_env_vars::VOLUME_DEVICES_ENV,
        Some("True".as_ref()),
    )]) {
        return;
    }
    assert!(!crate::disk_admission::volume_devices_on());
    // The config file parses and holds one value out of range on purpose: the
    // start gets as far as refusing that value.
    let directory = tempfile::tempdir().unwrap();
    let mut cli = memory_cli_config(None);
    cli.config_path = directory.path().join("node.toml");
    std::fs::write(
        &cli.config_path,
        "[sandbox_cgroup]\ncpu_weight_per_vcpu = 0",
    )
    .unwrap();
    let stopped = run(cli, CancellationToken::new()).await.unwrap_err();
    assert!(
        matches!(
            stopped,
            RunNodeMgrError::SandboxCgroupCpuWeightOutOfRange(0)
        ),
        "{stopped}"
    );
}
