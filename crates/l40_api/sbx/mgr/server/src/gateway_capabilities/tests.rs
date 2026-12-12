use super::*;
use std::os::unix::fs::PermissionsExt;

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn capabilities_line_parses_only_the_exact_contract() {
    assert_eq!(
        parse_capabilities_line(b"{\"capabilities\":[]}\n"),
        Some(names(&[]))
    );
    assert_eq!(
        parse_capabilities_line(b"{\"capabilities\":[\"egress_forward_rules\"]}"),
        Some(names(&["egress_forward_rules"]))
    );
    for rejected in [
        &b""[..],
        b"not json",
        b"{\"capabilities\":[],\"extra\":1}",
        b"{\"capabilities\":\"egress_forward_rules\"}",
        b"{\"capabilities\":[1]}",
        b"{\"capabilities\":[]}\n{\"capabilities\":[]}\n",
    ] {
        assert_eq!(
            parse_capabilities_line(rejected),
            None,
            "accepted {:?}",
            String::from_utf8_lossy(rejected)
        );
    }
}

/// An executable shell script in `dir` that runs `body`.
fn script(dir: &tempfile::TempDir, body: &str) -> std::path::PathBuf {
    let path = dir.path().join("space-netgtw-svc");
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[tokio::test]
async fn probe_reads_a_good_answer() {
    let dir = tempfile::tempdir().unwrap();
    let program = script(
        &dir,
        r#"[ "$1" = "--print-capabilities" ] && [ $# -eq 1 ] || exit 2
echo '{"capabilities":["egress_forward_rules"]}'"#,
    );
    assert_eq!(
        probe_capabilities(&program).await,
        Some(names(&["egress_forward_rules"]))
    );
}

#[tokio::test]
async fn probe_failures_mean_no_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    for body in [
        "exit 1",
        "echo '{\"capabilities\":[]}'; exit 3",
        "head -c 5000 /dev/zero | tr '\\0' 'a'",
        "echo garbage",
    ] {
        let program = script(&dir, body);
        assert_eq!(
            probe_capabilities(&program).await,
            None,
            "accepted {body:?}"
        );
    }
    assert_eq!(probe_capabilities(&dir.path().join("missing")).await, None);
}

#[tokio::test]
async fn probe_gives_up_on_a_hung_binary() {
    let dir = tempfile::tempdir().unwrap();
    let program = script(&dir, "sleep 30");
    let started = std::time::Instant::now();
    assert_eq!(probe_capabilities(&program).await, None);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

fn counting_probe(
    calls: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    answer: Option<BTreeSet<String>>,
) -> impl FnOnce(std::path::PathBuf) -> std::future::Ready<Option<BTreeSet<String>>> {
    let calls = calls.clone();
    move |_| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::future::ready(answer)
    }
}

#[tokio::test]
async fn cache_probes_once_per_binary_identity() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::fs::write(&program, "build one").unwrap();
    let cache = GatewayCapabilityCache::default();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let supported = Some(names(&[
        pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY,
    ]));

    assert!(
        cache
            .refresh(&program, counting_probe(&calls, supported.clone()))
            .await
    );
    assert!(
        cache
            .refresh(&program, counting_probe(&calls, supported.clone()))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(cache.installed_supports_forward_rules());

    std::fs::write(&program, "build two, longer").unwrap();
    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, Some(names(&[]))))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(!cache.installed_supports_forward_rules());
}

#[tokio::test]
async fn cache_reads_failure_and_a_missing_binary_as_unsupported() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("space-netgtw-svc");
    let cache = GatewayCapabilityCache::default();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    assert!(!cache.refresh(&program, counting_probe(&calls, None)).await);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "a missing binary is not probed"
    );

    std::fs::write(&program, "build").unwrap();
    assert!(!cache.refresh(&program, counting_probe(&calls, None)).await);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!cache.installed_supports_forward_rules());
}

async fn forward_rules_health(service: &tonic_health::server::HealthService) -> i32 {
    use tonic_health::pb::health_server::Health;
    let request = tonic::Request::new(tonic_health::pb::HealthCheckRequest {
        service: pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_HEALTH_SERVICE.to_owned(),
    });
    service.check(request).await.unwrap().into_inner().status
}

#[tokio::test]
async fn health_service_follows_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::fs::write(&program, "build").unwrap();
    let cache = GatewayCapabilityCache::default();
    let (reporter, _) = tonic_health::server::health_reporter();
    let service = tonic_health::server::HealthService::from_health_reporter(reporter.clone());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    advertise(
        &cache,
        &program,
        counting_probe(&calls, Some(names(&[]))),
        &reporter,
    )
    .await;
    assert_eq!(
        forward_rules_health(&service).await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing as i32
    );

    std::fs::write(&program, "a build that forwards").unwrap();
    let supported = Some(names(&[
        pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY,
    ]));
    advertise(
        &cache,
        &program,
        counting_probe(&calls, supported),
        &reporter,
    )
    .await;
    assert_eq!(
        forward_rules_health(&service).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );
}

/// Run the gate with fakes; return its decision and how often it asked the
/// installed binary, asked the running gateway, and replaced the gateway.
/// `running` lists the gateway's answers in order; `None` is no answer.
async fn run_gate(
    has_rules: bool,
    installed: bool,
    running: &[Option<bool>],
    replaced: bool,
) -> (ForwardRulesGate, [usize; 3]) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let installed_calls = AtomicUsize::new(0);
    let running_calls = AtomicUsize::new(0);
    let replace_calls = AtomicUsize::new(0);
    let gate = gate_forward_rules(
        has_rules,
        || {
            installed_calls.fetch_add(1, Ordering::SeqCst);
            installed
        },
        || {
            let answer = running
                .get(running_calls.fetch_add(1, Ordering::SeqCst))
                .copied()
                .flatten();
            async move { answer }
        },
        || {
            replace_calls.fetch_add(1, Ordering::SeqCst);
            async move { replaced }
        },
    )
    .await;
    (
        gate,
        [
            installed_calls.into_inner(),
            running_calls.into_inner(),
            replace_calls.into_inner(),
        ],
    )
}

/// (case, has rules, installed supports, running answers, replace ok,
/// decision, [installed, running, replace] calls)
type GateCase = (
    &'static str,
    bool,
    bool,
    &'static [Option<bool>],
    bool,
    ForwardRulesGate,
    [usize; 3],
);

#[tokio::test]
async fn forward_rules_gate_replaces_an_outdated_gateway_at_most_once() {
    use ForwardRulesGate::{Deliver, Unsupported};
    let cases: [GateCase; 8] = [
        (
            "rule-free asks nothing",
            false,
            true,
            &[],
            true,
            Deliver,
            [0, 0, 0],
        ),
        (
            "running gateway enforces",
            true,
            false,
            &[Some(true)],
            true,
            Deliver,
            [0, 1, 0],
        ),
        (
            "running gateway does not answer",
            true,
            true,
            &[None],
            true,
            Unsupported,
            [0, 1, 0],
        ),
        (
            "installed binary lacks it",
            true,
            false,
            &[Some(false)],
            true,
            Unsupported,
            [1, 1, 0],
        ),
        (
            "replacement enforces",
            true,
            true,
            &[Some(false), Some(true)],
            true,
            Deliver,
            [1, 2, 1],
        ),
        (
            "replacement still lacks it",
            true,
            true,
            &[Some(false), Some(false)],
            true,
            Unsupported,
            [1, 2, 1],
        ),
        (
            "replacement does not answer",
            true,
            true,
            &[Some(false), None],
            true,
            Unsupported,
            [1, 2, 1],
        ),
        (
            "replacement fails",
            true,
            true,
            &[Some(false), Some(true)],
            false,
            Unsupported,
            [1, 1, 1],
        ),
    ];
    for (case, has_rules, installed, running, replaced, decision, calls) in cases {
        assert_eq!(
            run_gate(has_rules, installed, running, replaced).await,
            (decision, calls),
            "{case}"
        );
    }
}

#[tokio::test]
async fn a_sandbox_is_replaced_at_most_once_per_installed_binary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let supported = |_| async { Some(names(&["egress_forward_rules"])) };
    let cache = GatewayCapabilityCache::default();
    assert!(cache.refresh(&program, supported).await);

    assert!(cache.claim_replacement("sandbox-a"));
    assert!(
        !cache.claim_replacement("sandbox-a"),
        "second claim, same binary"
    );
    assert!(cache.claim_replacement("sandbox-b"));
    cache.release_replacement("sandbox-b");
    assert!(
        cache.claim_replacement("sandbox-b"),
        "released after a failure"
    );

    // A new build of the binary may be worth another replacement.
    std::fs::write(&program, "#!/bin/sh\nexit 0\n# rebuilt\n").expect("rewrite");
    assert!(cache.refresh(&program, supported).await);
    assert!(
        cache.claim_replacement("sandbox-a"),
        "claim after a new build"
    );
}
