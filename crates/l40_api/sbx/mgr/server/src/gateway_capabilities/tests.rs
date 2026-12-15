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
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        Some(true)
    );

    std::fs::write(&program, "build two, longer").unwrap();
    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, Some(names(&[]))))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        Some(false)
    );
}

/// A rollback can rename a different build over the path with the same
/// length and modification time. The cache tells the files apart, so the
/// next refresh probes the build now installed.
#[tokio::test]
async fn an_equal_sized_build_renamed_over_the_path_is_probed() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::fs::write(&program, "build one").unwrap();
    let modified = std::fs::metadata(&program).unwrap().modified().unwrap();
    let cache = GatewayCapabilityCache::default();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let supported = Some(names(&[
        pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY,
    ]));
    assert!(
        cache
            .refresh(&program, counting_probe(&calls, supported))
            .await
    );

    let staged = dir.path().join("staged");
    std::fs::write(&staged, "build two").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&staged)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    std::fs::rename(&staged, &program).unwrap();
    let swapped = std::fs::metadata(&program).unwrap();
    assert_eq!((swapped.len(), swapped.modified().unwrap()), (9, modified));

    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, Some(names(&[]))))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the new build was probed");
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        Some(false)
    );
}

#[tokio::test]
async fn a_failed_probe_is_retried_and_an_answer_is_kept() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("space-netgtw-svc");
    let cache = GatewayCapabilityCache::default();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let supported = Some(names(&[
        pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY,
    ]));

    assert!(!cache.refresh(&program, counting_probe(&calls, None)).await);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "a missing binary is not probed"
    );

    std::fs::write(&program, "build").unwrap();
    assert!(!cache.refresh(&program, counting_probe(&calls, None)).await);
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        None,
        "a failed probe is no answer"
    );
    assert!(
        cache
            .refresh(&program, counting_probe(&calls, supported.clone()))
            .await,
        "a failed probe is retried at the next refresh"
    );
    assert!(
        cache
            .refresh(&program, counting_probe(&calls, supported.clone()))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2, "an answer is kept");

    std::fs::write(&program, "build two, longer").unwrap();
    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, Some(names(&[]))))
            .await
    );
    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, supported.clone()))
            .await,
        "an empty answer is kept too"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

fn repoint(link: &std::path::Path, target: &std::path::Path) {
    std::fs::remove_file(link).unwrap();
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[tokio::test]
async fn a_release_swapped_during_the_probe_is_not_cached() {
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    let release_a = dir.path().join("release-a");
    let release_b = dir.path().join("release-b");
    std::fs::write(&release_a, "release a").unwrap();
    std::fs::write(&release_b, "release b, longer").unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::os::unix::fs::symlink(&release_a, &program).unwrap();
    let cache = GatewayCapabilityCache::default();

    // The rollout repoints the link to B while A is being probed.
    let probed = std::sync::Arc::new(Mutex::new(Vec::new()));
    let swap = {
        let (program, release_b, probed) = (program.clone(), release_b.clone(), probed.clone());
        move |path: PathBuf| {
            probed.lock().unwrap().push(path);
            repoint(&program, &release_b);
            std::future::ready(Some(names(&[
                pplx_space_net_gateway_client::EGRESS_FORWARD_RULES_CAPABILITY,
            ])))
        }
    };
    assert!(
        !cache.refresh(&program, swap).await,
        "an answer for a release no longer installed is not published"
    );
    assert_eq!(
        *probed.lock().unwrap(),
        vec![std::fs::canonicalize(&release_a).unwrap()],
        "the probe runs the resolved file, not the link"
    );

    // Rolling back to A probes it again instead of reusing that answer.
    repoint(&program, &release_a);
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    assert!(
        !cache
            .refresh(&program, counting_probe(&calls, Some(names(&[]))))
            .await
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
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
    installed: Option<bool>,
    running: &[Option<bool>],
    replaced: Option<bool>,
) -> (ForwardRulesGate, [usize; 3]) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let installed_calls = AtomicUsize::new(0);
    let running_calls = AtomicUsize::new(0);
    let replace_calls = AtomicUsize::new(0);
    let gate = gate_forward_rules(
        has_rules,
        || {
            installed_calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(installed)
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

/// (case, has rules, installed answer, running answers, replacement
/// (`Some(true)` replaced, `Some(false)` declined, `None` not possible now),
/// decision, [installed, running, replace] calls)
type GateCase = (
    &'static str,
    bool,
    Option<bool>,
    &'static [Option<bool>],
    Option<bool>,
    ForwardRulesGate,
    [usize; 3],
);

#[tokio::test]
async fn forward_rules_gate_replaces_an_outdated_gateway_at_most_once() {
    use ForwardRulesGate::{Deliver, Unanswered, Unsupported};
    let cases: [GateCase; 10] = [
        (
            "rule-free asks nothing",
            false,
            Some(true),
            &[],
            Some(true),
            Deliver,
            [0, 0, 0],
        ),
        (
            "running gateway enforces",
            true,
            Some(false),
            &[Some(true)],
            Some(true),
            Deliver,
            [0, 1, 0],
        ),
        (
            "running gateway does not answer",
            true,
            Some(true),
            &[None],
            Some(true),
            Unanswered,
            [0, 1, 0],
        ),
        (
            "installed binary lacks it",
            true,
            Some(false),
            &[Some(false)],
            Some(true),
            Unsupported,
            [1, 1, 0],
        ),
        (
            "installed binary unknown",
            true,
            None,
            &[Some(false)],
            Some(true),
            Unanswered,
            [1, 1, 0],
        ),
        (
            "replacement enforces",
            true,
            Some(true),
            &[Some(false), Some(true)],
            Some(true),
            Deliver,
            [1, 2, 1],
        ),
        (
            "replacement still lacks it",
            true,
            Some(true),
            &[Some(false), Some(false)],
            Some(true),
            Unsupported,
            [1, 2, 1],
        ),
        (
            "replacement does not answer",
            true,
            Some(true),
            &[Some(false), None],
            Some(true),
            Unanswered,
            [1, 2, 1],
        ),
        (
            "replacement declined",
            true,
            Some(true),
            &[Some(false), Some(true)],
            Some(false),
            Unsupported,
            [1, 1, 1],
        ),
        (
            "replacement not possible now",
            true,
            Some(true),
            &[Some(false), Some(true)],
            None,
            Unanswered,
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

    let first = cache
        .claim_replacement(&program, "sandbox-a")
        .await
        .expect("first claim");
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::NotNow),
        "a replacement in flight is not doubled"
    );
    cache.finish_replacement("sandbox-a", first, true);
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::Declined),
        "a second replacement would launch the same binary"
    );

    let other = cache
        .claim_replacement(&program, "sandbox-b")
        .await
        .expect("another sandbox");
    cache.finish_replacement("sandbox-b", other, false);
    assert!(
        cache.claim_replacement(&program, "sandbox-b").await.is_ok(),
        "a failed replacement may be retried"
    );

    // A new build of the binary may be worth another replacement.
    std::fs::write(&program, "#!/bin/sh\nexit 0\n# rebuilt\n").expect("rewrite");
    assert!(cache.refresh(&program, supported).await);
    assert!(
        cache.claim_replacement(&program, "sandbox-a").await.is_ok(),
        "claim after a new build"
    );
}

#[tokio::test]
async fn a_replacement_in_flight_across_a_new_build_counts_for_neither() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let supported = |_| async { Some(names(&["egress_forward_rules"])) };
    let cache = GatewayCapabilityCache::default();
    assert!(cache.refresh(&program, supported).await);
    let first = cache
        .claim_replacement(&program, "sandbox-a")
        .await
        .expect("first claim");

    std::fs::write(&program, "#!/bin/sh\nexit 0\n# rebuilt\n").expect("rewrite");
    assert!(cache.refresh(&program, supported).await);
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::NotNow),
        "still in flight"
    );
    // It launched the earlier build, so the new one may still replace it.
    cache.finish_replacement("sandbox-a", first, true);
    cache
        .claim_replacement(&program, "sandbox-a")
        .await
        .expect("claimable again");
}

#[tokio::test]
async fn only_a_binary_that_answered_yes_can_be_claimed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let cache = GatewayCapabilityCache::default();
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::NotNow),
        "before any probe, the answer is unknown"
    );
    assert!(
        !cache
            .refresh(&program, |_| async { Some(names(&[])) })
            .await
    );
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::Declined),
        "a binary without the capability"
    );
    std::fs::write(&program, "#!/bin/sh\nexit 0\n# rebuilt\n").expect("rewrite");
    assert!(
        cache
            .refresh(&program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    cache
        .claim_replacement(&program, "sandbox-a")
        .await
        .expect("claimable again");
}

#[tokio::test]
async fn a_cancelled_caller_leaves_the_replacement_to_finish_and_record_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    // The caller runs as a spawned task, so it needs a path that outlives it.
    let program: &'static std::path::Path = Box::leak(script(&dir, "exit 0").into_boxed_path());
    for (outcome, claim_free_afterwards) in
        [(Err("launch failed".to_owned()), true), (Ok(42), false)]
    {
        let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
        assert!(
            cache
                .refresh(program, |_| async {
                    Some(names(&["egress_forward_rules"]))
                })
                .await
        );
        let (outcome_tx, outcome_rx) = tokio::sync::oneshot::channel::<Result<u32, String>>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(replace_once(
            cache,
            program,
            "sandbox-a",
            true,
            async move {
                started_tx.send(()).unwrap();
                let outcome = outcome_rx.await.expect("outcome");
                let _ = done_tx.send(());
                outcome
            },
            |work| Some(tokio::spawn(work)),
        ));
        started_rx.await.expect("replacement started");
        caller.abort();
        assert!(caller.await.expect_err("aborted").is_cancelled());

        outcome_tx
            .send(outcome.clone())
            .expect("the replacement outlives its caller");
        done_rx.await.expect("the replacement finished");
        assert_eq!(
            cache.claim_replacement(program, "sandbox-a").await.is_ok(),
            claim_free_afterwards,
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn a_replacement_the_drain_declines_gives_its_claim_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(&program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let replaced = replace_once(
        cache,
        &program,
        "sandbox-a",
        true,
        async { panic!("a declined replacement must not run") },
        |_| None,
    )
    .await;
    assert_eq!(replaced, ReplaceOutcome::NotNow);
    assert!(
        cache.claim_replacement(&program, "sandbox-a").await.is_ok(),
        "a later check may still replace it"
    );
}

/// With automatic replacement switched off, a gateway the installed binary
/// could replace is declined like one it can't help: nothing runs, and no
/// claim is taken, so turning the switch on later can still replace it.
#[tokio::test]
async fn a_replacement_switched_off_is_declined_without_running() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(&program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let replaced = replace_once(
        cache,
        &program,
        "sandbox-a",
        false,
        async { panic!("a switched-off replacement must not run") },
        |_| panic!("a switched-off replacement must not be spawned"),
    )
    .await;
    assert_eq!(replaced, ReplaceOutcome::Declined);
    assert_eq!(
        replaced.gate_answer(),
        Some(false),
        "the gate reads it as unsupported"
    );
    assert!(
        cache.claim_replacement(&program, "sandbox-a").await.is_ok(),
        "no claim was taken"
    );
}

/// A replacement that panics gives its claim back, so a later check may
/// still replace that sandbox's gateway.
#[tokio::test]
async fn a_replacement_that_panics_gives_its_claim_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program = script(&dir, "exit 0");
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(&program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let replaced = replace_once(
        cache,
        &program,
        "sandbox-a",
        true,
        async { panic!("the replacement panics") },
        |work| Some(tokio::spawn(work)),
    )
    .await;
    assert_eq!(replaced, ReplaceOutcome::NotNow);
    assert!(
        cache.claim_replacement(&program, "sandbox-a").await.is_ok(),
        "a later check may still replace it"
    );
}

#[tokio::test]
async fn rollback_invalidates_admission_and_replacement_before_the_next_probe() {
    let dir = tempfile::tempdir().unwrap();
    let release_a = dir.path().join("release-a");
    let release_b = dir.path().join("release-b");
    std::fs::write(&release_a, "release a").unwrap();
    std::fs::write(&release_b, "release b, longer").unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::os::unix::fs::symlink(&release_b, &program).unwrap();
    let cache = GatewayCapabilityCache::default();
    assert!(
        cache
            .refresh(&program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );

    // Rolled back to A before the next check: replacing would relaunch A.
    repoint(&program, &release_a);
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        None,
        "A hasn't been probed since"
    );
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::NotNow)
    );
}

#[tokio::test]
async fn a_sandbox_already_replaced_for_this_binary_is_declined() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program: &'static std::path::Path = Box::leak(script(&dir, "exit 0").into_boxed_path());
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let replace = |pid| async move { Ok::<u32, String>(pid) };
    let spawn = |work| Some(tokio::spawn(work));
    assert_eq!(
        replace_once(cache, program, "sandbox-a", true, replace(7), spawn).await,
        ReplaceOutcome::Replaced(7)
    );
    assert_eq!(
        replace_once(cache, program, "sandbox-a", true, replace(8), spawn).await,
        ReplaceOutcome::Declined,
        "a second replacement would launch the same binary"
    );
}

/// At most [`MAX_CONCURRENT_REPLACEMENTS`] replacements run at once. A
/// replacement without a free slot returns `NotNow` at once, while the others
/// still hold every slot, rather than waiting for one.
#[tokio::test]
async fn automatic_replacements_run_a_few_at_a_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let program: &'static std::path::Path = Box::leak(script(&dir, "exit 0").into_boxed_path());
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let running: &'static AtomicUsize = Box::leak(Box::new(AtomicUsize::new(0)));
    let release: &'static tokio::sync::Semaphore =
        Box::leak(Box::new(tokio::sync::Semaphore::new(0)));
    let replace = |pid: u32| {
        let sandbox_id: &'static str = Box::leak(format!("sandbox-{pid}").into_boxed_str());
        replace_once(
            cache,
            program,
            sandbox_id,
            true,
            async move {
                running.fetch_add(1, Ordering::SeqCst);
                release.acquire().await.expect("open").forget();
                Ok(pid)
            },
            |work| Some(tokio::spawn(work)),
        )
    };
    let active: Vec<_> = (0..MAX_CONCURRENT_REPLACEMENTS as u32)
        .map(|pid| tokio::spawn(replace(pid)))
        .collect();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while running.load(Ordering::SeqCst) < MAX_CONCURRENT_REPLACEMENTS {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the first replacements take every slot");

    for pid in [100, 101] {
        let overflow = tokio::time::timeout(std::time::Duration::from_secs(5), replace(pid))
            .await
            .expect("a replacement without a free slot doesn't wait for one");
        assert_eq!(overflow, ReplaceOutcome::NotNow);
    }
    assert_eq!(running.load(Ordering::SeqCst), MAX_CONCURRENT_REPLACEMENTS);

    release.add_permits(active.len());
    for (pid, caller) in active.into_iter().enumerate() {
        assert_eq!(
            caller.await.expect("caller"),
            ReplaceOutcome::Replaced(pid as u32)
        );
    }
}

#[tokio::test]
async fn a_check_during_a_replacement_retries_rather_than_giving_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let program: &'static std::path::Path = Box::leak(script(&dir, "exit 0").into_boxed_path());
    let cache: &'static GatewayCapabilityCache = Box::leak(Box::default());
    assert!(
        cache
            .refresh(program, |_| async {
                Some(names(&["egress_forward_rules"]))
            })
            .await
    );
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel::<()>();
    let first = tokio::spawn(replace_once(
        cache,
        program,
        "sandbox-a",
        true,
        async move {
            started_tx.send(()).unwrap();
            finish_rx.await.unwrap();
            Ok(7)
        },
        |work| Some(tokio::spawn(work)),
    ));
    started_rx.await.expect("first replacement started");
    let during = replace_once(
        cache,
        program,
        "sandbox-a",
        true,
        // Running it at all would report it replaced.
        async { Ok(8) },
        |work| Some(tokio::spawn(work)),
    )
    .await;
    assert_eq!(during, ReplaceOutcome::NotNow);

    finish_tx.send(()).unwrap();
    assert_eq!(first.await.unwrap(), ReplaceOutcome::Replaced(7));
    let after = replace_once(cache, program, "sandbox-a", true, async { Ok(9) }, |work| {
        Some(tokio::spawn(work))
    })
    .await;
    assert_eq!(after, ReplaceOutcome::Declined);
}

#[test]
fn replacement_outcomes_map_to_the_gate() {
    assert_eq!(ReplaceOutcome::Replaced(1).gate_answer(), Some(true));
    assert_eq!(ReplaceOutcome::Declined.gate_answer(), Some(false));
    assert_eq!(ReplaceOutcome::NotNow.gate_answer(), None);
}

/// The inverse of the rollback test: after an incapable binary was probed, an
/// upgrade to a capable one before the next probe makes the answer unknown,
/// not a stale no, so the check retries instead of giving up.
#[tokio::test]
async fn an_upgrade_after_a_negative_probe_is_unknown_until_probed() {
    let dir = tempfile::tempdir().unwrap();
    let release_a = dir.path().join("release-a");
    let release_b = dir.path().join("release-b");
    std::fs::write(&release_a, "release a").unwrap();
    std::fs::write(&release_b, "release b, longer").unwrap();
    let program = dir.path().join("space-netgtw-svc");
    std::os::unix::fs::symlink(&release_a, &program).unwrap();
    let cache = GatewayCapabilityCache::default();
    assert!(
        !cache
            .refresh(&program, |_| async { Some(names(&[])) })
            .await
    );
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        Some(false)
    );

    // Upgraded to B before the next check.
    repoint(&program, &release_b);
    assert_eq!(
        cache.installed_supports_forward_rules(&program).await,
        None,
        "B hasn't been probed yet"
    );
    assert_eq!(
        cache.claim_replacement(&program, "sandbox-a").await,
        Err(ClaimRefused::NotNow)
    );
}

/// Sandbox Manager advertises accepting policies with forward rules exactly
/// while its decoder takes them, so node-controller sends it one only then.
#[tokio::test]
async fn forward_rule_policy_capability_matches_what_sandbox_manager_accepts() {
    let (reporter, _service) = pplx_space_grpc_server::grpc_health_service();
    advertise_policy_acceptance(&reporter).await;
    let health = tonic_health::server::HealthService::from_health_reporter(reporter);
    use tonic_health::pb::health_server::Health;
    let status = health
        .check(tonic::Request::new(tonic_health::pb::HealthCheckRequest {
            service: pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE
                .to_owned(),
        }))
        .await
        .expect("the capability is registered")
        .into_inner()
        .status;
    let expected = if crate::service::network_policy::ACCEPTS_EGRESS_FORWARD_RULES {
        tonic_health::pb::health_check_response::ServingStatus::Serving
    } else {
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    };
    assert_eq!(status, expected as i32);
}
