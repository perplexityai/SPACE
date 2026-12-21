use super::*;

#[test]
fn build_flags_default_to_publish_enabled() {
    let cli = Cli::parse_from([
        "space-buildmgr",
        "build",
        "--recipe",
        "/tmp/r.toml",
        "--id",
        "seed",
    ]);
    let Commands::Build { publish_tags, .. } = cli.command else {
        panic!("expected build command");
    };
    assert!(publish_tags.is_empty());
}

#[test]
fn build_flags_allow_explicit_publish_tags() {
    let cli = Cli::parse_from([
        "space-buildmgr",
        "build",
        "--recipe",
        "/tmp/r.toml",
        "--id",
        "seed",
        "--publish-tag",
        "latest",
        "--publish-tag",
        "prod",
    ]);
    let Commands::Build { publish_tags, .. } = cli.command else {
        panic!("expected build command");
    };
    assert_eq!(publish_tags, vec!["latest", "prod"]);
}

#[test]
fn drain_commands_parse() {
    let cli = Cli::parse_from([
        "space-buildmgr",
        "drain",
        "--wait",
        "--timeout-seconds",
        "30",
    ]);
    let Commands::Drain {
        wait,
        timeout_seconds,
    } = cli.command
    else {
        panic!("expected drain command");
    };
    assert!(wait);
    assert_eq!(timeout_seconds, 30);

    let cli = Cli::parse_from(["space-buildmgr", "drain"]);
    assert!(matches!(
        cli.command,
        Commands::Drain {
            wait: false,
            timeout_seconds: DEFAULT_DRAIN_WAIT_SECONDS,
        }
    ));
    assert!(matches!(
        Cli::parse_from(["space-buildmgr", "undrain"]).command,
        Commands::Undrain
    ));
    assert!(matches!(
        Cli::parse_from(["space-buildmgr", "drain-status", "--require-drained"]).command,
        Commands::DrainStatus {
            require_drained: true
        }
    ));
}

#[test]
fn drain_status_prints_every_field() {
    let printed = format_drain_status(&DrainStatus {
        draining: true,
        pending_jobs: 2,
        running_jobs: 1,
        drained: false,
        shutting_down: false,
    });
    assert_eq!(
        printed,
        "Draining:      true\nShutting down: false\nPending jobs:  2\nRunning jobs:  1\nDrained:       false\n"
    );
}

fn draining(pending_jobs: u64, running_jobs: u64) -> DrainStatus {
    DrainStatus {
        draining: true,
        pending_jobs,
        running_jobs,
        drained: pending_jobs == 0 && running_jobs == 0,
        shutting_down: false,
    }
}

async fn wait_over(
    statuses: Vec<anyhow::Result<DrainStatus>>,
    timeout: std::time::Duration,
) -> anyhow::Result<DrainStatus> {
    let statuses = std::sync::Mutex::new(std::collections::VecDeque::from(statuses));
    wait_until_drained(timeout, std::time::Duration::from_millis(1), || {
        let next = statuses.lock().unwrap().pop_front();
        async move { next.unwrap_or_else(|| Ok(draining(1, 0))) }
    })
    .await
}

#[tokio::test]
async fn drain_wait_returns_once_pending_and_running_reach_zero() {
    let status = wait_over(
        vec![Ok(draining(1, 1)), Ok(draining(0, 1)), Ok(draining(0, 0))],
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(status.drained);
}

#[tokio::test]
async fn drain_wait_fails_on_read_errors_undrain_and_timeout() {
    let error = wait_over(
        vec![Ok(draining(1, 0)), Err(anyhow::anyhow!("read failed"))],
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "read failed");

    let mut reopened = draining(0, 0);
    reopened.draining = false;
    reopened.drained = false;
    let error = wait_over(vec![Ok(reopened)], std::time::Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("stopped draining"));

    let error = wait_over(vec![], std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("1 pending, 0 running"),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn drain_wait_times_out_at_the_deadline_not_after_a_full_poll_interval() {
    let start = tokio::time::Instant::now();
    let error = wait_until_drained(
        std::time::Duration::from_millis(50),
        std::time::Duration::from_secs(600),
        || async { Ok(draining(1, 0)) },
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("did not drain"),
        "unexpected error: {error}"
    );
    // The paused clock only moves through the wait's own sleeps, so this is
    // the exact time the wait took: its deadline, not a 600s poll.
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn drain_wait_drops_a_status_read_still_running_at_the_deadline() {
    let start = tokio::time::Instant::now();
    let error = wait_until_drained(
        std::time::Duration::from_millis(50),
        std::time::Duration::from_secs(1),
        std::future::pending::<anyhow::Result<DrainStatus>>,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("read did not finish"),
        "unexpected error: {error}"
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn drain_wait_does_not_accept_a_drained_read_after_the_deadline() {
    let start = tokio::time::Instant::now();
    // The poll after the first read wakes exactly at the deadline; a read
    // there would answer drained at once, but the wait must not issue it.
    let error = wait_until_drained(
        std::time::Duration::from_millis(50),
        std::time::Duration::from_secs(600),
        {
            let reads = std::sync::Mutex::new(std::collections::VecDeque::from([
                draining(1, 0),
                draining(0, 0),
            ]));
            move || {
                let next = reads.lock().unwrap().pop_front().unwrap();
                async move { Ok(next) }
            }
        },
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("1 pending, 0 running"),
        "unexpected error: {error}"
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn drain_wait_refuses_a_drained_read_that_finishes_with_the_deadline() {
    let start = tokio::time::Instant::now();
    // The read and the deadline become ready together; the read is polled
    // first, but its answer arrives too late to count.
    let error = wait_until_drained(
        std::time::Duration::from_millis(50),
        std::time::Duration::from_millis(1),
        || async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            Ok(draining(0, 0))
        },
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("finished at the deadline"),
        "unexpected error: {error}"
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn drain_wait_with_a_zero_timeout_still_accepts_its_one_read() {
    let status = wait_until_drained(
        std::time::Duration::ZERO,
        std::time::Duration::from_secs(1),
        || async { Ok(draining(0, 0)) },
    )
    .await
    .unwrap();
    assert!(status.drained);
}
