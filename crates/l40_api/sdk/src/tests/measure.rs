//! Local measurement only. Run alone so process RSS excludes unrelated tests.

use std::time::Instant;

use super::*;

pub(super) fn report(name: &str, mut samples: Vec<Duration>) -> Result<()> {
    samples.sort_unstable();
    let n = samples.len();
    anyhow::ensure!(n > 0, "empty run");
    let percentile = |p: usize| samples.get((n * p).div_ceil(100) - 1).context("empty run");
    println!(
        "{name}: n={n} p50={:?} p95={:?} p99={:?}",
        percentile(50_usize)?,
        percentile(95)?,
        percentile(99)?
    );
    Ok(())
}

fn rss_kib() -> Result<i64> {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()?;
    anyhow::ensure!(output.status.success(), "ps failed");
    Ok(std::str::from_utf8(&output.stdout)?.trim().parse()?)
}

async fn series(sandbox: Sandbox, op: u8, count: usize) -> Result<Vec<Duration>> {
    let mut samples = Vec::with_capacity(count);
    for _ in 0..count {
        let start = Instant::now();
        let result = sandbox.invoke(&[op]).await?;
        samples.push(start.elapsed());
        let expected = if op == 1 { b'X' } else { 0 };
        anyhow::ensure!(matches!(result.as_slice(), [_, value, 0] if *value == expected));
    }
    Ok(samples)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local release measurements; requires SPACE_SDK_BENCH=1 and ps"]
async fn embedded_cost() -> Result<()> {
    if std::env::var("SPACE_SDK_BENCH").as_deref() != Ok("1") {
        return Ok(());
    }
    println!(
        "{}-{} counter; 4 Tokio workers; debug_assertions={}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        cfg!(debug_assertions)
    );
    let template = counter()?;
    let mut cold = Vec::new();
    for _ in 0..30 {
        let space = Space::embedded().build()?;
        let binary = template.clone();
        let start = Instant::now();
        let _prepared = space.prepare(binary).await?;
        cold.push(start.elapsed());
    }
    report("uncached prepare", cold)?;

    let origin = Origin::start().await?;
    origin.release.notify_one();
    let space = &origin.space;
    let prepared = space.prepare(template).await?;
    let mut live = Vec::new();
    let mut create = Vec::new();
    let mut first = Vec::new();
    let before = rss_kib()?;
    for _ in 0..64 {
        let start = Instant::now();
        let guest = space
            .create(&prepared)
            .policy(origin.policy.clone())
            .await?;
        create.push(start.elapsed());
        let start = Instant::now();
        let output = guest.invoke(&[0]).await?;
        first.push(start.elapsed());
        assert_eq!(output, [1, 0, 0]);
        live.push(guest);
    }
    let resident = rss_kib()?;
    report("warm create", create)?;
    report("first invoke", first)?;
    for guest in live.drain(..) {
        guest.delete().await;
    }
    assert!(space.list().is_empty());
    println!(
        "RSS KiB: baseline={before} live64={resident} delta/guest={} after_delete={}",
        (resident - before) / 64,
        rss_kib()?
    );

    for _ in 0..8 {
        live.push(
            space
                .create(&prepared)
                .policy(origin.policy.clone())
                .await?,
        );
    }
    for (name, op, calls) in [("counter", 0, 10_000), ("counter + loopback TLS", 1, 100)] {
        for width in [1, 8] {
            let mut tasks = tokio::task::JoinSet::new();
            let start = Instant::now();
            for guest in live.iter().take(width) {
                tasks.spawn(series(guest.clone(), op, calls));
            }
            let mut samples = Vec::with_capacity(width * calls);
            while let Some(result) = tasks.join_next().await {
                samples.extend(result??);
            }
            let rate = samples.len() as f64 / start.elapsed().as_secs_f64();
            report(&format!("{name} concurrency={width} {rate:.0}/s"), samples)?;
        }
    }
    for guest in live {
        guest.delete().await;
    }
    assert_eq!(origin.calls.load(Ordering::SeqCst), 900);
    Ok(())
}
