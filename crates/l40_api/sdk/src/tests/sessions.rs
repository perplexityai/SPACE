//! Opt-in host for examples/sessions. Run each configuration in its own process.
use super::measure::report;
use super::*;
use std::time::Instant;

const APPLE: &[u8] = br#"{"tool":"add","item":"apple","quantity":2}"#;
const PEAR: &[u8] = br#"{"tool":"add","item":"pear","quantity":3}"#;
const QUOTE: &[u8] = br#"{"tool":"quote"}"#;

async fn turn(label: &str, s: &Sandbox, request: &[u8], expected: &str) -> Result<()> {
    let reply = String::from_utf8(s.invoke(request).await?)?;
    assert_eq!(reply, expected);
    println!("{label}: {reply}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires components from examples/sessions/run.py"]
async fn run() -> Result<()> {
    let Some(path) = std::env::var_os("SPACE_SDK_GUEST") else {
        return Ok(());
    };
    let path = std::path::PathBuf::from(path);
    let mode = std::env::var("SPACE_SDK_SCENARIO")?;
    let mut config = Config::new();
    let mut limits = Limits::default();
    let python = match path.file_stem().and_then(|name| name.to_str()) {
        Some("rust") => false,
        Some("js") => {
            limits.memories = 3;
            false
        }
        Some("python") => {
            limits.instances = 38;
            if mode == "copy" || cfg!(target_os = "macos") {
                limits.startup_fuel = Some(12_000_000);
            }
            true
        }
        _ => anyhow::bail!("unknown guest"),
    };
    if mode == "copy" {
        config.memory_init_cow(false);
    }
    let capacity = match mode.as_str() {
        "demo" => 3,
        "bounded" if python => 15,
        "density" | "copy" => 300,
        _ => anyhow::bail!("unknown scenario"),
    };
    let builder = Space::embedded().capacity(NonZeroUsize::new(capacity).context("capacity")?);
    let origin = Origin::serve(br#"{"apple":125,"pear":225}"#, builder, config).await?;
    origin.release.notify_one();
    let space = &origin.space;
    let start = Instant::now();
    let prepared = space.prepare(Template::wasm(path)).await?;
    println!("prepare: {:?}", start.elapsed());
    let create = || space.create(&prepared).limits(limits);
    if mode == "demo" {
        demo(&origin, create).await?;
    } else {
        memory("prepared")?;
        let granted = || create().policy(origin.policy.clone());
        if mode == "bounded" {
            bounded(&origin, granted).await?;
        } else {
            density(granted, python).await?;
        }
        assert_eq!(origin.calls.load(Ordering::SeqCst), 300);
        memory("deleted")?;
    }
    assert!(space.list().is_empty());
    println!(
        "verified {} HTTPS requests; zero live sessions",
        origin.calls.load(Ordering::SeqCst)
    );
    Ok(())
}

async fn demo(origin: &Origin, create: impl Fn() -> Create) -> Result<()> {
    let a = create()
        .policy(origin.policy.clone())
        .await
        .context("create A")?;
    let b = create()
        .policy(origin.policy.clone())
        .await
        .context("create B")?;
    let c = create().await.context("create C")?;
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
    tokio::try_join!(
        turn("A", &a, APPLE, r#"[1,"saved",{"apple":2}]"#),
        turn("B", &b, PEAR, r#"[1,"saved",{"pear":3}]"#),
        turn("C", &c, APPLE, r#"[1,"saved",{"apple":2}]"#),
    )?;
    tokio::try_join!(
        turn("A", &a, QUOTE, r#"[2,"cents:250",{"apple":2}]"#),
        turn("B", &b, QUOTE, r#"[2,"cents:675",{"pear":3}]"#),
        turn("C", &c, QUOTE, r#"[2,"denied:403",{"apple":2}]"#),
    )?;
    assert_eq!(origin.calls.load(Ordering::SeqCst), 2);
    println!("Revoking A");
    a.update_policy(Policy::default()).await?;
    tokio::try_join!(
        turn("A", &a, QUOTE, r#"[3,"denied:403",{"apple":2}]"#),
        turn("B", &b, QUOTE, r#"[3,"cents:675",{"pear":3}]"#),
        turn("C", &c, QUOTE, r#"[3,"denied:403",{"apple":2}]"#),
    )?;
    assert_eq!(origin.calls.load(Ordering::SeqCst), 3);
    a.delete().await;
    assert!(matches!(
        a.invoke(QUOTE).await,
        Err(ExecutionError::Deleted)
    ));
    let fresh = create().policy(origin.policy.clone()).await?;
    turn("FRESH", &fresh, QUOTE, r#"[1,"empty",{}]"#).await?;
    assert_eq!(origin.calls.load(Ordering::SeqCst), 3);
    tokio::join!(b.delete(), c.delete(), fresh.delete());
    Ok(())
}

fn memory(stage: &str) -> Result<()> {
    let data = std::fs::read_to_string("/proc/self/smaps_rollup")?;
    let kb = |key: &str| -> Result<u64> {
        let mut fields = data
            .lines()
            .find(|l| l.starts_with(key))
            .context("smaps")?
            .split_whitespace();
        Ok(fields.nth(1).context("size")?.parse()?)
    };
    println!(
        "{stage} KiB: pss={} rss={} dirty={} swap={} huge={}",
        kb("Pss:")?,
        kb("Rss:")?,
        kb("Private_Dirty:")?,
        kb("Swap:")?,
        kb("AnonHugePages:")?
    );
    Ok(())
}

fn state(i: usize) -> String {
    format!(
        r#"{{"tool":"load","state":"{i:04}{}"}}"#,
        "x".repeat(65_532)
    )
}

async fn density(granted: impl Fn() -> Create, python: bool) -> Result<()> {
    let mut live = Vec::with_capacity(300);
    let mut create = Vec::new();
    let mut first = Vec::new();
    let mut local = Vec::new();
    let mut tls = Vec::new();
    for n in 1..=300 {
        let start = Instant::now();
        let s = granted().await?;
        create.push(start.elapsed());
        for i in 1..=11 {
            let start = Instant::now();
            let result = s.invoke(APPLE).await?;
            let elapsed = start.elapsed();
            if i == 1 {
                first.push(elapsed);
            } else {
                local.push(elapsed);
            }
            assert_eq!(
                result,
                format!(r#"[{i},"saved",{{"apple":{}}}]"#, 2 * i).as_bytes()
            );
        }
        live.push(s);
        if matches!(n, 1 | 15 | 50 | 100 | 200 | 300) {
            memory(&format!("live{n}"))?;
        }
    }
    report("create", create)?;
    report("first", first)?;
    report("local", local)?;
    for s in &live {
        let start = Instant::now();
        let result = s.invoke(QUOTE).await?;
        tls.push(start.elapsed());
        assert_eq!(result, br#"[12,"cents:2750",{"apple":22}]"#);
    }
    report("tls", tls)?;
    memory("quoted")?;
    if python {
        let mut load = Vec::new();
        for (i, s) in live.iter().enumerate() {
            let request = state(i);
            let start = Instant::now();
            let result = s.invoke(request.as_bytes()).await?;
            load.push(start.elapsed());
            assert_eq!(result, br#"[13,"loaded",{"apple":22}]"#);
        }
        for (i, s) in live.iter().enumerate() {
            let result = s.invoke(br#"{"tool":"check"}"#).await?;
            assert_eq!(
                result,
                format!(r#"[14,"{i:04}:65536",{{"apple":22}}]"#).as_bytes()
            );
        }
        report("load64k", load)?;
        memory("state64k")?;
    }
    for s in live {
        s.delete().await;
    }
    Ok(())
}

async fn bounded(origin: &Origin, granted: impl Fn() -> Create) -> Result<()> {
    let mut samples = Vec::new();
    for wave in 0..20 {
        let mut batch = Vec::new();
        for i in wave * 15..wave * 15 + 15 {
            let request = state(i);
            let start = Instant::now();
            let s = granted().await?;
            let reply = s.invoke(request.as_bytes()).await?;
            samples.push(start.elapsed());
            assert_eq!(reply, br#"[1,"loaded",{}]"#);
            let reply = s.invoke(br#"{"tool":"check"}"#).await?;
            assert_eq!(reply, format!(r#"[2,"{i:04}:65536",{{}}]"#).as_bytes());
            for j in 1..=11 {
                let result = s.invoke(APPLE).await?;
                assert_eq!(
                    result,
                    format!(r#"[{},"saved",{{"apple":{}}}]"#, j + 2, 2 * j).as_bytes()
                );
            }
            assert_eq!(s.invoke(QUOTE).await?, br#"[14,"cents:2750",{"apple":22}]"#);
            batch.push(s);
        }
        memory(&format!("wave{}", wave + 1))?;
        for s in batch {
            s.delete().await;
        }
        assert!(origin.space.list().is_empty());
    }
    report("create + load64k", samples)
}
