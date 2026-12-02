use std::collections::HashSet;
use std::future::Future;
use std::str::FromStr as _;
use std::time::Duration;

use futures_util::StreamExt as _;
use pplx_space_accounts::ClientId;
use pplx_space_sandbox_admission_model::CountedIds;
use pplx_space_sandbox_admission_model::pending::{Member, PendingMembers, PendingTiming};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::redis::Redis;

use super::*;

/// The SHA1 of `live_pending.lua`. Every `EVALSHA` names it, and a Redis
/// caches the script under it, so a changed script would cost each server a
/// `NOSCRIPT` reload at rollout and leave old and new replicas on different
/// scripts.
const SCRIPT_SHA1: &str = "0d8a66f4da6af8a5ededc24eb71f401814878db0";

/// The key every production call sends, spelled out rather than read from
/// the constant it pins.
const PRODUCTION_KEY: &str = "{space:live_pending}";

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const ADOPTED: &str = "019d84bd-280d-7331-99c6-b63377f3a3a3";

const TIMING: PendingTiming = PendingTiming {
    ttl: Duration::from_millis(1500),
    grace: Duration::from_secs(60),
};

/// Prefers `SPACE_TEST_REDIS_URL` so the Lua can be exercised without Docker;
/// otherwise starts a throwaway container. `None` skips the test, which only a
/// run that opted out of required test dependencies allows.
async fn try_redis_url() -> TestResult<Option<(Option<ContainerAsync<Redis>>, String)>> {
    if let Ok(url) = std::env::var("SPACE_TEST_REDIS_URL")
        && !url.trim().is_empty()
    {
        return Ok(Some((None, url.trim().to_string())));
    }
    let (image_name, image_tag) = pplx_space_db_test_fixtures::redis_image_ref()?;
    let node = match Redis::default()
        .with_name(image_name)
        .with_tag(image_tag)
        .start()
        .await
    {
        Ok(node) => node,
        Err(error) => {
            pplx_space_db_test_fixtures::report_unavailable_dependency("redis", &error)?;
            return Ok(None);
        }
    };
    let port = node.get_host_port_ipv4(6379).await?;
    Ok(Some((Some(node), format!("redis://127.0.0.1:{port}"))))
}

fn id(value: &str) -> ClientId {
    ClientId::parse(value).expect("valid id")
}

fn sandbox(value: &str) -> SandboxId {
    SandboxId::from_str(value).expect("valid sandbox id")
}

fn unique() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

/// A set under its own prefix, and that prefix, the key every call sends.
fn isolated(url: &str) -> TestResult<(LivePendingSet, String)> {
    let name = unique();
    let set = LivePendingSet::from_url(url)?.isolated(&name);
    Ok((set, format!("{{space:live_pending:{name}}}")))
}

/// One `MONITOR` line's command and arguments, unquoted: `<time> [<db>
/// <client>] "CMD" "arg" ...`.
fn monitor_words(line: &str) -> Vec<String> {
    let Some((_, quoted)) = line.split_once("] ") else {
        return Vec::new();
    };
    let mut words = Vec::new();
    let mut chars = quoted.chars();
    while let Some(c) = chars.next() {
        if c != '"' {
            continue;
        }
        let mut word = String::new();
        while let Some(c) = chars.next() {
            match c {
                '"' => break,
                '\\' => match chars.next() {
                    Some('x') => {
                        let hex: String = chars.by_ref().take(2).collect();
                        word.push(char::from(
                            u8::from_str_radix(&hex, 16).expect("monitor escapes hex bytes"),
                        ));
                    }
                    Some('n') => word.push('\n'),
                    Some('r') => word.push('\r'),
                    Some('t') => word.push('\t'),
                    Some(other) => word.push(other),
                    None => break,
                },
                other => word.push(other),
            }
        }
        words.push(word);
    }
    words
}

/// Every `EVALSHA` Redis received for `key` while `run` ran, as the server
/// logged it: the command, the script hash, the key count, the key and the
/// arguments. `MONITOR` logs commands in execution order, so a marker sent
/// after `run` ends the capture. Other tests' calls carry other keys.
async fn evalsha_for<T>(
    url: &str,
    key: &str,
    run: impl Future<Output = T>,
) -> TestResult<(T, Vec<Vec<String>>)> {
    let client = redis::Client::open(url)?;
    let mut lines = client
        .get_async_monitor()
        .await?
        .into_on_message::<String>();
    let output = run.await;
    let marker = format!("end-of-capture-{}", unique());
    let mut conn = client.get_multiplexed_async_connection().await?;
    let _: String = redis::cmd("ECHO")
        .arg(&marker)
        .query_async(&mut conn)
        .await?;
    let mut calls = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next().await {
            let words = monitor_words(&line);
            if words.first().map(String::as_str) == Some("ECHO") && words.get(1) == Some(&marker) {
                break;
            }
            if words
                .first()
                .is_some_and(|word| word.eq_ignore_ascii_case("EVALSHA"))
                && words.get(3).map(String::as_str) == Some(key)
            {
                calls.push(words);
            }
        }
    })
    .await?;
    Ok((output, calls))
}

/// The wire form of one call: `EVALSHA <sha> 1 <key>` and then `args`.
fn evalsha(key: &str, args: &[&str]) -> Vec<String> {
    ["EVALSHA", SCRIPT_SHA1, "1", key]
        .into_iter()
        .chain(args.iter().copied())
        .map(str::to_string)
        .collect()
}

/// Every capture holds the one call, or the same call twice when the server
/// lacked the script and redis-rs loaded it and retried.
fn assert_sent(calls: &[Vec<String>], expected: &[String]) {
    assert!(!calls.is_empty(), "no EVALSHA was sent");
    for call in calls {
        assert_eq!(call, expected);
    }
}

#[test]
fn the_script_is_pinned_by_its_hash() {
    assert_eq!(LIVE_PENDING_SCRIPT.get_hash(), SCRIPT_SHA1);
}

#[test]
fn the_production_prefix_is_one_hash_tag() -> TestResult {
    let set = LivePendingSet::from_url("redis://127.0.0.1:1")?;
    assert_eq!(set.prefix, PRODUCTION_KEY);
    assert_eq!(
        set.isolated("name").prefix,
        "{space:live_pending:name}",
        "a test prefix keeps the hash tag around its name"
    );
    Ok(())
}

/// Production calls go to the fixed prefix. `read` and `owners` write
/// nothing, so they can pin it on a shared Redis; a unique id keeps the
/// capture to this test's calls.
#[tokio::test]
async fn reads_send_the_production_key() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let set = LivePendingSet::from_url(&url)?;
    let client = format!("pin-{}", unique());
    let probe = SandboxId::new();
    let (sent, calls) = evalsha_for(&url, PRODUCTION_KEY, async {
        set.read(&CountedIds::Exactly(vec![id(&client)])).await?;
        set.owners(probe).await?;
        Ok::<_, AdmissionStoreError>(())
    })
    .await?;
    sent?;
    let probe = probe.to_string();
    let ours = |call: &&Vec<String>| call.contains(&client) || call.contains(&probe);
    let calls: Vec<_> = calls.iter().filter(ours).cloned().collect();
    let read = evalsha(PRODUCTION_KEY, &["read", "exactly", &client]);
    let owners = evalsha(PRODUCTION_KEY, &["owners", &probe]);
    assert!(calls.contains(&read), "{calls:?}");
    assert!(calls.contains(&owners), "{calls:?}");
    assert!(
        calls.iter().all(|call| *call == read || *call == owners),
        "{calls:?}"
    );
    Ok(())
}

#[tokio::test]
async fn read_sends_its_mode_and_listed_ids() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    for (ids, args) in [
        (
            CountedIds::Exactly(vec![id("alpha")]),
            ["read", "exactly", "alpha"],
        ),
        (
            CountedIds::AllExcept(vec![id("beta"), id("gamma")]),
            ["read", "all_except", "beta,gamma"],
        ),
        (
            CountedIds::AllExcept(Vec::new()),
            ["read", "all_except", ""],
        ),
    ] {
        let (read, calls) = evalsha_for(&url, &key, set.read(&ids)).await?;
        assert_sent(&calls, &evalsha(&key, &args));
        let read = read?;
        assert!(read.cutoff.parse::<f64>().is_ok(), "{:?}", read.cutoff);
        assert!(read.members.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn reserve_sends_the_read_it_counts_at() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    // A cutoff the server reads as decades old, so the script answers stale
    // and writes nothing.
    let read = PendingRead {
        cutoff: "1700000000.250000".into(),
        members: HashSet::from([sandbox(ADOPTED)]),
    };
    let member = Member {
        client: &alpha,
        sandbox: sandbox(SANDBOX),
        owner: "owner-1",
    };
    let ids = CountedIds::AllExcept(vec![id("beta"), id("gamma")]);
    let (verdict, calls) =
        evalsha_for(&url, &key, set.reserve(&ids, &read, &member, 3, 1, TIMING)).await?;
    assert_sent(
        &calls,
        &evalsha(
            &key,
            &[
                "reserve",
                "all_except",
                "beta,gamma",
                "1700000000.250000",
                "alpha",
                SANDBOX,
                "owner-1",
                "3",
                "1",
                "1.500",
                "60.000",
                ADOPTED,
            ],
        ),
    );
    assert_eq!(verdict?, ReserveVerdict::Stale);
    Ok(())
}

#[tokio::test]
async fn renew_sends_the_member_and_its_timing() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let member = Member {
        client: &alpha,
        sandbox: sandbox(SANDBOX),
        owner: "owner-1",
    };
    let (renewed, calls) = evalsha_for(&url, &key, set.renew(&member, TIMING)).await?;
    assert_sent(
        &calls,
        &evalsha(
            &key,
            &["renew", "alpha", SANDBOX, "owner-1", "1.500", "60.000"],
        ),
    );
    assert!(!renewed?, "no member to renew");
    Ok(())
}

#[tokio::test]
async fn release_sends_the_member() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let member = Member {
        client: &alpha,
        sandbox: sandbox(SANDBOX),
        owner: "owner-1",
    };
    let (released, calls) = evalsha_for(&url, &key, set.release(&member)).await?;
    assert_sent(
        &calls,
        &evalsha(&key, &["release", "alpha", SANDBOX, "owner-1"]),
    );
    released?;
    Ok(())
}

#[tokio::test]
async fn swap_sends_both_sandboxes() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let member = Member {
        client: &alpha,
        sandbox: sandbox(SANDBOX),
        owner: "owner-1",
    };
    let (moved, calls) =
        evalsha_for(&url, &key, set.swap(&member, sandbox(ADOPTED), TIMING)).await?;
    assert_sent(
        &calls,
        &evalsha(
            &key,
            &[
                "swap", "alpha", SANDBOX, ADOPTED, "owner-1", "1.500", "60.000",
            ],
        ),
    );
    assert!(!moved?, "no member to move");
    Ok(())
}

/// `owners` sends the sandbox, and `forget` sends back exactly the entries
/// it returned, for the same sandbox.
#[tokio::test]
async fn owners_and_forget_send_the_snapshot() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    for owner in ["owner-1", "owner-2"] {
        let member = Member {
            client: &alpha,
            sandbox: sandbox(SANDBOX),
            owner,
        };
        let read = set.read(&ids).await?;
        set.reserve(&ids, &read, &member, 1, 0, TIMING).await?;
    }

    let (owners, calls) = evalsha_for(&url, &key, set.owners(sandbox(SANDBOX))).await?;
    assert_sent(&calls, &evalsha(&key, &["owners", SANDBOX]));
    let owners = owners?;
    assert_eq!(owners.sandbox, sandbox(SANDBOX));
    assert_eq!(owners.owners, ["alpha|owner-1", "alpha|owner-2"]);

    let (forgotten, calls) = evalsha_for(&url, &key, set.forget(owners)).await?;
    assert_sent(
        &calls,
        &evalsha(&key, &["forget", SANDBOX, "alpha|owner-1,alpha|owner-2"]),
    );
    forgotten?;
    assert!(set.owners(sandbox(SANDBOX)).await?.owners.is_empty());

    // An empty snapshot forgets nothing, so it sends nothing.
    let empty = PendingOwners {
        sandbox: sandbox(SANDBOX),
        owners: Vec::new(),
    };
    let (forgotten, calls) = evalsha_for(&url, &key, set.forget(empty)).await?;
    assert_eq!(calls, Vec::<Vec<String>>::new());
    forgotten?;
    Ok(())
}

/// Each verb's answer for the state that produces it: all five reserve
/// verdicts, renew and swap on a live and on a gone member, and release,
/// owners and forget, through the trait a reservation holds where it has
/// one.
#[tokio::test]
async fn each_verb_answers_for_its_state() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, _key) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let (first, second) = (SandboxId::new(), SandboxId::new());

    let empty_read = set.read(&ids).await?;
    assert!(empty_read.members.is_empty());
    let verdict = set
        .reserve(&ids, &empty_read, &member(first, "a"), 1, 0, TIMING)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Admitted, "under the cap");
    let verdict = set
        .reserve(&ids, &empty_read, &member(first, "b"), 1, 0, TIMING)
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Renewed,
        "its own sandbox is pending"
    );
    let verdict = set
        .reserve(&ids, &empty_read, &member(second, "c"), 1, 0, TIMING)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Retry, "the read missed `first`");
    let read = set.read(&ids).await?;
    assert_eq!(read.members, HashSet::from([first]));
    let verdict = set
        .reserve(&ids, &read, &member(second, "c"), 1, 0, TIMING)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Refused, "at the cap");
    let verdict = set
        .reserve(&ids, &read, &member(second, "c"), 2, 1, TIMING)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Refused, "a visible sandbox counts");
    let old = PendingRead {
        cutoff: "1.000000".into(),
        members: HashSet::new(),
    };
    let verdict = set
        .reserve(&ids, &old, &member(second, "c"), 9, 0, TIMING)
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Stale,
        "a read older than the grace"
    );

    let held: &dyn PendingMembers = &set;
    assert!(held.renew(&member(first, "a"), TIMING).await?, "renewed");
    assert!(
        held.swap(&member(first, "b"), second, TIMING).await?,
        "moved to `second`"
    );
    assert!(
        !held.swap(&member(first, "b"), second, TIMING).await?,
        "`b` no longer holds `first`"
    );
    assert!(
        !held.renew(&member(first, "b"), TIMING).await?,
        "nor renews it"
    );
    assert_eq!(set.owners(first).await?.owners, ["alpha|a"]);
    assert_eq!(set.owners(second).await?.owners, ["alpha|b"]);
    held.release(&member(second, "b")).await?;
    assert!(set.owners(second).await?.owners.is_empty(), "released");

    // A forget removes only what its snapshot named: an entry added after
    // the snapshot stays.
    let snapshot = set.owners(first).await?;
    let read = set.read(&ids).await?;
    let verdict = set
        .reserve(&ids, &read, &member(first, "d"), 1, 0, TIMING)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Renewed);
    set.forget(snapshot).await?;
    assert_eq!(set.owners(first).await?.owners, ["alpha|d"]);
    Ok(())
}

/// A lapsed member's slot may go to a sibling, so nothing revives it without
/// a cap check: not its renewal, a warm-hit swap, or a reserve with a read
/// taken while it was live.
#[tokio::test]
async fn a_lapsed_member_is_never_revived_past_the_cap() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let set = LivePendingSet::from_url(&url)?.isolated(&unique());
    let short = PendingTiming {
        ttl: Duration::from_secs(1),
        grace: Duration::from_secs(60),
    };
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let lapsing = SandboxId::new();
    let read = set.read(&ids).await?;
    let verdict = set
        .reserve(&ids, &read, &member(lapsing, "first"), 1, 0, short)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Admitted);
    let before_lapse = set.read(&ids).await?;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(
        !set.renew(&member(lapsing, "first"), short).await?,
        "not renewed"
    );
    assert!(
        !set.swap(&member(lapsing, "first"), SandboxId::new(), short)
            .await?,
        "not moved"
    );

    let read = set.read(&ids).await?;
    let verdict = set
        .reserve(
            &ids,
            &read,
            &member(SandboxId::new(), "sibling"),
            1,
            0,
            short,
        )
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Admitted,
        "the lapsed member freed the slot"
    );
    let verdict = set
        .reserve(&ids, &before_lapse, &member(lapsing, "retry"), 1, 0, short)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Retry, "rechecked, not renewed");
    let read = set.read(&ids).await?;
    let verdict = set
        .reserve(&ids, &read, &member(lapsing, "retry"), 1, 0, short)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Refused);
    Ok(())
}
