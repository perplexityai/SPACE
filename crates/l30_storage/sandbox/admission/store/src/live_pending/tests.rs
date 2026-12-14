use std::collections::HashSet;
use std::future::Future;
use std::str::FromStr as _;
use std::time::Duration;

use futures_util::StreamExt as _;
use pplx_space_accounts::ClientId;
use pplx_space_db_test_fixtures::try_redis_url;
use pplx_space_sandbox_admission_model::CountedIds;
use pplx_space_sandbox_admission_model::pending::{Member, PendingMembers, PendingTiming};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;

use super::*;

// The pins compare the script's hash and each verb's whole command with
// literals, byte for byte. They are strict on purpose, to prove the move from
// api is wire-identical; a later change to the script or its arguments may
// relax them.

/// The SHA1 of `live_pending.lua`. Every `EVALSHA` names it, and a Redis
/// caches the script under it, so a changed script would cost each server a
/// `NOSCRIPT` reload at rollout and leave old and new replicas on different
/// scripts.
const SCRIPT_SHA1: &str = "b523ecc8ae9fdf573c3859b4ca490c8e1dd17ea8";

/// The key every production call sends, spelled out rather than read from
/// the constant it pins.
const PRODUCTION_KEY: &str = "{space:live_pending}";

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const ADOPTED: &str = "019d84bd-280d-7331-99c6-b63377f3a3a3";

/// The pins' timing: a TTL with a fraction shows the `{:.3}` form.
const TIMING: PendingTiming = PendingTiming {
    ttl: Duration::from_millis(1500),
    grace: Duration::from_secs(60),
};

/// For tests that need their members live throughout: no step of theirs
/// waits for a lapse, so a stalled runner must not cause one.
const LONG: PendingTiming = PendingTiming {
    ttl: Duration::from_secs(30),
    grace: Duration::from_secs(60),
};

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
/// after `run` ends the capture, and a stream that ends before the marker is
/// an error rather than a partial capture. Other tests' calls carry other
/// keys.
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
    let mut ended = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next().await {
            let words = monitor_words(&line);
            if words.first().map(String::as_str) == Some("ECHO") && words.get(1) == Some(&marker) {
                ended = true;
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
    if !ended {
        return Err("the MONITOR stream ended before the capture's end marker".into());
    }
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
        memory_mib: HashMap::new(),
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

/// `reserve` sends back, as its `ARGV[4]`, the cutoff its read returned,
/// which is the server's string as the script wrote it (`%.6f`).
#[tokio::test]
async fn reserve_sends_back_the_cutoff_its_read_returned() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = Member {
        client: &alpha,
        sandbox: sandbox(SANDBOX),
        owner: "owner-1",
    };
    let (sent, calls) = evalsha_for(&url, &key, async {
        let read = set.read(&ids).await?;
        let verdict = set.reserve(&ids, &read, &member, 1, 0, LONG).await?;
        Ok::<_, AdmissionStoreError>((read, verdict))
    })
    .await?;
    let (read, verdict) = sent?;
    assert_eq!(verdict, ReserveVerdict::Admitted);
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    assert!(
        read.cutoff
            .split_once('.')
            .is_some_and(|(whole, micros)| digits(whole) && digits(micros) && micros.len() == 6),
        "kept as the script wrote it: {:?}",
        read.cutoff
    );
    let reserves: Vec<_> = calls
        .iter()
        .filter(|call| call.get(4).map(String::as_str) == Some("reserve"))
        .collect();
    assert!(!reserves.is_empty(), "no reserve was sent: {calls:?}");
    for call in reserves {
        assert_eq!(call.get(7), Some(&read.cutoff), "{call:?}");
    }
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
    let (renewed, calls) = evalsha_for(&url, &key, set.renew_in_redis(&member, TIMING)).await?;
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
    let (released, calls) = evalsha_for(&url, &key, set.release_in_redis(&member)).await?;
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
    let (moved, calls) = evalsha_for(
        &url,
        &key,
        set.swap_in_redis(&member, sandbox(ADOPTED), TIMING),
    )
    .await?;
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
        set.reserve(&ids, &read, &member, 1, 0, LONG).await?;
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
        .reserve(&ids, &empty_read, &member(first, "a"), 1, 0, LONG)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Admitted, "under the cap");
    let verdict = set
        .reserve(&ids, &empty_read, &member(first, "b"), 1, 0, LONG)
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Renewed,
        "its own sandbox is pending"
    );
    let verdict = set
        .reserve(&ids, &empty_read, &member(second, "c"), 1, 0, LONG)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Retry, "the read missed `first`");
    let read = set.read(&ids).await?;
    assert_eq!(read.members, HashSet::from([first]));
    let verdict = set
        .reserve(&ids, &read, &member(second, "c"), 1, 0, LONG)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Refused, "at the cap");
    let verdict = set
        .reserve(&ids, &read, &member(second, "c"), 2, 1, LONG)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Refused, "a visible sandbox counts");
    let old = PendingRead {
        cutoff: "1.000000".into(),
        members: HashSet::new(),
        memory_mib: HashMap::new(),
    };
    let verdict = set
        .reserve(&ids, &old, &member(second, "c"), 9, 0, LONG)
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Stale,
        "a read older than the grace"
    );

    let held: &dyn PendingMembers = &set;
    assert!(held.renew(&member(first, "a"), LONG).await?, "renewed");
    assert!(
        held.swap(&member(first, "b"), second, LONG).await?,
        "moved to `second`"
    );
    assert!(
        !held.swap(&member(first, "b"), second, LONG).await?,
        "`b` no longer holds `first`"
    );
    assert!(
        !held.renew(&member(first, "b"), LONG).await?,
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
        .reserve(&ids, &read, &member(first, "d"), 1, 0, LONG)
        .await?;
    assert_eq!(verdict, ReserveVerdict::Renewed);
    set.forget(snapshot).await?;
    assert_eq!(set.owners(first).await?.owners, ["alpha|d"]);

    // `reserve` sends back every member the read returned: with two held
    // under a cap of 2, a third on a fresh read is refused, not retried.
    let beta = id("beta");
    let beta_ids = CountedIds::Exactly(vec![beta.clone()]);
    let held_by_beta = |sandbox, owner| Member {
        client: &beta,
        sandbox,
        owner,
    };
    let (one, two) = (SandboxId::new(), SandboxId::new());
    for (sandbox, owner) in [(one, "e"), (two, "f")] {
        let read = set.read(&beta_ids).await?;
        let verdict = set
            .reserve(&beta_ids, &read, &held_by_beta(sandbox, owner), 2, 0, LONG)
            .await?;
        assert_eq!(verdict, ReserveVerdict::Admitted, "under the cap of 2");
    }
    let read = set.read(&beta_ids).await?;
    assert_eq!(read.members(), &HashSet::from([one, two]));
    let verdict = set
        .reserve(
            &beta_ids,
            &read,
            &held_by_beta(SandboxId::new(), "g"),
            2,
            0,
            LONG,
        )
        .await?;
    assert_eq!(
        verdict,
        ReserveVerdict::Refused,
        "both counted from the read"
    );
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
        !set.renew_in_redis(&member(lapsing, "first"), short).await?,
        "not renewed"
    );
    assert!(
        !set.swap_in_redis(&member(lapsing, "first"), SandboxId::new(), short)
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

/// Mixed-version Redis safety:
/// 1) A pending entry written without a `:memory` hash field (as an older
///    replica does) is counted at `fallback_memory_mib` by a newer replica.
/// 2) A leftover `:memory` hash field whose member was removed from the
///    pending sorted set (as when an older replica drops an entry a newer
///    replica wrote) is ignored by both `read_with_memory` and
///    `reserve_with_memory`.
#[tokio::test]
async fn mixed_version_legacy_entry_uses_fallback_and_stale_memory_hash_is_ignored() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner: &'static str| Member {
        client: &alpha,
        sandbox,
        owner,
    };

    // Simulate an older replica writing a pending entry (count-only reserve
    // writes no `:memory` hash entry).
    let legacy = SandboxId::new();
    let read = set.read(&ids).await?;
    assert_eq!(
        set.reserve(&ids, &read, &member(legacy, "old"), 10, 0, LONG)
            .await?,
        ReserveVerdict::Admitted
    );

    // Simulate a leftover `:memory` hash field from a sandbox that an older
    // replica already removed from `members` without `HDEL`ing `:memory`.
    let orphan = SandboxId::new();
    let mut conn = redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let _: () = redis::cmd("HSET")
        .arg(format!("{key}:memory"))
        .arg(orphan.to_string())
        .arg(8192u64)
        .query_async(&mut conn)
        .await?;

    // `read_with_memory` returns only the live member (no `:memory` entry yet)
    // and ignores the orphaned hash field.
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(read.members(), &HashSet::from([legacy]));
    assert_eq!(read.memory_mib(&legacy), None);
    assert_eq!(read.memory_mib(&orphan), None);

    // At 1024 (legacy fallback) + 1024 (incoming) == 2048 cap -> admitted.
    let at_cap = SandboxId::new();
    let check_fit = MemoryCapCheck {
        cap_mib: 2048,
        visible_mib: 0,
        incoming_mib: 1024,
        fallback_mib: 1024,
        scope: None,
    };
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(at_cap, "new-1"),
            None,
            0,
            Some(check_fit),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // One more 512 MiB sandbox would reach 2560 > 2048 -> refused by memory cap.
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(read.memory_mib(&at_cap), Some(1024));
    let check_over = MemoryCapCheck {
        cap_mib: 2048,
        visible_mib: 0,
        incoming_mib: 512,
        fallback_mib: 1024,
        scope: None,
    };
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(SandboxId::new(), "new-2"),
            None,
            0,
            Some(check_over),
            LONG,
        )
        .await?,
        ReserveVerdict::RefusedMemory
    );
    Ok(())
}

/// Mixed-version rolling upgrade: an older replica removes a weighted pending
/// reservation without clearing `:memory`, then later re-reserves the same
/// sandbox ID with a new owner token. A weighted replica must ignore the stale
/// weight from the previous owner and use `fallback_mib` instead.
#[tokio::test]
async fn stale_memory_field_is_ignored_when_id_becomes_pending_again() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, key) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner: &'static str| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let reused = SandboxId::new();

    // New replica reserves `reused` at 4096 MiB under owner "old-weighted".
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(reused, "old-weighted"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 8192,
                visible_mib: 0,
                incoming_mib: 4096,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(read.memory_mib(&reused), Some(4096));

    // Simulate an older replica removing the member without clearing `:memory`,
    // then later re-reserving the same sandbox ID under a new owner without
    // writing `:memory`.
    let mut conn = redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let _: () = redis::cmd("ZREM")
        .arg(format!("{key}:members:alpha"))
        .arg(format!("{reused}|old-weighted"))
        .query_async(&mut conn)
        .await?;
    let read = set.read(&ids).await?;
    assert_eq!(
        set.reserve(
            &ids,
            &read,
            &member(reused, "legacy-re-reserve"),
            10,
            0,
            LONG
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // Weighted replica ignores the stale 4096|old-weighted field:
    // read_with_memory reports None, and reserve charges fallback_mib (1024),
    // admitting a 2048 MiB sibling under a 3072 MiB cap (1024 + 2048 == 3072).
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(read.members(), &HashSet::from([reused]));
    assert_eq!(read.memory_mib(&reused), None);
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(SandboxId::new(), "sibling"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 3072,
                visible_mib: 0,
                incoming_mib: 2048,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );
    Ok(())
}

/// Two concurrent reservations for the same sandbox each keep their own
/// `:memory` weight under `sandbox|owner`: releasing the second owner must not
/// drop or invalidate the first owner's weight.
#[tokio::test]
async fn releasing_second_owner_keeps_first_owners_memory_weight() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, _) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner: &'static str| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let shared = SandboxId::new();

    // First owner reserves `shared` at 4096 MiB.
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-1"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 6144,
                visible_mib: 0,
                incoming_mib: 4096,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // Second owner joins the same sandbox at 4096 MiB (renewed).
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-2"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 6144,
                visible_mib: 0,
                incoming_mib: 4096,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Renewed
    );

    // Release the second owner; the first owner's 4096 MiB weight must remain.
    set.release_in_redis(&member(shared, "owner-2")).await?;
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(read.memory_mib(&shared), Some(4096));

    // A 3072 MiB sibling must be refused under a 6144 MiB cap (4096 + 3072 > 6144);
    // falling back to 1024 MiB would have wrongly admitted it (1024 + 3072 <= 6144).
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(SandboxId::new(), "sibling"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 6144,
                visible_mib: 0,
                incoming_mib: 3072,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::RefusedMemory
    );
    Ok(())
}

/// When count and memory resolve to different scopes, each scope must be
/// evaluated at its own read cutoff so a reservation expiring between the count
/// read and the memory read is not re-included in `mem_pending` and does not
/// trigger a spurious `Retry`.
#[tokio::test]
async fn separate_memory_scope_uses_its_own_cutoff() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, _) = isolated(&url)?;
    let alpha = id("alpha");
    let count_ids = CountedIds::AllExcept(vec![id("listed")]);
    let mem_ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner: &'static str| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let timing = PendingTiming {
        ttl: Duration::from_secs(10),
        grace: Duration::from_secs(60),
    };

    // Reserve a 3072 MiB pending entry for `alpha` expiring around `now + 10s`.
    let expiring = SandboxId::new();
    let initial = set.read_with_memory(&mem_ids).await?;
    let base_secs: f64 = initial.cutoff.parse()?;
    assert_eq!(
        set.reserve_with_memory(
            &mem_ids,
            &initial,
            &member(expiring, "expiring-owner"),
            None,
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 3072,
                fallback_mib: 1024,
                scope: None,
            }),
            timing,
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // Count read cutoff is BEFORE `expiring`'s expiry (so `expiring` is live
    // there), while the separate memory read cutoff is AFTER `expiring`'s
    // expiry (so `expiring` is absent from `mem_read.members`). Both cutoffs
    // are within `grace`.
    let count_read = PendingRead {
        cutoff: format!("{:.6}", base_secs - 5.0),
        members: HashSet::from([expiring]),
        memory_mib: HashMap::new(),
    };
    let mem_read = PendingRead {
        cutoff: format!("{:.6}", base_secs + 15.0),
        members: HashSet::new(),
        memory_mib: HashMap::new(),
    };

    // With separate cutoffs, `mem_pending` uses `mem_read.cutoff` and does not
    // resurrect `expiring`, so 2048 visible + 2048 incoming == 4096 admits.
    // Reusing `count_read.cutoff` for the memory scope would resurrect `expiring`
    // and return `Retry`.
    assert_eq!(
        set.reserve_with_memory(
            &count_ids,
            &count_read,
            &member(SandboxId::new(), "incoming"),
            Some(5),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 2048,
                incoming_mib: 2048,
                fallback_mib: 1024,
                scope: Some(MemoryCapScope {
                    ids: &mem_ids,
                    read: &mem_read,
                }),
            }),
            timing,
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // A stale memory cutoff must still be rejected even when the count cutoff
    // is fresh.
    let stale_mem_read = PendingRead {
        cutoff: "1.000000".into(),
        members: HashSet::new(),
        memory_mib: HashMap::new(),
    };
    let fresh_count_read = set.read(&count_ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &count_ids,
            &fresh_count_read,
            &member(SandboxId::new(), "stale-check"),
            Some(5),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 1024,
                fallback_mib: 1024,
                scope: Some(MemoryCapScope {
                    ids: &mem_ids,
                    read: &stale_mem_read,
                }),
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Stale
    );
    Ok(())
}

/// Joining a sandbox that already holds a live pending entry must still enforce
/// the memory cap when the joining owner raises the sandbox's weight, without
/// writing the refused owner; joining at the same or lower weight still fast-paths.
#[tokio::test]
async fn joining_sandbox_with_higher_memory_enforces_memory_cap() -> TestResult {
    let Some((_node, url)) = try_redis_url().await? else {
        return Ok(());
    };
    let (set, _) = isolated(&url)?;
    let alpha = id("alpha");
    let ids = CountedIds::Exactly(vec![alpha.clone()]);
    let member = |sandbox, owner: &'static str| Member {
        client: &alpha,
        sandbox,
        owner,
    };
    let shared = SandboxId::new();
    let other = SandboxId::new();

    // Reserve `shared` at 1024 MiB and `other` at 2048 MiB under a 4096 MiB cap.
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-1"),
            Some(2),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 1024,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(other, "other-1"),
            Some(2),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 2048,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Admitted
    );

    // Joining `shared` with 3072 MiB would push total to 2048 + 3072 = 5120 > 4096:
    // must refuse and leave `shared` at 1024 MiB without adding `owner-over`.
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-over"),
            Some(2),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 3072,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::RefusedMemory
    );
    assert_eq!(
        set.read_with_memory(&ids).await?.memory_mib(&shared),
        Some(1024)
    );
    assert_eq!(set.owners(shared).await?.owners, ["alpha|owner-1"]);

    // Joining `shared` with 2048 MiB fits (2048 + 2048 == 4096) even though the
    // count cap of 2 is already full (joining does not add a third sandbox).
    let read = set.read_with_memory(&ids).await?;
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-fit"),
            Some(2),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 2048,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Renewed
    );
    assert_eq!(
        set.read_with_memory(&ids).await?.memory_mib(&shared),
        Some(2048)
    );

    // Joining at the same or lower weight still renews immediately.
    assert_eq!(
        set.reserve_with_memory(
            &ids,
            &read,
            &member(shared, "owner-lower"),
            Some(2),
            0,
            Some(MemoryCapCheck {
                cap_mib: 4096,
                visible_mib: 0,
                incoming_mib: 1024,
                fallback_mib: 1024,
                scope: None,
            }),
            LONG,
        )
        .await?,
        ReserveVerdict::Renewed
    );
    Ok(())
}
