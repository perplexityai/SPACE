use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use pplx_space_accounts::ClientId;
use pplx_space_feature_flags::FeatureFlagClient;
use sqlx::postgres::PgPoolOptions;

use super::*;

fn id(value: &str) -> ClientId {
    ClientId::parse(value).expect("valid id")
}

fn cap(value: u64) -> Option<NonZeroU64> {
    NonZeroU64::new(value)
}

fn config(per_client: Option<NonZeroU64>, unknown: Option<NonZeroU64>) -> ClientLiveCapConfig {
    ClientLiveCapConfig {
        per_client,
        unknown,
        per_client_memory_mib: None,
        unknown_memory_mib: None,
        known_clients: BTreeSet::from(["alpha".to_string()]),
        concurrency_overrides_active: true,
        redis_url: None,
    }
}

fn lazy_pool() -> sqlx::PgPool {
    // Counting never touches Postgres; a lazy pool keeps these Docker-free
    // apart from Redis.
    PgPoolOptions::new()
        .connect_lazy("postgres://unused@localhost/unused")
        .expect("lazy pool builds without connecting")
}

fn flag(json: serde_json::Value) -> QuotasFlag {
    QuotasFlag::parse(&json)
}

/// A listed id is its own key; everything else but `native` resolves to
/// `unknown`, which counts every id outside the key set.
#[test]
fn ids_resolve_to_bounded_keys() {
    let config = config(cap(4), cap(2));
    let alpha = resolve(&config, None, &id("alpha")).expect("listed");
    let alpha_count = alpha.count.as_ref().expect("count cap");
    assert_eq!(alpha_count.key, "alpha");
    assert_eq!(alpha_count.ids, CountedIds::Exactly(vec![id("alpha")]));
    assert_eq!(Some(alpha_count.cap), cap(4));
    assert_eq!(alpha.memory, None);
    let gamma = resolve(&config, None, &id("gamma")).expect("unlisted");
    let gamma_count = gamma.count.as_ref().expect("count cap");
    assert_eq!(gamma_count.key, "unknown");
    assert_eq!(gamma_count.ids, CountedIds::AllExcept(vec![id("alpha")]));
    assert_eq!(Some(gamma_count.cap), cap(2));
    assert_eq!(gamma.memory, None);
    assert_eq!(resolve(&config, None, &ClientId::unknown()), Some(gamma));
    assert_eq!(resolve(&config, None, &ClientId::native()), None);
}

/// The quotas flag tunes a cap the environment turned on and lists ids, but
/// never turns a cap on (RFC Decision 2); reserved names can't be listed, and
/// a malformed field drops only itself.
#[test]
fn the_flag_tunes_caps_but_never_turns_one_on() {
    let tuned = flag(serde_json::json!({
        "live": "{\"beta\": 9, \"unknown\": 3, \"native\": 1, \"zeta\": 0}",
        "overrides": { "omega": 5 },
    }));
    let env_both = config(cap(4), cap(2));
    let beta = resolve(&env_both, Some(&tuned), &id("beta"))
        .expect("listed by the flag")
        .count
        .expect("count cap");
    assert_eq!((beta.key.as_str(), beta.cap.get()), ("beta", 9));
    let omega = resolve(&env_both, Some(&tuned), &id("omega"))
        .expect("listed by overrides")
        .count
        .expect("count cap");
    assert_eq!((omega.key.as_str(), omega.cap.get()), ("omega", 4));
    let unknown = resolve(&env_both, Some(&tuned), &id("gamma"))
        .expect("unknown")
        .count
        .expect("count cap");
    assert_eq!(unknown.cap.get(), 3);
    assert_eq!(
        unknown.ids,
        CountedIds::AllExcept(vec![id("alpha"), id("beta"), id("omega")])
    );
    assert_eq!(resolve(&env_both, Some(&tuned), &ClientId::native()), None);
    // A zero entry is ignored: it neither lists its id nor lifts a cap.
    let zeta = resolve(&env_both, Some(&tuned), &id("zeta"))
        .expect("still capped")
        .count
        .expect("count cap");
    assert_eq!((zeta.key.as_str(), zeta.cap.get()), ("unknown", 3));

    let env_off = config(None, None);
    assert_eq!(resolve(&env_off, Some(&tuned), &id("beta")), None);
    assert_eq!(resolve(&env_off, Some(&tuned), &id("gamma")), None);
    // With only `unknown` capped, a `live` entry doesn't list its id, so the
    // id stays under `unknown`'s cap rather than leaving it uncapped.
    let unknown_only = config(None, cap(2));
    let beta_unlisted = resolve(&unknown_only, Some(&tuned), &id("beta"))
        .expect("unknown")
        .count
        .expect("count cap");
    assert_eq!(
        (beta_unlisted.key.as_str(), beta_unlisted.cap.get()),
        ("unknown", 3)
    );

    // Nor does an `overrides` entry.
    let omega_unlisted = resolve(&unknown_only, Some(&tuned), &id("omega"))
        .expect("unknown")
        .count
        .expect("count cap");
    assert_eq!(omega_unlisted.key, "unknown");

    let concurrency_off = ClientLiveCapConfig {
        concurrency_overrides_active: false,
        ..config(cap(4), cap(2))
    };
    assert_eq!(
        resolve(&concurrency_off, Some(&tuned), &id("omega"))
            .and_then(|check| check.count)
            .map(|dim| dim.key),
        Some("unknown".to_string())
    );

    let broken = flag(serde_json::json!({ "live": "not json", "overrides": { "omega": 5 } }));
    assert!(broken.live.is_empty());
    assert!(broken.override_ids.contains("omega"));

    // `overrides` lists ids exactly as the concurrency limiter decodes them:
    // one bad value rejects the whole flag there, so no id is listed here
    // either, and a reserved key never is.
    let bad_override = flag(serde_json::json!({ "overrides": { "acme": 50, "beta": "x" } }));
    assert!(bad_override.override_ids.is_empty());
    let reserved = flag(serde_json::json!({ "overrides": { "acme": 50, "native": 5 } }));
    assert_eq!(reserved.override_ids, BTreeSet::from(["acme".to_string()]));

    // One malformed entry drops only itself, not the rest of the map.
    let one_bad = flag(serde_json::json!({ "live": { "beta": 9, "typo": "5", "neg": -1 } }));
    assert_eq!(one_bad.live, HashMap::from([("beta".to_string(), 9)]));
}

/// A flag that stops resolving keeps its last valid value for
/// `KEY_SET_STALENESS`, so a short provider outage moves no client between
/// keys; past that, the key set is the env allowlist alone.
#[test]
fn the_last_valid_flag_stands_through_a_short_outage() {
    let retention = FlagRetention::default();
    let start = std::time::Instant::now();
    let raw = serde_json::json!({ "live": { "beta": 9 } });
    let listed = flag(raw.clone());
    assert_eq!(retention.get(None, start), None, "nothing resolved yet");
    assert_eq!(retention.get(Some(raw), start), Some(listed.clone()));
    assert_eq!(
        retention.get(None, start + KEY_SET_STALENESS),
        Some(listed),
        "an outage within the bound keeps the key set"
    );
    assert_eq!(
        retention.get(None, start + KEY_SET_STALENESS + Duration::from_secs(1)),
        None,
        "past the bound, the env allowlist alone"
    );
}

/// An unchanged flag value isn't parsed again, but it still counts as
/// resolved, so the outage bound runs from its latest resolve; a changed
/// value replaces the retained parse.
#[test]
fn an_unchanged_flag_refreshes_its_retention_and_a_changed_one_is_reparsed() {
    let retention = FlagRetention::default();
    let start = std::time::Instant::now();
    let raw = serde_json::json!({ "live": { "beta": 9 } });
    let listed = flag(raw.clone());
    retention.get(Some(raw.clone()), start);
    let later = start + KEY_SET_STALENESS;
    assert_eq!(retention.get(Some(raw), later), Some(listed.clone()));
    assert_eq!(
        retention.get(None, later + KEY_SET_STALENESS),
        Some(listed),
        "the bound runs from the latest resolve"
    );
    let changed = serde_json::json!({ "live": { "beta": 3 } });
    assert_eq!(
        retention.get(Some(changed.clone()), later + KEY_SET_STALENESS),
        Some(flag(changed))
    );
}

/// A `cluster_id` rule on the quotas flag sets a live cap in the cluster it
/// names and no other, and a process with no cluster id is never matched.
/// With no rule, every cluster reads what it read before the attribute
/// existed.
#[tokio::test]
async fn a_cluster_id_rule_retunes_only_the_cluster_it_names() {
    use crate::limiter_flags::tests::{cluster, targeting_one_cluster, without_a_rule};

    let cap_in = |flags: &FeatureFlagClient, cluster_id: Option<&str>| {
        let substrate = pplx_space_substrate_direct::DirectSubstrate::new(lazy_pool());
        ClientLiveCap::with_config(substrate, config(cap(10), None), flags.clone())
            .with_flag_cluster_id(cluster_id.map(cluster).as_ref())
            .check_for(&id("alpha"))
            .and_then(|check| check.count)
            .map(|dim| dim.cap)
            .map(NonZeroU64::get)
    };
    let quotas = SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG.key();
    let shared = serde_json::json!({"live": {"alpha": 5}});

    let tight_in_a = targeting_one_cluster(
        quotas,
        "cluster-a",
        serde_json::json!({"live": {"alpha": 2}}),
        Some(shared.clone()),
    );
    assert_eq!(cap_in(&tight_in_a, Some("cluster-a")), Some(2));
    assert_eq!(cap_in(&tight_in_a, Some("cluster-b")), Some(5));
    assert_eq!(cap_in(&tight_in_a, None), Some(5));

    // No rule: each cluster gets the answer the attribute-free read gives.
    for default in [Some(shared), None] {
        let today = match &default {
            Some(value) => FeatureFlagClient::fixed_json([(quotas, value.clone())]),
            None => FeatureFlagClient::fixed_json([("other", serde_json::json!({}))]),
        };
        let expected = cap_in(&today, None);
        let untargeted = without_a_rule(quotas, default.clone());
        for cluster_id in [Some("cluster-a"), Some("cluster-b"), None] {
            assert_eq!(
                cap_in(&untargeted, cluster_id),
                expected,
                "quotas default {default:?} in {cluster_id:?}"
            );
        }
    }
}

/// The optional memory cap follows the same env-gate and per-key flag override
/// rules as the count cap: unset in env means `live_memory_mib` has no effect,
/// zero entries are ignored, and count + memory caps compose cleanly.
#[test]
fn memory_cap_resolves_with_env_gate_and_flag_overrides() {
    let tuned = flag(serde_json::json!({
        "live": { "alpha": 5 },
        "live_memory_mib": "{\"beta\": 8192, \"unknown\": 4096, \"zero\": 0, \"bad\": \"x\"}",
    }));

    // When memory cap env is unset, `live_memory_mib` neither caps nor lists ids.
    let count_only = config(cap(10), cap(2));
    let beta = resolve(&count_only, Some(&tuned), &id("beta")).expect("falls into unknown");
    assert_eq!(beta.count.as_ref().map(|d| d.key.as_str()), Some("unknown"));
    assert_eq!(beta.count.as_ref().map(|d| d.cap), cap(2));
    assert_eq!(beta.memory, None);

    // Memory cap enabled alongside count cap: overrides apply independently per
    // dimension so a `live_memory_mib` entry never changes a client's count
    // bucket or cap.
    let both = ClientLiveCapConfig {
        per_client_memory_mib: cap(16384),
        unknown_memory_mib: cap(2048),
        ..config(cap(10), cap(2))
    };
    let alpha = resolve(&both, Some(&tuned), &id("alpha")).expect("listed in env");
    assert_eq!(alpha.count.as_ref().map(|d| d.cap), cap(5));
    assert_eq!(alpha.memory.as_ref().map(|d| d.cap), cap(16384));

    let beta = resolve(&both, Some(&tuned), &id("beta")).expect("listed by live_memory_mib");
    assert_eq!(beta.count.as_ref().map(|d| d.key.as_str()), Some("unknown"));
    assert_eq!(beta.count.as_ref().map(|d| d.cap), cap(2));
    assert_eq!(beta.memory.as_ref().map(|d| d.key.as_str()), Some("beta"));
    assert_eq!(beta.memory.as_ref().map(|d| d.cap), cap(8192));

    let gamma = resolve(&both, Some(&tuned), &id("gamma")).expect("unknown");
    assert_eq!(
        gamma.count.as_ref().map(|d| d.key.as_str()),
        Some("unknown")
    );
    assert_eq!(gamma.count.as_ref().map(|d| d.cap), cap(2));
    assert_eq!(
        gamma.memory.as_ref().map(|d| d.key.as_str()),
        Some("unknown")
    );
    assert_eq!(gamma.memory.as_ref().map(|d| d.cap), cap(4096));

    // Zero entry in `live_memory_mib` is ignored.
    let zero = resolve(&both, Some(&tuned), &id("zero")).expect("still unknown");
    assert_eq!(zero.count.as_ref().map(|d| d.key.as_str()), Some("unknown"));
    assert_eq!(
        zero.memory.as_ref().map(|d| d.key.as_str()),
        Some("unknown")
    );
    assert_eq!(zero.memory.as_ref().map(|d| d.cap), cap(4096));

    // Memory cap alone (count cap unset) still produces a CapCheck.
    let memory_only = ClientLiveCapConfig {
        per_client_memory_mib: cap(4096),
        unknown_memory_mib: None,
        ..config(None, None)
    };
    let alpha_mem = resolve(&memory_only, Some(&tuned), &id("alpha")).expect("memory capped");
    assert_eq!(alpha_mem.count, None);
    assert_eq!(alpha_mem.memory.as_ref().map(|d| d.cap), cap(4096));
    assert_eq!(resolve(&memory_only, Some(&tuned), &id("gamma")), None);
}

/// Dimension independence: a `live_memory_mib` or concurrency override entry
/// must never remove or weaken an existing `unknown` count cap, and a `live`
/// entry must never remove or weaken an existing `unknown` memory cap.
#[test]
fn count_and_memory_scopes_resolve_independently() {
    let tuned = flag(serde_json::json!({
        "live": { "beta": 5 },
        "live_memory_mib": { "beta": 4096 },
        "overrides": { "omega": 3 },
    }));

    // Unknown count cap 2 + per-client memory cap (no per-client count cap):
    // `beta` (in live_memory_mib) and `omega` (in overrides) keep the shared
    // `unknown` count cap of 2 while getting their own per-client memory cap.
    let unknown_count_per_client_mem = ClientLiveCapConfig {
        per_client: None,
        unknown: cap(2),
        per_client_memory_mib: cap(8192),
        unknown_memory_mib: None,
        known_clients: BTreeSet::new(),
        concurrency_overrides_active: true,
        redis_url: None,
    };
    let beta = resolve(&unknown_count_per_client_mem, Some(&tuned), &id("beta"))
        .expect("beta capped on both dimensions");
    let beta_count = beta.count.as_ref().expect("unknown count cap preserved");
    assert_eq!(beta_count.key, "unknown");
    assert_eq!(beta_count.ids, CountedIds::AllExcept(vec![]));
    assert_eq!(beta_count.cap.get(), 2);
    let beta_mem = beta.memory.as_ref().expect("per-client memory cap");
    assert_eq!(beta_mem.key, "beta");
    assert_eq!(beta_mem.ids, CountedIds::Exactly(vec![id("beta")]));
    assert_eq!(beta_mem.cap.get(), 4096);

    let omega = resolve(&unknown_count_per_client_mem, Some(&tuned), &id("omega"))
        .expect("omega capped on both dimensions");
    assert_eq!(
        omega.count.as_ref().map(|d| (d.key.as_str(), d.cap.get())),
        Some(("unknown", 2))
    );
    assert_eq!(
        omega.memory.as_ref().map(|d| (d.key.as_str(), d.cap.get())),
        Some(("omega", 8192))
    );

    // Reverse: per-client count cap + unknown memory cap (no per-client memory
    // cap): `beta` (in `live`) and `omega` (in `overrides`) keep their own
    // count cap while still being held to the shared `unknown` memory cap.
    let per_client_count_unknown_mem = ClientLiveCapConfig {
        per_client: cap(10),
        unknown: None,
        per_client_memory_mib: None,
        unknown_memory_mib: cap(2048),
        known_clients: BTreeSet::new(),
        concurrency_overrides_active: true,
        redis_url: None,
    };
    let beta_rev = resolve(&per_client_count_unknown_mem, Some(&tuned), &id("beta"))
        .expect("beta capped on both dimensions");
    let beta_rev_count = beta_rev.count.as_ref().expect("per-client count cap");
    assert_eq!(beta_rev_count.key, "beta");
    assert_eq!(beta_rev_count.ids, CountedIds::Exactly(vec![id("beta")]));
    assert_eq!(beta_rev_count.cap.get(), 5);
    let beta_rev_mem = beta_rev
        .memory
        .as_ref()
        .expect("unknown memory cap preserved");
    assert_eq!(beta_rev_mem.key, "unknown");
    assert_eq!(beta_rev_mem.ids, CountedIds::AllExcept(vec![]));
    assert_eq!(beta_rev_mem.cap.get(), 2048);

    let omega_rev = resolve(&per_client_count_unknown_mem, Some(&tuned), &id("omega"))
        .expect("omega capped on both dimensions");
    assert_eq!(
        omega_rev
            .count
            .as_ref()
            .map(|d| (d.key.as_str(), d.cap.get())),
        Some(("omega", 10))
    );
    assert_eq!(
        omega_rev
            .memory
            .as_ref()
            .map(|d| (d.key.as_str(), d.cap.get())),
        Some(("unknown", 2048))
    );
}
