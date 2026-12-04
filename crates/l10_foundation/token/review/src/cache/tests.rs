use std::time::Duration;

use super::*;

/// Stands in for a reviewer's verdict, which the cache only stores and clones.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Verdict {
    Accepted { username: String },
    Rejected { reason: &'static str },
}

fn cache_key(token: &str, audience: &str) -> TokenCacheKey {
    TokenCacheKey::new(token, audience)
}

fn accepted(username: &str) -> Verdict {
    Verdict::Accepted {
        username: username.to_string(),
    }
}

fn accepted_cache_entry(username: &str, expires_at: Instant) -> CachedTokenReview<Verdict> {
    CachedTokenReview {
        result: accepted(username),
        expires_at,
    }
}

#[test]
fn prune_token_review_cache_removes_expired_entries() {
    let now = Instant::now();
    let expired = cache_key("expired", "audience");
    let active = cache_key("active", "audience");
    let mut cache = HashMap::from([
        (
            expired.clone(),
            accepted_cache_entry("expired-sa", now - Duration::from_secs(1)),
        ),
        (
            active.clone(),
            accepted_cache_entry("active-sa", now + Duration::from_secs(30)),
        ),
    ]);

    prune_token_review_cache(&mut cache, now, 10);

    assert!(!cache.contains_key(&expired));
    assert!(cache.contains_key(&active));
}

#[test]
fn prune_token_review_cache_clears_when_capacity_is_zero() {
    let now = Instant::now();
    let mut cache = HashMap::from([(
        cache_key("active", "audience"),
        accepted_cache_entry("active-sa", now + Duration::from_secs(30)),
    )]);

    prune_token_review_cache(&mut cache, now, 0);

    assert!(cache.is_empty());
}

#[test]
fn verdict_is_keyed_by_token_and_audience() {
    let now = Instant::now();
    let cache = TokenReviewCache::new(10);
    cache.insert(
        cache_key("token", "audience"),
        accepted("token-sa"),
        now + Duration::from_secs(30),
        now,
    );

    assert_eq!(
        cache.lookup(&cache_key("token", "audience"), now),
        Lookup::Live(accepted("token-sa"))
    );
    assert_eq!(
        cache.lookup(&cache_key("token", "other-audience"), now),
        Lookup::Absent
    );
    assert_eq!(
        cache.lookup(&cache_key("other-token", "audience"), now),
        Lookup::Absent
    );
}

#[test]
fn insert_token_review_caches_negative_result() {
    let now = Instant::now();
    let key = cache_key("bad", "audience");
    let cache = TokenReviewCache::new(10);

    let evicted_capacity = cache.insert(
        key.clone(),
        Verdict::Rejected { reason: "rejected" },
        now + Duration::from_secs(2),
        now,
    );

    assert!(!evicted_capacity);
    assert_eq!(
        cache.lookup(&key, now),
        Lookup::Live(Verdict::Rejected { reason: "rejected" })
    );
}

#[test]
fn insert_token_review_evicts_earliest_expiring_entry_at_capacity() {
    let now = Instant::now();
    let earliest = cache_key("first", "audience");
    let later = cache_key("second", "audience");
    let inserted = cache_key("third", "audience");
    let cache = TokenReviewCache::new(2);
    assert!(!cache.insert(
        earliest.clone(),
        accepted("first-sa"),
        now + Duration::from_secs(5),
        now,
    ));
    assert!(!cache.insert(
        later.clone(),
        accepted("second-sa"),
        now + Duration::from_secs(30),
        now,
    ));

    let evicted_capacity = cache.insert(
        inserted.clone(),
        accepted("third-sa"),
        now + Duration::from_secs(20),
        now,
    );

    assert!(evicted_capacity);
    assert_eq!(cache.lookup(&earliest, now), Lookup::Absent);
    assert_eq!(
        cache.lookup(&later, now),
        Lookup::Live(accepted("second-sa"))
    );
    assert_eq!(
        cache.lookup(&inserted, now),
        Lookup::Live(accepted("third-sa"))
    );
}

#[test]
fn insert_at_zero_capacity_keeps_nothing() {
    let now = Instant::now();
    let key = cache_key("token", "audience");
    let cache = TokenReviewCache::new(0);

    let evicted_capacity = cache.insert(
        key.clone(),
        accepted("token-sa"),
        now + Duration::from_secs(30),
        now,
    );

    assert!(!evicted_capacity);
    assert_eq!(cache.lookup(&key, now), Lookup::Absent);
}

#[test]
fn lookup_answers_live_expired_then_absent() {
    let now = Instant::now();
    let live = cache_key("live", "audience");
    let expired = cache_key("expired", "audience");
    let cache = TokenReviewCache::new(10);
    cache.insert(
        live.clone(),
        accepted("live-sa"),
        now + Duration::from_secs(30),
        now,
    );
    cache.insert(expired.clone(), accepted("expired-sa"), now, now);

    assert_eq!(cache.lookup(&live, now), Lookup::Live(accepted("live-sa")));
    assert_eq!(cache.lookup(&expired, now), Lookup::Expired);
    // The expired verdict is gone after the lookup that found it.
    assert_eq!(cache.lookup(&expired, now), Lookup::Absent);
    assert_eq!(
        cache.lookup(&cache_key("unknown", "audience"), now),
        Lookup::Absent
    );
}

#[tokio::test]
async fn in_flight_claim_drop_wakes_waiters() {
    let cache = TokenReviewCache::<Verdict>::new(2);
    let key = cache_key("token", "audience");
    let claim = match cache.join_in_flight_or_claim(&key) {
        InFlightState::Claimed(claim) => claim,
        InFlightState::Waiting(_) => panic!("first caller should claim in-flight work"),
    };
    let waiter = match cache.join_in_flight_or_claim(&key) {
        InFlightState::Waiting(waiter) => waiter,
        InFlightState::Claimed(_) => panic!("second caller should wait"),
    };

    drop(claim);

    waiter.await.unwrap();
    assert!(matches!(
        cache.join_in_flight_or_claim(&key),
        InFlightState::Claimed(_)
    ));
}

#[tokio::test]
async fn in_flight_claim_drop_on_panic_allows_next_claim() {
    let cache = Arc::new(TokenReviewCache::<Verdict>::new(2));
    let key = cache_key("token", "audience");
    let task = {
        let cache = Arc::clone(&cache);
        let key = key.clone();
        tokio::spawn(async move {
            match cache.join_in_flight_or_claim(&key) {
                InFlightState::Claimed(_claim) => panic!("leader panicked"),
                InFlightState::Waiting(_) => panic!("first caller should claim in-flight work"),
            }
        })
    };

    assert!(task.await.unwrap_err().is_panic());
    assert!(matches!(
        cache.join_in_flight_or_claim(&key),
        InFlightState::Claimed(_)
    ));
}
