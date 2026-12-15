use std::{collections::HashMap, sync::Mutex};

use super::*;

/// Buckets that hold `tokens` each and never refill, or always fail. A
/// refusal waits one second per missing token at the quota's rate.
#[derive(Default)]
struct FakeBucket {
    tokens: u32,
    fail: bool,
    taken: Mutex<HashMap<String, u32>>,
}

impl FakeBucket {
    fn holding(tokens: u32) -> Self {
        Self {
            tokens,
            ..Self::default()
        }
    }

    fn taken(&self, key: &str) -> u32 {
        self.taken
            .lock()
            .unwrap()
            .get(key)
            .copied()
            .unwrap_or_default()
    }
}

impl TokenBucket for FakeBucket {
    type Error = &'static str;

    async fn take(&self, key: &str, quota: Quota, cost: f64) -> Result<Taken, Self::Error> {
        if self.fail {
            return Err("down");
        }
        let mut taken = self.taken.lock().unwrap();
        let count = taken.entry(key.to_string()).or_default();
        if *count < self.tokens {
            *count += 1;
            Ok(Taken::Admitted)
        } else {
            Ok(Taken::Refused {
                wait: Duration::from_secs_f64(cost / quota.rate),
            })
        }
    }
}

const QUOTA: Quota = Quota {
    rate: 0.5,
    burst: 1.0,
};

#[tokio::test]
async fn every_key_is_charged_in_order() {
    let bucket = FakeBucket::holding(1);
    assert_eq!(
        charge(&bucket, &[("a", QUOTA), ("b", QUOTA)]).await,
        Ok(Taken::Admitted)
    );
    assert_eq!((bucket.taken("a"), bucket.taken("b")), (1, 1));
    // One token short at 0.5 per second is two seconds.
    assert_eq!(
        charge(&bucket, &[("a", QUOTA)]).await,
        Ok(Taken::Refused {
            wait: Duration::from_secs(2)
        })
    );
}

/// A refusal stops the charge, so a key after it keeps its token for
/// another charge.
#[tokio::test]
async fn a_refusal_leaves_later_keys_alone() {
    let bucket = FakeBucket::holding(1);
    assert_eq!(charge(&bucket, &[("a", QUOTA)]).await, Ok(Taken::Admitted));
    assert!(matches!(
        charge(&bucket, &[("a", QUOTA), ("shared", QUOTA)]).await,
        Ok(Taken::Refused { .. })
    ));
    assert_eq!(
        charge(&bucket, &[("b", QUOTA), ("shared", QUOTA)]).await,
        Ok(Taken::Admitted)
    );
}

/// Keys before a refusal keep the tokens they gave.
#[tokio::test]
async fn earlier_keys_keep_their_tokens() {
    let bucket = FakeBucket::holding(1);
    assert_eq!(
        charge(&bucket, &[("shared", QUOTA)]).await,
        Ok(Taken::Admitted)
    );
    assert!(matches!(
        charge(&bucket, &[("a", QUOTA), ("shared", QUOTA)]).await,
        Ok(Taken::Refused { .. })
    ));
    assert_eq!(bucket.taken("a"), 1);
}

#[tokio::test]
async fn a_bucket_error_is_the_callers() {
    let bucket = FakeBucket {
        fail: true,
        ..FakeBucket::default()
    };
    assert_eq!(charge(&bucket, &[("a", QUOTA)]).await, Err("down"));
}

#[tokio::test]
async fn no_charges_admit() {
    let bucket = FakeBucket {
        fail: true,
        ..FakeBucket::default()
    };
    assert_eq!(charge(&bucket, &[]).await, Ok(Taken::Admitted));
}
