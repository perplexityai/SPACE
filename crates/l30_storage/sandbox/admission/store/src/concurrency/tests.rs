use super::*;

#[test]
fn redis_key_is_namespaced_and_distinguishes_unspecified() {
    assert_eq!(
        slot_key(ConcurrencyBucket::Client("foreground_client")).as_str(),
        "space:api:client_concurrency:v1:client:foreground_client"
    );
    assert_eq!(
        slot_key(ConcurrencyBucket::Unspecified).as_str(),
        "space:api:client_concurrency:v1:unspecified"
    );
    // Even a client literally named like the shared sentinel keys under
    // `:client:`, so it can't collide with the shared bucket.
    for adversarial in ["unspecified", "__unspecified__"] {
        assert_ne!(
            slot_key(ConcurrencyBucket::Client(adversarial)),
            slot_key(ConcurrencyBucket::Unspecified),
            "client id {adversarial:?} must not share the shared-bucket key"
        );
    }
}
