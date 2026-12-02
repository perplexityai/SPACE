//! Golden fixture for the reservation record a response-only idempotency key
//! stores in its `response_json`.
//!
//! A request reserves the key in one release and may complete it, or replay
//! it, in another, so each release must read the records the other writes.
//! `response_json` is `jsonb`, which keeps no key order, so the records
//! compare as JSON values. A mismatch means the stored format changed: do not
//! regenerate the file. Keep the old fixture decoding, and add the new form
//! beside it with a mixed-version plan.

use pplx_space_test_env::TestResult;

use super::*;

#[test]
fn stored_reservation_fixture_decodes_and_re_encodes() -> TestResult {
    const FIXTURE: &str = include_str!("../fixtures/stored-reservations.json");
    let expected = [
        StoredReservation::RESERVED,
        StoredReservation::Pending {
            known: Some(serde_json::json!({"job_id": "job-1"})),
        },
        StoredReservation::Completed {
            response: serde_json::json!({"accepted": true, "id": "build-1"}),
        },
    ];

    let stored: serde_json::Value = serde_json::from_str(FIXTURE)?;
    let decoded: Vec<StoredReservation> = serde_json::from_value(stored.clone())?;
    assert_eq!(decoded, expected);
    assert_eq!(serde_json::to_value(&decoded)?, stored);
    Ok(())
}
