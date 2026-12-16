//! Golden fixture for the template delete operation payload.
//!
//! The file under `fixtures/` holds the payload admission writes into the
//! `jsonb` column `public_operations.payload_json`; the executor of another
//! release reads it during a deploy or rollback. It compares as a JSON value,
//! because `jsonb` keeps no key order. A mismatch means the stored format
//! changed: do not regenerate the file. Keep the old fixture decoding, and add
//! the new form beside it with a mixed-version plan.

use pplx_space_test_env::TestResult;

use super::*;

#[test]
fn delete_template_payload_fixture_decodes_and_re_encodes() -> TestResult {
    const FIXTURE: &str = include_str!("fixtures/delete-template.json");
    let admitted = DeleteTemplateOperationPayload::new("seed".parse()?);

    let stored: serde_json::Value = serde_json::from_str(FIXTURE)?;
    let decoded: DeleteTemplateOperationPayload = serde_json::from_value(stored.clone())?;
    let DeleteTemplateOperationPayload { template } = &decoded;
    assert_eq!(template, "seed");
    assert_eq!(serde_json::to_value(&decoded)?, stored);
    // Admission writes the same value.
    assert_eq!(admitted.into_json(), stored);
    Ok(())
}
