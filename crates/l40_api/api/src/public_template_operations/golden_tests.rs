//! Golden fixture for the template delete operation payload.
//!
//! The file under `fixtures/` holds the bytes a released binary writes into
//! `public_operations.payload_json`; the executor of another release reads
//! them during a deploy or rollback. A failure means the stored format
//! changed: do not regenerate the file. Keep the old fixture decoding, and add
//! the new form beside it with a mixed-version plan.

use pplx_space_test_env::TestResult;

use super::*;

#[test]
fn delete_template_payload_fixture_decodes_and_re_encodes() -> TestResult {
    const FIXTURE: &str = include_str!("fixtures/delete-template.json");
    let admitted = DeleteTemplateOperationPayload::new("seed".parse()?);

    let decoded: DeleteTemplateOperationPayload = serde_json::from_str(FIXTURE)?;
    let DeleteTemplateOperationPayload { template } = &decoded;
    assert_eq!(template, "seed");
    assert_eq!(serde_json::to_string_pretty(&decoded)? + "\n", FIXTURE);
    // Admission writes the same bytes.
    assert_eq!(serde_json::to_string_pretty(&admitted)? + "\n", FIXTURE);
    Ok(())
}
