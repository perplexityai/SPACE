//! Every registered payload scrub rule has the index its scrub reads.
//!
//! Retention runs `scrub_finished_payload_path` once per rule, and the
//! statement finds a rule's rows through a `public_operations` index keyed on
//! `(kind, (payload_json #> '{<path>}'::text[]) IS NOT NULL)`. Without one it
//! reads every row of the kind, and on a large table that outgrows the
//! statement timeout. An index keyed on another path does not match, so a new
//! rule needs a migration of its own, built concurrently like
//! `20261217004656_public_operations_create_grant_scrub_index`.

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

use crate::fork_operations::FORK_OPERATION_PAYLOAD_SCRUB_RULES;
use crate::public_operations::FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES;

#[tokio::test(flavor = "current_thread")]
async fn every_payload_scrub_rule_has_its_index() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let definitions: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT pg_get_indexdef(indexrelid)
         FROM pg_index
         WHERE indrelid = 'public.public_operations'::regclass
           AND indisvalid"
    ))
    .fetch_all(&db.pool)
    .await?;

    for rule in FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES
        .iter()
        .chain(FORK_OPERATION_PAYLOAD_SCRUB_RULES)
    {
        // pg_get_indexdef quotes an array element that is not a plain
        // identifier, which this spelling of the key would not match.
        assert!(
            rule.json_path.iter().all(|segment| {
                !segment.is_empty()
                    && segment.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'
                    })
            }),
            "scrub rule path {:?} has a segment this test cannot spell as an index key",
            rule.json_path,
        );
        let key = format!(
            "USING btree (kind, (((payload_json #> '{{{}}}'::text[]) IS NOT NULL)))",
            rule.json_path.join(","),
        );
        assert!(
            definitions
                .iter()
                .any(|definition| definition.ends_with(&key)),
            "scrub rule ({}, {:?}) has no public_operations index {key}; add a concurrent index \
             migration for it. Indexes on public_operations:\n{}",
            rule.kind.as_str(),
            rule.json_path,
            definitions.join("\n"),
        );
    }
    Ok(())
}
