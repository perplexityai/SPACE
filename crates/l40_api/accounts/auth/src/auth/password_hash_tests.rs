//! The production password hash's work factor.

use pplx_space_test_env::TestResult;

use crate::auth::hash_password;

/// `hash_password` stores cost-12 hashes in every build, test builds
/// included; only `hash_password_for_tests` hashes cheaper.
#[test]
fn hash_password_uses_cost_12() -> TestResult {
    let hash = hash_password("synthetic-password")?;
    assert!(hash.starts_with("$2b$12$"), "{hash}");
    Ok(())
}
