use pplx_space_public_api::limits::{MAX_SANDBOX_MEMORY_MIB, MIN_SANDBOX_MEMORY_MIB};

use super::parse;

/// Unset keeps the fixed bound, so a deployment that has not set the
/// variable admits what it admitted before.
#[test]
fn unset_or_empty_admits_the_fixed_bound() {
    for raw in [None, Some(""), Some("  ")] {
        assert_eq!(
            parse(raw).unwrap().max_memory_mib(),
            MAX_SANDBOX_MEMORY_MIB,
            "{raw:?}"
        );
    }
}

#[test]
fn a_set_ceiling_lowers_the_memory_bound_and_never_raises_it() {
    assert_eq!(parse(Some(" 16384 ")).unwrap().max_memory_mib(), 16_384);
    assert_eq!(
        parse(Some(&(MAX_SANDBOX_MEMORY_MIB * 2).to_string()))
            .unwrap()
            .max_memory_mib(),
        MAX_SANDBOX_MEMORY_MIB
    );
}

/// A typo fails startup instead of admitting every size or none.
#[test]
fn a_malformed_or_unusable_ceiling_fails() {
    let below_minimum = (MIN_SANDBOX_MEMORY_MIB - 1).to_string();
    for raw in ["16GiB", "-1", "0", below_minimum.as_str()] {
        assert!(parse(Some(raw)).is_err(), "{raw}");
    }
}
