//! Golden values for the sandbox quota lock seeds.
//!
//! Native create admission serializes per-org and per-subject quota on
//! `hashtextextended(<uuid text>, <seed>)`, so replicas of two releases
//! contend on the same quota lock only while the seeds match. A failure
//! means a seed changed: do not update the literal. Add the new seed beside
//! the old one with a mixed-version plan.

use super::*;

/// The low six bytes of each seed, big-endian, read `org_qb` and `sub_qb`.
#[test]
fn quota_lock_seeds_keep_their_values() {
    assert_eq!(ORG_LOCK_SEED, 122_537_151_263_074);
    assert_eq!(ORG_LOCK_SEED.to_be_bytes(), *b"\0\0org_qb");
    assert_eq!(SUBJECT_LOCK_SEED, 126_947_998_789_986);
    assert_eq!(SUBJECT_LOCK_SEED.to_be_bytes(), *b"\0\0sub_qb");
}
