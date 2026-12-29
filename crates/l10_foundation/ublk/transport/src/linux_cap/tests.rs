// Ported from AgentENV crates/linux-cap/src/lib.rs L214-243 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;

#[test]
fn builds_masks_for_both_capability_words() {
    assert_eq!(
        capability_masks(&[0, 31, 32, 63]).unwrap(),
        [0x8000_0001; 2]
    );
}

#[test]
fn rejects_capabilities_outside_version_three_range() {
    for capability in [-1, 64] {
        assert_eq!(
            capability_masks(&[capability]).unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
    }
}

#[test]
fn parses_and_queries_capability_sets() {
    let sets = CapabilitySets::from_proc_status(
        "CapInh:\t0000000000001000\nCapPrm:\t0000000000201000\nCapEff:\t0000000000201000\n",
    )
    .unwrap();
    assert!(sets.is_delegable(CAP_NET_ADMIN).unwrap());
    assert!(!sets.is_delegable(CAP_SYS_ADMIN).unwrap());
    assert!(sets.effective(CAP_SYS_ADMIN).unwrap());
}
