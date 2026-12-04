//! The cases against this host's nft and kernel. Needs root and nftables;
//! listed in the nextest privileged group.

use super::super::{Verdict, check};

// Catches a render or readback change that stops a kind that holds, or a real
// trial that can't tell, on the runner's nft before the image build does.
#[test]
fn no_case_fails_on_real_nft() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let failed: Vec<_> = check()
        .into_iter()
        .filter(|(verdict, _)| *verdict == Verdict::Fail)
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
