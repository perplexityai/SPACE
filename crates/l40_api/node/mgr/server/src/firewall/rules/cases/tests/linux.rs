//! The cases against this host's nft and kernel. Needs root and nftables;
//! listed in the nextest privileged group.

use super::super::super::trial::{Trial, trial_with};
use super::super::{Expected, cases, revision};
use crate::slot_pool::firewall_rules::live_host;

// Catches a render or readback change that stops a kind that holds, a kind
// expected to be refused that now holds, or a trial that can't tell, on the
// runner's nft. Each case gets its own namespace and all run at once: each
// install waits out a kernel grace period.
#[test]
fn every_case_gets_its_expected_result_on_real_nft() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let host = live_host();
    let mismatched: Vec<_> = std::thread::scope(|scope| {
        let runs: Vec<_> = cases()
            .into_iter()
            .map(|(name, expected, all_of)| {
                let host = &host;
                let run = scope.spawn(move || {
                    let revision = revision(all_of).unwrap_or_else(|e| panic!("{name}: {e}"));
                    match host.scratch_namespace() {
                        Ok(netns) => trial_with(&revision, &netns, &super::super::super::nft),
                        Err(error) => Trial::Untested(format!("no scratch namespace: {error}")),
                    }
                });
                (name, expected, run)
            })
            .collect();
        runs.into_iter()
            .map(|(name, expected, run)| (name, expected, run.join().expect("trial panicked")))
            .filter(|(_, expected, trial)| {
                !matches!(
                    (expected, trial),
                    (Expected::Holds, Trial::Holds) | (Expected::Refused, Trial::Refused(_))
                )
            })
            .collect()
    });
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}
