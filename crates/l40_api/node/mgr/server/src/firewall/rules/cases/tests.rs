use std::io;

use pplx_space_firewall_rules_model::{Read, Value};

use super::super::trial::Trial;
use super::{Expected, Verdict, check_with, failed, revision, verdict};

mod linux;

// Catches a wrong verdict for any trial result, a failure that doesn't name
// its case and nft's error, a failure among passing cases not failing the
// build, or a notice failing it.
#[test]
fn only_expected_results_pass_and_a_failure_names_its_case() {
    use Expected::{Holds, Refused};
    let refused = || Trial::Refused("Error: no".into());
    let untested = || Trial::Untested("timed out".into());
    for (expected, trial, verdict_kind, line) in [
        (Holds, Trial::Holds, Verdict::Ok, "ok: c: holds"),
        (
            Refused,
            refused(),
            Verdict::Ok,
            "ok: c: refused as expected: Error: no",
        ),
        (
            Holds,
            refused(),
            Verdict::Fail,
            "FAIL: c: refused: Error: no",
        ),
        (
            Holds,
            untested(),
            Verdict::Fail,
            "FAIL: c: untested: timed out",
        ),
        (
            Refused,
            untested(),
            Verdict::Fail,
            "FAIL: c: untested: timed out",
        ),
        (
            Refused,
            Trial::Holds,
            Verdict::Notice,
            "notice: c: now holds; expected refused, so update its expectation",
        ),
    ] {
        assert_eq!(
            verdict("c", expected, trial),
            (verdict_kind, line.to_owned())
        );
    }
    let (ok, notice, fail) = (Verdict::Ok, Verdict::Notice, Verdict::Fail);
    assert!(!failed(&[(ok, String::new()), (notice, String::new())]));
    assert!(failed(&[
        (Verdict::Ok, String::new()),
        (fail, String::new())
    ]));
}

// Catches a case that doesn't decode, which fails every image build, and a
// read or value kind no case expected to hold gates. A new kind fails to
// build here: give it a holding case, then a slot.
#[test]
fn every_case_decodes_and_every_read_and_value_kind_holds_in_one() {
    let (mut reads, mut values) = ([false; 3], [false; 5]);
    for (name, expected, all_of) in super::cases() {
        let revision = revision(all_of).unwrap_or_else(|e| panic!("{name}: {e}"));
        if expected != Expected::Holds {
            continue;
        }
        for comparison in revision.rules()[0].all_of() {
            reads[match comparison.left {
                Read::Payload(_) => 0,
                Read::TcpOption(_) => 1,
                Read::MaskedPayload { .. } => 2,
            }] = true;
            values[match comparison.right {
                Value::Ipv4Prefix(_) => 0,
                Value::Range(_) => 1,
                Value::Integer(_) => 2,
                Value::Ipv4(_) => 3,
                Value::True => 4,
            }] = true;
        }
    }
    assert_eq!((reads, values), ([true; 3], [true; 5]));
}

// Catches a case whose namespace can't be made passing untried.
#[test]
fn a_case_without_a_namespace_fails() {
    let nft = |_: &_, _: &[&str], _: &[u8], _| -> io::Result<_> { unreachable!() };
    let results = check_with(&|| Err(io::Error::other("no")), &nft);
    assert_eq!(results.len(), super::cases().len());
    for (verdict, line) in results {
        assert_eq!(verdict, Verdict::Fail, "{line}");
        assert!(
            line.ends_with("untested: no scratch namespace: no"),
            "{line}"
        );
    }
}
