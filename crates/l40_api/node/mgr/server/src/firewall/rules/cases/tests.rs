use pplx_space_firewall_rules_model::{Read, Value};

use super::{Expected, revision};

mod linux;

// Catches a case that doesn't decode, and a read or value kind no case
// expected to hold covers. A new kind fails to build here: give it a holding
// case, then a slot.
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
