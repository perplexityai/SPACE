use super::*;

/// Each wire gap kind decodes to its own domain gap, with its slot where it
/// names one. Catches a decoder that swaps two host-wide kinds, which a
/// stored report listing every kind can't show: the document sorts its gaps.
#[test]
fn each_gap_kind_decodes_to_its_own_gap() {
    use FirewallRulesCensusGapKind as K;
    for (kind, slot_id, expected) in [
        (K::InventoryFailed, None, CensusGap::InventoryFailed),
        (K::Unowned, None, CensusGap::Unowned),
        (K::ListingFailed, None, CensusGap::ListingFailed),
        (K::Missing, Some(4), CensusGap::Missing { slot_id: 4 }),
        (K::Unread, Some(6), CensusGap::Unread { slot_id: 6 }),
    ] {
        let wire = FirewallRulesCensusGap {
            kind: kind.into(),
            slot_id,
        };
        assert_eq!(gap(&wire).ok(), Some(expected), "{kind:?}");
    }
}
