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

/// A complete report of node 1's first round, with `orphans`.
fn request(orphans: Option<FirewallRulesOrphans>) -> ReportFirewallRulesRequest {
    ReportFirewallRulesRequest {
        node_id: NodeId::from_uuid(uuid::Uuid::from_u128(1)).to_string(),
        round: Some(1),
        assignment_generation: Some(1),
        revision_id: uuid::Uuid::from_u128(2).to_string(),
        manager_epoch: Some(1),
        census: FirewallRulesCensus::Complete.into(),
        census_gaps: Vec::new(),
        slots: Vec::new(),
        extra_namespaces: Some(0),
        orphans,
    }
}

/// Catches an orphan count that is required, that refuses the report when it
/// can't be stored, or that reaches the store as anything but itself.
#[test]
fn an_orphan_count_is_never_required_and_an_unusable_one_is_unknown() {
    let at = 1_700_000_000_123;
    let wire = |count, at| {
        Some(FirewallRulesOrphans {
            count,
            scan_started_at_unix_ms: at,
        })
    };
    for (case, orphans, expected) in [
        ("absent", None, None),
        ("counted", wire(Some(3), Some(at)), Some((3, at))),
        ("none found", wire(Some(0), Some(at)), Some((0, at))),
        ("empty", wire(None, None), None),
        ("count only", wire(Some(3), None), None),
        ("time only", wire(None, Some(at)), None),
        ("count past BIGINT", wire(Some(1 << 63), Some(at)), None),
        ("time at the epoch", wire(Some(3), Some(0)), None),
        ("time before the epoch", wire(Some(3), Some(-1)), None),
        (
            "time past any stored one",
            wire(Some(3), Some(i64::MAX)),
            None,
        ),
    ] {
        let decoded = decode(request(orphans)).ok().map(|(_, _, orphans)| orphans);
        let expected = expected.map(|(count, at)| Orphans::new(count, at).unwrap());
        assert_eq!(decoded, Some(expected), "{case}");
    }
}
