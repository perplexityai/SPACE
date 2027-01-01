use super::*;

const PLAIN: &str = "Uid:\t900\t900\t900\t900\nGid:\t901\t901\t901\t901\n\
    Groups:\t\nCapInh:\t0000000000000000\nCapPrm:\t0000000000000000\n\
    CapEff:\t0000000000000000\nCapBnd:\t0000000000000000\n\
    CapAmb:\t0000000000000000\nNoNewPrivs:\t1\n";

#[test]
fn only_a_process_with_nothing_of_root_left_has_dropped() {
    dropped(PLAIN, 900, 901).unwrap();
    for (from, to) in [
        ("Uid:\t900\t900\t900\t900", "Uid:\t900\t900\t0\t900"),
        ("Gid:\t901\t901\t901\t901", "Gid:\t901\t901\t901\t0"),
        ("Groups:\t", "Groups:\t6"),
        ("CapInh:\t0000000000000000", "CapInh:\t0000000000000100"),
        ("CapPrm:\t0000000000000000", "CapPrm:\t00000000000001c0"),
        ("CapEff:\t0000000000000000", "CapEff:\t00000000000001c0"),
        ("CapBnd:\t0000000000000000", "CapBnd:\t00000000000001c0"),
        ("CapAmb:\t0000000000000000", "CapAmb:\t0000000000000001"),
        ("NoNewPrivs:\t1", "NoNewPrivs:\t0"),
        ("CapBnd:\t0000000000000000\n", ""),
    ] {
        let status = PLAIN.replace(from, to);
        assert!(dropped(&status, 900, 901).is_err(), "{to:?}");
    }
    let root = PLAIN.replace("900", "0");
    assert!(dropped(&root, 0, 901).is_err());
}
