use super::*;

#[test]
fn io_stat_totals_sum_devices_and_leave_missing_counters_unknown() {
    let stat = "259:0 rbytes=1000 wbytes=2000 rios=1 wios=2 dbytes=0 dios=0\n\
                253:1 rbytes=30 wbytes=40 rios=3 wios=4 dbytes=0 dios=0\n";
    assert_eq!(io_stat_total(stat, "rbytes"), Some(1030));
    assert_eq!(io_stat_total(stat, "wbytes"), Some(2040));
    // A device line without the counter adds nothing to the others.
    let stat = "259:0 rbytes=1000 rios=1\n253:1 rbytes=30 wbytes=40\n";
    assert_eq!(io_stat_total(stat, "rbytes"), Some(1030));
    assert_eq!(io_stat_total(stat, "wbytes"), Some(40));
    assert_eq!(io_stat_total(stat, "dbytes"), None);
    // The kernel lists only devices the cgroup has used.
    assert_eq!(io_stat_total("", "wbytes"), Some(0));
    assert_eq!(io_stat_total("\n", "wbytes"), Some(0));
    // A counter that does not parse is unknown rather than zero.
    assert_eq!(io_stat_total("259:0 wbytes=lots\n", "wbytes"), None);
}
