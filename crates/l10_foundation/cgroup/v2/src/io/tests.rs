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

#[test]
fn io_bytes_parse_devices_and_report_a_missing_file() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        read_cgroup_io_bytes(dir.path()).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    std::fs::write(
        dir.path().join("io.stat"),
        "259:0 rbytes=10 wbytes=20 rios=1 wios=1\n7:3 rbytes=5 wbytes=lots\n",
    )
    .unwrap();
    let device = |device: &str, read, written| DeviceIoBytes {
        device: device.to_owned(),
        read,
        written,
    };
    assert_eq!(
        read_cgroup_io_bytes(dir.path()).unwrap().devices,
        [
            device("259:0", Some(10), Some(20)),
            device("7:3", Some(5), None)
        ]
    );
}

#[test]
fn io_growth_survives_removed_devices() {
    let stat = |lines: &str| CgroupIoBytes::parse(lines);
    let first = stat("259:0 rbytes=1000 wbytes=10\n253:1 rbytes=500 wbytes=50\n");
    // Without an earlier reading there is no baseline.
    assert_eq!(first.growth_since(None), CgroupIoGrowth::default());
    // 253:1 (a device-mapper device) was removed and 253:2 created: the
    // surviving device adds its increase, the removed one subtracts nothing
    // and the new one adds its whole count.
    let second = stat("259:0 rbytes=1600 wbytes=10\n253:2 rbytes=70 wbytes=7\n");
    assert_eq!(
        second.growth_since(Some(&first)),
        CgroupIoGrowth {
            read: 670,
            written: 7
        }
    );
    // A device whose count fell is a new baseline: nothing counts now, and
    // the next reading grows from the new value.
    let third = stat("259:0 rbytes=1700 wbytes=10\n253:2 rbytes=3 wbytes=7\n");
    assert_eq!(
        third.growth_since(Some(&second)),
        CgroupIoGrowth {
            read: 100,
            written: 0
        }
    );
    let fourth = stat("259:0 rbytes=1700 wbytes=10\n253:2 rbytes=9 wbytes=7\n");
    assert_eq!(fourth.growth_since(Some(&third)).read, 6);
    assert_eq!(
        fourth.growth_from_zero(),
        CgroupIoGrowth {
            read: 1709,
            written: 17
        }
    );
    // A counter that was unknown (malformed) at the previous reading of a
    // device present then is a new baseline, not a device first used since.
    let malformed = stat("259:0 rbytes=bad wbytes=20\n");
    assert_eq!(
        malformed.growth_since(Some(&stat("259:0 rbytes=1000 wbytes=10\n"))),
        CgroupIoGrowth {
            read: 0,
            written: 10
        }
    );
    let recovered = stat("259:0 rbytes=1100 wbytes=30\n");
    assert_eq!(
        recovered.growth_since(Some(&malformed)),
        CgroupIoGrowth {
            read: 0,
            written: 10
        }
    );
    let next = stat("259:0 rbytes=1150 wbytes=30\n");
    assert_eq!(next.growth_since(Some(&recovered)).read, 50);
}
