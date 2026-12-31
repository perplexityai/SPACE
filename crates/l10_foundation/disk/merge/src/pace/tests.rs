use std::ffi::OsString;
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

use super::{MIB_PER_SECOND_VAR, Pace, PaceError, Pacer, READS_IN_FLIGHT_VAR};

#[test]
fn calls_take_turns_at_the_rate_and_idle_time_builds_no_credit() {
    let pacer = Pacer::new(NonZeroU64::new(1000).unwrap());
    let start = Instant::now();
    let second = Duration::from_secs(1);

    assert_eq!(pacer.turn(start, 500), Duration::ZERO);
    assert_eq!(pacer.turn(start, 1000), second / 2);
    assert_eq!(pacer.turn(start + second, 10), second / 2);
    // Ten idle seconds let one call go at once, and not the one after it.
    assert_eq!(pacer.turn(start + 10 * second, 2000), Duration::ZERO);
    assert_eq!(pacer.turn(start + 10 * second, 1), 2 * second);
}

#[test]
fn a_call_waits_for_its_turn() {
    let pacer = Pacer::new(NonZeroU64::new(1_000_000).unwrap());
    let start = Instant::now();

    pacer.wait(20_000);
    pacer.wait(1);

    assert!(start.elapsed() >= Duration::from_millis(20));
}

fn read(reads: Option<&str>, mib: Option<&str>) -> Result<Pace, PaceError> {
    Pace::from_vars(|name| {
        let value = match name {
            READS_IN_FLIGHT_VAR => reads,
            MIB_PER_SECOND_VAR => mib,
            _ => None,
        };
        value.map(OsString::from)
    })
}

#[test]
fn the_settings_take_one_to_eight_reads_and_refuse_the_rest_by_name() {
    assert_eq!(read(None, None), Pace::new(8, 0));
    assert_eq!(read(Some("1"), Some("0")), Pace::new(1, 0));
    assert_eq!(read(Some("3"), Some("64")), Pace::new(3, 64));
    let pace = Pace::new(3, 64).unwrap();
    assert_eq!(pace.reads_in_flight().get(), 3);
    assert_eq!(pace.bytes_per_second(), NonZeroU64::new(64 << 20));
    assert_eq!(Pace::new(3, 0).unwrap().bytes_per_second(), None);

    for reads in ["0", "9", "-1", "two", ""] {
        let refused = read(Some(reads), None).unwrap_err();
        assert!(
            refused.to_string().starts_with(READS_IN_FLIGHT_VAR),
            "{refused}"
        );
    }
    for mib in ["-1", "1.5", "fast", ""] {
        let refused = read(None, Some(mib)).unwrap_err();
        assert!(
            refused.to_string().starts_with(MIB_PER_SECOND_VAR),
            "{refused}"
        );
    }
    let refused = PaceError::ReadsInFlight {
        found: "0".to_owned(),
    };
    assert_eq!(Pace::new(0, 0), Err(refused));
    let refused = PaceError::ReadsInFlight {
        found: "9".to_owned(),
    };
    assert_eq!(Pace::new(9, 0), Err(refused));
}
