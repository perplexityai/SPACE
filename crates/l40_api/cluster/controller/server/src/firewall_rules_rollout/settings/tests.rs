use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;

use pplx_space_test_env::{TestEnv, TestResult};

use super::*;

fn env(vars: &[(&str, &OsStr)]) -> TestEnv {
    let mut env = TestEnv::default();
    for (name, value) in vars {
        env.set(name, value);
    }
    env
}

/// Catches a loop started without the switch, and timings read, or refused,
/// with it off.
#[test]
fn off_unless_switched_on() -> TestResult {
    let junk = OsStr::new("x");
    for switch in [None, Some(""), Some(" "), Some("false")] {
        let mut vars = vec![(TICK_ENV, junk)];
        vars.extend(switch.map(|value| (ENABLED_ENV, OsStr::new(value))));
        assert_eq!(
            Config::from_environment(&env(&vars))?,
            None,
            "switch {switch:?}"
        );
    }
    Ok(())
}

/// Catches a default that drifted from `docs/configuration.md`, or a setting
/// read under a misspelled name.
#[test]
fn the_defaults_are_the_documented_ones() -> TestResult {
    let doc = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../../docs/configuration.md"
    ))?;
    let documented = |setting: &str| -> u64 {
        let row = format!("| `{setting}` |");
        let default = doc
            .lines()
            .find_map(|line| line.strip_prefix(&row))
            .unwrap_or_else(|| panic!("no row for {setting}"))
            .split('|')
            .next()
            .unwrap_or_default();
        default
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{setting}'s default isn't a number"))
    };
    let secs = |setting| Duration::from_secs(documented(setting));
    let on = env(&[(ENABLED_ENV, OsStr::new("true"))]);
    assert_eq!(
        Config::from_environment(&on)?,
        Some(Config {
            tick: secs(TICK_ENV),
            lease: secs(LEASE_ENV),
            active_limit: documented(ACTIVE_LIMIT_ENV),
            policy: CheckPolicy {
                first_check_in: secs(FIRST_CHECK_IN_ENV),
                revisit_in: secs(REVISIT_IN_ENV),
                attempt_deadline: secs(ATTEMPT_DEADLINE_ENV),
                max_attempts: documented(MAX_ATTEMPTS_ENV),
                proof_max_age: secs(PROOF_MAX_AGE_ENV),
            },
            manager_epoch: MILESTONE_ONE_MANAGER_EPOCH,
            offline_skip: (documented(OFFLINE_SKIP_AFTER_ENV) > 0)
                .then(|| -> TestResult<OfflineSkipPolicy> {
                    Ok(OfflineSkipPolicy {
                        after: secs(OFFLINE_SKIP_AFTER_ENV),
                        max_percent: u8::try_from(documented(OFFLINE_SKIP_MAX_PERCENT_ENV))?,
                    })
                })
                .transpose()?,
        })
    );
    Ok(())
}

/// Catches a zero delay that skips every offline target at once instead of
/// turning skipping off, a delay set that doesn't turn it on or loses the
/// percentage, and a percentage ignored when skipping is off.
#[test]
fn offline_skipping_is_on_only_with_a_delay() -> TestResult {
    let on = env(&[
        (ENABLED_ENV, OsStr::new("on")),
        (OFFLINE_SKIP_AFTER_ENV, OsStr::new("600")),
        (OFFLINE_SKIP_MAX_PERCENT_ENV, OsStr::new("25")),
    ]);
    let config = Config::from_environment(&on)?.expect("the switch is on");
    assert_eq!(
        config.offline_skip,
        Some(OfflineSkipPolicy {
            after: Duration::from_secs(600),
            max_percent: 25,
        })
    );
    let off = env(&[
        (ENABLED_ENV, OsStr::new("on")),
        (OFFLINE_SKIP_AFTER_ENV, OsStr::new("0")),
    ]);
    let config = Config::from_environment(&off)?.expect("the switch is on");
    assert_eq!(config.offline_skip, None);
    let error = Config::from_environment(&env(&[
        (ENABLED_ENV, OsStr::new("on")),
        (OFFLINE_SKIP_AFTER_ENV, OsStr::new("0")),
        (OFFLINE_SKIP_MAX_PERCENT_ENV, OsStr::new("0")),
    ]))
    .expect_err("a bad percentage was accepted with skipping off");
    assert!(
        error.to_string().contains(OFFLINE_SKIP_MAX_PERCENT_ENV),
        "{error}"
    );
    Ok(())
}

/// Catches a bad value that falls back to a default or reaches the first
/// tick, and an error that doesn't name the setting to fix.
#[test]
fn each_bad_value_fails_naming_its_setting() {
    let not_unicode = OsStr::from_bytes(b"\xff");
    let cases: &[(&str, &[(&str, &OsStr)])] = &[
        (ENABLED_ENV, &[(ENABLED_ENV, OsStr::new("maybe"))]),
        (TICK_ENV, &[(TICK_ENV, OsStr::new("0"))]),
        (LEASE_ENV, &[(LEASE_ENV, OsStr::new("3601"))]),
        (
            FIRST_CHECK_IN_ENV,
            &[(FIRST_CHECK_IN_ENV, OsStr::new("-1"))],
        ),
        (ACTIVE_LIMIT_ENV, &[(ACTIVE_LIMIT_ENV, OsStr::new("x"))]),
        (REVISIT_IN_ENV, &[(REVISIT_IN_ENV, OsStr::new("1.5"))]),
        (ATTEMPT_DEADLINE_ENV, &[(ATTEMPT_DEADLINE_ENV, not_unicode)]),
        (MAX_ATTEMPTS_ENV, &[(MAX_ATTEMPTS_ENV, OsStr::new("0"))]),
        (PROOF_MAX_AGE_ENV, &[(PROOF_MAX_AGE_ENV, OsStr::new("y"))]),
        (
            OFFLINE_SKIP_AFTER_ENV,
            &[(OFFLINE_SKIP_AFTER_ENV, OsStr::new("-1"))],
        ),
        (
            OFFLINE_SKIP_AFTER_ENV,
            &[(OFFLINE_SKIP_AFTER_ENV, OsStr::new("x"))],
        ),
        (
            OFFLINE_SKIP_MAX_PERCENT_ENV,
            &[(OFFLINE_SKIP_MAX_PERCENT_ENV, OsStr::new("0"))],
        ),
        (
            OFFLINE_SKIP_MAX_PERCENT_ENV,
            &[(OFFLINE_SKIP_MAX_PERCENT_ENV, OsStr::new("101"))],
        ),
        (
            OFFLINE_SKIP_MAX_PERCENT_ENV,
            &[(OFFLINE_SKIP_MAX_PERCENT_ENV, OsStr::new("x"))],
        ),
        // On the store's edge: 300 s plus `revisit_in`.
        (
            PROOF_MAX_AGE_ENV,
            &[
                (REVISIT_IN_ENV, OsStr::new("30")),
                (PROOF_MAX_AGE_ENV, OsStr::new("330")),
            ],
        ),
    ];
    for (setting, vars) in cases {
        let mut vars = vars.to_vec();
        if !vars.iter().any(|(name, _)| *name == ENABLED_ENV) {
            vars.push((ENABLED_ENV, OsStr::new("on")));
        }
        let error = Config::from_environment(&env(&vars))
            .expect_err(&format!("{vars:?} was accepted"))
            .to_string();
        assert!(error.contains(setting), "{vars:?}: {error}");
    }
}
