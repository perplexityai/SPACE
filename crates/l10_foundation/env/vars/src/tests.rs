use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use super::volume::{
    BUCKET, KEY_PREFIX, REGION, ROLE_ARN, VolumeAuthoritySettings, VolumeManagerSettings,
    VolumeSettings, VolumeSettingsError, volume_authority_settings, volume_manager_settings,
    volume_settings,
};
use super::{Environment, env_destructive_gate, env_flag, valid_positive_f64};

struct Map(HashMap<&'static str, OsString>);

impl Environment for Map {
    fn var_os(&self, name: &str) -> Option<OsString> {
        self.0.get(name).cloned()
    }
}

fn map(pairs: &[(&'static str, &str)]) -> Map {
    Map(pairs
        .iter()
        .map(|&(name, value)| (name, value.into()))
        .collect())
}

const SNAPSHOTS: &str = "SPACE_SNAPSHOT_BUCKET";

#[test]
fn volumes_are_off_when_none_of_their_settings_is_set() {
    for pairs in [
        &[][..],
        &[(SNAPSHOTS, "snapshots")],
        &[
            (BUCKET, ""),
            (KEY_PREFIX, "  "),
            (REGION, ""),
            (ROLE_ARN, ""),
        ],
    ] {
        assert_eq!(volume_settings(&map(pairs)), Ok(None), "{pairs:?}");
    }
}

#[test]
fn any_volume_setting_needs_the_snapshots_bucket() {
    for name in [BUCKET, KEY_PREFIX, REGION, ROLE_ARN] {
        for snapshots in ["", "  "] {
            let environment = map(&[(name, "x"), (SNAPSHOTS, snapshots)]);
            assert_eq!(
                volume_settings(&environment),
                Err(VolumeSettingsError::NoSnapshotBucket),
                "{name}"
            );
        }
        assert_eq!(
            volume_settings(&map(&[(name, "x")])),
            Err(VolumeSettingsError::NoSnapshotBucket),
            "{name}"
        );
    }
}

#[test]
fn the_volume_bucket_is_not_the_snapshots_bucket() {
    let environment = map(&[(BUCKET, " shared "), (SNAPSHOTS, "shared\n")]);
    assert_eq!(
        volume_settings(&environment),
        Err(VolumeSettingsError::SharedBucket("shared".to_owned()))
    );
}

#[test]
fn volume_settings_are_read_trimmed() {
    let environment = map(&[
        (BUCKET, " volumes "),
        (KEY_PREFIX, "prefix"),
        (REGION, "region\n"),
        (ROLE_ARN, " "),
        (SNAPSHOTS, "snapshots"),
    ]);
    assert_eq!(
        volume_settings(&environment),
        Ok(Some(VolumeSettings {
            bucket: Some("volumes".to_owned()),
            key_prefix: Some("prefix".to_owned()),
            region: Some("region".to_owned()),
            role_arn: None,
        }))
    );
}

#[test]
fn a_setting_that_is_not_unicode_is_refused_by_name() {
    let mut environment = map(&[(SNAPSHOTS, "snapshots")]);
    environment.0.insert(BUCKET, OsString::from_vec(vec![0xff]));
    assert_eq!(
        volume_settings(&environment),
        Err(VolumeSettingsError::NotUnicode(BUCKET))
    );
}

#[test]
fn the_snapshots_bucket_is_not_read_while_volumes_are_off() {
    let mut environment = map(&[]);
    environment
        .0
        .insert(SNAPSHOTS, OsString::from_vec(vec![0xff]));
    assert_eq!(volume_settings(&environment), Ok(None));
}

const COMPLETE: [(&str, &str); 5] = [
    (BUCKET, "volumes"),
    (KEY_PREFIX, "prefix"),
    (REGION, "region"),
    (ROLE_ARN, "role"),
    (SNAPSHOTS, "snapshots"),
];

/// [`COMPLETE`] with `name` blank.
fn without(name: &str) -> Map {
    let mut environment = map(&COMPLETE);
    environment.0.insert(
        COMPLETE.iter().find(|pair| pair.0 == name).unwrap().0,
        " ".into(),
    );
    environment
}

#[test]
fn the_volume_manager_needs_a_bucket_a_prefix_and_a_region() {
    for name in [BUCKET, KEY_PREFIX, REGION] {
        assert_eq!(
            volume_manager_settings(&without(name)),
            Err(VolumeSettingsError::Missing(name))
        );
    }
    let settings = VolumeManagerSettings {
        bucket: "volumes".to_owned(),
        key_prefix: "prefix".to_owned(),
        region: "region".to_owned(),
    };
    assert_eq!(
        volume_manager_settings(&without(ROLE_ARN)),
        Ok(Some(settings))
    );
    assert_eq!(volume_manager_settings(&map(&[])), Ok(None));
}

#[test]
fn the_credential_authority_needs_a_bucket_a_prefix_and_a_role() {
    for name in [BUCKET, KEY_PREFIX, ROLE_ARN] {
        assert_eq!(
            volume_authority_settings(&without(name)),
            Err(VolumeSettingsError::Missing(name))
        );
    }
    let settings = VolumeAuthoritySettings {
        bucket: "volumes".to_owned(),
        key_prefix: "prefix".to_owned(),
        role_arn: "role".to_owned(),
    };
    assert_eq!(
        volume_authority_settings(&without(REGION)),
        Ok(Some(settings))
    );
    assert_eq!(volume_authority_settings(&map(&[])), Ok(None));
}

#[test]
fn valid_positive_f64_accepts_only_finite_positive() {
    assert_eq!(valid_positive_f64(6.0), Some(6.0));
    assert_eq!(valid_positive_f64(0.0), None);
    assert_eq!(valid_positive_f64(-1.0), None);
    assert_eq!(valid_positive_f64(f64::NAN), None);
    assert_eq!(valid_positive_f64(f64::INFINITY), None);
}

#[test]
fn truthy_values_enable_regardless_of_default() {
    for value in ["1", "true", "yes", "on", "enabled", "TRUE", " On "] {
        assert!(env_flag(Some(value), false), "{value:?} must be truthy");
        assert!(env_flag(Some(value), true), "{value:?} must be truthy");
    }
}

#[test]
fn falsy_values_disable_regardless_of_default() {
    for value in ["0", "false", "no", "off", "disabled", "FALSE", " Off "] {
        assert!(!env_flag(Some(value), false), "{value:?} must be falsy");
        assert!(!env_flag(Some(value), true), "{value:?} must be falsy");
    }
}

#[test]
fn destructive_gate_is_enabled_only_when_unset_or_explicitly_truthy() {
    assert!(env_destructive_gate(None));
    for value in ["1", "true", "yes", "on", "enabled", " TRUE "] {
        assert!(env_destructive_gate(Some(value)), "{value:?} must enable");
    }
    for value in [
        "0", "false", "no", "off", "disabled", "", "  ", "flase", "2",
    ] {
        assert!(
            !env_destructive_gate(Some(value)),
            "{value:?} must fail safe to disabled"
        );
    }
}

#[test]
fn unset_empty_and_garbage_fall_back_to_the_default() {
    for raw in [None, Some(""), Some("   "), Some("garbage"), Some("2")] {
        assert!(!env_flag(raw, false), "{raw:?} must keep default false");
        assert!(env_flag(raw, true), "{raw:?} must keep default true");
    }
}

#[test]
fn the_volume_settings_errors_read_as_they_did() {
    use crate::volume::VolumeSettingsError::{Missing, NoSnapshotBucket, NotUnicode, SharedBucket};

    for (error, text) in [
        (
            NotUnicode("SPACE_VOLUME_BUCKET"),
            "SPACE_VOLUME_BUCKET is not valid Unicode",
        ),
        (
            NoSnapshotBucket,
            "volumes are on, so SPACE_SNAPSHOT_BUCKET must be set: without it SPACE_VOLUME_BUCKET cannot be told apart from the snapshots bucket",
        ),
        (
            SharedBucket("shared".to_owned()),
            "SPACE_VOLUME_BUCKET and SPACE_SNAPSHOT_BUCKET both name shared: volumes need a bucket of their own",
        ),
        (
            Missing("SPACE_VOLUME_REGION"),
            "volumes are on, so SPACE_VOLUME_REGION must be set",
        ),
    ] {
        assert_eq!(error.to_string(), text);
    }
}
