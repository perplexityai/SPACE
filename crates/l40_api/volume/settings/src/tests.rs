use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use pplx_space_env_vars::Environment;
use pplx_space_metrics_emit::test_capture::capture_counters_guard;

use super::{
    BUCKET, BYOK_VOLUME_ENCRYPTION, ByokRefusal, KEY_PREFIX, REGION, ROLE_ARN, SNAPSHOT_BUCKET,
    VolumeAuthoritySettings, VolumeManagerSettings, VolumeSettings, VolumeSettingsError,
    byok_refusal, report_byok_refusal, report_byok_refusal_volumes_unknown,
    volume_authority_settings, volume_manager_settings, volume_settings,
};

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
fn the_volume_settings_errors_read_as_they_did() {
    use super::VolumeSettingsError::{Missing, NoSnapshotBucket, NotUnicode, SharedBucket};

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

#[test]
fn byok_refusal_over_volumes_and_byok() {
    let volumes = [(BUCKET, "volumes"), (SNAPSHOT_BUCKET, "snapshots")];
    for (on, byok, expected) in [
        (false, false, None),
        (false, true, Some(ByokRefusal::VolumesOff)),
        (true, false, None),
        (true, true, Some(ByokRefusal::VolumesOn)),
    ] {
        let mut pairs = if on { volumes.to_vec() } else { Vec::new() };
        pairs.push((BYOK_VOLUME_ENCRYPTION, if byok { "true" } else { "false" }));
        assert_eq!(byok_refusal(&map(&pairs)), expected, "{pairs:?}");
    }
}

#[test]
fn byok_refusal_is_counted_with_what_the_process_knows() {
    let byok = [(BYOK_VOLUME_ENCRYPTION, "true")];
    let with_volumes = [byok[0], (BUCKET, "volumes"), (SNAPSHOT_BUCKET, "snapshots")];
    let counted = |report: fn(&Map), pairs: &[(&'static str, &str)]| {
        let capture = capture_counters_guard();
        report(&map(pairs));
        let counters = capture.finish().into_iter();
        counters
            .map(|counter| (counter.name, counter.value, counter.tags))
            .collect::<Vec<_>>()
    };
    let expected = |volumes: &str| {
        let name = "volume.byok_refusal_configured".to_owned();
        vec![(name, 1, vec![format!("volumes:{volumes}")])]
    };
    assert_eq!(counted(report_byok_refusal, &byok), expected("off"));
    assert_eq!(counted(report_byok_refusal, &with_volumes), expected("on"));
    for pairs in [&byok[..], &with_volumes[..]] {
        let unknown = counted(report_byok_refusal_volumes_unknown, pairs);
        assert_eq!(unknown, expected("unknown"), "{pairs:?}");
    }
    assert_eq!(
        counted(report_byok_refusal_volumes_unknown, &[]),
        Vec::new()
    );
}
