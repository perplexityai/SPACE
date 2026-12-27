use super::*;

#[test]
fn optional_reason_rejects_empty_string() {
    let err = validate_optional_reason(Some(String::new())).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn optional_reason_passes_through_none_and_nonempty() {
    assert_eq!(validate_optional_reason(None).unwrap(), None);
    assert_eq!(
        validate_optional_reason(Some("boom".into())).unwrap(),
        Some("boom".into())
    );
}

#[test]
fn timeout_requires_presence() {
    let err = validate_timeout(None).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn timeout_rejects_negative_and_zero() {
    assert_eq!(
        validate_timeout(Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        }))
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        validate_timeout(Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }))
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn timeout_accepts_positive_duration() {
    let d = validate_timeout(Some(prost_types::Duration {
        seconds: 1,
        nanos: 500_000_000,
    }))
    .unwrap();
    assert_eq!(d.as_duration(), Duration::from_millis(1_500));
}

#[test]
fn timeout_rejects_values_that_overflow_the_runtime_clock() {
    let error = validate_timeout(Some(prost_types::Duration {
        seconds: i64::MAX,
        nanos: 0,
    }))
    .expect_err("unrepresentable timeout should be rejected");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[test]
fn optional_duration_rejects_zero() {
    let error = validate_optional_duration(
        "hold_for",
        Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }),
    )
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "hold_for must be greater than 0");
}

#[test]
fn optional_duration_accepts_positive_duration() {
    let duration = validate_optional_duration(
        "hold_for",
        Some(prost_types::Duration {
            seconds: 30,
            nanos: 0,
        }),
    )
    .unwrap()
    .expect("duration present");
    assert_eq!(duration, Duration::from_secs(30));
}

#[test]
fn duration_requires_presence() {
    let error = validate_duration("hold_for", None).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "hold_for is required");
}

const FILESYSTEM_UUID: &str = "6f0a1c52-9d3e-4b7a-8c15-2e4d9b7f0a31";
const VOLUME_ID: &str = "volume-a";
const VM_RUN_ID: &str = "88888888-0000-4000-8000-000000000001";
const ATTACHMENT_ID: &str = "55555555-0000-4000-8000-000000000001";

/// The root of the volume at the path, for writing.
fn entry(path: &str) -> VolumeMountEntry {
    VolumeMountEntry {
        path: path.to_string(),
        subpath: None,
        access: volumes::VolumeAccess::Write as i32,
    }
}

fn subpath_entry(path: &str, subpath: &str) -> VolumeMountEntry {
    VolumeMountEntry {
        subpath: Some(subpath.to_string()),
        ..entry(path)
    }
}

fn mount_request() -> MountVolumeRequest {
    mount_of(vec![entry("/data")])
}

fn mount_of(entries: Vec<VolumeMountEntry>) -> MountVolumeRequest {
    MountVolumeRequest {
        vm_run_id: VM_RUN_ID.to_string(),
        slot: 2,
        filesystem_uuid: FILESYSTEM_UUID.to_string(),
        volume_id: VOLUME_ID.to_string(),
        attachment_id: ATTACHMENT_ID.to_string(),
        entries,
        time_left: None,
    }
}

fn check_of(entries: Vec<VolumeMountEntry>) -> CheckVolumeMountRequest {
    CheckVolumeMountRequest {
        entries,
        time_left: None,
    }
}

fn mount_refusal(request: MountVolumeRequest) -> (Option<VolumeFailure>, Status) {
    let status = validate_mount_volume(request).expect_err("request should be refused");
    (VolumeFailure::from_status(&status), status)
}

#[test]
fn mount_request_becomes_a_checked_mount() {
    let mount = validate_mount_volume(mount_request()).unwrap();
    assert_eq!(mount.slot(), 2);
    assert_eq!(
        mount.filesystem(),
        uuid::Uuid::parse_str(FILESYSTEM_UUID).unwrap()
    );
    assert_eq!(mount.claim().volume_id(), VOLUME_ID);
    assert_eq!(mount.claim().vm_run_id(), VM_RUN_ID);
    assert_eq!(mount.claim().attachment_id(), ATTACHMENT_ID);
    let [root] = mount.places() else {
        panic!("one entry is one place: {:?}", mount.places());
    };
    assert_eq!(root.path().expose(), "/data");
    assert_eq!(root.access(), VolumeAccess::Write);
    assert_eq!(root.subpath(), None);
}

/// What a place says of its entry: the clean path, the clean subpath and the
/// access, each entry its own, in the order of the request.
fn places(places: &[VolumeMountPlace]) -> Vec<(&str, Option<&str>, VolumeAccess)> {
    places
        .iter()
        .map(|place| {
            (
                place.path().expose(),
                place.subpath().map(RelativeGuestPath::expose),
                place.access(),
            )
        })
        .collect()
}

/// The paths are not in sorted order, so a place that took the path, the
/// subpath or the access of another entry shows.
#[test]
fn the_entries_of_a_request_become_its_places_in_their_order() {
    let entries = vec![
        entry("/work"),
        VolumeMountEntry {
            access: volumes::VolumeAccess::Read as i32,
            ..subpath_entry("/data//cache/./", "./models//v1/")
        },
        subpath_entry("/home/user/models", "models/v2"),
    ];
    let expected = vec![
        ("/work", None, VolumeAccess::Write),
        ("/data/cache", Some("models/v1"), VolumeAccess::Read),
        ("/home/user/models", Some("models/v2"), VolumeAccess::Write),
    ];

    let mount = validate_mount_volume(mount_of(entries.clone())).unwrap();
    assert_eq!(places(mount.places()), expected);
    let check = validate_check_volume_mount(check_of(entries)).unwrap();
    assert_eq!(places(check.places()), expected);
}

/// The bounds are part of what a caller is told, by the comment of the wire
/// message and by the words of the refusal, so the numbers stand here and
/// not the constant.
#[test]
fn a_request_names_one_to_sixteen_entries() {
    let entries = |count: usize| -> Vec<VolumeMountEntry> {
        (0..count)
            .map(|index| entry(&format!("/data/{index}")))
            .collect()
    };
    for count in [1, 2, 16] {
        let mount = validate_mount_volume(mount_of(entries(count))).unwrap();
        assert_eq!(mount.places().len(), count);
        let check = validate_check_volume_mount(check_of(entries(count))).unwrap();
        assert_eq!(check.places().len(), count);
    }
    for count in [0, 17, 64] {
        let (failure, mount) = mount_refusal(mount_of(entries(count)));
        assert_eq!(failure, Some(VolumeFailure::EntriesInvalid), "{count}");
        assert_eq!(mount.code(), tonic::Code::InvalidArgument, "{count}");
        assert_eq!(
            mount.message(),
            "a volume is mounted at 1 to 16 paths",
            "{count}"
        );
        let check = validate_check_volume_mount(check_of(entries(count))).expect_err("refused");
        assert_eq!(
            VolumeFailure::from_status(&check),
            Some(VolumeFailure::EntriesInvalid),
            "{count}"
        );
        assert_eq!(check.message(), mount.message(), "{count}");
    }
}

/// Each row is two paths, given in both orders and with a third path between
/// them, so the answer does not rest on where the two stand in the request.
#[test]
fn a_path_that_equals_another_or_is_inside_another_is_refused() {
    let rows = [
        ("equal", "/data", "/data"),
        ("equal after cleaning", "/data", "/data/./"),
        ("inside", "/data", "/data/cache"),
        ("deep inside", "/data", "/data/a/b/c"),
    ];
    for (name, one, two) in rows {
        for (first, last) in [(one, two), (two, one)] {
            let entries = vec![entry(first), entry("/work"), entry(last)];
            let (failure, mount) = mount_refusal(mount_of(entries.clone()));
            assert_eq!(failure, Some(VolumeFailure::PathsOverlap), "{name}");
            assert_eq!(mount.code(), tonic::Code::InvalidArgument, "{name}");
            let check = validate_check_volume_mount(check_of(entries)).expect_err(name);
            assert_eq!(
                VolumeFailure::from_status(&check),
                Some(VolumeFailure::PathsOverlap),
                "{name}"
            );
            assert_eq!(check.message(), mount.message(), "{name}");
        }
    }
}

/// Paths are compared part by part: a path that only starts with the text of
/// another, or differs in case, is beside it.
#[test]
fn paths_beside_each_other_are_accepted() {
    let mount = validate_mount_volume(mount_of(vec![
        entry("/data"),
        entry("/database"),
        entry("/Data"),
        entry("/work/data"),
        entry("/data-2/cache"),
    ]))
    .unwrap();
    let paths: Vec<_> = mount
        .places()
        .iter()
        .map(|place| place.path().expose())
        .collect();
    assert_eq!(
        paths,
        ["/data", "/database", "/Data", "/work/data", "/data-2/cache"]
    );
}

/// Only the paths in the guest must be apart. Inside the volume, one
/// directory may be mounted at two paths, the root may stand beside a
/// directory, and a directory beside one inside it.
#[test]
fn one_part_of_the_volume_may_be_mounted_at_several_paths() {
    let mount = validate_mount_volume(mount_of(vec![
        subpath_entry("/one", "models"),
        subpath_entry("/two", "models"),
        entry("/all"),
        entry("/all-again"),
        subpath_entry("/inner", "models/v1"),
    ]))
    .unwrap();
    assert_eq!(
        places(mount.places()),
        [
            ("/one", Some("models"), VolumeAccess::Write),
            ("/two", Some("models"), VolumeAccess::Write),
            ("/all", None, VolumeAccess::Write),
            ("/all-again", None, VolumeAccess::Write),
            ("/inner", Some("models/v1"), VolumeAccess::Write),
        ]
    );
}

/// Each row spoils one field of the last of three entries. The request is
/// refused as it is when the same field of its only entry is spoiled.
#[test]
fn a_bad_entry_is_refused_wherever_it_stands() {
    use VolumeFailure::*;
    type Change = fn(&mut VolumeMountEntry);
    let rows: [(&str, Change, VolumeFailure); 6] = [
        ("unspecified access", |e| e.access = 0, AccessInvalid),
        ("unknown access", |e| e.access = 99, AccessInvalid),
        ("relative path", |e| e.path = "data".into(), PathInvalid),
        ("system tree", |e| e.path = "/etc".into(), PathReserved),
        (
            "parent subpath",
            |e| e.subpath = Some("../models".into()),
            SubpathInvalid,
        ),
        (
            "empty subpath",
            |e| e.subpath = Some(String::new()),
            SubpathInvalid,
        ),
    ];
    for (name, change, expected) in rows {
        let mut entries = vec![entry("/work"), entry("/home/user/models"), entry("/data")];
        change(&mut entries[2]);
        let mut only = entry("/data");
        change(&mut only);

        let (failure, last) = mount_refusal(mount_of(entries.clone()));
        let (_, alone) = mount_refusal(mount_of(vec![only]));
        assert_eq!(failure, Some(expected), "{name}");
        assert_eq!(last.code(), alone.code(), "{name}");
        assert_eq!(last.message(), alone.message(), "{name}");

        let check = validate_check_volume_mount(check_of(entries)).expect_err(name);
        assert_eq!(VolumeFailure::from_status(&check), Some(expected), "{name}");
        assert_eq!(check.message(), last.message(), "{name}");
    }
}

/// The kernel takes a path of 4,095 bytes as the name of a mount and no
/// longer one. A path of 4,096 bytes is inside the bound of a guest path, so
/// the mount and the check refuse it themselves, with the words of every
/// other invalid path.
#[test]
fn a_mount_path_is_at_most_4095_bytes() {
    // Sixteen names of 254 bytes and one short name, so that no name is
    // over what a file system takes.
    let path_of = |bytes: usize| {
        let names = format!("/{}", "a".repeat(254)).repeat(16);
        format!("{names}/{}", "a".repeat(bytes - names.len() - 1))
    };
    let longest = path_of(4095);
    assert_eq!(longest.len(), 4095);

    let mount = validate_mount_volume(mount_of(vec![entry(&longest)])).unwrap();
    assert_eq!(mount.places()[0].path().expose(), longest);
    let check = validate_check_volume_mount(check_of(vec![entry(&longest)])).unwrap();
    assert_eq!(check.places()[0].path().expose(), longest);

    let one_more = path_of(4096);
    let (_, relative) = mount_refusal(mount_of(vec![entry("data")]));
    for entries in [
        vec![entry(&one_more)],
        vec![entry("/data"), entry(&one_more)],
    ] {
        let (failure, status) = mount_refusal(mount_of(entries.clone()));
        assert_eq!(failure, Some(VolumeFailure::PathInvalid));
        assert_eq!(status.message(), relative.message());
        let check = validate_check_volume_mount(check_of(entries)).unwrap_err();
        assert_eq!(
            VolumeFailure::from_status(&check),
            Some(VolumeFailure::PathInvalid)
        );
        assert_eq!(check.message(), relative.message());
    }
}

#[test]
fn mount_request_refusals_name_one_stable_reason() {
    use VolumeFailure::*;
    type Change = fn(&mut MountVolumeRequest);
    let cases: [(&str, Change, VolumeFailure); 25] = [
        ("no entry", |r| r.entries.clear(), EntriesInvalid),
        (
            "unspecified access",
            |r| r.entries[0].access = 0,
            AccessInvalid,
        ),
        (
            "unknown access",
            |r| r.entries[0].access = 99,
            AccessInvalid,
        ),
        ("empty path", |r| r.entries[0].path.clear(), PathInvalid),
        (
            "relative path",
            |r| r.entries[0].path = "data".into(),
            PathInvalid,
        ),
        (
            "parent part",
            |r| r.entries[0].path = "/data/../etc".into(),
            PathInvalid,
        ),
        (
            "control character",
            |r| r.entries[0].path = "/da\nta".into(),
            PathInvalid,
        ),
        (
            "path over the byte bound",
            |r| r.entries[0].path = format!("/{}", "a/".repeat(2048)),
            PathInvalid,
        ),
        ("root", |r| r.entries[0].path = "/".into(), PathReserved),
        (
            "root after cleaning",
            |r| r.entries[0].path = "/./".into(),
            PathReserved,
        ),
        (
            "system tree",
            |r| r.entries[0].path = "/etc".into(),
            PathReserved,
        ),
        (
            "inside a system tree",
            |r| r.entries[0].path = "/usr/local/data".into(),
            PathReserved,
        ),
        (
            "kernel file system",
            |r| r.entries[0].path = "/proc/1".into(),
            PathReserved,
        ),
        (
            "absolute subpath",
            |r| r.entries[0].subpath = Some("/models".into()),
            SubpathInvalid,
        ),
        (
            "parent subpath",
            |r| r.entries[0].subpath = Some("../models".into()),
            SubpathInvalid,
        ),
        (
            "empty subpath",
            |r| r.entries[0].subpath = Some(String::new()),
            SubpathInvalid,
        ),
        (
            "missing uuid",
            |r| r.filesystem_uuid.clear(),
            FilesystemUuidInvalid,
        ),
        (
            "label, not a uuid",
            |r| r.filesystem_uuid = "data".into(),
            FilesystemUuidInvalid,
        ),
        (
            "nil uuid",
            |r| r.filesystem_uuid = uuid::Uuid::nil().to_string(),
            FilesystemUuidInvalid,
        ),
        (
            "missing volume id",
            |r| r.volume_id.clear(),
            VolumeIdInvalid,
        ),
        (
            "volume id over the byte bound",
            |r| r.volume_id = "a".repeat(129),
            VolumeIdInvalid,
        ),
        (
            "volume id with a space",
            |r| r.volume_id = "volume a".into(),
            VolumeIdInvalid,
        ),
        (
            "volume id with a control character",
            |r| r.volume_id = "volume\na".into(),
            VolumeIdInvalid,
        ),
        (
            "volume id outside ASCII",
            |r| r.volume_id = "vol\u{fc}me".into(),
            VolumeIdInvalid,
        ),
        (
            "missing attachment id",
            |r| r.attachment_id.clear(),
            AttachmentIdInvalid,
        ),
    ];
    for (name, change, expected) in cases {
        let mut request = mount_request();
        change(&mut request);
        let (failure, status) = mount_refusal(request);
        assert_eq!(failure, Some(expected), "{name}");
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
    }
}

#[test]
fn a_file_system_uuid_in_any_form_but_the_canonical_one_is_refused() {
    let canonical = uuid::Uuid::parse_str(FILESYSTEM_UUID).unwrap();
    for (name, other) in [
        ("upper case", FILESYSTEM_UUID.to_uppercase()),
        (
            "one upper-case letter",
            FILESYSTEM_UUID.replacen('f', "F", 1),
        ),
        ("no hyphens", canonical.simple().to_string()),
        ("braces", canonical.braced().to_string()),
        ("urn", canonical.urn().to_string()),
    ] {
        // Each spelling names the same file system to a lenient parser.
        assert_eq!(
            uuid::Uuid::try_parse(&other).ok(),
            Some(canonical),
            "{name}"
        );
        let (failure, status) = mount_refusal(MountVolumeRequest {
            filesystem_uuid: other,
            ..mount_request()
        });
        assert_eq!(
            failure,
            Some(VolumeFailure::FilesystemUuidInvalid),
            "{name}"
        );
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
    }

    let mount = validate_mount_volume(mount_request()).unwrap();
    assert_eq!(mount.filesystem(), canonical);
    assert_eq!(mount.filesystem().to_string(), FILESYSTEM_UUID);
}

#[test]
fn the_longest_volume_id_and_the_longest_attachment_id_pass() {
    // The limit is part of what a caller is told, so the number stands here
    // and not the constant.
    let longest = "a".repeat(128);
    let attachment = "~".repeat(128);
    let mount = validate_mount_volume(MountVolumeRequest {
        volume_id: longest.clone(),
        attachment_id: attachment.clone(),
        ..mount_request()
    })
    .unwrap();
    assert_eq!(mount.claim().volume_id(), longest);
    assert_eq!(mount.claim().attachment_id(), attachment);
}

/// The time a mount may wait is the caller's to set or to leave out. A time
/// that is given is one that can run: each positive duration passes as it
/// is, up to the longest the wire carries, and a time that is zero, negative
/// or no duration is refused with its own reason before the guest is asked.
#[test]
fn a_mount_carries_the_time_it_may_wait_and_a_time_that_cannot_run_is_refused() {
    let time_left = |seconds, nanos| MountVolumeRequest {
        time_left: Some(prost_types::Duration { seconds, nanos }),
        ..mount_request()
    };

    let no_limit = validate_mount_volume(mount_request()).unwrap();
    assert_eq!(no_limit.time_left(), None);
    for (seconds, nanos, time) in [
        (0, 1, Duration::from_nanos(1)),
        (1, 500_000_000, Duration::from_millis(1500)),
        (
            i64::MAX,
            999_999_999,
            Duration::new(i64::MAX.unsigned_abs(), 999_999_999),
        ),
    ] {
        let mount = validate_mount_volume(time_left(seconds, nanos)).unwrap();
        assert_eq!(mount.time_left(), Some(time));
    }

    for (name, seconds, nanos) in [
        ("zero", 0, 0),
        ("negative seconds", -1, 0),
        ("negative nanoseconds", 1, -1),
        ("a second of nanoseconds", 1, 1_000_000_000),
    ] {
        let (failure, status) = mount_refusal(time_left(seconds, nanos));
        assert_eq!(failure, Some(VolumeFailure::TimeLeftInvalid), "{name}");
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
    }
}

/// Each row has one bad path or subpath. The check refuses it with the
/// reason, code and words a mount request with the same value gets.
#[test]
fn a_mount_check_refuses_a_path_and_a_subpath_as_a_mount_request_does() {
    use VolumeFailure::*;
    let rows: [(&str, &str, Option<&str>, VolumeFailure); 9] = [
        ("empty path", "", None, PathInvalid),
        ("relative path", "data", None, PathInvalid),
        ("parent part", "/data/../etc", None, PathInvalid),
        ("root", "/", None, PathReserved),
        ("system tree", "/etc", None, PathReserved),
        (
            "inside a system tree",
            "/usr/local/data",
            None,
            PathReserved,
        ),
        ("absolute subpath", "/data", Some("/models"), SubpathInvalid),
        ("parent subpath", "/data", Some("../models"), SubpathInvalid),
        ("empty subpath", "/data", Some(""), SubpathInvalid),
    ];
    for (name, path, subpath, expected) in rows {
        let entries = vec![VolumeMountEntry {
            subpath: subpath.map(str::to_string),
            ..entry(path)
        }];
        let check = validate_check_volume_mount(check_of(entries.clone()))
            .expect_err("check should be refused");
        let (failure, mount) = mount_refusal(mount_of(entries));
        assert_eq!(VolumeFailure::from_status(&check), Some(expected), "{name}");
        assert_eq!(failure, Some(expected), "{name}");
        assert_eq!(check.code(), mount.code(), "{name}");
        assert_eq!(check.message(), mount.message(), "{name}");
    }
}

#[test]
fn mount_paths_beside_a_protected_path_are_accepted() {
    for path in ["/etcetera", "/home/user/etc", "/var/lib/data", "/Proc"] {
        let mount = validate_mount_volume(mount_of(vec![entry(path)])).unwrap();
        assert_eq!(mount.places()[0].path().expose(), path);
    }
}

/// The protected path is the last of two entries, so the refusal does not
/// rest on a request with one path.
#[test]
fn every_protected_path_refuses_itself_and_what_is_under_it() {
    for protected in PROTECTED_VOLUME_MOUNT_PATHS {
        for path in [protected.to_string(), format!("{protected}/volume")] {
            for entries in [vec![entry(&path)], vec![entry("/data"), entry(&path)]] {
                let (failure, _) = mount_refusal(mount_of(entries));
                assert_eq!(failure, Some(VolumeFailure::PathReserved), "{path}");
            }
        }
    }
}

// The paths are written out here and not read from the constant. The test
// above walks the constant, so it still passes when a path is taken off the
// list and cannot show that a volume may now be mounted there.
#[test]
fn the_protected_paths_are_the_ones_written_in_this_test() {
    assert_eq!(
        PROTECTED_VOLUME_MOUNT_PATHS,
        [
            "/bin", "/boot", "/dev", "/etc", "/lib", "/lib64", "/proc", "/run", "/sbin", "/sys",
            "/usr",
        ]
    );
}

#[test]
fn mount_refusals_do_not_repeat_guest_paths() {
    for entries in [
        vec![entry("/customer-project/../etc")],
        vec![entry("/etc/customer-project")],
        vec![subpath_entry("/data", "../customer-project")],
        vec![
            entry("/customer-project"),
            entry("/customer-project/customer-project"),
        ],
    ] {
        let (_, status) = mount_refusal(mount_of(entries));
        assert!(!status.message().contains("customer-project"));
    }
}

fn unmount_request() -> UnmountVolumeRequest {
    UnmountVolumeRequest {
        slot: 3,
        volume_id: VOLUME_ID.to_string(),
        vm_run_id: VM_RUN_ID.to_string(),
        attachment_id: ATTACHMENT_ID.to_string(),
        time_left: None,
        filesystem_uuid: None,
    }
}

/// An unmount can name the file system it expects. One that names none asks
/// for no compare, and a name that is no canonical UUID is refused, not taken
/// for none.
#[test]
fn an_unmount_carries_the_file_system_it_names_and_refuses_a_malformed_one() {
    let unmount = |filesystem_uuid: Option<String>| {
        validate_unmount_volume(UnmountVolumeRequest {
            filesystem_uuid,
            ..unmount_request()
        })
    };
    let canonical = uuid::Uuid::parse_str(FILESYSTEM_UUID).unwrap();

    assert_eq!(unmount(None).unwrap().filesystem(), None);
    let named = unmount(Some(FILESYSTEM_UUID.to_owned())).unwrap();
    assert_eq!(named.filesystem(), Some(canonical));

    for (name, malformed) in [
        ("empty", String::new()),
        ("a label", "data".to_owned()),
        ("nil", uuid::Uuid::nil().to_string()),
        ("upper case", FILESYSTEM_UUID.to_uppercase()),
    ] {
        let status = unmount(Some(malformed)).expect_err(name);
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::FilesystemUuidInvalid),
            "{name}"
        );
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
    }
}

/// A check and an unmount carry the time they may wait as a mount does, and
/// refuse the times that a mount refuses, with the same reason.
#[test]
fn a_check_and_an_unmount_carry_the_time_they_may_wait_as_a_mount_does() {
    let time = |seconds, nanos| Some(prost_types::Duration { seconds, nanos });
    let check = |time_left| {
        validate_check_volume_mount(CheckVolumeMountRequest {
            time_left,
            ..check_of(vec![entry("/data")])
        })
        .map(|check| check.time_left())
    };
    let unmount = |time_left| {
        validate_unmount_volume(UnmountVolumeRequest {
            time_left,
            ..unmount_request()
        })
        .map(|unmount| unmount.time_left())
    };

    assert_eq!(check(None).unwrap(), None);
    assert_eq!(unmount(None).unwrap(), None);
    let longest = Duration::new(i64::MAX.unsigned_abs(), 999_999_999);
    for (seconds, nanos, expected) in [
        (0, 1, Duration::from_nanos(1)),
        (i64::MAX, 999_999_999, longest),
    ] {
        assert_eq!(check(time(seconds, nanos)).unwrap(), Some(expected));
        assert_eq!(unmount(time(seconds, nanos)).unwrap(), Some(expected));
    }

    for (name, seconds, nanos) in [
        ("zero", 0, 0),
        ("negative seconds", -1, 0),
        ("negative nanoseconds", 1, -1),
        ("a second of nanoseconds", 1, 1_000_000_000),
    ] {
        let refusals = [
            check(time(seconds, nanos)).expect_err("a check"),
            unmount(time(seconds, nanos)).expect_err("an unmount"),
        ];
        for status in refusals {
            let failure = VolumeFailure::from_status(&status);
            assert_eq!(failure, Some(VolumeFailure::TimeLeftInvalid), "{name}");
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
        }
    }
}

#[test]
fn unmount_request_becomes_a_checked_unmount() {
    let unmount = validate_unmount_volume(unmount_request()).unwrap();
    assert_eq!(unmount.slot(), 3);
    assert_eq!(unmount.claim().volume_id(), VOLUME_ID);
    assert_eq!(unmount.claim().vm_run_id(), VM_RUN_ID);
    assert_eq!(unmount.claim().attachment_id(), ATTACHMENT_ID);
}

/// The volume id and the attachment id of an unmount are refused as those of a
/// mount are, so the two calls name a volume in one way.
#[test]
fn an_unmount_request_names_its_volume_and_attachment_as_a_mount_does() {
    use VolumeFailure::*;
    type Change = fn(&mut String, &mut String);
    let rows: [(&str, Change, VolumeFailure); 8] = [
        ("missing volume id", |id, _| id.clear(), VolumeIdInvalid),
        (
            "volume id over the byte bound",
            |id, _| *id = "a".repeat(MAX_VOLUME_ID_BYTES + 1),
            VolumeIdInvalid,
        ),
        (
            "volume id with a space",
            |id, _| *id = "volume a".into(),
            VolumeIdInvalid,
        ),
        (
            "missing attachment id",
            |_, id| id.clear(),
            AttachmentIdInvalid,
        ),
        (
            "attachment id over the byte bound",
            |_, id| *id = "a".repeat(129),
            AttachmentIdInvalid,
        ),
        (
            "attachment id with a space",
            |_, id| *id = "attachment a".into(),
            AttachmentIdInvalid,
        ),
        (
            "attachment id with a control character",
            |_, id| *id = "attachment\n".into(),
            AttachmentIdInvalid,
        ),
        (
            "attachment id outside ASCII",
            |_, id| *id = "attachm\u{e9}nt".into(),
            AttachmentIdInvalid,
        ),
    ];
    for (name, change, expected) in rows {
        let mut unmount = unmount_request();
        change(&mut unmount.volume_id, &mut unmount.attachment_id);
        let mut mount = mount_request();
        change(&mut mount.volume_id, &mut mount.attachment_id);

        let unmount = validate_unmount_volume(unmount).expect_err(name);
        let (failure, mount) = mount_refusal(mount);

        assert_eq!(
            VolumeFailure::from_status(&unmount),
            Some(expected),
            "{name}"
        );
        assert_eq!(failure, Some(expected), "{name}");
        assert_eq!(unmount.code(), mount.code(), "{name}");
        assert_eq!(unmount.message(), mount.message(), "{name}");
    }
}

/// Each row is a subpath that is refused for another cause. The words are
/// the same, so they say nothing of the subpath.
#[test]
fn every_refused_subpath_answers_the_same_words() {
    for subpath in ["/models", "../models", "models/..", "", ".", "./", "a\nb"] {
        let (failure, status) = mount_refusal(mount_of(vec![subpath_entry("/data", subpath)]));

        assert_eq!(failure, Some(VolumeFailure::SubpathInvalid), "{subpath:?}");
        assert_eq!(
            status.message(),
            "volume subpath must be relative, bounded, control-free, and traversal-free",
            "{subpath:?}"
        );
    }
}
