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

fn mount_request() -> MountVolumeRequest {
    MountVolumeRequest {
        vm_run_id: String::new(),
        slot: 2,
        path: "/data".to_string(),
        access: volumes::VolumeAccess::Write as i32,
        subpath: None,
        filesystem_uuid: FILESYSTEM_UUID.to_string(),
    }
}

fn mount_refusal(request: MountVolumeRequest) -> (Option<VolumeFailure>, Status) {
    let status = validate_mount_volume(request).expect_err("request should be refused");
    (VolumeFailure::from_status(&status), status)
}

#[test]
fn mount_request_becomes_a_checked_mount() {
    let root = validate_mount_volume(mount_request()).unwrap();
    assert_eq!(root.slot(), 2);
    assert_eq!(root.path().expose(), "/data");
    assert_eq!(root.access(), VolumeAccess::Write);
    assert_eq!(root.subpath(), None);
    assert_eq!(
        root.filesystem(),
        uuid::Uuid::parse_str(FILESYSTEM_UUID).unwrap()
    );

    let inner = validate_mount_volume(MountVolumeRequest {
        path: "/data//cache/./".to_string(),
        access: volumes::VolumeAccess::Read as i32,
        subpath: Some("./models//v1/".to_string()),
        ..mount_request()
    })
    .unwrap();
    assert_eq!(inner.path().expose(), "/data/cache");
    assert_eq!(inner.access(), VolumeAccess::Read);
    assert_eq!(
        inner.subpath().map(RelativeGuestPath::expose),
        Some("models/v1")
    );
}

#[test]
fn mount_request_refusals_name_one_stable_reason() {
    use VolumeFailure::*;
    type Change = fn(&mut MountVolumeRequest);
    let cases: [(&str, Change, VolumeFailure); 18] = [
        ("unspecified access", |r| r.access = 0, AccessInvalid),
        ("unknown access", |r| r.access = 99, AccessInvalid),
        ("empty path", |r| r.path.clear(), PathInvalid),
        ("relative path", |r| r.path = "data".into(), PathInvalid),
        (
            "parent part",
            |r| r.path = "/data/../etc".into(),
            PathInvalid,
        ),
        (
            "control character",
            |r| r.path = "/da\nta".into(),
            PathInvalid,
        ),
        (
            "path over the byte bound",
            |r| r.path = format!("/{}", "a/".repeat(2048)),
            PathInvalid,
        ),
        ("root", |r| r.path = "/".into(), PathReserved),
        (
            "root after cleaning",
            |r| r.path = "/./".into(),
            PathReserved,
        ),
        ("system tree", |r| r.path = "/etc".into(), PathReserved),
        (
            "inside a system tree",
            |r| r.path = "/usr/local/data".into(),
            PathReserved,
        ),
        (
            "kernel file system",
            |r| r.path = "/proc/1".into(),
            PathReserved,
        ),
        (
            "absolute subpath",
            |r| r.subpath = Some("/models".into()),
            SubpathInvalid,
        ),
        (
            "parent subpath",
            |r| r.subpath = Some("../models".into()),
            SubpathInvalid,
        ),
        (
            "empty subpath",
            |r| r.subpath = Some(String::new()),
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
fn mount_paths_beside_a_protected_path_are_accepted() {
    for path in ["/etcetera", "/home/user/etc", "/var/lib/data", "/Proc"] {
        let mount = validate_mount_volume(MountVolumeRequest {
            path: path.to_string(),
            ..mount_request()
        })
        .unwrap();
        assert_eq!(mount.path().expose(), path);
    }
}

#[test]
fn every_protected_path_refuses_itself_and_what_is_under_it() {
    for protected in PROTECTED_VOLUME_MOUNT_PATHS {
        for path in [protected.to_string(), format!("{protected}/volume")] {
            let (failure, _) = mount_refusal(MountVolumeRequest {
                path: path.clone(),
                ..mount_request()
            });
            assert_eq!(failure, Some(VolumeFailure::PathReserved), "{path}");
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
    for request in [
        MountVolumeRequest {
            path: "/customer-project/../etc".to_string(),
            ..mount_request()
        },
        MountVolumeRequest {
            path: "/etc/customer-project".to_string(),
            ..mount_request()
        },
        MountVolumeRequest {
            subpath: Some("../customer-project".to_string()),
            ..mount_request()
        },
    ] {
        let (_, status) = mount_refusal(request);
        assert!(!status.message().contains("customer-project"));
    }
}

#[test]
fn unmount_request_becomes_a_checked_unmount() {
    let unmount = validate_unmount_volume(UnmountVolumeRequest {
        vm_run_id: String::new(),
        slot: 3,
        path: "/data/cache/".to_string(),
    })
    .unwrap();
    assert_eq!(unmount.slot(), 3);
    assert_eq!(unmount.path().expose(), "/data/cache");
}

#[test]
fn unmount_request_refuses_a_path_no_volume_can_be_mounted_at() {
    for (path, expected) in [
        ("data", VolumeFailure::PathInvalid),
        ("/data/..", VolumeFailure::PathInvalid),
        ("/", VolumeFailure::PathReserved),
        ("/proc", VolumeFailure::PathReserved),
    ] {
        let status = validate_unmount_volume(UnmountVolumeRequest {
            vm_run_id: String::new(),
            slot: 3,
            path: path.to_string(),
        })
        .expect_err(path);
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(expected),
            "{path}"
        );
    }
}
