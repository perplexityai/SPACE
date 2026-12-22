use uuid::Uuid;

use super::MountAdmissionError::{
    AccessUnsupported, InvalidPolicy, PathInvalid, PathOverlap, PathReserved, SubpathInvalid,
};
use super::*;

/// A stand-in for the deployment's list, which arrives later as policy data.
const PROTECTED: &[&str] = &[
    "/proc",
    "/sys",
    "/dev",
    "/run",
    "/var/run",
    "/var/lib/spaced",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/space",
    "/tmp/.X11-unix",
    "/tmp/.ICE-unix",
    "/home/user/.ssh",
    "/root/.ssh",
];
const POLICY: MountAdmissionPolicy<'static> = MountAdmissionPolicy {
    protected_paths: PROTECTED,
};

fn volume(number: u128) -> PublicVolumeId {
    PublicVolumeId::from_uuid(Uuid::from_u128(number))
}

fn mount(path: &str) -> RequestedMount<'_> {
    RequestedMount {
        volume_id: volume(1),
        path,
        subpath: None,
        access: MountAccess::Write,
    }
}

fn admit(mounts: &[RequestedMount<'_>]) -> Result<Vec<AdmittedMount>, MountAdmissionError> {
    admit_volume_mounts(mounts, &POLICY).map(|admitted| admitted.iter().cloned().collect())
}

/// The error for `[/data, second]`. `[/data, /work]` is admitted, so `second`
/// is the only thing wrong.
fn rejection(second: RequestedMount<'_>) -> MountAdmissionError {
    admit(&[mount("/data"), mount("/work")]).unwrap();
    admit(&[mount("/data"), second]).unwrap_err()
}

fn paths(admitted: &[AdmittedMount]) -> Vec<&str> {
    admitted.iter().map(|mount| mount.path().expose()).collect()
}

#[test]
fn admit_returns_canonical_mounts_in_input_order() {
    let first = RequestedMount {
        volume_id: volume(2),
        subpath: Some("./raw//in/"),
        ..mount("/work/")
    };
    let admitted = admit(&[first, mount("/data")]).unwrap();
    assert_eq!(paths(&admitted), ["/work", "/data"]);
    assert_eq!(admitted[0].volume_id(), volume(2));
    assert_eq!(admitted[1].volume_id(), volume(1));
    let subpath = admitted[0].subpath().unwrap();
    assert_eq!(subpath.expose(), "raw/in");
    assert_eq!(admitted[1].subpath(), None);
    assert_eq!(admitted[0].access(), MountAccess::Write);

    assert_eq!(admit(&[]), Ok(Vec::new()));
}

#[test]
fn admit_rejects_a_path_that_is_not_absolute() {
    for path in ["", "work", "./work", "~/work", "C:/work"] {
        let error = rejection(mount(path));
        assert_eq!(error, PathInvalid { index: 1 }, "{path:?}");
        assert_eq!(error.reason(), Some(MountRejectReason::PathInvalid));
        assert_eq!(
            error.to_string(),
            "mounts[1].path is not a valid absolute path"
        );
        assert_eq!(error.field().as_deref(), Some("mounts[1].path"));
    }
}

#[test]
fn admit_rejects_parent_dir_segments_without_resolving_them() {
    for path in ["/work/..", "/work/../other", "/../work"] {
        assert_eq!(rejection(mount(path)), PathInvalid { index: 1 }, "{path}");
    }
    admit(&[mount("/data"), mount("/..work"), mount("/wo..rk")]).unwrap();
}

/// Text that is not UTF-8 cannot be a `&str`; the JSON layer refuses it first.
#[test]
fn admit_rejects_control_characters_and_over_long_paths() {
    let longest = format!("/{}", "x".repeat(255)).repeat(16);
    assert_eq!(longest.len(), 4096);
    admit(&[mount("/data"), mount(&longest)]).unwrap();

    let too_long = format!("{longest}/");
    let long_name = format!("/work/{}", "x".repeat(256));
    for path in ["/wo\0rk", "/wo\nrk", "/wo\u{7f}rk", &too_long, &long_name] {
        assert_eq!(rejection(mount(path)), PathInvalid { index: 1 });
    }
}

/// The 255 limit counts bytes. `é` is 2 bytes, so 128 of them are 128 chars
/// but 256 bytes.
#[test]
fn admit_counts_component_bytes_not_chars() {
    let fits = format!("{}x", "é".repeat(127));
    let over = "é".repeat(128);
    assert_eq!(
        (fits.len(), over.len(), over.chars().count()),
        (255, 256, 128)
    );
    let subpath = |subpath| RequestedMount {
        subpath: Some(subpath),
        ..mount("/work")
    };

    let admitted = admit(&[mount(&format!("/data/{fits}")), subpath(&fits)]).unwrap();
    assert_eq!(admitted[0].path().expose(), format!("/data/{fits}"));
    assert_eq!(admitted[1].subpath().unwrap().expose(), fits);
    assert_eq!(
        rejection(mount(&format!("/work/{over}"))),
        PathInvalid { index: 1 }
    );
    assert_eq!(rejection(subpath(&over)), SubpathInvalid { index: 1 });
}

#[test]
fn admit_rejects_a_leading_double_slash() {
    assert_eq!(rejection(mount("//work")), PathInvalid { index: 1 });
    let admitted = admit(&[mount("/data"), mount("/work//in")]).unwrap();
    assert_eq!(paths(&admitted), ["/data", "/work/in"]);
}

#[test]
fn admit_normalizes_dots_and_slashes_before_comparing() {
    let admitted = admit(&[mount("/data/"), mount("/work/./in//")]).unwrap();
    assert_eq!(paths(&admitted), ["/data", "/work/in"]);
    assert_eq!(
        rejection(mount("/data/.")),
        PathOverlap { index: 1, other: 0 }
    );
    assert_eq!(rejection(mount("/etc/./")), PathReserved { index: 1 });
}

#[test]
fn admit_rejects_two_mounts_at_one_path() {
    let error = rejection(mount("/data"));
    assert_eq!(error, PathOverlap { index: 1, other: 0 });
    assert_eq!(error.reason(), Some(MountRejectReason::PathOverlap));
    assert_eq!(error.field().as_deref(), Some("mounts[1].path"));
}

#[test]
fn admit_rejects_nested_mounts_and_names_the_later_entry() {
    for (first, last) in [("/data", "/data/in"), ("/data/in", "/data")] {
        let error = admit(&[mount(first), mount("/work"), mount(last)]).unwrap_err();
        assert_eq!(error, PathOverlap { index: 2, other: 0 });
        assert_eq!(error.field().as_deref(), Some("mounts[2].path"));
    }
}

#[test]
fn admit_compares_whole_components_and_case() {
    let similar = [
        "/data",
        "/database",
        "/dat",
        "/Data",
        "/process",
        "/Etc",
        "/tmp/.X11-unix2",
    ];
    admit(&similar.map(mount)).unwrap();
}

#[test]
fn admit_rejects_each_protected_path() {
    for path in PROTECTED {
        let error = rejection(mount(path));
        assert_eq!(error, PathReserved { index: 1 }, "{path}");
        assert_eq!(error.reason(), Some(MountRejectReason::PathReserved));
        assert_eq!(error.field().as_deref(), Some("mounts[1].path"));
    }
}

#[test]
fn admit_rejects_a_path_under_each_protected_path() {
    for path in PROTECTED {
        let child = format!("{path}/in/deep");
        assert_eq!(
            rejection(mount(&child)),
            PathReserved { index: 1 },
            "{child}"
        );
    }
}

#[test]
fn admit_rejects_a_path_that_contains_a_protected_path() {
    for path in PROTECTED {
        let mut parent = *path;
        while let Some((head, _)) = parent.rsplit_once('/') {
            parent = head;
            let candidate = if head.is_empty() { "/" } else { head };
            let error = rejection(mount(candidate));
            assert_eq!(error, PathReserved { index: 1 }, "{candidate}");
        }
    }
    // No special case: under this list `/tmp` and `/home/user` each contain a
    // protected path, and are refused like any other parent.
    for path in ["/tmp", "/home/user"] {
        assert_eq!(rejection(mount(path)), PathReserved { index: 1 });
    }
}

#[test]
fn admit_reserves_only_the_root_when_the_policy_is_empty() {
    let policy = MountAdmissionPolicy {
        protected_paths: &[],
    };
    for root in ["/", "/.", "/./"] {
        assert_eq!(
            admit_volume_mounts(&[mount(root)], &policy),
            Err(PathReserved { index: 0 })
        );
    }
    admit_volume_mounts(
        &PROTECTED.iter().map(|path| mount(path)).collect::<Vec<_>>(),
        &policy,
    )
    .unwrap();
}

#[test]
fn admit_accepts_ordinary_paths_under_the_fixture_policy() {
    let ordinary = [
        "/data",
        "/home/user/workspace",
        "/tmp/data",
        "/mnt/x",
        "/opt/x",
    ];
    admit(&ordinary.map(mount)).unwrap();
}

#[test]
fn admit_rejects_a_subpath_that_is_not_relative_or_has_parent_dir() {
    let too_long = "x/".repeat(2049);
    for subpath in [
        "/raw",
        "..",
        "raw/../out",
        "../raw",
        "",
        ".",
        "./",
        "raw\0",
        "C:raw",
        "./C:raw",
        &too_long,
    ] {
        let error = rejection(RequestedMount {
            subpath: Some(subpath),
            ..mount("/work")
        });
        assert_eq!(error, SubpathInvalid { index: 1 }, "{subpath:?}");
        assert_eq!(error.reason(), Some(MountRejectReason::SubpathInvalid));
        assert_eq!(
            error.to_string(),
            "mounts[1].subpath is not a valid relative path"
        );
        assert_eq!(error.field().as_deref(), Some("mounts[1].subpath"));
    }
}

/// Subpaths are not compared: one volume may be mounted at several paths, even
/// with the same subpath.
#[test]
fn admit_allows_two_subpaths_of_one_volume_at_different_paths() {
    let entry = |path, subpath| RequestedMount {
        subpath,
        ..mount(path)
    };
    let admitted = admit(&[
        entry("/in", Some("raw")),
        entry("/out", Some("out")),
        entry("/again", Some("raw")),
        entry("/whole", None),
    ])
    .unwrap();
    assert!(admitted.iter().all(|mount| mount.volume_id() == volume(1)));
    let subpaths: Vec<_> = admitted
        .iter()
        .map(|mount| mount.subpath().map(RelativeGuestPath::expose))
        .collect();
    assert_eq!(subpaths, [Some("raw"), Some("out"), Some("raw"), None]);
}

#[test]
fn admit_rejects_read_access() {
    let error = rejection(RequestedMount {
        access: MountAccess::Read,
        ..mount("/work")
    });
    assert_eq!(error, AccessUnsupported { index: 1 });
    assert_eq!(error.reason(), None);
    assert_eq!(error.field().as_deref(), Some("mounts[1].access"));
}

#[test]
fn admit_reports_a_bad_policy_entry_as_a_server_error() {
    for bad in ["relative", "", "/a/../b", "//a"] {
        let policy = MountAdmissionPolicy {
            protected_paths: &["/etc", bad],
        };
        let error = admit_volume_mounts(&[mount("/data")], &policy).unwrap_err();
        assert_eq!(error, InvalidPolicy { index: 1 }, "{bad:?}");
        assert_eq!(error.reason(), None);
        assert_eq!(error.field(), None);
    }
}

#[test]
fn admit_checks_access_and_subpaths_before_any_path() {
    let bad_path = mount("relative");
    let bad_subpath = RequestedMount {
        subpath: Some(".."),
        ..mount("/work")
    };
    let read = RequestedMount {
        access: MountAccess::Read,
        ..mount("/in")
    };
    assert_eq!(
        admit(&[bad_path, bad_subpath, read]),
        Err(SubpathInvalid { index: 1 })
    );
    assert_eq!(
        admit(&[bad_path, read, bad_subpath]),
        Err(AccessUnsupported { index: 1 })
    );
    assert_eq!(
        admit(&[bad_path, mount("/work")]),
        Err(PathInvalid { index: 0 })
    );
}

/// A client matches on the wire strings: each variant keeps its string, and
/// only these strings parse.
#[test]
fn mount_reject_reasons_round_trip_through_their_wire_strings() {
    let wire = |reason| match reason {
        MountRejectReason::PathInvalid => "volume_path_invalid",
        MountRejectReason::PathOverlap => "volume_path_overlap",
        MountRejectReason::PathReserved => "volume_path_reserved",
        MountRejectReason::SubpathInvalid => "volume_subpath_invalid",
    };
    for (i, reason) in MountRejectReason::ALL.into_iter().enumerate() {
        assert!(!MountRejectReason::ALL[..i].contains(&reason), "{reason:?}");
        assert_eq!(reason.as_str(), wire(reason));
        assert_eq!(reason.to_string(), wire(reason));
        assert_eq!(wire(reason).parse(), Ok(reason));
    }
    for unknown in ["", "Volume_Path_Invalid", "volume_path_invalid ", "invalid"] {
        assert_eq!(
            unknown.parse::<MountRejectReason>(),
            Err(UnknownMountRejectReason)
        );
    }
}

/// U+202E (right-to-left override) is accepted in a path. No error text, and
/// no `Debug` of a requested or admitted mount, carries what the caller sent.
#[test]
fn admission_error_never_echoes_the_path_or_subpath() {
    admit(&[mount("/data"), mount("/customer\u{202e}-secret")]).unwrap();

    let errors = [
        rejection(mount("customer-secret")),
        rejection(mount("/etc/customer-secret")),
        rejection(mount("/data/customer-secret")),
        rejection(RequestedMount {
            subpath: Some("/customer-secret"),
            ..mount("/work")
        }),
    ];
    assert_eq!(
        errors.map(|error| error.reason()),
        [
            Some(MountRejectReason::PathInvalid),
            Some(MountRejectReason::PathReserved),
            Some(MountRejectReason::PathOverlap),
            Some(MountRejectReason::SubpathInvalid)
        ]
    );
    for error in errors {
        let field = error.field().unwrap();
        for text in [error.to_string(), format!("{error:?}"), field] {
            assert!(!text.contains("secret"), "{text}");
        }
    }

    let requested = RequestedMount {
        subpath: Some("customer-secret"),
        ..mount("/customer-secret")
    };
    let text = format!("{requested:?}");
    assert!(!text.contains("secret"), "{text}");
    assert!(
        text.contains(r#"path: <redacted>, subpath: Some(<redacted>)"#),
        "{text}"
    );
    let admitted = admit(&[requested]).unwrap();
    assert!(!format!("{admitted:?}").contains("secret"));
}

/// What a caller reads from an admitted result: how many entries it has, and
/// the entries in the order of the requested list.
#[test]
fn admitted_len_is_empty_and_iter_follow_the_requested_order() {
    let entry = |number, path| RequestedMount {
        volume_id: volume(number),
        ..mount(path)
    };
    let requested = [entry(3, "/work"), entry(1, "/data"), entry(2, "/logs")];
    let admitted = admit_volume_mounts(&requested, &POLICY).unwrap();
    assert_eq!(admitted.len(), 3);
    assert!(!admitted.is_empty());
    let order: Vec<_> = admitted
        .iter()
        .map(|mount| (mount.volume_id(), mount.path().expose()))
        .collect();
    assert_eq!(
        order,
        [
            (volume(3), "/work"),
            (volume(1), "/data"),
            (volume(2), "/logs")
        ]
    );
}

#[test]
fn admitting_an_empty_list_gives_an_empty_collection() {
    let admitted = admit_volume_mounts(&[], &POLICY).unwrap();
    assert!(admitted.is_empty());
    assert_eq!(admitted.len(), 0);
    assert_eq!(admitted.iter().next(), None);
}

/// Each getter returns its own field. The entries are built here, inside the
/// module: admission accepts only write access, so admitted entries alone
/// could not tell `access()` from a constant.
#[test]
fn admitted_mount_getters_return_the_fields() {
    let entry = AdmittedMount {
        volume_id: volume(7),
        path: "/work/in".parse().unwrap(),
        subpath: Some("raw/in".parse().unwrap()),
        access: MountAccess::Read,
    };
    assert_eq!(entry.volume_id(), volume(7));
    assert_eq!(entry.path().expose(), "/work/in");
    assert_eq!(
        entry.subpath().map(RelativeGuestPath::expose),
        Some("raw/in")
    );
    assert_eq!(entry.access(), MountAccess::Read);

    let root = AdmittedMount {
        volume_id: volume(8),
        path: "/data".parse().unwrap(),
        subpath: None,
        access: MountAccess::Write,
    };
    assert_eq!(root.volume_id(), volume(8));
    assert_eq!(root.path().expose(), "/data");
    assert_eq!(root.subpath(), None);
    assert_eq!(root.access(), MountAccess::Write);
}

/// The existing redaction test formats entries; this formats the collection.
#[test]
fn admitted_collection_debug_never_echoes_the_path_or_subpath() {
    let requested = RequestedMount {
        subpath: Some("customer-secret"),
        ..mount("/customer-secret")
    };
    let admitted = admit_volume_mounts(&[requested], &POLICY).unwrap();
    let text = format!("{admitted:?}");
    assert!(!text.contains("secret"), "{text}");
}
