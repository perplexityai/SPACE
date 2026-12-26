use uuid::Uuid;

use super::MountAdmissionError::{
    AccessUnsupported, InvalidPolicy, PathInvalid, PathOverlap, PathReserved,
    SourceFieldContainsNul, SourceFieldEmpty, SourceFieldTooLong, SourceUnsupported,
    SubpathInvalid,
};
use super::MountSourceField as Field;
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
const ALL_TYPES: &[MountSourceType] = &[
    MountSourceType::Volume,
    MountSourceType::Local,
    MountSourceType::ObjectStore,
];

const fn serving(served_source_types: &'static [MountSourceType]) -> MountAdmissionPolicy<'static> {
    MountAdmissionPolicy {
        protected_paths: PROTECTED,
        served_source_types,
    }
}

/// What the cloud passes: volumes only.
const POLICY: MountAdmissionPolicy<'static> = serving(&[MountSourceType::Volume]);
const SERVES_ALL: MountAdmissionPolicy<'static> = serving(ALL_TYPES);

/// Each capped source field with its JSON name and its cap in bytes.
const CAPS: [(Field, &str, usize); 4] = [
    (Field::HostPath, "host_path", 4096),
    (Field::Bucket, "bucket", 63),
    (Field::Prefix, "prefix", 1024),
    (Field::CredentialReferenceId, "credential_reference_id", 64),
];

fn volume(number: u128) -> MountSource {
    MountSource::Volume {
        volume_id: PublicVolumeId::from_uuid(Uuid::from_u128(number)),
    }
}

fn local(host_path: &str) -> MountSource {
    MountSource::Local {
        host_path: host_path.to_owned(),
    }
}

fn object_store(bucket: &str, prefix: &str, credential_reference_id: &str) -> MountSource {
    MountSource::ObjectStore {
        bucket: bucket.to_owned(),
        prefix: prefix.to_owned(),
        credential_reference_id: credential_reference_id.to_owned(),
    }
}

/// A source that is inside every cap but for `value` in `field`.
fn source_with(field: Field, value: &str) -> MountSource {
    match field {
        Field::HostPath => local(value),
        Field::Bucket => object_store(value, "org-1/", "reference-1"),
        Field::Prefix => object_store("example-bucket", value, "reference-1"),
        Field::CredentialReferenceId => object_store("example-bucket", "org-1/", value),
    }
}

fn one_source_of_each_type() -> [MountSource; 3] {
    let object_store = object_store("example-bucket", "org-1/", "reference-1");
    [volume(1), local("/srv/data"), object_store]
}

fn mount(path: &str) -> RequestedMount {
    RequestedMount {
        path: path.to_owned(),
        access: MountAccess::Write,
        subpath: None,
        source: volume(1),
    }
}

fn subpath(subpath: &str) -> RequestedMount {
    RequestedMount {
        subpath: Some(subpath.to_owned()),
        ..mount("/work")
    }
}

fn with_source(source: MountSource) -> RequestedMount {
    RequestedMount {
        source,
        ..mount("/work")
    }
}

fn read_only(mount: RequestedMount) -> RequestedMount {
    RequestedMount {
        access: MountAccess::Read,
        ..mount
    }
}

fn admit(mounts: &[RequestedMount]) -> Result<Vec<AdmittedMount>, MountAdmissionError> {
    admit_volume_mounts(mounts, &POLICY).map(|admitted| admitted.iter().cloned().collect())
}

/// The error for `[/data, second]`. `[/data, /work]` is admitted, so `second`
/// is the only thing wrong.
fn rejection(second: RequestedMount) -> MountAdmissionError {
    admit(&[mount("/data"), mount("/work")]).unwrap();
    admit(&[mount("/data"), second]).unwrap_err()
}

/// As [`rejection`], under a policy that serves every source type.
fn rejection_when_all_served(second: RequestedMount) -> MountAdmissionError {
    admit_volume_mounts(&[mount("/data"), mount("/work")], &SERVES_ALL).unwrap();
    admit_volume_mounts(&[mount("/data"), second], &SERVES_ALL).unwrap_err()
}

fn paths(admitted: &[AdmittedMount]) -> Vec<&str> {
    admitted.iter().map(|mount| mount.path().expose()).collect()
}

#[test]
fn admit_returns_canonical_mounts_in_input_order() {
    let first = RequestedMount {
        source: volume(2),
        subpath: Some("./raw//in/".to_owned()),
        ..mount("/work/")
    };
    let admitted = admit(&[first, mount("/data")]).unwrap();
    assert_eq!(paths(&admitted), ["/work", "/data"]);
    assert_eq!(admitted[0].source(), &volume(2));
    assert_eq!(admitted[1].source(), &volume(1));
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
/// The length limit is of the canonical form, which is what is stored.
#[test]
fn admit_rejects_control_characters_and_over_long_paths() {
    let longest = format!("/{}", "x".repeat(255)).repeat(4);
    assert_eq!(longest.len(), 1024);
    let trailing_slash = format!("{longest}/");
    admit(&[mount("/data"), mount(&trailing_slash)]).unwrap();

    let three = format!("/{}", "x".repeat(255)).repeat(3);
    let too_long = format!("{three}/{}/y", "x".repeat(254));
    assert_eq!(too_long.len(), 1025);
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
        ..POLICY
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
        let error = rejection(self::subpath(subpath));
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
    let entry = |path, subpath: Option<&str>| RequestedMount {
        subpath: subpath.map(str::to_owned),
        ..mount(path)
    };
    let admitted = admit(&[
        entry("/in", Some("raw")),
        entry("/out", Some("out")),
        entry("/again", Some("raw")),
        entry("/whole", None),
    ])
    .unwrap();
    assert!(admitted.iter().all(|mount| mount.source() == &volume(1)));
    let subpaths: Vec<_> = admitted
        .iter()
        .map(|mount| mount.subpath().map(RelativeGuestPath::expose))
        .collect();
    assert_eq!(subpaths, [Some("raw"), Some("out"), Some("raw"), None]);
}

#[test]
fn admit_rejects_read_access() {
    let error = rejection(read_only(mount("/work")));
    assert_eq!(error, AccessUnsupported { index: 1 });
    assert_eq!(error.reason(), None);
    assert_eq!(error.field().as_deref(), Some("mounts[1].access"));
}

#[test]
fn admit_reports_a_bad_policy_entry_as_a_server_error() {
    for bad in ["relative", "", "/a/../b", "//a"] {
        let policy = MountAdmissionPolicy {
            protected_paths: &["/etc", bad],
            ..POLICY
        };
        let error = admit_volume_mounts(&[mount("/data")], &policy).unwrap_err();
        assert_eq!(error, InvalidPolicy { index: 1 }, "{bad:?}");
        assert_eq!(error.reason(), None);
        assert_eq!(error.field(), None);
    }
}

#[test]
fn admit_checks_access_and_subpaths_before_any_path() {
    let bad_path = || mount("relative");
    let bad_subpath = || subpath("..");
    let read = || read_only(mount("/in"));
    assert_eq!(
        admit(&[bad_path(), bad_subpath(), read()]),
        Err(SubpathInvalid { index: 1 })
    );
    assert_eq!(
        admit(&[bad_path(), read(), bad_subpath()]),
        Err(AccessUnsupported { index: 1 })
    );
    assert_eq!(
        admit(&[bad_path(), mount("/work")]),
        Err(PathInvalid { index: 0 })
    );
}

/// A client matches on the wire strings: each variant keeps its string, and
/// only these strings parse.
#[test]
fn mount_reject_reasons_round_trip_through_their_wire_strings() {
    let wire = |reason| match reason {
        MountRejectReason::SourceUnsupported => "mount_source_unsupported",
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

/// The new reason is in the list that parsing reads.
#[test]
fn mount_source_unsupported_is_a_reason_that_parses_from_its_wire_string() {
    let reason = MountRejectReason::SourceUnsupported;
    assert_eq!(reason.as_str(), "mount_source_unsupported");
    assert_eq!("mount_source_unsupported".parse(), Ok(reason));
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
        rejection(subpath("/customer-secret")),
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
        subpath: Some("customer-secret".to_owned()),
        ..mount("/customer-secret")
    };
    let text = format!("{requested:?}");
    assert!(!text.contains("secret"), "{text}");
    assert!(text.contains("path: <redacted>, "), "{text}");
    assert!(text.contains("subpath: Some(<redacted>), "), "{text}");
    let admitted = admit(&[requested]).unwrap();
    assert!(!format!("{admitted:?}").contains("secret"));
}

/// What a caller reads from an admitted result: how many entries it has, and
/// the entries in the order of the requested list.
#[test]
fn admitted_len_is_empty_and_iter_follow_the_requested_order() {
    let entry = |number, path| RequestedMount {
        source: volume(number),
        ..mount(path)
    };
    let requested = [entry(3, "/work"), entry(1, "/data"), entry(2, "/logs")];
    let admitted = admit_volume_mounts(&requested, &POLICY).unwrap();
    assert_eq!(admitted.len(), 3);
    assert!(!admitted.is_empty());
    let order: Vec<_> = admitted
        .iter()
        .map(|mount| (mount.source().clone(), mount.path().expose()))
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
        source: local("/srv/data"),
        path: "/work/in".parse().unwrap(),
        subpath: Some("raw/in".parse().unwrap()),
        access: MountAccess::Read,
    };
    assert_eq!(entry.source(), &local("/srv/data"));
    assert_eq!(entry.path().expose(), "/work/in");
    assert_eq!(
        entry.subpath().map(RelativeGuestPath::expose),
        Some("raw/in")
    );
    assert_eq!(entry.access(), MountAccess::Read);

    let root = AdmittedMount {
        source: volume(8),
        path: "/data".parse().unwrap(),
        subpath: None,
        access: MountAccess::Write,
    };
    assert_eq!(root.source(), &volume(8));
    assert_eq!(root.path().expose(), "/data");
    assert_eq!(root.subpath(), None);
    assert_eq!(root.access(), MountAccess::Write);
}

/// The existing redaction test formats entries; this formats the collection.
#[test]
fn admitted_collection_debug_never_echoes_the_path_or_subpath() {
    let requested = RequestedMount {
        subpath: Some("customer-secret".to_owned()),
        ..mount("/customer-secret")
    };
    let admitted = admit_volume_mounts(&[requested], &POLICY).unwrap();
    let text = format!("{admitted:?}");
    assert!(!text.contains("secret"), "{text}");
}

#[test]
fn admit_refuses_local_and_object_store_under_a_volume_only_policy() {
    let [_, local, object_store] = one_source_of_each_type();
    for source in [local, object_store] {
        let error = rejection(with_source(source));
        assert_eq!(error, SourceUnsupported { index: 1 });
        assert_eq!(error.reason(), Some(MountRejectReason::SourceUnsupported));
        assert_eq!(error.to_string(), "mounts[1].source.type is not supported");
        assert_eq!(error.field().as_deref(), Some("mounts[1].source.type"));
    }
}

/// Under a volume-only policy a local source that asks for read is refused for
/// its type, not for its access. The order holds inside one entry only: the
/// access of an earlier entry still comes before the type of a later one.
#[test]
fn admit_checks_the_source_type_of_an_entry_before_its_access() {
    let local_read = || read_only(with_source(local("/srv/data")));
    let error = rejection(local_read());
    assert_eq!(error, SourceUnsupported { index: 1 });
    assert_eq!(error.reason(), Some(MountRejectReason::SourceUnsupported));
    assert_eq!(error.field().as_deref(), Some("mounts[1].source.type"));

    assert_eq!(
        admit(&[read_only(mount("/data")), local_read()]),
        Err(AccessUnsupported { index: 0 })
    );
}

#[test]
fn admit_serves_exactly_the_source_types_the_policy_names() {
    for served in ALL_TYPES {
        let policy = MountAdmissionPolicy {
            served_source_types: std::slice::from_ref(served),
            ..POLICY
        };
        for (source_type, source) in ALL_TYPES.iter().zip(one_source_of_each_type()) {
            let result = admit_volume_mounts(&[with_source(source.clone())], &policy);
            if source_type == served {
                let admitted = result.unwrap();
                assert_eq!(admitted.iter().next().unwrap().source(), &source);
            } else {
                assert_eq!(result, Err(SourceUnsupported { index: 0 }), "{served:?}");
            }
        }
    }
}

#[test]
fn admit_refuses_every_entry_and_admits_an_empty_list_when_no_type_is_served() {
    let policy = serving(&[]);
    for source in one_source_of_each_type() {
        assert_eq!(
            admit_volume_mounts(&[with_source(source)], &policy),
            Err(SourceUnsupported { index: 0 })
        );
    }
    assert!(admit_volume_mounts(&[], &policy).unwrap().is_empty());
}

#[test]
fn admit_accepts_a_source_field_at_its_cap_and_refuses_one_byte_more() {
    for (field, name, cap) in CAPS {
        let at_cap = source_with(field, &"x".repeat(cap));
        let admitted =
            admit_volume_mounts(&[mount("/data"), with_source(at_cap.clone())], &SERVES_ALL)
                .unwrap();
        assert_eq!(admitted.iter().nth(1).unwrap().source(), &at_cap);

        let over = source_with(field, &"x".repeat(cap + 1));
        let error = rejection_when_all_served(with_source(over));
        assert_eq!(
            error,
            SourceFieldTooLong {
                index: 1,
                field,
                max_bytes: cap
            }
        );
        assert_eq!(error.reason(), None);
        assert_eq!(
            error.to_string(),
            format!("mounts[1].source.{name} exceeds {cap} bytes")
        );
        assert_eq!(error.field(), Some(format!("mounts[1].source.{name}")));
    }
}

/// The caps count bytes. `é` is 2 bytes, so 32 of them are 32 chars but 64
/// bytes, one more than a bucket may have.
#[test]
fn admit_counts_the_bytes_of_a_source_field_not_its_chars() {
    let fits = format!("{}x", "é".repeat(31));
    let over = "é".repeat(32);
    assert_eq!((fits.len(), over.len(), over.chars().count()), (63, 64, 32));
    admit_volume_mounts(
        &[with_source(source_with(Field::Bucket, &fits))],
        &SERVES_ALL,
    )
    .unwrap();
    assert_eq!(
        rejection_when_all_served(with_source(source_with(Field::Bucket, &over))),
        SourceFieldTooLong {
            index: 1,
            field: Field::Bucket,
            max_bytes: 63
        }
    );
}

#[test]
fn admit_admits_one_byte_in_each_source_field_and_refuses_none_except_in_the_prefix() {
    for (field, name, _) in CAPS {
        let one_byte = with_source(source_with(field, "x"));
        admit_volume_mounts(&[one_byte], &SERVES_ALL).unwrap();
        let empty = with_source(source_with(field, ""));
        if field == Field::Prefix {
            let admitted = admit_volume_mounts(std::slice::from_ref(&empty), &SERVES_ALL).unwrap();
            assert_eq!(admitted.iter().next().unwrap().source(), &empty.source);
            continue;
        }
        let error = rejection_when_all_served(empty);
        assert_eq!(error, SourceFieldEmpty { index: 1, field });
        assert_eq!(error.reason(), None);
        assert_eq!(
            error.to_string(),
            format!("mounts[1].source.{name} must not be empty")
        );
        assert_eq!(error.field(), Some(format!("mounts[1].source.{name}")));
    }
}

#[test]
fn admit_refuses_a_nul_byte_in_each_source_field() {
    for (field, name, cap) in CAPS {
        // Alone, and as the last byte of a value that is exactly at the cap.
        for value in ["\0".to_owned(), format!("{}\0", "x".repeat(cap - 1))] {
            let error = rejection_when_all_served(with_source(source_with(field, &value)));
            assert_eq!(error, SourceFieldContainsNul { index: 1, field });
            assert_eq!(error.reason(), None);
            assert_eq!(
                error.to_string(),
                format!("mounts[1].source.{name} must not contain NUL")
            );
            assert_eq!(error.field(), Some(format!("mounts[1].source.{name}")));
        }
    }
}

#[test]
fn admit_checks_the_length_of_a_source_field_before_its_nul_bytes() {
    for (field, _, cap) in CAPS {
        let long_with_nul = format!("{}\0", "x".repeat(cap));
        assert_eq!(
            rejection_when_all_served(with_source(source_with(field, &long_with_nul))),
            SourceFieldTooLong {
                index: 1,
                field,
                max_bytes: cap
            }
        );
    }
}

/// The caps are checked for the whole list first. A local source that is over
/// its cap gets the length refusal under a volume-only policy too, and also
/// when an earlier entry has a type that is not served.
#[test]
fn admit_checks_the_caps_of_every_entry_before_any_source_type() {
    let too_long = || with_source(local(&"x".repeat(4097)));
    let refusal = |index| SourceFieldTooLong {
        index,
        field: Field::HostPath,
        max_bytes: 4096,
    };
    assert_eq!(rejection(too_long()), refusal(1));

    let not_served = with_source(local("/srv/data"));
    assert_eq!(
        admit(std::slice::from_ref(&not_served)),
        Err(SourceUnsupported { index: 0 })
    );
    assert_eq!(
        admit(&[not_served, mount("/data"), too_long()]),
        Err(refusal(2))
    );
}

/// No `Debug` of a source, of a requested entry or of an admitted list shows
/// the text of a source field. The volume id is not caller text and is shown.
#[test]
fn debug_never_shows_the_text_of_a_source_field() {
    let local = local("/secret-host-path");
    let object_store = object_store("secret-bucket", "secret-prefix/", "secret-reference");
    for source in [&local, &object_store] {
        let requested = with_source(source.clone());
        let admitted = admit_volume_mounts(std::slice::from_ref(&requested), &SERVES_ALL).unwrap();
        assert_eq!(admitted.iter().next().unwrap().source(), source);
        for text in [
            format!("{source:?}"),
            format!("{requested:?}"),
            format!("{admitted:?}"),
        ] {
            assert!(!text.contains("secret"), "{text}");
        }
    }
    assert_eq!(format!("{local:?}"), "Local { host_path: <redacted> }");
    assert_eq!(
        format!("{object_store:?}"),
        "ObjectStore { bucket: <redacted>, prefix: <redacted>, \
         credential_reference_id: <redacted> }"
    );
    assert_eq!(
        format!("{:?}", volume(1)),
        r#"Volume { volume_id: PublicVolumeId("vol_00000000-0000-0000-0000-000000000001") }"#
    );
}

#[test]
fn source_type_names_are_volume_local_and_object_store() {
    let names = one_source_of_each_type().map(|source| source.source_type().as_str());
    assert_eq!(names, ["volume", "local", "object_store"]);
}

#[cfg(feature = "serde")]
mod json {
    use serde_json::Value;

    use super::*;

    const VOLUME_ENTRY: &str = r#"{"path": "/data", "access": "write", "source": {"type": "volume", "volume_id": "vol_00000000-0000-0000-0000-000000000001"}}"#;
    const LOCAL_ENTRY: &str = r#"{"path": "/home/user/downloads", "access": "read", "source": {"type": "local", "host_path": "/srv/Downloads"}}"#;
    const OBJECT_STORE_ENTRY: &str = r#"{"path": "/mnt/memory", "access": "read", "subpath": "2026", "source": {"type": "object_store", "bucket": "example-bucket", "prefix": "org-1/", "credential_reference_id": "0193b2f5-0000-7000-8000-000000000001"}}"#;

    /// Each source type with its fields, as a JSON name and a JSON value.
    const SOURCES: [(&str, &[(&str, &str)]); 3] = [
        (
            "volume",
            &[("volume_id", r#""vol_00000000-0000-0000-0000-000000000001""#)],
        ),
        ("local", &[("host_path", r#""/srv/data""#)]),
        (
            "object_store",
            &[
                ("bucket", r#""example-bucket""#),
                ("prefix", r#""org-1/""#),
                ("credential_reference_id", r#""reference-1""#),
            ],
        ),
    ];

    fn read(entry: &str) -> Result<RequestedMount, serde_json::Error> {
        serde_json::from_str(entry)
    }

    /// The JSON object with these members, in this order.
    fn object(members: &[(&str, &str)]) -> String {
        let members: Vec<_> = members
            .iter()
            .map(|(name, value)| format!(r#""{name}": {value}"#))
            .collect();
        format!("{{{}}}", members.join(", "))
    }

    /// The members of the source `source_type` with `fields`: the tag first.
    fn tagged<'a>(source_type: &'a str, fields: &[(&'a str, &'a str)]) -> Vec<(&'a str, String)> {
        let mut members = vec![("type", format!(r#""{source_type}""#))];
        members.extend(
            fields
                .iter()
                .map(|(name, value)| (*name, (*value).to_owned())),
        );
        members
    }

    /// Reads a write entry at `/data` whose source has these members.
    fn read_source(members: &[(&str, String)]) -> Result<RequestedMount, serde_json::Error> {
        let members: Vec<_> = members
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let source = object(&members);
        read(&object(&[
            ("path", r#""/data""#),
            ("access", r#""write""#),
            ("source", &source),
        ]))
    }

    /// The text of the refusal to read `entry`.
    fn refusal(entry: &str) -> String {
        read(entry).unwrap_err().to_string()
    }

    #[test]
    fn each_documented_entry_reads_into_the_entry() {
        assert_eq!(read(VOLUME_ENTRY).unwrap(), mount("/data"));
        assert_eq!(
            read(LOCAL_ENTRY).unwrap(),
            RequestedMount {
                path: "/home/user/downloads".to_owned(),
                access: MountAccess::Read,
                subpath: None,
                source: local("/srv/Downloads"),
            }
        );
        let object_store = object_store(
            "example-bucket",
            "org-1/",
            "0193b2f5-0000-7000-8000-000000000001",
        );
        assert_eq!(
            read(OBJECT_STORE_ENTRY).unwrap(),
            RequestedMount {
                path: "/mnt/memory".to_owned(),
                access: MountAccess::Read,
                subpath: Some("2026".to_owned()),
                source: object_store,
            }
        );
    }

    #[test]
    fn an_entry_writes_the_json_it_was_read_from() {
        for entry in [VOLUME_ENTRY, LOCAL_ENTRY, OBJECT_STORE_ENTRY] {
            let written = serde_json::to_value(read(entry).unwrap()).unwrap();
            assert_eq!(written, serde_json::from_str::<Value>(entry).unwrap());
        }
    }

    /// The documented entries, read and then admitted by what the cloud passes.
    #[test]
    fn a_volume_only_policy_admits_the_documented_volume_entry_and_refuses_the_other_two() {
        let admitted = admit(&[read(VOLUME_ENTRY).unwrap()]).unwrap();
        assert_eq!(paths(&admitted), ["/data"]);
        assert_eq!(admitted[0].source(), &volume(1));
        for entry in [LOCAL_ENTRY, OBJECT_STORE_ENTRY] {
            let error = rejection(read(entry).unwrap());
            assert_eq!(error, SourceUnsupported { index: 1 });
            assert_eq!(error.reason().unwrap().as_str(), "mount_source_unsupported");
            assert_eq!(error.field().as_deref(), Some("mounts[1].source.type"));
        }
    }

    #[test]
    fn the_json_type_tag_of_a_source_is_the_name_of_its_source_type() {
        let names = ["volume", "local", "object_store"];
        for (name, source) in names.into_iter().zip(one_source_of_each_type()) {
            let written = serde_json::to_value(&source).unwrap();
            assert_eq!(written["type"], name);
            assert_eq!(source.source_type().as_str(), name);
        }
    }

    #[test]
    fn reading_refuses_a_source_type_that_is_not_one_of_the_three() {
        for (known, fields) in SOURCES {
            read_source(&tagged(known, fields)).unwrap();
        }
        for unknown in [
            "git",
            "snapshot",
            "nfs",
            "file",
            "agent",
            "memory",
            "Volume",
            "objectStore",
            "",
        ] {
            let text = read_source(&tagged(unknown, SOURCES[0].1))
                .unwrap_err()
                .to_string();
            assert!(text.starts_with("unknown variant"), "{unknown}: {text}");
        }
    }

    #[test]
    fn reading_refuses_a_source_without_a_type_or_with_another_tag_name() {
        for (_, fields) in SOURCES {
            let untagged = &tagged("", fields)[1..];
            let text = read_source(untagged).unwrap_err().to_string();
            assert!(text.starts_with("missing field `type`"), "{text}");
        }
        for tag in ["provider", "kind", "Type"] {
            let mut members = tagged("volume", SOURCES[0].1);
            members[0].0 = tag;
            let text = read_source(&members).unwrap_err().to_string();
            assert!(text.starts_with("missing field `type`"), "{tag}: {text}");
        }
    }

    #[test]
    fn reading_refuses_a_source_that_lacks_a_field_of_its_type() {
        for (source_type, fields) in SOURCES {
            for (missing, _) in fields {
                let mut members = tagged(source_type, fields);
                members.retain(|(name, _)| name != missing);
                let text = read_source(&members).unwrap_err().to_string();
                let expected = format!("missing field `{missing}`");
                assert!(text.starts_with(&expected), "{source_type}: {text}");
            }
        }
    }

    /// A field of another source type is unknown too.
    #[test]
    fn reading_refuses_an_unknown_field_inside_each_source_type() {
        for (source_type, fields) in SOURCES {
            for (extra, value) in [("extra", "1"), ("volume_id", "null"), ("host_path", "null")] {
                if fields.iter().any(|(name, _)| *name == extra) {
                    continue;
                }
                let mut members = tagged(source_type, fields);
                members.push((extra, value.to_owned()));
                let text = read_source(&members).unwrap_err().to_string();
                let expected = format!("unknown field `{extra}`");
                assert!(text.starts_with(&expected), "{source_type}: {text}");
            }
        }
    }

    #[test]
    fn reading_refuses_a_repeated_field_inside_each_source_type() {
        for (source_type, fields) in SOURCES {
            for index in 0..=fields.len() {
                let mut members = tagged(source_type, fields);
                let repeated = members[index].clone();
                members.push(repeated.clone());
                let text = read_source(&members).unwrap_err().to_string();
                let expected = format!("duplicate field `{}`", repeated.0);
                assert!(text.starts_with(&expected), "{source_type}: {text}");
            }
        }
    }

    #[test]
    fn reading_refuses_null_and_a_wrong_json_type_in_each_source_field() {
        for (source_type, fields) in SOURCES {
            for index in 1..=fields.len() {
                for (wrong, expected) in [
                    ("null", "invalid type: null"),
                    ("7", "invalid type: integer"),
                    ("true", "invalid type: boolean"),
                    ("[]", "invalid type: sequence"),
                    ("{}", "invalid type: map"),
                ] {
                    let mut members = tagged(source_type, fields);
                    wrong.clone_into(&mut members[index].1);
                    let text = read_source(&members).unwrap_err().to_string();
                    assert!(text.starts_with(expected), "{source_type} {wrong}: {text}");
                }
            }
        }
    }

    #[test]
    fn reading_refuses_a_source_that_is_null_or_not_an_object() {
        for (source, expected) in [
            ("null", "invalid type: null"),
            (r#""volume""#, "invalid type: string"),
            ("7", "invalid type: integer"),
            ("{}", "missing field `type`"),
        ] {
            let entry = object(&[
                ("path", r#""/data""#),
                ("access", r#""write""#),
                ("source", source),
            ]);
            let text = refusal(&entry);
            assert!(text.starts_with(expected), "{source}: {text}");
        }
    }

    const NOT_A_SOURCE_OBJECT: &str = "invalid type: sequence, expected a mount source object";
    const NOT_AN_ENTRY_OBJECT: &str = "invalid type: sequence, expected a mount entry object";
    const NOT_AN_ACCESS_STRING: &str = "invalid type: map, expected a mount access string";

    /// The text of the refusal to read `json`, up to the place in the input
    /// that `serde_json` puts at its end. It shows none of `values`.
    fn refusal_without_place<T>(json: &str, values: &[&str]) -> String
    where
        T: serde::de::DeserializeOwned + std::fmt::Debug,
    {
        let text = serde_json::from_str::<T>(json).unwrap_err().to_string();
        for value in values {
            assert!(!text.contains(value), "{value}: {text}");
        }
        let (refusal, _place) = text.split_once(" at line ").unwrap();
        refusal.to_owned()
    }

    /// A source given as an array is refused alone and inside an entry.
    fn assert_source_array_is_refused(source: &str, values: &[&str]) {
        assert_eq!(
            refusal_without_place::<MountSource>(source, values),
            NOT_A_SOURCE_OBJECT
        );
        let entry = object(&[
            ("path", r#""/mnt""#),
            ("access", r#""read""#),
            ("source", source),
        ]);
        assert_eq!(
            refusal_without_place::<RequestedMount>(&entry, values),
            NOT_A_SOURCE_OBJECT
        );
    }

    #[test]
    fn reading_refuses_a_local_source_given_as_an_array() {
        assert_source_array_is_refused(r#"["local","/srv/data"]"#, &["local", "/srv/data"]);
    }

    #[test]
    fn reading_refuses_a_volume_source_given_as_an_array() {
        let id = "vol_00000000-0000-0000-0000-000000000001";
        let source = format!(r#"["volume","{id}"]"#);
        assert_source_array_is_refused(&source, &["volume", id]);
    }

    #[test]
    fn reading_refuses_an_entry_given_as_an_array_with_an_array_source() {
        let entry = r#"["/data","write",null,["local","/srv/data"]]"#;
        let values = ["/data", "write", "local", "/srv/data"];
        assert_eq!(
            refusal_without_place::<RequestedMount>(entry, &values),
            NOT_AN_ENTRY_OBJECT
        );
    }

    #[test]
    fn reading_refuses_an_entry_given_as_an_array_with_an_object_source() {
        let entry = r#"["/data","write",null,{"type":"local","host_path":"/srv/data"}]"#;
        let values = ["/data", "write", "local", "/srv/data"];
        assert_eq!(
            refusal_without_place::<RequestedMount>(entry, &values),
            NOT_AN_ENTRY_OBJECT
        );
    }

    /// An access given as an object is refused alone and as the access of an
    /// entry.
    fn assert_access_object_is_refused(access: &str, values: &[&str]) {
        assert_eq!(
            refusal_without_place::<MountAccess>(access, values),
            NOT_AN_ACCESS_STRING
        );
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let entry = object(&[
            ("path", r#""/data""#),
            ("access", access),
            ("source", &source),
        ]);
        assert_eq!(
            refusal_without_place::<RequestedMount>(&entry, values),
            NOT_AN_ACCESS_STRING
        );
    }

    #[test]
    fn reading_refuses_a_write_access_given_as_an_object() {
        assert_access_object_is_refused(r#"{"write": null}"#, &["write"]);
    }

    #[test]
    fn reading_refuses_a_read_access_given_as_an_object() {
        assert_access_object_is_refused(r#"{"read": null}"#, &["read"]);
    }

    const UNKNOWN_ACCESS: &str = "unknown mount access, expected `read` or `write`";

    /// A string that is not the name of an access is refused alone and as the
    /// access of an entry.
    fn assert_access_string_is_refused(given: &str, values: &[&str]) {
        let access = format!(r#""{given}""#);
        assert_eq!(
            refusal_without_place::<MountAccess>(&access, values),
            UNKNOWN_ACCESS
        );
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let entry = object(&[
            ("path", r#""/data""#),
            ("access", &access),
            ("source", &source),
        ]);
        assert_eq!(
            refusal_without_place::<RequestedMount>(&entry, values),
            UNKNOWN_ACCESS
        );
    }

    /// The refusal shows the given string nowhere, and no four characters of
    /// it that stand side by side.
    #[test]
    fn reading_refuses_an_unknown_access_string_with_a_text_that_does_not_show_it() {
        let given = "Customer-SECRET_0193b2f5.Zq7/kv";
        let chars: Vec<char> = given.chars().collect();
        let parts: Vec<String> = chars.windows(4).map(|part| part.iter().collect()).collect();
        let mut values = vec![given];
        values.extend(parts.iter().map(String::as_str));
        assert_access_string_is_refused(given, &values);
    }

    /// The two names are taken whole and in lower case only.
    #[test]
    fn reading_refuses_an_access_string_that_only_holds_or_resembles_a_name() {
        for given in ["readwrite", "write ", " read", "Write", "rea", "read,write"] {
            assert_access_string_is_refused(given, &[]);
        }
    }

    /// The text of this refusal is not pinned here.
    #[test]
    fn reading_refuses_an_access_given_as_an_array() {
        let access = r#"["write"]"#;
        serde_json::from_str::<MountAccess>(access).unwrap_err();
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let entry = object(&[
            ("path", r#""/data""#),
            ("access", access),
            ("source", &source),
        ]);
        read(&entry).unwrap_err();
    }

    #[test]
    fn reading_refuses_a_volume_id_that_is_not_in_canonical_form() {
        for volume_id in [
            "vol_A",
            "00000000-0000-0000-0000-000000000001",
            "sbx_00000000-0000-0000-0000-000000000001",
            "",
        ] {
            let fields = [("volume_id", format!(r#""{volume_id}""#))];
            let fields = fields
                .each_ref()
                .map(|(name, value)| (*name, value.as_str()));
            let error = read_source(&tagged("volume", &fields)).unwrap_err();
            assert!(error.is_data(), "{volume_id}: {error}");
        }
    }

    #[test]
    fn reading_refuses_an_entry_without_a_path_an_access_or_a_source() {
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let members = [
            ("path", r#""/data""#),
            ("access", r#""read""#),
            ("source", source.as_str()),
        ];
        read(&object(&members)).unwrap();
        for (missing, _) in members {
            let mut rest = members.to_vec();
            rest.retain(|(name, _)| *name != missing);
            let text = refusal(&object(&rest));
            let expected = format!("missing field `{missing}`");
            assert!(text.starts_with(&expected), "{text}");
        }
    }

    /// The volume id is a field of the source: at the top of the entry it is
    /// an unknown field, as any other name is.
    #[test]
    fn reading_refuses_an_unknown_or_repeated_field_at_the_top_of_an_entry() {
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let members = [
            ("path", r#""/data""#),
            ("access", r#""read""#),
            ("subpath", r#""raw""#),
            ("source", source.as_str()),
        ];
        read(&object(&members)).unwrap();
        for extra in ["volume_id", "host_path", "type", "extra"] {
            let mut more = members.to_vec();
            more.push((extra, r#""vol_00000000-0000-0000-0000-000000000001""#));
            let text = refusal(&object(&more));
            let expected = format!("unknown field `{extra}`");
            assert!(text.starts_with(&expected), "{text}");
        }
        for repeated in members {
            let mut more = members.to_vec();
            more.push(repeated);
            let text = refusal(&object(&more));
            let expected = format!("duplicate field `{}`", repeated.0);
            assert!(text.starts_with(&expected), "{text}");
        }
    }

    #[test]
    fn reading_takes_a_null_subpath_as_no_subpath_and_refuses_a_null_path() {
        let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
        let entry = |path, subpath| {
            object(&[
                ("path", path),
                ("access", r#""read""#),
                ("subpath", subpath),
                ("source", source.as_str()),
            ])
        };
        assert_eq!(read(&entry(r#""/data""#, "null")).unwrap().subpath, None);
        for subpath in ["7", "[]", "{}"] {
            let text = refusal(&entry(r#""/data""#, subpath));
            assert!(text.starts_with("invalid type"), "{subpath}: {text}");
        }
        let text = refusal(&entry("null", r#""raw""#));
        assert!(text.starts_with("invalid type: null"), "{text}");
    }

    #[test]
    fn reading_refuses_an_access_that_is_not_read_or_write() {
        for (access, expected) in [
            (r#""READ""#, "unknown mount access"),
            (r#""rw""#, "unknown mount access"),
            (r#""""#, "unknown mount access"),
            ("null", "invalid type"),
            ("true", "invalid type"),
        ] {
            let source = object(&[("type", r#""local""#), ("host_path", r#""/srv/data""#)]);
            let entry = object(&[
                ("path", r#""/data""#),
                ("access", access),
                ("source", &source),
            ]);
            let text = refusal(&entry);
            assert!(text.starts_with(expected), "{access}: {text}");
        }
    }

    /// The read checks the shape, not the caps: a source over a cap is read,
    /// and admission refuses it.
    #[test]
    fn a_source_field_over_its_cap_is_read_and_then_refused_by_admission() {
        let long = format!(r#""{}""#, "x".repeat(4097));
        let read = read_source(&tagged("local", &[("host_path", long.as_str())])).unwrap();
        assert_eq!(
            admit(&[read]),
            Err(SourceFieldTooLong {
                index: 0,
                field: Field::HostPath,
                max_bytes: 4096
            })
        );
    }
}
