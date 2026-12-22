use super::{
    GuestPath, MAX_GUEST_PATH_BYTES, MAX_RELATIVE_GLOB_PATTERN_BYTES,
    MAX_SAFE_PATH_COMPONENT_BYTES, RelativeGlobPattern, RelativeGuestPath, SafePathComponent,
    VolumeMountPathError, conventional_linux_guest_home, normalize_linux_guest_path,
    normalize_volume_mount_subpath, validate_volume_mount_paths,
};
use crate::GuestUserName;

#[test]
fn volume_mounts_preserve_order_and_compare_whole_linux_components() {
    let paths = validate_volume_mount_paths(
        &[
            "/database//./",
            "/data",
            "/Data",
            "/x/a",
            "/x/b",
            "/..cache",
        ],
        &["/dat", "/x/c"],
    )
    .unwrap();
    assert_eq!(
        paths.iter().map(GuestPath::expose).collect::<Vec<_>>(),
        ["/database", "/data", "/Data", "/x/a", "/x/b", "/..cache"]
    );
}

#[test]
fn volume_mounts_reject_invalid_input_before_normalizing() {
    use VolumeMountPathError::{Invalid, InvalidProtected};

    let limit = format!("/{}", "x".repeat(MAX_SAFE_PATH_COMPONENT_BYTES)).repeat(16);
    assert_eq!(limit.len(), MAX_GUEST_PATH_BYTES);
    validate_volume_mount_paths(&[&limit], &[]).unwrap();
    let too_long = format!("{limit}/");
    for path in [
        "", "x", "./x", "/x/../y", "/..", "/x\0", "/x\n", "/x\u{7f}", &too_long,
    ] {
        assert_eq!(
            validate_volume_mount_paths(&["/a", path], &[]),
            Err(Invalid(1)),
            "{path:?}"
        );
    }
    assert_eq!(
        validate_volume_mount_paths(&["/a"], &["/b", "c"]),
        Err(InvalidProtected(1))
    );
}

#[test]
fn volume_mounts_reject_a_leading_double_slash_and_over_long_components() {
    use VolumeMountPathError::{Invalid, InvalidProtected};

    for path in ["//x", "///x", "//"] {
        assert_eq!(
            validate_volume_mount_paths(&[path], &[]),
            Err(Invalid(0)),
            "{path:?}"
        );
    }
    assert_eq!(
        validate_volume_mount_paths(&["/a"], &["//b"]),
        Err(InvalidProtected(0))
    );
    let paths = validate_volume_mount_paths(&["/x//y"], &[]).unwrap();
    assert_eq!(paths[0].expose(), "/x/y");

    let name = "n".repeat(MAX_SAFE_PATH_COMPONENT_BYTES);
    validate_volume_mount_paths(&[&format!("/a/{name}/b")], &[]).unwrap();
    assert_eq!(
        validate_volume_mount_paths(&[&format!("/a/{name}n/b")], &[]),
        Err(Invalid(0))
    );
}

#[test]
fn volume_mounts_reject_equal_and_nested_destinations_in_either_order() {
    use VolumeMountPathError::Overlap;

    for (first, last, error) in [
        ("/a", "/a/./", Overlap(0, 2)),
        ("/a", "/a/b", Overlap(0, 2)),
        ("/a/./b", "/a", Overlap(2, 0)),
    ] {
        assert_eq!(
            validate_volume_mount_paths(&[first, "/a-b", last], &[]),
            Err(error)
        );
    }
}

#[test]
fn volume_mounts_reserve_root_and_both_sides_of_protected_paths() {
    use VolumeMountPathError::Reserved;

    for root in ["/", "/.", "/././"] {
        assert_eq!(validate_volume_mount_paths(&[root], &[]), Err(Reserved(0)));
    }
    for path in ["/a", "/a/b", "/a/b/z"] {
        assert_eq!(
            validate_volume_mount_paths(&["/other", path], &["/a//./b/", "/a/b/c"]),
            Err(Reserved(1))
        );
    }
}

/// The pairwise check below shares no code with the sorted pass it checks.
#[test]
fn volume_mounts_agree_with_a_pairwise_check_on_seeded_lists() {
    use VolumeMountPathError::{Overlap, Reserved};

    struct Lcg(u64);
    impl Lcg {
        fn below(&mut self, bound: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) as usize % bound
        }
        fn paths(&mut self, count: usize) -> Vec<String> {
            let mut paths = Vec::new();
            for _ in 0..count {
                let mut path = String::new();
                for level in 0..=self.below(3) {
                    path.push_str(["/", "//", "/./"][if level == 0 { 0 } else { self.below(3) }]);
                    path.push_str(["a", "b", "ab", "A"][self.below(4)]);
                }
                paths.push(path);
            }
            paths
        }
    }
    fn parts(path: &str) -> Vec<&str> {
        path.split('/')
            .filter(|part| !part.is_empty() && *part != ".")
            .collect()
    }
    fn related(left: &str, right: &str) -> bool {
        let (left, right) = (parts(left), parts(right));
        left.starts_with(&right) || right.starts_with(&left)
    }

    let mut rng = Lcg(0x5eed);
    let mut outcomes = [0_usize; 3];
    for _ in 0..4000 {
        let protected_count = rng.below(3);
        let protected = rng.paths(protected_count);
        let destination_count = 1 + rng.below(4);
        let destinations = rng.paths(destination_count);
        let reserved = |i: usize| protected.iter().any(|path| related(path, &destinations[i]));
        let overlap = |i: usize, j: usize| i != j && related(&destinations[i], &destinations[j]);
        let result = validate_volume_mount_paths(
            &destinations.iter().map(String::as_str).collect::<Vec<_>>(),
            &protected.iter().map(String::as_str).collect::<Vec<_>>(),
        );
        let case = format!("{destinations:?} with {protected:?} gave {result:?}");
        match result {
            Ok(paths) => {
                let clean = (0..destinations.len())
                    .all(|i| !reserved(i) && (0..destinations.len()).all(|j| !overlap(i, j)));
                assert!(clean, "{case}");
                for (path, input) in paths.iter().zip(&destinations) {
                    assert_eq!(path.expose(), format!("/{}", parts(input).join("/")));
                }
                outcomes[0] += 1;
            }
            Err(Reserved(i)) => {
                assert!(reserved(i), "{case}");
                outcomes[1] += 1;
            }
            Err(Overlap(i, j)) => {
                assert!(overlap(i, j), "{case}");
                outcomes[2] += 1;
            }
            Err(_) => panic!("{case}"),
        }
    }
    assert!(outcomes.iter().all(|count| *count > 200), "{outcomes:?}");
}

#[test]
fn volume_mount_subpaths_are_relative_and_cleaned_like_destinations() {
    for (input, clean) in [
        ("raw", "raw"),
        ("raw/", "raw"),
        ("./a//b/.", "a/b"),
        ("..cache/x", "..cache/x"),
    ] {
        assert_eq!(
            normalize_volume_mount_subpath(input).unwrap().expose(),
            clean
        );
    }
    let name = "n".repeat(MAX_SAFE_PATH_COMPONENT_BYTES);
    normalize_volume_mount_subpath(&name).unwrap();
    normalize_volume_mount_subpath(&"x/".repeat(MAX_GUEST_PATH_BYTES / 2)).unwrap();

    let long_name = format!("{name}n");
    let too_long = "x/".repeat(MAX_GUEST_PATH_BYTES / 2 + 1);
    for input in [
        "",
        ".",
        "./",
        "/raw",
        "//raw",
        "..",
        "a/../b",
        "a\0",
        "a\nb",
        "C:raw",
        "\\\\host\\raw",
        &long_name,
        &too_long,
    ] {
        assert!(normalize_volume_mount_subpath(input).is_err(), "{input:?}");
    }
}

/// `./C:raw` cleans to `C:raw`, which is refused when sent as is, so it is
/// refused too. Every accepted subpath is accepted again unchanged.
#[test]
fn volume_mount_subpaths_are_accepted_again_unchanged_once_cleaned() {
    for input in ["./C:raw", ".//C:/C:", "./\\\\host"] {
        assert!(normalize_volume_mount_subpath(input).is_err(), "{input:?}");
    }
    for input in ["raw/", "./a//b/.", "a/C:raw", "./a/\\\\host", "é/./数据"] {
        let clean = normalize_volume_mount_subpath(input).unwrap();
        let again = normalize_volume_mount_subpath(clean.expose()).unwrap();
        assert_eq!(again.expose(), clean.expose(), "{input:?}");
    }
}

/// Destinations have no such gap: a clean one starts with `/`, so it never
/// starts like a Windows path.
#[test]
fn volume_mount_destinations_are_accepted_again_unchanged_once_cleaned() {
    for input in ["/./C:raw", "/.//C:/C:", "/./\\\\host", "/a//b/./"] {
        let clean = validate_volume_mount_paths(&[input], &[]).unwrap();
        let again = validate_volume_mount_paths(&[clean[0].expose()], &[]).unwrap();
        assert_eq!(again[0].expose(), clean[0].expose(), "{input:?}");
    }
}

#[test]
fn guest_paths_reject_controls_and_excessive_length() {
    GuestPath::parse("/workspace").unwrap();
    GuestPath::parse("/work\nspace").unwrap_err();
    GuestPath::parse("x".repeat(MAX_GUEST_PATH_BYTES + 1)).unwrap_err();

    RelativeGuestPath::parse("src/main.rs").unwrap();
    RelativeGuestPath::parse("src/\rmain.rs").unwrap_err();
    RelativeGuestPath::parse("x".repeat(MAX_GUEST_PATH_BYTES + 1)).unwrap_err();
}

#[test]
fn linux_guest_path_normalization_roots_relative_paths_at_home() {
    let user = GuestUserName::parse("user").unwrap();
    let home = conventional_linux_guest_home(&user).unwrap();
    assert_eq!(
        normalize_linux_guest_path("", &home).unwrap().expose(),
        "/home/user"
    );
    assert_eq!(
        normalize_linux_guest_path(".", &home).unwrap().expose(),
        "/home/user"
    );
    assert_eq!(
        normalize_linux_guest_path("src/../main.py", &home)
            .unwrap()
            .expose(),
        "/home/user/main.py"
    );
    assert_eq!(
        normalize_linux_guest_path("../../etc/shadow", &home)
            .unwrap()
            .expose(),
        "/etc/shadow"
    );
}

#[test]
fn linux_guest_path_normalization_preserves_absolute_paths() {
    let user = GuestUserName::parse("root").unwrap();
    let home = conventional_linux_guest_home(&user).unwrap();
    assert_eq!(home.expose(), "/root");
    assert_eq!(
        normalize_linux_guest_path("/tmp/file", &home)
            .unwrap()
            .expose(),
        "/tmp/file"
    );
    assert_eq!(
        normalize_linux_guest_path("workspace/file", &home)
            .unwrap()
            .expose(),
        "/root/workspace/file"
    );
}

#[test]
fn linux_guest_path_normalization_rejects_non_linux_shapes() {
    let user = GuestUserName::parse("user").unwrap();
    let home = conventional_linux_guest_home(&user).unwrap();
    normalize_linux_guest_path("/tmp/\nfile", &home).unwrap_err();
    normalize_linux_guest_path("C:\\Users\\user\\file.txt", &home).unwrap_err();
    normalize_linux_guest_path("C:/Users/user/file.txt", &home).unwrap_err();
    normalize_linux_guest_path("\\\\server\\share\\file.txt", &home).unwrap_err();
    normalize_linux_guest_path("//server/share/file.txt", &home).unwrap_err();
}

#[test]
fn relative_glob_pattern_rejects_parent_traversal() {
    RelativeGlobPattern::parse("src/**/*.rs").unwrap();
    RelativeGlobPattern::parse("../secret/**").unwrap_err();
    RelativeGlobPattern::parse("../../../etc/**").unwrap_err();
    RelativeGlobPattern::parse("src/../secret/**").unwrap_err();
    RelativeGlobPattern::parse("src/**\n*").unwrap_err();
    RelativeGlobPattern::parse("x".repeat(MAX_RELATIVE_GLOB_PATTERN_BYTES + 1)).unwrap_err();
}

#[test]
fn safe_path_component_rejects_oversized_components() {
    SafePathComponent::parse("a".repeat(MAX_SAFE_PATH_COMPONENT_BYTES)).unwrap();
    SafePathComponent::parse("a".repeat(MAX_SAFE_PATH_COMPONENT_BYTES + 1)).unwrap_err();
}
