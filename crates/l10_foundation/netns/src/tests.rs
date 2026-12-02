use std::io;

use crate::{DefaultIfaceError, NetnsEnterError, NetworkOpError};
#[cfg(target_os = "linux")]
use crate::{Netns, RUN_NETNS};

/// Removing a named namespace unmounts its /run/netns entry before unlinking
/// it. An entry opened in between is a plain file that names no namespace,
/// so entering it counts as a missing namespace; a namespace file that
/// cannot be entered does not.
#[cfg(target_os = "linux")]
#[test]
fn an_unmounted_namespace_entry_counts_as_missing() {
    let placeholder = tempfile::NamedTempFile::new().unwrap();
    let path = placeholder.path().display().to_string();
    let error = super::linux::enter_netns_file(&path, placeholder.as_file()).unwrap_err();
    assert!(
        matches!(error, NetnsEnterError::TargetUnmounted { .. }),
        "{error:?}"
    );
    assert!(error.is_target_missing(), "{error:?}");
    let in_ns = io::Error::from(error);
    assert!(super::is_namespace_missing_io_error(&in_ns), "{in_ns:?}");

    // A namespace of another type is refused with EINVAL, or EPERM under a
    // seccomp filter, and is still not a missing namespace.
    std::thread::spawn(|| {
        let uts = std::fs::File::open("/proc/thread-self/ns/uts").unwrap();
        let error = super::linux::enter_netns_file("/proc/thread-self/ns/uts", &uts).unwrap_err();
        assert!(matches!(error, NetnsEnterError::SetNs { .. }), "{error:?}");
    })
    .join()
    .unwrap();
}

/// Unprivileged, entering even this thread's own namespace is refused, and the
/// refusal is not a missing namespace.
#[cfg(target_os = "linux")]
#[test]
fn entering_its_own_namespace_unprivileged_is_refused_and_not_missing() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused entry to a namespace") {
        return;
    }
    std::thread::spawn(|| {
        let own = std::fs::File::open("/proc/thread-self/ns/net").unwrap();
        let error = super::linux::enter_netns_file("/proc/thread-self/ns/net", &own).unwrap_err();
        assert!(matches!(error, NetnsEnterError::SetNs { .. }), "{error:?}");
        assert!(!error.is_target_missing(), "{error:?}");
    })
    .join()
    .unwrap();
}

/// As root, this thread re-enters its own namespace, which changes nothing.
#[cfg(target_os = "linux")]
#[test]
fn entering_its_own_namespace_as_root_succeeds() {
    if !pplx_space_test_env::root_or_skip("enter a network namespace") {
        return;
    }
    std::thread::spawn(|| {
        let own = std::fs::File::open("/proc/thread-self/ns/net").unwrap();
        super::linux::enter_netns_file("/proc/thread-self/ns/net", &own).unwrap();
    })
    .join()
    .unwrap();
}

#[test]
fn netns_enter_enoent_classifies_as_missing_namespace() {
    let missing = DefaultIfaceError::from(NetnsEnterError::OpenTarget {
        path: "/run/netns/cni-0123".to_string(),
        source: io::Error::from_raw_os_error(libc::ENOENT),
    });
    assert!(matches!(
        missing,
        DefaultIfaceError::NetnsMissing { ref path, .. } if path == "/run/netns/cni-0123"
    ));

    // A namespace that exists but cannot be opened is not "missing".
    let denied = DefaultIfaceError::from(NetnsEnterError::OpenTarget {
        path: "/run/netns/cni-0123".to_string(),
        source: io::Error::from_raw_os_error(libc::EACCES),
    });
    assert!(matches!(denied, DefaultIfaceError::Other(_)));

    let panicked = DefaultIfaceError::from(NetnsEnterError::ThreadPanicked {
        ns: "cni-0123".to_string(),
    });
    assert!(matches!(panicked, DefaultIfaceError::Other(_)));
}

#[test]
fn netns_enter_failures_stay_transient_for_setup_paths() {
    // Setup/teardown paths retry with cap on entry failures; the typed
    // refactor must not silently make them permanent.
    let error = NetworkOpError::from(NetnsEnterError::OpenTarget {
        path: "/run/netns/cni-0123".to_string(),
        source: io::Error::from_raw_os_error(libc::ENOENT),
    });
    assert!(error.is_transient());
}

/// A namespace name is one normal path component under the namespace
/// directory. The check every name-taking function calls first refuses the
/// rest; only functions that change nothing on the host are called with them.
#[cfg(target_os = "linux")]
#[test]
fn a_namespace_name_must_be_one_path_component() {
    for name in ["", ".", "..", "a/b", "/abs", "a/", "../a", "a\0b"] {
        let error = super::linux::check_netns_name(name).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name:?}");
        let ns = Netns::new(RUN_NETNS, name);
        let error = super::netns_path(ns).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name:?}");
        assert!(!super::ns_exists(ns), "{name:?}");
        let error = super::run_in_netns(ns, || Ok::<_, NetnsEnterError>(())).unwrap_err();
        assert!(
            matches!(&error, NetnsEnterError::OpenTarget { source, .. }
                if source.kind() == io::ErrorKind::InvalidInput),
            "{name:?}: {error:?}"
        );
        assert!(!error.is_target_missing(), "{name:?}");
    }
    for name in ["ns-1", "a.b", "...", ".hidden"] {
        super::linux::check_netns_name(name).unwrap();
        // The entry is in the namespace's own directory.
        assert_eq!(
            super::netns_path(Netns::new("/run/space-netns", name)).unwrap(),
            format!("/run/space-netns/{name}")
        );
    }
}

/// A TAP device name is used as given: never empty, never with a NUL, never a
/// name template for the kernel to fill in, and short enough for a link.
#[cfg(target_os = "linux")]
#[test]
fn a_tap_device_name_is_used_as_given() {
    for name in ["", "a\0b", "tap%d", "%d", "0123456789abcdef"] {
        assert!(super::linux::check_tap_name(name).is_err(), "{name:?}");
    }
    for name in ["tap0", "t", "0123456789abcde"] {
        super::linux::check_tap_name(name).unwrap();
    }
}

/// A netlink call that names no namespace, made from a netlink callback on a
/// namespace thread, returns an error; it does not block on a second runtime
/// inside the callback's. The flag stands in for the namespace entry, so no privilege
/// or namespace is needed.
#[cfg(target_os = "linux")]
#[test]
fn a_netlink_call_inside_a_netlink_callback_is_an_error() {
    std::thread::spawn(|| {
        super::linux::IN_NETNS_THREAD.with(|flag| flag.set(true));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let nested = runtime
            .block_on(async { super::linux::block_on_netlink(async { Ok::<_, String>(()) }) });
        assert_eq!(
            nested.unwrap_err(),
            "netlink call made from inside a netlink callback"
        );
        // Outside a runtime the same thread still runs the call.
        assert_eq!(
            super::linux::block_on_netlink(async { Ok::<_, String>(7) }),
            Ok(7)
        );
    })
    .join()
    .unwrap();
}

/// The sysctl key check, which does no I/O, refuses every key that is empty,
/// has a NUL or has an empty piece. Both functions are then given the two
/// spellings of this test's own file's absolute path, which name that file
/// unless the check refuses them; they refuse both, before a namespace is
/// entered, and the file keeps its bytes.
#[cfg(target_os = "linux")]
#[test]
fn a_sysctl_key_stays_under_proc_sys() {
    for key in [
        "",
        "net\0ipv4",
        ".net.ipv4",
        "/net/ipv4",
        "net.ipv4.",
        "net/ipv4/",
        "net..ipv4",
        "net//ipv4",
        "..",
        "../net",
        "net/../ipv4",
        "net.ipv4/..",
        "/tmp/x",
        ".tmp.x",
    ] {
        assert_eq!(
            super::linux::check_sysctl_key(key),
            Err(format!("invalid sysctl key {key:?}"))
        );
    }

    // No `.` in the path, so both spellings name `outside` itself unchecked.
    let dir = tempfile::Builder::new()
        .prefix("sysctl-key-")
        .tempdir()
        .unwrap();
    let outside = dir.path().join("outside");
    std::fs::write(&outside, b"unchanged").unwrap();
    let absolute = outside.to_str().unwrap().to_owned();
    assert!(!absolute.contains('.'), "{absolute}");
    let dotted = absolute.replace('/', ".");
    for key in [absolute.as_str(), dotted.as_str()] {
        assert_eq!(super::linux::sysctl_path(key), outside);
        let refused = format!("invalid sysctl key {key:?}");
        assert_eq!(super::read_sysctl(None, key).unwrap_err(), refused);
        assert_eq!(
            super::write_sysctl(None, key, "changed").unwrap_err(),
            refused
        );
        // Refused before a namespace is entered, even one that is not there.
        assert_eq!(
            super::write_sysctl(Some(Netns::new(RUN_NETNS, "missing")), key, "changed")
                .unwrap_err(),
            refused
        );
    }
    assert_eq!(std::fs::read(&outside).unwrap(), b"unchanged");

    for (key, path) in [
        ("net.ipv4.ip_forward", "/proc/sys/net/ipv4/ip_forward"),
        (
            "net/ipv4/conf/all/rp_filter",
            "/proc/sys/net/ipv4/conf/all/rp_filter",
        ),
        ("kernel.ostype", "/proc/sys/kernel/ostype"),
    ] {
        super::linux::check_sysctl_key(key).unwrap();
        assert_eq!(super::linux::sysctl_path(key), std::path::Path::new(path));
    }
    // The kernel makes kernel.ostype world-readable (0444).
    assert_eq!(
        super::read_sysctl(None, "kernel.ostype").unwrap(),
        "Linux\n"
    );
}
