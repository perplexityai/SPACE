use super::*;

fn mode(path: &Path) -> u32 {
    fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
}

fn names(directory: &Path) -> Vec<String> {
    let mut names = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn persisted_launch_authority_rejects_recycled_pid_and_other_subjects() {
    let id = SandboxId::new();
    let witness = Witness {
        sandbox_id: id,
        pid: 123,
        uid: 2_000_042,
        capability: "a".repeat(64),
        incarnation: Incarnation {
            boot_id: "one boot".into(),
            start_ticks: 21,
            executable_device: 2,
            executable_inode: 3,
            network_namespace: 4,
            cgroup_namespace: 5,
        },
    };
    let encoded = serde_json::to_vec(&witness).unwrap();
    let recovered: Witness = serde_json::from_slice(&encoded).unwrap();
    for (subject, pid, uid, capability, allowed) in [
        (id, 123, 2_000_042, "a".repeat(64), true),
        // An old connection can keep the same SO_PEERCRED PID after replacement.
        (id, 123, 2_000_042, "b".repeat(64), false),
        (id, 123, 2_000_042, String::new(), false),
        (SandboxId::new(), 123, 2_000_042, "a".repeat(64), false),
        (id, 124, 2_000_042, "a".repeat(64), false),
        (id, 123, 10_042, "a".repeat(64), false),
    ] {
        assert_eq!(
            recovered
                .authorize(subject, pid, uid, capability.as_bytes())
                .is_ok(),
            allowed
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn birth_evidence_is_sampled_while_the_original_child_is_pinned()
-> Result<(), Box<dyn std::error::Error>> {
    let mut child = std::process::Command::new("sleep").arg("30").spawn()?;
    let result = (|| {
        let handle = ProcessHandle::open(child.id())?;
        let observed = incarnation(&handle)?;
        assert!(observed.start_ticks > 0);
        assert!(observed.executable_inode > 0);
        assert_eq!(incarnation(&handle)?, observed);
        child.kill()?;
        child.wait()?;
        // Even after reaping makes this numeric PID reusable, the original
        // pidfd must not accept evidence belonging to a successor process.
        incarnation(&handle).unwrap_err();
        Ok::<_, Box<dyn std::error::Error>>(())
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
        child.wait()?;
    }
    result
}

#[test]
fn publishing_replaces_an_unfinished_write_with_owner_only_evidence() {
    let root = tempfile::tempdir().unwrap();
    let id = SandboxId::new();
    let pending = root.path().join(format!("{id}.pending"));
    fs::write(&pending, "interrupted").unwrap();
    publish(root.path(), id, b"witness").unwrap();
    let evidence = root.path().join(id.to_string());
    assert_eq!(fs::read(&evidence).unwrap(), b"witness");
    assert_eq!(mode(&evidence), 0o600);
    assert!(!pending.exists());
    assert_eq!(names(root.path()), [id.to_string()]);
}

#[test]
fn a_failed_rename_returns_its_error_and_leaves_no_pending_evidence() {
    let scratch = tempfile::tempdir().unwrap();
    // Publishing returns the error a path-based rename of a file onto a
    // directory returns, unchanged.
    let (file, directory) = (
        scratch.path().join("file"),
        scratch.path().join("directory"),
    );
    fs::write(&file, "").unwrap();
    fs::create_dir(&directory).unwrap();
    let expected = fs::rename(&file, &directory).unwrap_err();
    let root = tempfile::tempdir().unwrap();
    let id = SandboxId::new();
    fs::create_dir(root.path().join(id.to_string())).unwrap();
    let error = publish(root.path(), id, b"witness").unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("gateway launch evidence unavailable: {expected}")
    );
    let GatewayLaunchError::Io(error) = error else {
        panic!("not an I/O error: {error}");
    };
    assert_eq!(error.kind(), expected.kind());
    assert!(root.path().join(id.to_string()).is_dir());
    assert_eq!(names(root.path()), [id.to_string()]);
}

#[test]
fn a_directory_at_the_pending_name_fails_with_the_unlink_error_and_stays() {
    let scratch = tempfile::tempdir().unwrap();
    // Publishing returns the error a path-based unlink of a directory
    // returns, unchanged: `EISDIR` on Linux, `EPERM` on macOS.
    let directory = scratch.path().join("directory");
    fs::create_dir(&directory).unwrap();
    let expected = fs::remove_file(&directory).unwrap_err();
    let root = tempfile::tempdir().unwrap();
    let id = SandboxId::new();
    let pending = root.path().join(format!("{id}.pending"));
    fs::create_dir(&pending).unwrap();
    let error = publish(root.path(), id, b"witness").unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("gateway launch evidence unavailable: {expected}")
    );
    let GatewayLaunchError::Io(error) = error else {
        panic!("not an I/O error: {error}");
    };
    assert_eq!(error.kind(), expected.kind());
    assert!(pending.is_dir());
    assert_eq!(names(root.path()), [format!("{id}.pending")]);
}
