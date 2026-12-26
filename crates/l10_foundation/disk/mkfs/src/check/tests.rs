use std::{fs, os::unix::fs::symlink, path::Path, time::Duration};

use tempfile::TempDir;

use super::*;
use crate::{Tool, Wanted, child::tests::stand_in, child::tests::tool, make_file_system};

const SIZE: u64 = 8 << 20;

fn wanted() -> Wanted {
    Wanted {
        uuid: uuid::Uuid::from_u128(1),
        root_uid: 0,
        root_gid: 0,
        mke2fs: tool("mkfs.ext4"),
        e2fsck: tool("e2fsck"),
        time_limit: Duration::from_secs(30),
    }
}

fn refused_with(path: &Path, device_id: u32, size_bytes: u64, wanted: Wanted) -> MkfsError {
    let file = NewWriteFile::of_a_new_make_serve(path, 259, 7, device_id, size_bytes, 1);
    make_file_system(file, wanted, || None).expect_err("must be refused")
}

fn refused(path: &Path, device_id: u32, size_bytes: u64) -> MkfsError {
    refused_with(path, device_id, size_bytes, wanted())
}

#[test]
fn what_is_not_the_named_block_device_is_refused_and_not_written() {
    let dir = TempDir::new().unwrap();
    let regular = dir.path().join("ublkb7");
    let before = vec![0; SIZE as usize];
    fs::write(&regular, &before).unwrap();
    let links = dir.path().join("links");
    fs::create_dir(&links).unwrap();
    let link = links.join("ublkb7");
    symlink(&regular, &link).unwrap();

    assert!(matches!(refused(&regular, 8, SIZE), MkfsError::Name { .. }));
    assert!(matches!(
        refused(&regular, 7, SIZE + 1),
        MkfsError::SizeNotBlocks { .. }
    ));
    assert!(matches!(
        refused(&regular, 7, 0),
        MkfsError::SizeNotBlocks { .. }
    ));
    assert!(matches!(
        refused(&regular, 7, SIZE),
        MkfsError::NotBlockDevice(_)
    ));
    assert!(matches!(
        refused(&link, 7, SIZE),
        MkfsError::SymbolicLink(_)
    ));
    assert!(fs::read(&regular).unwrap() == before);
}

#[test]
fn another_device_number_is_refused() {
    let file = NewWriteFile::of_a_new_make_serve("/dev/ublkb7", 259, 7, 7, SIZE, 1);

    check_number(&file, libc::makedev(259, 7)).unwrap();
    assert!(matches!(
        check_number(&file, libc::makedev(259, 8)),
        Err(MkfsError::WrongDeviceNumber {
            major: 259,
            minor: 8
        })
    ));
}

#[test]
fn a_partition_and_an_unknown_device_are_refused() {
    let sys = TempDir::new().unwrap();
    fs::create_dir(sys.path().join("259:7")).unwrap();
    check_not_partition(sys.path(), 259, 7).unwrap();

    assert!(matches!(
        check_not_partition(sys.path(), 259, 8),
        Err(MkfsError::Io { .. })
    ));
    fs::write(sys.path().join("259:7/partition"), "1\n").unwrap();
    assert!(matches!(
        check_not_partition(sys.path(), 259, 7),
        Err(MkfsError::Partition)
    ));
}

#[test]
fn a_mounted_device_is_refused_by_its_whole_number() {
    let table = "36 25 259:71 / /data rw,relatime shared:1 - ext4 /dev/x rw\n";

    check_not_mounted(table, 259, 7).unwrap();
    assert!(matches!(
        check_not_mounted(table, 259, 71),
        Err(MkfsError::Mounted)
    ));
}

#[test]
fn another_size_is_refused() {
    let file = tempfile::tempfile().unwrap();
    file.set_len(SIZE).unwrap();

    check_size(&file, SIZE).unwrap();
    assert!(matches!(
        check_size(&file, SIZE + 4096),
        Err(MkfsError::WrongSize { found: SIZE, .. })
    ));
}

/// A refusal for the tool, not for the regular file standing in for the device,
/// shows that the tools are tried before the device is looked at.
#[test]
fn a_tool_that_cannot_be_run_is_refused_before_the_device() {
    let dir = TempDir::new().unwrap();
    let device = dir.path().join("ublkb7");
    let before = vec![0; SIZE as usize];
    fs::write(&device, &before).unwrap();
    let not_executable = dir.path().join("plain");
    fs::write(&not_executable, "#!/bin/sh\n").unwrap();

    for missing in [dir.path().join("absent"), not_executable] {
        for tool in [Tool::Mke2fs, Tool::E2fsck] {
            let mut wanted = wanted();
            match tool {
                Tool::Mke2fs => wanted.mke2fs = missing.clone(),
                Tool::E2fsck => wanted.e2fsck = missing.clone(),
            }

            let error = refused_with(&device, 7, SIZE, wanted);

            assert!(
                matches!(error, MkfsError::ToolNotRunnable { tool: named, .. } if named == tool),
                "{error:?}"
            );
        }
    }
    assert!(fs::read(&device).unwrap() == before);
}

#[test]
fn a_mke2fs_that_refuses_the_trial_run_never_gets_the_device() {
    let dir = TempDir::new().unwrap();
    let device = dir.path().join("ublkb7");
    let before = vec![0; SIZE as usize];
    fs::write(&device, &before).unwrap();
    let calls = dir.path().join("calls");
    let body = format!(
        "printf '%s\\n' \"$*\" >> '{}'\necho unknown option >&2\nexit 1",
        calls.display()
    );
    let mut wanted = wanted();
    wanted.mke2fs = stand_in(dir.path(), "mke2fs", &body);

    let error = refused_with(&device, 7, SIZE, wanted);

    assert!(
        matches!(&error, MkfsError::ToolRefused { tool: Tool::Mke2fs, output, .. } if output == "unknown option"),
        "{error:?}"
    );
    let calls = fs::read_to_string(calls).unwrap();
    assert_eq!(calls.lines().count(), 1);
    assert!(calls.starts_with("-n "), "{calls}");
    assert!(fs::read(&device).unwrap() == before);
}

#[test]
fn a_trial_run_past_the_limit_says_the_device_was_not_touched() {
    let dir = TempDir::new().unwrap();
    let device = dir.path().join("ublkb7");
    fs::write(&device, vec![0; SIZE as usize]).unwrap();
    let mut wanted = wanted();
    wanted.mke2fs = stand_in(dir.path(), "mke2fs", "PATH=/usr/bin:/bin exec sleep 30");
    wanted.time_limit = Duration::from_secs(1);

    let error = refused_with(&device, 7, SIZE, wanted);

    assert!(
        error.to_string().contains("the device was not touched"),
        "{error}"
    );
}
