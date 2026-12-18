use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::unix::fs::symlink;
use std::path::Path;

use super::NonPlaintextReason as R;
use super::*;

/// Synthetic ext4 image (>= 16 KiB): `tag` at 0 and realizable 1 KiB-block ext4 superblock at 1024.
pub(crate) fn synthetic_ext4(len: usize, fill: u8, tag: &[u8]) -> Vec<u8> {
    let sb_start = EXT4_SUPERBLOCK_OFFSET as usize;
    let min_len = 16 * 1024;
    assert!(len >= min_len && tag.len() <= sb_start);
    let mut bytes = vec![fill; len];
    bytes[..tag.len()].copy_from_slice(tag);
    let sb = &mut bytes[sb_start..sb_start + EXT4_SUPERBLOCK_LEN];
    sb.fill(0);
    let blocks = u32::try_from(len / 1024).unwrap();
    let bpg = 8192_u32;
    let groups = (blocks - 1).div_ceil(bpg);
    let ipg = 16_u32;
    for (o, v) in [
        (0x00, ipg * groups),
        (0x04, blocks),
        (0x14, 1),
        (0x18, 0),
        (0x20, bpg),
        (0x24, bpg),
        (0x28, ipg),
        (0x4c, 1),
    ] {
        sb[o..o + 4].copy_from_slice(&v.to_le_bytes());
    }
    sb[0x38..0x3a].copy_from_slice(&EXT4_SUPERBLOCK_MAGIC.to_le_bytes());
    sb[0x58..0x5a].copy_from_slice(&128_u16.to_le_bytes());
    bytes
}

fn open_dir(path: &Path) -> File {
    File::open(path).unwrap()
}

fn classify_content(path: &Path) -> DiskProvenance {
    without_host_dm_probe(|| classify_directory(&open_dir(path)))
}

fn put(dir: &Path, name: &str, bytes: &[u8]) {
    std::fs::write(dir.join(name), bytes).unwrap();
}

fn write_ext4(dir: &Path, name: &str) {
    put(dir, name, &synthetic_ext4(16 * 1024, 0, b"ext4"));
}

fn temp_rootfs(files: &[(&str, &[u8])]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_ext4(dir.path(), ROOTFS_FILE);
    for &(f, b) in files {
        put(dir.path(), f, b);
    }
    dir
}

fn assert_refused(path: &Path, reason: R) {
    assert_eq!(classify_content(path), DiskProvenance::NonPlaintext(reason));
}

fn assert_unproven(path: &Path) {
    let v = classify_content(path);
    assert!(
        matches!(v, DiskProvenance::NonPlaintext(R::Unproven(_))),
        "got {v:?}"
    );
}

#[test]
fn plaintext_ext4_with_valid_instance_metadata_is_allowed() {
    let temp = temp_rootfs(&[
        ("metadata.json", br#"{"template":"base","version":1}"#),
        (
            "manifest.json",
            br#"{"bootable_artifact":"rootfs.ext4","files":{}}"#,
        ),
        (ROOTFS_ZST_FILE, &[0x28, 0xB5, 0x2F, 0xFD, 0]),
        (READY_MARKER_FILE, b"1000\n"),
    ]);
    let dir = open_dir(temp.path());
    let checked = without_host_dm_probe(|| verify_plaintext_directory(&dir)).unwrap();
    let meta = std::fs::metadata(temp.path().join(ROOTFS_FILE)).unwrap();
    assert_eq!(checked.identity(), (meta.dev(), meta.ino()));
    assert_eq!(classify_content(temp.path()), DiskProvenance::Plaintext);

    // Coherent plaintext full-checkpoint siblings preserved by subvolume rollback are allowed.
    let ckpt = temp_rootfs(&[
        ("vmstate", b"fc-vmstate"),
        ("memory", b"fc-memory-pages"),
        (SNAPSHOT_JSON_FILE, br#"{"version":2,"encrypted":false}"#),
        ("runtime.json", br#"{"runtime_family":"firecracker"}"#),
        (".transfer.json", br#"{"from":"n1"}"#),
    ]);
    assert_eq!(classify_content(ckpt.path()), DiskProvenance::Plaintext);

    // Lone, empty, or metadata-less checkpoint state files fail closed.
    let ok = &br#"{"encrypted":false}"#[..];
    for setup in [
        &[("vmstate", &b"v"[..])][..],
        &[("memory", b"m")],
        &[("vmstate", b"v"), ("memory", b"m")],
        &[("vmstate", b""), ("memory", b"m"), (SNAPSHOT_JSON_FILE, ok)],
        &[("vmstate", b"v"), ("memory", b""), (SNAPSHOT_JSON_FILE, ok)],
    ] {
        assert_unproven(temp_rootfs(setup).path());
    }
    put(temp.path(), ".space-prepared-rootfs-in-progress", b"1");
    assert_unproven(temp.path());

    // Manifest-declared template siblings pass with exact SHA-256 + size; isolated single-variable
    // deltas (digest, size, reserved names, .zst.zst, duplicate keys, LUKS) fail closed.
    let (kern, cfg) = (
        b"vmlinux-elf-stub".as_slice(),
        br#"{"extra":true}"#.as_slice(),
    );
    let h = |b: &[u8]| format!("sha256:{}", hex::encode(Sha256::digest(b)));
    let mjson = |k: &[u8], klen: usize, extra: &str| {
        format!(
            r#"{{"files":{{"kernel":{{"digest":"{}","size":{klen}}},"extra-config.json":{{"digest":"{}","size":{}}}{extra}}}}}"#,
            h(k),
            h(cfg),
            cfg.len()
        )
    };
    let mk_sib = |extra: &str, extra_file: Option<(&str, &[u8])>, k: &[u8]| {
        let dir = temp_rootfs(&[
            ("kernel", k),
            ("extra-config.json", cfg),
            (MANIFEST_JSON_FILE, mjson(k, k.len(), extra).as_bytes()),
        ]);
        if let Some((n, b)) = extra_file {
            put(dir.path(), n, b);
        }
        dir
    };
    let sib = mk_sib("", None, kern);
    assert_eq!(classify_content(sib.path()), DiskProvenance::Plaintext);
    put(sib.path(), "kernel", b"vmlinux-tampered");
    assert_unproven(sib.path());
    put(sib.path(), "kernel", kern);
    put(
        sib.path(),
        MANIFEST_JSON_FILE,
        mjson(kern, kern.len() + 1, "").as_bytes(),
    );
    assert_unproven(sib.path());
    for res in [
        "cow.luks",
        crate::rootfs_dmcrypt::POOL_COW_FILE,
        "k.zst.zst",
    ] {
        let e = format!(r#","{res}":{{"digest":"{}","size":8}}"#, h(b"00000000"));
        assert_unproven(mk_sib(&e, Some((res, b"00000000")), kern).path());
    }
    let dup = format!(
        r#","kernel":{{"digest":"{}","size":{}}}"#,
        h(kern),
        kern.len()
    );
    put(
        sib.path(),
        MANIFEST_JSON_FILE,
        mjson(kern, kern.len(), &dup).as_bytes(),
    );
    assert_unproven(sib.path());
    assert_refused(
        mk_sib("", None, b"LUKS\xba\xbe\x00\x02").path(),
        R::LuksHeader,
    );
}

#[test]
fn metadata_siblings_carrying_ciphertext_or_invalid_content_are_refused() {
    let (luks, snap, sj) = (
        &b"LUKS\xba\xbe\x00\x02"[..],
        &b"SnAp\x00\x00\x00\x01"[..],
        SNAPSHOT_JSON_FILE,
    );
    for &(name, payload, ref expected) in &[
        ("metadata.json", luks, Some(R::LuksHeader)),
        ("manifest.json", snap, Some(R::SnapshotStoreHeader)),
        (READY_MARKER_FILE, luks, Some(R::LuksHeader)),
        (ROOTFS_ZST_FILE, luks, Some(R::LuksHeader)),
        ("vmstate", luks, Some(R::LuksHeader)),
        ("memory", snap, Some(R::SnapshotStoreHeader)),
        ("metadata.json", b"not-json", None),
        ("manifest.json", b"[1,2,3]", None),
        (READY_MARKER_FILE, b"not-a-size", None),
        (ROOTFS_ZST_FILE, b"not-zstd-payload", None),
        (sj, br#"{"version":2,"encrypted":true}"#, None),
        (sj, br#"{"rootfs_encryption_source":"s"}"#, None),
        (sj, br#"{"encrypted":false,"encrypted":false}"#, None),
        (
            sj,
            br#"{"rootfs_encryption_source":null,"rootfs_encryption_source":null}"#,
            None,
        ),
        (sj, b"{\"note\":\"\xff\",\"encrypted\":false}", None),
        ("runtime.json", b"not-json", None),
        (".transfer.json", b"[1,2]", None),
    ] {
        let temp = temp_rootfs(&[(name, payload)]);
        match expected {
            Some(r) => assert_refused(temp.path(), r.clone()),
            None => assert_unproven(temp.path()),
        }
    }
}

#[test]
fn renamed_or_removed_marker_with_ciphertext_is_refused() {
    assert_refused(
        temp_rootfs(&[("mystery.bin", b"LUKS\xba\xbe\x00\x02")]).path(),
        R::LuksHeader,
    );
    let nested = temp_rootfs(&[]);
    std::fs::create_dir(nested.path().join("nested")).unwrap();
    put(nested.path(), "nested/hidden.bin", b"LUKS\xba\xbe\x00\x02");
    assert_unproven(nested.path());

    let p = tempfile::tempdir().unwrap();
    put(
        p.path(),
        ROOTFS_FILE,
        &synthetic_ext4(16 * 1024, 0, &LUKS_PRIMARY_MAGIC),
    );
    assert_refused(p.path(), R::LuksHeader);

    for offset in [0x4000usize, 0x1_0000, 0x40_0000] {
        let temp = tempfile::tempdir().unwrap();
        let mut bytes = synthetic_ext4(offset + 64, 0, b"wiped");
        bytes[offset..offset + 6].copy_from_slice(&LUKS2_SECONDARY_MAGIC);
        put(temp.path(), ROOTFS_FILE, &bytes);
        assert_refused(temp.path(), R::LuksHeader);
    }
    for name in [
        crate::rootfs_dmcrypt::POOL_COW_FILE,
        "pool-store.dat",
        ROOTFS_FILE,
    ] {
        assert_refused(
            temp_rootfs(&[(name, b"SnAp\x00\x00\x00\x01")]).path(),
            R::SnapshotStoreHeader,
        );
    }
}

#[test]
fn directory_or_rootfs_mutated_during_dm_probe_fails_closed() {
    let run = |mutate: fn(&Path)| {
        let temp = tempfile::tempdir().unwrap();
        write_ext4(temp.path(), ROOTFS_FILE);
        verify_directory_with(&open_dir(temp.path()), true, |_, _| {
            mutate(temp.path());
            Ok(())
        })
        .unwrap_err()
    };
    let mut_luks = |p: &Path| {
        let rf = p.join(ROOTFS_FILE);
        std::fs::remove_file(&rf).unwrap();
        std::fs::write(&rf, b"LUKS\xba\xbe\x00\x02").unwrap();
    };
    let overwrite_luks = |p: &Path| {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .write(true)
            .open(p.join(ROOTFS_FILE))
            .unwrap()
            .write_all(&LUKS_PRIMARY_MAGIC)
            .unwrap();
    };
    assert_eq!(run(mut_luks), R::LuksHeader);
    assert_eq!(run(overwrite_luks), R::LuksHeader);
    assert!(matches!(
        run(|p| std::fs::write(p.join("extra.bin"), b"x").unwrap()),
        R::Unproven(_)
    ));

    let fin = temp_rootfs(&[("metadata.json", br#"{"v":1}"#)]);
    let dir = open_dir(fin.path());
    let mut scan = WalkState::new();
    scan_directory(&dir, true, &mut scan);
    let checked = finish_scan(&mut scan).unwrap();
    assert_eq!(
        verify_final_identities(&dir, &scan.entry_identities, &checked),
        Ok(())
    );
    put(fin.path(), "metadata.json.new", br#"{"v":2}"#);
    std::fs::rename(
        fin.path().join("metadata.json.new"),
        fin.path().join("metadata.json"),
    )
    .unwrap();
    assert!(matches!(
        verify_final_identities(&dir, &scan.entry_identities, &checked),
        Err(R::Unproven(_))
    ));
}

#[test]
fn discardable_clone_allows_damaged_plaintext_trial_and_probe_errors_stay_unavailable() {
    let temp = tempfile::tempdir().unwrap();
    let (inst, clone) = (temp.path().join("instance"), temp.path().join("clone"));
    std::fs::create_dir(&inst).unwrap();
    std::fs::create_dir(&clone).unwrap();
    write_ext4(&inst, ROOTFS_FILE);
    put(&clone, ROOTFS_FILE, &vec![0u8; 2048]);
    let (inst_fd, clone_fd) = (open_dir(&inst), open_dir(&clone));
    let check = || verify_discardable_plaintext_clone(&clone_fd, &inst_fd);

    without_host_dm_probe(|| {
        let _ = verify_plaintext_directory(&clone_fd).unwrap_err();
        assert_eq!(check(), Ok(()));
        put(&inst, ROOTFS_FILE, &vec![0u8; 2048]);
        assert_eq!(check(), Ok(()));
        put(&clone, ROOTFS_FILE, b"LUKS\xba\xbe\x00\x02");
        assert_eq!(check(), Err(R::LuksHeader));
        put(&clone, ROOTFS_FILE, &vec![0u8; 2048]);
        put(&inst, ROOTFS_FILE, b"LUKS\xba\xbe\x00\x02");
        assert_eq!(check(), Err(R::LuksHeader));
    });

    // Clone mutated during instance probe is caught because clone is verified last.
    write_ext4(&inst, ROOTFS_FILE);
    write_ext4(&clone, ROOTFS_FILE);
    let mut n = 0usize;
    let raced = verify_discardable_plaintext_clone_with(&clone_fd, &inst_fd, |_, _| {
        n += 1;
        if n == 1 {
            put(&clone, "late.luks", b"LUKS\xba\xbe\x00\x02");
        }
        Ok(())
    });
    assert_eq!(raced, Err(R::LuksHeader));
    std::fs::remove_file(clone.join("late.luks")).unwrap();

    assert!(matches!(
        classify_io_error("r", &io::Error::from_raw_os_error(libc::EIO)),
        R::ProbeUnavailable(_)
    ));
    assert!(matches!(
        classify_io_error("r", &io::Error::from(io::ErrorKind::UnexpectedEof)),
        R::Unproven(_)
    ));
    assert!(matches!(
        classify_io_error("o", &io::Error::from_raw_os_error(libc::ELOOP)),
        R::Unproven(_)
    ));

    let id = crate::service::commit_exchange::file_identity(&clone_fd, ROOTFS_FILE)
        .unwrap()
        .unwrap();
    without_host_dm_probe(|| {
        let checked = verify_plaintext_directory(&clone_fd).unwrap();
        assert!(checked.matches_file_identity(id).unwrap());
        assert!(!checked.matches_file_identity((id.0, id.1 + 1)).unwrap());
        assert_eq!(checked.into_file().metadata().unwrap().ino(), id.1);
        let wrong = temp_rootfs(&[]);
        assert!(matches!(
            verify_plaintext_directory(&open_dir(wrong.path()))
                .unwrap()
                .matches_file_identity(id),
            Ok(false)
        ));
    });
    with_dm_probe_unavailable(|| {
        for r in [
            verify_plaintext_directory(&clone_fd).map(|_| ()),
            verify_non_composite_directory(&clone_fd).map(|_| ()),
            check(),
        ] {
            assert!(matches!(r, Err(R::ProbeUnavailable(_))));
        }
    });
}

#[test]
fn fail_closed_on_bad_superblock_subdirs_special_files_and_io_errors() {
    let with_rootfs = |f: fn(&Path)| {
        let temp = tempfile::tempdir().unwrap();
        write_ext4(temp.path(), ROOTFS_FILE);
        f(temp.path());
        assert_unproven(temp.path());
    };

    // Missing rootfs.ext4.
    let temp = tempfile::tempdir().unwrap();
    assert_eq!(
        classify_content(temp.path()),
        DiskProvenance::NonPlaintext(NonPlaintextReason::MissingRootfs)
    );

    // Truncated rootfs.ext4 (< 2048 bytes).
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join(ROOTFS_FILE), vec![0u8; 1500]).unwrap();
    assert_unproven(temp.path());

    // Ext4 superblock geometry: valid (rev0, 2/4 KiB, multi-group, 64-bit, bigalloc) vs invalid.
    let (fext, f64, fba) = (0x0040_u32, EXT4_FEATURE_INCOMPAT_64BIT, 0x0200_u32);
    type SbCase<'a> = (usize, bool, &'a [(usize, u32)], Option<u16>);
    #[rustfmt::skip]
    let sb_cases: &[SbCase<'_>] = &[
        (16 * 1024, true,  &[(0x4c, 0)], Some(0)),
        (64 * 1024, true,  &[(0x00, 32), (0x04, 32), (0x14, 0), (0x18, 1), (0x1c, 1), (0x20, 16384), (0x24, 16384), (0x28, 32)], None),
        (64 * 1024, true,  &[(0x00, 16), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 2), (0x20, 32768), (0x24, 32768), (0x28, 16), (0x60, f64)], Some(256)),
        (32 * 1024, true,  &[(0x00, 32), (0x04, 32), (0x20, 16), (0x24, 16), (0x28, 16)], None),
        (64 * 1024, true,  &[(0x00, 32), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 4), (0x20, 131_072), (0x24, 32_768), (0x28, 32), (0x60, fext), (0x64, fba)], None),
        (16 * 1024, true,  &[(0x00, 16), (0x04, 16), (0x14, 0), (0x18, 0), (0x1c, 2), (0x20, 32_768), (0x24, 8_192), (0x28, 16), (0x60, fext), (0x64, fba)], None),
        (16 * 1024, false, &[(0x00, 0)], None),
        (16 * 1024, false, &[(0x04, 999)], None),
        (16 * 1024, false, &[(0x04, 2)], None),
        (16 * 1024, false, &[(0x18, 7)], None),
        (16 * 1024, false, &[(0x14, 0)], None),
        (16 * 1024, false, &[], Some(200)),
        (16 * 1024, false, &[(0x20, 8), (0x24, 8)], None),
        (16 * 1024, false, &[(0x24, 0)], None),
        (16 * 1024, false, &[(0x00, 112), (0x20, 8), (0x24, 8), (0x28, 56)], None),
        (16 * 1024, false, &[(0x00, 12), (0x28, 12)], Some(256)),
        (16 * 1024, false, &[(0x20, 8_200), (0x24, 8_200)], None),
        (16 * 1024, false, &[(0x14, 0), (0x1c, 2), (0x20, 16_384), (0x24, 8_192), (0x60, fext), (0x64, fba)], None),
        (16 * 1024, false, &[(0x14, 0), (0x1c, 2), (0x20, 32_768), (0x24, 8_192), (0x64, fba)], None),
        (64 * 1024, false, &[(0x00, 32), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 7), (0x20, 1_048_576), (0x24, 32_768), (0x28, 32), (0x60, fext), (0x64, fba)], None),
        (16 * 1024, false, &[(0x60, f64), (0x150, 1)], None),
    ];
    for &(len, ok, patches, ino_sz) in sb_cases {
        let temp = tempfile::tempdir().unwrap();
        let mut img = synthetic_ext4(len, 0, b"ext4");
        let sb = &mut img[1024..2048];
        for &(o, v) in patches {
            sb[o..o + 4].copy_from_slice(&v.to_le_bytes());
        }
        if let Some(sz) = ino_sz {
            sb[0x58..0x5a].copy_from_slice(&sz.to_le_bytes());
        }
        std::fs::write(temp.path().join(ROOTFS_FILE), img).unwrap();
        if ok {
            assert_eq!(classify_content(temp.path()), DiskProvenance::Plaintext);
        } else {
            assert_unproven(temp.path());
        }
    }

    // Deterministic refusal precedence across retryable vs terminal outcomes in both orders.
    for (a, b, win) in [
        (
            R::NestedSubvolume,
            R::ProbeUnavailable("e".into()),
            R::NestedSubvolume,
        ),
        (
            R::ProbeUnavailable("e".into()),
            R::Unproven("u".into()),
            R::ProbeUnavailable("e".into()),
        ),
    ] {
        let (mut s1, mut s2) = (None, None);
        record_refusal(&mut s1, a.clone());
        record_refusal(&mut s1, b.clone());
        record_refusal(&mut s2, b);
        record_refusal(&mut s2, a);
        assert_eq!((s1, s2), (Some(win.clone()), Some(win)));
    }

    // Extra unknown regular file, empty subdir, symlink, FIFO.
    with_rootfs(|p| put(p, "opaque.dat", &vec![0u8; 4096]));
    with_rootfs(|p| std::fs::create_dir(p.join("empty-sub")).unwrap());
    with_rootfs(|p| symlink("/dev/null", p.join("extra")).unwrap());
    with_rootfs(|p| {
        nix::unistd::mkfifo(&p.join("pipe"), Mode::from_bits_truncate(0o600)).unwrap();
    });

    // Hard-linked rootfs.ext4 (st_nlink > 1).
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("clone");
    std::fs::create_dir(&dir).unwrap();
    write_ext4(&dir, ROOTFS_FILE);
    std::fs::hard_link(dir.join(ROOTFS_FILE), temp.path().join("external-link")).unwrap();
    assert_unproven(&dir);

    // Unreadable file when running unprivileged (EACCES fails closed as ProbeUnavailable).
    if !nix::unistd::geteuid().is_root() {
        use std::os::unix::fs::PermissionsExt;
        let temp = temp_rootfs(&[]);
        let rootfs = temp.path().join(ROOTFS_FILE);
        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert!(matches!(
            classify_content(temp.path()),
            DiskProvenance::NonPlaintext(R::ProbeUnavailable(_))
        ));
        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn write_sysfs_block(sysfs: &Path, name: &str, dev: &str, holders: &[&str], dm_uuid: Option<&str>) {
    let dir = sysfs.join("class/block").join(name);
    std::fs::create_dir_all(dir.join("holders")).unwrap();
    std::fs::write(dir.join("dev"), format!("{dev}\n")).unwrap();
    for holder in holders {
        std::fs::write(dir.join("holders").join(holder), b"").unwrap();
    }
    if let Some(uuid) = dm_uuid {
        std::fs::create_dir_all(dir.join("dm")).unwrap();
        std::fs::write(dir.join("dm/uuid"), format!("{uuid}\n")).unwrap();
    }
}

#[test]
fn bound_dm_seam_catches_crypt_snapshot_partitions_and_probe_errors() {
    let (cdev, odev) = (777u64, 888u64);
    let (devs, inos) = (BTreeSet::from([cdev]), BTreeSet::new());
    type B<'a> = (&'a str, &'a str, &'a [&'a str], Option<&'a str>);
    let mk = |bs: &[B<'_>]| {
        let d = tempfile::tempdir().unwrap();
        for &(n, dev, h, u) in bs {
            write_sysfs_block(d.path(), n, dev, h, u);
        }
        d
    };
    let on = |_: &str, _: u32, _: u32| Ok(Some((cdev, 1)));
    let no_l = |_: &str, _: u32, _: u32| unreachable!();
    let no_d = |_: u32, _: u32| unreachable!();
    let unavail = |r: Result<(), R>| assert!(matches!(r, Err(R::ProbeUnavailable(_))));
    type ReadLoopFn<'a> = &'a mut dyn FnMut(&str, u32, u32) -> io::Result<Option<(u64, u64)>>;
    let run = |p: &Path, rl: ReadLoopFn<'_>, st: &mut dyn FnMut(u32, u32) -> io::Result<String>| {
        check_bound_dm_in(p, &devs, &inos, rl, st)
    };
    #[rustfmt::skip]
    let (s1, s2, s3, s4, s5, s6) = (
        mk(&[("loop5", "7:5", &["dm-2"], None), ("dm-2", "253:2", &[], Some("CRYPT-LUKS2-a"))]),
        mk(&[("loop5", "7:5", &["dm-2"], None), ("dm-2", "253:2", &[], Some(""))]),
        mk(&[("loop5", "7:5", &["dm-0"], None), ("dm-0", "253:0", &["dm-1"], Some("")), ("dm-1", "253:1", &[], Some(""))]),
        mk(&[("loop0", "7:0", &[], None), ("loop0p1", "259:0", &["dm-4"], None), ("dm-4", "253:4", &[], Some("CRYPT-LUKS2-p"))]),
        mk(&[("loop0", "7:0", &[], None), ("loop1", "7:1", &["dm-9"], None), ("dm-9", "253:9", &[], Some("CRYPT-LUKS2-o"))]),
        mk(&[("loop3", "7:3", &["dm-3"], None)]),
    );
    assert_eq!(
        run(s1.path(), &mut { on }, &mut { no_d }),
        Err(R::BoundDeviceMapper)
    );
    let st2 = &mut |j, m| {
        assert_eq!((j, m), (253, 2));
        Ok("0 8192 crypt\n".into())
    };
    assert_eq!(run(s2.path(), &mut { on }, st2), Err(R::BoundDeviceMapper));
    let st3 = &mut |j, m| {
        assert_eq!(j, 253);
        Ok(if m == 0 {
            "0 8192 linear\n"
        } else {
            "0 8192 snapshot 16/8192 16\n"
        }
        .into())
    };
    assert_eq!(run(s3.path(), &mut { on }, st3), Err(R::BoundDeviceMapper));

    let rl4 = &mut |n: &str, j, m| {
        assert_eq!((n, j, m), ("loop0", 7, 0));
        Ok(Some((cdev, 1)))
    };
    assert_eq!(
        run(s4.path(), rl4, &mut { no_d }),
        Err(R::BoundDeviceMapper)
    );
    std::fs::remove_file(s4.path().join("class/block/loop0/dev")).unwrap();
    unavail(run(s4.path(), &mut { no_l }, &mut { no_d }));

    let rl5 = &mut |n: &str, _, _| {
        assert_eq!(n, "loop1");
        Ok(Some((odev, 42)))
    };
    assert_eq!(run(s5.path(), rl5, &mut { no_d }), Ok(()));
    let h6 = s6.path().join("class/block/loop3/holders/dm-3");
    let rl6 = &mut |_: &str, _, _| {
        std::fs::remove_file(&h6).unwrap();
        Ok(None)
    };
    assert_eq!(run(s6.path(), rl6, &mut { no_d }), Ok(()));
    unavail(run(
        mk(&[("loop3", "7:3", &["dm-3"], None)]).path(),
        &mut |_, _, _| Ok(None),
        &mut { no_d },
    ));

    let se = mk(&[("loop5", "7:5", &["dm-2"], Some(""))]);
    unavail(run(
        se.path(),
        &mut |_, _, _| Err(io::Error::other("EACCES")),
        &mut { no_d },
    ));
    for bad in [
        Err(io::Error::other("dmsetup EIO")),
        Ok(String::new()),
        Ok("malformed\n".into()),
    ] {
        let mut slot = Some(bad);
        unavail(run(s2.path(), &mut { on }, &mut |_, _| {
            slot.take().unwrap()
        }));
    }
    assert!(matches!(
        run(s2.path(), &mut { on }, &mut |_, _| Ok(
            "0 8192 linear\n".into()
        )),
        Err(R::Unproven(_))
    ));
    unavail(run(
        tempfile::tempdir().unwrap().path(),
        &mut { no_l },
        &mut { no_d },
    ));
    let (ed, oi) = (BTreeSet::new(), BTreeSet::from([(cdev, 42)]));
    let ri = |ino| {
        check_bound_dm_in(
            s1.path(),
            &ed,
            &oi,
            move |_, _, _| Ok(Some((cdev, ino))),
            no_d,
        )
    };
    assert_eq!((ri(42), ri(99)), (Err(R::BoundDeviceMapper), Ok(())));
}

#[cfg(target_os = "linux")]
mod linux_btrfs {
    use std::path::PathBuf;

    use super::*;
    use crate::device_backing::{Backing, LoopDevice};
    use crate::service::artifact_fs::{self, btrfs};
    use crate::service::launch_source::AttemptDisk;
    use crate::service::trusted_paths;

    const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
    const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";

    struct BtrfsFixture {
        _temp: tempfile::TempDir,
        root: PathBuf,
        sandbox: File,
        disk: AttemptDisk,
    }

    impl BtrfsFixture {
        fn new() -> Option<Self> {
            let temp =
                tempfile::tempdir_in(crate::device_backing::tests::btrfs_fixture_dir()?).unwrap();
            let root = temp.path().canonicalize().unwrap();
            let sandbox = trusted_paths::open_directory(&root).unwrap();
            btrfs::create(&sandbox, "instance".as_ref()).unwrap();
            std::fs::write(
                root.join("instance").join(ROOTFS_FILE),
                synthetic_ext4(4 * 1024 * 1024, 0, b"E0"),
            )
            .unwrap();
            std::fs::create_dir(root.join("snapshots")).unwrap();
            let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
            Some(Self {
                _temp: temp,
                root,
                sandbox,
                disk,
            })
        }
        fn dir(&self, rel: &str) -> File {
            trusted_paths::open_directory(&self.root.join(rel)).unwrap()
        }
        fn clone_path(&self) -> PathBuf {
            self.root.join("snapshots").join(self.disk.snapshot_name())
        }
        fn make_clone(&self) -> File {
            btrfs::snapshot(
                &self.dir("instance"),
                &self.dir("snapshots"),
                self.disk.snapshot_name().as_ref(),
                false,
            )
            .unwrap();
            trusted_paths::open_directory(&self.clone_path()).unwrap()
        }
        fn remove_clone(&self) {
            let _ =
                artifact_fs::remove_at(&self.dir("snapshots"), self.disk.snapshot_name().as_ref());
        }
    }

    impl Drop for BtrfsFixture {
        fn drop(&mut self) {
            if let Ok(snaps) = trusted_paths::open_directory(&self.root.join("snapshots"))
                && let Ok(entries) = artifact_fs::entries(&snaps)
            {
                for name in entries {
                    let _ = artifact_fs::remove_at(&snaps, &name);
                }
            }
            let _ = artifact_fs::remove_at(&self.sandbox, "instance".as_ref());
        }
    }

    struct DmGuard(Option<String>);

    impl DmGuard {
        fn run(args: &[&str], check: bool) {
            let mut cmd = crate::host_command::Command::new("dmsetup");
            cmd.args(args);
            let out =
                crate::host_command::output(&mut cmd, crate::host_command::MUTATION_BUDGET, &[])
                    .unwrap();
            assert!(
                !check || out.status.success(),
                "dmsetup {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        fn create(name: String, table: &str) -> Self {
            Self::run(&["create", &name, "--table", table], true);
            Self(Some(name))
        }
        fn remove(mut self) {
            if let Some(name) = self.0.take() {
                Self::run(&["remove", "--retry", &name], true);
            }
        }
    }

    impl Drop for DmGuard {
        fn drop(&mut self) {
            if let Some(name) = self.0.take() {
                Self::run(&["remove", "--retry", &name], false);
            }
        }
    }

    fn assert_clone_refused(fx: &BtrfsFixture, clone: &File, expected: R) {
        assert_eq!(
            classify_directory(clone),
            DiskProvenance::NonPlaintext(expected.clone())
        );
        assert_eq!(verify_non_composite_directory(clone).unwrap_err(), expected);
        assert_eq!(
            verify_discardable_plaintext_clone(clone, &fx.dir("instance")).unwrap_err(),
            expected
        );
        assert!(fx.clone_path().exists(), "refused clone must remain intact");
    }

    #[test]
    #[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
    fn provenance_refuses_renamed_unbound_and_pool_clones_and_allows_plaintext_on_btrfs() {
        let Some(fx) = BtrfsFixture::new() else {
            return;
        };
        for (name, bytes, reason) in [
            ("opaque.img", &b"LUKS\xba\xbe\x00\x02"[..], R::LuksHeader),
            (
                "pool.dat",
                &b"SnAp\x00\x00\x00\x01"[..],
                R::SnapshotStoreHeader,
            ),
        ] {
            let clone = fx.make_clone();
            put(&fx.clone_path(), name, bytes);
            assert_clone_refused(&fx, &clone, reason);
            fx.remove_clone();
        }
        let clone = fx.make_clone();
        let checked = verify_plaintext_directory(&clone).unwrap();
        let em = std::fs::metadata(fx.clone_path().join(ROOTFS_FILE)).unwrap();
        assert_eq!(checked.identity(), (em.dev(), em.ino()));
        let om = checked.into_file().metadata().unwrap();
        assert_eq!((om.dev(), om.ino()), (em.dev(), em.ino()));
        verify_discardable_plaintext_clone(&clone, &fx.dir("instance")).unwrap();
        fx.remove_clone();
        assert!(fx.root.join("instance").join(ROOTFS_FILE).exists());
    }

    #[test]
    #[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
    fn provenance_refuses_lone_crypt_leg_and_bound_snapshot_over_clone_on_btrfs() {
        let Some((_, sbx)) = crate::device_backing::tests::enter_isolated_btrfs_test(
            "service::encryption_provenance::tests::linux_btrfs::provenance_refuses_lone_crypt_leg_and_bound_snapshot_over_clone_on_btrfs",
        ) else {
            return;
        };
        let Some(fx) = BtrfsFixture::new() else {
            return;
        };
        let clone = fx.make_clone();
        let rootfs_path = fx.clone_path().join(ROOTFS_FILE);
        let sectors = 4 * 1024 * 1024 / 512;

        // 1. Lone plain dm-crypt leg over the clone's rootfs loop (no extra files/LUKS magic).
        {
            let backing = Backing::open(&rootfs_path, true).unwrap().unwrap();
            let loop_dev = LoopDevice::attach(&backing, false).unwrap();
            let key = format!("{}{}", "11".repeat(32), "22".repeat(32));
            let tbl = format!(
                "0 {sectors} crypt aes-xts-plain64 {key} 0 {} 0",
                loop_dev.path().display()
            );
            let dm = DmGuard::create(format!("sbxroot-{sbx}-cow"), &tbl);
            assert_clone_refused(&fx, &clone, R::BoundDeviceMapper);
            dm.remove();
        }
        // 2. Disjoint dm-snapshot over the clone's loop whose COW lives outside the clone dir.
        {
            let cow_path = fx.root.join("disjoint-cow.bin");
            std::fs::write(&cow_path, vec![0u8; 4 * 1024 * 1024]).unwrap();
            let (ob, cb) = (
                Backing::open(&rootfs_path, false).unwrap().unwrap(),
                Backing::open(&cow_path, true).unwrap().unwrap(),
            );
            let (ol, cl) = (
                LoopDevice::attach(&ob, true).unwrap(),
                LoopDevice::attach(&cb, false).unwrap(),
            );
            let tbl = format!(
                "0 {sectors} snapshot {} {} P 16",
                ol.path().display(),
                cl.path().display()
            );
            let dm = DmGuard::create(format!("sbxroot-{sbx}"), &tbl);
            assert_clone_refused(&fx, &clone, R::BoundDeviceMapper);
            dm.remove();
        }
        assert_eq!(classify_directory(&clone), DiskProvenance::Plaintext);
        verify_discardable_plaintext_clone(&clone, &fx.dir("instance")).unwrap();
        fx.remove_clone();
        assert!(!fx.clone_path().exists());
    }
}
