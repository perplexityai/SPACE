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
    assert!(len >= 16 * 1024 && tag.len() <= sb_start);
    let mut bytes = vec![fill; len];
    bytes[..tag.len()].copy_from_slice(tag);
    let sb = &mut bytes[sb_start..sb_start + EXT4_SUPERBLOCK_LEN];
    sb.fill(0);
    let (blocks, bpg, ipg) = (u32::try_from(len / 1024).unwrap(), 8192_u32, 16_u32);
    let groups = (blocks - 1).div_ceil(bpg);
    #[rustfmt::skip]
    let fields = [(0x00, ipg * groups), (0x04, blocks), (0x14, 1), (0x18, 0), (0x20, bpg), (0x24, bpg), (0x28, ipg), (0x4c, 1), (0x54, 11)];
    for (o, v) in fields {
        sb[o..o + 4].copy_from_slice(&v.to_le_bytes());
    }
    sb[0x38..0x3a].copy_from_slice(&EXT4_SUPERBLOCK_MAGIC.to_le_bytes());
    sb[0x58..0x5a].copy_from_slice(&128_u16.to_le_bytes());
    bytes
}

fn open_dir(path: &Path) -> File {
    File::open(path).unwrap()
}

fn without_host_dm_probe<T>(f: impl FnOnce() -> T) -> T {
    with_test_dm_probe(TestDmProbe::Skip, f)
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
    let zst_ok: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD, 0x20, 0x00, 0x01, 0x00, 0x00];
    let temp = temp_rootfs(&[
        ("metadata.json", br#"{"template":"base","version":1}"#),
        (
            "manifest.json",
            br#"{"bootable_artifact":"rootfs.ext4","files":{"rootfs.ext4.zst":{"size":9}}}"#,
        ),
        (ROOTFS_ZST_FILE, zst_ok),
        (READY_MARKER_FILE, b"1000\n"),
    ]);
    let p = temp.path();
    let checked = without_host_dm_probe(|| verify_plaintext_directory(&open_dir(p))).unwrap();
    let meta = std::fs::metadata(p.join(ROOTFS_FILE)).unwrap();
    assert_eq!(checked.identity(), (meta.dev(), meta.ino()));
    assert_eq!(classify_content(p), DiskProvenance::Plaintext);
    put(
        p,
        MANIFEST_JSON_FILE,
        br#"{"files":{"rootfs.ext4.zst":{"size":10}}}"#,
    );
    assert_unproven(p);
    put(p, MANIFEST_JSON_FILE, br#"{"files":{}}"#);

    // Coherent plaintext full-checkpoint siblings preserved by subvolume rollback are allowed.
    let ckpt = temp_rootfs(&[
        ("vmstate", b"fc-vmstate"),
        ("memory", b"fc-memory-pages"),
        (SNAPSHOT_JSON_FILE, br#"{"version":2,"encrypted":false}"#),
        ("runtime.json", br#"{"runtime_family":"firecracker"}"#),
        (".transfer.json", br#"{"from":"n1"}"#),
    ]);
    assert_eq!(classify_content(ckpt.path()), DiskProvenance::Plaintext);

    // Missing snapshot.json emits its stable code; incomplete/empty siblings fail closed.
    let (sj, ok) = (SNAPSHOT_JSON_FILE, &br#"{"encrypted":false}"#[..]);
    for s in [
        &[("vmstate", &b""[..])][..],
        &[("vmstate", &b"v"[..])],
        &[("memory", b"m")],
        &[("vmstate", b"v"), ("memory", b"m")],
    ] {
        let got = classify_content(temp_rootfs(s).path());
        assert_eq!(got, DiskProvenance::NonPlaintext(R::MissingSnapshotSidecar));
    }
    for s in [
        &[("vmstate", &b""[..]), ("memory", b"m"), (sj, ok)][..],
        &[("vmstate", b"v"), ("memory", b""), (sj, ok)],
        &[("vmstate", b"v"), (sj, ok)],
    ] {
        assert_unproven(temp_rootfs(s).path());
    }
    put(p, ".space-prepared-rootfs-in-progress", b"1");
    assert_unproven(p);

    // Manifest-declared template siblings pass with exact SHA-256 or BLAKE3 + size; unknown
    // algorithms and isolated deltas (digest, size, reserved names, .zst.zst, dup keys, LUKS) fail.
    let (kern, cfg) = (&b"vmlinux-elf-stub"[..], &br#"{"extra":true}"#[..]);
    let h = |b: &[u8]| format!("sha256:{}", hex::encode(Sha256::digest(b)));
    let b3 = |b: &[u8]| format!("blake3:{}", blake3::hash(b).to_hex());
    let mj = |k: &[u8], kl: usize, ex: &str| {
        let (hk, hc, cl) = (h(k), b3(cfg), cfg.len());
        format!(
            r#"{{"files":{{"kernel":{{"digest":"{hk}","size":{kl}}},"extra-config.json":{{"digest":"{hc}","size":{cl}}}{ex}}}}}"#
        )
    };
    let mk_sib = |ex: &str, ef: Option<(&str, &[u8])>, k: &[u8]| {
        let m = mj(k, k.len(), ex);
        let d = temp_rootfs(&[
            ("kernel", k),
            ("extra-config.json", cfg),
            (MANIFEST_JSON_FILE, m.as_bytes()),
        ]);
        if let Some((n, b)) = ef {
            put(d.path(), n, b);
        }
        d
    };
    let sib = mk_sib("", None, kern);
    let sp = sib.path();
    assert_eq!(classify_content(sp), DiskProvenance::Plaintext);
    let unk = format!(
        r#","alt":{{"digest":"sha512:{}","size":1}}"#,
        "00".repeat(64)
    );
    assert_unproven(mk_sib(&unk, Some(("alt", b"x")), kern).path());
    put(sp, "kernel", b"vmlinux-tampered");
    assert_unproven(sp);
    put(sp, "kernel", kern);
    put(
        sp,
        MANIFEST_JSON_FILE,
        mj(kern, kern.len() + 1, "").as_bytes(),
    );
    assert_unproven(sp);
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
        sp,
        MANIFEST_JSON_FILE,
        mj(kern, kern.len(), &dup).as_bytes(),
    );
    assert_unproven(sp);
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
    for (name, payload, reason) in [
        ("metadata.json", luks, R::LuksHeader),
        ("manifest.json", snap, R::SnapshotStoreHeader),
        (READY_MARKER_FILE, luks, R::LuksHeader),
        (ROOTFS_ZST_FILE, luks, R::LuksHeader),
        ("vmstate", luks, R::LuksHeader),
        ("memory", snap, R::SnapshotStoreHeader),
    ] {
        assert_refused(temp_rootfs(&[(name, payload)]).path(), reason);
    }
    let bad_zst_res: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD, 0x28, 0, 1, 0, 0];
    for &(name, payload) in &[
        ("metadata.json", &b"not-json"[..]),
        ("manifest.json", b"[1,2,3]"),
        (READY_MARKER_FILE, b"not-a-size"),
        (READY_MARKER_FILE, b"0\n"),
        (READY_MARKER_FILE, b"131073\n"),
        (ROOTFS_ZST_FILE, b"not-zstd-payload"),
        (ROOTFS_ZST_FILE, &[0x28, 0xB5, 0x2F, 0xFD]),
        (ROOTFS_ZST_FILE, bad_zst_res),
        (sj, br#"{"version":2,"encrypted":true}"#),
        (sj, br#"{"rootfs_encryption_source":"s"}"#),
        (sj, br#"{"encrypted":false,"rootfs_encryption_source":"s"}"#),
        (sj, br#"{"encrypted":false,"rootfs_encryption_source":""}"#),
        ("metadata.json", br#"{"encrypted":true}"#),
        ("metadata.json", br#"{"rootfs_encryption_source":"s"}"#),
        ("runtime.json", br#"{"encrypted":true}"#),
        (".transfer.json", br#"{"encrypted":true}"#),
        ("runtime.json", b"not-json"),
        (".transfer.json", b"[1,2]"),
    ] {
        assert_unproven(temp_rootfs(&[(name, payload)]).path());
    }
}

#[test]
fn renamed_or_removed_marker_with_ciphertext_is_refused() {
    let luks = &b"LUKS\xba\xbe\x00\x02"[..];
    assert_refused(temp_rootfs(&[("mystery.bin", luks)]).path(), R::LuksHeader);
    let nested = temp_rootfs(&[]);
    std::fs::create_dir(nested.path().join("nested")).unwrap();
    put(nested.path(), "nested/hidden.bin", luks);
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
        let p = temp.path();
        verify_directory_with(&open_dir(p), true, |_, _| {
            mutate(p);
            Ok(())
        })
        .unwrap_err()
    };
    assert_eq!(
        run(|p| {
            let rf = p.join(ROOTFS_FILE);
            std::fs::remove_file(&rf).unwrap();
            std::fs::write(&rf, b"LUKS\xba\xbe\x00\x02").unwrap();
        }),
        R::LuksHeader
    );
    assert_eq!(
        run(|p| {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(p.join(ROOTFS_FILE))
                .unwrap();
            f.write_all(&LUKS_PRIMARY_MAGIC).unwrap();
        }),
        R::LuksHeader
    );
    assert!(matches!(run(|p| put(p, "extra.bin", b"x")), R::Unproven(_)));

    let fin = temp_rootfs(&[("metadata.json", br#"{"v":1}"#)]);
    let dir = open_dir(fin.path());
    let mut scan = WalkState::new();
    scan_directory(&dir, true, &mut scan);
    let checked = finish_scan(&mut scan).unwrap();
    let check_ids = || verify_final_identities(&dir, &scan.entry_identities, &checked);
    assert_eq!(check_ids(), Ok(()));
    put(fin.path(), "metadata.json.new", br#"{"v":2}"#);
    std::fs::rename(
        fin.path().join("metadata.json.new"),
        fin.path().join("metadata.json"),
    )
    .unwrap();
    assert!(matches!(check_ids(), Err(R::Unproven(_))));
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

    let eio = classify_io_error("r", &io::Error::from_raw_os_error(libc::EIO));
    let eof = classify_io_error("r", &io::Error::from(io::ErrorKind::UnexpectedEof));
    let eloop = classify_io_error("o", &io::Error::from_raw_os_error(libc::ELOOP));
    assert!(matches!(eio, R::ProbeUnavailable(_)));
    assert!(matches!((eof, eloop), (R::Unproven(_), R::Unproven(_))));

    let id = crate::service::commit_exchange::file_identity(&clone_fd, ROOTFS_FILE)
        .unwrap()
        .unwrap();
    without_host_dm_probe(|| {
        let checked = verify_plaintext_directory(&clone_fd).unwrap();
        assert!(checked.matches_file_identity(id).unwrap());
        assert!(!checked.matches_file_identity((id.0, id.1 + 1)).unwrap());
        assert_eq!(checked.into_file().metadata().unwrap().ino(), id.1);
        let wrong = temp_rootfs(&[]);
        let w = verify_plaintext_directory(&open_dir(wrong.path())).unwrap();
        assert!(!w.matches_file_identity(id).unwrap());
    });
    with_test_dm_probe(TestDmProbe::Unavailable, || {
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
fn missing_snapshot_sidecar_fails_closed_across_scanner_and_settlement() {
    let legacy = temp_rootfs(&[("vmstate", b"fc-vmstate"), ("memory", b"fc-memory")]);
    let (lp, plain) = (legacy.path(), temp_rootfs(&[]));
    let (lfd, pfd) = (open_dir(lp), open_dir(plain.path()));
    let (strict, settle) = (verify_plaintext_directory, verify_non_composite_directory);
    without_host_dm_probe(|| {
        for err in [
            strict(&lfd).unwrap_err(),
            settle(&lfd).unwrap_err(),
            verify_discardable_plaintext_clone(&pfd, &lfd).unwrap_err(),
            verify_discardable_plaintext_clone(&lfd, &pfd).unwrap_err(),
        ] {
            let msg = err.to_string();
            assert_eq!(err, R::MissingSnapshotSidecar);
            assert!(msg.starts_with("MISSING_SNAPSHOT_SIDECAR:"), "{msg}");
        }
        put(lp, ROOTFS_FILE, b"corrupt-ext4");
        assert_eq!(strict(&lfd).unwrap_err(), R::MissingSnapshotSidecar);
        write_ext4(lp, ROOTFS_FILE);
        let dm = verify_directory_with(&lfd, false, |_, _| Err(R::BoundDeviceMapper));
        assert_eq!(dm.unwrap_err(), R::BoundDeviceMapper);
        put(lp, "memory", b"LUKS\xba\xbe\x00\x02");
        assert_eq!(settle(&lfd).unwrap_err(), R::LuksHeader);
        put(lp, "memory", b"fc-memory");
        put(lp, SNAPSHOT_JSON_FILE, br#"{"encrypted":true}"#);
        assert!(matches!(strict(&lfd), Err(R::Unproven(_))));
        put(lp, SNAPSHOT_JSON_FILE, br#"{"encrypted":false}"#);
        assert!(strict(&lfd).is_ok() && settle(&lfd).is_ok());
        verify_discardable_plaintext_clone(&pfd, &lfd).unwrap();
        verify_discardable_plaintext_clone(&lfd, &pfd).unwrap();
    });
}

#[test]
fn omitted_malformed_and_contradictory_snapshot_sidecars_fail_closed() {
    let ckpt = temp_rootfs(&[("vmstate", b"fc-vmstate"), ("memory", b"fc-memory")]);
    let (cp, plain, sj) = (ckpt.path(), temp_rootfs(&[]), SNAPSHOT_JSON_FILE);
    let (cfd, pfd) = (open_dir(cp), open_dir(plain.path()));
    let (strict, settle) = (verify_plaintext_directory, verify_non_composite_directory);
    let unp = |r: Result<CheckedPlaintextRootfs, R>| matches!(r, Err(R::Unproven(_)));
    let omit = (R::OmittedEncryptedField, "OMITTED_ENCRYPTED_FIELD:");
    let bad = (R::MalformedSnapshotSidecar, "MALFORMED_SNAPSHOT_SIDECAR:");
    let dup = br#"{"rootfs_encryption_source":null,"rootfs_encryption_source":null}"#;
    let null_src = br#"{"encrypted":null,"rootfs_encryption_source":"s"}"#;
    without_host_dm_probe(|| {
        for (payload, (want, pfx)) in [
            (&br#"{"version":2,"sandbox_id":"sbx"}"#[..], &omit),
            (br#"{"sandbox_id":"sbx","name":"s1","type":"full"}"#, &omit),
            (br#"{"label":"l"}"#, &omit),
            (b"{}", &bad),
            (br#"{"encrypted":null}"#, &bad),
            (&null_src[..], &bad),
            (br#"{"encrypted":"false"}"#, &bad),
            (b"", &bad),
            (b"{bad", &bad),
            (b"[1,2]", &bad),
            (br#"{"encrypted":false,"encrypted":false}"#, &bad),
            (&dup[..], &bad),
            (b"{\"note\":\"\xff\",\"encrypted\":false}", &bad),
        ] {
            put(cp, sj, payload);
            for err in [
                strict(&cfd).unwrap_err(),
                settle(&cfd).unwrap_err(),
                verify_discardable_plaintext_clone(&pfd, &cfd).unwrap_err(),
                verify_discardable_plaintext_clone(&cfd, &pfd).unwrap_err(),
            ] {
                let msg = err.to_string();
                assert_eq!(&err, want);
                assert!(msg.starts_with(*pfx), "{msg}");
            }
        }
        put(cp, ROOTFS_FILE, b"corrupt-ext4");
        put(cp, sj, br#"{"sandbox_id":"sbx"}"#);
        assert!(unp(strict(&cfd)));
        put(cp, sj, b"{}");
        assert_eq!(strict(&cfd).unwrap_err(), R::MalformedSnapshotSidecar);
        write_ext4(cp, ROOTFS_FILE);
        let dm = verify_directory_with(&cfd, false, |_, _| Err(R::BoundDeviceMapper));
        assert_eq!(dm.unwrap_err(), R::BoundDeviceMapper);
        put(cp, sj, br#"{"sandbox_id":"sbx"}"#);
        put(cp, "metadata.json", br#"{"encrypted":true}"#);
        assert!(unp(strict(&cfd)));
        let ok_sj = br#"{"version":2,"encrypted":false,"rootfs_encryption_source":null}"#;
        put(cp, sj, ok_sj);
        assert!(unp(strict(&cfd)));
        put(cp, "metadata.json", br#"{"sandbox_id":"sbx"}"#);
        let contra = br#"{"encrypted":false,"rootfs_encryption_source":"s"}"#;
        put(cp, sj, contra);
        assert!(unp(strict(&cfd)) && unp(settle(&cfd)));
        put(cp, sj, ok_sj);
        for marker in ["cow.luks", "snapshot.luks"] {
            put(cp, marker, b"marker");
            assert!(unp(strict(&cfd)) && unp(settle(&cfd)));
            std::fs::remove_file(cp.join(marker)).unwrap();
        }
        assert!(strict(&cfd).is_ok() && settle(&cfd).is_ok());
        verify_discardable_plaintext_clone(&pfd, &cfd).unwrap();
        verify_discardable_plaintext_clone(&cfd, &pfd).unwrap();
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

    // Missing or truncated (< 2048 bytes) rootfs.ext4.
    let miss = tempfile::tempdir().unwrap();
    assert_eq!(
        classify_content(miss.path()),
        DiskProvenance::NonPlaintext(R::MissingRootfs)
    );
    put(miss.path(), ROOTFS_FILE, &vec![0u8; 1500]);
    assert_unproven(miss.path());

    // Ext4 superblock geometry: valid (rev0, 2/4 KiB, multi-group, 64-bit, bigalloc) vs invalid.
    let (fext, f64, fba) = (0x0040_u32, EXT4_FEATURE_INCOMPAT_64BIT, 0x0200_u32);
    type SbCase<'a> = (usize, bool, &'a [(usize, u32)], Option<u16>, Option<u16>);
    #[rustfmt::skip]
    let sb_cases: &[SbCase<'_>] = &[
        (16 * 1024, true,  &[(0x4c, 0)], Some(0), None),
        (64 * 1024, true,  &[(0x00, 32), (0x04, 32), (0x14, 0), (0x18, 1), (0x1c, 1), (0x20, 16384), (0x24, 16384), (0x28, 32)], None, None),
        (64 * 1024, true,  &[(0x00, 16), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 2), (0x20, 32768), (0x24, 32768), (0x28, 16), (0x60, f64)], Some(256), Some(64)),
        (32 * 1024, true,  &[(0x00, 32), (0x04, 32), (0x20, 16), (0x24, 16), (0x28, 16)], None, None),
        (64 * 1024, true,  &[(0x00, 32), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 4), (0x20, 131_072), (0x24, 32_768), (0x28, 32), (0x60, fext), (0x64, fba)], None, None),
        (16 * 1024, true,  &[(0x00, 16), (0x04, 16), (0x14, 0), (0x18, 0), (0x1c, 2), (0x20, 32_768), (0x24, 8_192), (0x28, 16), (0x60, fext), (0x64, fba)], None, None),
        (16 * 1024, false, &[(0x00, 0)], None, None),
        (16 * 1024, false, &[(0x04, 999)], None, None),
        (16 * 1024, false, &[(0x04, 2)], None, None),
        (16 * 1024, false, &[(0x18, 7)], None, None),
        (16 * 1024, false, &[(0x14, 0)], None, None),
        (16 * 1024, false, &[], Some(200), None),
        (16 * 1024, false, &[(0x20, 8), (0x24, 8)], None, None),
        (16 * 1024, false, &[(0x24, 0)], None, None),
        (16 * 1024, false, &[(0x00, 112), (0x20, 8), (0x24, 8), (0x28, 56)], None, None),
        (16 * 1024, false, &[(0x00, 12), (0x28, 12)], Some(256), None),
        (16 * 1024, false, &[(0x20, 8_200), (0x24, 8_200)], None, None),
        (16 * 1024, false, &[(0x14, 0), (0x1c, 2), (0x20, 16_384), (0x24, 8_192), (0x60, fext), (0x64, fba)], None, None),
        (16 * 1024, false, &[(0x14, 0), (0x1c, 2), (0x20, 32_768), (0x24, 8_192), (0x64, fba)], None, None),
        (64 * 1024, false, &[(0x00, 32), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 7), (0x20, 1_048_576), (0x24, 32_768), (0x28, 32), (0x60, fext), (0x64, fba)], None, None),
        (64 * 1024, false, &[(0x00, 16), (0x04, 16), (0x14, 0), (0x18, 2), (0x1c, 2), (0x20, 32768), (0x24, 32768), (0x28, 16), (0x60, f64)], Some(256), Some(0)),
        (16 * 1024, false, &[(0x60, f64), (0x150, 1)], None, Some(64)),
        (16 * 1024, false, &[(0x54, 0)], None, None),
    ];
    for &(len, ok, patches, ino_sz, desc_sz) in sb_cases {
        let temp = tempfile::tempdir().unwrap();
        let mut img = synthetic_ext4(len, 0, b"ext4");
        let sb = &mut img[1024..2048];
        for &(o, v) in patches {
            sb[o..o + 4].copy_from_slice(&v.to_le_bytes());
        }
        if let Some(sz) = ino_sz {
            sb[0x58..0x5a].copy_from_slice(&sz.to_le_bytes());
        }
        if let Some(sz) = desc_sz {
            sb[0xfe..0x100].copy_from_slice(&sz.to_le_bytes());
        }
        std::fs::write(temp.path().join(ROOTFS_FILE), img).unwrap();
        if ok {
            assert_eq!(classify_content(temp.path()), DiskProvenance::Plaintext);
        } else {
            assert_unproven(temp.path());
        }
    }

    // Deterministic refusal precedence across retryable vs terminal outcomes in both orders.
    let pu = R::ProbeUnavailable("e".into());
    for (a, b, win) in [
        (R::NestedSubvolume, pu.clone(), R::NestedSubvolume),
        (pu.clone(), R::Unproven("u".into()), pu),
    ] {
        let (mut s1, mut s2) = (None, None);
        record_refusal(&mut s1, a.clone());
        record_refusal(&mut s1, b.clone());
        record_refusal(&mut s2, b);
        record_refusal(&mut s2, a);
        assert_eq!((s1, s2), (Some(win.clone()), Some(win)));
    }

    // Extra unknown regular file, empty subdir, symlink, FIFO, hard-linked rootfs, unreadable file.
    with_rootfs(|p| put(p, "opaque.dat", &vec![0u8; 4096]));
    with_rootfs(|p| std::fs::create_dir(p.join("empty-sub")).unwrap());
    with_rootfs(|p| symlink("/dev/null", p.join("extra")).unwrap());
    with_rootfs(|p| nix::unistd::mkfifo(&p.join("pipe"), Mode::from_bits_truncate(0o600)).unwrap());
    let hl = tempfile::tempdir().unwrap();
    let dir = hl.path().join("clone");
    std::fs::create_dir(&dir).unwrap();
    write_ext4(&dir, ROOTFS_FILE);
    std::fs::hard_link(dir.join(ROOTFS_FILE), hl.path().join("external-link")).unwrap();
    assert_unproven(&dir);
    if !nix::unistd::geteuid().is_root() {
        use std::os::unix::fs::PermissionsExt;
        let temp = temp_rootfs(&[]);
        let rf = temp.path().join(ROOTFS_FILE);
        std::fs::set_permissions(&rf, std::fs::Permissions::from_mode(0o000)).unwrap();
        let got = classify_content(temp.path());
        std::fs::set_permissions(&rf, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(matches!(
            got,
            DiskProvenance::NonPlaintext(R::ProbeUnavailable(_))
        ));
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
    let bm = |r: Result<(), R>| assert_eq!(r, Err(R::BoundDeviceMapper));
    bm(run(s1.path(), &mut { on }, &mut { no_d }));
    let mut st2 = |j, m| {
        assert_eq!((j, m), (253, 2));
        Ok("0 8192 crypt\n".into())
    };
    bm(run(s2.path(), &mut { on }, &mut st2));
    let mut st3 = |j, m| {
        assert_eq!(j, 253);
        let t = if m == 0 {
            "linear"
        } else {
            "snapshot 16/8192 16"
        };
        Ok(format!("0 8192 {t}\n"))
    };
    bm(run(s3.path(), &mut { on }, &mut st3));
    let mut rl4 = |n: &str, j, m| {
        assert_eq!((n, j, m), ("loop0", 7, 0));
        Ok(Some((cdev, 1)))
    };
    bm(run(s4.path(), &mut rl4, &mut { no_d }));
    std::fs::remove_file(s4.path().join("class/block/loop0/dev")).unwrap();
    unavail(run(s4.path(), &mut { no_l }, &mut { no_d }));
    let mut rl5 = |n: &str, _, _| {
        assert_eq!(n, "loop1");
        Ok(Some((odev, 42)))
    };
    assert_eq!(run(s5.path(), &mut rl5, &mut { no_d }), Ok(()));
    let h6 = s6.path().join("class/block/loop3/holders/dm-3");
    let mut rl6 = |_: &str, _, _| {
        std::fs::remove_file(&h6).unwrap();
        Ok(None)
    };
    assert_eq!(run(s6.path(), &mut rl6, &mut { no_d }), Ok(()));
    let d3 = mk(&[("loop3", "7:3", &["dm-3"], None)]);
    unavail(run(d3.path(), &mut |_, _, _| Ok(None), &mut { no_d }));
    let se = mk(&[("loop5", "7:5", &["dm-2"], Some(""))]);
    let mut eacc = |_: &str, _, _| Err(io::Error::other("EACCES"));
    unavail(run(se.path(), &mut eacc, &mut { no_d }));
    let bads = [
        Err(io::Error::other("dmsetup EIO")),
        Ok(String::new()),
        Ok("malformed\n".into()),
    ];
    for bad in bads {
        let mut slot = Some(bad);
        let mut f = |_, _| slot.take().unwrap();
        unavail(run(s2.path(), &mut { on }, &mut f));
    }
    let mut st_lin = |_, _| Ok("0 8192 linear\n".into());
    assert!(matches!(
        run(s2.path(), &mut { on }, &mut st_lin),
        Err(R::Unproven(_))
    ));
    let empty = tempfile::tempdir().unwrap();
    unavail(run(empty.path(), &mut { no_l }, &mut { no_d }));
    let (ed, oi) = (BTreeSet::new(), BTreeSet::from([(cdev, 42)]));
    let ri = |ino| {
        let f = move |_: &str, _, _| Ok(Some((cdev, ino)));
        check_bound_dm_in(s1.path(), &ed, &oi, f, no_d)
    };
    assert_eq!((ri(42), ri(99)), (Err(R::BoundDeviceMapper), Ok(())));
    let multi = mk(&[
        ("loop0", "7:0", &["dm-0"], None),
        ("loop1", "7:1", &["dm-1"], None),
        ("dm-1", "253:1", &[], Some("CRYPT-LUKS2-m")),
    ]);
    let mut rlm = |n: &str, _, _| match n {
        "loop0" => Err(io::Error::other("EIO")),
        _ => Ok(Some((cdev, 1))),
    };
    bm(run(multi.path(), &mut rlm, &mut { no_d }));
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
        snap: String,
    }

    impl BtrfsFixture {
        fn new() -> Option<Self> {
            let temp =
                tempfile::tempdir_in(crate::device_backing::tests::btrfs_fixture_dir()?).unwrap();
            let root = temp.path().canonicalize().unwrap();
            let sandbox = trusted_paths::open_directory(&root).unwrap();
            btrfs::create(&sandbox, "instance".as_ref()).unwrap();
            put(
                &root.join("instance"),
                ROOTFS_FILE,
                &synthetic_ext4(4 * 1024 * 1024, 0, b"E0"),
            );
            std::fs::create_dir(root.join("snapshots")).unwrap();
            let snap = AttemptDisk::parse(SANDBOX, ATTEMPT)
                .unwrap()
                .snapshot_name()
                .to_owned();
            Some(Self {
                _temp: temp,
                root,
                sandbox,
                snap,
            })
        }
        fn dir(&self, rel: &str) -> File {
            trusted_paths::open_directory(&self.root.join(rel)).unwrap()
        }
        fn clone_path(&self) -> PathBuf {
            self.root.join("snapshots").join(&self.snap)
        }
        fn make_clone(&self) -> File {
            btrfs::snapshot(
                &self.dir("instance"),
                &self.dir("snapshots"),
                self.snap.as_ref(),
                false,
            )
            .unwrap();
            trusted_paths::open_directory(&self.clone_path()).unwrap()
        }
        fn remove_clone(&self) {
            let _ = artifact_fs::remove_at(&self.dir("snapshots"), self.snap.as_ref());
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
        let name = "service::encryption_provenance::tests::linux_btrfs::provenance_refuses_lone_crypt_leg_and_bound_snapshot_over_clone_on_btrfs";
        let Some((_, sbx)) = crate::device_backing::tests::enter_isolated_btrfs_test(name) else {
            return;
        };
        let Some(fx) = BtrfsFixture::new() else {
            return;
        };
        let clone = fx.make_clone();
        let rootfs = fx.clone_path().join(ROOTFS_FILE);
        let sectors = 4 * 1024 * 1024 / 512;
        let loop_over = |p: &Path, ro: bool| {
            LoopDevice::attach(&Backing::open(p, !ro).unwrap().unwrap(), ro).unwrap()
        };

        // 1. Lone plain dm-crypt leg over the clone's rootfs loop (no extra files/LUKS magic).
        {
            let lp = loop_over(&rootfs, false);
            let key = format!("{}{}", "11".repeat(32), "22".repeat(32));
            let tbl = format!(
                "0 {sectors} crypt aes-xts-plain64 {key} 0 {} 0",
                lp.path().display()
            );
            let dm = DmGuard::create(format!("sbxroot-{sbx}-cow"), &tbl);
            assert_clone_refused(&fx, &clone, R::BoundDeviceMapper);
            dm.remove();
        }
        // 2. Disjoint dm-snapshot over the clone's loop whose COW lives outside the clone dir.
        {
            let cow = fx.root.join("disjoint-cow.bin");
            std::fs::write(&cow, vec![0u8; 4 * 1024 * 1024]).unwrap();
            let (ol, cl) = (loop_over(&rootfs, true), loop_over(&cow, false));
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
