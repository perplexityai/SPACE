#[test]
fn advise_dontneed_accepts_regular_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rootfs.ext4");
    std::fs::write(&path, b"rootfs").unwrap();
    let file = std::fs::File::open(&path).unwrap();

    super::advise_dontneed(&file, &path, "test page cache");
}

#[cfg(target_os = "linux")]
#[test]
fn range_writeback_and_advice_accept_regular_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("streamed-output");
    std::fs::write(&path, vec![0xa5; 64 * 1024]).unwrap();
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();

    super::start_writeback_range(&file, 0, 64 * 1024).unwrap();
    super::wait_writeback_range(&file, 0, 64 * 1024).unwrap();
    super::advise_range_dontneed(&file, 0, 64 * 1024).unwrap();
}

#[test]
fn advice_after_writeback_accepts_freshly_written_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rootfs.ext4");
    std::fs::write(&path, vec![0x5a; 64 * 1024]).unwrap();
    let file = std::fs::File::open(&path).unwrap();

    super::advise_dontneed_after_writeback(&file, &path, "test page cache after writeback");
}

/// Count the file's pages that are resident in the page cache.
#[cfg(target_os = "linux")]
fn resident_pages(file: &std::fs::File, len: usize) -> usize {
    use std::os::fd::AsRawFd;

    // SAFETY: sysconf has no preconditions.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
    let pages = len.div_ceil(page);
    // SAFETY: a shared read-only mapping of `len` bytes of an open file. It
    // is unmapped below and never dereferenced, so the pages are not faulted
    // in.
    let addr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    assert_ne!(addr, libc::MAP_FAILED, "mmap for residency probe");
    let mut residency = vec![0u8; pages];
    // SAFETY: `addr` maps `len` bytes and `residency` holds one byte per page.
    let result = unsafe { libc::mincore(addr, len, residency.as_mut_ptr()) };
    // SAFETY: `addr` and `len` are the mapping created above.
    unsafe { libc::munmap(addr, len) };
    assert_eq!(result, 0, "mincore for residency probe");
    residency.iter().filter(|byte| **byte & 1 == 1).count()
}

/// Regression test for dirty download pages surviving the immediate advice.
///
/// Advice issued right after a write leaves the still-dirty pages cached.
/// Waiting for writeback first must drop them. The advice is only a hint, so
/// every filesystem must show fewer resident pages, and only ext4 and XFS,
/// where eviction of clean pages is reliable, must show none. Page-cache
/// advice does nothing on tmpfs, so the test skips there.
#[cfg(target_os = "linux")]
#[test]
fn advice_after_writeback_drops_pages_that_were_dirty() {
    const TMPFS_MAGIC: libc::c_long = 0x0102_1994;
    const LEN: usize = 4 * 1024 * 1024;

    let root = std::env::var_os("TEST_TMPDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let temp = tempfile::tempdir_in(root).unwrap();
    let path = temp.path().join("rootfs.ext4");
    let c_path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    std::fs::write(&path, vec![0x5a; LEN]).unwrap();
    // SAFETY: `libc::statfs` is plain old data, valid when zeroed.
    let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid C string and `fs` is a writable struct.
    assert_eq!(unsafe { libc::statfs(c_path.as_ptr(), &mut fs) }, 0);
    if fs.f_type as libc::c_long == TMPFS_MAGIC {
        eprintln!("skipping: page-cache advice has no effect on tmpfs");
        return;
    }
    const EXT4_MAGIC: libc::c_long = 0xef53;
    const XFS_MAGIC: libc::c_long = 0x5846_5342;
    let file = std::fs::File::open(&path).unwrap();
    let resident_before = resident_pages(&file, LEN);
    assert!(
        resident_before > 0,
        "the fixture must start with resident pages"
    );

    super::advise_dontneed_after_writeback(&file, &path, "test page cache after writeback");

    let resident_after = resident_pages(&file, LEN);
    assert!(
        resident_after < resident_before,
        "advice after writeback left {resident_after} of {resident_before} pages resident"
    );
    if matches!(fs.f_type as libc::c_long, EXT4_MAGIC | XFS_MAGIC) {
        assert_eq!(resident_after, 0);
    }
}
