//! Provenance-based plaintext vs. encrypted/pool disk classification.
//!
//! Verifies both on-disk content across every entry in a pinned directory and
//! live Linux device-mapper state bound over loops/partitions backed by that
//! directory's subvolumes or inodes, rather than trusting filenames like
//! `cow.luks`. Fails closed on any unreadable entry, symlink, special file,
//! hard link, mount crossing, subdirectory, unknown header, missing/malformed
//! ext4 superblock (waived on settlement paths), or dm lookup error. A missing,
//! malformed, or omitted-`encrypted` `snapshot.json` fails closed with its own
//! stable prefix (`MISSING_SNAPSHOT_SIDECAR`, `MALFORMED_SNAPSHOT_SIDECAR`, or
//! `OMITTED_ENCRYPTED_FIELD`); contradicting metadata fails closed as
//! `Unproven`. Callers must hold per-sandbox mutation exclusion across
//! verification and use so no concurrent writer mutates pinned entries or bytes.

#[cfg(any(target_os = "linux", test))]
use std::collections::VecDeque;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fmt;
use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
#[cfg(any(target_os = "linux", test))]
use std::path::Path;

use nix::fcntl::{AtFlags, OFlag, openat};
use nix::sys::stat::{Mode, fstatat};
use pplx_space_content_digest::Digest as ContentDigest;
use sha2::{Digest as _, Sha256};

use super::artifact_fs;

const ROOTFS_FILE: &str = "rootfs.ext4";
const ROOTFS_ZST_FILE: &str = "rootfs.ext4.zst";
const MANIFEST_JSON_FILE: &str = "manifest.json";
const METADATA_JSON_FILES: [&str; 3] = ["metadata.json", "runtime.json", ".transfer.json"];
const SNAPSHOT_JSON_FILE: &str = "snapshot.json";
const VMSTATE_FILE: &str = "vmstate";
const MEMORY_FILE: &str = "memory";
const READY_MARKER_FILE: &str = ".space-prepared-rootfs-ready";
/// Stable error prefixes emitted for unknown `snapshot.json` sidecar states.
pub(super) const MISSING_SNAPSHOT_SIDECAR_CODE: &str = "MISSING_SNAPSHOT_SIDECAR";
pub(super) const OMITTED_ENCRYPTED_FIELD_CODE: &str = "OMITTED_ENCRYPTED_FIELD";
pub(super) const MALFORMED_SNAPSHOT_SIDECAR_CODE: &str = "MALFORMED_SNAPSHOT_SIDECAR";
const MAX_METADATA_JSON_BYTES: u64 = 1024 * 1024;
const MAX_MANIFEST_SIBLING_BYTES: u64 = 256 * 1024 * 1024;
const MAX_READY_MARKER_BYTES: u64 = 11;
/// RFC 8878 Zstandard frame magic for `rootfs.ext4.zst` template archives.
const ZSTD_FRAME_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// LUKS1/LUKS2 primary header magic at byte offset 0.
const LUKS_PRIMARY_MAGIC: [u8; 6] = *b"LUKS\xba\xbe";
/// LUKS2 secondary header magic at standard secondary header offsets.
const LUKS2_SECONDARY_MAGIC: [u8; 6] = *b"SKUL\xba\xbe";
/// Standard LUKS2 secondary header offsets defined by the LUKS2 on-disk format.
const LUKS2_SECONDARY_OFFSETS: [u64; 9] = [
    0x4000, 0x8000, 0x1_0000, 0x2_0000, 0x4_0000, 0x8_0000, 0x10_0000, 0x20_0000, 0x40_0000,
];
const EXT4_SUPERBLOCK_OFFSET: u64 = 1024;
const EXT4_SUPERBLOCK_LEN: usize = 1024;
const EXT4_SUPERBLOCK_MAGIC: u16 = 0xEF53;
const EXT4_FEATURE_INCOMPAT_EXTENTS: u32 = 0x0040;
const EXT4_FEATURE_INCOMPAT_64BIT: u32 = 0x0080;
const EXT4_FEATURE_RO_COMPAT_BIGALLOC: u32 = 0x0200;
const EXT4_MAX_LOG_BLOCK_SIZE: u32 = 6;
const EXT4_MAX_LOG_CLUSTER_SIZE: u32 = 18;
const MAX_PROVENANCE_ENTRIES: usize = 4096;
#[cfg(any(target_os = "linux", test))]
const MAX_DM_NODES: usize = 128;

const REGULAR_FILE_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_NONBLOCK)
    .union(OFlag::O_CLOEXEC);

/// Pinned `rootfs.ext4` descriptor and `(st_dev, st_ino)` identity from a
/// passing provenance verification so callers never reopen by pathname.
#[derive(Debug)]
pub(super) struct CheckedPlaintextRootfs {
    file: File,
    identity: (u64, u64),
}

impl CheckedPlaintextRootfs {
    pub(super) fn identity(&self) -> (u64, u64) {
        self.identity
    }

    pub(super) fn matches_file_identity(
        &self,
        id: super::commit_exchange::FileIdentity,
    ) -> Result<bool, tonic::Status> {
        nix::sys::stat::fstat(&self.file)
            .map(|stat| (stat.st_dev, stat.st_ino) == id)
            .map_err(|error| {
                tonic::Status::unavailable(format!("attempt disk rootfs stat failed: {error}"))
            })
    }

    pub(super) fn into_file(self) -> File {
        self.file
    }
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum DiskProvenance {
    Plaintext,
    NonPlaintext(NonPlaintextReason),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum NonPlaintextReason {
    LuksHeader,
    SnapshotStoreHeader,
    #[cfg(any(target_os = "linux", test))]
    BoundDeviceMapper,
    NestedSubvolume,
    MissingRootfs,
    MissingSnapshotSidecar,
    OmittedEncryptedField,
    MalformedSnapshotSidecar,
    ProbeUnavailable(String),
    Unproven(String),
}

impl NonPlaintextReason {
    fn priority(&self) -> u8 {
        match self {
            Self::LuksHeader | Self::SnapshotStoreHeader => 6,
            #[cfg(any(target_os = "linux", test))]
            Self::BoundDeviceMapper => 6,
            Self::NestedSubvolume => 5,
            Self::ProbeUnavailable(_) => 4,
            Self::MissingSnapshotSidecar | Self::MalformedSnapshotSidecar => 3,
            Self::Unproven(_) => 2,
            Self::MissingRootfs => 1,
            Self::OmittedEncryptedField => 0,
        }
    }
}

impl fmt::Display for NonPlaintextReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LuksHeader => f.write_str("LUKS header detected"),
            Self::SnapshotStoreHeader => f.write_str("dm-snapshot persistent store detected"),
            #[cfg(any(target_os = "linux", test))]
            Self::BoundDeviceMapper => {
                f.write_str("crypt or snapshot device-mapper target bound over disk loop")
            }
            Self::NestedSubvolume => f.write_str("nested btrfs subvolume in disk directory"),
            Self::MissingRootfs => f.write_str("rootfs.ext4 is absent"),
            Self::MissingSnapshotSidecar => write!(f, "{MISSING_SNAPSHOT_SIDECAR_CODE}: absent"),
            Self::OmittedEncryptedField => write!(f, "{OMITTED_ENCRYPTED_FIELD_CODE}: omitted"),
            Self::MalformedSnapshotSidecar => write!(f, "{MALFORMED_SNAPSHOT_SIDECAR_CODE}: bad"),
            Self::ProbeUnavailable(detail) => write!(f, "provenance probe unavailable: {detail}"),
            Self::Unproven(detail) => write!(f, "unproven disk state: {detail}"),
        }
    }
}

/// Verify a pinned disk directory holds a proven plaintext ext4 rootfs.
pub(super) fn verify_plaintext_directory(
    directory: &File,
) -> Result<CheckedPlaintextRootfs, NonPlaintextReason> {
    verify_directory_with(directory, true, check_bound_dm_devices)
}

/// Verify `directory` has no LUKS/pool headers, unexpected entries, nested
/// subvolumes, or bound dm targets without requiring an intact ext4 superblock
/// (used for post-exchange commit sealing).
pub(super) fn verify_non_composite_directory(
    directory: &File,
) -> Result<CheckedPlaintextRootfs, NonPlaintextReason> {
    verify_directory_with(directory, false, check_bound_dm_devices)
}

/// Verify a pending attempt clone is safe to discard: checks `instance` first
/// and `clone` last immediately before deletion so mutations during the
/// instance probe cannot escape the clone rescan, without requiring intact ext4
/// so guest-corrupted trials and legacy non-ext4 attempts still settle.
pub(super) fn verify_discardable_plaintext_clone(
    clone: &File,
    instance: &File,
) -> Result<(), NonPlaintextReason> {
    verify_discardable_plaintext_clone_with(clone, instance, check_bound_dm_devices)
}

fn verify_discardable_plaintext_clone_with(
    clone: &File,
    instance: &File,
    mut check_dm: impl FnMut(&BTreeSet<u64>, &BTreeSet<(u64, u64)>) -> Result<(), NonPlaintextReason>,
) -> Result<(), NonPlaintextReason> {
    let mut refusal = None;
    if let Err(reason) = verify_directory_with(instance, false, &mut check_dm) {
        let mapped = match reason {
            NonPlaintextReason::NestedSubvolume => unproven("instance holds a nested subvolume"),
            other => other,
        };
        record_refusal(&mut refusal, mapped);
    }
    if let Err(reason) = verify_directory_with(clone, false, &mut check_dm) {
        record_refusal(&mut refusal, reason);
    }
    refusal.map_or(Ok(()), Err)
}

#[cfg(test)]
pub(super) fn classify_directory(directory: &File) -> DiskProvenance {
    match verify_plaintext_directory(directory) {
        Ok(_) => DiskProvenance::Plaintext,
        Err(reason) => DiskProvenance::NonPlaintext(reason),
    }
}

fn finish_scan(scan: &mut WalkState) -> Result<CheckedPlaintextRootfs, NonPlaintextReason> {
    if !scan.saw_top_level_rootfs {
        scan.refuse(NonPlaintextReason::MissingRootfs);
    }
    if let Some(reason) = scan.refusal.take() {
        return Err(reason);
    }
    scan.rootfs
        .take()
        .ok_or_else(|| unproven("verified rootfs.ext4 descriptor is absent"))
}

fn verify_directory_with(
    directory: &File,
    require_ext4: bool,
    check_dm: impl FnOnce(&BTreeSet<u64>, &BTreeSet<(u64, u64)>) -> Result<(), NonPlaintextReason>,
) -> Result<CheckedPlaintextRootfs, NonPlaintextReason> {
    let mut scan = WalkState::new();
    scan_directory(directory, require_ext4, &mut scan);
    if let Err(reason) = check_dm(&scan.subvol_devs, &scan.observed_inodes) {
        scan.refuse(reason);
    }
    let checked = finish_scan(&mut scan)?;

    let mut rescan = WalkState::new();
    scan_directory(directory, require_ext4, &mut rescan);
    let rescan_checked = finish_scan(&mut rescan)?;
    if rescan.observed_inodes != scan.observed_inodes
        || rescan.subvol_devs != scan.subvol_devs
        || rescan.root_mnt_id != scan.root_mnt_id
        || rescan.entry_identities != scan.entry_identities
        || rescan_checked.identity() != checked.identity()
    {
        return Err(unproven("disk directory changed during verification"));
    }
    verify_final_identities(directory, &rescan.entry_identities, &rescan_checked)?;
    Ok(rescan_checked)
}

fn verify_final_identities(
    directory: &File,
    expected: &BTreeMap<std::ffi::OsString, super::commit_exchange::FileIdentity>,
    checked: &CheckedPlaintextRootfs,
) -> Result<(), NonPlaintextReason> {
    let changed = || unproven("disk directory changed during verification");
    let mut final_ids = BTreeMap::new();
    for name in bounded_entries(directory)? {
        let stat = fstatat(directory, name.as_os_str(), AtFlags::AT_SYMLINK_NOFOLLOW)
            .map_err(|e| classify_errno("final entry stat failed", e))?;
        let id = (stat.st_dev, stat.st_ino);
        if name == ROOTFS_FILE
            && !checked
                .matches_file_identity(id)
                .map_err(|e| probe_unavailable(e.message()))?
        {
            return Err(changed());
        }
        final_ids.insert(name, id);
    }
    (final_ids == *expected).then_some(()).ok_or_else(changed)
}

fn unproven(msg: impl Into<String>) -> NonPlaintextReason {
    NonPlaintextReason::Unproven(msg.into())
}

fn probe_unavailable(msg: impl Into<String>) -> NonPlaintextReason {
    NonPlaintextReason::ProbeUnavailable(msg.into())
}

fn classify_io_error(context: &str, error: &io::Error) -> NonPlaintextReason {
    let msg = format!("{context}: {error}");
    match error.kind() {
        io::ErrorKind::NotFound
        | io::ErrorKind::NotADirectory
        | io::ErrorKind::InvalidInput
        | io::ErrorKind::UnexpectedEof => unproven(msg),
        _ if error.raw_os_error() == Some(libc::ELOOP) => unproven(msg),
        _ => probe_unavailable(msg),
    }
}

fn classify_errno(context: &str, error: nix::errno::Errno) -> NonPlaintextReason {
    classify_io_error(context, &io::Error::from(error))
}

fn record_refusal(slot: &mut Option<NonPlaintextReason>, candidate: NonPlaintextReason) {
    if slot
        .as_ref()
        .is_none_or(|e| candidate.priority() > e.priority())
    {
        *slot = Some(candidate);
    }
}

struct ManifestSibling {
    digest: Option<ContentDigest>,
    size: Option<u64>,
}

#[derive(Default)]
struct WalkState {
    root_mnt_id: Option<u64>,
    subvol_devs: BTreeSet<u64>,
    observed_inodes: BTreeSet<(u64, u64)>,
    entry_identities: BTreeMap<std::ffi::OsString, super::commit_exchange::FileIdentity>,
    saw_top_level_rootfs: bool,
    saw_snapshot_json: bool,
    saw_vmstate: bool,
    saw_memory: bool,
    manifest_siblings: BTreeMap<String, ManifestSibling>,
    remaining_hash_budget: u64,
    rootfs: Option<CheckedPlaintextRootfs>,
    refusal: Option<NonPlaintextReason>,
}

impl WalkState {
    fn new() -> Self {
        Self {
            remaining_hash_budget: MAX_MANIFEST_SIBLING_BYTES,
            ..Self::default()
        }
    }
    fn refuse(&mut self, reason: NonPlaintextReason) {
        record_refusal(&mut self.refusal, reason);
    }
    fn unproven(&mut self, msg: impl Into<String>) {
        self.refuse(unproven(msg));
    }
}

#[cfg(target_os = "linux")]
fn mount_id(fd: &File, entry: Option<&OsStr>) -> Result<Option<u64>, NonPlaintextReason> {
    use rustix::fs::{AtFlags, StatxFlags};
    let (name, flags) = entry.map_or((OsStr::new(""), AtFlags::EMPTY_PATH), |n| {
        (n, AtFlags::SYMLINK_NOFOLLOW)
    });
    let stat = rustix::fs::statx(fd, name, flags, StatxFlags::MNT_ID)
        .map_err(|e| classify_io_error("statx mount probe failed", &io::Error::from(e)))?;
    if stat.stx_mask & StatxFlags::MNT_ID.bits() == 0 {
        return Err(probe_unavailable("statx missing mount id"));
    }
    Ok(Some(stat.stx_mnt_id))
}

#[cfg(not(target_os = "linux"))]
fn mount_id(_fd: &File, _entry: Option<&OsStr>) -> Result<Option<u64>, NonPlaintextReason> {
    Ok(None)
}

fn bounded_entries(directory: &File) -> Result<Vec<std::ffi::OsString>, NonPlaintextReason> {
    use std::os::unix::ffi::OsStrExt;
    let mut dir = nix::dir::Dir::openat(directory, ".", artifact_fs::DIRECTORY, Mode::empty())
        .map_err(|e| classify_errno("directory enumeration failed", e))?;
    let mut names = Vec::new();
    for entry in dir.iter() {
        let entry = entry.map_err(|e| classify_errno("directory enumeration failed", e))?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        if names.len() >= MAX_PROVENANCE_ENTRIES {
            return Err(unproven("disk directory entry limit exceeded"));
        }
        names.push(OsStr::from_bytes(name).to_os_string());
    }
    Ok(names)
}

fn scan_directory(directory: &File, require_ext4: bool, state: &mut WalkState) {
    let metadata = match directory.metadata() {
        Ok(m) if m.is_dir() => m,
        Ok(_) => return state.unproven("target descriptor is not a directory"),
        Err(e) => return state.refuse(classify_io_error("directory stat failed", &e)),
    };
    let root_dev = metadata.dev();
    match mount_id(directory, None) {
        Ok(id) => state.root_mnt_id = id,
        Err(r) => state.refuse(r),
    }
    match artifact_fs::btrfs::is_subvolume(directory) {
        Ok(true) => {
            state.subvol_devs.insert(root_dev);
        }
        Ok(false) => {}
        Err(e) => state.refuse(classify_io_error("subvolume probe failed", &e)),
    }
    let mut entries = match bounded_entries(directory) {
        Ok(entries) => entries,
        Err(reason) => return state.refuse(reason),
    };
    if let Some(pos) = entries.iter().position(|n| n == MANIFEST_JSON_FILE) {
        entries.swap(0, pos);
    }
    for name in entries {
        if let Err(r) = scan_entry(directory, name.as_os_str(), root_dev, require_ext4, state) {
            state.refuse(r);
        }
    }
    if state.saw_vmstate || state.saw_memory {
        if !state.saw_snapshot_json {
            state.refuse(NonPlaintextReason::MissingSnapshotSidecar);
        } else if !(state.saw_vmstate && state.saw_memory) {
            state.unproven("incomplete checkpoint state files in disk directory");
        }
    }
}

fn scan_entry(
    directory: &File,
    name: &OsStr,
    root_dev: u64,
    require_ext4: bool,
    state: &mut WalkState,
) -> Result<(), NonPlaintextReason> {
    let stat = fstatat(directory, name, AtFlags::AT_SYMLINK_NOFOLLOW)
        .map_err(|e| classify_errno("entry stat failed", e))?;
    match name.to_str() {
        Some(SNAPSHOT_JSON_FILE) => state.saw_snapshot_json = true,
        Some(VMSTATE_FILE) => state.saw_vmstate = true,
        Some(MEMORY_FILE) => state.saw_memory = true,
        _ => {}
    }
    let crosses_mount = matches!(
        (state.root_mnt_id, mount_id(directory, Some(name))?),
        (Some(root_mnt), Some(child_mnt)) if child_mnt != root_mnt
    );
    match stat.st_mode & libc::S_IFMT {
        libc::S_IFDIR => {
            if crosses_mount {
                return Err(unproven("mount point crossing in disk directory"));
            }
            let fd = openat(directory, name, artifact_fs::DIRECTORY, Mode::empty())
                .map_err(|e| classify_errno("subdirectory open failed", e))?;
            let child = File::from(fd);
            if artifact_fs::btrfs::is_subvolume(&child)
                .map_err(|e| classify_io_error("subvolume probe failed", &e))?
            {
                if let Ok(m) = child.metadata() {
                    state.subvol_devs.insert(m.dev());
                }
                return Err(NonPlaintextReason::NestedSubvolume);
            }
            Err(unproven(match child.metadata() {
                Ok(m) if m.dev() == root_dev => "unexpected subdirectory in disk directory",
                _ => "mount point crossing in disk directory",
            }))
        }
        libc::S_IFREG => {
            let is_rootfs = name == ROOTFS_FILE;
            state.saw_top_level_rootfs |= is_rootfs;
            if crosses_mount {
                return Err(unproven("regular file crosses mount boundary"));
            }
            let file = File::from(
                openat(directory, name, REGULAR_FILE_FLAGS, Mode::empty())
                    .map_err(|e| classify_errno("file open failed", e))?,
            );
            let fstat =
                nix::sys::stat::fstat(&file).map_err(|e| classify_errno("file fstat failed", e))?;
            if (fstat.st_dev, fstat.st_ino) != (stat.st_dev, stat.st_ino) {
                return Err(unproven("disk directory changed during verification"));
            }
            let meta = file
                .metadata()
                .map_err(|e| classify_io_error("file fstat failed", &e))?;
            if meta.is_file() {
                state.observed_inodes.insert((meta.dev(), meta.ino()));
                state
                    .entry_identities
                    .insert(name.to_os_string(), (fstat.st_dev, fstat.st_ino));
            }
            let role = classify_regular_file(
                &file,
                &meta,
                root_dev,
                state.root_mnt_id,
                name,
                require_ext4,
            )?;
            if is_rootfs {
                state.rootfs = Some(CheckedPlaintextRootfs {
                    file,
                    identity: (meta.dev(), meta.ino()),
                });
            } else {
                match role {
                    FileRole::Manifest(siblings) => state.manifest_siblings = siblings,
                    FileRole::ZstdArchive(len) => {
                        let want = state
                            .manifest_siblings
                            .get(ROOTFS_ZST_FILE)
                            .and_then(|s| s.size);
                        if want.is_some_and(|w| len != w) {
                            return Err(unproven("rootfs.ext4.zst size mismatches manifest.json"));
                        }
                    }
                    FileRole::DeferredSibling(n, len) => {
                        validate_manifest_sibling(state, &n, &file, len)?;
                    }
                    FileRole::Known => {}
                }
            }
            Ok(())
        }
        _ => Err(unproven("non-regular entry in disk directory")),
    }
}

enum FileRole {
    Known,
    Manifest(BTreeMap<String, ManifestSibling>),
    ZstdArchive(u64),
    DeferredSibling(String, u64),
}

fn is_safe_manifest_sibling_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains('/')
        && !name.contains('\0')
        && !matches!(name, ROOTFS_FILE | crate::rootfs_dmcrypt::POOL_COW_FILE)
        && !name.ends_with(".luks")
        && !name.ends_with(".zst.zst")
}

fn classify_regular_file(
    file: &File,
    metadata: &std::fs::Metadata,
    root_dev: u64,
    root_mnt_id: Option<u64>,
    name: &OsStr,
    require_ext4: bool,
) -> Result<FileRole, NonPlaintextReason> {
    if !metadata.is_file() {
        return Err(unproven("opened entry is not a regular file"));
    }
    let len = metadata.len();
    if len >= 4 {
        let head_len = usize::try_from(len.min(LUKS_PRIMARY_MAGIC.len() as u64)).unwrap_or(6);
        let mut head = [0u8; 6];
        let slice = head
            .get_mut(..head_len)
            .ok_or_else(|| unproven("bad head slice"))?;
        read_exact_at(file, 0, slice)?;
        if slice == LUKS_PRIMARY_MAGIC {
            return Err(NonPlaintextReason::LuksHeader);
        }
        if crate::rootfs_dmcrypt::has_persistent_snapshot_store(slice) {
            return Err(NonPlaintextReason::SnapshotStoreHeader);
        }
    }

    for offset in LUKS2_SECONDARY_OFFSETS {
        if len >= offset + LUKS2_SECONDARY_MAGIC.len() as u64 {
            let mut magic = [0u8; 6];
            read_exact_at(file, offset, &mut magic)?;
            if magic == LUKS2_SECONDARY_MAGIC {
                return Err(NonPlaintextReason::LuksHeader);
            }
        }
    }

    if metadata.nlink() != 1 {
        return Err(unproven("hard-linked regular file in disk directory"));
    }
    if metadata.dev() != root_dev {
        return Err(unproven("regular file crosses filesystem boundary"));
    }
    if let (Some(root_mnt), Some(file_mnt)) = (root_mnt_id, mount_id(file, None)?)
        && file_mnt != root_mnt
    {
        return Err(unproven("regular file crosses mount boundary"));
    }

    if name == ROOTFS_FILE {
        if require_ext4 {
            validate_ext4_superblock(file, len)?;
        }
        return Ok(FileRole::Known);
    }
    match name.to_str() {
        Some(MANIFEST_JSON_FILE) => parse_manifest_json(file, len).map(FileRole::Manifest),
        Some(s) if METADATA_JSON_FILES.contains(&s) => {
            let obj = parse_strict_json_object(file, len, s)?;
            reject_encryption_markers(&obj, s)?;
            Ok(FileRole::Known)
        }
        Some(SNAPSHOT_JSON_FILE) => validate_snapshot_json(file, len).map(|()| FileRole::Known),
        Some(READY_MARKER_FILE) => validate_ready_marker(file, len).map(|()| FileRole::Known),
        Some(ROOTFS_ZST_FILE) => {
            validate_zstd_archive(file, len).map(|()| FileRole::ZstdArchive(len))
        }
        Some(VMSTATE_FILE | MEMORY_FILE) if len > 0 => Ok(FileRole::Known),
        Some(s @ (VMSTATE_FILE | MEMORY_FILE)) => Err(unproven(format!("{s} is empty"))),
        Some(s) if is_safe_manifest_sibling_name(s) => {
            Ok(FileRole::DeferredSibling(s.to_owned(), len))
        }
        _ => Err(unproven("unexpected regular file in disk directory")),
    }
}

fn parse_manifest_json(
    file: &File,
    len: u64,
) -> Result<BTreeMap<String, ManifestSibling>, NonPlaintextReason> {
    let root = parse_strict_json_object(file, len, MANIFEST_JSON_FILE)?;
    reject_encryption_markers(&root, MANIFEST_JSON_FILE)?;
    let mut siblings = BTreeMap::new();
    let Some(files) = root.get("files") else {
        return Ok(siblings);
    };
    let StrictJson::Obj(entries) = files else {
        return Err(unproven("manifest.json files field is not an object"));
    };
    for (name, spec) in entries {
        if !is_safe_manifest_sibling_name(name) {
            continue;
        }
        let is_zst = name == ROOTFS_ZST_FILE;
        let StrictJson::Obj(obj) = spec else {
            if is_zst {
                return Err(unproven("manifest.json rootfs.ext4.zst entry invalid"));
            }
            continue;
        };
        let digest = match obj.get("digest") {
            Some(StrictJson::Str(d)) => d.parse::<ContentDigest>().ok(),
            _ => None,
        };
        let size = match obj.get("size") {
            None | Some(StrictJson::Null) => None,
            Some(StrictJson::U64(n)) => Some(*n),
            Some(_) if is_zst => {
                return Err(unproven("manifest.json rootfs.ext4.zst size invalid"));
            }
            Some(_) => continue,
        };
        if digest.is_some() || (is_zst && size.is_some()) {
            siblings.insert(name.clone(), ManifestSibling { digest, size });
        }
    }
    Ok(siblings)
}

fn validate_manifest_sibling(
    state: &mut WalkState,
    name: &str,
    file: &File,
    len: u64,
) -> Result<(), NonPlaintextReason> {
    let err = |m| unproven(format!("manifest sibling {name} {m}"));
    let spec = state
        .manifest_siblings
        .get(name)
        .ok_or_else(|| unproven(format!("unexpected regular file {name} in disk directory")))?;
    let expected = spec.digest.ok_or_else(|| err("missing supported digest"))?;
    if spec.size.is_some_and(|want| len != want) {
        return Err(err("size mismatches manifest.json"));
    }
    state.remaining_hash_budget = state
        .remaining_hash_budget
        .checked_sub(len)
        .ok_or_else(|| err("exceeds hash budget"))?;
    let mut buf = [0u8; 64 * 1024];
    let mut sha = matches!(expected, ContentDigest::Sha256(_)).then(Sha256::new);
    let mut b3 =
        matches!(expected, ContentDigest::Blake3(_)).then(|| Box::new(blake3::Hasher::new()));
    let mut offset = 0u64;
    while offset < len {
        let chunk = usize::try_from((len - offset).min(buf.len() as u64)).unwrap_or(buf.len());
        let slice = buf.get_mut(..chunk).ok_or_else(|| unproven("bad chunk"))?;
        read_exact_at(file, offset, slice)?;
        if let Some(h) = &mut sha {
            h.update(&*slice);
        }
        if let Some(h) = &mut b3 {
            h.update(&*slice);
        }
        offset += chunk as u64;
    }
    let trailing = file
        .read_at(&mut [0u8; 1], len)
        .map_err(|e| classify_io_error("manifest sibling EOF check failed", &e))?;
    let actual = match (sha, b3) {
        (Some(h), _) => ContentDigest::sha256(h.finalize().into()),
        (_, Some(h)) => ContentDigest::blake3(*h.finalize().as_bytes()),
        _ => return Err(err("unsupported digest algorithm")),
    };
    (trailing == 0 && actual == expected)
        .then_some(())
        .ok_or_else(|| err("digest mismatches manifest.json"))
}

fn validate_ext4_superblock(file: &File, file_len: u64) -> Result<(), NonPlaintextReason> {
    if file_len < EXT4_SUPERBLOCK_OFFSET + EXT4_SUPERBLOCK_LEN as u64 {
        return Err(unproven("rootfs.ext4 too small for ext4 superblock"));
    }
    let mut sb = [0u8; EXT4_SUPERBLOCK_LEN];
    read_exact_at(file, EXT4_SUPERBLOCK_OFFSET, &mut sb)?;
    let u16_at = |o| read_le::<2>(&sb, o).map(u16::from_le_bytes);
    let u32_at = |o| read_le::<4>(&sb, o).map(u32::from_le_bytes);
    if u16_at(0x38)? != EXT4_SUPERBLOCK_MAGIC {
        return Err(unproven("rootfs.ext4 missing ext4 superblock magic"));
    }
    let bad = || unproven("rootfs.ext4 invalid ext4 superblock geometry");
    let mismatch = || unproven("rootfs.ext4 size mismatches ext4 geometry");
    let (inodes, blocks_lo, first_data) = (u32_at(0x00)?, u32_at(0x04)?, u32_at(0x14)?);
    let (log_bs, log_cs) = (u32_at(0x18)?, u32_at(0x1c)?);
    let (bpg, cpg, ipg) = (u32_at(0x20)?, u32_at(0x24)?, u32_at(0x28)?);
    let (rev_level, incompat, ro_compat) = (u32_at(0x4c)?, u32_at(0x60)?, u32_at(0x64)?);
    let is_64bit = incompat & EXT4_FEATURE_INCOMPAT_64BIT != 0;
    let (blocks_hi, desc_size) = if is_64bit {
        (u32_at(0x150)?, u16_at(0xfe)?)
    } else {
        (0, 32)
    };
    let (first_ino, inode_size) = if rev_level == 0 {
        (11, 128)
    } else {
        (u32_at(0x54)?, u16_at(0x58)?)
    };
    if log_bs > EXT4_MAX_LOG_BLOCK_SIZE || inodes == 0 || bpg == 0 || ipg == 0 {
        return Err(bad());
    }
    let bs = 1024_u64 << log_bs;
    let (cs, ratio, units_ok) = if ro_compat & EXT4_FEATURE_RO_COMPAT_BIGALLOC != 0 {
        let r = log_cs
            .checked_sub(log_bs)
            .filter(|_| log_cs <= EXT4_MAX_LOG_CLUSTER_SIZE)
            .map(|s| 1_u64 << s);
        let ok = incompat & EXT4_FEATURE_INCOMPAT_EXTENTS != 0
            && cpg > 0
            && cpg.is_multiple_of(8)
            && u64::from(cpg) <= 8 * bs
            && r.and_then(|r| u64::from(cpg).checked_mul(r)) == Some(u64::from(bpg));
        (
            1024_u64.checked_shl(log_cs).unwrap_or(0),
            r.unwrap_or(0),
            ok,
        )
    } else {
        (
            bs,
            1,
            log_cs == log_bs && cpg == bpg && bpg.is_multiple_of(8) && u64::from(bpg) <= 8 * bs,
        )
    };
    let desc_ok = !is_64bit
        || ((64..=1024).contains(&desc_size)
            && desc_size.is_power_of_two()
            && u64::from(desc_size) <= bs);
    if !units_ok
        || !desc_ok
        || first_data != u32::from(cs == 1024)
        || !(11..=inodes).contains(&first_ino)
        || inode_size < 128
        || !inode_size.is_power_of_two()
        || u64::from(inode_size) > bs
    {
        return Err(bad());
    }
    let blocks = u64::from(blocks_lo) | (u64::from(blocks_hi) << 32);
    let fs_bytes = blocks
        .checked_mul(bs)
        .ok_or_else(|| unproven("rootfs.ext4 ext4 size overflow"))?;
    let data_blocks = blocks
        .checked_sub(u64::from(first_data))
        .filter(|&d| blocks > 0 && d >= ratio)
        .ok_or_else(mismatch)?;
    let (groups, ipb) = (
        data_blocks.div_ceil(u64::from(bpg)),
        bs / u64::from(inode_size),
    );
    let min_data = 2_u64
        .checked_add(u64::from(ipg) / ipb)
        .and_then(|g| groups.checked_mul(g))
        .and_then(|m| m.checked_add(2));
    if u64::from(ipg) < ipb
        || !ipg.is_multiple_of(8)
        || !u64::from(ipg).is_multiple_of(ipb)
        || u64::from(ipg) > 8 * bs
        || groups.checked_mul(u64::from(ipg)) != Some(u64::from(inodes))
        || !min_data.is_some_and(|min| data_blocks >= min)
        || fs_bytes < EXT4_SUPERBLOCK_OFFSET + EXT4_SUPERBLOCK_LEN as u64
        || fs_bytes > file_len
    {
        return Err(mismatch());
    }
    Ok(())
}

fn read_le<const N: usize>(buf: &[u8], offset: usize) -> Result<[u8; N], NonPlaintextReason> {
    buf.get(offset..offset + N)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| unproven("superblock slice out of bounds"))
}

fn read_bounded_bytes(
    file: &File,
    len: u64,
    min: u64,
    max: u64,
    name: &str,
) -> Result<Vec<u8>, NonPlaintextReason> {
    if !(min..=max).contains(&len) {
        return Err(unproven(format!("{name} has invalid size {len}")));
    }
    let size = usize::try_from(len).map_err(|_| unproven(format!("{name} size overflow")))?;
    let mut buf = vec![0u8; size];
    read_exact_at(file, 0, &mut buf)?;
    Ok(buf)
}

enum StrictJson {
    Null,
    Bool(bool),
    U64(u64),
    Str(String),
    Obj(BTreeMap<String, StrictJson>),
    Other,
}

impl<'de> serde::Deserialize<'de> for StrictJson {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = StrictJson;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON value without duplicate object keys")
            }
            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictJson::Bool(v))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictJson::U64(v))
            }
            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(StrictJson::Other)
            }
            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(StrictJson::Other)
            }
            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictJson::Str(v.to_owned()))
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJson::Null)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<StrictJson>()?.is_some() {}
                Ok(StrictJson::Other)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut m: A,
            ) -> Result<Self::Value, A::Error> {
                let mut map = BTreeMap::new();
                while let Some((k, v)) = m.next_entry::<String, StrictJson>()? {
                    if map.insert(k.clone(), v).is_some() {
                        return Err(serde::de::Error::custom(format!("duplicate key {k:?}")));
                    }
                }
                Ok(StrictJson::Obj(map))
            }
        }
        d.deserialize_any(V)
    }
}

fn parse_strict_json_object(
    file: &File,
    len: u64,
    name: &str,
) -> Result<BTreeMap<String, StrictJson>, NonPlaintextReason> {
    let buf = read_bounded_bytes(file, len, 2, MAX_METADATA_JSON_BYTES, name)?;
    let text =
        std::str::from_utf8(&buf).map_err(|_| unproven(format!("{name} is not valid UTF-8")))?;
    match serde_json::from_str::<StrictJson>(text) {
        Ok(StrictJson::Obj(obj)) => Ok(obj),
        Ok(_) => Err(unproven(format!("{name} is not a JSON object"))),
        Err(e) => Err(unproven(format!("{name} rejected: {e}"))),
    }
}

fn reject_encryption_markers(
    obj: &BTreeMap<String, StrictJson>,
    name: &str,
) -> Result<(), NonPlaintextReason> {
    if !matches!(obj.get("encrypted"), None | Some(StrictJson::Bool(false)))
        || !matches!(
            obj.get("rootfs_encryption_source"),
            None | Some(StrictJson::Null)
        )
    {
        return Err(unproven(format!("{name} indicates encrypted metadata")));
    }
    Ok(())
}

fn validate_snapshot_json(file: &File, len: u64) -> Result<(), NonPlaintextReason> {
    let obj = match parse_strict_json_object(file, len, SNAPSHOT_JSON_FILE) {
        Ok(obj) => obj,
        Err(err @ NonPlaintextReason::ProbeUnavailable(_)) => return Err(err),
        Err(_) => return Err(NonPlaintextReason::MalformedSnapshotSidecar),
    };
    let has_enc_src = !matches!(
        obj.get("rootfs_encryption_source"),
        None | Some(StrictJson::Null)
    );
    let contra = || unproven("snapshot.json contradicts plaintext declaration");
    match obj.get("encrypted") {
        Some(StrictJson::Bool(false)) if !has_enc_src => Ok(()),
        Some(StrictJson::Bool(_)) => Err(contra()),
        Some(_) => Err(NonPlaintextReason::MalformedSnapshotSidecar),
        None if has_enc_src => Err(contra()),
        None if !obj.is_empty() => Err(NonPlaintextReason::OmittedEncryptedField),
        None => Err(NonPlaintextReason::MalformedSnapshotSidecar),
    }
}

fn validate_zstd_archive(file: &File, len: u64) -> Result<(), NonPlaintextReason> {
    if len < 9 {
        return Err(unproven("rootfs.ext4.zst too small for zstd frame"));
    }
    let mut head = [0u8; 5];
    read_exact_at(file, 0, &mut head)?;
    let fhd = head[4];
    if head[..4] != ZSTD_FRAME_MAGIC || (fhd & 0x08) != 0 {
        return Err(unproven("rootfs.ext4.zst invalid zstd frame header"));
    }
    let single_seg = (fhd & 0x20) != 0;
    let dict = (fhd & 0x03).checked_sub(1).map_or(0_u64, |s| 1_u64 << s);
    let fcs = (fhd >> 6)
        .checked_sub(1)
        .map_or(u64::from(single_seg), |s| 2_u64 << s);
    let min_len = 8 + u64::from(!single_seg) + dict + fcs + u64::from((fhd & 0x04) != 0) * 4;
    (len >= min_len)
        .then_some(())
        .ok_or_else(|| unproven("rootfs.ext4.zst truncated zstd frame"))
}

fn validate_ready_marker(file: &File, len: u64) -> Result<(), NonPlaintextReason> {
    let buf = read_bounded_bytes(file, len, 1, MAX_READY_MARKER_BYTES, READY_MARKER_FILE)?;
    std::str::from_utf8(&buf)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .and_then(|mib| pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(mib).ok())
        .map(|_| ())
        .ok_or_else(|| unproven(".space-prepared-rootfs-ready invalid MiB"))
}

fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<(), NonPlaintextReason> {
    file.read_exact_at(buf, offset)
        .map_err(|e| classify_io_error("disk header read failed", &e))
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum TestDmProbe {
    Real,
    Skip,
    Unavailable,
}

#[cfg(test)]
std::thread_local! {
    static TEST_DM_PROBE: std::cell::Cell<TestDmProbe> = const { std::cell::Cell::new(TestDmProbe::Real) };
}

/// Override the host dm probe for unprivileged unit tests and fault injection.
#[cfg(test)]
pub(super) fn with_test_dm_probe<T>(mode: TestDmProbe, f: impl FnOnce() -> T) -> T {
    struct Reset(TestDmProbe);
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_DM_PROBE.with(|flag| flag.set(self.0));
        }
    }
    let _reset = Reset(TEST_DM_PROBE.with(|flag| flag.replace(mode)));
    f()
}

fn check_bound_dm_devices(
    subvol_devs: &BTreeSet<u64>,
    observed_inodes: &BTreeSet<(u64, u64)>,
) -> Result<(), NonPlaintextReason> {
    #[cfg(test)]
    match TEST_DM_PROBE.with(std::cell::Cell::get) {
        TestDmProbe::Skip => return Ok(()),
        TestDmProbe::Unavailable => return Err(probe_unavailable("injected probe failure")),
        TestDmProbe::Real => {}
    }
    #[cfg(target_os = "linux")]
    return check_bound_dm_in(
        Path::new("/sys"),
        subvol_devs,
        observed_inodes,
        read_linux_loop_backing,
        read_linux_dm_status,
    );
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (subvol_devs, observed_inodes);
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn read_linux_loop_backing(name: &str, major: u32, minor: u32) -> io::Result<Option<(u64, u64)>> {
    if major != 7 {
        return Err(io::Error::other("non-loop device major"));
    }
    let rdev = nix::sys::stat::makedev(u64::from(major), u64::from(minor));
    crate::device_backing::loop_backing_with_rdev(&Path::new("/dev").join(name), rdev)
}

#[cfg(target_os = "linux")]
fn read_linux_dm_status(major: u32, minor: u32) -> io::Result<String> {
    let mut command = crate::host_command::Command::new("dmsetup");
    command.args(["status", "-j", &major.to_string(), "-m", &minor.to_string()]);
    let output = crate::host_command::output(&mut command, crate::host_command::PROBE_BUDGET, &[])
        .map_err(io::Error::other)?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(io::Error::other(format!(
            "dmsetup status -j {major} -m {minor} failed: {}",
            stderr.trim()
        )));
    }
    String::from_utf8(output.stdout).map_err(io::Error::other)
}

/// Inspect sysfs block entries and bound device-mapper holders over any loop
/// device (`loop<N>`) or loop partition (`loop<N>p<M>`) whose backing file
/// lives on `subvol_devs` or matches `observed_inodes`.
#[cfg(any(target_os = "linux", test))]
fn check_bound_dm_in(
    sysfs: &Path,
    subvol_devs: &BTreeSet<u64>,
    observed_inodes: &BTreeSet<(u64, u64)>,
    mut read_loop: impl FnMut(&str, u32, u32) -> io::Result<Option<(u64, u64)>>,
    mut dm_status: impl FnMut(u32, u32) -> io::Result<String>,
) -> Result<(), NonPlaintextReason> {
    if subvol_devs.is_empty() && observed_inodes.is_empty() {
        return Ok(());
    }
    let block_dir = sysfs.join("class/block");
    let entries = read_dir_names(&block_dir)
        .map_err(|e| probe_unavailable(format!("sysfs class/block: {e}")))?;

    let mut refusal = None;
    for name in entries {
        let Some(parent) = loop_parent_name(&name) else {
            continue;
        };
        let err = |w: &str, e: io::Error| probe_unavailable(format!("loop {parent} {w}: {e}"));
        let mut check_one = || -> Result<(), NonPlaintextReason> {
            let entry_dir = block_dir.join(&name);
            let gone = || matches!(std::fs::metadata(&entry_dir), Err(e) if e.kind() == io::ErrorKind::NotFound);
            let holders = match read_dir_names(&entry_dir.join("holders")) {
                Ok(h) if h.is_empty() => return Ok(()),
                Ok(h) => h,
                Err(e) if e.kind() == io::ErrorKind::NotFound && gone() => return Ok(()),
                Err(e) => return Err(probe_unavailable(format!("loop {name} holders: {e}"))),
            };
            let (maj, min) = read_sysfs_dev(&block_dir.join(parent)).map_err(|e| err("dev", e))?;
            if maj != 7 {
                return Err(probe_unavailable(format!("loop {parent} major {maj}")));
            }
            let Some((dev, ino)) = read_loop(parent, maj, min).map_err(|e| err("backing", e))?
            else {
                return match read_dir_names(&entry_dir.join("holders")) {
                    Ok(after) if after.is_empty() => Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::NotFound && gone() => Ok(()),
                    _ => Err(probe_unavailable(format!(
                        "detached loop {name} has holders"
                    ))),
                };
            };
            if subvol_devs.contains(&dev) || observed_inodes.contains(&(dev, ino)) {
                inspect_bound_holders(sysfs, holders, &mut dm_status)?;
            }
            Ok(())
        };
        if let Err(reason) = check_one() {
            if reason == NonPlaintextReason::BoundDeviceMapper {
                return Err(reason);
            }
            record_refusal(&mut refusal, reason);
        }
    }
    refusal.map_or(Ok(()), Err)
}

#[cfg(any(target_os = "linux", test))]
fn inspect_bound_holders(
    sysfs: &Path,
    initial_holders: Vec<String>,
    dm_status: &mut impl FnMut(u32, u32) -> io::Result<String>,
) -> Result<(), NonPlaintextReason> {
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::from(initial_holders);
    let mut saw_holder = false;
    let mut refusal = None;

    while let Some(holder) = queue.pop_front() {
        if !visited.insert(holder.clone()) {
            continue;
        }
        if visited.len() > MAX_DM_NODES {
            record_refusal(&mut refusal, unproven("dm holder graph limit exceeded"));
            break;
        }
        let err = |w: &str, e: io::Error| probe_unavailable(format!("holder {holder} {w}: {e}"));
        let mut inspect_one = || -> Result<Vec<String>, NonPlaintextReason> {
            if holder.is_empty()
                || matches!(holder.as_str(), "." | "..")
                || holder.contains(['/', '\0'])
            {
                return Err(unproven(format!("invalid sysfs holder: {holder:?}")));
            }
            saw_holder = true;
            let dir = sysfs.join("class/block").join(&holder);
            let (maj, min) = read_sysfs_dev(&dir).map_err(|e| err("dev", e))?;
            let uuid =
                std::fs::read_to_string(dir.join("dm/uuid")).map_err(|e| err("dm/uuid", e))?;
            if uuid.trim().starts_with("CRYPT-") {
                return Err(NonPlaintextReason::BoundDeviceMapper);
            }
            let status = dm_status(maj, min).map_err(|e| err("dm status", e))?;
            if dm_status_has_encrypted_or_snapshot_target(&status)? {
                return Err(NonPlaintextReason::BoundDeviceMapper);
            }
            read_dir_names(&dir.join("holders")).map_err(|e| err("holders", e))
        };
        match inspect_one() {
            Ok(next) => queue.extend(next.into_iter().filter(|c| !visited.contains(c))),
            Err(r @ NonPlaintextReason::BoundDeviceMapper) => return Err(r),
            Err(reason) => record_refusal(&mut refusal, reason),
        }
    }
    if let Some(reason) = refusal {
        return Err(reason);
    }
    (!saw_holder)
        .then_some(())
        .ok_or_else(|| unproven("unexpected device-mapper holder over disk loop"))
}

#[cfg(any(target_os = "linux", test))]
fn dm_status_has_encrypted_or_snapshot_target(status: &str) -> Result<bool, NonPlaintextReason> {
    let mut saw_line = false;
    for trimmed in status.lines().map(str::trim).filter(|l| !l.is_empty()) {
        saw_line = true;
        let target = trimmed
            .split_whitespace()
            .nth(2)
            .ok_or_else(|| probe_unavailable(format!("malformed dm status: {trimmed:?}")))?;
        if matches!(
            target,
            "crypt" | "snapshot" | "snapshot-origin" | "snapshot-merge"
        ) {
            return Ok(true);
        }
    }
    saw_line
        .then_some(false)
        .ok_or_else(|| probe_unavailable("empty dmsetup status output"))
}

/// Return the owning whole-loop name (`loop<N>`) for `loop<N>` or `loop<N>p<M>`.
#[cfg(any(target_os = "linux", test))]
fn loop_parent_name(name: &str) -> Option<&str> {
    let rest = name.strip_prefix("loop")?;
    let n = rest.bytes().take_while(u8::is_ascii_digit).count();
    let tail = (n > 0).then(|| rest.get(n..))??;
    if tail.is_empty() {
        return Some(name);
    }
    let part = tail.strip_prefix('p')?;
    (!part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        .then(|| name.get(..4 + n))
        .flatten()
}

#[cfg(any(target_os = "linux", test))]
fn read_sysfs_dev(device_dir: &Path) -> io::Result<(u32, u32)> {
    let raw = std::fs::read_to_string(device_dir.join("dev"))?;
    raw.trim()
        .split_once(':')
        .and_then(|(maj, min)| Some((maj.parse().ok()?, min.parse().ok()?)))
        .ok_or_else(|| io::Error::other(format!("invalid sysfs dev: {:?}", raw.trim())))
}

#[cfg(any(target_os = "linux", test))]
fn read_dir_names(dir: &Path) -> io::Result<Vec<String>> {
    std::fs::read_dir(dir)?
        .map(|entry| {
            entry?
                .file_name()
                .into_string()
                .map_err(|_| io::Error::other("non-UTF-8 sysfs entry name"))
        })
        .collect()
}

#[cfg(test)]
pub(super) mod tests;
