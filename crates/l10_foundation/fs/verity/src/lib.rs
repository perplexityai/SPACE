//! Linux fs-verity integrity for immutable files: measure a file's digest,
//! enable verity, check a digest, and hard-link the measured inode by
//! descriptor. Expected digests belong to a trusted source, never to
//! downloader-supplied metadata.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use pplx_space_content_digest::{Digest, DigestParseError};
use sha2::{Digest as _, Sha256};

const VERITY_BLOCK_SIZE: usize = 4096;
const VERITY_LOG_BLOCK_SIZE: u8 = 12;
const VERITY_SHA256_HASH_SIZE: usize = 32;
const VERITY_HASHES_PER_BLOCK: usize = VERITY_BLOCK_SIZE / VERITY_SHA256_HASH_SIZE;
const VERITY_DESCRIPTOR_SIZE: usize = 256;

/// SHA-256 fs-verity descriptor digest: 4096-byte blocks, no salt, version 1.
/// This is distinct from SHA-256 over the file's contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct VerityDigest(Digest);

impl VerityDigest {
    pub const fn new(digest: Digest) -> Self {
        Self(digest)
    }

    pub const fn digest(self) -> Digest {
        self.0
    }
}

/// Content SHA-256, Linux fs-verity v1 SHA-256 measurement, and byte length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ComputedVerityDigests {
    pub content_digest: Digest,
    pub verity_digest: VerityDigest,
    pub size: u64,
}

/// Compute raw content SHA-256 and Linux fs-verity v1 SHA-256 (4096-byte blocks, empty salt).
pub fn compute_digests(mut reader: impl Read) -> std::io::Result<ComputedVerityDigests> {
    let mut content_hasher = Sha256::new();
    let mut level_hashes: Vec<[u8; VERITY_SHA256_HASH_SIZE]> = Vec::new();
    let mut block = [0_u8; VERITY_BLOCK_SIZE];
    let mut total_size: u64 = 0;
    loop {
        let mut filled = 0;
        while let Some(tail) = block.get_mut(filled..).filter(|t| !t.is_empty()) {
            match reader.read(tail) {
                Ok(0) => break,
                Ok(read) => filled = filled.saturating_add(read),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if filled == 0 {
            break;
        }
        if let Some((used, pad)) = block.split_at_mut_checked(filled) {
            content_hasher.update(used);
            pad.fill(0);
        }
        level_hashes.push(Sha256::digest(block).into());
        total_size = total_size.checked_add(filled as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "file size overflow")
        })?;
        if filled < VERITY_BLOCK_SIZE {
            break;
        }
    }
    while level_hashes.len() > 1 {
        let mut parents = Vec::with_capacity(level_hashes.len().div_ceil(VERITY_HASHES_PER_BLOCK));
        for children in level_hashes.chunks(VERITY_HASHES_PER_BLOCK) {
            block.fill(0);
            let slots = block.as_chunks_mut::<VERITY_SHA256_HASH_SIZE>().0;
            slots.iter_mut().zip(children).for_each(|(s, c)| *s = *c);
            parents.push(Sha256::digest(block).into());
        }
        level_hashes = parents;
    }
    let root_hash = level_hashes.first().copied().unwrap_or_default();
    let mut descriptor = [0_u8; VERITY_DESCRIPTOR_SIZE];
    descriptor[..4].copy_from_slice(&[1, 1, VERITY_LOG_BLOCK_SIZE, 0]);
    descriptor[8..16].copy_from_slice(&total_size.to_le_bytes());
    descriptor[16..16 + VERITY_SHA256_HASH_SIZE].copy_from_slice(&root_hash);
    Ok(ComputedVerityDigests {
        content_digest: Digest::sha256(content_hasher.finalize().into()),
        verity_digest: VerityDigest::new(Digest::sha256(Sha256::digest(descriptor).into())),
        size: total_size,
    })
}

impl std::str::FromStr for VerityDigest {
    type Err = DigestParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

impl std::fmt::Display for VerityDigest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum VerityError {
    #[error("fs-verity is unavailable on this host or filesystem")]
    Unsupported,
    #[error("file does not have fs-verity enabled")]
    Unsealed,
    #[error("fs-verity digest {actual} differs from expected digest {expected}")]
    Mismatch {
        expected: VerityDigest,
        actual: VerityDigest,
    },
    #[error("fs-verity returned an unsupported digest algorithm or length")]
    DigestFormat,
    #[error("{operation} file: {source}")]
    Io {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
}

/// Owns the same authenticated inode the caller must consume or execute.
#[derive(Debug)]
pub struct SealedFile(File);

impl SealedFile {
    pub fn open(path: &Path, expected: VerityDigest) -> Result<Self, VerityError> {
        let file = open_readonly(path)?;
        check(&file, expected)?;
        Ok(Self(file))
    }

    pub fn file(&self) -> &File {
        &self.0
    }

    /// Link the authenticated inode, rather than reopening its former path.
    pub fn link_to(&self, destination: &Path) -> std::io::Result<()> {
        link_file(&self.0, destination)
    }
}

/// Hard-link `file`'s own inode at `destination`, which must name a file in
/// a parent that is not a symlink and must not exist yet. A bare relative
/// name has an empty parent and fails with `NotFound`; on targets other than
/// Linux this returns `Unsupported`.
/// Linux requires CAP_DAC_READ_SEARCH for linkat(AT_EMPTY_PATH); retain it
/// when restricting the caller's capabilities. See linkat(2).
#[cfg(target_os = "linux")]
pub fn link_file(file: &File, destination: &Path) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    let parent = destination
        .parent()
        .ok_or(std::io::ErrorKind::InvalidInput)?;
    let name = destination
        .file_name()
        .ok_or(std::io::ErrorKind::InvalidInput)?;
    let parent = File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(parent)?;
    let name = std::ffi::CString::new(name.as_bytes())?;
    // SAFETY: both descriptors and the destination basename remain valid
    // for linkat. AT_EMPTY_PATH selects the measured source inode itself.
    let result = unsafe {
        libc::linkat(
            file.as_raw_fd(),
            c"".as_ptr(),
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::AT_EMPTY_PATH,
        )
    };
    if result < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn link_file(_file: &File, _destination: &Path) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// Read-only availability query on an opened directory of the filesystem.
/// ENODATA proves the ioctl exists, not that sealing a particular file with
/// our parameters will succeed. Sealing failures still fail closed.
/// Returns `false` only when the ioctl is unsupported; other failures are errors.
pub fn filesystem_has_verity_api(directory: &File) -> Result<bool, VerityError> {
    match measure(directory) {
        Ok(_) | Err(VerityError::Unsealed) => Ok(true),
        Err(VerityError::Unsupported) => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn check(file: &File, expected: VerityDigest) -> Result<(), VerityError> {
    let actual = measure(file)?;
    if actual != expected {
        return Err(VerityError::Mismatch { expected, actual });
    }
    Ok(())
}

/// Seal in place. Existing readers and hard links retain the same inode.
/// The caller must first verify mutable content through this descriptor, or
/// have just published it through a verified copy under a lock, with
/// root-only mutation authority. A post-seal mismatch cannot make
/// this inode writable again. An already sealed file is only checked.
pub fn seal(file: &File, expected: VerityDigest) -> Result<(), VerityError> {
    match measure(file) {
        Ok(_) => return check(file, expected),
        Err(VerityError::Unsealed) => {}
        Err(error) => return Err(error),
    }
    enable(file)?;
    check(file, expected)
}

pub fn open_readonly(path: &Path) -> Result<File, VerityError> {
    let mut options = File::options();
    options.read(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK);
    }
    options.open(path).map_err(|source| VerityError::Io {
        operation: "open",
        source,
    })
}

#[cfg(target_os = "linux")]
pub fn measure(file: &File) -> Result<VerityDigest, VerityError> {
    use std::os::fd::AsRawFd;
    #[repr(C)]
    struct Measurement {
        algorithm: u16,
        size: u16,
        digest: [u8; 32],
    }
    const _: () = assert!(std::mem::size_of::<Measurement>() == 36);
    let mut measurement = Measurement {
        algorithm: 0,
        size: 32,
        digest: [0; 32],
    };
    // FS_IOC_MEASURE_VERITY encodes the four-byte flexible-array header,
    // not the size of the userspace digest buffer following that header.
    // SAFETY: the kernel receives a writable header and its declared buffer.
    let result = unsafe { libc::ioctl(file.as_raw_fd(), 0xc004_6686_u32 as _, &mut measurement) };
    if result < 0 {
        return Err(ioctl_error("measure"));
    }
    if measurement.algorithm != 1 || measurement.size != 32 {
        return Err(VerityError::DigestFormat);
    }
    Ok(VerityDigest::new(
        pplx_space_content_digest::Digest::sha256(measurement.digest),
    ))
}

/// Enable fs-verity with SHA-256, 4096-byte blocks and no salt. A file that
/// already has fs-verity succeeds; nothing checks its digest (see [`seal`]).
#[cfg(target_os = "linux")]
pub fn enable(file: &File) -> Result<(), VerityError> {
    use std::os::fd::AsRawFd;
    #[repr(C)]
    struct Enable {
        version: u32,
        algorithm: u32,
        block_size: u32,
        salt_size: u32,
        salt_ptr: u64,
        signature_size: u32,
        reserved: u32,
        signature_ptr: u64,
        reserved2: [u64; 11],
    }
    const _: () = assert!(std::mem::size_of::<Enable>() == 128);
    let arguments = Enable {
        version: 1,
        algorithm: 1,
        block_size: 4096,
        salt_size: 0,
        salt_ptr: 0,
        signature_size: 0,
        reserved: 0,
        signature_ptr: 0,
        reserved2: [0; 11],
    };
    // SAFETY: arguments has the kernel UAPI layout, with all reserved fields
    // and absent user pointers zeroed. The borrowed descriptor remains open.
    let result = unsafe { libc::ioctl(file.as_raw_fd(), 0x4080_6685_u32 as _, &arguments) };
    if result < 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EEXIST) {
            return Err(classify_io("enable", error));
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn ioctl_error(operation: &'static str) -> VerityError {
    classify_io(operation, std::io::Error::last_os_error())
}

#[cfg(target_os = "linux")]
fn classify_io(operation: &'static str, source: std::io::Error) -> VerityError {
    match source.raw_os_error() {
        Some(libc::ENOTTY | libc::EOPNOTSUPP | libc::ENOSYS) => VerityError::Unsupported,
        Some(libc::ENODATA) => VerityError::Unsealed,
        _ => VerityError::Io { operation, source },
    }
}

#[cfg(not(target_os = "linux"))]
pub fn measure(_file: &File) -> Result<VerityDigest, VerityError> {
    Err(VerityError::Unsupported)
}

#[cfg(not(target_os = "linux"))]
pub fn enable(_file: &File) -> Result<(), VerityError> {
    Err(VerityError::Unsupported)
}

#[cfg(test)]
mod tests;
