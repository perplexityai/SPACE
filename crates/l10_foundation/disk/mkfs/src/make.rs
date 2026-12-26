//! Makes the file system on the open device, reads it back and checks it.

use std::{
    fs::{File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::Path,
    time::Instant,
};

use nix::{
    errno::Errno,
    fcntl::{PosixFadviseAdvice, posix_fadvise},
    sys::memfd::{MFdFlags, memfd_create},
};
use uuid::Uuid;

use crate::{
    Asked, Made, MkfsError, Tool, Wanted,
    check::Serve,
    child::{self, DEVICE_AS_STDIN, Ended, Kill},
    io, superblock,
};

/// Every feature of the made file system. The list starts from none, so that
/// no configuration adds to it.
const FEATURES: &str = "none,has_journal,ext_attr,resize_inode,dir_index,filetype,extent,64bit,\
                        flex_bg,sparse_super,large_file,huge_file,dir_nlink,extra_isize,\
                        metadata_csum";
const MUST_BE_ZERO: usize = 1 << 20;
/// What direct I/O asks of the buffer's address and the read's length.
const ALIGNMENT: usize = 4096;

/// Refuses tools that cannot do the work, before the device is touched. For
/// mke2fs the trial is the real command with `-n`, which writes nothing, on a
/// scratch file in memory of the device's size.
pub(crate) fn check_tools(
    wanted: &Wanted,
    size_bytes: u64,
    mke2fs_args: &[String],
    deadline: Instant,
    kill: Kill,
) -> Result<(), MkfsError> {
    let scratch = scratch_file().map_err(|errno| io("make a scratch file")(errno.into()))?;
    scratch
        .set_len(size_bytes)
        .map_err(io("size the scratch file"))?;
    let trial: Vec<String> = std::iter::once("-n".to_owned())
        .chain(mke2fs_args.iter().cloned())
        .collect();
    try_tool(
        Tool::Mke2fs,
        &wanted.mke2fs,
        &trial,
        &scratch,
        deadline,
        kill,
    )?;
    let version = ["-V".to_owned()];
    try_tool(
        Tool::E2fsck,
        &wanted.e2fsck,
        &version,
        &scratch,
        deadline,
        kill,
    )
}

pub(crate) fn mke2fs_version(
    program: &Path,
    deadline: Instant,
    kill: Kill,
) -> Result<(u32, u32), MkfsError> {
    let tool = Tool::Mke2fs;
    let scratch = scratch_file().map_err(|errno| io("make a scratch file")(errno.into()))?;
    match child::run(program, &["-V"], &scratch, deadline, kill) {
        Err(source) => Err(MkfsError::ToolNotRunnable { tool, source }),
        Ok(Ended::TimedOut) => Err(MkfsError::TrialTimedOut(tool)),
        Ok(Ended::Exited { status, output }) if status.success() => {
            version_in(&output).ok_or(MkfsError::NoVersion(output))
        }
        Ok(Ended::Exited { status, output }) => Err(MkfsError::ToolRefused {
            tool,
            status,
            output,
        }),
    }
}

/// Reads `1.47` out of `mke2fs 1.47.0 (5-Feb-2023)`.
fn version_in(output: &str) -> Option<(u32, u32)> {
    let said = output
        .lines()
        .find_map(|line| line.strip_prefix("mke2fs "))?;
    let mut numbers = said.split(|c: char| !c.is_ascii_digit());
    let major = numbers.next()?.parse().ok()?;
    let minor = numbers.next()?.parse().ok()?;
    Some((major, minor))
}

/// A file in memory that can never be run, as `vm.memfd_noexec=2` demands. A
/// kernel from before that flag answers `EINVAL` and is asked without it.
fn scratch_file() -> nix::Result<File> {
    let name = c"space-disk-mkfs";
    let plain = MFdFlags::MFD_CLOEXEC;
    let sealed = plain | MFdFlags::from_bits_retain(libc::MFD_NOEXEC_SEAL);
    match memfd_create(name, sealed) {
        Err(Errno::EINVAL) => memfd_create(name, plain),
        made => made,
    }
    .map(File::from)
}

fn try_tool(
    tool: Tool,
    program: &Path,
    args: &[String],
    scratch: &File,
    deadline: Instant,
    kill: Kill,
) -> Result<(), MkfsError> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match child::run(program, &args, scratch, deadline, kill) {
        Err(source) => Err(MkfsError::ToolNotRunnable { tool, source }),
        Ok(Ended::TimedOut) => Err(MkfsError::TrialTimedOut(tool)),
        Ok(Ended::Exited { status, output }) if status.success() => {
            tracing::debug!(?tool, %output, "trial run of a file system tool");
            Ok(())
        }
        Ok(Ended::Exited { status, output }) => Err(MkfsError::ToolRefused {
            tool,
            status,
            output,
        }),
    }
}

pub(crate) fn make_and_read_back(
    device: &File,
    mut serve: Serve<'_>,
    wanted: &Wanted,
    deadline: Instant,
    kill: Kill,
) -> Result<Made, MkfsError> {
    let size_bytes = serve.file.size_bytes;
    check_zero_start(device, size_bytes)?;
    serve.confirm(Asked::BeforeMake)?;
    run(
        Tool::Mke2fs,
        &wanted.mke2fs,
        &mke2fs_args(wanted),
        device,
        deadline,
        kill,
    )?;
    device.sync_all().map_err(io("sync the device"))?;
    drop_cached_pages(device)?;
    let made = read_back(device, wanted.uuid, size_bytes)?;
    let check = ["-f", "-n", DEVICE_AS_STDIN].map(str::to_owned);
    run(Tool::E2fsck, &wanted.e2fsck, &check, device, deadline, kill)?;
    serve.confirm(Asked::BeforeMade)?;
    // The limit is for the whole call: a late answer makes nothing "made".
    if Instant::now() >= deadline {
        return Err(MkfsError::TimedOut(Tool::E2fsck));
    }
    Ok(made)
}

pub(crate) fn mke2fs_args(wanted: &Wanted) -> [String; 19] {
    let uuid = wanted.uuid.to_string();
    let owner = format!(
        "root_owner={}:{},assume_storage_prezeroed=1,nodiscard",
        wanted.root_uid, wanted.root_gid
    );
    [
        "-q",
        "-F",
        "-t",
        "ext4",
        "-b",
        "4096",
        "-I",
        "256",
        "-i",
        "16384",
        "-m",
        "0",
        "-U",
        &uuid,
        "-O",
        FEATURES,
        "-E",
        &owner,
        DEVICE_AS_STDIN,
    ]
    .map(str::to_owned)
}

fn run(
    tool: Tool,
    program: &Path,
    args: &[String],
    device: &File,
    deadline: Instant,
    kill: Kill,
) -> Result<(), MkfsError> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match child::run(program, &args, device, deadline, kill).map_err(io("run a tool"))? {
        Ended::TimedOut => Err(MkfsError::TimedOut(tool)),
        Ended::Exited { status, output } if status.success() => {
            // mke2fs is run with -q, so anything it says here is worth seeing.
            match tool {
                Tool::Mke2fs if !output.is_empty() => {
                    tracing::warn!(%output, "mke2fs exited with 0 and printed this");
                }
                _ => tracing::debug!(?tool, %output, "a file system tool ended well"),
            }
            Ok(())
        }
        Ended::Exited { status, output } => Err(match tool {
            Tool::Mke2fs => MkfsError::MakeFailed { status, output },
            Tool::E2fsck => MkfsError::CheckFailed { status, output },
        }),
    }
}

/// Asks the kernel to drop the device's cached pages, so that what is read next
/// comes from the device. Only advice: a page may stay.
fn drop_cached_pages(device: &File) -> Result<(), MkfsError> {
    // A length of 0 means to the end.
    posix_fadvise(device, 0, 0, PosixFadviseAdvice::POSIX_FADV_DONTNEED)
        .map_err(|errno| io("drop the cached pages of the device")(errno.into()))
}

fn check_zero_start(device: &File, size_bytes: u64) -> Result<(), MkfsError> {
    let length = usize::try_from(size_bytes).map_or(MUST_BE_ZERO, |size| size.min(MUST_BE_ZERO));
    let mut start = vec![0_u8; length];
    device
        .read_exact_at(&mut start, 0)
        .map_err(io("read the start of the device"))?;
    match (0..).zip(&start).find(|(_, byte)| **byte != 0) {
        Some((offset, _)) => Err(MkfsError::NotZero { offset }),
        None => Ok(()),
    }
}

/// Reads the superblock from the device itself, past the page cache.
fn read_back(device: &File, uuid: Uuid, size_bytes: u64) -> Result<Made, MkfsError> {
    let direct = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(format!("/proc/self/fd/{}", device.as_raw_fd()))
        .map_err(io("open the device for direct I/O"))?;
    let mut buffer = vec![0_u8; 2 * ALIGNMENT];
    let start = buffer.as_ptr().align_offset(ALIGNMENT);
    let Some(block) = buffer.get_mut(start..start.saturating_add(ALIGNMENT)) else {
        return Err(io("align a buffer")(
            std::io::ErrorKind::InvalidInput.into(),
        ));
    };
    direct
        .read_exact_at(block, 0)
        .map_err(io("read the superblock"))?;
    superblock::judge(block, uuid, size_bytes).map_err(MkfsError::NotReadBack)
}

#[cfg(test)]
mod tests;
