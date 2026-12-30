//! The claim file of a write file: one process at a time ends a device of the
//! volume, and what it sent is known to the next one. Not from upstream.
//!
//! The file is in a folder that the caller names, see
//! [`ClaimPlace`](crate::claim_place::ClaimPlace). It holds three things:
//!
//! - `flock` on the file is the claim. A call that has a command out with no
//!   known end keeps it until its process has ended. The kernel ends the
//!   `io_uring` work of a process before it closes its files (read, not run),
//!   so a claim that can be taken again means that every `STOP_DEV` and delete
//!   of the earlier holders has ended.
//! - A lock on the byte [`STOP_OUT`], held while a `STOP_DEV` is out, and one on
//!   [`SERVER_GONE`] when who holds the claim holds the server lock too. That
//!   lock alone would look like a server that lives.
//! - The deletes that were sent, as [`Record`]s. They are written only by who
//!   holds the claim and the server lock, and taken out by the server that
//!   added the number again, which holds the server lock too. A record counts
//!   for one boot of the machine, so the page cache is enough: nothing is
//!   synced. A server makes the room for them when it takes its lock, so a
//!   note needs no free space.
//!
//! The byte locks are those of the open file (`F_OFD_SETLK`), which `flock`
//! does not see on a local file system. A [`ClaimFile`] that is dropped lets go
//! of both. The kernel does when the last copy of the descriptor is closed.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

/// The byte that a server locks in its lock file for as long as no queue
/// failure was told. The server lock with no lock on this byte is a server
/// that told a failure.
pub(crate) const SERVES: i64 = 0;

/// The byte of the claim file that is locked while a `STOP_DEV` is out.
const STOP_OUT: i64 = 1 << 20;

/// The byte of the claim file that is locked once the holder of the claim has
/// the lock of the server.
const SERVER_GONE: i64 = STOP_OUT + 1;

fn byte_lock(file: &File, cmd: libc::c_int, kind: libc::c_int, at: i64) -> io::Result<i32> {
    // SAFETY: `flock` is integers only, and 0 is a value of each.
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = kind as libc::c_short;
    lock.l_whence = libc::SEEK_SET as libc::c_short;
    lock.l_start = at;
    lock.l_len = 1;
    // SAFETY: `file` keeps the descriptor open, and `lock` is a live value of
    // the type that these commands read and write.
    match unsafe { libc::fcntl(file.as_raw_fd(), cmd, &raw mut lock) } {
        0 => Ok(i32::from(lock.l_type)),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Locks the byte `at` for this open file. It does not wait.
pub(crate) fn lock_byte(file: &File, at: i64) -> io::Result<()> {
    byte_lock(file, libc::F_OFD_SETLK, libc::F_WRLCK, at).map(drop)
}

pub(crate) fn unlock_byte(file: &File, at: i64) -> io::Result<()> {
    byte_lock(file, libc::F_OFD_SETLK, libc::F_UNLCK, at).map(drop)
}

/// Lets go of the `flock` of this open file and of its locks on `bytes`. The
/// close alone does it only once no process has a copy of the descriptor, and a
/// child that was forked has one until its `exec`. A lock that this open file
/// does not hold stays with its holder. The copies are one open file: a forked
/// child that drops its copy of the value lets go of the lock of its parent.
pub(crate) fn let_go(file: &File, bytes: &[i64]) {
    for at in bytes {
        if let Err(error) = unlock_byte(file, *at) {
            tracing::error!(%error, "a byte lock stays until the file is closed");
        }
    }
    if let Err(error) = file.unlock() {
        tracing::error!(%error, "a lock stays until the file is closed");
    }
}

/// Whether another open file holds a lock on the byte `at`.
pub(crate) fn is_byte_locked(file: &File, at: i64) -> io::Result<bool> {
    let found = byte_lock(file, libc::F_OFD_GETLK, libc::F_WRLCK, at)?;
    Ok(found != libc::F_UNLCK)
}

/// How far the delete of a device is known to have come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sent {
    /// It was about to be sent. Its answer is not known.
    Sent,
    /// The driver accepted it.
    Accepted,
}

/// One delete: the state (0 is a free record), the number of the device, its
/// owner tag, and the boot of the machine, each at a fixed place.
type Record = [u8; RECORD];
const RECORD: usize = 64;
/// More than the devices of one volume that can wait for their delete.
const RECORDS: usize = 32;
const FREE: u32 = 0;
const SENT: u32 = 1;
const ACCEPTED: u32 = 2;
const BOOT: std::ops::Range<usize> = 16..52;

#[cfg(test)]
thread_local! {
    /// Runs after each note of a delete that is about to be sent, for a test in
    /// which that write takes long.
    pub(crate) static AFTER_NOTE: std::cell::Cell<Option<fn()>> =
        const { std::cell::Cell::new(None) };
}

/// The claim file, open.
#[derive(Debug)]
pub(crate) struct ClaimFile {
    file: File,
    boot: [u8; 36],
}

impl Drop for ClaimFile {
    fn drop(&mut self) {
        let_go(&self.file, &[STOP_OUT, SERVER_GONE]);
    }
}

/// The boot of the machine.
pub(crate) fn boot_id() -> io::Result<[u8; 36]> {
    let read = std::fs::read("/proc/sys/kernel/random/boot_id")?;
    read.trim_ascii()
        .try_into()
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
}

fn state_of(record: &Record) -> u32 {
    u32::from_ne_bytes([record[0], record[1], record[2], record[3]])
}

impl ClaimFile {
    /// Opens the file at `path`, and makes it if it is not there. It takes no
    /// claim.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).mode(0o600);
        Self::open_with(options, path)
    }

    /// Opens the file at `path` and never makes it. With a record of this boot
    /// it was there, and a call can hold one that was removed: the claim of a
    /// new file would be a second one.
    pub(crate) fn open_there(path: &Path) -> io::Result<Self> {
        Self::open_with(OpenOptions::new(), path)
    }

    fn open_with(mut options: OpenOptions, path: &Path) -> io::Result<Self> {
        let file = options
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)?;
        let boot = boot_id()?;
        Ok(Self { file, boot })
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    /// Makes the room for every note. Only who holds the server lock, or no
    /// one yet, writes notes, so the caller holds that lock.
    pub(crate) fn reserve(&self) -> io::Result<()> {
        let len = self.file.metadata()?.len();
        let room = [0; RECORD * RECORDS];
        match room.get(len as usize..) {
            Some(rest) => self.file.write_all_at(rest, len),
            None => Ok(()),
        }
    }

    /// Whether a delete of this boot is noted.
    pub(crate) fn has_notes(&self) -> io::Result<bool> {
        let records = self.records()?;
        Ok(records.iter().any(|record| self.is_of_this_boot(record)))
    }

    /// Tells the calls that wait for the claim that a `STOP_DEV` goes out.
    pub(crate) fn stop_goes_out(&self) -> io::Result<()> {
        lock_byte(&self.file, STOP_OUT)
    }

    pub(crate) fn stop_ended(&self) -> io::Result<()> {
        unlock_byte(&self.file, STOP_OUT)
    }

    /// Whether the call that holds the claim has a `STOP_DEV` out.
    pub(crate) fn is_stop_out(&self) -> io::Result<bool> {
        is_byte_locked(&self.file, STOP_OUT)
    }

    /// Tells the calls that wait for the claim that this one holds the lock of
    /// the server, whose process has ended.
    pub(crate) fn server_is_gone(&self) -> io::Result<()> {
        lock_byte(&self.file, SERVER_GONE)
    }

    /// Whether the call that holds the claim holds the lock of the server.
    pub(crate) fn is_server_gone(&self) -> io::Result<bool> {
        is_byte_locked(&self.file, SERVER_GONE)
    }

    /// The records in use. One that this crate did not write is `InvalidData`.
    fn records(&self) -> io::Result<Vec<Record>> {
        let mut bytes = [0; RECORD * RECORDS];
        let mut read = 0;
        while let Some(rest) = bytes.get_mut(read..).filter(|rest| !rest.is_empty()) {
            match self.file.read_at(rest, read as u64) {
                Ok(0) => break,
                Ok(more) => read += more,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        let (records, _) = bytes.as_chunks::<RECORD>();
        match records.iter().all(|record| state_of(record) <= ACCEPTED) {
            true => Ok(records.to_vec()),
            false => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    fn is_of_this_boot(&self, record: &Record) -> bool {
        state_of(record) != FREE && record[BOOT] == self.boot
    }

    /// The record of the device `dev_id` of `owner`, all but its state.
    fn body(&self, dev_id: u32, owner: u64) -> Record {
        let mut record = [0; RECORD];
        record[4..8].copy_from_slice(&dev_id.to_ne_bytes());
        record[8..16].copy_from_slice(&owner.to_ne_bytes());
        record[BOOT].copy_from_slice(&self.boot);
        record
    }

    /// The place of the record of this device, if there is one.
    fn place(&self, records: &[Record], dev_id: u32, owner: u64) -> Option<usize> {
        let body = self.body(dev_id, owner);
        records
            .iter()
            .position(|record| state_of(record) != FREE && record[4..] == body[4..])
    }

    fn write_state(&self, place: usize, state: u32) -> io::Result<()> {
        self.file
            .write_all_at(&state.to_ne_bytes(), (place * RECORD) as u64)
    }

    /// What is known of a delete of this device.
    pub(crate) fn sent(&self, dev_id: u32, owner: u64) -> io::Result<Option<Sent>> {
        let records = self.records()?;
        let place = self.place(&records, dev_id, owner);
        let record = place.and_then(|place| records.get(place));
        Ok(record.map(|record| match state_of(record) {
            ACCEPTED => Sent::Accepted,
            _ => Sent::Sent,
        }))
    }

    /// Records a delete before it is sent, and its answer.
    pub(crate) fn note(&self, dev_id: u32, owner: u64, sent: Sent) -> io::Result<()> {
        let records = self.records()?;
        let place = match self.place(&records, dev_id, owner) {
            Some(place) => place,
            None => {
                let free = records
                    .iter()
                    .position(|record| !self.is_of_this_boot(record))
                    .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOSPC))?;
                // The state comes last: a record that is half written is free.
                let body = self.body(dev_id, owner);
                self.file.write_all_at(&body, (free * RECORD) as u64)?;
                free
            }
        };
        self.write_state(
            place,
            match sent {
                Sent::Sent => SENT,
                Sent::Accepted => ACCEPTED,
            },
        )?;
        #[cfg(test)]
        if sent == Sent::Sent
            && let Some(run) = AFTER_NOTE.get()
        {
            run();
        }
        Ok(())
    }

    /// The device of this owner is gone, or its delete was refused.
    pub(crate) fn clear(&self, dev_id: u32, owner: u64) -> io::Result<()> {
        let records = self.records()?;
        match self.place(&records, dev_id, owner) {
            Some(place) => self.write_state(place, FREE),
            None => Ok(()),
        }
    }

    /// The number `dev_id` was added: what was sent to it before was for
    /// another device.
    pub(crate) fn forget(&self, dev_id: u32) -> io::Result<()> {
        for (place, record) in self.records()?.iter().enumerate() {
            if self.is_of_this_boot(record) && record[4..8] == dev_id.to_ne_bytes() {
                self.write_state(place, FREE)?;
            }
        }
        Ok(())
    }
}
