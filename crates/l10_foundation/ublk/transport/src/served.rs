//! The device numbers that this process serves, and those for which a command
//! of it that ends a device has no known end.
//!
//! A process that sends `STOP_DEV` for a device that it serves can hang for
//! ever: killed inside that command with a write in flight, it is never
//! reaped. A delete stops the device first (`ublk_ctrl_del_dev`; read, not
//! run). So both are refused for a number while a file of its char device is
//! open in this process, on every road.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// What this process does with one number.
#[derive(Default)]
struct Uses {
    /// The handles that serve it or are about to.
    serves: usize,
    /// The commands that end it and whose own end is not known.
    ends: usize,
}

#[derive(Default)]
pub(crate) struct Numbers(Mutex<BTreeMap<u32, Uses>>);

/// Why this process does not begin with a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InUse {
    /// It serves the device.
    Served,
    /// It sent a command that ends the device and whose own end is not known.
    Ending,
}

impl Numbers {
    fn uses(&self) -> MutexGuard<'_, BTreeMap<u32, Uses>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, dev_id: u32, change: impl FnOnce(&mut Uses)) {
        let mut uses = self.uses();
        let of = uses.entry(dev_id).or_default();
        change(of);
        if of.serves == 0 && of.ends == 0 {
            uses.remove(&dev_id);
        }
    }

    /// Before the device is recovered, or opened after its add. Refused while
    /// a command of this process that ends the number has no known end.
    pub(crate) fn serve(self: &Arc<Self>, dev_id: u32) -> Result<Served, InUse> {
        let mut uses = self.uses();
        let of = uses.entry(dev_id).or_default();
        if of.ends > 0 {
            return Err(InUse::Ending);
        }
        of.serves += 1;
        Ok(Served {
            numbers: Arc::clone(self),
            dev_id,
        })
    }

    /// Before a command that stops or deletes the device. One at a time: a
    /// delete that is sent while a stop waits holds up every other device. The
    /// check and the count are one step.
    pub(crate) fn end(self: &Arc<Self>, dev_id: u32) -> Result<Ending, InUse> {
        let mut uses = self.uses();
        let of = uses.entry(dev_id).or_default();
        if of.serves > 0 {
            return Err(InUse::Served);
        }
        if of.ends > 0 {
            return Err(InUse::Ending);
        }
        of.ends += 1;
        Ok(Ending {
            numbers: Arc::clone(self),
            dev_id,
        })
    }

    pub(crate) fn is_served(&self, dev_id: u32) -> bool {
        self.uses().get(&dev_id).is_some_and(|of| of.serves > 0)
    }

    pub(crate) fn is_ending(&self, dev_id: u32) -> bool {
        self.uses().get(&dev_id).is_some_and(|of| of.ends > 0)
    }
}

/// Whether this process serves the device `dev_id`: it has a file of its char
/// device open, or is about to.
pub fn serves_device(dev_id: u32) -> bool {
    numbers().is_served(dev_id)
}

/// A number that this process serves, until this is dropped.
pub(crate) struct Served {
    numbers: Arc<Numbers>,
    dev_id: u32,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.numbers.change(self.dev_id, |of| of.serves -= 1);
    }
}

/// A command that ends a number. One that is dropped without
/// [`Self::known`] may still run: its count stays.
#[must_use]
pub(crate) struct Ending {
    numbers: Arc<Numbers>,
    dev_id: u32,
}

impl Ending {
    pub(crate) fn known(self) {
        self.numbers.change(self.dev_id, |of| of.ends -= 1);
    }
}

/// The open char device of a device that this process serves. Shared by the
/// handle and its queue workers: the last share closes the file, and only then
/// is the number no longer served.
pub struct CharDev {
    // First: fields are dropped in this order.
    file: File,
    _served: Served,
}

impl CharDev {
    pub(crate) fn new(file: File, served: Served) -> Self {
        Self {
            file,
            _served: served,
        }
    }
}

impl AsFd for CharDev {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

/// The numbers of this process.
pub(crate) fn numbers() -> Arc<Numbers> {
    static NUMBERS: std::sync::LazyLock<Arc<Numbers>> = std::sync::LazyLock::new(Arc::default);
    Arc::clone(&NUMBERS)
}
