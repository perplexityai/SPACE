//! A backend in a crate of its own runs the contract: the trait that it
//! implements and the trait that the contract asks for are the same one.

#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    reason = "a test fails by panicking when its fake breaks"
)]

use std::fs::File;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};

use pplx_space_byte_size::DiskSize;
use pplx_space_drive_backend::{Attachment, DriveBackend, DriveError};
use pplx_space_drive_test_fixtures::{Endpoint, assert_drive_backend_contract};

/// What stands at the path. A socket is the node that a backend holds open.
struct Device {
    node: OwnedFd,
    data: u8,
    present: bool,
    fail_next_flush: bool,
}

fn node() -> OwnedFd {
    UnixStream::pair().unwrap().0.into()
}

fn identity(fd: BorrowedFd<'_>) -> Result<(u64, u64), DriveError> {
    let fd = fd.try_clone_to_owned().map_err(DriveError::Io)?;
    let metadata = File::from(fd).metadata().map_err(DriveError::Io)?;
    Ok((metadata.dev(), metadata.ino()))
}

struct Drive {
    device: Arc<Mutex<Device>>,
    pin: Option<OwnedFd>,
    flush_failed: bool,
}

impl DriveBackend for Drive {
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        if self.pin.is_none() {
            let device = self.device.lock().unwrap();
            if !device.present {
                return Err(DriveError::Missing);
            }
            let node = device.node.try_clone().map_err(DriveError::Io)?;
            self.pin = Some(node);
        }
        let size = DiskSize::b(512).map_err(|_| DriveError::InvalidSize(0))?;
        Attachment::new("/dev/fake0".into(), size, false, 0)
    }

    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        let node = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        Ok(node.as_fd())
    }

    fn check(&self) -> Result<(), DriveError> {
        let pinned = self.pinned()?;
        let device = self.device.lock().unwrap();
        if !device.present {
            return Err(DriveError::Missing);
        }
        if identity(pinned)? == identity(device.node.as_fd())? {
            return Ok(());
        }
        Err(DriveError::Replaced)
    }

    fn flush(&mut self) -> Result<(), DriveError> {
        self.pinned()?;
        if self.flush_failed {
            return Err(DriveError::FlushFailed);
        }
        if std::mem::take(&mut self.device.lock().unwrap().fail_next_flush) {
            self.flush_failed = true;
            return Err(DriveError::Io(std::io::Error::other("flush failed")));
        }
        Ok(())
    }

    fn release(&mut self) -> Result<(), DriveError> {
        self.pin = None;
        self.flush_failed = false;
        Ok(())
    }
}

struct Fake(Arc<Mutex<Device>>);

impl Endpoint for Fake {
    type Data = u8;

    fn open(&self) -> Box<dyn DriveBackend> {
        Box::new(Drive {
            device: Arc::clone(&self.0),
            pin: None,
            flush_failed: false,
        })
    }

    fn data(&self) -> u8 {
        self.0.lock().unwrap().data
    }

    fn swap(&self) {
        let mut device = self.0.lock().unwrap();
        device.node = node();
        device.present = true;
    }

    fn remove(&self) {
        self.0.lock().unwrap().present = false;
    }

    fn fail_next_flush(&self, armed: bool) {
        self.0.lock().unwrap().fail_next_flush = armed;
    }

    fn write(&self, value: u8) {
        self.0.lock().unwrap().data = value;
    }
}

#[test]
fn a_backend_of_another_crate_runs_the_contract() {
    assert_drive_backend_contract(&Fake(Arc::new(Mutex::new(Device {
        node: node(),
        data: 0,
        present: true,
        fail_next_flush: false,
    }))));
}
