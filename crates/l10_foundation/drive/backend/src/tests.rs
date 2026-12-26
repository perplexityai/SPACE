use std::fmt::Debug;
use std::fs::File;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use pplx_space_byte_size::DiskSize;

use super::{Attachment, DriveBackend, DriveError, SECTOR_BYTES};

pub(crate) mod model;

/// What a backend's tests give the contract: one endpoint, reached by routes
/// that do not go through the backend.
pub(crate) trait Endpoint {
    type Data: Debug + PartialEq;

    /// A new backend value for the endpoint, as a restarted caller builds.
    fn open(&self) -> Box<dyn DriveBackend>;

    /// What the first endpoint stores, whatever is at the path now.
    fn data(&self) -> Self::Data;

    /// Puts another usable endpoint at the path, as a rename over a device
    /// node does. The contract also calls this when the path is empty. An
    /// endpoint that was there stays as it is for whoever pinned it.
    fn swap(&self);

    /// Leaves the path empty, as an unlink of a device node does. The
    /// endpoint that was there stays as it is for whoever pinned it.
    fn remove(&self);

    /// With `true`, the next flush that reaches the endpoint fails, once:
    /// a flush reaches it when the backend syncs it. With `false`, no
    /// flush is set to fail. It is for the calls of this thread.
    fn fail_next_flush(&self, armed: bool);

    /// Writes one byte to the first endpoint as a guest does, not through
    /// the backend.
    fn write(&self, value: u8);
}

/// The rules a caller may rely on for any backend. It ends with another
/// endpoint at the path.
pub(crate) fn assert_drive_backend_contract<E: Endpoint>(endpoint: &E) {
    let data = || endpoint.data();
    let stored = data();
    let mut drive = endpoint.open();
    assert_not_prepared(drive.as_mut(), "before prepare");
    assert!(
        drive.release().is_ok(),
        "release before prepare must succeed"
    );
    assert_eq!(data(), stored, "release must not change the endpoint");

    let first = drive.prepare().unwrap();
    let pinned = identity(drive.pinned().unwrap());
    assert_eq!(
        drive.prepare().unwrap(),
        first,
        "prepare twice must return an equal attachment"
    );
    assert_eq!(
        identity(drive.pinned().unwrap()),
        pinned,
        "prepare twice must keep the same pinned endpoint"
    );
    drive.check().unwrap();
    assert_eq!(data(), stored, "prepare must not change the endpoint");

    drive.flush().unwrap();
    assert_eq!(data(), stored, "flush must not change the endpoint");

    // A flush that failed is final: until a release no flush succeeds, and
    // none reaches the endpoint again.
    endpoint.fail_next_flush(true);
    if first.read_only() {
        assert!(
            drive.flush().is_ok(),
            "flush must not reach a read-only endpoint, so it cannot fail"
        );
        endpoint.fail_next_flush(false);
    } else {
        assert!(
            matches!(drive.flush(), Err(DriveError::Io(_))),
            "the flush that the endpoint fails must fail with Io"
        );
        assert!(
            matches!(drive.flush(), Err(DriveError::FlushFailed)),
            "flush after one that failed must fail with FlushFailed"
        );
        assert_pin_holds(drive.as_mut(), &first, pinned, "after a failed flush");
        endpoint.fail_next_flush(true);
        assert!(
            matches!(drive.flush(), Err(DriveError::FlushFailed)),
            "prepare with the endpoint pinned must not clear a failed flush"
        );
        // The endpoint is still set to fail a flush: none reached it.
        drive.release().unwrap();
        drive.prepare().unwrap();
        assert!(
            matches!(drive.flush(), Err(DriveError::Io(_))),
            "flush after one that failed must not reach the endpoint"
        );
        drive.release().unwrap();
        drive.prepare().unwrap();
        assert!(
            drive.flush().is_ok(),
            "flush must succeed after a release when the endpoint fails none"
        );
    }
    assert_eq!(
        data(),
        stored,
        "a failed flush must not change the endpoint"
    );

    drive.release().unwrap();
    assert!(drive.release().is_ok(), "release twice must succeed");
    assert_not_prepared(drive.as_mut(), "after release");
    assert_eq!(data(), stored, "release must not change the endpoint");

    assert_eq!(
        drive.prepare().unwrap(),
        first,
        "prepare after release must return an equal attachment"
    );
    assert_eq!(identity(drive.pinned().unwrap()), pinned);
    drop(drive);
    assert_eq!(data(), stored, "drop must not change the endpoint");

    // A caller that restarts builds a new value from the same inputs, and may
    // do so on another thread.
    let mut restarted = endpoint.open();
    let (mut drive, attachment) = std::thread::spawn(move || {
        let attachment = restarted.prepare().unwrap();
        (restarted, attachment)
    })
    .join()
    .unwrap();
    assert_eq!(
        attachment, first,
        "a new backend value must return an equal attachment"
    );
    assert_eq!(data(), stored);

    // Another endpoint takes the path. The caller has bound the pin, so the
    // pin must stay on the endpoint that was checked.
    let checked = identity(drive.pinned().unwrap());
    endpoint.swap();
    assert!(
        matches!(drive.check(), Err(DriveError::Replaced)),
        "check must fail with Replaced after the endpoint is swapped"
    );
    assert_eq!(
        identity(drive.pinned().unwrap()),
        checked,
        "pinned must keep the endpoint that was checked"
    );
    assert_pin_holds(drive.as_mut(), &first, checked, "after a swap");
    assert!(
        matches!(drive.check(), Err(DriveError::Replaced)),
        "check must keep failing with Replaced"
    );
    assert_eq!(data(), stored, "a swap must not change the first endpoint");

    drive.release().unwrap();
    let second = drive.prepare().unwrap();
    let swapped_in = identity(drive.pinned().unwrap());
    assert_ne!(
        swapped_in, checked,
        "prepare after release must pin the endpoint now at the path"
    );
    drive.check().unwrap();

    // Nothing is at the path. The pin still holds; a new pin cannot be made.
    endpoint.remove();
    assert!(
        matches!(drive.check(), Err(DriveError::Missing)),
        "check must fail with Missing after the endpoint is removed"
    );
    assert_pin_holds(drive.as_mut(), &second, swapped_in, "after a removal");
    drive.release().unwrap();
    assert!(
        matches!(drive.prepare(), Err(DriveError::Missing)),
        "prepare must fail with Missing when the path is empty"
    );
    assert_not_prepared(drive.as_mut(), "after a failed prepare");

    endpoint.swap();
    assert!(
        drive.prepare().is_ok(),
        "prepare must succeed after one that failed"
    );
    drive.check().unwrap();
    assert_eq!(data(), stored);
}

/// With a pin held, `prepare` must not look at the path again.
fn assert_pin_holds(
    drive: &mut dyn DriveBackend,
    attachment: &Attachment,
    pin: (u64, u64),
    when: &str,
) {
    assert_eq!(
        drive.prepare().ok().as_ref(),
        Some(attachment),
        "prepare must return the pinned endpoint's attachment {when}"
    );
    assert_eq!(
        identity(drive.pinned().unwrap()),
        pin,
        "prepare must not change the pin {when}"
    );
}

fn assert_not_prepared(drive: &mut dyn DriveBackend, when: &str) {
    assert!(
        matches!(drive.pinned(), Err(DriveError::NotPrepared)),
        "pinned must fail with NotPrepared {when}"
    );
    assert!(
        matches!(drive.check(), Err(DriveError::NotPrepared)),
        "check must fail with NotPrepared {when}"
    );
    assert!(
        matches!(drive.flush(), Err(DriveError::NotPrepared)),
        "flush must fail with NotPrepared {when}"
    );
}

/// Which file a descriptor names, whatever path it was opened by.
fn identity(fd: BorrowedFd<'_>) -> (u64, u64) {
    let metadata = File::from(fd.try_clone_to_owned().unwrap())
        .metadata()
        .unwrap();
    (metadata.dev(), metadata.ino())
}

/// One way a backend can break the contract. Each test changes only this.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    None,
    PinnedBeforePrepare,
    PrepareDrifts,
    PrepareRepins,
    PrepareFollowsSwap,
    PrepareNeedsThePath,
    FailedPreparePins,
    SwapUndetected,
    RemovalUndetected,
    FlushWrites,
    FailedFlushForgotten,
    PrepareClearsFailedFlush,
    ReleaseTruncates,
    ReleaseFailsBeforePrepare,
    ReleaseFailsWhenRepeated,
    PinSurvivesRelease,
    DropTruncates,
    StateOutlivesTheValue,
}

/// Every [`Fault`], `None` first. [`calls_can_show`] matches every variant, so
/// a new one fails the build there until it is sorted and added here.
const ALL_FAULTS: [Fault; 18] = [
    Fault::None,
    Fault::PinnedBeforePrepare,
    Fault::PrepareDrifts,
    Fault::PrepareRepins,
    Fault::PrepareFollowsSwap,
    Fault::PrepareNeedsThePath,
    Fault::FailedPreparePins,
    Fault::SwapUndetected,
    Fault::RemovalUndetected,
    Fault::FlushWrites,
    Fault::FailedFlushForgotten,
    Fault::PrepareClearsFailedFlush,
    Fault::ReleaseTruncates,
    Fault::ReleaseFailsBeforePrepare,
    Fault::ReleaseFailsWhenRepeated,
    Fault::PinSurvivesRelease,
    Fault::DropTruncates,
    Fault::StateOutlivesTheValue,
];

/// Whether some sequence of trait calls shows the fault. The others need the
/// path to change, which no call does; the contract tests cover them. `None`
/// breaks nothing, so there is nothing to show.
fn calls_can_show(fault: Fault) -> bool {
    match fault {
        Fault::PinnedBeforePrepare
        | Fault::PrepareDrifts
        | Fault::PrepareRepins
        | Fault::FlushWrites
        | Fault::FailedFlushForgotten
        | Fault::PrepareClearsFailedFlush
        | Fault::ReleaseTruncates
        | Fault::ReleaseFailsBeforePrepare
        | Fault::ReleaseFailsWhenRepeated
        | Fault::PinSurvivesRelease
        | Fault::DropTruncates
        | Fault::StateOutlivesTheValue => true,
        Fault::None
        | Fault::FailedPreparePins
        | Fault::SwapUndetected
        | Fault::PrepareFollowsSwap
        | Fault::RemovalUndetected
        | Fault::PrepareNeedsThePath => false,
    }
}

#[test]
fn all_faults_lists_each_variant_once() {
    for (i, fault) in ALL_FAULTS.iter().enumerate() {
        assert!(
            !ALL_FAULTS[..i].contains(fault),
            "{fault:?} is listed twice"
        );
    }
}

/// What a block device looks like to a backend: a node to open, a size, a
/// read-only flag and bytes. No file is behind it.
struct FakeDevice {
    node: OwnedFd,
    bytes: Vec<u8>,
    read_only: bool,
    present: bool,
    opens: u64,
    clones: u64,
    prepares: u64,
    /// The flushes that reached the device.
    flushes: u64,
    fail_next_flush: bool,
}

impl FakeDevice {
    fn new(sectors: usize, read_only: bool) -> Arc<Mutex<Self>> {
        let (node, _) = UnixStream::pair().unwrap();
        Arc::new(Mutex::new(Self {
            node: node.into(),
            bytes: vec![0xA5; sectors * 512],
            read_only,
            present: true,
            opens: 0,
            clones: 0,
            prepares: 0,
            flushes: 0,
            fail_next_flush: false,
        }))
    }

    /// A new descriptor on the node. Every clone the fake makes is counted.
    fn clone_node(&mut self) -> std::io::Result<OwnedFd> {
        self.clones += 1;
        self.node.try_clone()
    }
}

struct FakeDrive {
    device: Arc<Mutex<FakeDevice>>,
    fault: Fault,
    pin: Option<OwnedFd>,
    /// A flush of the pin failed.
    flush_failed: bool,
    opened: u64,
}

fn lock(device: &Mutex<FakeDevice>) -> MutexGuard<'_, FakeDevice> {
    device.lock().unwrap()
}

impl FakeDrive {
    fn open(device: &Arc<Mutex<FakeDevice>>, fault: Fault) -> Box<dyn DriveBackend> {
        let mut drive = Self {
            device: Arc::clone(device),
            fault,
            pin: None,
            flush_failed: false,
            opened: 0,
        };
        let mut device = lock(device);
        device.opens += 1;
        drive.opened = device.opens;
        if fault == Fault::PinnedBeforePrepare {
            drive.pin = Some(device.clone_node().unwrap());
        }
        drop(device);
        Box::new(drive)
    }
}

impl DriveBackend for FakeDrive {
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        let mut device = lock(&self.device);
        // The node is opened only where a pin is taken. With an endpoint
        // pinned, a backend without a fault has no call here that can fail.
        if !device.present && (self.pin.is_none() || self.fault == Fault::PrepareNeedsThePath) {
            self.pin = None;
            if self.fault == Fault::FailedPreparePins {
                self.pin = Some(device.clone_node().map_err(DriveError::Io)?);
            }
            return Err(DriveError::Missing);
        }
        if self.pin.is_none() || self.fault == Fault::PrepareFollowsSwap {
            self.pin = Some(device.clone_node().map_err(DriveError::Io)?);
        } else if self.fault == Fault::PrepareRepins {
            self.pin = Some(UnixStream::pair().map_err(DriveError::Io)?.0.into());
        }
        device.prepares += 1;
        if self.fault == Fault::PrepareClearsFailedFlush {
            self.flush_failed = false;
        }
        let growth_bytes = match self.fault {
            Fault::PrepareDrifts => device.prepares,
            Fault::StateOutlivesTheValue => self.opened,
            _ => 0,
        };
        let size =
            DiskSize::b(device.bytes.len() as u64).map_err(|_| DriveError::InvalidSize(0))?;
        Attachment::new(
            PathBuf::from("/dev/fake0"),
            size,
            device.read_only,
            growth_bytes,
        )
    }

    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        Ok(pin.as_fd())
    }

    fn check(&self) -> Result<(), DriveError> {
        let pinned = identity(self.pinned()?);
        let device = lock(&self.device);
        if !device.present && self.fault != Fault::RemovalUndetected {
            return Err(DriveError::Missing);
        }
        if pinned != identity(device.node.as_fd()) && self.fault != Fault::SwapUndetected {
            return Err(DriveError::Replaced);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), DriveError> {
        self.pinned()?;
        let mut device = lock(&self.device);
        if self.fault == Fault::FlushWrites {
            device.bytes[0] ^= 1;
        }
        if device.read_only {
            return Ok(());
        }
        if self.flush_failed {
            return Err(DriveError::FlushFailed);
        }
        device.flushes += 1;
        if std::mem::take(&mut device.fail_next_flush) {
            self.flush_failed = self.fault != Fault::FailedFlushForgotten;
            return Err(DriveError::Io(std::io::Error::other(
                "the device failed the flush",
            )));
        }
        Ok(())
    }

    fn release(&mut self) -> Result<(), DriveError> {
        let prepares = lock(&self.device).prepares;
        let unpinned = match self.fault {
            Fault::ReleaseFailsBeforePrepare => prepares == 0,
            Fault::ReleaseFailsWhenRepeated => prepares > 0 && self.pin.is_none(),
            _ => false,
        };
        if unpinned {
            return Err(DriveError::NotPrepared);
        }
        if self.fault != Fault::PinSurvivesRelease {
            self.pin = None;
        }
        self.flush_failed = false;
        if self.fault == Fault::ReleaseTruncates {
            lock(&self.device).bytes.clear();
        }
        Ok(())
    }
}

impl Drop for FakeDrive {
    fn drop(&mut self) {
        if self.fault == Fault::DropTruncates {
            lock(&self.device).bytes.clear();
        }
    }
}

struct FakeEndpoint {
    device: Arc<Mutex<FakeDevice>>,
    fault: Fault,
}

impl Endpoint for FakeEndpoint {
    type Data = Vec<u8>;

    fn open(&self) -> Box<dyn DriveBackend> {
        FakeDrive::open(&self.device, self.fault)
    }

    fn data(&self) -> Vec<u8> {
        lock(&self.device).bytes.clone()
    }

    fn swap(&self) {
        let mut device = lock(&self.device);
        device.node = UnixStream::pair().unwrap().0.into();
        device.present = true;
    }

    fn remove(&self) {
        lock(&self.device).present = false;
    }

    fn fail_next_flush(&self, armed: bool) {
        lock(&self.device).fail_next_flush = armed;
    }

    fn write(&self, value: u8) {
        lock(&self.device).bytes[0] = value;
    }
}

fn fake(fault: Fault, read_only: bool) -> FakeEndpoint {
    let device = FakeDevice::new(8, read_only);
    FakeEndpoint { device, fault }
}

fn run_contract(fault: Fault, read_only: bool) -> Arc<Mutex<FakeDevice>> {
    let endpoint = fake(fault, read_only);
    assert_drive_backend_contract(&endpoint);
    endpoint.device
}

#[test]
fn attachment_size_is_a_nonzero_multiple_of_512_bytes() {
    assert_eq!(SECTOR_BYTES, 512);
    let largest = u64::MAX - 511;
    for size_bytes in [512, 1024, 512 << 30, largest] {
        let size = DiskSize::b(size_bytes).unwrap();
        let attachment = Attachment::new(PathBuf::from("/dev/x"), size, false, 0).unwrap();
        assert_eq!(attachment.size(), size);
        assert!(!attachment.read_only());
    }
    for size_bytes in [1, 256, 511, 513, 768, 1023, 4096 + 1, u64::MAX] {
        let size = DiskSize::b(size_bytes).unwrap();
        let error = Attachment::new(PathBuf::from("/dev/x"), size, false, 0).unwrap_err();
        assert!(matches!(error, DriveError::InvalidSize(found) if found == size_bytes));
    }
    DiskSize::b(0).unwrap_err();
}

#[test]
fn attachment_reports_growth_without_a_limit() {
    let size = DiskSize::b(512).unwrap();
    for growth_bytes in [0, 1, 513, u64::MAX] {
        let attachment =
            Attachment::new(PathBuf::from("/dev/x"), size, true, growth_bytes).unwrap();
        assert_eq!(attachment.growth_bytes(), growth_bytes);
        assert_eq!(attachment.host_path(), Path::new("/dev/x"));
        assert!(attachment.read_only());
    }
}

#[test]
fn contract_holds_for_a_block_device_shaped_fake() {
    let device = run_contract(Fault::None, false);
    let device = lock(&device);
    // Four flushes reach the device: two that succeed and two that it
    // fails. The three after a failed one do not.
    assert_eq!((device.opens, device.flushes), (2, 4));
}

#[test]
fn contract_holds_for_a_read_only_fake_and_flush_does_not_reach_it() {
    let device = run_contract(Fault::None, true);
    assert_eq!(lock(&device).flushes, 0);
    let mut drive = FakeDrive::open(&device, Fault::None);
    assert!(drive.prepare().unwrap().read_only());
}

/// With an endpoint pinned, a prepare of the fake without a fault takes no
/// new descriptor on the node, so it has no call that can fail.
#[test]
fn fake_prepare_on_a_pinned_endpoint_does_not_clone_the_node() {
    let device = FakeDevice::new(8, false);
    let mut drive = FakeDrive::open(&device, Fault::None);
    drive.prepare().unwrap();
    let pinned = lock(&device).clones;
    drive.prepare().unwrap();
    let again = lock(&device).clones - pinned;
    assert_eq!(
        (pinned, again),
        (1, 0),
        "clones of the node in the prepare that pins and in the next one"
    );
}

#[test]
fn drive_error_converts_into_a_boxed_error_and_keeps_its_source() {
    let error = DriveError::Io(std::io::Error::other("device gone"));
    let boxed: Box<dyn std::error::Error + Send + Sync> = error.into();
    assert_eq!(boxed.source().unwrap().to_string(), "device gone");
    assert!(DriveError::InvalidSize(513).to_string().contains("513"));
}

#[test]
#[should_panic(expected = "pinned must fail with NotPrepared after a failed prepare")]
fn contract_catches_a_failed_prepare_that_keeps_its_pin() {
    run_contract(Fault::FailedPreparePins, false);
}

#[test]
#[should_panic(expected = "pinned must fail with NotPrepared before prepare")]
fn contract_catches_a_pin_before_prepare() {
    run_contract(Fault::PinnedBeforePrepare, false);
}

#[test]
#[should_panic(expected = "prepare twice must return an equal attachment")]
fn contract_catches_a_second_prepare_that_differs() {
    run_contract(Fault::PrepareDrifts, false);
}

#[test]
#[should_panic(expected = "prepare twice must keep the same pinned endpoint")]
fn contract_catches_a_second_prepare_that_pins_another_endpoint() {
    run_contract(Fault::PrepareRepins, false);
}

#[test]
#[should_panic(expected = "check must fail with Replaced after the endpoint is swapped")]
fn contract_catches_a_check_that_misses_a_swapped_endpoint() {
    run_contract(Fault::SwapUndetected, false);
}

#[test]
#[should_panic(expected = "prepare must not change the pin after a swap")]
fn contract_catches_a_prepare_that_follows_a_swapped_endpoint() {
    run_contract(Fault::PrepareFollowsSwap, false);
}

#[test]
#[should_panic(expected = "check must fail with Missing after the endpoint is removed")]
fn contract_catches_a_check_that_misses_a_removed_endpoint() {
    run_contract(Fault::RemovalUndetected, false);
}

#[test]
#[should_panic(expected = "prepare must return the pinned endpoint's attachment after a removal")]
fn contract_catches_a_prepare_that_needs_the_path_while_pinned() {
    run_contract(Fault::PrepareNeedsThePath, false);
}

#[test]
#[should_panic(expected = "flush must not change the endpoint")]
fn contract_catches_a_flush_that_writes() {
    run_contract(Fault::FlushWrites, false);
}

#[test]
#[should_panic(expected = "flush after one that failed must fail with FlushFailed")]
fn contract_catches_a_flush_that_succeeds_after_one_that_failed() {
    run_contract(Fault::FailedFlushForgotten, false);
}

#[test]
#[should_panic(expected = "prepare with the endpoint pinned must not clear a failed flush")]
fn contract_catches_a_prepare_that_clears_a_failed_flush() {
    run_contract(Fault::PrepareClearsFailedFlush, false);
}

#[test]
#[should_panic(expected = "release must not change the endpoint")]
fn contract_catches_a_release_that_truncates() {
    run_contract(Fault::ReleaseTruncates, false);
}

#[test]
#[should_panic(expected = "release before prepare must succeed")]
fn contract_catches_a_release_that_fails_before_prepare() {
    run_contract(Fault::ReleaseFailsBeforePrepare, false);
}

#[test]
#[should_panic(expected = "release twice must succeed")]
fn contract_catches_a_release_that_fails_when_repeated() {
    run_contract(Fault::ReleaseFailsWhenRepeated, false);
}

#[test]
#[should_panic(expected = "pinned must fail with NotPrepared after release")]
fn contract_catches_a_pin_that_survives_release() {
    run_contract(Fault::PinSurvivesRelease, false);
}

#[test]
#[should_panic(expected = "drop must not change the endpoint")]
fn contract_catches_a_drop_that_truncates() {
    run_contract(Fault::DropTruncates, false);
}

#[test]
#[should_panic(expected = "a new backend value must return an equal attachment")]
fn contract_catches_state_that_outlives_the_value() {
    run_contract(Fault::StateOutlivesTheValue, false);
}
