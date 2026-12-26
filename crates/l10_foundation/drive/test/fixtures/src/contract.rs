//! The contract of [`DriveBackend`], for the tests of each backend: implement
//! [`Endpoint`] for what the backend serves and run
//! [`assert_drive_backend_contract`] on it.

use std::fmt::Debug;
use std::fs::File;
use std::os::fd::BorrowedFd;
use std::os::unix::fs::MetadataExt as _;

use super::{DriveBackend, DriveError};

/// What a backend's tests give the contract: one endpoint, reached by routes
/// that do not go through the backend.
pub trait Endpoint {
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
///
/// # Panics
///
/// When the backend breaks one of the rules; the message names it.
pub fn assert_drive_backend_contract<E: Endpoint>(endpoint: &E) {
    let data = || endpoint.data();
    let stored = data();
    let mut drive = endpoint.open();
    assert_not_prepared(drive.as_mut(), "before prepare");
    assert!(
        drive.release().is_ok(),
        "release before prepare must succeed"
    );
    assert_eq!(data(), stored, "release must not change the endpoint");

    let first = drive.prepare().expect("prepare must succeed");
    let pinned = identity(drive.pinned().expect("pinned must succeed after prepare"));
    assert_eq!(
        drive.prepare().expect("prepare must succeed"),
        first,
        "prepare twice must return an equal attachment"
    );
    assert_eq!(
        identity(drive.pinned().expect("pinned must succeed after prepare")),
        pinned,
        "prepare twice must keep the same pinned endpoint"
    );
    drive.check().expect("check must succeed");
    assert_eq!(data(), stored, "prepare must not change the endpoint");

    drive.flush().expect("flush must succeed");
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
        drive.release().expect("release must succeed");
        drive.prepare().expect("prepare must succeed");
        assert!(
            matches!(drive.flush(), Err(DriveError::Io(_))),
            "flush after one that failed must not reach the endpoint"
        );
        drive.release().expect("release must succeed");
        drive.prepare().expect("prepare must succeed");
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

    drive.release().expect("release must succeed");
    assert!(drive.release().is_ok(), "release twice must succeed");
    assert_not_prepared(drive.as_mut(), "after release");
    assert_eq!(data(), stored, "release must not change the endpoint");

    assert_eq!(
        drive.prepare().expect("prepare must succeed"),
        first,
        "prepare after release must return an equal attachment"
    );
    assert_eq!(
        identity(drive.pinned().expect("pinned must succeed after prepare")),
        pinned
    );
    drop(drive);
    assert_eq!(data(), stored, "drop must not change the endpoint");

    // A caller that restarts builds a new value from the same inputs, and may
    // do so on another thread.
    let mut restarted = endpoint.open();
    let (mut drive, attachment) = std::thread::spawn(move || {
        let attachment = restarted.prepare().expect("prepare must succeed");
        (restarted, attachment)
    })
    .join()
    .expect("a new backend value must prepare on another thread");
    assert_eq!(
        attachment, first,
        "a new backend value must return an equal attachment"
    );
    assert_eq!(data(), stored);

    // Another endpoint takes the path. The caller has bound the pin, so the
    // pin must stay on the endpoint that was checked.
    let checked = identity(drive.pinned().expect("pinned must succeed after prepare"));
    endpoint.swap();
    assert!(
        matches!(drive.check(), Err(DriveError::Replaced)),
        "check must fail with Replaced after the endpoint is swapped"
    );
    assert_eq!(
        identity(drive.pinned().expect("pinned must succeed after prepare")),
        checked,
        "pinned must keep the endpoint that was checked"
    );
    assert_pin_holds(drive.as_mut(), &first, checked, "after a swap");
    assert!(
        matches!(drive.check(), Err(DriveError::Replaced)),
        "check must keep failing with Replaced"
    );
    assert_eq!(data(), stored, "a swap must not change the first endpoint");

    drive.release().expect("release must succeed");
    let second = drive.prepare().expect("prepare must succeed");
    let swapped_in = identity(drive.pinned().expect("pinned must succeed after prepare"));
    assert_ne!(
        swapped_in, checked,
        "prepare after release must pin the endpoint now at the path"
    );
    drive.check().expect("check must succeed");

    // Nothing is at the path. The pin still holds; a new pin cannot be made.
    endpoint.remove();
    assert!(
        matches!(drive.check(), Err(DriveError::Missing)),
        "check must fail with Missing after the endpoint is removed"
    );
    assert_pin_holds(drive.as_mut(), &second, swapped_in, "after a removal");
    drive.release().expect("release must succeed");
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
    drive.check().expect("check must succeed");
    assert_eq!(data(), stored);
}

/// With a pin held, `prepare` must not look at the path again.
fn assert_pin_holds(
    drive: &mut dyn DriveBackend,
    attachment: &super::Attachment,
    pin: (u64, u64),
    when: &str,
) {
    assert_eq!(
        drive.prepare().ok().as_ref(),
        Some(attachment),
        "prepare must return the pinned endpoint's attachment {when}"
    );
    assert_eq!(
        identity(drive.pinned().expect("pinned must succeed after prepare")),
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
pub(crate) fn identity(fd: BorrowedFd<'_>) -> (u64, u64) {
    let metadata = File::from(
        fd.try_clone_to_owned()
            .expect("a pinned descriptor can be cloned"),
    )
    .metadata()
    .expect("a pinned descriptor has metadata");
    (metadata.dev(), metadata.ino())
}
