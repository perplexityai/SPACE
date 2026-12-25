//! Tests added to the ported function. Each waits on a path in a temporary
//! directory with a schedule of a few milliseconds; none needs a ublk device.

use std::fs::{self, File, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Instant;

use super::*;

/// Ten seconds in all, so that a slow machine does not fail a test that
/// waits for another thread. The wait returns at the first open that works.
const PATIENT: ([u64; 1], [i32; 1]) = ([5], [2000]);

/// Keeps the level of each event of the code that runs under it.
struct Events(Arc<Mutex<Vec<tracing::Level>>>);

impl tracing::Subscriber for Events {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        self.0.lock().unwrap().push(*event.metadata().level());
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn the_default_schedule_is_upstreams() {
    assert_eq!(INTERVAL_MS, [10, 100, 500, 1000]);
    assert_eq!(RETRY_TIMES, [5, 10, 10, 24]);
}

#[test]
fn a_readable_file_ends_the_wait_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    File::create(&path).unwrap();
    let start = Instant::now();
    wait_for_path(&path, [60_000], [1]).unwrap();
    // No pause of the schedule was taken.
    assert!(start.elapsed() < Duration::from_secs(30));
}

#[test]
fn a_missing_path_is_tried_through_the_whole_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    let start = Instant::now();
    let error = wait_for_path(&path, [3, 20], [2, 3]).unwrap_err();
    // Five tries, and the pause of each but the last.
    assert!(start.elapsed() >= Duration::from_millis(2 * 3 + 2 * 20));
    assert!(
        matches!(&error, WaitForDevError::NotAccessible { path: at } if *at == path),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        format!(
            "ublk device did not become accessible at {}",
            path.display()
        )
    );
}

#[test]
fn no_pause_follows_the_last_try() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    let start = Instant::now();
    wait_for_path(&path, [2000], [1]).unwrap_err();
    assert!(start.elapsed() < Duration::from_millis(1000));
}

#[test]
fn the_block_node_of_a_device_is_named_by_its_id() {
    for (dev_id, path) in [
        (0, "/dev/ublkb0"),
        (7, "/dev/ublkb7"),
        (u32::MAX, "/dev/ublkb4294967295"),
    ] {
        assert_eq!(block_node(dev_id), Path::new(path));
    }
}

/// No host has a device with the id `u32::MAX`, so the wait goes on. The
/// thread is left to end with the test process.
#[test]
fn the_wait_for_a_device_that_does_not_exist_does_not_end_at_once() {
    let (ended, wait_for_end) = mpsc::channel();
    thread::spawn(move || ended.send(wait_for_ublk_dev(u32::MAX).is_ok()));
    assert_eq!(
        wait_for_end.recv_timeout(Duration::from_millis(300)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
}

#[test]
fn a_path_that_appears_during_the_wait_ends_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(30));
            File::create(&path).unwrap();
        });
        wait_for_path(&path, PATIENT.0, PATIENT.1).unwrap();
    });
}

#[test]
fn an_error_that_a_later_try_does_not_change_ends_the_wait_with_its_cause() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    File::create(&file).unwrap();
    let path = file.join("node");
    let error = wait_for_path(&path, [50], [2]).unwrap_err();
    assert!(
        matches!(&error, WaitForDevError::Open { path: at, source }
            if *at == path && source.raw_os_error() == Some(libc::ENOTDIR)),
        "{error:?}"
    );
    assert_eq!(error.to_string(), format!("open {}", path.display()));
}

#[test]
fn a_file_without_read_permission_is_tried_again_with_one_warning_until_it_opens() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused the open of a file of mode 000") {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    File::create(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o000)).unwrap();

    let events = Arc::new(Mutex::new(Vec::new()));
    let error = tracing::subscriber::with_default(Events(Arc::clone(&events)), || {
        wait_for_path(&path, [1], [3]).unwrap_err()
    });
    assert!(
        matches!(error, WaitForDevError::NotAccessible { .. }),
        "{error:?}"
    );
    // Three opens were refused. The wait logs one warning for all of them.
    assert_eq!(*events.lock().unwrap(), [tracing::Level::WARN]);

    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(30));
            fs::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
        });
        wait_for_path(&path, PATIENT.0, PATIENT.1).unwrap();
    });
}
