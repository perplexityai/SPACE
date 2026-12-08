use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use super::*;

/// How long recording one event may take. It returns in well under a
/// millisecond; a blocked open never returns.
const RECORD_BOUND: Duration = Duration::from_secs(2);

#[test]
fn a_fifo_without_a_reader_does_not_block_recording() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let fifo = dir.path().join("shutdown-events");
    let status = Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo exited {status}");

    let (done, recorded) = mpsc::channel();
    let path = fifo.clone();
    // On failure the thread stays blocked in the open; the test process
    // ends it.
    std::thread::spawn(move || {
        record_at(&path, ShutdownEvent::ServiceMutexReleased);
        let _ = done.send(());
    });
    assert!(
        recorded.recv_timeout(RECORD_BOUND).is_ok(),
        "recording to a FIFO with no reader at {} did not return within {RECORD_BOUND:?}: \
         its open waits for a reader, so a recorder pointed there blocks shutdown",
        fifo.display()
    );
}
