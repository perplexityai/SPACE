//! Tests of the server lock. None needs a ublk device.

use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::task::{Context, Waker};

use super::*;
use crate::log_order_tests::on_log;

fn private_dir() -> tempfile::TempDir {
    let only_ours = std::fs::Permissions::from_mode(0o700);
    let mut builder = tempfile::Builder::new();
    builder.permissions(only_ours).tempdir().unwrap()
}

/// The holder lets go while the taker waits for its next try, which would
/// come after the limit.
#[tokio::test]
async fn a_lock_that_is_let_go_after_the_limit_is_not_taken() {
    let only_ours = std::fs::Permissions::from_mode(0o700);
    let mut builder = tempfile::Builder::new();
    let dir = builder.permissions(only_ours).tempdir().unwrap();
    let written = dir.path().join("written");
    File::create(&written).unwrap();
    let held = File::create(dir.path().join("written.server-lock")).unwrap();
    held.try_lock().unwrap();
    let limit = Duration::from_millis(10);
    let mut take = pin!(ServerLock::take(&written, dir.path(), limit));
    let first = take.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(first.is_pending());
    drop(held);
    let ended = take.await;
    assert!(
        matches!(ended, Err(ServerLockError::Held { .. })),
        "{ended:?}"
    );
}

/// The byte cannot be let go: the lock file is open with `O_PATH`, which takes
/// no lock operation.
#[test]
fn a_byte_that_is_not_let_go_is_logged_after_the_records() {
    let dir = private_dir();
    let written = dir.path().join("written");
    File::create(&written).unwrap();
    let unlockable = || {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH)
            .open(&written)
            .unwrap();
        let claim = ClaimFile::open(&dir.path().join("claim")).unwrap();
        leaked(Some((file, claim)), written.clone())
    };
    let message = "a queue failure is not told to other processes";

    let lock = unlockable();
    let (failures, stored) = watch::channel(None);
    let (seen, at_log) = mpsc::channel();
    on_log(move |logged| {
        if logged == message {
            let marked = lock.is_end_not_known();
            seen.send(marked && stored.borrow().is_some()).unwrap();
        }
    });
    let failure = ServeFailure {
        qid: 0,
        tag: None,
        kind: crate::ServeFailureKind::Spawn,
        cause: String::new(),
    };
    crate::failure::publish(&failures, Some(lock), failure);
    assert_eq!(at_log.try_iter().collect::<Vec<_>>(), [true]);

    let lock = unlockable();
    let (seen, at_log) = mpsc::channel();
    on_log(move |logged| {
        if logged == message {
            let marked = lock.is_end_not_known();
            seen.send(marked && lock.failure_told()).unwrap();
        }
    });
    lock.note_answered_failure();
    assert_eq!(at_log.try_iter().collect::<Vec<_>>(), [true]);
}

#[test]
fn a_hook_that_did_not_end_well_is_recorded_before_its_log() {
    type Hook = fn() -> io::Result<()>;
    let hooks: [(Hook, &str); 2] = [
        (|| Err(io::Error::other("no mark")), "the flush hook failed"),
        (|| panic!("no mark"), "the flush hook panicked"),
    ];
    for (hook, message) in hooks {
        let dir = private_dir();
        let written = dir.path().join("written");
        File::create(&written).unwrap();
        let lock = taken(&written);
        let (seen, at_log) = mpsc::channel();
        let run = move || {
            let seen = seen.clone();
            on_log(move |logged| {
                if logged == message {
                    let failed = matches!(*lock.hook_run.borrow(), HookRun::Failed);
                    seen.send(failed).unwrap();
                }
            });
            hook()
        };
        lock.set_flush_failed_hook(Duration::from_secs(60), Box::new(run))
            .unwrap();
        lock.arm_flush_hook().unwrap().start();
        assert_eq!(
            at_log.recv_timeout(Duration::from_secs(10)),
            Ok(true),
            "{message}"
        );
    }
}

#[test]
fn a_hook_with_no_thread_is_recorded_before_its_log() {
    let run = watch::Sender::new(HookRun::Until(None));
    let stored = run.subscribe();
    let (seen, at_log) = mpsc::channel();
    on_log(move |logged| {
        if logged == "the thread of the flush hook is gone" {
            let failed = matches!(*stored.borrow(), HookRun::Failed);
            seen.send(failed).unwrap();
        }
    });
    let (tell, _) = mpsc::sync_channel(1);
    let hook = FlushHook(tell);
    ArmedHook { hook, run }.start();
    assert_eq!(at_log.try_iter().collect::<Vec<_>>(), [true]);
}
