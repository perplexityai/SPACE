//! Tests of the server lock. None needs a ublk device.

use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::task::{Context, Waker};

use super::*;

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
