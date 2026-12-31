//! A first try of a read that uses only what is on this machine. A layer that
//! would have to wait for a store says so and fails the try, so that the caller
//! can give up what the try held before it waits.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

/// Ends when the read that waits for its second try is to be failed. While it
/// lives the read counts as waiting.
pub type GiveUp = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What a try was told by the layers under it.
#[derive(Default)]
pub struct Try(Mutex<Option<GiveUp>>);

tokio::task_local! {
    static TRY: Arc<Try>;
}

/// Runs `read` as a try. `Some`: it needed a store, and its result and bytes
/// count for nothing.
pub async fn local_only<F: Future>(read: F) -> (F::Output, Option<GiveUp>) {
    let told = Arc::new(Try::default());
    let output = TRY.scope(Arc::clone(&told), read).await;
    let missed = told.0.lock().unwrap_or_else(PoisonError::into_inner).take();
    (output, missed)
}

/// Whether this read is a try. A layer asks before it asks a store, and if so
/// calls [`miss`] and fails the read.
pub fn is_try() -> bool {
    TRY.try_with(|_| ()).is_ok()
}

/// Tells the try that it needed a store. The first one told is kept.
pub fn miss(give_up: GiveUp) {
    // Outside a try there is no one to tell.
    let _told = TRY.try_with(|told| {
        told.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(give_up);
    });
}

/// Whether this try was told so: its errors are no fault to log.
pub fn has_missed() -> bool {
    TRY.try_with(|told| {
        told.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    })
    .unwrap_or(false)
}

/// The try that runs now, for work that goes to another task.
pub(super) fn current() -> Option<Arc<Try>> {
    TRY.try_with(Arc::clone).ok()
}

/// Runs `work` as part of `told`.
pub(super) async fn carry<F: Future>(told: Option<Arc<Try>>, work: F) -> F::Output {
    match told {
        Some(told) => TRY.scope(told, work).await,
        None => work.await,
    }
}
