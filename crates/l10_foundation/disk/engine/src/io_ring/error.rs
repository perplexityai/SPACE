//! The error type of the ring. The texts are upstream's.

use std::io;

/// What the ring refused, and why.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A value given to the builder is over its limit, or two values conflict.
    #[error("{0}")]
    InvalidConfig(&'static str),
    /// The ring was built without the sparse table that the call needs.
    #[error("{0}")]
    NoSparseTable(&'static str),
    /// Every index of the sparse table is in use. No index was taken.
    #[error("{0}")]
    TableFull(&'static str),
    /// The index is not in use. Nothing was changed.
    #[error("{0} {1}")]
    UnusedIndex(&'static str, u32),
    /// A request in flight names the slot of this index. Nothing was changed.
    #[error("{0} {1}")]
    IndexInUse(&'static str, u32),
    /// The kernel refused the call that the text names.
    #[error("{0}")]
    Kernel(&'static str, #[source] io::Error),
    /// The call needs a tokio runtime on its thread, and there is none.
    #[error("{0}")]
    NoRuntime(&'static str),
    /// The worker thread ended before it reported that its ring was made.
    #[error("{0}")]
    WorkerEnded(&'static str),
}

impl Error {
    /// Makes the conversion for a kernel call that the text names.
    pub(crate) fn kernel(call: &'static str) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Kernel(call, source)
    }
}
