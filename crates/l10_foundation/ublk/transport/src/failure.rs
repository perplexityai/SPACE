//! What the first failure of the queues of a device is. Not from upstream.

/// The first failure of the queues of a device: see
/// `UVMUblkDev::failures`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeFailure {
    pub qid: u16,
    /// The slot, or `None` for the queue as a whole.
    pub tag: Option<u16>,
    pub kind: ServeFailureKind,
    /// The error with its sources, for a log.
    pub cause: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeFailureKind {
    /// The worker of the queue was not spawned.
    Spawn,
    /// The queue or the buffer of a slot was not made.
    Setup,
    /// A fetch or a commit of a slot failed.
    Slot,
    /// The target, a slot job or the worker panicked. After a panic of the
    /// target the queue goes on and answers each request with `EIO`.
    Panic,
    /// The worker ended without a result.
    WorkerLost,
    /// The queue ended with no failure while `start` or `resume` still waited.
    /// Only their error names it:
    /// `UVMUblkDev::failures` does not.
    Ended,
    /// The queue did not end within its limit: not known.
    EndNotKnown,
}
