//! The sandbox admission vocabulary: the count a client's live sandboxes
//! are checked with ([`LiveSandboxCount`], [`CountedIds`]), the capacity
//! class an activation is admitted as ([`ActivationAdmissionClass`]), and
//! the operations a live-cap reservation performs on the pending set that
//! holds it ([`pending`]).

mod live_count;
pub mod pending;

pub use live_count::*;

/// Capacity classes understood by the substrate admission boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationAdmissionClass {
    /// A fresh execution without snapshot restoration.
    Cold,
    /// An execution restored from a durable sandbox snapshot.
    Restore,
}
