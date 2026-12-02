//! The per-client live cap's reservation handles: the member an admitted
//! activation holds in the cap's pending set until its pod exists or the
//! activation ends. The pending set itself is a store the cap's owner
//! provides through [`PendingMembers`].

mod reservation;

pub use pplx_space_sandbox_admission_model::pending::{
    Member, PendingError, PendingFuture, PendingMembers, PendingTiming,
};
pub use reservation::{LiveHandoff, LiveReservation};
