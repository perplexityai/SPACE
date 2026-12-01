//! The per-client live cap's reservation handles: the member an admitted
//! activation holds in the cap's pending set until its pod exists or the
//! activation ends. The pending set itself is a store the cap's owner
//! provides through [`PendingMembers`].

use std::time::Duration;

use futures_util::future::BoxFuture;
use pplx_space_accounts::ClientId;
use pplx_space_sandbox_model::SandboxId;

mod reservation;

pub use reservation::{LiveHandoff, LiveReservation};

/// The timing a reservation is held with.
#[derive(Debug, Clone, Copy)]
pub struct PendingTiming {
    /// How long a member counts after its last renewal.
    pub ttl: Duration,
    /// How long after its expiry a member is kept before it may be deleted.
    pub grace: Duration,
}

/// One reservation's identity in the set.
pub struct Member<'a> {
    pub client: &'a ClientId,
    pub sandbox: SandboxId,
    pub owner: &'a str,
}

/// A pending-set operation's failure, logged by the reservation that hit it.
pub type PendingError = Box<dyn std::error::Error + Send + Sync>;

pub type PendingFuture<'a, T> = BoxFuture<'a, Result<T, PendingError>>;

/// The pending-set operations a held [`LiveReservation`] performs on its
/// member.
pub trait PendingMembers: Send + Sync + 'static {
    /// Push `member`'s expiry out by the TTL. `false` once the owner no longer
    /// holds a live member: released, forgotten by a teardown, or lapsed.
    fn renew<'a>(
        &'a self,
        member: &'a Member<'a>,
        timing: PendingTiming,
    ) -> PendingFuture<'a, bool>;

    /// Remove `member`'s owner. The member goes with its last owner.
    fn release<'a>(&'a self, member: &'a Member<'a>) -> PendingFuture<'a, ()>;

    /// Move `member`'s owner to sandbox `to`, without a cap check. `false`
    /// once the owner no longer holds a live member.
    fn swap<'a>(
        &'a self,
        member: &'a Member<'a>,
        to: SandboxId,
        timing: PendingTiming,
    ) -> PendingFuture<'a, bool>;
}
