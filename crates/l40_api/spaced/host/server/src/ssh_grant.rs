//! A relay belongs to a continuous interval of access, not just a sandbox.
//! The host cuts off both directions even if the guest never replies again.

use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::{Mutex, MutexGuard, watch};
use tokio::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::proto::{SshAccessConfig, SshAccessState};

#[derive(Clone)]
struct Grant {
    id: Uuid,
    deadline: Option<Instant>,
    interval: Arc<()>,
}

impl Grant {
    fn live(&self) -> bool {
        self.deadline.is_none_or(|end| end > Instant::now())
    }
}

pub(super) struct Grants {
    generation: Mutex<u64>,
    current: watch::Sender<Option<Grant>>,
}

impl Default for Grants {
    fn default() -> Self {
        Self {
            generation: Mutex::new(0),
            current: watch::channel(None).0,
        }
    }
}

pub(super) struct Update<'a> {
    _guard: MutexGuard<'a, u64>,
    grants: &'a Grants,
    next: Option<Grant>,
    refused: Option<Status>,
}

impl Update<'_> {
    /// Why SSH stays closed although the configuration asked to open it. The
    /// other settings in that configuration still have to reach the guest.
    pub(super) fn refused(&self) -> Option<&Status> {
        self.refused.as_ref()
    }
}

impl Grants {
    pub(super) async fn begin(
        &self,
        generation: u64,
        config: Option<&SshAccessConfig>,
    ) -> Result<Update<'_>, Status> {
        let mut guard = self.generation.lock().await;
        if generation < *guard {
            return Err(Status::aborted("superseded guest configuration"));
        }
        *guard = generation;
        let next = config
            .filter(|c| c.state == SshAccessState::Enabled as i32)
            .map(parse_grant)
            .transpose();
        // Never wait for the guest to revoke a prior grant. A shorter window
        // also takes effect before any fallible guest work.
        let (mut next, refused) = match next {
            Ok(next) => (next, None),
            Err(error) => (None, Some(error)),
        };
        self.current
            .send_modify(|current| match (current.as_mut(), next.as_mut()) {
                // Reconciliation delivers desired state, not every transition.
                (Some(old), Some(new)) if old.id == new.id && old.live() => {
                    new.interval = Arc::clone(&old.interval);
                    if let Some(end) = new.deadline {
                        old.deadline = Some(old.deadline.map_or(end, |old| old.min(end)));
                    }
                }
                _ => *current = None,
            });
        Ok(Update {
            _guard: guard,
            grants: self,
            next,
            refused,
        })
    }

    pub(super) fn admit(&self) -> Result<Lease, Status> {
        let current = self.current.subscribe();
        let interval = current
            .borrow()
            .as_ref()
            .filter(|g| g.live())
            .map(|g| Arc::clone(&g.interval))
            .ok_or_else(|| Status::failed_precondition("SSH access is closed"))?;
        Ok(Lease { interval, current })
    }
}

fn parse_grant(config: &SshAccessConfig) -> Result<Grant, Status> {
    let id = Uuid::parse_str(&config.sandbox_id)
        .map_err(|_| Status::failed_precondition("missing sandbox identity"))?;
    if config.user_ca_public_key.trim().is_empty() {
        return Err(Status::failed_precondition("missing SSH user CA"));
    }
    let deadline = match config.expires_at {
        None => None,
        Some(at) => {
            let invalid = || Status::failed_precondition("expired or invalid SSH deadline");
            // SystemTime conversion normalizes nanos. Reject malformed wire
            // values before conversion rather than extending a grant.
            if !(-62_135_596_800..=253_402_300_799).contains(&at.seconds)
                || !(0..1_000_000_000).contains(&at.nanos)
            {
                return Err(invalid());
            }
            let now = Instant::now();
            let expiry = SystemTime::try_from(at).map_err(|_| invalid())?;
            let left = expiry
                .duration_since(SystemTime::now())
                .map_err(|_| invalid())?;
            Some(now.checked_add(left).ok_or_else(invalid)?)
        }
    };
    Ok(Grant {
        id,
        deadline,
        interval: Arc::new(()),
    })
}

impl Update<'_> {
    pub(super) fn commit(&mut self) -> Result<bool, Status> {
        let Some(mut next) = self.next.take() else {
            return Ok(false);
        };
        if !next.live() {
            self.grants.current.send_replace(None);
            return Err(Status::failed_precondition("SSH expired during apply"));
        }
        self.grants.current.send_modify(|current| {
            if current.as_ref().is_some_and(|g| !g.live()) {
                next.interval = Arc::new(());
            }
            *current = Some(next);
        });
        Ok(true)
    }
}

#[derive(Clone)]
pub(super) struct Lease {
    interval: Arc<()>,
    current: watch::Receiver<Option<Grant>>,
}

impl Lease {
    pub(super) fn matches(&self, requested: &str) -> bool {
        self.current.borrow().as_ref().is_some_and(|grant| {
            grant.live()
                && Arc::ptr_eq(&self.interval, &grant.interval)
                && Uuid::parse_str(requested) == Ok(grant.id)
        })
    }

    /// Run `operation` only while access is open, the host is serving and
    /// `limit` has not passed.
    pub(super) async fn while_open<T>(
        &self,
        shutdown: &tokio_util::sync::CancellationToken,
        limit: std::time::Duration,
        operation: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        tokio::select! {
            () = shutdown.cancelled() => Err(Status::unavailable("host is shutting down")),
            () = self.clone().cancelled() => {
                Err(Status::failed_precondition("SSH access is closed"))
            }
            result = tokio::time::timeout(limit, operation) => result
                .map_err(|_| Status::deadline_exceeded("the guest did not open SSH in time"))?,
        }
    }

    pub(super) async fn cancelled(mut self) {
        loop {
            let deadline = {
                let current = self.current.borrow_and_update();
                let Some(grant) = current.as_ref() else {
                    return;
                };
                if !Arc::ptr_eq(&self.interval, &grant.interval) || !grant.live() {
                    return;
                }
                grant.deadline
            };
            if let Some(end) = deadline {
                tokio::select! {
                    result = self.current.changed() => if result.is_err() { return },
                    () = tokio::time::sleep_until(end) => {},
                }
            } else if self.current.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Time for a relay to end its streams in order before its connection is cut.
#[cfg(target_os = "linux")]
const CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// Completes when the access a relay connection was opened under has ended. The
/// streams on it end themselves, but only when HTTP/2 polls them, which it does
/// not while a peer leaves its flow-control window full.
#[cfg(target_os = "linux")]
pub(super) fn connection_end(
    grants: &Grants,
    shutdown: tokio_util::sync::CancellationToken,
) -> impl Future<Output = ()> + Send + 'static {
    // Without access, the relay only has to say so.
    let lease = grants.admit().ok();
    async move {
        if let Some(lease) = lease {
            tokio::select! {
                () = lease.cancelled() => {}
                () = shutdown.cancelled() => {}
            }
        }
        tokio::time::sleep(CLOSE_GRACE).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn open(id: u128, seconds: Option<u64>) -> SshAccessConfig {
        SshAccessConfig {
            state: SshAccessState::Enabled as i32,
            sandbox_id: Uuid::from_u128(id).to_string(),
            expires_at: seconds.map(|s| (SystemTime::now() + Duration::from_secs(s)).into()),
            user_ca_public_key: "configured".into(),
            ..Default::default()
        }
    }

    async fn install(grants: &Grants, generation: u64, config: &SshAccessConfig) {
        let mut update = grants.begin(generation, Some(config)).await.unwrap();
        update.commit().unwrap();
    }

    #[tokio::test]
    async fn only_an_absent_deadline_is_permanent() {
        let grants = Grants::default();
        let mut config = open(1, None);
        install(&grants, 1, &config).await;
        grants.admit().unwrap();
        for (seconds, nanos) in [
            (253_402_300_800, 0),
            (253_402_300_799, -1),
            (2_000_000_000, 1_000_000_000),
            (0, 0),
        ] {
            config.expires_at = Some(prost_types::Timestamp { seconds, nanos });
            assert!(
                grants
                    .begin(2, Some(&config))
                    .await
                    .unwrap()
                    .refused()
                    .is_some()
            );
            assert!(grants.admit().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn continuous_renewal_survives_but_an_expired_or_replaced_lease_never_revives() {
        let grants = Grants::default();
        assert!(grants.admit().is_err());
        install(&grants, 1, &open(1, Some(5))).await;
        let original = grants.admit().unwrap();
        install(&grants, 2, &open(1, Some(10))).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(6), original.clone().cancelled())
                .await
                .is_err()
        );
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(grants.admit().is_err());
        install(&grants, 3, &open(1, Some(10))).await;
        tokio::time::timeout(Duration::from_millis(1), original.cancelled())
            .await
            .unwrap();
        let reopened = grants.admit().unwrap();
        install(&grants, 5, &open(1, Some(10))).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(1), reopened.clone().cancelled())
                .await
                .is_err()
        );
        assert!(grants.begin(4, None).await.is_err());
        drop(grants.begin(6, None).await.unwrap());
        assert!(grants.admit().is_err());
        install(&grants, 7, &open(1, Some(10))).await;
        tokio::time::timeout(Duration::from_millis(1), reopened.cancelled())
            .await
            .unwrap();
        let active = grants.admit().unwrap();
        tokio::time::timeout(Duration::from_secs(11), active.cancelled())
            .await
            .unwrap();
        assert!(grants.admit().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn opening_a_connection_ends_with_the_window_the_host_or_the_limit() {
        const LIMIT: Duration = Duration::from_secs(10);
        for (window, stop, code) in [
            (5, false, tonic::Code::FailedPrecondition),
            (60, true, tonic::Code::Unavailable),
            (60, false, tonic::Code::DeadlineExceeded),
        ] {
            let grants = Grants::default();
            install(&grants, 1, &open(1, Some(window))).await;
            let lease = grants.admit().unwrap();
            let shutdown = tokio_util::sync::CancellationToken::new();
            if stop {
                shutdown.cancel();
            }
            let unanswered = std::future::pending::<Result<(), Status>>();
            let error = lease
                .while_open(&shutdown, LIMIT, unanswered)
                .await
                .unwrap_err();
            assert_eq!(error.code(), code);
        }
    }
}
