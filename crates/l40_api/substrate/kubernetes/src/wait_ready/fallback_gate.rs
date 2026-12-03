use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Max concurrent readiness fallback `GET /pods/{name}` reads per replica.
pub(in crate::controllers::substrate::kubernetes) const READINESS_FALLBACK_MAX_IN_FLIGHT: usize = 4;

/// Minimum spacing between readiness fallback admissions (`<= 10 req/s/replica`).
pub(in crate::controllers::substrate::kubernetes) const READINESS_FALLBACK_MIN_SPACING: Duration =
    Duration::from_millis(100);

#[derive(Clone)]
pub(in crate::controllers::substrate::kubernetes) struct ReadinessFallbackGate {
    in_flight: Arc<Semaphore>,
    min_spacing: Duration,
    last_dispatched_at: Arc<Mutex<Option<Instant>>>,
    #[cfg(test)]
    queued: tokio::sync::watch::Sender<usize>,
    #[cfg(test)]
    pacing: tokio::sync::watch::Sender<usize>,
}

pub(in crate::controllers::substrate::kubernetes) struct ReadinessFallbackPermit {
    _permit: OwnedSemaphorePermit,
}

pub(in crate::controllers::substrate::kubernetes) struct PacedSlot<'a> {
    last: tokio::sync::MutexGuard<'a, Option<Instant>>,
    now: Instant,
}

impl PacedSlot<'_> {
    pub(in crate::controllers::substrate::kubernetes) fn now(&self) -> Instant {
        self.now
    }

    pub(in crate::controllers::substrate::kubernetes) fn commit(mut self) -> Instant {
        *self.last = Some(self.now);
        self.now
    }
}

#[cfg(test)]
struct QueuedGuard<'a>(&'a tokio::sync::watch::Sender<usize>);

#[cfg(test)]
impl Drop for QueuedGuard<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl ReadinessFallbackGate {
    pub(in crate::controllers::substrate::kubernetes) fn new(
        max_in_flight: usize,
        min_spacing: Duration,
    ) -> Self {
        Self {
            in_flight: Arc::new(Semaphore::new(max_in_flight.max(1))),
            min_spacing,
            last_dispatched_at: Arc::new(Mutex::new(None)),
            #[cfg(test)]
            queued: tokio::sync::watch::channel(0).0,
            #[cfg(test)]
            pacing: tokio::sync::watch::channel(0).0,
        }
    }

    #[cfg(test)]
    pub(in crate::controllers::substrate::kubernetes) async fn wait_queued(&self, want: bool) {
        let _ = self.queued.subscribe().wait_for(|&n| (n > 0) == want).await;
    }

    #[cfg(test)]
    pub(in crate::controllers::substrate::kubernetes) async fn wait_pacing(&self, want: bool) {
        let _ = self.pacing.subscribe().wait_for(|&n| (n > 0) == want).await;
    }

    #[cfg(test)]
    pub(in crate::controllers::substrate::kubernetes) fn available_permits(&self) -> usize {
        self.in_flight.available_permits()
    }

    #[cfg(test)]
    pub(in crate::controllers::substrate::kubernetes) async fn hold_pacing(
        &self,
    ) -> tokio::sync::OwnedMutexGuard<Option<Instant>> {
        self.last_dispatched_at.clone().lock_owned().await
    }

    pub(in crate::controllers::substrate::kubernetes) async fn acquire_until(
        &self,
        deadline: Instant,
    ) -> Option<ReadinessFallbackPermit> {
        if Instant::now() >= deadline {
            return None;
        }
        #[cfg(test)]
        let _queued = {
            self.queued.send_modify(|n| *n += 1);
            QueuedGuard(&self.queued)
        };
        let fut = self.in_flight.clone().acquire_owned();
        let permit = tokio::time::timeout_at(deadline, fut).await.ok()?.ok()?;
        (Instant::now() < deadline).then_some(ReadinessFallbackPermit { _permit: permit })
    }

    pub(in crate::controllers::substrate::kubernetes) async fn pace_until(
        &self,
        deadline: Instant,
    ) -> Option<PacedSlot<'_>> {
        #[cfg(test)]
        let _pacing = {
            self.pacing.send_modify(|n| *n += 1);
            QueuedGuard(&self.pacing)
        };
        let last = tokio::time::timeout_at(deadline, self.last_dispatched_at.lock())
            .await
            .ok()?;
        if let Some(prev) = *last {
            let earliest = prev + self.min_spacing;
            if earliest >= deadline {
                return None;
            }
            tokio::time::sleep_until(earliest).await;
        }
        let now = Instant::now();
        (now < deadline).then_some(PacedSlot { last, now })
    }
}

impl Default for ReadinessFallbackGate {
    fn default() -> Self {
        Self::new(
            READINESS_FALLBACK_MAX_IN_FLIGHT,
            READINESS_FALLBACK_MIN_SPACING,
        )
    }
}
