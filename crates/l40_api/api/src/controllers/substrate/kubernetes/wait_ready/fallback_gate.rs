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
}

pub(in crate::controllers::substrate::kubernetes) struct ReadinessFallbackPermit {
    _permit: OwnedSemaphorePermit,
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
        }
    }

    pub(in crate::controllers::substrate::kubernetes) async fn acquire_until(
        &self,
        deadline: Instant,
    ) -> Option<ReadinessFallbackPermit> {
        if Instant::now() >= deadline {
            return None;
        }
        let fut = self.in_flight.clone().acquire_owned();
        let permit = tokio::time::timeout_at(deadline, fut).await.ok()?.ok()?;
        let mut last = tokio::time::timeout_at(deadline, self.last_dispatched_at.lock())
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
        (now < deadline).then(|| {
            *last = Some(now);
            ReadinessFallbackPermit { _permit: permit }
        })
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
