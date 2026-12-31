//! How hard the helper works the disk: the reads it has out at once, and a cap
//! on the bytes a second that it reads and writes in the layer files.

#[cfg(test)]
mod tests;

use std::ffi::OsString;
use std::num::{NonZeroU64, NonZeroUsize};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// The variable with the reads that a build and a compare each have out at
/// once, from 1 to [`MOST_READS_IN_FLIGHT`].
pub const READS_IN_FLIGHT_VAR: &str = "PPLX_MERGE_HELPER_READS_IN_FLIGHT";
/// The variable with the cap in MiB a second. 0 is no cap.
pub const MIB_PER_SECOND_VAR: &str = "PPLX_MERGE_HELPER_MIB_PER_SECOND";
/// The most reads in flight that the settings take, and those of a [`Pace`]
/// that names none.
pub const MOST_READS_IN_FLIGHT: usize = 8;

/// A setting of a [`Pace`] that was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PaceError {
    #[error("{READS_IN_FLIGHT_VAR} is {found:?}, not a number from 1 to {MOST_READS_IN_FLIGHT}")]
    ReadsInFlight { found: String },
    #[error("{MIB_PER_SECOND_VAR} is {found:?}, not a number of MiB a second")]
    MibPerSecond { found: String },
}

/// The settings of a helper for its use of the disk. The default is 8 reads in
/// flight and no cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pace {
    reads_in_flight: NonZeroUsize,
    mib_per_second: Option<NonZeroU64>,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            reads_in_flight: NonZeroUsize::new(MOST_READS_IN_FLIGHT).unwrap_or(NonZeroUsize::MIN),
            mib_per_second: None,
        }
    }
}

impl Pace {
    /// `reads_in_flight` from 1 to [`MOST_READS_IN_FLIGHT`], and a cap of
    /// `mib_per_second`, where 0 is no cap.
    ///
    /// # Errors
    ///
    /// [`PaceError::ReadsInFlight`] for another number of reads.
    pub fn new(reads_in_flight: usize, mib_per_second: u64) -> Result<Self, PaceError> {
        let reads = NonZeroUsize::new(reads_in_flight)
            .filter(|reads| reads.get() <= MOST_READS_IN_FLIGHT)
            .ok_or_else(|| PaceError::ReadsInFlight {
                found: reads_in_flight.to_string(),
            })?;
        Ok(Self {
            reads_in_flight: reads,
            mib_per_second: NonZeroU64::new(mib_per_second),
        })
    }

    /// The settings that `var` gives for [`READS_IN_FLIGHT_VAR`] and
    /// [`MIB_PER_SECOND_VAR`]. A variable that is not set keeps the default.
    ///
    /// # Errors
    ///
    /// [`PaceError`] names the variable whose value is refused.
    pub fn from_vars(var: impl Fn(&str) -> Option<OsString>) -> Result<Self, PaceError> {
        let text = |name: &str| var(name).map(|value| value.to_string_lossy().into_owned());
        let reads = match text(READS_IN_FLIGHT_VAR) {
            None => MOST_READS_IN_FLIGHT,
            Some(found) => found
                .parse()
                .ok()
                .filter(|reads| (1..=MOST_READS_IN_FLIGHT).contains(reads))
                .ok_or(PaceError::ReadsInFlight { found })?,
        };
        let mib = match text(MIB_PER_SECOND_VAR) {
            None => 0,
            Some(found) => found
                .parse()
                .map_err(|_| PaceError::MibPerSecond { found })?,
        };
        Self::new(reads, mib)
    }

    /// [`Pace::from_vars`] of the environment of this process. The helper
    /// process reads its settings with it.
    ///
    /// # Errors
    ///
    /// As [`Pace::from_vars`].
    pub fn from_env() -> Result<Self, PaceError> {
        Self::from_vars(|name| std::env::var_os(name))
    }

    /// The two variables that give these settings.
    pub fn vars(&self) -> [(&'static str, String); 2] {
        [
            (READS_IN_FLIGHT_VAR, self.reads_in_flight.to_string()),
            (
                MIB_PER_SECOND_VAR,
                self.mib_per_second.map_or(0, NonZeroU64::get).to_string(),
            ),
        ]
    }

    /// The cap, if there is one.
    pub fn mib_per_second(&self) -> Option<NonZeroU64> {
        self.mib_per_second
    }

    pub(crate) fn reads_in_flight(&self) -> NonZeroUsize {
        self.reads_in_flight
    }

    pub(crate) fn bytes_per_second(&self) -> Option<NonZeroU64> {
        self.mib_per_second
            .map(|mib| mib.saturating_mul(NonZeroU64::MIN.saturating_add((1 << 20) - 1)))
    }
}

/// Gives each read and write its turn, so that their bytes stay at or under a
/// number a second. It holds no credit: time in which nothing was read or
/// written does not let a later call go sooner.
pub(crate) struct Pacer {
    bytes_per_sec: NonZeroU64,
    /// From when the next call may start.
    next: Mutex<Option<Instant>>,
    /// The bytes that calls waited for, on any thread.
    #[cfg(test)]
    charged: AtomicU64,
}

impl Pacer {
    pub(crate) fn new(bytes_per_sec: NonZeroU64) -> Self {
        Self {
            bytes_per_sec,
            next: Mutex::new(None),
            #[cfg(test)]
            charged: AtomicU64::new(0),
        }
    }

    /// Blocks the thread until a call of `bytes` may start.
    pub(crate) fn wait(&self, bytes: usize) {
        #[cfg(test)]
        self.charged.fetch_add(bytes as u64, Ordering::SeqCst);
        let wait = self.turn(Instant::now(), bytes);
        if !wait.is_zero() {
            thread::sleep(wait);
        }
    }

    /// The bytes charged since the last call of this.
    #[cfg(test)]
    pub(crate) fn take_charged(&self) -> u64 {
        self.charged.swap(0, Ordering::SeqCst)
    }

    /// How long a call of `bytes` that asks at `now` has to wait.
    fn turn(&self, now: Instant, bytes: usize) -> Duration {
        let nanos = (bytes as u128 * 1_000_000_000) / u128::from(self.bytes_per_sec.get());
        let cost = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        let start = next.map_or(now, |next| next.max(now));
        *next = Some(start.checked_add(cost).unwrap_or(start));
        start.duration_since(now)
    }
}
