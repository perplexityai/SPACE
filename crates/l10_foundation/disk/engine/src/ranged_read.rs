//! One read of a file that is far away, as several ranges at a time.
//!
//! A source that is far away, for example an object store, answers each call after a round
//! trip, and one call for a long read moves its bytes over one connection. This module splits
//! one read at the multiples of a set range size and reads the ranges with a set count of them
//! in flight. Each range goes straight into its part of the buffer of the caller.
//!
//! The module reads only the bytes that the caller asked for and keeps none of them: it has
//! no buffer of its own and reads nothing ahead. It holds no client of any store. The read
//! takes a [`RangeSource`], a trait with two methods, and the side that owns a store
//! implements it. Nothing in this repository calls the module yet.
//!
//! The parts:
//!
//! - [`RangedReadSettings`]: the size of a range and the count of ranges in flight, with
//!   bounds.
//! - [`RangePlan`]: the ranges of one read. The read is cut at the end of the file and split
//!   at the multiples of the range size.
//! - [`RangePlan::read`]: reads the ranges of a plan into one buffer.
//! - [`read_at`]: asks the source for its size, makes the plan and reads it.

use async_trait::async_trait;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::sync::atomic::{AtomicBool, Ordering};

/// The error that a [`RangeSource`] gives.
pub type SourceError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// A file that reads one range for each call, for example one object of an object store.
///
/// Calls for different ranges run at the same time. A source that retries does so inside
/// the call; the ranged read does not call again for a range that failed.
#[async_trait]
pub trait RangeSource: Send + Sync {
    /// The size of the file in bytes.
    ///
    /// [`read_at`] asks for it once for each read, so a source that pays a round trip for
    /// its size keeps it.
    async fn size(&self) -> Result<u64, SourceError>;

    /// Reads `dst.len()` bytes at `offset` into `dst` and returns the count of bytes read.
    ///
    /// The ranged read takes any count other than `dst.len()` as an error.
    async fn read_range(&self, offset: u64, dst: &mut [u8]) -> Result<usize, SourceError>;
}

/// An error of a ranged read.
#[derive(Debug, thiserror::Error)]
pub enum RangedReadError {
    /// The size of a range is not a power of two inside the bounds.
    #[error(
        "the range size of {range_bytes} bytes is not a power of two from {min} to {max}",
        min = RangedReadSettings::MIN_RANGE_BYTES,
        max = RangedReadSettings::MAX_RANGE_BYTES
    )]
    RangeBytes {
        /// The size that was refused.
        range_bytes: u64,
    },
    /// The count of ranges in flight is outside the bounds.
    #[error(
        "the count of {parallel} ranges in flight is not from 1 to {max}",
        max = RangedReadSettings::MAX_PARALLEL
    )]
    Parallel {
        /// The count that was refused.
        parallel: usize,
    },
    /// The ranges in flight together hold more bytes than the limit.
    #[error(
        "{parallel} ranges of {range_bytes} bytes in flight are above the limit of {max} bytes",
        max = RangedReadSettings::MAX_IN_FLIGHT_BYTES
    )]
    InFlightBytes {
        /// The size of a range.
        range_bytes: u64,
        /// The count of ranges in flight.
        parallel: usize,
    },
    /// One read holds more bytes than the limit of a plan.
    #[error(
        "a plan of {plan_bytes} bytes is above the limit of {max} bytes",
        max = RangePlan::MAX_PLAN_BYTES
    )]
    PlanBytes {
        /// The bytes that the plan would hold.
        plan_bytes: u64,
    },
    /// The buffer of a read does not have the length of the plan.
    #[error("a buffer of {buffer_len} bytes cannot take a plan of {plan_len} bytes")]
    BufferLength {
        /// The length of the buffer.
        buffer_len: usize,
        /// The length of the plan.
        plan_len: usize,
    },
    /// The source gave a count of bytes that is not the length of the range.
    #[error("the source gave {got} bytes for the range of {want} bytes at offset {offset}")]
    RangeLength {
        /// The offset of the range.
        offset: u64,
        /// The length of the range.
        want: usize,
        /// The count that the source gave.
        got: usize,
    },
    /// The source failed to give its size.
    #[error("the source failed to give its size")]
    Size {
        /// The error of the source.
        #[source]
        source: SourceError,
    },
    /// The source failed for one range.
    #[error("the source failed for the range of {len} bytes at offset {offset}")]
    Source {
        /// The offset of the range.
        offset: u64,
        /// The length of the range.
        len: usize,
        /// The error of the source.
        #[source]
        source: SourceError,
    },
}

/// The size of a range and the count of ranges in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangedReadSettings {
    range_bytes: u64,
    range_len: usize,
    parallel: usize,
}

impl RangedReadSettings {
    /// The smallest size of a range: 256 KiB.
    pub const MIN_RANGE_BYTES: u64 = 256 * 1024;
    /// The largest size of a range: 64 MiB.
    pub const MAX_RANGE_BYTES: u64 = 64 * 1024 * 1024;
    /// The largest count of ranges in flight.
    pub const MAX_PARALLEL: usize = 64;
    /// The most bytes that the ranges in flight hold together: 256 MiB.
    pub const MAX_IN_FLIGHT_BYTES: u64 = 256 * 1024 * 1024;
    /// The size of a range of [`RangedReadSettings::default`]: 4 MiB.
    pub const DEFAULT_RANGE_BYTES: u64 = 4 * 1024 * 1024;
    /// The count of ranges in flight of [`RangedReadSettings::default`].
    pub const DEFAULT_PARALLEL: usize = 8;

    /// Settings with ranges of `range_bytes` bytes and at most `parallel` ranges in flight.
    ///
    /// `range_bytes` is a power of two from [`Self::MIN_RANGE_BYTES`] to
    /// [`Self::MAX_RANGE_BYTES`]. `parallel` is from 1 to [`Self::MAX_PARALLEL`].
    /// `range_bytes` times `parallel` is at most [`Self::MAX_IN_FLIGHT_BYTES`].
    ///
    /// # Errors
    ///
    /// [`RangedReadError::RangeBytes`], [`RangedReadError::Parallel`] or
    /// [`RangedReadError::InFlightBytes`] for a value outside these bounds.
    pub fn new(range_bytes: u64, parallel: usize) -> Result<Self, RangedReadError> {
        let in_bounds = range_bytes.is_power_of_two()
            && (Self::MIN_RANGE_BYTES..=Self::MAX_RANGE_BYTES).contains(&range_bytes);
        let Some(range_len) = usize::try_from(range_bytes).ok().filter(|_| in_bounds) else {
            return Err(RangedReadError::RangeBytes { range_bytes });
        };
        if !(1..=Self::MAX_PARALLEL).contains(&parallel) {
            return Err(RangedReadError::Parallel { parallel });
        }
        let in_flight_bytes = u64::try_from(parallel)
            .ok()
            .and_then(|parallel| range_bytes.checked_mul(parallel));
        if in_flight_bytes.is_none_or(|bytes| bytes > Self::MAX_IN_FLIGHT_BYTES) {
            return Err(RangedReadError::InFlightBytes {
                range_bytes,
                parallel,
            });
        }
        Ok(Self {
            range_bytes,
            range_len,
            parallel,
        })
    }

    /// The size of a range in bytes.
    #[must_use]
    pub fn range_bytes(&self) -> u64 {
        self.range_bytes
    }

    /// The most ranges in flight.
    #[must_use]
    pub fn parallel(&self) -> usize {
        self.parallel
    }
}

impl Default for RangedReadSettings {
    /// Ranges of [`Self::DEFAULT_RANGE_BYTES`] bytes, [`Self::DEFAULT_PARALLEL`] in flight.
    /// These two values are a first setting. No measurement stands behind them.
    fn default() -> Self {
        Self {
            range_bytes: Self::DEFAULT_RANGE_BYTES,
            range_len: 4 * 1024 * 1024,
            parallel: Self::DEFAULT_PARALLEL,
        }
    }
}

/// One range of a plan: `len` bytes of the file at `offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    /// The offset of the first byte in the file.
    pub offset: u64,
    /// The count of bytes.
    pub len: usize,
}

/// The ranges of one read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangePlan {
    offset: u64,
    len: usize,
    head_len: usize,
    range_len: usize,
    parallel: usize,
    ranges: Vec<ByteRange>,
}

impl RangePlan {
    /// The most bytes that one plan holds: 1 GiB.
    pub const MAX_PLAN_BYTES: u64 = 1024 * 1024 * 1024;

    /// The plan for the read of `len` bytes at `offset` in a file of `size` bytes.
    ///
    /// The read is cut at the end of the file and then split at each multiple of the range
    /// size. The plan holds the bytes of the read and no other byte: the first range starts
    /// at `offset`, each later range starts at a multiple of the range size, and the last
    /// range ends where the read ends. The plan is empty when `len` is 0 or `offset` is at or
    /// past the end of the file.
    ///
    /// # Errors
    ///
    /// [`RangedReadError::PlanBytes`] when the plan would hold more than
    /// [`Self::MAX_PLAN_BYTES`].
    pub fn new(
        settings: RangedReadSettings,
        offset: u64,
        len: u64,
        size: u64,
    ) -> Result<Self, RangedReadError> {
        let range_bytes = settings.range_bytes;
        let plan_bytes = offset.saturating_add(len).min(size).saturating_sub(offset);
        let in_bounds = plan_bytes <= Self::MAX_PLAN_BYTES;
        let Some(plan_len) = usize::try_from(plan_bytes).ok().filter(|_| in_bounds) else {
            return Err(RangedReadError::PlanBytes { plan_bytes });
        };
        // The first range ends at the next multiple of the range size, or with the read.
        let to_multiple = range_bytes - offset % range_bytes;
        let head_len = usize::try_from(to_multiple).map_or(plan_len, |len| len.min(plan_len));
        let mut ranges =
            Vec::with_capacity(plan_len.div_ceil(settings.range_len).saturating_add(1));
        let mut at = offset;
        let mut step = to_multiple;
        let mut len = head_len;
        let mut left = plan_len;
        while left > 0 {
            ranges.push(ByteRange { offset: at, len });
            left -= len;
            at = at.saturating_add(step);
            step = range_bytes;
            len = left.min(settings.range_len);
        }
        Ok(Self {
            offset,
            len: plan_len,
            head_len,
            range_len: settings.range_len,
            parallel: settings.parallel,
            ranges,
        })
    }

    /// The offset of the first byte of the plan in the file, which is the offset of the read.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// The count of bytes of the plan, which is the length of the buffer of [`Self::read`].
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// True when the plan has no range.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// The ranges of the plan, in the order of their offsets, with no gap between them.
    #[must_use]
    pub fn ranges(&self) -> &[ByteRange] {
        &self.ranges
    }

    /// Reads the ranges of the plan from `source` into `dst`.
    ///
    /// `dst` has the length [`Self::len`], and its first byte is the byte at [`Self::offset`]
    /// of the file. Each range is one call of the source, and the call writes straight into
    /// the part of `dst` that belongs to the range. At most the count of the settings is in
    /// flight; when one call ends, the next range starts.
    ///
    /// When a call fails or gives a wrong count, no further call of the source starts: not
    /// for the next range, and not for a range that was in line and whose call had not begun.
    /// The read waits for the calls that had begun, so none is cut off in the middle, and
    /// then returns the first error that it saw. `dst` then holds a mix of old and new bytes,
    /// as it does when the caller drops the read before it ends.
    ///
    /// The read has no time limit: it waits as long as the calls of the source do. A source
    /// that needs a limit for one range sets it inside [`RangeSource::read_range`], and a
    /// caller that needs one for the whole read sets it around this call.
    ///
    /// # Errors
    ///
    /// [`RangedReadError::BufferLength`], before any call, when `dst` has another length than
    /// the plan. [`RangedReadError::Source`] when the source failed for a range.
    /// [`RangedReadError::RangeLength`] when the source gave another count than the length of
    /// a range.
    pub async fn read<S>(&self, source: &S, dst: &mut [u8]) -> Result<(), RangedReadError>
    where
        S: RangeSource + ?Sized,
    {
        if dst.len() != self.len {
            return Err(RangedReadError::BufferLength {
                buffer_len: dst.len(),
                plan_len: self.len,
            });
        }
        // After the first range, every range but the last has the length `range_len`, so the
        // first part and the chunks of the rest are the parts of the ranges, in their order.
        let (head, rest) = dst.split_at_mut(self.head_len);
        let parts = std::iter::once(head).chain(rest.chunks_mut(self.range_len));
        let mut parts = self.ranges.iter().zip(parts);
        // Set by the call that fails, at the moment it fails. The loop sees an error only when
        // it takes the result, and by then a range that was pushed earlier could have begun.
        // It stands before `in_flight`, whose calls borrow it, so it is dropped after them.
        let failed = AtomicBool::new(false);
        let mut in_flight = FuturesUnordered::new();
        let mut first_error = None;
        loop {
            while !failed.load(Ordering::Relaxed) && in_flight.len() < self.parallel {
                let Some((range, part)) = parts.next() else {
                    break;
                };
                in_flight.push(read_one(source, *range, part, &failed));
            }
            match in_flight.next().await {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                None => break,
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Reads the bytes of `source` at `offset` into `dst` and returns the count of bytes read.
///
/// The count is the length of `dst`, or less when the file ends before the end of `dst`; it
/// is 0 when `offset` is at or past the end of the file. The bytes of `dst` after the count
/// stay as they were. The read asks the source for its size, makes the [`RangePlan`] and
/// reads it with [`RangePlan::read`].
///
/// # Errors
///
/// [`RangedReadError::Size`] when the source failed to give its size.
/// [`RangedReadError::PlanBytes`] when the read holds more than
/// [`RangePlan::MAX_PLAN_BYTES`]. The errors of [`RangePlan::read`] for a range.
pub async fn read_at<S>(
    source: &S,
    settings: RangedReadSettings,
    offset: u64,
    dst: &mut [u8],
) -> Result<usize, RangedReadError>
where
    S: RangeSource + ?Sized,
{
    let size = match source.size().await {
        Ok(size) => size,
        Err(error) => return Err(RangedReadError::Size { source: error }),
    };
    let len = u64::try_from(dst.len()).unwrap_or(u64::MAX);
    let plan = RangePlan::new(settings, offset, len, size)?;
    let (dst, _) = dst.split_at_mut(plan.len());
    plan.read(source, dst).await?;
    Ok(plan.len())
}

/// Reads one range into its part of the buffer.
///
/// `failed` is the mark that a call of the same read failed. A range whose turn comes after
/// the mark is set makes no call and returns `Ok`; the read returns the error of the call
/// that set the mark. A call that fails or gives a wrong count sets the mark before it
/// returns.
async fn read_one<S>(
    source: &S,
    range: ByteRange,
    part: &mut [u8],
    failed: &AtomicBool,
) -> Result<(), RangedReadError>
where
    S: RangeSource + ?Sized,
{
    if failed.load(Ordering::Relaxed) {
        return Ok(());
    }
    let ByteRange { offset, len } = range;
    let result = match source.read_range(offset, part).await {
        Ok(got) if got == len => Ok(()),
        Ok(got) => Err(RangedReadError::RangeLength {
            offset,
            want: len,
            got,
        }),
        Err(error) => Err(RangedReadError::Source {
            offset,
            len,
            source: error,
        }),
    };
    if result.is_err() {
        failed.store(true, Ordering::Relaxed);
    }
    result
}

#[cfg(test)]
mod tests;
