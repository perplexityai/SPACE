//! Tests of the ranged read against a stand-in source in memory.
//!
//! The data of the stand-in is not zeros: each byte comes from its offset and a seed, so a
//! range in the wrong place, two ranges that changed places, a short range and a hole of zeros
//! all fail a compare with the data. The stand-in records each call, counts the calls in
//! flight and lets each call take a set time on a clock that only the test moves, so the
//! tests of time and of the count in flight do not depend on the speed of the machine.

use super::{RangePlan, RangeSource, RangedReadError, RangedReadSettings, SourceError, read_at};
use async_trait::async_trait;
use std::collections::HashSet;
use std::error::Error;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
/// The smallest range, which most tests use to keep their data small.
const R: u64 = RangedReadSettings::MIN_RANGE_BYTES;
const R_LEN: usize = 256 * 1024;
const SEED: u64 = 0x5EED_0FDA_7A5E_ED01;

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn settings(range_bytes: u64, parallel: usize) -> RangedReadSettings {
    RangedReadSettings::new(range_bytes, parallel).unwrap()
}

fn plan(settings: RangedReadSettings, offset: u64, len: u64, size: u64) -> RangePlan {
    RangePlan::new(settings, offset, len, size).unwrap()
}

/// The pairs `(offset, len)` of the ranges of a plan.
fn pairs(plan: &RangePlan) -> Vec<(u64, usize)> {
    plan.ranges()
        .iter()
        .map(|range| (range.offset, range.len))
        .collect()
}

fn index(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap()
}

/// Fails when `got` is not `want`. It names the lengths and the first byte that differs, and
/// does not print the buffers: one of them can hold megabytes.
#[track_caller]
fn assert_bytes(got: &[u8], want: &[u8]) {
    assert_eq!(got.len(), want.len(), "the lengths differ");
    let first = got.iter().zip(want).position(|(got, want)| got != want);
    assert!(
        first.is_none(),
        "the bytes differ first at {first:?} of {}",
        got.len()
    );
}

// ---------------------------------------------------------------------------------------
// The data
// ---------------------------------------------------------------------------------------

/// One step of the SplitMix64 generator for the word `word` of the stream of `seed`.
fn mix(seed: u64, word: u64) -> u64 {
    let mut z = seed.wrapping_add(word.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// `len` bytes that are not zeros: the eight bytes at each multiple of 8 come from that
/// offset and the seed.
fn data(len: usize, seed: u64) -> Vec<u8> {
    (0_u64..)
        .flat_map(|word| mix(seed, word).to_le_bytes())
        .take(len)
        .collect()
}

// ---------------------------------------------------------------------------------------
// A clock that only the test moves
// ---------------------------------------------------------------------------------------

#[derive(Default)]
struct ClockState {
    now: u64,
    sleepers: Vec<(u64, Waker)>,
}

/// A clock in ticks. It moves only in [`Clock::advance`].
#[derive(Default)]
struct Clock {
    state: Mutex<ClockState>,
}

impl Clock {
    fn now(&self) -> u64 {
        locked(&self.state).now
    }

    fn sleep(self: &Arc<Self>, ticks: u64) -> Sleep {
        Sleep {
            clock: Arc::clone(self),
            deadline: self.now() + ticks,
        }
    }

    /// Moves the clock to the earliest deadline and wakes the sleepers of that deadline.
    /// False when nothing sleeps.
    fn advance(&self) -> bool {
        let due: Vec<Waker> = {
            let mut state = locked(&self.state);
            let Some(next) = state.sleepers.iter().map(|(deadline, _)| *deadline).min() else {
                return false;
            };
            state.now = state.now.max(next);
            let (due, later) = std::mem::take(&mut state.sleepers)
                .into_iter()
                .partition(|(deadline, _)| *deadline <= next);
            state.sleepers = later;
            due.into_iter().map(|(_, waker)| waker).collect()
        };
        for waker in due {
            waker.wake();
        }
        true
    }
}

struct Sleep {
    clock: Arc<Clock>,
    deadline: u64,
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = locked(&self.clock.state);
        if state.now >= self.deadline {
            return Poll::Ready(());
        }
        state.sleepers.push((self.deadline, cx.waker().clone()));
        Poll::Pending
    }
}

/// Runs `future` to its end on this thread. When the future waits, the clock moves to the
/// next deadline.
fn run<F: Future>(clock: &Clock, future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    let mut idle_polls = 0;
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        if clock.advance() {
            idle_polls = 0;
        } else {
            // The future gave the thread up with no call asleep; it goes on at the next poll.
            idle_polls += 1;
            assert!(idle_polls < 1000, "the read waits and no call sleeps");
        }
    }
}

// ---------------------------------------------------------------------------------------
// The stand-in source
// ---------------------------------------------------------------------------------------

/// What the stand-in does with the call for the range at one offset.
#[derive(Clone, Copy)]
enum Fault {
    /// The call fails.
    Fail,
    /// The call gives this count of bytes in place of the length of the range.
    Count(usize),
    /// The call gives the bytes of the range at this other offset.
    BytesOf(u64),
    /// The call writes nothing and reports the whole length.
    Nothing,
}

/// What the stand-in answers when it is asked for its size.
#[derive(Clone, Copy)]
enum SizeAnswer {
    /// The length of its data.
    Real,
    /// This size, which is not the length of its data.
    Reports(u64),
    /// An error.
    Fail,
}

/// One call of the stand-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Call {
    offset: u64,
    len: usize,
    /// The tick at which the call began.
    start: u64,
    /// The tick at which the call ended; `None` when it did not end.
    end: Option<u64>,
}

#[derive(Default)]
struct Calls {
    list: Vec<Call>,
    size_calls: usize,
    in_flight: usize,
    peak: usize,
}

/// A source in memory. A call takes `ticks(offset)` ticks of the clock.
struct StandIn {
    data: Vec<u8>,
    clock: Arc<Clock>,
    ticks: Box<dyn Fn(u64) -> u64 + Send + Sync>,
    faults: Vec<(u64, Fault)>,
    size_answer: SizeAnswer,
    calls: Mutex<Calls>,
}

impl StandIn {
    /// A stand-in with `len` bytes of data, each call of which takes `ticks` ticks.
    fn new(len: usize, ticks: u64) -> Self {
        Self::with_ticks(len, move |_| ticks)
    }

    fn with_ticks(len: usize, ticks: impl Fn(u64) -> u64 + Send + Sync + 'static) -> Self {
        Self {
            data: data(len, SEED),
            clock: Arc::new(Clock::default()),
            ticks: Box::new(ticks),
            faults: Vec::new(),
            size_answer: SizeAnswer::Real,
            calls: Mutex::new(Calls::default()),
        }
    }

    fn fault(mut self, offset: u64, fault: Fault) -> Self {
        self.faults.push((offset, fault));
        self
    }

    fn answers_size(mut self, size_answer: SizeAnswer) -> Self {
        self.size_answer = size_answer;
        self
    }

    /// The length of the data.
    fn file_size(&self) -> u64 {
        u64::try_from(self.data.len()).unwrap()
    }

    /// The count of the calls for the size.
    fn size_calls(&self) -> usize {
        locked(&self.calls).size_calls
    }

    fn calls(&self) -> Vec<Call> {
        locked(&self.calls).list.clone()
    }

    /// The pairs `(offset, len)` of the calls, in the order in which they began.
    fn call_pairs(&self) -> Vec<(u64, usize)> {
        self.calls()
            .iter()
            .map(|call| (call.offset, call.len))
            .collect()
    }

    fn in_flight(&self) -> usize {
        locked(&self.calls).in_flight
    }

    fn peak(&self) -> usize {
        locked(&self.calls).peak
    }

    /// The bytes of the data from `offset`, at most `len` of them.
    fn bytes(&self, offset: u64, len: usize) -> &[u8] {
        let start = index(offset).min(self.data.len());
        let end = start.saturating_add(len).min(self.data.len());
        &self.data[start..end]
    }

    /// Runs the read of `plan` into a new buffer of 0xEE bytes and returns the result with
    /// the buffer.
    fn read(&self, plan: &RangePlan) -> (Result<(), RangedReadError>, Vec<u8>) {
        let mut dst = vec![0xEE_u8; plan.len()];
        let result = run(&self.clock, plan.read(self, &mut dst));
        (result, dst)
    }

    /// Runs [`read_at`] at `offset` into a new buffer of `len` bytes 0xEE and returns the
    /// result with the buffer.
    fn read_at(
        &self,
        settings: RangedReadSettings,
        offset: u64,
        len: usize,
    ) -> (Result<usize, RangedReadError>, Vec<u8>) {
        let mut dst = vec![0xEE_u8; len];
        let result = run(&self.clock, read_at(self, settings, offset, &mut dst));
        (result, dst)
    }
}

#[async_trait]
impl RangeSource for StandIn {
    async fn size(&self) -> Result<u64, SourceError> {
        locked(&self.calls).size_calls += 1;
        match self.size_answer {
            SizeAnswer::Real => Ok(self.file_size()),
            SizeAnswer::Reports(size) => Ok(size),
            SizeAnswer::Fail => Err("the stand-in does not know its size".into()),
        }
    }

    async fn read_range(&self, offset: u64, dst: &mut [u8]) -> Result<usize, SourceError> {
        let call = {
            let mut calls = locked(&self.calls);
            calls.in_flight += 1;
            calls.peak = calls.peak.max(calls.in_flight);
            calls.list.push(Call {
                offset,
                len: dst.len(),
                start: self.clock.now(),
                end: None,
            });
            calls.list.len() - 1
        };
        self.clock.sleep((self.ticks)(offset)).await;
        {
            let mut calls = locked(&self.calls);
            calls.in_flight -= 1;
            calls.list[call].end = Some(self.clock.now());
        }
        let fault = self
            .faults
            .iter()
            .find(|(at, _)| *at == offset)
            .map(|(_, fault)| *fault);
        let from = match fault {
            Some(Fault::Fail) => return Err(format!("the stand-in fails at {offset}").into()),
            Some(Fault::Count(count)) => return Ok(count),
            Some(Fault::Nothing) => return Ok(dst.len()),
            Some(Fault::BytesOf(other)) => other,
            None => offset,
        };
        let bytes = self.bytes(from, dst.len());
        dst[..bytes.len()].copy_from_slice(bytes);
        Ok(bytes.len())
    }
}

// ---------------------------------------------------------------------------------------
// The data of the tests
// ---------------------------------------------------------------------------------------

#[test]
fn the_data_has_no_page_of_zeros_and_no_two_equal_ranges() {
    let data = data(8 * R_LEN, SEED);
    assert_eq!(data.len(), 8 * R_LEN);
    for (page, bytes) in data.chunks(4096).enumerate() {
        assert!(bytes.iter().any(|byte| *byte != 0), "page {page} is zeros");
    }
    let ranges: HashSet<&[u8]> = data.chunks(R_LEN).collect();
    assert_eq!(ranges.len(), 8, "two ranges hold the same bytes");
    assert_ne!(data, self::data(8 * R_LEN, SEED + 1));
}

#[test]
fn the_data_of_a_length_that_is_no_multiple_of_eight_is_a_prefix() {
    let long = data(4099, SEED);
    assert_eq!(long.len(), 4099);
    assert_eq!(data(4096, SEED), long[..4096]);
}

// ---------------------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------------------

#[test]
fn settings_take_each_bound() {
    for (range_bytes, parallel) in [
        (256 * KIB, 1),
        (256 * KIB, 64),
        (64 * MIB, 1),
        (64 * MIB, 4),
        (8 * MIB, 32),
        (4 * MIB, 64),
    ] {
        let settings = RangedReadSettings::new(range_bytes, parallel).unwrap();
        assert_eq!(settings.range_bytes(), range_bytes);
        assert_eq!(settings.parallel(), parallel);
    }
}

#[test]
fn the_default_settings_are_those_that_new_gives_for_the_default_values() {
    let default = RangedReadSettings::default();
    assert_eq!(default.range_bytes(), 4 * MIB);
    assert_eq!(default.parallel(), 8);
    assert_eq!(default, settings(4 * MIB, 8));
    assert_eq!(
        pairs(&plan(default, 1, 5 * MIB, 6 * MIB)),
        [(1, index(4 * MIB) - 1), (4 * MIB, index(MIB) + 1)]
    );
}

#[test]
fn settings_refuse_a_range_size_outside_the_bounds_or_no_power_of_two() {
    for range_bytes in [
        0,
        1,
        4096,
        128 * KIB,
        256 * KIB - 1,
        256 * KIB + 1,
        3 * 256 * KIB,
        64 * MIB - 1,
        64 * MIB + 1,
        128 * MIB,
        1 << 63,
        u64::MAX,
    ] {
        let err = RangedReadSettings::new(range_bytes, 1).unwrap_err();
        assert!(
            matches!(err, RangedReadError::RangeBytes { range_bytes: got } if got == range_bytes),
            "{range_bytes}: {err:?}"
        );
        assert_eq!(
            err.to_string(),
            format!(
                "the range size of {range_bytes} bytes is not a power of two from 262144 to 67108864"
            )
        );
        assert!(err.source().is_none());
    }
}

#[test]
fn settings_refuse_a_count_in_flight_outside_the_bounds() {
    for parallel in [0, 65, usize::MAX] {
        let err = RangedReadSettings::new(256 * KIB, parallel).unwrap_err();
        assert!(
            matches!(err, RangedReadError::Parallel { parallel: got } if got == parallel),
            "{parallel}: {err:?}"
        );
        assert_eq!(
            err.to_string(),
            format!("the count of {parallel} ranges in flight is not from 1 to 64")
        );
    }
}

#[test]
fn settings_refuse_more_bytes_in_flight_than_the_limit() {
    for (range_bytes, parallel) in [(64 * MIB, 5), (8 * MIB, 33), (64 * MIB, 64)] {
        let err = RangedReadSettings::new(range_bytes, parallel).unwrap_err();
        assert!(
            matches!(
                err,
                RangedReadError::InFlightBytes { range_bytes: bytes, parallel: count }
                    if bytes == range_bytes && count == parallel
            ),
            "{range_bytes} x {parallel}: {err:?}"
        );
        assert_eq!(
            err.to_string(),
            format!(
                "{parallel} ranges of {range_bytes} bytes in flight are above the limit of 268435456 bytes"
            )
        );
    }
}

#[test]
fn a_range_size_out_of_bounds_is_refused_before_the_count_in_flight() {
    let err = RangedReadSettings::new(0, 0).unwrap_err();
    assert!(matches!(err, RangedReadError::RangeBytes { .. }), "{err:?}");
}

// ---------------------------------------------------------------------------------------
// The plan
// ---------------------------------------------------------------------------------------

#[test]
fn a_read_inside_one_range_is_one_range_of_its_own_bytes() {
    let plan = plan(settings(R, 4), 5 * R + 4096, 4096, 16 * R);
    assert_eq!(pairs(&plan), [(5 * R + 4096, 4096)]);
    assert_eq!(plan.offset(), 5 * R + 4096);
    assert_eq!(plan.len(), 4096);
    assert!(!plan.is_empty());
}

#[test]
fn a_read_across_ranges_is_split_at_each_multiple_of_the_range_size() {
    // From the last byte of range 2 to the first byte of range 5.
    let plan = plan(settings(R, 4), 3 * R - 1, 2 * R + 2, 16 * R);
    assert_eq!(
        pairs(&plan),
        [(3 * R - 1, 1), (3 * R, R_LEN), (4 * R, R_LEN), (5 * R, 1)]
    );
    assert_eq!(plan.offset(), 3 * R - 1);
    assert_eq!(plan.len(), 2 * R_LEN + 2);
}

#[test]
fn a_read_of_whole_ranges_is_those_ranges() {
    let plan = plan(settings(R, 4), 2 * R, 3 * R, 16 * R);
    assert_eq!(
        pairs(&plan),
        [(2 * R, R_LEN), (3 * R, R_LEN), (4 * R, R_LEN)]
    );
    assert_eq!(plan.len(), 3 * R_LEN);
}

#[test]
fn a_read_that_ends_at_a_multiple_gets_no_empty_range() {
    let to_multiple = plan(settings(R, 4), 2 * R + 7, R - 7, 16 * R);
    assert_eq!(pairs(&to_multiple), [(2 * R + 7, R_LEN - 7)]);
    let last_byte = plan(settings(R, 4), 2 * R - 1, 1, 16 * R);
    assert_eq!(pairs(&last_byte), [(2 * R - 1, 1)]);
}

#[test]
fn a_larger_range_size_gives_fewer_ranges_for_the_same_read() {
    let (offset, len, size) = (R + 5, 8 * R, 64 * R);
    assert_eq!(plan(settings(R, 4), offset, len, size).ranges().len(), 9);
    assert_eq!(
        pairs(&plan(settings(4 * R, 4), offset, len, size)),
        [
            (R + 5, 3 * R_LEN - 5),
            (4 * R, 4 * R_LEN),
            (8 * R, R_LEN + 5)
        ]
    );
    assert_eq!(
        pairs(&plan(settings(16 * R, 4), offset, len, size)),
        [(R + 5, 8 * R_LEN)]
    );
}

#[test]
fn the_plan_is_cut_at_the_end_of_the_file() {
    let size = 3 * R + 100;
    let plan = plan(settings(R, 4), 2 * R + 7, 2 * R, size);
    assert_eq!(pairs(&plan), [(2 * R + 7, R_LEN - 7), (3 * R, 100)]);
    assert_eq!(plan.len(), R_LEN + 93);
    // A file that is shorter than one range.
    let plan = self::plan(settings(R, 4), 10, 500, 100);
    assert_eq!(pairs(&plan), [(10, 90)]);
}

#[test]
fn a_read_past_the_end_reads_to_the_end_only() {
    let size = 2 * R + 1;
    let ends_past = plan(settings(R, 4), R + 1, 100 * R, size);
    assert_eq!(pairs(&ends_past), [(R + 1, R_LEN - 1), (2 * R, 1)]);
    // The end of the read is above the largest offset.
    let overflows = plan(settings(R, 4), R + 1, u64::MAX, size);
    assert_eq!(pairs(&overflows), pairs(&ends_past));
}

#[test]
fn the_plan_is_empty_for_no_bytes_and_for_an_offset_at_or_past_the_end() {
    for (offset, len, size) in [
        (R + 5, 0, 4 * R),
        (4 * R, 1, 4 * R),
        (4 * R + 5, R, 4 * R),
        (0, 1, 0),
        (u64::MAX, u64::MAX, u64::MAX),
    ] {
        let plan = plan(settings(R, 4), offset, len, size);
        assert!(plan.is_empty(), "{offset} {len} {size}");
        assert_eq!(plan.len(), 0);
        assert_eq!(plan.offset(), offset);
        assert!(pairs(&plan).is_empty());
    }
}

#[test]
fn a_plan_at_the_largest_offsets_does_not_overflow() {
    // The last multiple of the range size below u64::MAX.
    let last = u64::MAX - (R - 1);
    let plan = plan(settings(R, 4), u64::MAX - 5, 5, u64::MAX);
    assert_eq!(pairs(&plan), [(u64::MAX - 5, 5)]);
    let two = self::plan(settings(R, 4), last - 1, u64::MAX, u64::MAX);
    assert_eq!(pairs(&two), [(last - 1, 1), (last, R_LEN - 1)]);
}

#[test]
fn a_plan_holds_at_most_the_limit_of_bytes() {
    let size = 8 * GIB;
    let aligned = plan(settings(MIB, 4), 3 * MIB, GIB, size);
    assert_eq!(aligned.len(), index(GIB));
    assert_eq!(aligned.ranges().len(), 1024);
    // A read of the limit that starts inside a range has one range more.
    let inside = plan(settings(MIB, 4), 3 * MIB + 5, GIB, size);
    assert_eq!(inside.len(), index(GIB));
    assert_eq!(inside.ranges().len(), 1025);
    // One byte more is refused.
    let err = RangePlan::new(settings(MIB, 4), 3 * MIB, GIB + 1, size).unwrap_err();
    assert!(
        matches!(err, RangedReadError::PlanBytes { plan_bytes } if plan_bytes == GIB + 1),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        "a plan of 1073741825 bytes is above the limit of 1073741824 bytes"
    );
    assert!(err.source().is_none());
    // The largest read of all.
    let err = RangePlan::new(settings(R, 4), 0, u64::MAX, u64::MAX).unwrap_err();
    assert!(
        matches!(err, RangedReadError::PlanBytes { plan_bytes } if plan_bytes == u64::MAX),
        "{err:?}"
    );
}

#[test]
fn every_plan_holds_the_bytes_of_its_read_in_the_fewest_aligned_ranges() {
    let mut checked = 0;
    for (range_bytes, size) in [(R, 9 * R + 4097), (2 * R, 9 * R + 4097), (4 * R, 16 * R)] {
        for step in 0..600_u64 {
            let offset = mix(1, step) % (size + R);
            let len = mix(2, step) % (5 * R);
            let plan = plan(settings(range_bytes, 4), offset, len, size);
            let end = offset.saturating_add(len).min(size);
            if end <= offset {
                assert!(plan.is_empty());
                continue;
            }
            checked += 1;
            let ranges = plan.ranges();
            // The plan holds the bytes of the read and no other byte.
            assert_eq!(plan.offset(), offset);
            assert_eq!(plan.len(), index(end - offset));
            let mut at = offset;
            for (place, range) in ranges.iter().enumerate() {
                assert_eq!(range.offset, at, "a gap or an overlap");
                assert!(range.len > 0, "an empty range");
                at += u64::try_from(range.len).unwrap();
                // A range does not cross a multiple of the range size.
                assert_eq!(range.offset / range_bytes, (at - 1) / range_bytes);
                // Only the ends of the read are not at a multiple.
                assert!(place == 0 || range.offset.is_multiple_of(range_bytes));
                assert!(place == ranges.len() - 1 || at.is_multiple_of(range_bytes));
            }
            assert_eq!(at, end);
            let blocks = (end - 1) / range_bytes - offset / range_bytes + 1;
            assert_eq!(ranges.len(), index(blocks));
        }
    }
    assert!(checked > 1000, "only {checked} reads had bytes");
}

// ---------------------------------------------------------------------------------------
// The read
// ---------------------------------------------------------------------------------------

#[test]
fn a_cold_read_makes_one_call_for_each_range() {
    let source = StandIn::new(8 * R_LEN + 100, 1);
    let settings = settings(4 * R, 8);
    let plan = plan(settings, 0, source.file_size(), source.file_size());
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert_bytes(&dst, &source.data);
    // Three calls of up to four blocks of 256 KiB each, where a read block by block makes nine.
    assert_eq!(
        source.call_pairs(),
        [(0, 4 * R_LEN), (4 * R, 4 * R_LEN), (8 * R, 100)]
    );
    assert_eq!(source.call_pairs(), pairs(&plan));
}

#[test]
fn the_read_puts_the_bytes_of_each_range_at_its_place() {
    let source = StandIn::new(7 * R_LEN + 4097, 1);
    let (offset, len) = (R + 12_345, 4 * R + 77);
    let plan = plan(settings(R, 3), offset, len, source.file_size());
    assert_eq!(
        pairs(&plan),
        [
            (R + 12_345, R_LEN - 12_345),
            (2 * R, R_LEN),
            (3 * R, R_LEN),
            (4 * R, R_LEN),
            (5 * R, 12_422),
        ]
    );
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert_eq!(dst.len(), index(len));
    assert_bytes(&dst, source.bytes(offset, index(len)));
    assert_eq!(source.call_pairs(), pairs(&plan));
    assert_eq!(source.size_calls(), 0);
}

#[test]
fn the_read_takes_the_short_last_range_of_the_file() {
    let source = StandIn::new(2 * R_LEN + 1, 1);
    let plan = plan(settings(R, 2), 2 * R, 10, source.file_size());
    assert_eq!(pairs(&plan), [(2 * R, 1)]);
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert_bytes(&dst, source.bytes(2 * R, 1));
}

#[test]
fn at_most_the_set_count_of_ranges_is_in_flight() {
    for (ranges, parallel, peak) in [(20, 4, 4), (20, 1, 1), (3, 8, 3), (8, 8, 8), (9, 8, 8)] {
        let source = StandIn::new(ranges * R_LEN, 10);
        let plan = plan(
            settings(R, parallel),
            0,
            source.file_size(),
            source.file_size(),
        );
        let (result, dst) = source.read(&plan);
        result.unwrap();
        assert_bytes(&dst, &source.data);
        assert_eq!(source.peak(), peak, "{ranges} ranges, {parallel} in flight");
        assert_eq!(source.calls().len(), ranges);
        assert_eq!(source.in_flight(), 0);
    }
}

#[test]
fn the_read_takes_the_time_of_the_ranges_in_parallel() {
    // Each call takes 10 ticks. One after another, 16 ranges take 160 ticks.
    for (ranges, parallel, ticks) in [
        (16, 1, 160),
        (16, 2, 80),
        (16, 8, 20),
        (16, 16, 10),
        (17, 8, 30),
        (1, 8, 10),
    ] {
        let source = StandIn::new(ranges * R_LEN, 10);
        let plan = plan(
            settings(R, parallel),
            0,
            source.file_size(),
            source.file_size(),
        );
        let (result, dst) = source.read(&plan);
        result.unwrap();
        assert_bytes(&dst, &source.data);
        assert_eq!(
            source.clock.now(),
            ticks,
            "{ranges} ranges, {parallel} in flight"
        );
    }
}

#[test]
fn the_next_range_starts_when_one_call_ends() {
    // The first range takes 100 ticks, each other range 10. With two in flight the other four
    // ranges run one after another beside the first, so the read takes 100 ticks. A read in
    // groups of two would wait for the first range before it starts the third.
    let source = StandIn::with_ticks(5 * R_LEN, |offset| if offset == 0 { 100 } else { 10 });
    let plan = plan(settings(R, 2), 0, source.file_size(), source.file_size());
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert_bytes(&dst, &source.data);
    let times: Vec<(u64, u64, Option<u64>)> = source
        .calls()
        .iter()
        .map(|call| (call.offset, call.start, call.end))
        .collect();
    assert_eq!(
        times,
        [
            (0, 0, Some(100)),
            (R, 0, Some(10)),
            (2 * R, 10, Some(20)),
            (3 * R, 20, Some(30)),
            (4 * R, 30, Some(40)),
        ]
    );
    assert_eq!(source.clock.now(), 100);
    assert_eq!(source.peak(), 2);
}

#[test]
fn ranges_that_end_in_another_order_keep_their_places() {
    // The later a range is in the file, the sooner its call ends.
    let source = StandIn::with_ticks(6 * R_LEN, |offset| 60 - 10 * (offset / R));
    let plan = plan(settings(R, 6), 0, source.file_size(), source.file_size());
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert_bytes(&dst, &source.data);
    let ends: Vec<Option<u64>> = source.calls().iter().map(|call| call.end).collect();
    assert_eq!(
        ends,
        [Some(60), Some(50), Some(40), Some(30), Some(20), Some(10)]
    );
}

#[test]
fn a_failed_range_fails_the_read_after_the_calls_in_flight_end() {
    // Four in flight. The call for the second range fails at tick 5, the other three end at
    // tick 10. Ranges five to eight never start.
    let source = StandIn::with_ticks(8 * R_LEN, |offset| if offset == R { 5 } else { 10 })
        .fault(R, Fault::Fail);
    let plan = plan(settings(R, 4), 0, source.file_size(), source.file_size());
    let (result, dst) = source.read(&plan);
    let err = result.unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset, len, .. } if offset == R && len == R_LEN),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        "the source failed for the range of 262144 bytes at offset 262144"
    );
    assert_eq!(
        err.source().unwrap().to_string(),
        "the stand-in fails at 262144"
    );
    assert_eq!(
        source.calls(),
        [
            Call {
                offset: 0,
                len: R_LEN,
                start: 0,
                end: Some(10)
            },
            Call {
                offset: R,
                len: R_LEN,
                start: 0,
                end: Some(5)
            },
            Call {
                offset: 2 * R,
                len: R_LEN,
                start: 0,
                end: Some(10)
            },
            Call {
                offset: 3 * R,
                len: R_LEN,
                start: 0,
                end: Some(10)
            },
        ]
    );
    assert_eq!(source.in_flight(), 0);
    assert_eq!(source.clock.now(), 10);
    // The ranges that ended well are in the buffer; the rest of it is as it was.
    assert_bytes(&dst[..R_LEN], source.bytes(0, R_LEN));
    assert_bytes(&dst[2 * R_LEN..4 * R_LEN], source.bytes(2 * R, 2 * R_LEN));
    assert!(dst[4 * R_LEN..].iter().all(|byte| *byte == 0xEE));
}

#[test]
fn the_first_error_that_the_read_saw_is_the_one_it_returns() {
    // The third range fails at tick 5, the first range at tick 8.
    let ticks = |offset: u64| -> u64 {
        match offset {
            0 => 8,
            at if at == 2 * R => 5,
            _ => 10,
        }
    };
    let source = StandIn::with_ticks(4 * R_LEN, ticks)
        .fault(0, Fault::Fail)
        .fault(2 * R, Fault::Count(7));
    let plan = plan(settings(R, 4), 0, source.file_size(), source.file_size());
    let (result, _) = source.read(&plan);
    let err = result.unwrap_err();
    assert!(
        matches!(err, RangedReadError::RangeLength { offset, .. } if offset == 2 * R),
        "{err:?}"
    );
    assert_eq!(source.in_flight(), 0);
    assert_eq!(source.clock.now(), 10);
}

#[test]
fn a_failed_range_with_one_in_flight_stops_the_read_at_that_range() {
    let source = StandIn::new(4 * R_LEN, 10).fault(R, Fault::Fail);
    let plan = plan(settings(R, 1), 0, source.file_size(), source.file_size());
    let (result, _) = source.read(&plan);
    let err = result.unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset, .. } if offset == R),
        "{err:?}"
    );
    assert_eq!(source.call_pairs(), [(0, R_LEN), (R, R_LEN)]);
    assert_eq!(source.clock.now(), 20);
}

#[test]
fn a_count_that_is_not_the_length_of_the_range_is_an_error() {
    for (count, text) in [
        (
            R_LEN - 1,
            "the source gave 262143 bytes for the range of 262144 bytes at offset 524288",
        ),
        (
            0,
            "the source gave 0 bytes for the range of 262144 bytes at offset 524288",
        ),
        (
            R_LEN + 1,
            "the source gave 262145 bytes for the range of 262144 bytes at offset 524288",
        ),
    ] {
        let source = StandIn::new(4 * R_LEN, 1).fault(2 * R, Fault::Count(count));
        let plan = plan(settings(R, 2), 0, source.file_size(), source.file_size());
        let (result, _) = source.read(&plan);
        let err = result.unwrap_err();
        assert!(
            matches!(
                err,
                RangedReadError::RangeLength { offset, want, got }
                    if offset == 2 * R && want == R_LEN && got == count
            ),
            "{err:?}"
        );
        assert_eq!(err.to_string(), text);
        assert!(err.source().is_none());
        assert_eq!(source.in_flight(), 0);
    }
}

#[test]
fn a_source_that_ends_before_the_size_of_the_plan_is_an_error() {
    // The plan is for a file of four ranges; the source has three ranges and 10 bytes.
    let source = StandIn::new(3 * R_LEN + 10, 1);
    let plan = plan(settings(R, 4), 0, 4 * R, 4 * R);
    let (result, _) = source.read(&plan);
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            RangedReadError::RangeLength { offset, want, got }
                if offset == 3 * R && want == R_LEN && got == 10
        ),
        "{err:?}"
    );
}

#[test]
fn the_read_refuses_a_buffer_of_another_length_before_any_call() {
    let source = StandIn::new(4 * R_LEN, 1);
    let plan = plan(settings(R, 2), 0, 2 * R, source.file_size());
    for buffer_len in [0, 2 * R_LEN - 1, 2 * R_LEN + 1] {
        let mut dst = vec![0xEE_u8; buffer_len];
        let err = run(&source.clock, plan.read(&source, &mut dst)).unwrap_err();
        assert!(
            matches!(
                err,
                RangedReadError::BufferLength { buffer_len: got, plan_len }
                    if got == buffer_len && plan_len == 2 * R_LEN
            ),
            "{err:?}"
        );
        assert_eq!(
            err.to_string(),
            format!("a buffer of {buffer_len} bytes cannot take a plan of 524288 bytes")
        );
        assert!(dst.iter().all(|byte| *byte == 0xEE));
    }
    assert!(source.calls().is_empty());
}

#[test]
fn an_empty_plan_reads_nothing() {
    let source = StandIn::new(R_LEN, 1);
    let plan = plan(settings(R, 2), R, 5, source.file_size());
    assert!(plan.is_empty());
    let (result, dst) = source.read(&plan);
    result.unwrap();
    assert!(dst.is_empty());
    assert!(source.calls().is_empty());
    assert_eq!(source.clock.now(), 0);
}

#[test]
fn the_compare_with_the_data_sees_a_range_out_of_place_and_a_hole() {
    // A source that gives the right count with the wrong bytes passes the read; the compare
    // with the data is what fails. These two cases show that the data makes it fail.
    for fault in [Fault::BytesOf(R), Fault::Nothing] {
        let source = StandIn::new(4 * R_LEN, 1).fault(2 * R, fault);
        let plan = plan(settings(R, 4), 0, source.file_size(), source.file_size());
        let (result, dst) = source.read(&plan);
        result.unwrap();
        assert_ne!(dst, source.data);
        assert_bytes(&dst[..2 * R_LEN], &source.data[..2 * R_LEN]);
        assert_ne!(dst[2 * R_LEN..3 * R_LEN], source.data[2 * R_LEN..3 * R_LEN]);
        assert_bytes(&dst[3 * R_LEN..], &source.data[3 * R_LEN..]);
    }
}

#[test]
fn the_read_takes_a_source_behind_a_trait_object() {
    let source = StandIn::new(3 * R_LEN, 1);
    let plan = plan(settings(R, 2), 0, source.file_size(), source.file_size());
    let mut dst = vec![0xEE_u8; plan.len()];
    let object: &dyn RangeSource = &source;
    run(&source.clock, plan.read(object, &mut dst)).unwrap();
    assert_bytes(&dst, &source.data);
}

#[test]
fn the_read_can_move_to_another_thread() {
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let source = StandIn::new(2 * R_LEN, 1);
    let plan = plan(settings(R, 2), 0, source.file_size(), source.file_size());
    let mut dst = vec![0xEE_u8; plan.len()];
    let object: &dyn RangeSource = &source;
    run(&source.clock, assert_send(plan.read(object, &mut dst))).unwrap();
    assert_bytes(&dst, &source.data);
}

#[tokio::test]
async fn the_read_runs_on_a_runtime() {
    // No call sleeps, so the clock of the stand-in is not needed.
    let source = StandIn::new(5 * R_LEN + 9, 0);
    let plan = plan(settings(R, 3), 0, source.file_size(), source.file_size());
    let mut dst = vec![0xEE_u8; plan.len()];
    plan.read(&source, &mut dst).await.unwrap();
    assert_bytes(&dst, &source.data);
    assert_eq!(source.calls().len(), 6);
}

// ---------------------------------------------------------------------------------------
// The read at an offset
// ---------------------------------------------------------------------------------------

#[test]
fn read_at_fills_the_buffer_with_the_bytes_at_the_offset() {
    let source = StandIn::new(6 * R_LEN + 5, 10);
    let (result, dst) = source.read_at(settings(R, 2), R - 3, 2 * R_LEN + 9);
    assert_eq!(result.unwrap(), 2 * R_LEN + 9);
    assert_bytes(&dst, source.bytes(R - 3, 2 * R_LEN + 9));
    assert_eq!(
        source.call_pairs(),
        [(R - 3, 3), (R, R_LEN), (2 * R, R_LEN), (3 * R, 6)]
    );
    assert_eq!(source.size_calls(), 1);
    // Four ranges, two in flight.
    assert_eq!(source.peak(), 2);
    assert_eq!(source.clock.now(), 20);
}

#[test]
fn read_at_is_short_when_the_file_ends_in_the_buffer() {
    let source = StandIn::new(6 * R_LEN + 5, 1);
    let (result, dst) = source.read_at(settings(R, 2), 6 * R - 10, R_LEN);
    assert_eq!(result.unwrap(), 15);
    assert_bytes(&dst[..15], source.bytes(6 * R - 10, 15));
    assert!(dst[15..].iter().all(|byte| *byte == 0xEE));
    assert_eq!(source.call_pairs(), [(6 * R - 10, 10), (6 * R, 5)]);
}

#[test]
fn read_at_reads_nothing_at_or_past_the_end_and_into_no_buffer() {
    let source = StandIn::new(2 * R_LEN, 1);
    for (offset, len) in [(2 * R, 100), (2 * R + 1, 100), (u64::MAX, 100), (5, 0)] {
        let (result, dst) = source.read_at(settings(R, 2), offset, len);
        assert_eq!(result.unwrap(), 0, "{offset} {len}");
        assert!(dst.iter().all(|byte| *byte == 0xEE));
    }
    assert!(source.calls().is_empty());
    assert_eq!(source.size_calls(), 4);
}

#[test]
fn read_at_gives_the_error_of_the_size_and_reads_nothing() {
    let source = StandIn::new(2 * R_LEN, 1).answers_size(SizeAnswer::Fail);
    let (result, dst) = source.read_at(settings(R, 2), 0, R_LEN);
    let err = result.unwrap_err();
    assert!(matches!(err, RangedReadError::Size { .. }), "{err:?}");
    assert_eq!(err.to_string(), "the source failed to give its size");
    assert_eq!(
        err.source().unwrap().to_string(),
        "the stand-in does not know its size"
    );
    assert!(source.calls().is_empty());
    assert!(dst.iter().all(|byte| *byte == 0xEE));
}

#[test]
fn read_at_gives_the_error_of_a_range() {
    let source = StandIn::new(4 * R_LEN, 1).fault(2 * R, Fault::Fail);
    let (result, _) = source.read_at(settings(R, 4), 5, 3 * R_LEN);
    let err = result.unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset, len, .. } if offset == 2 * R && len == R_LEN),
        "{err:?}"
    );
    assert_eq!(source.in_flight(), 0);
}

#[test]
fn read_at_fails_when_the_file_is_shorter_than_the_size_that_the_source_gave() {
    let source = StandIn::new(R_LEN + 10, 1).answers_size(SizeAnswer::Reports(2 * R));
    let (result, _) = source.read_at(settings(R, 2), 0, 2 * R_LEN);
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            RangedReadError::RangeLength { offset, want, got }
                if offset == R && want == R_LEN && got == 10
        ),
        "{err:?}"
    );
}

#[test]
fn read_at_refuses_a_buffer_above_the_limit_of_a_plan_before_any_read() {
    let source = StandIn::new(R_LEN, 1).answers_size(SizeAnswer::Reports(8 * GIB));
    // The pages of this buffer are never written, so the test does not use its memory.
    let mut dst = vec![0_u8; index(GIB) + 1];
    let err = run(&source.clock, read_at(&source, settings(R, 2), 0, &mut dst)).unwrap_err();
    assert!(
        matches!(err, RangedReadError::PlanBytes { plan_bytes } if plan_bytes == GIB + 1),
        "{err:?}"
    );
    assert!(source.calls().is_empty());
}

#[test]
fn read_at_takes_a_source_behind_a_trait_object_and_can_move_to_another_thread() {
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let source = StandIn::new(3 * R_LEN, 1);
    let object: &dyn RangeSource = &source;
    let mut dst = vec![0xEE_u8; 3 * R_LEN - 7];
    let read = assert_send(read_at(object, settings(R, 2), 7, &mut dst));
    assert_eq!(run(&source.clock, read).unwrap(), 3 * R_LEN - 7);
    assert_bytes(&dst, source.bytes(7, 3 * R_LEN - 7));
}

#[tokio::test]
async fn read_at_runs_on_a_runtime() {
    let source = StandIn::new(5 * R_LEN + 9, 0);
    let mut dst = vec![0xEE_u8; 5 * R_LEN];
    let count = read_at(&source, RangedReadSettings::default(), 9, &mut dst)
        .await
        .unwrap();
    assert_eq!(count, 5 * R_LEN);
    assert_bytes(&dst, source.bytes(9, 5 * R_LEN));
    // The default range of 4 MiB is larger than this file, so the read is one call.
    assert_eq!(source.call_pairs(), [(9, 5 * R_LEN)]);
}

// ---------------------------------------------------------------------------------------
// The order of the calls around a failure, and the wakes
// ---------------------------------------------------------------------------------------

/// What a `Scripted` source saw, in the order in which it saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// The call for the range at this offset began.
    Start(u64),
    /// The call for the range at this offset gave its bytes.
    Done(u64),
    /// The call for the range at this offset failed.
    Failed(u64),
}

/// A source that keeps the order of the starts and the ends of its calls. A call takes `ticks`
/// ticks. It fails when `fails` is true for its offset; if not, it fills its range with 0x5A.
struct Scripted {
    clock: Arc<Clock>,
    size: u64,
    ticks: u64,
    fails: fn(u64) -> bool,
    events: Mutex<Vec<Event>>,
}

impl Scripted {
    /// A source of `ranges` ranges of the smallest range size.
    fn new(ranges: u64, ticks: u64, fails: fn(u64) -> bool) -> Self {
        Self {
            clock: Arc::new(Clock::default()),
            size: ranges * R,
            ticks,
            fails,
            events: Mutex::new(Vec::new()),
        }
    }

    fn events(&self) -> Vec<Event> {
        locked(&self.events).clone()
    }
}

#[async_trait]
impl RangeSource for Scripted {
    async fn size(&self) -> Result<u64, SourceError> {
        Ok(self.size)
    }

    async fn read_range(&self, offset: u64, dst: &mut [u8]) -> Result<usize, SourceError> {
        locked(&self.events).push(Event::Start(offset));
        self.clock.sleep(self.ticks).await;
        if (self.fails)(offset) {
            locked(&self.events).push(Event::Failed(offset));
            return Err(format!("the scripted source fails at {offset}").into());
        }
        dst.fill(0x5A);
        locked(&self.events).push(Event::Done(offset));
        Ok(dst.len())
    }
}

/// The count of the calls that began after a call had failed.
fn starts_after_a_failure(events: &[Event]) -> usize {
    let Some(first) = events
        .iter()
        .position(|event| matches!(event, Event::Failed(_)))
    else {
        return 0;
    };
    events[first..]
        .iter()
        .filter(|event| matches!(event, Event::Start(_)))
        .count()
}

/// The count of the calls that began.
fn starts(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, Event::Start(_)))
        .count()
}

/// A waker that only notes that it was called.
struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Runs `future` to its end on this thread, as `run` does, with one difference: `run` polls
/// the future again after each move of the clock, and this executor polls it again only when
/// the waker of the future was called. A future that loses the wake of a call that ended
/// fails here; under `run` it passes.
fn run_on_wakes<F: Future>(clock: &Clock, future: F) -> F::Output {
    let mut future = pin!(future);
    let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        if flag.0.swap(false, Ordering::SeqCst) {
            // The future asked for one more poll; it gets it before the clock moves.
            continue;
        }
        assert!(
            clock.advance(),
            "the read waits, no call sleeps and no wake came"
        );
        assert!(
            flag.0.swap(false, Ordering::SeqCst),
            "a call ended and the read was not woken"
        );
    }
}

#[test]
fn no_call_starts_after_an_error_that_came_at_the_first_poll() {
    // Four in flight, eight ranges, and a call takes no time, so the call for the first range
    // fails at its first poll. Each other call began after that failure if it began at all.
    let source = StandIn::new(8 * R_LEN, 0).fault(0, Fault::Fail);
    let job = plan(settings(R, 4), 0, source.file_size(), source.file_size());
    let (result, dst) = source.read(&job);
    let err = result.unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset: 0, .. }),
        "{err:?}"
    );
    assert_eq!(
        source.call_pairs(),
        [(0, R_LEN)],
        "calls began after the error"
    );
    assert!(
        dst.iter().all(|byte| *byte == 0xEE),
        "bytes were written after the error"
    );
}

#[test]
fn no_call_starts_after_a_call_failed_when_another_call_ended_with_it() {
    // Two in flight, four ranges, each call takes 10 ticks, so the calls for the first two
    // ranges end at the same tick: the first gives its bytes, the second fails.
    let source = Scripted::new(4, 10, |offset: u64| offset == R);
    let job = plan(settings(R, 2), 0, source.size, source.size);
    let mut dst = vec![0xEE_u8; job.len()];
    let err = run(&source.clock, job.read(&source, &mut dst)).unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset, .. } if offset == R),
        "{err:?}"
    );
    let events = source.events();
    assert!(events.contains(&Event::Start(0)), "{events:?}");
    assert!(events.contains(&Event::Done(0)), "{events:?}");
    assert!(events.contains(&Event::Failed(R)), "{events:?}");
    assert_eq!(starts_after_a_failure(&events), 0, "{events:?}");
}

#[test]
fn a_source_that_fails_every_range_gets_only_the_calls_in_flight() {
    // Three in flight, eight ranges, each call takes 5 ticks and fails. The three calls began
    // before any of them failed; no other call begins.
    let source = Scripted::new(8, 5, |_: u64| true);
    let job = plan(settings(R, 3), 0, source.size, source.size);
    let mut dst = vec![0xEE_u8; job.len()];
    let err = run(&source.clock, job.read(&source, &mut dst)).unwrap_err();
    assert!(
        matches!(
            err,
            RangedReadError::Source { offset, len, .. } if offset < 3 * R && len == R_LEN
        ),
        "{err:?}"
    );
    let events = source.events();
    assert_eq!(starts(&events), 3, "{events:?}");
    assert_eq!(starts_after_a_failure(&events), 0, "{events:?}");
    assert_eq!(source.clock.now(), 5);
    assert!(dst.iter().all(|byte| *byte == 0xEE));
}

#[test]
fn a_failure_of_the_first_a_middle_and_the_last_range_is_the_error_of_the_read() {
    for parallel in [1, 64] {
        for failed in [0_usize, 3, 5] {
            let at = R * u64::try_from(failed).unwrap();
            let source = StandIn::new(6 * R_LEN, 1).fault(at, Fault::Fail);
            let job = plan(
                settings(R, parallel),
                0,
                source.file_size(),
                source.file_size(),
            );
            let (result, dst) = source.read(&job);
            let err = result.unwrap_err();
            assert!(
                matches!(
                    err,
                    RangedReadError::Source { offset, len, .. } if offset == at && len == R_LEN
                ),
                "{parallel} {failed}: {err:?}"
            );
            // The length and the offset are different numbers here, so the text shows which
            // is which.
            assert_eq!(
                err.to_string(),
                format!("the source failed for the range of {R_LEN} bytes at offset {at}")
            );
            assert_eq!(source.in_flight(), 0);
            // With one in flight the read stops at the range that failed. With 64 in flight
            // all six calls began before the failure, and the read waits for them.
            let calls = if parallel == 1 { failed + 1 } else { 6 };
            assert_eq!(source.calls().len(), calls, "{parallel} {failed}");
            for (place, part) in dst.chunks(R_LEN).enumerate() {
                if place < calls && place != failed {
                    let new = source.bytes(R * u64::try_from(place).unwrap(), R_LEN);
                    assert_bytes(part, new);
                } else {
                    assert!(
                        part.iter().all(|byte| *byte == 0xEE),
                        "{parallel} {failed}: range {place}"
                    );
                }
            }
        }
    }
}

#[test]
fn the_read_goes_on_only_by_the_wake_of_a_call_that_ended() {
    // The later a range is in the file, the later its call ends.
    let source = StandIn::with_ticks(6 * R_LEN, |offset| 10 + offset / R);
    let job = plan(settings(R, 2), 0, source.file_size(), source.file_size());
    let mut dst = vec![0xEE_u8; job.len()];
    run_on_wakes(&source.clock, job.read(&source, &mut dst)).unwrap();
    assert_bytes(&dst, &source.data);
    assert_eq!(source.calls().len(), 6);
    assert_eq!(source.peak(), 2);
    assert_eq!(source.in_flight(), 0);
}

#[test]
fn the_read_that_waits_after_an_error_goes_on_by_the_wakes_of_the_calls_in_flight() {
    // Three in flight. The first call fails at tick 5; the other two end at ticks 10 and 20.
    let ticks = |offset: u64| -> u64 { if offset == 0 { 5 } else { 10 * (offset / R) } };
    let source = StandIn::with_ticks(6 * R_LEN, ticks).fault(0, Fault::Fail);
    let job = plan(settings(R, 3), 0, source.file_size(), source.file_size());
    let mut dst = vec![0xEE_u8; job.len()];
    let err = run_on_wakes(&source.clock, job.read(&source, &mut dst)).unwrap_err();
    assert!(
        matches!(err, RangedReadError::Source { offset: 0, .. }),
        "{err:?}"
    );
    assert_eq!(source.calls().len(), 3);
    assert_eq!(source.in_flight(), 0);
    assert_eq!(source.clock.now(), 20);
}

#[test]
fn read_at_goes_on_only_by_the_wake_of_a_call_that_ended() {
    let source = StandIn::with_ticks(6 * R_LEN, |offset| 10 + offset / R);
    let mut dst = vec![0xEE_u8; 4 * R_LEN];
    let read = read_at(&source, settings(R, 2), 7, &mut dst);
    let count = run_on_wakes(&source.clock, read).unwrap();
    assert_eq!(count, 4 * R_LEN);
    assert_bytes(&dst, source.bytes(7, 4 * R_LEN));
    assert_eq!(source.calls().len(), 5);
    assert_eq!(source.peak(), 2);
}
