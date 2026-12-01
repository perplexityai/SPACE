//! The `Retry-After` hints substrate refusals and shed activations carry.

use std::time::Duration;

use rand::RngExt as _;

/// `Retry-After` hint attached to the structured response returned when a wait
/// exhausts the budget. The node keeps converging in the background, so a
/// short delay is enough for a follow-up to reach a ready sandbox.
pub const GATEWAY_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Smallest `Retry-After` the header can carry, and so the floor of every hint
/// this module produces: delay-seconds form is an integer, and
/// `pplx-space-api`'s `controllers::retry_after_header_value` rounds a
/// fractional remainder up and clamps to `1`. Deliberately the same floor, for
/// the same reason, as `pplx-space-api`'s
/// `controllers::substrate::LOCK_CONTENTION_RETRY_AFTER` — its doc carries the
/// argument in full.
pub const RETRY_AFTER_FLOOR: Duration = Duration::from_secs(1);

/// Uniform whole-second jitter added *above* the earliest second a token can
/// exist, so a shed population spreads over the whole seconds that width
/// admits — five of them at the current value — instead of re-phasing onto one.
///
/// Derived from [`GATEWAY_RETRY_AFTER`] rather than restated, so the jitter
/// *width* is tied to a bound the crate already reasons about instead of to a
/// second literal that can drift from it. Note this fixes the width, not the
/// widest hint: a refill-derived base can carry the total up to
/// `RETRY_AFTER_CAP + RETRY_AFTER_JITTER`. Deliberately *not*
/// stated here as a comparison against what a converging sandbox waits: that
/// bound is a clamp ceiling on some paths and a flat hint on others, so any
/// short version of the comparison is wrong about one of them. Read
/// [`GATEWAY_RETRY_AFTER`] in this module and `RESTORE_RETRY_AFTER_FLOOR` in
/// `pplx-space-api`'s `controllers::substrate` for what those paths actually
/// advertise.
///
/// The cost of deriving it: a wait-budget constant now also sets a
/// load-shedding spread, since narrowing `GATEWAY_RETRY_AFTER` narrows the
/// number of cohorts a shed population splits into. One test makes that noisy
/// rather than silent — `pplx-space-api`'s `cluster_admission` test
/// `retry_after_hint_spreads_over_every_whole_second_from_one_to_five` oracles
/// against the literal `{1s..=5s}` as a *set*, so any move fails it. Note the
/// cluster-controller dispatcher's cross-crate `1s..=5s` bound does not: it
/// checks one draw against a range, so a narrower window still passes.
///
/// Both extremes are wrong, and the server cannot size the wait from what it
/// knows: on a rejection the bucket reports `remaining` in `[0, 1)` however much
/// load is queued behind it. So the width is policy, priced from both sides:
///
/// * **Too narrow** re-forms the herd. A flat hint makes SPACE the
///   synchronizer — it sheds thousands of callers and re-phases every one of
///   them onto the same second, on top of the retry amplification the callers
///   already bring.
/// * **Too wide** adds latency to restores that would have succeeded on the
///   next refill tick. Whenever a rejection happens the bucket is by definition
///   within one token of admitting — the Lua rejects only at `tokens < 1.0` —
///   so at a 60/s refill the token it was refused lands ~17ms later, at the
///   herd's peak as much as its tail. Every second of width past that is
///   latency charged to a caller who would have succeeded, and on the async
///   create path the same value paces the dispatcher's requeue.
///
/// What no width buys is making a herd fit: ~150/s against a 60/s bucket does
/// not fit at any hint. Spreading the shed population is only SPACE declining to
/// add its own synchronization on top of the caller's burst.
pub const RETRY_AFTER_JITTER: Duration = Duration::from_secs(
    GATEWAY_RETRY_AFTER
        .as_secs()
        .saturating_sub(RETRY_AFTER_FLOOR.as_secs()),
);
const _: () = assert!(
    RETRY_AFTER_JITTER.as_secs() > 0,
    "GATEWAY_RETRY_AFTER must exceed the header floor or every shed caller gets one hint"
);

/// Ceiling on the refill-derived *base* of a hint — the jitter offset is added
/// above it, so the widest hint this module can produce is `RETRY_AFTER_CAP +
/// RETRY_AFTER_JITTER`. Not a tuned policy: a guard rail for a configured
/// `refill_rps` small enough that no expressible hint is honest.
///
/// Two things a future editor must not infer, both of which cost a review round
/// to establish:
///
/// * **The bound is Postgres's `timestamp` range, not integer saturation.** The
///   async requeue writes this as `NOW() + make_interval(secs => …)` in
///   `pplx-space-api`'s `public_operations`, and that statement fails — abandoning the requeue
///   rather than pacing it — from roughly 9.2e12 seconds upward, about a million
///   times lower than where `duration_secs_i64` saturates. So a `== u64::MAX`
///   check is *not* an equivalent guard.
/// * **This ceiling can outrank `pplx-space-api`'s `earliest_refill`'s
///   token-arrival guarantee,
///   and it wins.** Once
///   the honest wait exceeds the cap, the caller is told to return before its
///   token can exist. Accepted: a limiter admitting less than one activation an
///   hour is closed for practical purposes, and one futile retry per hour beats
///   the hot loop an un-paced hint would cause.
///
/// `pplx-space-api`'s `cluster_admission` tests
/// `the_cap_is_the_only_reason_a_caller_returns_before_its_token` and
/// `an_unusable_refill_rate_is_capped_without_flattening_the_jitter` pin the
/// second, with the worked numbers — read them there rather than deriving them
/// here. The first is reasoning, not a tested property: the requeue's
/// `make_interval` round-trip is covered for ordinary hints in
/// `public_operations`' own tests, but nothing exercises it anywhere near this
/// threshold. Treat it as the argument for why this constant is not
/// interchangeable with a saturation check, and verify it against Postgres
/// before relying on the number.
pub const RETRY_AFTER_CAP: Duration = Duration::from_secs(60 * 60);
// `retry_after_with_jitter` clamps into `[RETRY_AFTER_FLOOR, RETRY_AFTER_CAP]`,
// and `u64::clamp` panics when its bounds are inverted. Cheap to assert, and it
// keeps a create-path panic from being one edit away.
const _: () = assert!(
    RETRY_AFTER_FLOOR.as_secs() <= RETRY_AFTER_CAP.as_secs(),
    "the Retry-After floor must not exceed the cap; u64::clamp would panic"
);

/// The `Retry-After` for a capacity refusal, which carries no signal about how
/// long it lasts: the header floor plus whole-second jitter, 1 to 5 seconds.
/// The empty-cluster and no-free-slot refusals use it, and so does a sandbox
/// pod the scheduler found no node for.
pub fn capacity_retry_after() -> Duration {
    jittered_retry_after(RETRY_AFTER_FLOOR)
}

/// Sample the `Retry-After` hint for one shed activation: `earliest` — the first
/// second in which the caller could actually succeed — plus uniform whole-second
/// jitter.
///
/// Sampled independently per rejection rather than per caller, so a client that
/// retries and is shed again draws a fresh offset instead of staying in the
/// cohort it first landed in.
pub fn jittered_retry_after(earliest: Duration) -> Duration {
    let offset = rand::rng().random_range(0..=RETRY_AFTER_JITTER.as_secs());
    retry_after_with_jitter(earliest, Duration::from_secs(offset))
}

/// Place a hint `jitter` above `earliest`, having first clamped `earliest`
/// into `[RETRY_AFTER_FLOOR, RETRY_AFTER_CAP]`. Split from the sampler so the
/// window's ends are pinned by an exact test rather than a statistical one.
///
/// Takes whole seconds from `earliest` and discards any remainder, which is the
/// *opposite* direction from `pplx-space-api`'s `earliest_refill`'s deliberate
/// round-up — so a
/// fractional `earliest` would shorten the hint. Safe only because both callers
/// pass whole seconds; a third caller must round before calling, not after.
///
/// The clamp lands on the base and the offset is added *after*, so the widest
/// hint is `RETRY_AFTER_CAP + RETRY_AFTER_JITTER`. Clamping the sum instead
/// would read as tidier and would hand every caller at a sub-hourly refill rate
/// the identical hint — reinstating, in the one regime where the cap is
/// reachable, exactly the synchronization this window exists to break.
///
/// Whole seconds throughout, because both consumers of the hint are
/// integer-seconds and they truncate in *opposite* directions: the header rounds
/// a fractional remainder up and clamps to `1` (`pplx-space-api`'s
/// `controllers::retry_after_header_value`), while the async create path
/// truncates down through `duration_secs_i64` in `pplx-space-api`'s
/// `public_operations`, which is
/// `as_secs()` — so a sub-second hint would set `next_attempt_at = NOW()` and
/// turn backpressure into an immediate re-claim.
pub fn retry_after_with_jitter(earliest: Duration, jitter: Duration) -> Duration {
    Duration::from_secs(
        earliest
            .as_secs()
            .clamp(RETRY_AFTER_FLOOR.as_secs(), RETRY_AFTER_CAP.as_secs())
            .saturating_add(jitter.as_secs()),
    )
}
