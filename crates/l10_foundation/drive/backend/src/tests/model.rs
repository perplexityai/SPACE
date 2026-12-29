//! Sequences of trait calls, checked against a small model: every short
//! one, and long ones drawn from fixed seeds.

use super::{ALL_FAULTS, Endpoint, Fault, calls_can_show, fake, identity};
use crate::{Attachment, DriveError};

#[derive(Clone, Copy, Debug)]
enum Op {
    Prepare,
    Pinned,
    Check,
    Flush,
    Release,
    /// Not a call of the trait: the endpoint is set to fail the next flush
    /// that reaches it.
    FailNextFlush,
    /// Not a call of the trait: a guest writes to the endpoint.
    Write,
}

/// The steps of the short sequences. A write is in the long ones only:
/// here it would make four times the sequences and no rule of the model
/// turns on it.
const OPS: [Op; 6] = [
    Op::Prepare,
    Op::Pinned,
    Op::Check,
    Op::Flush,
    Op::Release,
    Op::FailNextFlush,
];

/// Longest short sequence: 1 + 6 + 36 + 216 + 1296 + 7776 = 9331 sequences.
const MAX_LEN: u32 = 5;

const WALK_OPS: [Op; 7] = [
    Op::Prepare,
    Op::Pinned,
    Op::Check,
    Op::Flush,
    Op::Release,
    Op::FailNextFlush,
    Op::Write,
];

/// How many long sequences run, one for each seed from 1, and how long
/// each is.
const WALKS: u64 = 64;
const WALK_LEN: usize = 48;

/// What the model tells apart in the answer to a step.
#[derive(Debug, Eq, PartialEq)]
enum Answer {
    Ok,
    NotPrepared,
    Io,
    FlushFailed,
    Other,
}

/// The model. Before `prepare` and after `release`, `pinned`, `check` and
/// `flush` fail with `NotPrepared`. A flush that reaches an endpoint set to
/// fail one fails with `Io`, and from then on every flush fails with
/// `FlushFailed` and reaches nothing, until `release`. No flush reaches a
/// read-only endpoint. Every other call succeeds.
#[derive(Default)]
struct Model {
    prepared: bool,
    flush_failed: bool,
    endpoint_fails_next_flush: bool,
}

impl Model {
    /// The answer the model wants to `op`. It moves to the state after it.
    fn step(&mut self, op: Op, read_only: bool) -> Answer {
        match op {
            Op::Prepare => self.prepared = true,
            Op::Release => {
                self.prepared = false;
                self.flush_failed = false;
            }
            Op::FailNextFlush => self.endpoint_fails_next_flush = true,
            Op::Write => {}
            Op::Pinned | Op::Check | Op::Flush if !self.prepared => return Answer::NotPrepared,
            Op::Pinned | Op::Check => {}
            Op::Flush if read_only => {}
            Op::Flush if self.flush_failed => return Answer::FlushFailed,
            Op::Flush if self.endpoint_fails_next_flush => {
                self.endpoint_fails_next_flush = false;
                self.flush_failed = true;
                return Answer::Io;
            }
            Op::Flush => {}
        }
        Answer::Ok
    }
}

/// What the first value of an endpoint found. Every later value must find
/// the same.
struct Reference {
    attachment: Attachment,
    node: (u64, u64),
}

/// A first value releases, prepares and so sets the expected attachment
/// and pin.
fn reference<E: Endpoint>(endpoint: &E) -> Result<Reference, String> {
    let mut first = endpoint.open();
    first
        .release()
        .map_err(|e| format!("release before any prepare: {e:?}"))?;
    let attachment = first
        .prepare()
        .map_err(|e| format!("first prepare: {e:?}"))?;
    let pin = first.pinned().map_err(|e| format!("first pinned: {e:?}"))?;
    Ok(Reference {
        attachment,
        node: identity(pin),
    })
}

/// Runs `ops` on a new value and checks each answer against the [`Model`].
/// Also: every `prepare` returns the attachment and pins the endpoint that
/// the first value did, and only a write changes the data, during the
/// sequence or after its value is dropped. It does not swap the endpoint.
fn run<E: Endpoint>(endpoint: &E, reference: &Reference, ops: &[Op]) -> Result<(), String> {
    endpoint.fail_next_flush(false);
    let read_only = reference.attachment.read_only();
    let mut stored = endpoint.data();
    let mut drive = endpoint.open();
    let mut model = Model::default();
    let mut value = 0_u8;
    for (step, op) in ops.iter().enumerate() {
        let at = || format!("sequence {ops:?}, step {step} ({op:?})");
        let want = model.step(*op, read_only);
        let got = match op {
            Op::Prepare => drive.prepare().map(|got| {
                (got != reference.attachment)
                    .then(|| format!("attachment {got:?}, want {:?}", reference.attachment))
            }),
            Op::Pinned => drive.pinned().map(|pin| {
                let found = identity(pin);
                (found != reference.node)
                    .then(|| format!("pinned {found:?}, want {:?}", reference.node))
            }),
            Op::Check => drive.check().map(|()| None),
            Op::Flush => drive.flush().map(|()| None),
            Op::Release => drive.release().map(|()| None),
            Op::FailNextFlush => {
                endpoint.fail_next_flush(true);
                Ok(None)
            }
            Op::Write => {
                value = value.wrapping_add(1);
                endpoint.write(value);
                stored = endpoint.data();
                Ok(None)
            }
        };
        let answer = match &got {
            Ok(_) => Answer::Ok,
            Err(DriveError::NotPrepared) => Answer::NotPrepared,
            Err(DriveError::Io(_)) => Answer::Io,
            Err(DriveError::FlushFailed) => Answer::FlushFailed,
            Err(_) => Answer::Other,
        };
        if answer != want {
            return Err(format!("{}: {got:?}, model wants {want:?}", at()));
        }
        if let Ok(Some(mismatch)) = got {
            return Err(format!("{}: {mismatch}", at()));
        }
        if endpoint.data() != stored {
            return Err(format!("{}: endpoint data changed", at()));
        }
    }
    drop(drive);
    endpoint.fail_next_flush(false);
    if endpoint.data() != stored {
        return Err(format!(
            "sequence {ops:?}: endpoint data changed after drop"
        ));
    }
    Ok(())
}

/// Runs every sequence of up to `MAX_LEN` steps, each on a new value, and
/// returns how many ran.
pub(crate) fn check_drive_backend_model<E: Endpoint>(endpoint: &E) -> Result<usize, String> {
    let reference = reference(endpoint)?;
    let mut ran = 0;
    for len in 0..=MAX_LEN {
        for index in 0..OPS.len().pow(len) {
            let ops: Vec<Op> = (0..len)
                .map(|place| OPS[index / OPS.len().pow(place) % OPS.len()])
                .collect();
            run(endpoint, &reference, &ops)?;
            ran += 1;
        }
    }
    Ok(ran)
}

/// Runs `WALKS` sequences of `WALK_LEN` steps, each on a new value, and
/// returns how many ran. The steps are drawn from the seed alone, so a
/// failure names its seed and the same sequence runs each time.
pub(crate) fn check_drive_backend_model_on_walks<E: Endpoint>(endpoint: &E) -> Result<u64, String> {
    let reference = reference(endpoint)?;
    for seed in 1..=WALKS {
        // xorshift64 on the seed, spread over the 64 bits first: a state
        // that is not zero never comes to zero.
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let ops: Vec<Op> = (0..WALK_LEN)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let drawn = usize::try_from((state >> 32) % WALK_OPS.len() as u64).unwrap();
                WALK_OPS[drawn]
            })
            .collect();
        run(endpoint, &reference, &ops).map_err(|error| format!("seed {seed}: {error}"))?;
    }
    Ok(WALKS)
}

#[test]
fn every_call_sequence_up_to_five_matches_the_model() {
    assert_eq!(
        check_drive_backend_model(&fake(Fault::None, false)),
        Ok(9331)
    );
    assert_eq!(
        check_drive_backend_model(&fake(Fault::None, true)),
        Ok(9331)
    );
}

#[test]
fn long_call_sequences_from_fixed_seeds_match_the_model() {
    for read_only in [false, true] {
        assert_eq!(
            check_drive_backend_model_on_walks(&fake(Fault::None, read_only)),
            Ok(64),
            "read_only {read_only}"
        );
    }
}

/// The long sequences alone must catch a failed flush that does not stay
/// failed, or they prove nothing about it.
#[test]
fn long_call_sequences_catch_a_failed_flush_that_does_not_stay_failed() {
    for fault in [Fault::FailedFlushForgotten, Fault::PrepareClearsFailedFlush] {
        let passed = check_drive_backend_model_on_walks(&fake(fault, false));
        assert!(passed.is_err(), "the long sequences passed {fault:?}");
    }
}

/// A second net under the contract function: the model alone must catch
/// every fault that calls can show.
#[test]
fn model_catches_every_fault_that_calls_can_show() {
    for fault in ALL_FAULTS
        .into_iter()
        .filter(|fault| calls_can_show(*fault))
    {
        let passed = check_drive_backend_model(&fake(fault, false));
        assert!(passed.is_err(), "the model passed {fault:?}");
    }
}

/// The faults the model cannot see, and `None`, must pass it, or the split in
/// `calls_can_show` is wrong.
#[test]
fn model_passes_the_faults_that_need_a_changed_path() {
    for fault in ALL_FAULTS
        .into_iter()
        .filter(|fault| !calls_can_show(*fault))
    {
        assert_eq!(
            check_drive_backend_model(&fake(fault, false)),
            Ok(9331),
            "{fault:?}"
        );
    }
}
