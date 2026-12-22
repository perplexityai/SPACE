//! Every short sequence of trait calls, checked against a two-state model.

use super::{ALL_FAULTS, Endpoint, Fault, calls_can_show, fake, identity};
use crate::DriveError;

#[derive(Clone, Copy, Debug)]
enum Op {
    Prepare,
    Pinned,
    Check,
    Flush,
    Release,
}

const OPS: [Op; 5] = [Op::Prepare, Op::Pinned, Op::Check, Op::Flush, Op::Release];

/// Longest sequence run: 1 + 5 + 25 + 125 + 625 + 3125 = 3906 sequences.
const MAX_LEN: u32 = 5;

/// Runs every sequence of up to `MAX_LEN` calls, each on a new value, and
/// returns how many ran. A first value releases, prepares and so sets the
/// expected attachment and pin. The model: before `prepare` and after
/// `release`, `pinned`, `check` and `flush` fail with `NotPrepared`; every
/// other call succeeds; every `prepare` returns the attachment and pins the
/// endpoint that the first value did; the data never changes, during a
/// sequence or after its value is dropped. It does not swap the endpoint.
pub(crate) fn check_drive_backend_model<E: Endpoint>(endpoint: &E) -> Result<usize, String> {
    let stored = endpoint.data();
    let (reference, node) = {
        let mut first = endpoint.open();
        first
            .release()
            .map_err(|e| format!("release before any prepare: {e:?}"))?;
        let attachment = first
            .prepare()
            .map_err(|e| format!("first prepare: {e:?}"))?;
        let pin = first.pinned().map_err(|e| format!("first pinned: {e:?}"))?;
        (attachment, identity(pin))
    };
    let mut ran = 0;
    for len in 0..=MAX_LEN {
        for index in 0..OPS.len().pow(len) {
            let ops: Vec<Op> = (0..len)
                .map(|place| OPS[index / OPS.len().pow(place) % OPS.len()])
                .collect();
            let mut drive = endpoint.open();
            let mut prepared = false;
            for (step, op) in ops.iter().enumerate() {
                let at = || format!("sequence {ops:?}, step {step} ({op:?})");
                let outcome = match op {
                    Op::Prepare => drive.prepare().map(|got| {
                        prepared = true;
                        (got != reference)
                            .then(|| format!("attachment {got:?}, want {reference:?}"))
                    }),
                    Op::Pinned => drive.pinned().map(|pin| {
                        let found = identity(pin);
                        (found != node).then(|| format!("pinned {found:?}, want {node:?}"))
                    }),
                    Op::Check => drive.check().map(|()| None),
                    Op::Flush => drive.flush().map(|()| None),
                    Op::Release => drive.release().map(|()| {
                        prepared = false;
                        None
                    }),
                };
                let gated = matches!(op, Op::Pinned | Op::Check | Op::Flush);
                match outcome {
                    Err(DriveError::NotPrepared) if gated && !prepared => {}
                    Err(error) => return Err(format!("{}: Err({error:?}), model wants Ok", at())),
                    Ok(_) if gated && !prepared => {
                        return Err(format!("{}: Ok, model wants NotPrepared", at()));
                    }
                    Ok(Some(mismatch)) => return Err(format!("{}: {mismatch}", at())),
                    Ok(None) => {}
                }
                if endpoint.data() != stored {
                    return Err(format!("{}: endpoint data changed", at()));
                }
            }
            drop(drive);
            if endpoint.data() != stored {
                return Err(format!(
                    "sequence {ops:?}: endpoint data changed after drop"
                ));
            }
            ran += 1;
        }
    }
    Ok(ran)
}

#[test]
fn every_call_sequence_up_to_five_matches_the_model() {
    assert_eq!(
        check_drive_backend_model(&fake(Fault::None, false)),
        Ok(3906)
    );
    assert_eq!(
        check_drive_backend_model(&fake(Fault::None, true)),
        Ok(3906)
    );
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
            Ok(3906),
            "{fault:?}"
        );
    }
}
