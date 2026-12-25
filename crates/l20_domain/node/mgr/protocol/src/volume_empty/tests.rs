use prost::Message;

use super::*;
use crate::proto::ExecutionFence;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
const OPERATION: &str = "00000000-0000-4000-8000-00000000000a";
const HIGHEST: u64 = i64::MAX as u64;

fn request() -> EmptySandboxVolumeRequest {
    EmptySandboxVolumeRequest {
        sandbox_id: SANDBOX.into(),
        volume_id: VOLUME.into(),
        operation_id: OPERATION.into(),
        counter: 1,
        execution_fence: Some(ExecutionFence::default()),
    }
}

type Change = fn(&mut EmptySandboxVolumeRequest);

#[test]
fn a_malformed_request_to_empty_is_refused_by_its_field() {
    use VolumeEmptyRequestError as E;

    let refused: [(Change, E); 8] = [
        (|r| r.sandbox_id = "sandbox".into(), E::SandboxId),
        (|r| r.volume_id = OPERATION.to_uppercase(), E::VolumeId),
        (|r| r.volume_id.truncate(35), E::VolumeId),
        (|r| r.operation_id = "op-1".into(), E::OperationId),
        (
            |r| r.operation_id = OPERATION.to_uppercase(),
            E::OperationId,
        ),
        (|r| r.counter = 0, E::Counter),
        (|r| r.counter = HIGHEST + 1, E::Counter),
        (|r| r.execution_fence = None, E::MissingExecutionFence),
    ];
    for (change, error) in refused {
        let mut request = request();
        change(&mut request);
        assert_eq!(request.validate(), Err(error), "{request:?}");
    }
}

#[test]
fn a_request_to_empty_passes_with_the_lowest_and_the_highest_counter() {
    for counter in [1, HIGHEST] {
        let request = EmptySandboxVolumeRequest {
            counter,
            ..request()
        };
        assert_eq!(request.validate(), Ok(()), "{counter}");
    }
}

#[test]
fn only_emptied_says_emptied_and_only_a_failure_says_nothing_changed() {
    // Every outcome, and a number with no name.
    for outcome in (0..=7).chain([99]) {
        for nothing_changed in [false, true] {
            let answer = EmptySandboxVolumeResponse {
                outcome,
                nothing_changed,
            };
            assert_eq!(answer.emptied(), outcome == 1, "{answer:?}");
            assert_eq!(
                answer.nothing_changed(),
                outcome == 2 && nothing_changed,
                "{answer:?}"
            );
        }
    }
}

#[test]
fn the_empty_messages_keep_their_field_and_outcome_numbers() {
    let request = EmptySandboxVolumeRequest {
        sandbox_id: "s".into(),
        volume_id: "v".into(),
        operation_id: "o".into(),
        counter: 7,
        execution_fence: Some(ExecutionFence::default()),
    };
    // Each field's tag byte is its number and wire type.
    assert_eq!(
        request.encode_to_vec(),
        [
            0x0a, 1, b's', 0x12, 1, b'v', 0x1a, 1, b'o', 0x20, 7, 0x2a, 0
        ]
    );
    let response = EmptySandboxVolumeResponse {
        outcome: 2,
        nothing_changed: true,
    };
    assert_eq!(response.encode_to_vec(), [0x08, 2, 0x10, 1]);

    let names = [
        "OUTCOME_UNSPECIFIED",
        "OUTCOME_VOLUME_EMPTIED",
        "OUTCOME_EMPTY_FAILED",
        "OUTCOME_EMPTY_OUTCOME_UNKNOWN",
        "OUTCOME_EMPTY_UNSUPPORTED",
        "OUTCOME_EXECUTION_SUPERSEDED",
        "OUTCOME_SANDBOX_NOT_STOPPED",
        "OUTCOME_COUNTER_NOT_HIGHER",
    ];
    for (number, name) in (0..).zip(names) {
        assert_eq!(
            Outcome::try_from(number).map(|outcome| outcome.as_str_name()),
            Ok(name)
        );
    }
    assert_eq!(Outcome::try_from(8).ok(), None);
}

// The sandbox ID in upper case and a huge ID are refused. A field from a
// newer client does not break this build's decoding.
#[test]
fn odd_empty_ids_are_refused_and_a_newer_field_is_ignored() {
    use VolumeEmptyRequestError as E;

    for sandbox_id in [SANDBOX.to_uppercase(), "a".repeat(1 << 20), String::new()] {
        let odd = EmptySandboxVolumeRequest {
            sandbox_id,
            ..request()
        };
        assert_eq!(odd.validate(), Err(E::SandboxId));
    }
    let mut bytes = request().encode_to_vec();
    // Field 15, a varint.
    bytes.extend([0x78, 1]);
    assert_eq!(
        EmptySandboxVolumeRequest::decode(bytes.as_slice()),
        Ok(request())
    );
}
