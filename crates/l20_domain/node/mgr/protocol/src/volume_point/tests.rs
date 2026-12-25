use super::*;
use crate::proto::ExecutionFence;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";

fn point_request() -> PointVolumeRequest {
    PointVolumeRequest {
        sandbox_id: SANDBOX.into(),
        volume_id: VOLUME.into(),
        checkpoint_name: "f-1m-20260101T000000Z".into(),
        attach_operation_id: "op-attach".into(),
        attach_counter: 0,
        execution_fence: Some(ExecutionFence::default()),
    }
}

fn restore_request(from: PointVolumeRequest) -> RestoreVolumePointRequest {
    RestoreVolumePointRequest {
        sandbox_id: from.sandbox_id,
        volume_id: from.volume_id,
        checkpoint_name: from.checkpoint_name,
        attach_operation_id: from.attach_operation_id,
        attach_counter: from.attach_counter,
        execution_fence: from.execution_fence,
    }
}

fn drop_request(names: &[String]) -> DropVolumePointsRequest {
    DropVolumePointsRequest {
        sandbox_id: SANDBOX.into(),
        volume_id: VOLUME.into(),
        checkpoint_names: names.to_vec(),
    }
}

fn names(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("name-{index}")).collect()
}

type Change = fn(&mut PointVolumeRequest);

#[test]
fn request_checks_refuse_a_malformed_request() {
    use VolumePointRequestError as E;

    let base = point_request();
    assert_eq!(base.validate(), Ok(()));
    assert_eq!(restore_request(base.clone()).validate(), Ok(()));

    let mut new_id = base.clone();
    new_id.sandbox_id = SandboxId::new().to_string();
    assert_eq!(new_id.validate(), Ok(()));

    let cases: [(Change, E); 12] = [
        (|r| r.sandbox_id.clear(), E::SandboxId),
        (|r| r.sandbox_id = r.sandbox_id.to_uppercase(), E::SandboxId),
        (
            |r| r.sandbox_id = r.sandbox_id.replace('-', ""),
            E::SandboxId,
        ),
        (
            |r| r.sandbox_id = format!("{{{}}}", r.sandbox_id),
            E::SandboxId,
        ),
        (|r| r.volume_id.clear(), E::VolumeId),
        (
            |r| r.volume_id = "0000000A-0000-4000-8000-000000000001".into(),
            E::VolumeId,
        ),
        (
            |r| r.volume_id = "00000000+0000-4000-8000-000000000001".into(),
            E::VolumeId,
        ),
        (|r| r.volume_id.push('0'), E::VolumeId),
        (|r| r.checkpoint_name.clear(), E::CheckpointName),
        (|r| r.checkpoint_name = "a/b".into(), E::CheckpointName),
        (
            |r| r.attach_operation_id.clear(),
            E::MissingAttachOperationId,
        ),
        (|r| r.execution_fence = None, E::MissingExecutionFence),
    ];
    for (change, error) in cases {
        let mut request = base.clone();
        change(&mut request);
        assert_eq!(request.validate(), Err(error), "{request:?}");
        assert_eq!(restore_request(request).validate(), Err(error));
    }

    let dropped = drop_request(&names(2));
    assert_eq!(dropped.validate(), Ok(()));
    let mut bad_sandbox = dropped.clone();
    bad_sandbox.sandbox_id = "sandbox".into();
    assert_eq!(bad_sandbox.validate(), Err(E::SandboxId));
    let mut bad_volume = dropped;
    bad_volume.volume_id = "volume".into();
    assert_eq!(bad_volume.validate(), Err(E::VolumeId));
    let bad_name = drop_request(&["ok".into(), "..".into()]);
    assert_eq!(bad_name.validate(), Err(E::CheckpointName));

    let list = |sandbox_id: &str| {
        ListSandboxVolumesRequest {
            sandbox_id: sandbox_id.into(),
        }
        .validate()
    };
    assert_eq!(list(SANDBOX), Ok(()));
    assert_eq!(list(""), Err(E::SandboxId));
}

#[test]
fn each_request_error_names_what_is_wrong() {
    use VolumePointRequestError as E;

    for (error, named) in [
        (E::SandboxId, "sandbox_id"),
        (E::VolumeId, "volume_id"),
        (E::CheckpointName, "checkpoint name"),
        (E::MissingAttachOperationId, "attach_operation_id"),
        (E::MissingExecutionFence, "execution_fence"),
        (E::CheckpointNameCount, "checkpoint names"),
        (E::DuplicateCheckpointName, "twice"),
    ] {
        assert!(error.to_string().contains(named), "{error:?}: {error}");
    }
}

#[test]
fn a_point_name_has_at_most_208_bytes() {
    let mut request = point_request();
    request.checkpoint_name = "a".repeat(208);
    assert_eq!(request.validate(), Ok(()));
    assert_eq!(drop_request(&["a".repeat(208)]).validate(), Ok(()));
    request.checkpoint_name.push('a');
    assert_eq!(
        request.validate(),
        Err(VolumePointRequestError::CheckpointName)
    );
    assert_eq!(
        drop_request(&["a".repeat(209)]).validate(),
        Err(VolumePointRequestError::CheckpointName)
    );
}

#[test]
fn a_drop_takes_1_to_64_names_and_none_twice() {
    use VolumePointRequestError as E;

    assert_eq!(drop_request(&names(1)).validate(), Ok(()));
    assert_eq!(drop_request(&names(64)).validate(), Ok(()));
    for count in [0, 65] {
        assert_eq!(
            drop_request(&names(count)).validate(),
            Err(E::CheckpointNameCount),
            "{count}"
        );
    }
    assert_eq!(
        drop_request(&["a".into(), "b".into(), "a".into()]).validate(),
        Err(E::DuplicateCheckpointName)
    );
}

fn evidence(no_point: bool, disk_not_replaced: bool) -> Option<VolumePointEvidence> {
    Some(VolumePointEvidence {
        no_point,
        disk_not_replaced,
    })
}

#[test]
fn evidence_false_or_absent_proves_nothing() {
    // 0 to 8 are the outcomes of this build; 99 is one from a newer node.
    for outcome in (0..=8).chain([99]) {
        let failed_take = outcome == point_volume_response::Outcome::PointFailed as i32;
        let failed_restore =
            outcome == restore_volume_point_response::Outcome::RestoreFailed as i32;
        for proof in [
            None,
            evidence(false, false),
            evidence(true, false),
            evidence(false, true),
        ] {
            let taken = PointVolumeResponse {
                outcome,
                save_counter: None,
                evidence: proof,
            };
            let restored = RestoreVolumePointResponse {
                outcome,
                save_counter: None,
                evidence: proof,
            };
            assert_eq!(
                taken.no_point_left(),
                failed_take && proof == evidence(true, false),
                "{outcome} {proof:?}"
            );
            assert_eq!(
                restored.disk_not_replaced(),
                failed_restore && proof == evidence(false, true),
                "{outcome} {proof:?}"
            );
        }
        let dropped = DropVolumePointsResponse { outcome };
        assert_eq!(
            dropped.points_dropped(),
            outcome == drop_volume_points_response::Outcome::PointsDropped as i32,
            "{outcome}"
        );
    }
}

#[test]
fn taken_or_restored_without_a_number_is_no_proof() {
    for outcome in (0..=8).chain([99]) {
        for save_counter in [None, Some(0), Some(7)] {
            let taken = PointVolumeResponse {
                outcome,
                save_counter,
                evidence: None,
            };
            let restored = RestoreVolumePointResponse {
                outcome,
                save_counter,
                evidence: None,
            };
            let proven = |wanted: i32| save_counter.filter(|_| outcome == wanted);
            assert_eq!(
                taken.taken_save_counter(),
                proven(point_volume_response::Outcome::PointTaken as i32),
                "{outcome} {save_counter:?}"
            );
            assert_eq!(
                restored.restored_save_counter(),
                proven(restore_volume_point_response::Outcome::PointRestored as i32),
                "{outcome} {save_counter:?}"
            );
        }
    }
}

#[test]
fn only_a_listed_answer_within_its_bounds_is_a_list() {
    let answer = |outcome: i32, point_names: usize| ListSandboxVolumesResponse {
        outcome,
        volumes: vec![
            SandboxVolume::default(),
            SandboxVolume {
                point_names: names(point_names),
                ..Default::default()
            },
        ],
    };
    let listed = list_sandbox_volumes_response::Outcome::Listed as i32;
    assert_eq!(answer(listed, 256).listed().map(<[_]>::len), Some(2));
    assert_eq!(answer(listed, 257).listed(), None);
    for outcome in [0, 2, 3, 99] {
        assert_eq!(answer(outcome, 0).listed(), None, "{outcome}");
    }
    let empty = ListSandboxVolumesResponse {
        outcome: listed,
        volumes: Vec::new(),
    };
    assert_eq!(empty.listed(), Some(&[][..]));
}
