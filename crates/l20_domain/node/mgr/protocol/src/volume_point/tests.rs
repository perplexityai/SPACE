use super::*;
use crate::proto::ExecutionFence;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
const OTHER_VOLUME: &str = "00000000-0000-4000-8000-000000000002";

fn entry(volume_id: &str, slot: u32, point_names: &[&str]) -> SandboxVolume {
    SandboxVolume {
        volume_id: volume_id.into(),
        slot,
        attach_operation_id: "op-attach".into(),
        path: format!("/volumes/{slot}"),
        point_names: point_names.iter().map(|&name| name.to_owned()).collect(),
        ..Default::default()
    }
}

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
    (0..count).map(|index| format!("name-{index:03}")).collect()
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
            entry(VOLUME, 0, &[]),
            SandboxVolume {
                point_names: names(point_names),
                ..entry(OTHER_VOLUME, 1, &[])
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

#[test]
fn a_listed_answer_that_breaks_a_rule_of_the_wire_is_no_list() {
    use VolumeListFault as F;

    let listed = |volumes| ListSandboxVolumesResponse {
        outcome: list_sandbox_volumes_response::Outcome::Listed.into(),
        volumes,
    };
    let good = listed(vec![
        entry(VOLUME, 0, &["A", "a", "b"]),
        entry(OTHER_VOLUME, 1, &["a"]),
    ]);
    assert_eq!(good.check_list(), Ok(()));
    assert_eq!(good.listed().map(<[_]>::len), Some(2));

    let upper = "00000000-0000-4000-8000-00000000000A";
    let longest = "a".repeat(MAX_POINT_CHECKPOINT_NAME_BYTES);
    let too_long = "a".repeat(MAX_POINT_CHECKPOINT_NAME_BYTES + 1);
    let fits = listed(vec![entry(VOLUME, 0, &[&longest])]);
    assert_eq!(fits.check_list(), Ok(()));

    let one = |names: &[&str]| vec![entry(VOLUME, 0, names)];
    let cases = [
        (vec![entry("", 0, &[])], F::MissingVolumeId),
        (vec![entry(upper, 0, &[])], F::VolumeId),
        (
            vec![entry(VOLUME, 0, &[]), entry(VOLUME, 1, &[])],
            F::DuplicateVolume,
        ),
        (
            vec![entry(VOLUME, 0, &[]), entry(OTHER_VOLUME, 0, &[])],
            F::DuplicateSlot,
        ),
        (
            vec![SandboxVolume {
                point_names: names(MAX_LISTED_POINT_NAMES + 1),
                ..entry(VOLUME, 0, &[])
            }],
            F::PointNameCount,
        ),
        (one(&["b", "a"]), F::PointNameOrder),
        (one(&["a", "a"]), F::DuplicatePointName),
        (one(&[&too_long]), F::PointNameLength),
        (one(&["a/b"]), F::PointName),
    ];
    for (volumes, fault) in cases {
        let answer = listed(volumes);
        assert_eq!(answer.check_list(), Err(fault));
        assert_eq!(answer.listed(), None, "{fault:?}");
    }

    // Only a LISTED answer has entries to check.
    let unreadable = ListSandboxVolumesResponse {
        outcome: list_sandbox_volumes_response::Outcome::ListUnreadable.into(),
        volumes: vec![entry("", 0, &[])],
    };
    assert_eq!(unreadable.check_list(), Ok(()));
}

fn listed_one(volume: SandboxVolume) -> ListSandboxVolumesResponse {
    ListSandboxVolumesResponse {
        outcome: list_sandbox_volumes_response::Outcome::Listed.into(),
        volumes: vec![entry(OTHER_VOLUME, 1, &[]), volume],
    }
}

#[test]
fn a_listed_entry_with_no_attach_operation_id_is_no_list() {
    let answer = listed_one(SandboxVolume {
        attach_operation_id: String::new(),
        ..entry(VOLUME, 0, &[])
    });
    assert_eq!(
        answer.check_list(),
        Err(VolumeListFault::MissingAttachOperationId)
    );
    assert_eq!(answer.listed(), None);
}

#[test]
fn a_listed_path_is_absolute_in_the_form_a_mount_keeps() {
    let at = |path: &str| {
        listed_one(SandboxVolume {
            path: path.to_owned(),
            ..entry(VOLUME, 0, &[])
        })
    };
    for path in ["/data", "/a/b c", "/..a/b..", "/a/.hidden"] {
        assert_eq!(at(path).check_list(), Ok(()), "{path:?}");
    }
    let long_part = format!("/{}", "a".repeat(256));
    for path in [
        "", "relative", "./a", "/", "//a", "/a//b", "/a/", "/.", "/a/./b", "/a/.", "/..",
        "/a/../b", "/a\nb", &long_part,
    ] {
        let answer = at(path);
        assert_eq!(answer.check_list(), Err(VolumeListFault::Path), "{path:?}");
        assert_eq!(answer.listed(), None, "{path:?}");
    }
}
