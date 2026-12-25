use super::*;
use crate::proto::{ExecutionFence, SealVolumeAttach, UnstoredVolume};

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const BOOT: &str = "3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e";
const OTHER_BOOT: &str = "3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5f";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
const OTHER: &str = "00000000-0000-4000-8000-000000000002";

fn volume(index: usize) -> String {
    format!("00000000-0000-4000-8000-{index:012}")
}

fn attach(volume_id: &str) -> SealVolumeAttach {
    SealVolumeAttach {
        volume_id: volume_id.into(),
        attach_operation_id: "op-attach".into(),
        attach_counter: 0,
    }
}

fn plain_seal() -> SealSandboxVolumesRequest {
    SealSandboxVolumesRequest {
        sandbox_id: SANDBOX.into(),
        try_id: "try-1".into(),
        ..Default::default()
    }
}

fn point_seal() -> SealSandboxVolumesRequest {
    SealSandboxVolumesRequest {
        volume_ids: vec![VOLUME.into()],
        checkpoint_name: Some("f-1m-20260101T000000Z".into()),
        execution_fence: Some(ExecutionFence::default()),
        attaches: vec![attach(VOLUME)],
        ..plain_seal()
    }
}

fn rows_request() -> ReadSandboxVolumeRowsRequest {
    ReadSandboxVolumeRowsRequest {
        sandbox_id: SANDBOX.into(),
        volume_ids: vec![VOLUME.into()],
        level: read_sandbox_volume_rows_request::Level::Rows.into(),
        wait_ms: MAX_ROWS_WAIT_MS,
    }
}

type Change = fn(&mut SealSandboxVolumesRequest);

#[test]
fn request_checks_refuse_a_malformed_request() {
    use VolumeSealRequestError as E;

    assert_eq!(plain_seal().validate(), Ok(()));
    assert_eq!(point_seal().validate(), Ok(()));
    assert_eq!(
        TestSandboxVolumeSealRequest::default().validate(),
        Err(E::SandboxId)
    );

    let cases: [(Change, E); 12] = [
        (|r| r.sandbox_id = r.sandbox_id.to_uppercase(), E::SandboxId),
        (|r| r.volume_ids[0] = "volume".into(), E::VolumeId),
        (|r| r.attaches[0].volume_id = "volume".into(), E::VolumeId),
        (|r| r.try_id.clear(), E::TryId),
        (|r| r.try_id = "t".repeat(65), E::TryId),
        (|r| r.volume_ids.push(VOLUME.into()), E::DuplicateVolume),
        (
            |r| r.checkpoint_name = Some(String::new()),
            E::CheckpointName,
        ),
        (
            |r| r.checkpoint_name = Some("n".repeat(209)),
            E::CheckpointName,
        ),
        (|r| r.attaches.push(attach(VOLUME)), E::DuplicateAttach),
        (
            |r| r.attaches[0].attach_operation_id.clear(),
            E::MissingAttachOperationId,
        ),
        (|r| r.attaches.push(attach(OTHER)), E::AttachNotNamed),
        (
            |r| r.volume_ids = (0..9).map(volume).collect(),
            E::VolumeCount,
        ),
    ];
    for (change, expected) in cases {
        let mut request = point_seal();
        change(&mut request);
        assert_eq!(request.validate(), Err(expected), "{request:?}");
    }

    let mut longest = point_seal();
    longest.try_id = "t".repeat(64);
    assert_eq!(longest.validate(), Ok(()));
    // With no volume named, an attach may be for any volume.
    let mut every_volume = point_seal();
    every_volume.volume_ids.clear();
    every_volume.attaches.push(attach(OTHER));
    assert_eq!(every_volume.validate(), Ok(()));

    assert_eq!(rows_request().validate(), Ok(()));
    let mut stored = rows_request();
    stored.level = read_sandbox_volume_rows_request::Level::Stored.into();
    stored.wait_ms = 0;
    assert_eq!(stored.validate(), Ok(()));
    for level in [0, 3] {
        let mut request = rows_request();
        request.level = level;
        assert_eq!(request.validate(), Err(E::Level));
    }
    let mut long_wait = rows_request();
    long_wait.wait_ms = MAX_ROWS_WAIT_MS + 1;
    assert_eq!(long_wait.validate(), Err(E::Wait));
}

#[test]
fn a_test_passes_with_and_without_a_flush() {
    for flush in [false, true] {
        let test = TestSandboxVolumeSealRequest {
            sandbox_id: SANDBOX.into(),
            flush,
        };
        assert_eq!(test.validate(), Ok(()), "{flush}");
    }
}

#[test]
fn a_fence_and_attaches_come_only_with_a_checkpoint_name() {
    use VolumeSealRequestError as E;

    let mut named_without_fence = point_seal();
    named_without_fence.execution_fence = None;
    assert_eq!(
        named_without_fence.validate(),
        Err(E::MissingExecutionFence)
    );

    let mut fence_without_name = plain_seal();
    fence_without_name.execution_fence = Some(ExecutionFence::default());
    assert_eq!(
        fence_without_name.validate(),
        Err(E::UnexpectedExecutionFence)
    );

    let mut attach_without_name = plain_seal();
    attach_without_name.attaches = vec![attach(VOLUME)];
    assert_eq!(attach_without_name.validate(), Err(E::UnexpectedAttach));

    let mut named_without_attach = point_seal();
    named_without_attach.attaches.clear();
    assert_eq!(named_without_attach.validate(), Ok(()));
}

#[test]
fn a_seal_names_at_most_one_point() {
    use VolumeSealRequestError as E;

    let artifact = "019d84bd-280d-7331-99c6-b63377f3a3a3";
    let for_artifact = |artifact_id: &str| SealSandboxVolumesRequest {
        artifact_id: Some(artifact_id.into()),
        ..plain_seal()
    };
    assert_eq!(plain_seal().validate(), Ok(()));
    assert_eq!(point_seal().validate(), Ok(()));
    assert_eq!(for_artifact(artifact).validate(), Ok(()));

    let mut both = point_seal();
    both.artifact_id = Some(artifact.into());
    assert_eq!(both.validate(), Err(E::TwoPoints));
    // Two points are refused before either is looked at.
    both.artifact_id = Some(String::new());
    both.execution_fence = None;
    assert_eq!(both.validate(), Err(E::TwoPoints));

    let short: String = artifact.chars().take(35).collect();
    for wrong in [
        "",
        &short,
        &format!("{artifact}0"),
        &artifact.to_uppercase(),
        "g19d84bd-280d-7331-99c6-b63377f3a3a3",
        "019d84bd2-80d-7331-99c6-b63377f3a3a3",
    ] {
        assert_eq!(
            for_artifact(wrong).validate(),
            Err(E::ArtifactId),
            "{wrong:?}"
        );
    }

    let mut with_fence = for_artifact(artifact);
    with_fence.execution_fence = Some(ExecutionFence::default());
    assert_eq!(with_fence.validate(), Err(E::UnexpectedExecutionFence));
    let mut with_attach = for_artifact(artifact);
    with_attach.attaches = vec![attach(VOLUME)];
    assert_eq!(with_attach.validate(), Err(E::UnexpectedAttach));
}

#[test]
fn a_call_takes_8_volumes_and_none_twice() {
    use VolumeSealRequestError as E;

    let mut seal = plain_seal();
    let mut rows = rows_request();
    seal.volume_ids = (0..8).map(volume).collect();
    rows.volume_ids.clone_from(&seal.volume_ids);
    assert_eq!(seal.validate(), Ok(()));
    assert_eq!(rows.validate(), Ok(()));

    seal.volume_ids.push(volume(8));
    rows.volume_ids.push(volume(8));
    assert_eq!(seal.validate(), Err(E::VolumeCount));
    assert_eq!(rows.validate(), Err(E::VolumeCount));

    seal.volume_ids = vec![VOLUME.into(), VOLUME.into()];
    rows.volume_ids.clone_from(&seal.volume_ids);
    assert_eq!(seal.validate(), Err(E::DuplicateVolume));
    assert_eq!(rows.validate(), Err(E::DuplicateVolume));
}

fn tested(volume_id: &str, code: i32) -> VolumeSealTest {
    VolumeSealTest {
        volume_id: volume_id.into(),
        code,
        detail: String::new(),
    }
}

fn test_answer(volumes: Vec<VolumeSealTest>) -> TestSandboxVolumeSealResponse {
    TestSandboxVolumeSealResponse {
        outcome: test_sandbox_volume_seal_response::Outcome::Answered.into(),
        volumes,
    }
}

fn sealed_volume(code: VolumeSealCode) -> SealedVolume {
    SealedVolume {
        volume_id: VOLUME.into(),
        code: code.into(),
        detail: String::new(),
        newest_layer_id: Some("layer-1".into()),
        sealed: true,
        sealed_size_bytes: Some(4096),
        save_counter: Some(0),
    }
}

fn seal_answer(volume: SealedVolume) -> SealSandboxVolumesResponse {
    SealSandboxVolumesResponse {
        node_boot: BOOT.into(),
        outcome: seal_sandbox_volumes_response::Outcome::Answered.into(),
        volumes: vec![volume],
    }
}

fn rows_answer(code: VolumeSealCode, done: bool) -> ReadSandboxVolumeRowsResponse {
    ReadSandboxVolumeRowsResponse {
        node_boot: BOOT.into(),
        outcome: read_sandbox_volume_rows_response::Outcome::Answered.into(),
        volumes: vec![VolumeRows {
            volume_id: VOLUME.into(),
            code: code.into(),
            detail: String::new(),
            done,
        }],
    }
}

#[test]
fn only_a_whole_answer_is_read() {
    assert_eq!(test_answer(Vec::new()).answered().map(<[_]>::len), Some(0));
    let eight: Vec<_> = (0..8).map(|i| tested(&volume(i), 1)).collect();
    assert_eq!(
        test_answer(eight.clone()).answered().map(<[_]>::len),
        Some(8)
    );
    for code in 1..=12 {
        assert!(
            test_answer(vec![tested(VOLUME, code)]).answered().is_some(),
            "{code}"
        );
    }

    let mut nine = eight;
    nine.push(tested(&volume(8), 1));
    let unreadable = [
        nine,
        vec![tested(VOLUME, 1), tested(VOLUME, 1)],
        vec![tested(VOLUME, 1), tested(OTHER, 0)],
        vec![tested(VOLUME, 1), tested(OTHER, 13)],
    ];
    for volumes in unreadable {
        let answer = test_answer(volumes);
        assert_eq!(answer.answered(), None, "{answer:?}");
        assert!(!answer.may_seal(VOLUME));
    }

    // Unspecified, busy, unsupported, unknown and a number with no name.
    for outcome in [0, 2, 3, 4, 99] {
        let mut answer = test_answer(vec![tested(VOLUME, 1)]);
        answer.outcome = outcome;
        assert_eq!(answer.answered(), None, "{outcome}");
        assert!(!answer.may_seal(VOLUME));

        let mut answer = seal_answer(sealed_volume(VolumeSealCode::Ok));
        answer.outcome = outcome;
        assert_eq!(answer.answered(), None, "{outcome}");
        assert_eq!(answer.value_to_record(VOLUME), None);
        assert_eq!(answer.made_layer_size_bytes(VOLUME), None);

        let mut answer = rows_answer(VolumeSealCode::Ok, true);
        answer.outcome = outcome;
        assert_eq!(answer.answered(), None, "{outcome}");
        assert!(!answer.nothing_owed(VOLUME, BOOT));
    }
}

#[test]
fn only_ok_lets_a_volume_be_sealed() {
    for code in 0..=13 {
        let answer = test_answer(vec![tested(VOLUME, code)]);
        assert_eq!(answer.may_seal(VOLUME), code == 1, "{code}");
        assert!(!answer.may_seal(OTHER));
    }
}

#[test]
fn the_value_to_record_does_not_depend_on_sealed() {
    let made = seal_answer(sealed_volume(VolumeSealCode::Ok));
    let mut unchanged = made.clone();
    unchanged.volumes[0].sealed = false;
    let value = SealedValue {
        newest_layer_id: Some("layer-1"),
        save_counter: Some(0),
    };
    assert_eq!(made.value_to_record(VOLUME), Some(value));
    assert_eq!(unchanged.value_to_record(VOLUME), Some(value));
    assert_eq!(made.made_layer_size_bytes(VOLUME), Some(4096));
    assert_eq!(unchanged.made_layer_size_bytes(VOLUME), None);

    let mut bare = made.clone();
    bare.volumes[0].newest_layer_id = None;
    bare.volumes[0].save_counter = None;
    bare.volumes[0].sealed_size_bytes = None;
    assert_eq!(
        bare.value_to_record(VOLUME),
        Some(SealedValue {
            newest_layer_id: None,
            save_counter: None,
        })
    );
    assert_eq!(bare.made_layer_size_bytes(VOLUME), None);

    assert_eq!(made.value_to_record(OTHER), None);
    let failed = seal_answer(sealed_volume(VolumeSealCode::PointFailed));
    assert_eq!(failed.value_to_record(VOLUME), None);
    assert_eq!(failed.made_layer_size_bytes(VOLUME), None);
}

#[test]
fn only_its_own_code_says_that_a_flush_failed() {
    let failed = seal_answer(sealed_volume(VolumeSealCode::FlushFailed));
    assert!(failed.flush_failed(VOLUME));
    assert!(!failed.flush_failed(OTHER));
    for code in (0..=13).filter(|&code| code != i32::from(VolumeSealCode::FlushFailed)) {
        let mut answer = failed.clone();
        answer.volumes[0].code = code;
        assert!(!answer.flush_failed(VOLUME), "{code}");
    }
    for outcome in [0, 2, 3, 4, 5, 99] {
        let mut answer = failed.clone();
        answer.outcome = outcome;
        assert!(!answer.flush_failed(VOLUME), "{outcome}");
    }
}

#[test]
fn only_its_own_code_says_that_a_tests_flush_failed() {
    let flush_failed = i32::from(VolumeSealCode::FlushFailed);
    let failed = test_answer(vec![tested(VOLUME, flush_failed)]);
    assert!(failed.flush_failed(VOLUME));
    assert!(!failed.flush_failed(OTHER));
    for code in (0..=13).filter(|&code| code != flush_failed) {
        let answer = test_answer(vec![tested(VOLUME, code)]);
        assert!(!answer.flush_failed(VOLUME), "{code}");
    }
    for outcome in [0, 2, 3, 4, 99] {
        let mut answer = failed.clone();
        answer.outcome = outcome;
        assert!(!answer.flush_failed(VOLUME), "{outcome}");
    }
}

#[test]
fn rows_are_done_only_with_ok_and_done() {
    assert!(rows_answer(VolumeSealCode::Ok, true).nothing_owed(VOLUME, BOOT));
    assert!(!rows_answer(VolumeSealCode::Ok, true).nothing_owed(OTHER, BOOT));
    assert!(!rows_answer(VolumeSealCode::Ok, false).nothing_owed(VOLUME, BOOT));
    assert!(!rows_answer(VolumeSealCode::SealTimeout, true).nothing_owed(VOLUME, BOOT));
}

#[test]
fn only_a_complete_readable_list_proves_that_nothing_is_left() {
    let sandbox: SandboxId = SANDBOX.parse().expect("sandbox id");
    let entry = |sandbox_id: String, state| UnstoredVolume {
        sandbox_id,
        volume_id: VOLUME.into(),
        state,
    };
    let other = SandboxId::new().to_string();
    let clear = ListUnstoredSandboxVolumesResponse {
        node_boot: BOOT.into(),
        outcome: list_unstored_sandbox_volumes_response::Outcome::Answered.into(),
        volumes: vec![entry(other.clone(), 1), entry(other.clone(), 2)],
        unreadable_records: 0,
        complete: true,
    };
    assert!(clear.nothing_left(sandbox, BOOT));

    let mut cases = vec![clear.clone(); 8];
    cases[0].complete = false;
    cases[1].unreadable_records = 1;
    cases[2].volumes.push(entry(SANDBOX.into(), 2));
    cases[3].volumes.push(entry(other.clone(), 0));
    cases[4].volumes.push(entry(other.clone(), 3));
    cases[5].volumes.push(entry(String::new(), 1));
    cases[6].volumes = vec![entry(other.clone(), 1); MAX_LISTED_UNSTORED_VOLUMES + 1];
    cases[7].outcome = 0;
    for (index, answer) in cases.iter().enumerate() {
        assert!(!answer.nothing_left(sandbox, BOOT), "case {index}");
    }
    for outcome in [3, 4, 99] {
        let mut answer = clear.clone();
        answer.outcome = outcome;
        assert!(!answer.nothing_left(sandbox, BOOT), "{outcome}");
    }

    let mut full = clear;
    full.volumes = vec![entry(other, 1); MAX_LISTED_UNSTORED_VOLUMES];
    assert!(full.nothing_left(sandbox, BOOT));
}

// What a proof must say for a pair of the answer's boot and the held boot.
fn boot_cases() -> Vec<(String, String, bool)> {
    let upper = BOOT.to_uppercase();
    let short: String = BOOT.chars().take(35).collect();
    let long = format!("{BOOT}0");
    let mut cases = vec![
        (BOOT.into(), BOOT.into(), true),
        (OTHER_BOOT.into(), BOOT.into(), false),
        (String::new(), BOOT.into(), false),
        (BOOT.into(), String::new(), false),
        (upper.clone(), BOOT.into(), false),
    ];
    // Equal texts that do not have the form of a boot prove nothing either.
    for text in [String::new(), upper, short.clone(), long.clone()] {
        cases.push((text.clone(), text, false));
    }
    cases.push((short, BOOT.into(), false));
    cases.push((long, BOOT.into(), false));
    cases
}

#[test]
fn nothing_is_owed_only_in_the_boot_the_caller_holds() {
    for (answered_boot, held_boot, proves) in boot_cases() {
        let mut answer = rows_answer(VolumeSealCode::Ok, true);
        answer.node_boot.clone_from(&answered_boot);
        assert_eq!(
            answer.nothing_owed(VOLUME, &held_boot),
            proves,
            "{answered_boot:?} {held_boot:?}"
        );
        assert_eq!(answer.same_boot(&held_boot), proves);
    }
    for outcome in [0, 2, 3, 4, 99] {
        let mut answer = rows_answer(VolumeSealCode::Ok, true);
        answer.outcome = outcome;
        assert!(!answer.nothing_owed(VOLUME, BOOT), "{outcome}");
        assert!(!answer.same_boot(BOOT), "{outcome}");
    }
}

#[test]
fn nothing_is_left_only_in_the_boot_the_caller_holds() {
    let sandbox: SandboxId = SANDBOX.parse().expect("sandbox id");
    let clear = ListUnstoredSandboxVolumesResponse {
        node_boot: BOOT.into(),
        outcome: list_unstored_sandbox_volumes_response::Outcome::Answered.into(),
        volumes: Vec::new(),
        unreadable_records: 0,
        complete: true,
    };
    for (answered_boot, held_boot, proves) in boot_cases() {
        let mut answer = clear.clone();
        answer.node_boot.clone_from(&answered_boot);
        assert_eq!(
            answer.nothing_left(sandbox, &held_boot),
            proves,
            "{answered_boot:?} {held_boot:?}"
        );
        assert_eq!(answer.same_boot(&held_boot), proves);
    }
    for outcome in [0, 3, 4, 99] {
        let mut answer = clear.clone();
        answer.outcome = outcome;
        assert!(!answer.nothing_left(sandbox, BOOT), "{outcome}");
        assert!(!answer.same_boot(BOOT), "{outcome}");
    }
}

#[test]
fn a_seals_boot_is_read_only_from_an_answer_and_only_in_its_form() {
    let answer = seal_answer(sealed_volume(VolumeSealCode::Ok));
    assert_eq!(answer.node_boot(), Some(BOOT));
    assert!(answer.same_boot(BOOT));
    assert!(!answer.same_boot(OTHER_BOOT));
    for wrong in ["", "boot", &BOOT.to_uppercase()] {
        let mut answer = answer.clone();
        answer.node_boot = wrong.into();
        assert_eq!(answer.node_boot(), None, "{wrong:?}");
        assert!(!answer.same_boot(wrong), "{wrong:?}");
    }
    for outcome in [0, 2, 3, 4, 5, 99] {
        let mut answer = answer.clone();
        answer.outcome = outcome;
        assert_eq!(answer.node_boot(), None, "{outcome}");
        assert!(!answer.same_boot(BOOT), "{outcome}");
    }
}

#[test]
fn a_node_boot_is_a_lower_case_uuid_with_hyphens() {
    for (text, is_boot) in [
        (BOOT, true),
        ("00000000-0000-0000-0000-000000000000", true),
        ("ffffffff-ffff-ffff-ffff-ffffffffffff", true),
        ("", false),
        ("3f2b9c1e7-a4d-4e0b-9c55-0d1a2b3c4d5e", false),
        ("3f2b9c1e-7a4d-4e0b-9c5500d1a2b3c4d5e", false),
        ("3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d-e", false),
        ("3g2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e", false),
        ("3F2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e", false),
        ("3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5", false),
        ("3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e\n", false),
    ] {
        assert_eq!(is_node_boot(text), is_boot, "{text:?}");
    }
}
