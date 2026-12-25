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
        serve_counter: 1,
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
        vec![tested(VOLUME, 1), tested(OTHER, 15)],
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
    for code in 0..=14 {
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
    for code in (0..=14).filter(|&code| code != i32::from(VolumeSealCode::FlushFailed)) {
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
    for code in (0..=14).filter(|&code| code != flush_failed) {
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
    let entry = |sandbox_id: String, index, state| UnstoredVolume {
        sandbox_id,
        volume_id: volume(index),
        state,
    };
    let other = SandboxId::new().to_string();
    let clear = ListUnstoredSandboxVolumesResponse {
        node_boot: BOOT.into(),
        outcome: list_unstored_sandbox_volumes_response::Outcome::Answered.into(),
        volumes: vec![entry(other.clone(), 1, 1), entry(other.clone(), 2, 2)],
        unreadable_records: 0,
        complete: true,
    };
    assert!(clear.nothing_left(sandbox, BOOT));

    let mut cases = vec![clear.clone(); 8];
    cases[0].complete = false;
    cases[1].unreadable_records = 1;
    cases[2].volumes.push(entry(SANDBOX.into(), 1, 2));
    cases[3].volumes.push(entry(other.clone(), 3, 0));
    cases[4].volumes.push(entry(other.clone(), 3, 3));
    cases[5].volumes.push(entry(String::new(), 1, 1));
    cases[6].volumes = (0..=MAX_LISTED_UNSTORED_VOLUMES)
        .map(|index| entry(other.clone(), index, 1))
        .collect();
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
    full.volumes = (0..MAX_LISTED_UNSTORED_VOLUMES)
        .map(|index| entry(other.clone(), index, 1))
        .collect();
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

fn clear_list() -> ListUnstoredSandboxVolumesResponse {
    ListUnstoredSandboxVolumesResponse {
        node_boot: BOOT.into(),
        outcome: list_unstored_sandbox_volumes_response::Outcome::Answered.into(),
        volumes: Vec::new(),
        unreadable_records: 0,
        complete: true,
    }
}

fn unstored_entry(sandbox_id: &str, volume_id: &str, state: i32) -> UnstoredVolume {
    UnstoredVolume {
        sandbox_id: sandbox_id.into(),
        volume_id: volume_id.into(),
        state,
    }
}

/// No text but the boot the caller holds, in its one form, proves that
/// nothing is owed or left. The nil UUID has the form.
#[test]
fn no_text_but_the_held_boot_proves_nothing_owed() {
    let sandbox: SandboxId = SANDBOX.parse().expect("sandbox id");
    let proofs = |answered_boot: &str, held_boot: &str| {
        let mut rows = rows_answer(VolumeSealCode::Ok, true);
        rows.node_boot = answered_boot.into();
        let mut list = clear_list();
        list.node_boot = answered_boot.into();
        (
            rows.nothing_owed(VOLUME, held_boot),
            list.nothing_left(sandbox, held_boot),
        )
    };
    assert_eq!(proofs(BOOT, BOOT), (true, true));

    let nil = "00000000-0000-0000-0000-000000000000";
    let malformed = [
        String::new(),
        "0".to_owned(),
        format!("{BOOT}\0"),
        format!(" {BOOT}"),
        format!("urn:uuid:{BOOT}"),
        format!("{{{BOOT}}}"),
        BOOT.replace('-', "\u{2010}"),
    ];
    for text in &malformed {
        assert_eq!(proofs(text, BOOT), (false, false), "answered {text:?}");
        assert_eq!(proofs(BOOT, text), (false, false), "held {text:?}");
        assert_eq!(proofs(text, text), (false, false), "both {text:?}");
    }
    for text in [nil, OTHER_BOOT] {
        assert_eq!(proofs(text, BOOT), (false, false), "answered {text:?}");
    }
    assert_eq!(proofs(nil, nil), (true, true), "the nil UUID has the form");
}

/// An answer with no volume is read, and proves nothing for any
/// volume.
#[test]
fn an_answer_with_no_volume_proves_nothing_owed_for_any_volume() {
    let mut rows = rows_answer(VolumeSealCode::Ok, true);
    rows.volumes.clear();
    assert_eq!(rows.answered(), Some(&[][..]));
    assert!(rows.same_boot(BOOT));
    assert!(!rows.nothing_owed(VOLUME, BOOT));

    let mut seal = seal_answer(sealed_volume(VolumeSealCode::Ok));
    seal.volumes.clear();
    assert_eq!(seal.answered(), Some(&[][..]));
    assert!(seal.same_boot(BOOT));
    assert_eq!(seal.value_to_record(VOLUME), None);
    assert_eq!(seal.made_layer_size_bytes(VOLUME), None);
}

/// Only OK proves anything at rows and seal, and a number with no name
/// is no answer.
#[test]
fn every_code_but_ok_owes_and_every_unknown_number_is_no_answer() {
    for code in (-1..=15).chain([i32::MAX]) {
        let mut rows = rows_answer(VolumeSealCode::Ok, true);
        rows.volumes[0].code = code;
        let mut seal = seal_answer(sealed_volume(VolumeSealCode::Ok));
        seal.volumes[0].code = code;
        assert_eq!(rows.nothing_owed(VOLUME, BOOT), code == 1, "{code}");
        assert_eq!(seal.value_to_record(VOLUME).is_some(), code == 1, "{code}");
        let known = (1..=14).contains(&code);
        assert_eq!(rows.answered().is_some(), known, "rows {code}");
        assert_eq!(seal.answered().is_some(), known, "seal {code}");
    }
}

/// A code that the call cannot give is read, and is never a yes.
#[test]
fn a_code_of_another_kind_or_call_is_never_a_yes() {
    let holding = VolumeSealCode::HoldingWrites;
    let seal = seal_answer(sealed_volume(holding));
    assert!(seal.answered().is_some());
    assert_eq!(seal.value_to_record(VOLUME), None);
    assert_eq!(seal.made_layer_size_bytes(VOLUME), None);
    assert!(!seal.flush_failed(VOLUME));
    let rows = rows_answer(holding, true);
    assert!(rows.answered().is_some());
    assert!(!rows.nothing_owed(VOLUME, BOOT));

    for code in [
        VolumeSealCode::FenceMismatch,
        VolumeSealCode::CheckpointExists,
    ] {
        let test = test_answer(vec![tested(VOLUME, code.into())]);
        assert!(test.answered().is_some(), "{code:?}");
        assert!(!test.may_seal(VOLUME), "{code:?}");
        assert!(!test.flush_failed(VOLUME), "{code:?}");
    }
}

/// A volume ID that does not have the wire's one form must not let a
/// second entry for the same volume hide behind the first.
#[test]
fn one_volume_in_two_spellings_is_not_a_whole_answer() {
    let lower = "0000000a-000b-400c-800d-00000000000f";
    let upper = lower.to_uppercase();
    let entry = |volume_id: &str, code: VolumeSealCode, done| VolumeRows {
        volume_id: volume_id.into(),
        code: code.into(),
        detail: String::new(),
        done,
    };
    let mut two = rows_answer(VolumeSealCode::Ok, true);
    two.volumes = vec![
        entry(lower, VolumeSealCode::Ok, true),
        entry(&upper, VolumeSealCode::UblkMgrFailed, false),
    ];
    let mut empty_id = rows_answer(VolumeSealCode::Ok, true);
    empty_id.volumes = vec![entry("", VolumeSealCode::Ok, true)];

    // (case, read as a whole answer, proves nothing owed for the volume)
    let got = [
        (
            "two spellings",
            two.answered().is_some(),
            two.nothing_owed(lower, BOOT),
        ),
        (
            "an empty volume_id",
            empty_id.answered().is_some(),
            empty_id.nothing_owed(lower, BOOT),
        ),
    ];
    assert_eq!(
        got,
        [
            ("two spellings", false, false),
            ("an empty volume_id", false, false)
        ]
    );
}

/// A list with an entry that no reader can tie to a volume, or with one
/// volume in two states, is not a known list.
#[test]
fn an_unstored_entry_with_no_readable_volume_makes_the_list_unknown() {
    let other = "019d84bd-280d-7331-99c6-b63377f3a3a9";
    let known = |volumes| {
        let mut list = clear_list();
        list.volumes = volumes;
        list.is_known()
    };
    assert!(known(vec![unstored_entry(other, VOLUME, 1)]));
    let got = [
        ("empty volume_id", known(vec![unstored_entry(other, "", 1)])),
        (
            "volume_id 'volume'",
            known(vec![unstored_entry(other, "volume", 1)]),
        ),
        (
            "one volume in two states",
            known(vec![
                unstored_entry(other, VOLUME, 1),
                unstored_entry(other, VOLUME, 2),
            ]),
        ),
    ];
    assert_eq!(
        got,
        [
            ("empty volume_id", false),
            ("volume_id 'volume'", false),
            ("one volume in two states", false)
        ]
    );
}

/// A sandbox's own entry blocks the proof in every spelling of its ID.
#[test]
fn an_entry_of_this_sandbox_in_any_spelling_is_left() {
    let sandbox: SandboxId = SANDBOX.parse().expect("sandbox id");
    for spelling in [
        SANDBOX.to_owned(),
        SANDBOX.to_uppercase(),
        format!("{{{SANDBOX}}}"),
        format!("urn:uuid:{SANDBOX}"),
        SANDBOX.replace('-', ""),
        format!("{SANDBOX}\n"),
    ] {
        let mut list = clear_list();
        list.volumes = vec![unstored_entry(&spelling, VOLUME, 2)];
        assert!(!list.nothing_left(sandbox, BOOT), "{spelling:?}");
    }
}

/// A point's name is 1 to 208 bytes of a plain name, `try_id` is
/// counted in bytes, and a seal takes at most one point.
#[test]
fn a_name_is_1_to_208_bytes_and_an_artifact_is_never_a_name() {
    use VolumeSealRequestError as E;

    let named = |name: &str| {
        let mut request = point_seal();
        request.checkpoint_name = Some(name.into());
        request.validate()
    };
    for length in [1, 208] {
        assert_eq!(named(&"n".repeat(length)), Ok(()), "{length}");
    }
    for length in [0, 209, 255, 256] {
        assert_eq!(
            named(&"n".repeat(length)),
            Err(E::CheckpointName),
            "{length}"
        );
    }
    for name in [".", "..", "a/b", "a\0b", "caf\u{e9}"] {
        assert_eq!(named(name), Err(E::CheckpointName), "{name:?}");
    }

    let mut long_try = plain_seal();
    long_try.try_id = "\u{20ac}".repeat(22);
    assert_eq!(long_try.try_id.len(), 66);
    assert_eq!(long_try.validate(), Err(E::TryId));

    let mut both_empty = point_seal();
    both_empty.checkpoint_name = Some(String::new());
    both_empty.artifact_id = Some(String::new());
    assert_eq!(both_empty.validate(), Err(E::TwoPoints));
    assert_eq!(plain_seal().validate(), Ok(()));
}

/// A read of rows may ask for 30000 ms and not for 30001, by number,
/// so that a change of the constant is seen.
#[test]
fn a_read_of_rows_takes_30000_ms_and_not_30001_by_number() {
    let mut request = rows_request();
    request.wait_ms = 30_000;
    assert_eq!(request.validate(), Ok(()));
    request.wait_ms = 30_001;
    assert_eq!(request.validate(), Err(VolumeSealRequestError::Wait));
}

// Hand-written protobuf: a tag, then a varint or a length and its bytes.
fn varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn num_field(field: u64, value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    varint(field << 3, &mut out);
    varint(value, &mut out);
    out
}

fn bytes_field(field: u64, value: impl AsRef<[u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    varint((field << 3) | 2, &mut out);
    varint(value.as_ref().len() as u64, &mut out);
    out.extend_from_slice(value.as_ref());
    out
}

/// Every field of the eight messages sits at the number that the wire
/// text gives it, a `sandbox_id` that is not UTF-8 does not decode, and 2 is no
/// outcome of the list.
#[test]
fn the_wire_numbers_are_the_ones_of_the_text() {
    use prost::Message as _;

    let test_request = [bytes_field(1, "s"), num_field(2, 1)].concat();
    assert_eq!(
        TestSandboxVolumeSealRequest::decode(test_request.as_slice()).unwrap(),
        TestSandboxVolumeSealRequest {
            sandbox_id: "s".into(),
            flush: true,
        }
    );

    let tested_bytes = [bytes_field(1, "v"), num_field(2, 12), bytes_field(3, "d")].concat();
    let test_response = [num_field(1, 1), bytes_field(2, tested_bytes)].concat();
    assert_eq!(
        TestSandboxVolumeSealResponse::decode(test_response.as_slice()).unwrap(),
        TestSandboxVolumeSealResponse {
            outcome: 1,
            volumes: vec![VolumeSealTest {
                volume_id: "v".into(),
                code: 12,
                detail: "d".into(),
            }],
        }
    );

    // A seal with both points: the wire carries it, the check refuses it.
    let fence = [bytes_field(1, "e"), bytes_field(2, "p")].concat();
    let attach_bytes = [
        bytes_field(1, "v"),
        bytes_field(2, "o"),
        num_field(3, u64::MAX),
        num_field(4, 11),
    ]
    .concat();
    let seal_request = [
        bytes_field(1, "s"),
        bytes_field(2, "t"),
        bytes_field(3, "v"),
        bytes_field(3, "w"),
        bytes_field(4, "n"),
        bytes_field(5, fence),
        bytes_field(6, attach_bytes),
        bytes_field(7, "a"),
    ]
    .concat();
    assert_eq!(
        SealSandboxVolumesRequest::decode(seal_request.as_slice()).unwrap(),
        SealSandboxVolumesRequest {
            sandbox_id: "s".into(),
            try_id: "t".into(),
            volume_ids: vec!["v".into(), "w".into()],
            checkpoint_name: Some("n".into()),
            execution_fence: Some(ExecutionFence {
                execution_id: "e".into(),
                previous_id: Some("p".into()),
            }),
            attaches: vec![SealVolumeAttach {
                volume_id: "v".into(),
                attach_operation_id: "o".into(),
                attach_counter: u64::MAX,
                serve_counter: 11,
            }],
            artifact_id: Some("a".into()),
        }
    );

    let sealed_bytes = [
        bytes_field(1, "v"),
        num_field(2, 1),
        bytes_field(3, "d"),
        bytes_field(4, "l"),
        num_field(5, 1),
        num_field(6, 6),
        num_field(7, 7),
    ]
    .concat();
    let seal_response = [
        num_field(1, 5),
        bytes_field(2, sealed_bytes),
        bytes_field(3, "b"),
    ]
    .concat();
    assert_eq!(
        SealSandboxVolumesResponse::decode(seal_response.as_slice()).unwrap(),
        SealSandboxVolumesResponse {
            outcome: 5,
            volumes: vec![SealedVolume {
                volume_id: "v".into(),
                code: 1,
                detail: "d".into(),
                newest_layer_id: Some("l".into()),
                sealed: true,
                sealed_size_bytes: Some(6),
                save_counter: Some(7),
            }],
            node_boot: "b".into(),
        }
    );

    let rows_request_bytes = [
        bytes_field(1, "s"),
        bytes_field(2, "v"),
        num_field(3, 2),
        num_field(4, 9),
    ]
    .concat();
    assert_eq!(
        ReadSandboxVolumeRowsRequest::decode(rows_request_bytes.as_slice()).unwrap(),
        ReadSandboxVolumeRowsRequest {
            sandbox_id: "s".into(),
            volume_ids: vec!["v".into()],
            level: 2,
            wait_ms: 9,
        }
    );

    let rows_bytes = [
        bytes_field(1, "v"),
        num_field(2, 1),
        bytes_field(3, "d"),
        num_field(4, 1),
    ]
    .concat();
    let rows_response = [
        num_field(1, 1),
        bytes_field(2, rows_bytes),
        bytes_field(3, "b"),
    ]
    .concat();
    assert_eq!(
        ReadSandboxVolumeRowsResponse::decode(rows_response.as_slice()).unwrap(),
        ReadSandboxVolumeRowsResponse {
            outcome: 1,
            volumes: vec![VolumeRows {
                volume_id: "v".into(),
                code: 1,
                detail: "d".into(),
                done: true,
            }],
            node_boot: "b".into(),
        }
    );

    assert!(
        crate::proto::ListUnstoredSandboxVolumesRequest {}
            .encode_to_vec()
            .is_empty()
    );
    let entry_bytes = [bytes_field(1, "s"), bytes_field(2, "v"), num_field(3, 2)].concat();
    let list_response = [
        num_field(1, 1),
        bytes_field(2, entry_bytes),
        num_field(3, 3),
        num_field(4, 1),
        bytes_field(5, "b"),
    ]
    .concat();
    assert_eq!(
        ListUnstoredSandboxVolumesResponse::decode(list_response.as_slice()).unwrap(),
        ListUnstoredSandboxVolumesResponse {
            outcome: 1,
            volumes: vec![unstored_entry("s", "v", 2)],
            unreadable_records: 3,
            complete: true,
            node_boot: "b".into(),
        }
    );

    let not_utf8 = bytes_field(1, [0xff]);
    TestSandboxVolumeSealRequest::decode(not_utf8.as_slice()).unwrap_err();
    SealSandboxVolumesRequest::decode(not_utf8.as_slice()).unwrap_err();
    ReadSandboxVolumeRowsRequest::decode(not_utf8.as_slice()).unwrap_err();

    let two = ListUnstoredSandboxVolumesResponse::decode(num_field(1, 2).as_slice()).unwrap();
    assert_eq!(
        two.outcome(),
        list_unstored_sandbox_volumes_response::Outcome::Unspecified
    );
}

/// One volume answered twice, in the same spelling, makes no answer of
/// a test, a seal or a read of rows.
#[test]
fn the_same_volume_twice_is_not_read_whole() {
    let test = test_answer(vec![tested(VOLUME, 1), tested(VOLUME, 4)]);
    assert_eq!(test.answered(), None);
    assert!(!test.may_seal(VOLUME));

    let mut seal = seal_answer(sealed_volume(VolumeSealCode::Ok));
    seal.volumes
        .push(sealed_volume(VolumeSealCode::UblkMgrFailed));
    assert_eq!(seal.answered(), None);
    assert_eq!(seal.value_to_record(VOLUME), None);

    let mut rows = rows_answer(VolumeSealCode::Ok, true);
    let again = rows.volumes[0].clone();
    rows.volumes.push(again);
    assert_eq!(rows.answered(), None);
    assert!(!rows.nothing_owed(VOLUME, BOOT));
}

/// A node that could not read a record proves nothing is left for no
/// sandbox, also when its list is empty and says complete.
#[test]
fn an_unreadable_record_means_something_may_be_left() {
    let sandbox: SandboxId = SANDBOX.parse().expect("sandbox id");
    let mut list = clear_list();
    assert!(list.nothing_left(sandbox, BOOT));
    for unreadable_records in [1, u32::MAX] {
        list.unreadable_records = unreadable_records;
        assert!(list.volumes.is_empty() && list.complete);
        assert!(!list.nothing_left(sandbox, BOOT), "{unreadable_records}");
    }
}

/// Proto3 sends no field for 0, so an absent serve number and 0 are one request.
#[test]
fn an_attach_with_no_serve_number_is_a_malformed_request() {
    let mut request = point_seal();
    request.attaches = vec![SealVolumeAttach {
        volume_id: VOLUME.into(),
        attach_operation_id: "op-attach".into(),
        attach_counter: 1,
        ..Default::default()
    }];
    assert_eq!(
        request.validate().map_err(|error| error.to_string()),
        Err("an attach has no serve_counter".to_owned())
    );
}

#[test]
fn another_serve_is_read_and_proves_nothing() {
    let code = VolumeSealCode::ServeMismatch;
    assert_eq!(i32::from(code), 13);

    let test = test_answer(vec![tested(VOLUME, code.into())]);
    assert!(test.answered().is_some());
    assert!(!test.may_seal(VOLUME));
    assert!(!test.flush_failed(VOLUME));

    let seal = seal_answer(sealed_volume(code));
    assert!(seal.answered().is_some());
    assert_eq!(seal.value_to_record(VOLUME), None);
    assert_eq!(seal.made_layer_size_bytes(VOLUME), None);
    assert!(!seal.flush_failed(VOLUME));

    let rows = rows_answer(code, true);
    assert!(rows.answered().is_some());
    assert!(!rows.nothing_owed(VOLUME, BOOT));
}

/// An attach names a volume, so a call takes no more of them than volumes, also
/// when `volume_ids` is empty and names none.
#[test]
fn a_seal_takes_no_more_attaches_than_volumes() {
    let seal_with = |count: usize| SealSandboxVolumesRequest {
        volume_ids: Vec::new(),
        attaches: (0..count).map(|index| attach(&volume(index))).collect(),
        ..point_seal()
    };
    assert_eq!(seal_with(8).validate(), Ok(()));
    assert_eq!(
        seal_with(9).validate(),
        Err(VolumeSealRequestError::VolumeCount)
    );
}

#[test]
fn a_volume_listed_under_two_spellings_of_its_sandbox_is_unknown() {
    let mut list = clear_list();
    list.volumes = vec![
        unstored_entry(SANDBOX, VOLUME, 1),
        unstored_entry(&SANDBOX.to_uppercase(), VOLUME, 2),
    ];
    assert!(!list.is_known());
}

/// A node and a client of different builds read a code by its number.
#[test]
fn each_seal_code_keeps_its_number() {
    let codes = [
        "UNSPECIFIED",
        "OK",
        "LAYER_LIMIT",
        "SEAL_TIMEOUT",
        "UBLK_MGR_FAILED",
        "NOT_HELD",
        "FENCE_MISMATCH",
        "SANDBOX_NOT_PAUSED",
        "CHECKPOINT_EXISTS",
        "POINT_FAILED",
        "POINTS_UNSUPPORTED",
        "HOLDING_WRITES",
        "FLUSH_FAILED",
        "SERVE_MISMATCH",
        "UNDONE",
    ];
    for (number, code) in (0..).zip(codes) {
        let name = format!("VOLUME_SEAL_CODE_{code}");
        let read = VolumeSealCode::from_str_name(&name).map(|code| code as i32);
        assert_eq!(read, Some(number), "{name}");
    }
}

fn undone_volume(volume_id: &str) -> SealedVolume {
    SealedVolume {
        volume_id: volume_id.into(),
        sealed: false,
        sealed_size_bytes: None,
        ..sealed_volume(VolumeSealCode::Undone)
    }
}

#[test]
fn an_undone_seal_is_no_seal_and_lets_the_guest_go_on() {
    assert_eq!(i32::from(VolumeSealCode::Undone), 14);

    let mut answer = seal_answer(undone_volume(VOLUME));
    answer.volumes.push(SealedVolume {
        volume_id: OTHER.into(),
        ..sealed_volume(VolumeSealCode::Ok)
    });
    assert!(answer.seal_undone(VOLUME));
    assert_eq!(answer.value_to_record(VOLUME), None);
    assert_eq!(answer.made_layer_size_bytes(VOLUME), None);
    assert!(!answer.flush_failed(VOLUME));
    // The other volume of the call keeps its own answer.
    assert!(!answer.seal_undone(OTHER));
    assert!(answer.value_to_record(OTHER).is_some());

    let code = VolumeSealCode::Undone;
    assert!(!test_answer(vec![tested(VOLUME, code.into())]).may_seal(VOLUME));
    assert!(!rows_answer(code, true).nothing_owed(VOLUME, BOOT));
}

#[test]
fn only_a_whole_undone_answer_says_that_the_guest_may_go_on() {
    let undone = seal_answer(undone_volume(VOLUME));
    assert!(undone.seal_undone(VOLUME));
    assert!(!undone.seal_undone(OTHER));

    // A failed volume, and every other code.
    for code in (0..=15).filter(|&code| code != i32::from(VolumeSealCode::Undone)) {
        let mut answer = undone.clone();
        answer.volumes[0].code = code;
        assert!(!answer.seal_undone(VOLUME), "{code}");
    }
    for outcome in [0, 2, 3, 4, 5, 99] {
        let mut answer = undone.clone();
        answer.outcome = outcome;
        assert!(!answer.seal_undone(VOLUME), "{outcome}");
    }
    let mut sealed = undone.clone();
    sealed.volumes[0].sealed = true;
    assert!(!sealed.seal_undone(VOLUME));
    let mut sized = undone.clone();
    sized.volumes[0].sealed_size_bytes = Some(0);
    assert!(!sized.seal_undone(VOLUME));
}
