use super::*;
use pplx_space_metrics_emit::test_capture::{CapturedValue, capture_values_guard};
use uuid::Uuid;

fn sid() -> SandboxId {
    SandboxId::from_uuid(Uuid::parse_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap())
}

fn named<'a>(values: &'a [CapturedValue], name: &str) -> Vec<&'a CapturedValue> {
    values.iter().filter(|value| value.name == name).collect()
}

fn has_tag(value: &CapturedValue, tag: &str) -> bool {
    value.tags.iter().any(|t| t == tag)
}

#[test]
fn steps_are_emitted_once_with_the_final_kind_and_outcome() {
    let capture = capture_values_guard();
    let timings = PrepareTimings::start(Method::EncryptedVolume, sid());
    timings
        .step(Step::DekFetch)
        .finish(Ok::<_, ()>(()))
        .unwrap();
    timings.set_kind_if_unset(Kind::Restore);
    // A restore reopens what it staged; `restore` must stay the kind.
    timings.set_kind_if_unset(Kind::Reopen);
    let mut loop_attach = timings.step(Step::LoopAttach);
    loop_attach.set_mode(Mode::Buffered);
    loop_attach.succeeded();
    timings
        .step(Step::LuksOpen)
        .finish(Err::<(), _>("open failed"))
        .unwrap_err();
    timings.finish(&Err::<(), _>("open failed"));
    drop(timings);

    let values = capture.finish();
    let steps = named(&values, "node_mgr.device_prepare.step_ms");
    assert_eq!(steps.len(), 3, "{values:?}");
    for step in &steps {
        assert!(has_tag(step, "method:PrepareEncryptedVolume"), "{step:?}");
        assert!(has_tag(step, "kind:restore"), "{step:?}");
    }
    assert!(has_tag(steps[0], "step:dek_fetch") && has_tag(steps[0], "outcome:succeeded"));
    assert!(has_tag(steps[1], "step:loop_attach") && has_tag(steps[1], "mode:buffered"));
    assert!(has_tag(steps[2], "step:luks_open") && has_tag(steps[2], "outcome:failed"));
    let total = named(&values, "node_mgr.device_prepare.total_ms");
    assert_eq!(total.len(), 1, "{values:?}");
    assert!(has_tag(total[0], "outcome:failed") && has_tag(total[0], "kind:restore"));
    // Tags stay low-cardinality: never the sandbox ID.
    let sandbox = sid().to_string();
    assert!(
        values
            .iter()
            .all(|value| value.tags.iter().all(|tag| !tag.contains(&sandbox))),
        "{values:?}"
    );
}

#[test]
fn unfinished_prepare_and_step_report_cancelled() {
    let capture = capture_values_guard();
    let timings = PrepareTimings::start(Method::EncryptedRootfs, sid());
    drop(timings.step(Step::DeviceStackLock));
    drop(timings);

    let values = capture.finish();
    let steps = named(&values, "node_mgr.device_prepare.step_ms");
    assert_eq!(steps.len(), 1, "{values:?}");
    assert!(has_tag(steps[0], "outcome:cancelled") && has_tag(steps[0], "kind:unknown"));
    let total = named(&values, "node_mgr.device_prepare.total_ms");
    assert!(has_tag(total[0], "outcome:cancelled"), "{values:?}");
}

#[test]
fn detached_recorder_emits_nothing() {
    let capture = capture_values_guard();
    let timings = PrepareTimings::detached(Method::EncryptedRootfs);
    timings.step(Step::Mkfs).succeeded();
    timings.finish(&Ok::<_, ()>(()));
    drop(timings);
    assert!(capture.finish().is_empty());
}

#[test]
fn stage_phases_become_sub_steps_with_copy_mode_and_extents() {
    let capture = capture_values_guard();
    let timings = PrepareTimings::start(Method::EncryptedRootfs, sid());
    timings.set_kind(Kind::Restore);
    record_stage(
        &timings,
        &crate::contained_copy::StageTimings {
            copy: Some(Duration::from_millis(5)),
            reflinked: false,
            fsync: Some(Duration::from_millis(7)),
            rename: Some(Duration::from_millis(1)),
            trash: None,
            old_inode_release: Some(Duration::from_millis(2)),
            source_extents: Some(123_456),
            replaced_extents: Some(42),
            succeeded: true,
        },
    );
    timings.finish(&Ok::<_, ()>(()));
    drop(timings);

    let values = capture.finish();
    let steps = named(&values, "node_mgr.device_prepare.step_ms");
    let names: Vec<_> = steps
        .iter()
        .map(|value| {
            value
                .tags
                .iter()
                .find(|t| t.starts_with("step:"))
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(
        names,
        [
            "step:stage_copy",
            "step:stage_fsync",
            "step:stage_rename",
            "step:stage_old_inode_release"
        ]
    );
    assert!(has_tag(steps[0], "mode:byte_copy"), "{steps:?}");
    assert_eq!(steps[1].value, 7.0);
    let extents = named(&values, "node_mgr.device_prepare.stage_extents");
    assert_eq!(extents.len(), 2, "{values:?}");
    assert!(has_tag(extents[0], "file:source"), "{extents:?}");
    assert_eq!(extents[0].value, 123_456.0);
    assert!(has_tag(extents[1], "file:replaced"), "{extents:?}");
    assert_eq!(extents[1].value, 42.0);
    // Extent counts are values, never tags.
    assert!(
        values
            .iter()
            .all(|value| value.tags.iter().all(|t| !t.contains("123456")))
    );
}

#[test]
fn failed_stage_marks_only_the_last_phase_failed() {
    let timings = PrepareTimings::detached(Method::EncryptedVolume);
    record_stage(
        &timings,
        &crate::contained_copy::StageTimings {
            copy: Some(Duration::from_millis(5)),
            reflinked: true,
            fsync: Some(Duration::from_millis(7)),
            succeeded: false,
            ..Default::default()
        },
    );
    let samples = timings.state().samples.clone();
    assert_eq!(samples.len(), 2);
    assert_eq!(samples[0].mode, Some(Mode::Reflink));
    assert_eq!(samples[0].outcome, Outcome::Succeeded);
    assert_eq!(samples[1].outcome, Outcome::Failed);
}

#[test]
fn breakdown_lists_steps_with_modes_and_failures() {
    let samples = [
        Sample {
            step: Step::LifecyclePermit,
            mode: None,
            outcome: Outcome::Succeeded,
            duration: Duration::from_millis(3),
        },
        Sample {
            step: Step::LoopAttach,
            mode: Some(Mode::Direct),
            outcome: Outcome::Succeeded,
            duration: Duration::from_millis(12),
        },
        Sample {
            step: Step::Mount,
            mode: None,
            outcome: Outcome::Failed,
            duration: Duration::from_millis(1500),
        },
    ];
    assert_eq!(
        PrepareTimings::breakdown(&samples),
        "lifecycle_permit=3 loop_attach[direct]=12 mount=1500!"
    );
}
