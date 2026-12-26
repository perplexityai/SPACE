use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use pplx_space_disk_record::{
    FailReason, Layer, LocalFile, MAX_LAYERS, NewWrite, Phase, RECORD_FILE, Record, RecordDir,
    RecordError,
};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::control::SealRefusal;
use crate::stand_in::{Rig, lock};
use crate::supervisor::Step;
use crate::{Error, Sealed, StopMode, Supervisor, VolumeSpec, VolumeState, Why};

/// The bytes that the stand-in appends for a seal.
const SEAL_BYTES: u64 = b"a made-up seal".len() as u64;

fn next(number: u128) -> NewWrite {
    NewWrite {
        id: Uuid::from_u128(number),
        data: format!("data-{number}"),
        index: format!("index-{number}"),
    }
}

/// A served volume whose guest has written.
async fn written(rig: &Rig) -> (Supervisor, VolumeSpec) {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    assert!(rig.host.stand_in(spec.id).guest_write());
    (supervisor, spec)
}

fn record(rig: &Rig, spec: &VolumeSpec) -> Record {
    rig.record(spec.id).unwrap()
}

/// Whether the record says the file of `spec` as a layer and `next(2001)` as
/// the write file.
fn switched(rig: &Rig, spec: &VolumeSpec) -> bool {
    let record = record(rig, spec);
    let layer = record.layers.last();
    record.coming_write.is_none()
        && record.write.id == next(2001).id
        && record.layers.len() == 1
        && layer.is_some_and(|layer| {
            let local = layer.local.as_ref().unwrap();
            layer.id == spec.write.id && local.file == spec.write.data && local.digest.is_none()
        })
}

fn takes_writes(rig: &Rig, spec: &VolumeSpec) -> bool {
    rig.host.stand_in(spec.id).guest_write()
}

fn asked(rig: &Rig, verb: &str) -> bool {
    rig.calls().iter().any(|call| call == verb)
}

fn old_length(rig: &Rig, spec: &VolumeSpec) -> u64 {
    let file = rig.config.directory_of(spec.id).join(&spec.write.data);
    std::fs::metadata(file).unwrap().len()
}

fn stop_at(supervisor: &Supervisor, step: Step) -> Arc<Notify> {
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((step, Arc::clone(&told)));
    told
}

/// Waits until the record of `spec` says no seal.
async fn ended(rig: &Rig, spec: &VolumeSpec) {
    let none = async {
        while record(rig, spec).held_seal.is_some() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(30), none).await.unwrap();
}

fn why<T: std::fmt::Debug>(answer: Result<T, Error>) -> Why {
    match answer {
        Err(Error::Refused { why, .. }) => why,
        other => panic!("{other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_switch_makes_the_write_file_a_layer_and_a_repeat_answers_the_same() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let first = supervisor.switch_write_file(spec.id, next(2001)).await;
    let first = first.unwrap();
    let (layer, length) = (spec.write.id, old_length(&rig, &spec));
    assert_eq!(first, Sealed::Layer { layer, length });
    assert!(switched(&rig, &spec), "{:?}", record(&rig, &spec));
    assert_eq!(record(&rig, &spec).held_seal, None);
    assert!(takes_writes(&rig, &spec));
    let again = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert_eq!(again.unwrap(), first);
    assert_eq!(record(&rig, &spec).layers.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_write_file_that_took_no_write_is_not_sealed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let before = record(&rig, &spec);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert_eq!(answer.unwrap(), Sealed::NothingWritten);
    assert_eq!(record(&rig, &spec), before);
    assert!(takes_writes(&rig, &spec));
    assert!(!asked(&rig, "seal_switch"));
}

#[tokio::test(start_paused = true)]
async fn nothing_written_is_answered_only_after_a_good_word_on_the_flushes() {
    // What the program says of a failed flush; no write was taken.
    for flush_failed in [Some(true), None] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        supervisor.serve(spec.clone()).await.unwrap();
        lock(&rig.host.stand_in(spec.id).health).flush_failed = flush_failed;
        let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
        if flush_failed.is_some() {
            let failed = Sealed::Failed(FailReason::FlushFailed);
            assert_eq!(answer.unwrap(), failed);
        } else {
            assert_eq!(why(answer), Why::FlushNotSaid);
            assert!(takes_writes(&rig, &spec));
        }
        assert!(!asked(&rig, "seal_switch"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_hold_that_says_nothing_of_writes_is_sealed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let program = rig.host.stand_in(spec.id);
    program.silent_on_writes.store(true, SeqCst);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(matches!(answer, Ok(Sealed::Layer { .. })), "{answer:?}");
}

#[tokio::test(start_paused = true)]
async fn a_supervisor_that_ends_after_any_step_leaves_a_seal_that_the_next_one_ends() {
    // The step, whether writes go on at once, and whether the seal is taken.
    for (step, goes_on, sealed) in [
        (Step::SealOpened, true, false),
        (Step::SealHeld, false, false),
        (Step::SealRecorded, false, true),
        (Step::SealSwitched, false, true),
        (Step::SealFinished, false, true),
        (Step::SealWentOn, true, true),
    ] {
        let rig = Rig::new();
        let (supervisor, spec) = written(&rig).await;
        let told = stop_at(&supervisor, step);
        let (one, id) = (supervisor.clone(), spec.id);
        // This call stays at the step for good, as if its process ended.
        let cut = tokio::spawn(async move { one.switch_write_file(id, next(2001)).await });
        told.notified().await;
        assert_eq!(takes_writes(&rig, &spec), goes_on, "{step:?}");

        let (after, _) = rig.opened().await;
        after.start().await.unwrap();
        ended(&rig, &spec).await;
        assert!(takes_writes(&rig, &spec), "{step:?}");
        assert_eq!(switched(&rig, &spec), sealed, "{step:?}");
        assert_eq!(record(&rig, &spec).coming_write, None, "{step:?}");
        assert_eq!(record(&rig, &spec).layers.len(), usize::from(sealed));
        cut.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_of_the_switch_leaves_writes_held_and_is_asked_again() {
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(500);
    let (supervisor, spec) = written(&rig).await;
    let program = rig.host.stand_in(spec.id);
    program.lost_switches.store(1, SeqCst);
    let before = old_length(&rig, &spec);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(matches!(answer, Err(Error::Control { .. })), "{answer:?}");
    // Past every limit, and nothing let the writes go on.
    assert!(!takes_writes(&rig, &spec));
    assert!(record(&rig, &spec).coming_write.is_some());
    assert!(!asked(&rig, "seal_go_on"));

    ended(&rig, &spec).await;
    assert!(switched(&rig, &spec), "{:?}", record(&rig, &spec));
    assert!(takes_writes(&rig, &spec));
    // One switch only.
    assert_eq!(old_length(&rig, &spec), before + SEAL_BYTES);
}

#[tokio::test(start_paused = true)]
async fn a_record_change_that_is_not_known_to_be_synced_sends_no_go_on() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let told = stop_at(&supervisor, Step::SealSwitched);
    let (one, id) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.switch_write_file(id, next(2001)).await });
    told.notified().await;
    supervisor.inner.fail_next_change.store(true, SeqCst);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let answer = call.await.unwrap();
    assert!(answer.is_err(), "{answer:?}");
    assert!(!asked(&rig, "seal_go_on"));
    assert!(!takes_writes(&rig, &spec));

    ended(&rig, &spec).await;
    assert!(switched(&rig, &spec), "{:?}", record(&rig, &spec));
    assert!(takes_writes(&rig, &spec));
}

#[tokio::test(start_paused = true)]
async fn a_seal_that_the_program_undid_leaves_the_record_and_one_that_failed_ends_the_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let before = record(&rig, &spec);
    let program = rig.host.stand_in(spec.id);
    program.refuse_switch(SealRefusal::Undone);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert_eq!(answer.unwrap(), Sealed::Undone);
    assert_eq!(record(&rig, &spec), before);
    assert!(takes_writes(&rig, &spec));

    program.refuse_switch(SealRefusal::Failed);
    let answer = supervisor.switch_write_file(spec.id, next(2002)).await;
    let failed = Sealed::Failed(FailReason::SealFailed);
    assert_eq!(answer.unwrap(), failed);
    let there = record(&rig, &spec);
    assert_eq!(there.phase, Phase::Failed(FailReason::SealFailed));
    let coming = there.coming_write.map(|coming| coming.id);
    assert_eq!(coming, Some(next(2002).id));
    assert!(!takes_writes(&rig, &spec));
}

#[tokio::test(start_paused = true)]
async fn a_supervisor_that_ends_after_dropping_a_seal_still_sends_its_go_on() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let program = rig.host.stand_in(spec.id);
    program.refuse_switch(SealRefusal::Undone);
    let told = stop_at(&supervisor, Step::SealDropped);
    let (one, id) = (supervisor.clone(), spec.id);
    let cut = tokio::spawn(async move { one.switch_write_file(id, next(2001)).await });
    told.notified().await;
    assert_eq!(record(&rig, &spec).coming_write, None);
    assert!(!takes_writes(&rig, &spec));

    let (after, _) = rig.opened().await;
    after.start().await.unwrap();
    ended(&rig, &spec).await;
    assert!(takes_writes(&rig, &spec));
    assert_eq!(record(&rig, &spec).write.id, spec.write.id);
    cut.abort();
}

#[tokio::test(start_paused = true)]
async fn a_volume_with_a_seal_that_has_not_ended_takes_no_other_call_but_a_stop() {
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(500);
    let (supervisor, spec) = written(&rig).await;
    let program = rig.host.stand_in(spec.id);
    program.lost_switches.store(u64::MAX, SeqCst);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(answer.is_err(), "{answer:?}");

    let other = supervisor.switch_write_file(spec.id, next(2002)).await;
    assert_eq!(why(other), Why::SealUnfinished);
    let rest = supervisor.rest(spec.id, Duration::from_secs(10)).await;
    assert_eq!(why(rest), Why::SealUnfinished);
    let served = supervisor.serve(spec.clone()).await;
    assert_eq!(why(served), Why::SealUnfinished);
    assert!(!asked(&rig, "rest"));

    let stop = supervisor.stop(spec.id, StopMode::Forced);
    let _ = timeout(Duration::from_secs(10), stop)
        .await
        .unwrap()
        .unwrap();
    // The held writes were never done, and the record keeps what an undo of
    // the seal needs.
    assert!(!asked(&rig, "seal_go_on"));
    assert!(record(&rig, &spec).coming_write.is_some());
    // With the program gone the seal is then undone.
    ended(&rig, &spec).await;
    assert_eq!(record(&rig, &spec).coming_write, None);
}

#[tokio::test(start_paused = true)]
async fn a_rest_during_a_seal_is_refused_before_anything_is_synced() {
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(500);
    let (supervisor, spec) = written(&rig).await;
    let program = rig.host.stand_in(spec.id);
    program.lost_switches.store(u64::MAX, SeqCst);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(answer.is_err(), "{answer:?}");

    rig.calls();
    let limit = Duration::from_secs(10);
    assert_eq!(
        why(supervisor.rest(spec.id, limit).await),
        Why::SealUnfinished
    );
    let counted = supervisor.rest_and_count(spec.id, limit).await;
    assert_eq!(why(counted), Why::SealUnfinished);
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("sync")),
        "{calls:?}"
    );
}

fn bytes(rig: &Rig, spec: &VolumeSpec, name: &str) -> Option<Vec<u8>> {
    std::fs::read(rig.config.directory_of(spec.id).join(name)).ok()
}

/// Whether the record and the files are as they were before the seal.
fn undone(rig: &Rig, spec: &VolumeSpec, before: &[u8]) -> bool {
    let record = record(rig, spec);
    let coming = next(2001);
    record.phase == Phase::Serving
        && record.coming_write.is_none()
        && record.held_seal.is_none()
        && record.write == spec.write
        && record.layers.is_empty()
        && bytes(rig, spec, &spec.write.data).as_deref() == Some(before)
        && bytes(rig, spec, &coming.data).is_none()
        && bytes(rig, spec, &coming.index).is_none()
}

fn append(rig: &Rig, spec: &VolumeSpec, name: &str, more: &[u8]) {
    let file = rig.config.directory_of(spec.id).join(name);
    let mut all = std::fs::read(&file).unwrap_or_default();
    all.extend_from_slice(more);
    std::fs::write(file, all).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_seal_of_a_program_that_is_gone_is_undone_unless_the_record_says_it_finished() {
    // Where the supervisor and then the program end, what the program had
    // written by then besides, and whether the seal stays.
    for (step, half, stays) in [
        (Step::SealRecorded, false, false),
        (Step::SealRecorded, true, false),
        (Step::SealSwitched, false, false),
        (Step::SealFinished, false, true),
    ] {
        let rig = Rig::new();
        let (supervisor, spec) = written(&rig).await;
        let before = bytes(&rig, &spec, &spec.write.data).unwrap();
        let told = stop_at(&supervisor, step);
        let (one, id) = (supervisor.clone(), spec.id);
        let cut = tokio::spawn(async move { one.switch_write_file(id, next(2001)).await });
        told.notified().await;
        if half {
            append(&rig, &spec, &spec.write.data, b"half a");
        }
        rig.host.die(spec.id);
        rig.calls();

        let (after, _) = rig.opened().await;
        after.start().await.unwrap();
        ended(&rig, &spec).await;
        assert_eq!(switched(&rig, &spec), stays, "{step:?}");
        assert_eq!(undone(&rig, &spec, &before), !stays, "{step:?} {half}");
        assert!(!asked(&rig, "seal_go_on"), "{step:?}");
        cut.abort();
    }
}

/// A switch that the program did and did not answer.
async fn unanswered() -> (Rig, Supervisor, VolumeSpec, Vec<u8>) {
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(500);
    let (supervisor, spec) = written(&rig).await;
    let before = bytes(&rig, &spec, &spec.write.data).unwrap();
    let program = rig.host.stand_in(spec.id);
    program.lost_switches.store(u64::MAX, SeqCst);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(answer.is_err(), "{answer:?}");
    (rig, supervisor, spec, before)
}

#[tokio::test(start_paused = true)]
async fn an_undo_that_a_supervisor_left_after_any_step_is_done_by_the_next_one() {
    for step in [
        Step::UndoChecked,
        Step::UndoCut,
        Step::UndoRemoved,
        Step::UndoDropped,
    ] {
        let (rig, supervisor, spec, before) = unanswered().await;
        let told = stop_at(&supervisor, step);
        rig.host.die(spec.id);
        // The task of the first supervisor stays at the step for good.
        timeout(Duration::from_secs(30), told.notified())
            .await
            .unwrap();

        let (after, _) = rig.opened().await;
        after.start().await.unwrap();
        ended(&rig, &spec).await;
        assert!(undone(&rig, &spec, &before), "{step:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_undo_that_cannot_be_done_well_fails_the_volume_and_keeps_its_files() {
    for case in ["index", "shorter", "missing", "coming", "header"] {
        let (rig, _supervisor, spec, _) = unanswered().await;
        match case {
            "index" => append(&rig, &spec, &spec.write.index, b"more"),
            "shorter" => {
                let file = rig.config.directory_of(spec.id).join(&spec.write.data);
                std::fs::write(file, b"made").unwrap();
            }
            "missing" => {
                let file = rig.config.directory_of(spec.id).join(&spec.write.data);
                std::fs::remove_file(file).unwrap();
            }
            "coming" => append(&rig, &spec, &next(2001).data, b"a write"),
            _ => rig.undo.other_size.store(true, SeqCst),
        }
        rig.host.die(spec.id);
        let failed = Phase::Failed(FailReason::SealFailed);
        let said = async {
            while record(&rig, &spec).phase != failed {
                sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(30), said).await.expect(case);
        // A new start does not try again.
        let data = bytes(&rig, &spec, &spec.write.data);
        rig.undo.other_size.store(false, SeqCst);
        let (after, _) = rig.opened().await;
        after.start().await.unwrap();
        sleep(Duration::from_millis(1500)).await;
        assert_eq!(record(&rig, &spec).phase, failed, "{case}");
        assert!(record(&rig, &spec).coming_write.is_some(), "{case}");
        assert_eq!(bytes(&rig, &spec, &spec.write.data), data, "{case}");
        assert!(bytes(&rig, &spec, &next(2001).data).is_some(), "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_undo_that_meets_a_passing_error_is_tried_again_and_fails_nothing() {
    for call in ["look", "cut", "header"] {
        let (rig, supervisor, spec, before) = unanswered().await;
        *lock(&rig.undo.passing) = Some((call, u64::MAX));
        rig.host.die(spec.id);
        let tried = async {
            while rig.undo.passed.load(SeqCst) < 2 {
                sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(30), tried).await.expect(call);
        let there = record(&rig, &spec);
        assert_eq!(there.phase, Phase::Serving, "{call}");
        assert!(there.coming_write.is_some(), "{call}");
        assert!(there.held_seal.is_some(), "{call}");
        assert!(bytes(&rig, &spec, &next(2001).data).is_some(), "{call}");
        assert_eq!(supervisor.state(spec.id), Some(VolumeState::Lost), "{call}");
        // The header is read after the cut, so the next try cuts once more.
        if call == "header" {
            let cut = bytes(&rig, &spec, &spec.write.data);
            assert_eq!(cut.as_deref(), Some(&before[..]));
        }

        *lock(&rig.undo.passing) = None;
        ended(&rig, &spec).await;
        assert!(undone(&rig, &spec, &before), "{call}");
    }
}

#[tokio::test(start_paused = true)]
async fn one_passing_error_and_then_a_good_try_undo_the_seal() {
    for call in ["look", "cut", "header"] {
        let (rig, _supervisor, spec, before) = unanswered().await;
        *lock(&rig.undo.passing) = Some((call, 1));
        rig.host.die(spec.id);
        ended(&rig, &spec).await;
        assert_eq!(rig.undo.passed.load(SeqCst), 1, "{call}");
        assert!(undone(&rig, &spec, &before), "{call}");
    }
}

#[tokio::test(start_paused = true)]
async fn no_go_on_is_sent_while_the_record_cannot_say_that_no_seal_was_asked() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let told = stop_at(&supervisor, Step::SealHeld);
    let (one, id) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.switch_write_file(id, next(2001)).await });
    told.notified().await;
    // Until cleared, so the background look cannot write the record either.
    supervisor.inner.fail_changes.store(true, SeqCst);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let answer = call.await.unwrap();
    assert!(answer.is_err(), "{answer:?}");
    assert!(!asked(&rig, "seal_go_on"));
    assert!(!takes_writes(&rig, &spec));
    // Some looks later it still has not been sent.
    sleep(Duration::from_secs(5)).await;
    assert!(!asked(&rig, "seal_go_on"));

    supervisor.inner.fail_changes.store(false, SeqCst);
    ended(&rig, &spec).await;
    assert!(asked(&rig, "seal_go_on"));
    assert!(takes_writes(&rig, &spec));
}

/// Gives the record of `spec` as many layers as it takes, as a hand would.
fn fill(rig: &Rig, spec: &VolumeSpec) {
    let mut record = record(rig, spec);
    for number in 0..MAX_LAYERS as u128 {
        let local = LocalFile {
            file: format!("layer-{number}"),
            digest: None,
        };
        record.layers.push(Layer {
            id: Uuid::from_u128(10_000 + number),
            size: 1,
            key: None,
            stored: false,
            object: None,
            local: Some(local),
        });
    }
    record.write.parent = record.layers.last().map(|layer| layer.id);
    let directory = rig.config.directory_of(spec.id);
    std::fs::remove_file(directory.join(RECORD_FILE)).unwrap();
    RecordDir::open(&directory)
        .unwrap()
        .create(&record)
        .unwrap();
}

fn refused_by_record(answer: Result<Sealed, Error>) -> RecordError {
    match answer {
        Err(Error::Record { source, .. }) => source,
        other => panic!("{other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_volume_is_refused_before_its_program_is_asked_to_hold() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    fill(&rig, &spec);
    let before = record(&rig, &spec);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    let refused = refused_by_record(answer);
    assert!(matches!(refused, RecordError::LayersFull), "{refused:?}");
    assert!(!asked(&rig, "seal_hold"));
    assert_eq!(record(&rig, &spec), before);
}

#[tokio::test(start_paused = true)]
async fn a_used_name_is_refused_before_the_program_is_asked_to_hold() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let before = record(&rig, &spec);
    let mut used = next(2001);
    used.data = spec.write.data.clone();
    let answer = supervisor.switch_write_file(spec.id, used).await;
    let refused = refused_by_record(answer);
    assert!(matches!(refused, RecordError::UsedAgain), "{refused:?}");
    assert!(!asked(&rig, "seal_hold"));
    assert_eq!(record(&rig, &spec), before);
}

/// A switch that stops after the hold until `change` ran.
async fn changed_after_the_hold(
    supervisor: &Supervisor,
    spec: &VolumeSpec,
    change: impl FnOnce(),
) -> Result<Sealed, Error> {
    let told = stop_at(supervisor, Step::SealHeld);
    let call = tokio::spawn({
        let (supervisor, volume) = (supervisor.clone(), spec.id);
        async move { supervisor.switch_write_file(volume, next(2001)).await }
    });
    timeout(Duration::from_secs(30), told.notified())
        .await
        .unwrap();
    change();
    supervisor.inner.go.notify_one();
    call.await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_rule_that_refuses_after_the_hold_lets_writes_go_on() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let answer = changed_after_the_hold(&supervisor, &spec, || fill(&rig, &spec)).await;
    let refused = refused_by_record(answer);
    assert!(matches!(refused, RecordError::LayersFull), "{refused:?}");
    assert_eq!(record(&rig, &spec).held_seal, None);
    assert!(takes_writes(&rig, &spec));
}

#[tokio::test(start_paused = true)]
async fn a_record_that_is_not_known_to_name_the_coming_file_sends_no_go_on() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let fail = || supervisor.inner.fail_next_change.store(true, SeqCst);
    let answer = changed_after_the_hold(&supervisor, &spec, fail).await;
    let refused = refused_by_record(answer);
    assert!(matches!(refused, RecordError::Io(_)), "{refused:?}");
    assert!(!asked(&rig, "seal_go_on"));
    assert!(record(&rig, &spec).coming_write.is_some());
}

#[tokio::test(start_paused = true)]
async fn a_name_that_no_record_takes_is_refused_before_the_hold() {
    let rig = Rig::new();
    let (supervisor, spec) = written(&rig).await;
    let mut path = next(2001);
    path.index = "a/path".to_owned();
    let answer = supervisor.switch_write_file(spec.id, path).await;
    let refused = refused_by_record(answer);
    assert!(matches!(refused, RecordError::Invalid(_)), "{refused:?}");
    assert!(!asked(&rig, "seal_hold"));
}

#[tokio::test(start_paused = true)]
async fn serve_again_is_refused_until_the_seal_of_a_stopped_volume_is_undone() {
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(500);
    let (supervisor, spec) = written(&rig).await;
    let program = rig.host.stand_in(spec.id);
    program.lost_switches.store(u64::MAX, SeqCst);
    let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
    assert!(answer.is_err(), "{answer:?}");
    // The undo meets a passing error.
    *lock(&rig.undo.passing) = Some(("cut", u64::MAX));
    let stop = supervisor.stop(spec.id, StopMode::Forced);
    let _ = timeout(Duration::from_secs(10), stop)
        .await
        .unwrap()
        .unwrap();
    let mut again = spec.clone();
    again.file_system_made = true;
    let before = bytes(&rig, &spec, RECORD_FILE).unwrap();
    rig.calls();
    // At once, and again after the keeper has met the passing error.
    for wait in [Duration::ZERO, Duration::from_secs(30)] {
        sleep(wait).await;
        let served = supervisor.serve_again(again.clone()).await;
        assert_eq!(why(served), Why::SealUnfinished);
        assert_eq!(bytes(&rig, &spec, RECORD_FILE).unwrap(), before);
    }
    let calls = rig.calls();
    let begun = |call: &String| {
        ["start ", "stop ", "end "]
            .iter()
            .any(|verb| call.starts_with(verb))
    };
    assert!(!calls.iter().any(begun), "{calls:?}");

    *lock(&rig.undo.passing) = None;
    ended(&rig, &spec).await;
    supervisor.serve_again(again).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_switch_with_writes_is_refused_without_a_word_of_this_device_on_the_flushes() {
    // What the program says of a failed flush, and for which device.
    for (flush_failed, device) in [(Some(true), 0), (None, 0), (Some(false), 1)] {
        let rig = Rig::new();
        let (supervisor, spec) = written(&rig).await;
        {
            let program = rig.host.stand_in(spec.id);
            let mut health = lock(&program.health);
            health.flush_failed = flush_failed;
            health.device_id += device;
        }
        let before = record(&rig, &spec);
        let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
        if flush_failed == Some(true) {
            let failed = Sealed::Failed(FailReason::FlushFailed);
            assert_eq!(answer.unwrap(), failed);
        } else {
            assert_eq!(why(answer), Why::FlushNotSaid);
            assert!(takes_writes(&rig, &spec));
            assert_eq!(record(&rig, &spec), before);
        }
        assert!(!asked(&rig, "seal_switch"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_switch_after_a_failed_flush_or_a_stop_writes_nothing_and_asks_nothing() {
    for end in ["failed flush", "clean stop", "forced stop"] {
        let rig = Rig::new();
        let (supervisor, spec) = written(&rig).await;
        match end {
            "failed flush" => supervisor.fail_flush(spec.id).await.unwrap(),
            "clean stop" => drop(supervisor.stop(spec.id, StopMode::Clean).await.unwrap()),
            _ => drop(supervisor.stop(spec.id, StopMode::Forced).await.unwrap()),
        }
        let before = bytes(&rig, &spec, RECORD_FILE).unwrap();
        rig.calls();
        let answer = supervisor.switch_write_file(spec.id, next(2001)).await;
        if end == "failed flush" {
            let failed = Sealed::Failed(FailReason::FlushFailed);
            assert_eq!(answer.unwrap(), failed);
        } else {
            assert_eq!(why(answer), Why::Ended, "{end}");
        }
        assert_eq!(bytes(&rig, &spec, RECORD_FILE).unwrap(), before, "{end}");
        assert_eq!(rig.calls(), Vec::<String>::new(), "{end}");
    }
}

/// Waits until the volume has failed, and says that nothing opens its write
/// file again, neither now nor under a new supervisor.
async fn never_written_again(rig: &Rig, supervisor: &Supervisor, spec: &VolumeSpec) {
    let failed = Phase::Failed(FailReason::FlushFailed);
    let said = async {
        while record(rig, spec).phase != failed {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(30), said).await.unwrap();
    let data = bytes(rig, spec, &spec.write.data);
    let (after, _) = rig.opened().await;
    after.start().await.unwrap();
    sleep(Duration::from_millis(1500)).await;
    rig.calls();
    for supervisor in [supervisor, &after] {
        supervisor.serve(spec.clone()).await.unwrap_err();
        supervisor.serve_again(spec.clone()).await.unwrap_err();
        assert_eq!(supervisor.endpoint(spec.id), None);
    }
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("start ")),
        "{calls:?}"
    );
    let there = record(rig, spec);
    assert_eq!(there.phase, failed);
    assert!(there.coming_write.is_some_and(|coming| coming.syncing));
    assert_eq!(bytes(rig, spec, &spec.write.data), data);
}

#[tokio::test(start_paused = true)]
async fn a_cut_whose_sync_failed_is_not_synced_again_and_its_file_is_not_opened() {
    let (rig, supervisor, spec, _) = unanswered().await;
    // Once: a second sync would end well.
    supervisor.inner.fail_cut_sync.store(true, SeqCst);
    rig.host.die(spec.id);
    never_written_again(&rig, &supervisor, &spec).await;
}

#[tokio::test(start_paused = true)]
async fn a_supervisor_that_ends_during_the_sync_of_a_cut_leaves_the_file_to_no_one() {
    let (rig, supervisor, spec, _) = unanswered().await;
    let told = stop_at(&supervisor, Step::UndoSyncing);
    rig.host.die(spec.id);
    timeout(Duration::from_secs(30), told.notified())
        .await
        .unwrap();
    assert!(record(&rig, &spec).coming_write.unwrap().syncing);

    let (after, _) = rig.opened().await;
    after.start().await.unwrap();
    never_written_again(&rig, &after, &spec).await;
}

#[tokio::test(start_paused = true)]
async fn a_mark_of_a_sync_that_is_not_known_to_be_written_does_not_fail_the_volume() {
    let (rig, supervisor, spec, before) = unanswered().await;
    let told = stop_at(&supervisor, Step::UndoChecked);
    rig.host.die(spec.id);
    timeout(Duration::from_secs(30), told.notified())
        .await
        .unwrap();
    // The mark is in place and the call says it failed: no sync has run.
    supervisor.inner.fail_next_change.store(true, SeqCst);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    ended(&rig, &spec).await;
    assert!(undone(&rig, &spec, &before), "{:?}", record(&rig, &spec));
}

#[tokio::test(start_paused = true)]
async fn a_failed_sync_is_remembered_while_the_record_cannot_say_that_the_volume_failed() {
    let (rig, supervisor, spec, _) = unanswered().await;
    let told = stop_at(&supervisor, Step::UndoSyncing);
    rig.host.die(spec.id);
    timeout(Duration::from_secs(30), told.notified())
        .await
        .unwrap();
    supervisor.inner.fail_cut_sync.store(true, SeqCst);
    let full = || Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
    *lock(&supervisor.inner.at_change) = Some(Arc::new(full));
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    sleep(Duration::from_secs(5)).await;
    assert_eq!(record(&rig, &spec).phase, Phase::Serving);
    *lock(&supervisor.inner.at_change) = None;
    never_written_again(&rig, &supervisor, &spec).await;
}
