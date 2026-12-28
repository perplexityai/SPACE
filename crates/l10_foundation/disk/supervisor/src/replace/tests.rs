//! Tests of the rest and of the second attach. Every value is made up.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use pplx_space_disk_record::{
    FLUSH_FAILED_FILE, FailReason, Layer, LocalFile, NewWrite, Phase, RECORD_FILE, Record,
    RecordDir, RecordError, SealedLayer, WriteFile,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::Rested;
use crate::ForgetMode::{VolumeDeleted, VolumeKept};
use crate::control::{MgrPhase, RestAnswer};
use crate::stand_in::{BOOT, How, Rig, Step, device, lock, says};
use crate::supervisor::{Step as Cut, UNLOOKABLE};
use crate::sweep::KeptReason;
use crate::{Error, Found, SealSync, StopMode, Supervisor, Synced, VolumeSpec, VolumeState, Why};

const SECOND: Duration = Duration::from_secs(1);

fn write_file(number: u128, parent: Option<u128>) -> WriteFile {
    WriteFile {
        id: Uuid::from_u128(number),
        parent: parent.map(Uuid::from_u128),
        data: format!("write{number}.data"),
        index: format!("write{number}.index"),
    }
}

/// Makes the data file that the program of `spec` opens.
fn with_data(rig: &Rig, spec: VolumeSpec) -> VolumeSpec {
    let directory = rig.config.directory_of(spec.id);
    std::fs::write(directory.join(&spec.write.data), b"made-up bytes").unwrap();
    spec
}

fn exists(rig: &Rig, volume: Uuid, name: &str) -> bool {
    rig.config.directory_of(volume).join(name).exists()
}

/// Seals the write file by the record's verb and tells the stand-in of the
/// next one.
fn seal(rig: &Rig, volume: Uuid, next: u128) {
    seal_as(rig, volume, next, None, None);
}

/// A [`seal`] whose layer gets this key and this digest.
fn seal_as(rig: &Rig, volume: Uuid, next: u128, key: Option<&str>, digest: Option<String>) {
    let write = seal_record(rig, volume, next, key, digest);
    rig.host.stand_in(volume).sealed(write);
}

/// The change of the record that [`seal_as`] makes, with no program to tell.
/// It answers the ID of the new write file.
fn seal_record(
    rig: &Rig,
    volume: Uuid,
    next: u128,
    key: Option<&str>,
    digest: Option<String>,
) -> Uuid {
    let record = rig.record(volume).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(volume)).unwrap();
    let sealed = SealedLayer {
        id: record.write.id,
        size: 10,
        local: LocalFile {
            file: record.write.data.clone(),
            digest,
        },
        key: key.map(str::to_owned),
    };
    let file = write_file(next, None);
    std::fs::write(rig.config.directory_of(volume).join(&file.data), b"").unwrap();
    let new = NewWrite {
        id: file.id,
        data: file.data,
        index: file.index,
    };
    dir.seal(&record.identity(), record.write.id, sealed, new)
        .unwrap();
    file.id
}

/// Marks every layer of the volume's record as stored, under the key that
/// it has or a made-up one.
fn mark_all_stored(rig: &Rig, volume: Uuid) {
    let dir = RecordDir::open(&rig.config.directory_of(volume)).unwrap();
    let record = rig.record(volume).unwrap();
    for layer in &record.layers {
        let key = layer
            .key
            .clone()
            .unwrap_or_else(|| format!("key-{}", layer.id));
        dir.set_layer_stored(&record.identity(), layer.id, &key)
            .unwrap();
    }
}

/// The next attach of `spec`: the record's layers as a list gives them, with
/// no local file, and a new write file.
fn next(rig: &Rig, spec: &VolumeSpec, write: u128) -> VolumeSpec {
    mark_all_stored(rig, spec.id);
    next_unmarked(rig, spec, write)
}

/// A [`next`] that leaves the record's layers as they are.
fn next_unmarked(rig: &Rig, spec: &VolumeSpec, write: u128) -> VolumeSpec {
    let record = rig.record(spec.id).unwrap();
    let layers: Vec<Layer> = record
        .layers
        .iter()
        .map(|layer| Layer {
            stored: false,
            object: None,
            local: None,
            ..layer.clone()
        })
        .collect();
    let parent = layers.last().map(|layer| layer.id.as_u128());
    let spec = VolumeSpec {
        layers,
        write: write_file(write, parent),
        ..spec.clone()
    };
    with_data(rig, spec)
}

/// Serves, takes a write, seals, rests and stops.
async fn suspended(rig: &Rig, supervisor: &Supervisor, number: u128) -> VolumeSpec {
    let spec = rig.spec(number);
    supervisor.serve(spec.clone()).await.unwrap();
    let program = rig.host.stand_in(spec.id);
    assert!(program.guest_write());
    let held = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(held, Rested::HoldsWrites);
    seal(rig, spec.id, 2001);
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    assert!(!program.guest_write());
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    spec
}

/// `record` with the intent of a rest.
fn asked(record: Option<Record>) -> Option<Record> {
    record.map(|mut record| {
        record.rest_asked = true;
        record
    })
}

/// Makes the next task that reaches `step` wait for `inner.go`.
fn stop_at(supervisor: &Supervisor, step: Cut) -> Arc<Notify> {
    let reached = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((step, Arc::clone(&reached)));
    reached
}

fn why<T>(result: Result<T, Error>) -> Option<Why> {
    match result {
        Err(Error::Refused { why, .. }) => Some(why),
        _ => None,
    }
}

#[tokio::test]
async fn a_volume_that_was_suspended_is_served_again_in_the_same_boot() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let again = next(&rig, &spec, 3001);
    assert_eq!(supervisor.serve(again.clone()).await.unwrap(), device(7));
    let record = rig.record(spec.id).unwrap();
    assert_eq!((record.phase, record.at_rest), (Phase::Serving, false));
    assert_eq!((record.device_id, record.owner_tag), (7, 101));
    assert_eq!(record.write, again.write);
    // The layer has no key, so it keeps its local file.
    let local = record.layers[0].local.as_ref().unwrap();
    assert_eq!(local.file, spec.write.data);
}

#[tokio::test]
async fn the_mark_is_written_only_after_a_sync_that_ended_well_and_an_answer_that_the_program_rests()
 {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let answers = [
        Step::Rests(RestAnswer::HoldsWrites),
        Step::Fails,
        Step::Hangs,
        Step::Rests(RestAnswer::Resting {
            write: Uuid::from_u128(9),
        }),
        says(MgrPhase::Serving, 7, 100),
        Step::Rests(RestAnswer::Resting {
            write: spec.write.id,
        }),
        says(MgrPhase::Serving, 7, 100),
    ];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    let before = rig.record(spec.id);
    rig.calls();
    let held = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(held, Rested::HoldsWrites);
    let broken = supervisor.rest(spec.id, SECOND).await;
    assert!(matches!(broken, Err(Error::Control { .. })));
    let late = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(late, Rested::NotInTime);
    let other = supervisor.rest(spec.id, SECOND).await;
    assert!(matches!(
        other,
        Err(Error::Record {
            source: RecordError::NotTheWriteFile,
            ..
        })
    ));
    // The program may have come to rest, so the intent stays.
    assert_eq!(rig.record(spec.id), asked(before));
    rig.calls();
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    // The device is synced before the program is asked.
    assert_eq!(rig.calls(), ["state", "sync", "rest", "health"]);
    assert!(rig.record(spec.id).unwrap().at_rest);
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_rest_writes_no_mark_without_the_word_that_no_flush_failed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let word = |device_id, flush_failed| {
        let Step::Says(mut health) = says(MgrPhase::Serving, device_id, 100) else {
            unreachable!()
        };
        health.flush_failed = flush_failed;
        Step::Says(health)
    };
    let write = spec.write.id;
    let resting = || Step::Rests(RestAnswer::Resting { write });
    let answers = [
        resting(),
        word(7, None),
        resting(),
        word(8, Some(false)),
        resting(),
        Step::Hangs,
        resting(),
        word(7, Some(true)),
    ];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    let before = asked(rig.record(spec.id));
    for expected in [Rested::NotKnown, Rested::NotKnown, Rested::NotInTime] {
        let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
        assert_eq!(rested, expected);
        assert_eq!(rig.record(spec.id), before);
    }
    let failed = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(failed, Rested::Failed(FailReason::FlushFailed));
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
    assert!(!record.at_rest);
}

#[tokio::test]
async fn a_program_that_came_to_rest_has_no_endpoint_also_without_its_word() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let Step::Says(mut health) = says(MgrPhase::Serving, 7, 100) else {
        unreachable!()
    };
    health.flush_failed = None;
    let write = spec.write.id;
    let answers = [
        Step::Rests(RestAnswer::Resting { write }),
        Step::Says(health),
    ];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::NotKnown);
    assert_eq!(supervisor.endpoint(spec.id), None);
    assert!(!rig.record(spec.id).unwrap().at_rest);
}

#[tokio::test]
async fn a_sync_that_failed_or_came_late_leaves_no_mark() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let before = rig.record(spec.id);
    rig.calls();
    rig.sync.syncs.held.store(true, SeqCst);
    let late = supervisor.rest(spec.id, Duration::from_millis(50)).await;
    assert_eq!(late.unwrap(), Rested::NotInTime);
    assert_eq!(rig.record(spec.id), before);
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    let failed = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(failed, Rested::Failed(FailReason::FlushFailed));
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
    assert!(!record.at_rest);
    assert!(!rig.calls().iter().any(|call| call == "rest"));
}

#[tokio::test]
async fn a_late_sync_error_of_the_old_attachment_does_not_fail_the_new_one() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(&rig, spec.id, 2001);
    rig.sync.syncs.held.store(true, SeqCst);
    let (one, volume) = (supervisor.clone(), spec.id);
    let old = tokio::spawn(async move { one.sync_device(volume, Duration::MAX).await });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    // No rest ends while a sync hangs, so the test writes the mark.
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
    supervisor.serve(next(&rig, &spec, 3001)).await.unwrap();
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    old.await.unwrap().unwrap();
    rig.sync.syncs.fail.store(false, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await.unwrap();
    assert_eq!(synced, Synced::Done);
    assert_eq!(rig.record(spec.id).unwrap().phase, Phase::Serving);
}

/// A sync of the volume's device that waits until the test releases it.
async fn held_sync(rig: &Rig, supervisor: &Supervisor, volume: Uuid) -> JoinHandle<Synced> {
    rig.sync.syncs.held.store(true, SeqCst);
    let one = supervisor.clone();
    let sync = tokio::spawn(async move { one.sync_device(volume, Duration::MAX).await.unwrap() });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    rig.sync.syncs.held.store(false, SeqCst);
    sync
}

async fn fail_the_held_sync(rig: &Rig, sync: JoinHandle<Synced>) {
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    sync.await.unwrap();
    rig.sync.syncs.fail.store(false, SeqCst);
}

#[tokio::test]
async fn a_late_sync_error_before_a_serve_again_fails_the_volume() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let old = held_sync(&rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec.clone()).await.unwrap();
    fail_the_held_sync(&rig, old).await;
    let phase = rig.record(spec.id).unwrap().phase;
    assert_eq!(phase, Phase::Failed(FailReason::FlushFailed));
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_late_sync_error_fails_a_new_attach_that_keeps_the_write_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let old = held_sync(&rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    // No rest ends while a sync hangs, so the test writes the mark.
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
    let mut again = next(&rig, &spec, 3001);
    again.write = spec.write.clone();
    again.bind_counter += 1;
    supervisor.serve(again).await.unwrap();
    assert_eq!(rig.record(spec.id).unwrap().write, spec.write);
    fail_the_held_sync(&rig, old).await;
    let phase = rig.record(spec.id).unwrap().phase;
    assert_eq!(phase, Phase::Failed(FailReason::FlushFailed));
}

#[tokio::test]
async fn a_flush_failure_told_before_a_new_attach_does_not_fail_its_new_write_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let record = rig.record(spec.id).unwrap();
    let again = next(&rig, &spec, 3001);
    // The attach waits at its write of the record, and the call that says
    // the failure comes then, when the earlier serve is the one known.
    let (reached, at_write) = std::sync::mpsc::channel();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let wait = std::sync::Mutex::new(wait);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let _ = reached.send(());
        // An error means that the sender is gone: every later write goes on.
        let _ = lock(&wait).recv();
        Ok(())
    }));
    let (one, two, volume) = (supervisor.clone(), supervisor.clone(), spec.id);
    let attach = tokio::spawn(async move { one.serve(again).await });
    while at_write.try_recv().is_err() {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let told = tokio::spawn(async move { two.fail_flush(volume).await });
    settle().await;
    drop(go);
    drop(at_write);
    let attached = attach.await.unwrap();
    told.await.unwrap().unwrap();
    attached.unwrap();
    let now = rig.record(spec.id).unwrap();
    assert_ne!(now.write.id, record.write.id);
    assert_eq!(now.phase, Phase::Serving);
    assert!(supervisor.endpoint(spec.id).is_some());
}

/// Lets each task that can go on do so, on this runtime's one thread.
/// Returns when no task and no blocking thread of the test has work left: the
/// stopped clock only moves then.
async fn idle() {
    tokio::time::pause();
    tokio::time::sleep(Duration::from_millis(1)).await;
    tokio::time::resume();
}

async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_late_sync_error_is_kept_when_the_new_tag_of_a_serve_again_is_not_read_back() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let old = held_sync(&rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    // The change writes the new tag, says it failed, and the read after it
    // fails too.
    let inner = Arc::downgrade(&supervisor.inner);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let inner = inner.upgrade().unwrap();
        inner.fail_next_change.store(true, SeqCst);
        inner.reads_to_a_failure.store(1, SeqCst);
        Ok(())
    }));
    supervisor.serve_again(spec.clone()).await.unwrap_err();
    *lock(&supervisor.inner.at_change) = None;
    supervisor.serve(spec.clone()).await.unwrap();
    fail_the_held_sync(&rig, old).await;
    let phase = rig.record(spec.id).unwrap().phase;
    assert_eq!(phase, Phase::Failed(FailReason::FlushFailed));
}

#[tokio::test]
async fn a_failed_start_does_not_put_a_volume_that_was_served_again_at_rest() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.host.how) = How::FailStart;
    let reached = stop_at(&supervisor, Cut::FailedStartEnded);
    let (one, first) = (supervisor.clone(), spec.clone());
    let failed = tokio::spawn(async move { one.serve(first).await });
    reached.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    *lock(&rig.host.how) = How::Good;
    supervisor.serve_again(spec.clone()).await.unwrap();
    supervisor.inner.go.notify_one();
    let failed = failed.await.unwrap();
    assert!(
        matches!(failed, Err(Error::StartFailed { at_rest: false, .. })),
        "{failed:?}"
    );
    let record = rig.record(spec.id).unwrap();
    assert_eq!((record.phase, record.at_rest), (Phase::Serving, false));
}

#[tokio::test]
async fn a_delete_that_waited_while_the_volume_was_served_again_is_refused() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    let reached = stop_at(&supervisor, Cut::ForgetDeviceEnded);
    let (one, volume) = (supervisor.clone(), spec.id);
    let forget = tokio::spawn(async move { one.forget(volume, VolumeDeleted).await });
    reached.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.serve_again(spec.clone()).await.unwrap();
    supervisor.inner.go.notify_one();
    assert_eq!(why(forget.await.unwrap()), Some(Why::Ended));
    let record = rig.record(spec.id).unwrap();
    assert_eq!((record.phase, record.deleted), (Phase::Serving, false));
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert_eq!(rig.record(spec.id).unwrap().phase, Phase::Stopping);
}

#[tokio::test]
async fn a_serve_again_with_no_new_tag_ends_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    let before = rig.record(spec.id);
    rig.calls();
    rig.tags.fail_once.store(true, SeqCst);
    let refused = supervisor.serve_again(spec.clone()).await;
    assert!(matches!(refused, Err(Error::Tag { .. })), "{refused:?}");
    assert_eq!(rig.record(spec.id), before);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_program_that_was_killed_leaves_no_mark_and_the_next_attach_is_refused() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    // The write file is empty all the same.
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let before = rig.record(spec.id);
    assert!(!before.as_ref().unwrap().at_rest);
    let refused = supervisor.serve(next(&rig, &spec, 3001)).await;
    assert_eq!(why(refused), Some(Why::NotAtRest));
    assert_eq!(rig.record(spec.id), before);
}

#[tokio::test]
async fn the_record_is_replaced_only_after_the_program_and_the_device_are_gone() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(&rig, spec.id, 2001);
    supervisor.rest(spec.id, SECOND).await.unwrap();
    let again = next(&rig, &spec, 3001);
    let before = rig.record(spec.id);
    let early = supervisor.serve(again.clone()).await;
    assert!(matches!(early, Err(Error::StillRunning { .. })));
    assert_eq!(rig.record(spec.id), before);
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    // The stop marked the flush good.
    let before = rig.record(spec.id);
    // The end of the device fails, and then the device is another's.
    for (fails, tag) in [(true, None), (false, Some(999))] {
        rig.devices.fail_end.store(fails, SeqCst);
        *lock(&rig.devices.tag) = tag;
        let kept = supervisor.serve(again.clone()).await;
        assert!(matches!(kept, Err(Error::Device { .. })), "{kept:?}");
        assert_eq!(rig.record(spec.id), before);
    }
    *lock(&rig.devices.tag) = None;
    rig.calls();
    assert_eq!(supervisor.serve(again).await.unwrap(), device(7));
    assert_eq!(rig.calls()[..2], ["state", "end 7 100"]);
}

#[tokio::test]
async fn a_late_copy_of_the_old_serve_starts_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let old = suspended(&rig, &supervisor, 1).await;
    let again = next(&rig, &old, 3001);
    supervisor.serve(again.clone()).await.unwrap();
    supervisor.rest(old.id, SECOND).await.unwrap();
    supervisor.stop(old.id, StopMode::Clean).await.unwrap();
    let before = rig.record(old.id);
    rig.calls();
    let same = supervisor.serve(again).await;
    assert_eq!(why(same), Some(Why::Ended));
    let older = supervisor.serve(old.clone()).await;
    assert!(matches!(
        older,
        Err(Error::Record {
            source: RecordError::UsedAgain,
            ..
        })
    ));
    assert!(!rig.calls().iter().any(|call| call.starts_with("start")));
    assert_eq!(rig.record(old.id), before);
}

#[tokio::test]
async fn a_repeat_of_a_replaced_serve_goes_on_with_it() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let again = next(&rig, &spec, 3001);
    rig.calls();
    rig.host.held.store(true, SeqCst);
    let (first, repeat) = (supervisor.clone(), again.clone());
    let serve = tokio::spawn(async move { first.serve(repeat).await });
    while !rig.calls().iter().any(|call| call.starts_with("start")) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let closing = supervisor.clone();
    let close = tokio::spawn(async move { closing.close().await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    rig.host.release.notify_one();
    close.await.unwrap().unwrap();
    assert!(matches!(serve.await.unwrap(), Err(Error::Closed)));
    rig.host.held.store(false, SeqCst);
    let (supervisor, _) = rig.start().await;
    assert_eq!(supervisor.serve(again).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_start_that_failed_before_its_endpoint_was_answered_can_be_tried_again() {
    // Whether the kill fails, and whether the end of the device fails.
    for (kill_fails, end_fails) in [(false, false), (true, false), (false, true)] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        *lock(&rig.host.how) = How::FailStart;
        rig.host.fail_kill.store(kill_fails, SeqCst);
        rig.devices.fail_end.store(end_fails, SeqCst);
        let failed = supervisor.serve(spec.clone()).await;
        let marked = !kill_fails && !end_fails;
        assert!(
            matches!(failed, Err(Error::StartFailed { at_rest, .. }) if at_rest == marked),
            "{failed:?}"
        );
        assert_eq!(rig.record(spec.id).unwrap().at_rest, marked);
        *lock(&rig.host.how) = How::Good;
        rig.devices.fail_end.store(false, SeqCst);
        // With no layer the next attach takes the same write file.
        let next = VolumeSpec {
            bind_counter: 2,
            ..spec.clone()
        };
        let again = supervisor.serve(next).await;
        if marked {
            assert_eq!(again.unwrap(), device(7));
            let data = rig.config.directory_of(spec.id).join(&spec.write.data);
            assert_eq!(std::fs::read(data).unwrap(), b"made-up bytes");
        } else {
            assert_eq!(why(again), Some(Why::NotAtRest));
        }
    }
}

#[tokio::test]
async fn a_volume_that_may_have_been_written_gets_no_mark() {
    // It was served, and its program died.
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.host.die(spec.id);
    let lost = supervisor.serve(spec.clone()).await;
    assert_eq!(why(lost), Some(Why::NotLive));
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert!(!rig.record(spec.id).unwrap().at_rest);
    let again = supervisor.serve(next(&rig, &spec, 3001)).await;
    assert_eq!(why(again), Some(Why::NotAtRest));
    // A record that starts after a recovery was served before. One with no
    // recovery was not. A rest refuses both.
    for recoveries in [Vec::new(), vec![5]] {
        let rig = Rig::new();
        let spec = rig.spec(1);
        let written = !recoveries.is_empty();
        let record = Record {
            boot_id: BOOT.to_owned(),
            volume_id: spec.id.to_string(),
            holder: spec.holder.clone(),
            bind_counter: spec.bind_counter,
            list_version: spec.list_version,
            node_counter: spec.node_counter,
            layers: spec.layers.clone(),
            write: spec.write.clone(),
            device_id: 7,
            owner_tag: 55,
            phase: Phase::Starting,
            at_rest: false,
            flushed_at_stop: false,
            file_system_made: true,
            writes_in_doubt: false,
            rest_unconfirmed: false,
            rest_asked: false,
            recoveries,
            deleted: false,
        };
        let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
        dir.create(&record).unwrap();
        let (supervisor, _) = rig.start().await;
        let early = supervisor.rest(spec.id, SECOND).await;
        assert_eq!(why(early), Some(Why::NotLive));
        *lock(&rig.host.how) = How::FailStart;
        let failed = supervisor.serve(spec.clone()).await;
        assert!(matches!(failed, Err(Error::StartFailed { .. })));
        let record = rig.record(spec.id).unwrap();
        assert_eq!((record.phase, record.at_rest), (Phase::Stopping, !written));
    }
}

#[tokio::test]
async fn a_failed_volume_is_not_attached_again_and_its_files_stay() {
    for reason in [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        supervisor.serve(spec.clone()).await.unwrap();
        supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
        let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
        let record = dir.read(BOOT).unwrap().unwrap();
        dir.set_phase(&record.identity(), Phase::Failed(reason))
            .unwrap();
        let before = rig.record(spec.id);
        let refused = supervisor.serve(next(&rig, &spec, 3001)).await;
        assert!(matches!(refused, Err(Error::Refused { .. })), "{reason:?}");
        assert_eq!(rig.record(spec.id), before);
        assert!(exists(&rig, spec.id, &spec.write.data));
        let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
        assert_eq!(rested, Rested::Failed(reason));
    }
}

#[tokio::test]
async fn after_a_replace_the_old_write_file_and_the_dropped_layers_are_gone_and_the_kept_ones_stay()
{
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal_as(&rig, spec.id, 2001, Some("key-1"), None);
    seal(&rig, spec.id, 2002);
    supervisor.rest(spec.id, SECOND).await.unwrap();
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    // A higher list version without the first layer.
    let mut again = next(&rig, &spec, 3001);
    again.list_version += 1;
    again.layers.remove(0);
    supervisor.serve(again).await.unwrap();
    assert!(!exists(&rig, spec.id, &spec.write.data));
    assert!(!exists(&rig, spec.id, &write_file(2002, None).data));
    assert!(exists(&rig, spec.id, &write_file(2001, None).data));
    assert!(exists(&rig, spec.id, &write_file(3001, None).data));
}

#[tokio::test]
async fn a_rest_of_a_volume_whose_program_is_gone_asks_it_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.host.die(spec.id);
    let before = rig.record(spec.id);
    rig.calls();
    let rested = supervisor.rest(spec.id, SECOND).await;
    assert!(matches!(rested, Ok(Rested::NotInTime)), "{rested:?}");
    assert_eq!(rig.record(spec.id), before);
    assert!(!rig.calls().iter().any(|call| call == "rest"));
}

#[tokio::test]
async fn a_replace_that_waited_for_the_old_device_takes_no_other_record() {
    // While it waits, the volume is forgotten, or another serve replaces
    // its record.
    for forgotten in [true, false] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = suspended(&rig, &supervisor, 1).await;
        let told = Arc::new(Notify::new());
        *lock(&supervisor.inner.stop_at) = Some((Cut::ServeDeviceEnded, Arc::clone(&told)));
        let (one, again) = (supervisor.clone(), next(&rig, &spec, 3001));
        let served = tokio::spawn(async move { one.serve(again).await });
        told.notified().await;
        *lock(&supervisor.inner.stop_at) = None;
        if forgotten {
            supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
        } else {
            let other = next(&rig, &spec, 4001);
            supervisor.serve(other).await.unwrap();
        }
        let left = rig.record(spec.id);
        rig.calls();
        supervisor.inner.go.notify_one();
        let served = served.await.unwrap();
        if forgotten {
            assert!(matches!(served, Err(Error::NoRecord { .. })), "{served:?}");
        } else {
            assert_eq!(why(served), Some(Why::Ended));
        }
        assert_eq!(rig.record(spec.id), left);
        assert!(rig.calls().is_empty());
    }
}

#[tokio::test]
async fn a_flush_that_failed_while_the_program_was_asked_leaves_no_mark() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let record = rig.record(spec.id).unwrap();
    let serve = (record.device_id, record.owner_tag);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::RestAsked, Arc::clone(&told)));
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    told.notified().await;
    // The program has answered that it rests.
    let two = supervisor.clone();
    let failure = tokio::spawn(async move { two.fail_flush(volume).await });
    while !supervisor.inner.flush_failed(volume, serve) {
        tokio::task::yield_now().await;
    }
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    failure.await.unwrap().unwrap();
    let record = rig.record(volume).unwrap();
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
    assert!(!record.at_rest);
}

#[tokio::test]
async fn a_serve_again_with_no_owner_tag_writes_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let again = next(&rig, &spec, 3001);
    let before = rig.record(spec.id);
    rig.tags.fail_once.store(true, SeqCst);
    let refused = supervisor.serve(again.clone()).await;
    assert!(matches!(refused, Err(Error::Tag { .. })), "{refused:?}");
    assert_eq!(rig.record(spec.id), before);
    assert_eq!(supervisor.serve(again).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_repeat_whose_list_names_a_file_without_its_digest_goes_on() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal_as(&rig, spec.id, 2001, None, Some("a".repeat(64)));
    supervisor.rest(spec.id, SECOND).await.unwrap();
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let mut again = next(&rig, &spec, 3001);
    again.layers[0].local = Some(LocalFile {
        file: spec.write.data.clone(),
        digest: None,
    });
    assert_eq!(supervisor.serve(again.clone()).await.unwrap(), device(7));
    assert_eq!(supervisor.serve(again.clone()).await.unwrap(), device(7));
    // Another digest is another spec.
    again.layers[0].local.as_mut().unwrap().digest = Some("b".repeat(64));
    let other = supervisor.serve(again).await;
    assert_eq!(why(other), Some(Why::OtherSpec));
}

#[tokio::test]
async fn a_serve_before_the_mark_of_a_failed_start_is_told_to_ask_again() {
    let mut rig = Rig::new();
    rig.config.device_limit = Duration::from_millis(500);
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.host.how) = How::FailStart;
    rig.devices.hang_end.store(true, SeqCst);
    rig.calls();
    let (one, first) = (supervisor.clone(), spec.clone());
    let failed = tokio::spawn(async move { one.serve(first).await });
    while !rig.calls().iter().any(|call| call.starts_with("end ")) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let other = next(&rig, &spec, 3001);
    let early = supervisor.serve(other.clone()).await;
    assert_eq!(why(early), Some(Why::RestPending));
    // The end of the device had no answer, so no mark follows.
    let failed = failed.await.unwrap();
    assert!(
        matches!(failed, Err(Error::StartFailed { at_rest: false, .. })),
        "{failed:?}"
    );
    let late = supervisor.serve(other).await;
    assert_eq!(why(late), Some(Why::NotAtRest));
}

/// A volume with one sealed layer under `key`, stopped.
async fn stopped_with_a_layer(rig: &Rig, supervisor: &Supervisor, key: Option<&str>) -> Uuid {
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal_as(rig, spec.id, 2001, key, None);
    supervisor.rest(spec.id, SECOND).await.unwrap();
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    spec.id
}

#[tokio::test]
async fn forget_of_a_volume_that_lives_on_is_refused_while_a_layer_has_no_key() {
    for (key, is_refused) in [(None, true), (Some("key-1"), false)] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let volume = stopped_with_a_layer(&rig, &supervisor, key).await;
        let before = rig.record(volume);
        rig.calls();
        let forgotten = supervisor.forget(volume, rig.kept(volume)).await;
        if is_refused {
            assert!(
                matches!(
                    forgotten,
                    Err(Error::Refused {
                        why: Why::LayerNotStored,
                        ..
                    })
                ),
                "{forgotten:?}"
            );
            assert_eq!(rig.record(volume), before);
            assert!(rig.calls().is_empty());
        } else {
            forgotten.unwrap();
            assert_eq!(rig.record(volume), None);
        }
    }
}

#[tokio::test]
async fn forget_kept_asks_again_after_the_wait_for_the_device() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    supervisor
        .set_layer_key(
            spec.id,
            &spec.holder,
            spec.bind_counter,
            spec.write.id,
            "key-1",
        )
        .await
        .unwrap();
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ForgetDeviceEnded, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let mode = rig.kept(spec.id);
    let forget = tokio::spawn(async move { one.forget(id, mode).await });
    told.notified().await;
    // The record was at rest when the forget looked first. No verb takes
    // that back while it waits, so the test writes it.
    let mut record = rig.record(spec.id).unwrap();
    record.at_rest = false;
    record.flushed_at_stop = true;
    let directory = rig.config.directory_of(spec.id);
    std::fs::remove_file(directory.join(pplx_space_disk_record::RECORD_FILE)).unwrap();
    RecordDir::open(&directory)
        .unwrap()
        .create(&record)
        .unwrap();
    std::fs::write(directory.join(&record.write.data), b"made-up bytes").unwrap();
    supervisor.inner.go.notify_one();
    let forgotten = forget.await.unwrap();
    assert_eq!(why(forgotten), Some(Why::WriteFileNotSealed));
    assert_eq!(rig.record(spec.id), Some(record.clone()));
    assert!(exists(&rig, spec.id, &record.write.data));
}

#[tokio::test]
async fn forget_kept_refuses_a_record_that_is_not_at_rest_at_first_look() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    assert!(rig.host.stand_in(spec.id).guest_write());
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let before = rig.record(spec.id);
    assert!(before.as_ref().unwrap().flush_known());
    rig.calls();
    let forgotten = supervisor.forget(spec.id, VolumeKept).await;
    assert_eq!(why(forgotten), Some(Why::WriteFileNotSealed));
    assert_eq!(rig.record(spec.id), before);
    assert!(rig.calls().is_empty());
    assert!(exists(&rig, spec.id, &spec.write.data));
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
}

#[tokio::test]
async fn forget_of_a_deleted_volume_removes_the_record_that_names_a_layer_with_no_key() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let volume = stopped_with_a_layer(&rig, &supervisor, None).await;
    let forgotten = supervisor.forget(volume, VolumeDeleted).await;
    forgotten.unwrap();
    assert_eq!(rig.record(volume), None);
}

#[tokio::test]
async fn a_replace_of_a_volume_that_is_marked_removes_nothing() {
    for (step, unlookable) in [
        (Cut::ReplaceChecked, false),
        (Cut::ReplaceRecorded, false),
        (Cut::ReplaceRecorded, true),
    ] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = suspended(&rig, &supervisor, 1).await;
        let directory = rig.config.directory_of(spec.id);
        let asked = next(&rig, &spec, 3001);
        let before = rig.record(spec.id).unwrap();
        let old = directory.join(&before.write.data);
        std::fs::write(&old, b"made-up bytes").unwrap();
        let told = Arc::new(Notify::new());
        *lock(&supervisor.inner.stop_at) = Some((step, Arc::clone(&told)));
        let one = supervisor.clone();
        let serve = tokio::spawn(async move { one.serve(asked).await });
        told.notified().await;
        if unlookable {
            lock(&UNLOOKABLE).push(directory.clone());
        } else {
            std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
        }
        supervisor.inner.go.notify_one();
        assert!(serve.await.unwrap().is_err(), "{unlookable}");
        assert!(old.exists(), "{unlookable}");
        if matches!(step, Cut::ReplaceChecked) {
            assert_eq!(rig.record(spec.id).unwrap(), before);
        }
    }
}

async fn key(
    supervisor: &Supervisor,
    spec: &VolumeSpec,
    layer: Uuid,
    key: &str,
) -> Result<(), Error> {
    let (holder, bind) = (&spec.holder, spec.bind_counter);
    let set = supervisor.set_layer_key(spec.id, holder, bind, layer, key);
    tokio::time::timeout(SECOND * 5, set).await.unwrap()
}

fn first_key(rig: &Rig, volume: Uuid) -> Option<String> {
    let record = rig.record(volume);
    record.and_then(|record| record.layers[0].key.clone())
}

/// A served volume with one sealed layer that has no key.
async fn served_with_a_layer(rig: &Rig, supervisor: &Supervisor) -> (VolumeSpec, Uuid) {
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(rig, spec.id, 2001);
    let layer = spec.write.id;
    (spec, layer)
}

#[tokio::test]
async fn a_key_of_another_holder_bind_or_layer_is_refused() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    let before = rig.record(spec.id);
    let mut other = spec.clone();
    other.holder.push('x');
    let refused = key(&supervisor, &other, layer, "key-1").await;
    assert_eq!(why(refused), Some(Why::OtherHolder));
    let mut other = spec.clone();
    other.bind_counter += 1;
    let refused = key(&supervisor, &other, layer, "key-1").await;
    assert_eq!(why(refused), Some(Why::OtherBind));
    let unknown = key(&supervisor, &spec, Uuid::from_u128(9999), "key-1").await;
    assert!(
        matches!(
            unknown,
            Err(Error::Record {
                source: RecordError::NoLayer,
                ..
            })
        ),
        "{unknown:?}"
    );
    assert_eq!(rig.record(spec.id), before);
}

#[tokio::test]
async fn a_key_for_a_record_of_another_boot_is_refused() {
    let mut rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    drop(supervisor);
    rig.config.boot_id = "another-boot".to_owned();
    let (supervisor, _) = rig.start().await;
    let refused = key(&supervisor, &spec, layer, "key-1").await;
    assert!(
        matches!(refused, Err(Error::OtherBoot { .. })),
        "{refused:?}"
    );
    assert_eq!(first_key(&rig, spec.id), None);
}

#[tokio::test]
async fn of_two_keys_for_one_layer_at_once_one_is_taken() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    let (one, two) = tokio::join!(
        key(&supervisor, &spec, layer, "key-1"),
        key(&supervisor, &spec, layer, "key-2"),
    );
    let (winner, lost) = match (one, two) {
        (Ok(()), Err(lost)) => ("key-1", lost),
        (Err(lost), Ok(())) => ("key-2", lost),
        both => panic!("{both:?}"),
    };
    assert!(
        matches!(
            lost,
            Error::Record {
                source: RecordError::LayerDiffers,
                ..
            }
        ),
        "{lost:?}"
    );
    assert_eq!(first_key(&rig, spec.id).as_deref(), Some(winner));
}

#[tokio::test]
async fn a_key_that_comes_while_a_forget_waits_for_the_device_is_seen_by_it() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal_as(&rig, spec.id, 2001, Some("key-1"), None);
    supervisor.rest(spec.id, SECOND).await.unwrap();
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ForgetDeviceEnded, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let mode = rig.kept(spec.id);
    let forget = tokio::spawn(async move { one.forget(id, mode).await });
    told.notified().await;
    key(&supervisor, &spec, spec.write.id, "key-1")
        .await
        .unwrap();
    // The write file that follows the seal is on disk.
    let write = rig.record(spec.id).unwrap().write;
    let data = rig.config.directory_of(spec.id).join(write.data);
    std::fs::write(data, b"made-up guest bytes").unwrap();
    supervisor.inner.go.notify_one();
    let forgotten = forget.await.unwrap();
    let why = why(forgotten);
    assert_eq!(why, Some(Why::FilesStand));
    assert!(rig.record(spec.id).is_some());
}

#[tokio::test]
async fn a_key_whose_write_was_not_synced_is_asked_again() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    supervisor.inner.fail_next_change.store(true, SeqCst);
    let failed = key(&supervisor, &spec, layer, "key-1").await;
    assert!(matches!(failed, Err(Error::Record { .. })), "{failed:?}");
    key(&supervisor, &spec, layer, "key-1").await.unwrap();
    assert_eq!(first_key(&rig, spec.id).as_deref(), Some("key-1"));
}

#[tokio::test]
async fn a_program_that_ends_after_a_key_leaves_the_write_file_to_the_next_attach() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    let written = rig.record(spec.id).unwrap().write;
    let data = rig.config.directory_of(spec.id).join(&written.data);
    std::fs::write(&data, b"made-up guest bytes").unwrap();
    key(&supervisor, &spec, layer, "key-1").await.unwrap();
    rig.host.die(spec.id);
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let other = next(&rig, &spec, 3001);
    let served = supervisor.serve(other).await;
    assert_eq!(why(served), Some(Why::NotAtRest));
    assert_eq!(rig.record(spec.id).unwrap().write, written);
    assert_eq!(std::fs::read(&data).unwrap(), b"made-up guest bytes");
    assert_eq!(first_key(&rig, spec.id).as_deref(), Some("key-1"));
}

#[tokio::test]
async fn a_serve_that_lists_the_layer_with_no_key_is_still_the_same_serve() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    let record = rig.record(spec.id).unwrap();
    let listed = VolumeSpec {
        layers: record.layers.clone(),
        write: record.write.clone(),
        ..spec.clone()
    };
    key(&supervisor, &spec, layer, "key-1").await.unwrap();
    supervisor.serve(listed).await.unwrap();
    assert_eq!(first_key(&rig, spec.id).as_deref(), Some("key-1"));
}

#[tokio::test]
async fn a_key_does_not_put_a_stopped_volume_at_rest() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, layer) = served_with_a_layer(&rig, &supervisor).await;
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let before = rig.record(spec.id).unwrap();
    key(&supervisor, &spec, layer, "key-1").await.unwrap();
    let mut keyed = before;
    keyed.layers[0].key = Some("key-1".into());
    assert_eq!(rig.record(spec.id), Some(keyed.clone()));
    let rested = supervisor.rest(spec.id, SECOND).await;
    // No program answers, so there is no rest.
    assert!(matches!(rested, Ok(Rested::NotInTime)), "{rested:?}");
    let other = next(&rig, &spec, 3001);
    let served = supervisor.serve(other).await;
    assert_eq!(why(served), Some(Why::NotAtRest));
    // The mark that the setup of the next attach wrote.
    keyed.layers[0].stored = true;
    assert_eq!(rig.record(spec.id), Some(keyed));
}

#[tokio::test]
async fn a_volume_whose_deletion_could_not_be_marked_is_not_served_again() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let again = next(&rig, &spec, 3001);
    let before = rig.record(spec.id);
    let full = std::io::ErrorKind::StorageFull;
    let fail = Arc::new(move || Err(std::io::Error::from(full)));
    *lock(&supervisor.inner.at_change) = Some(fail);
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    assert!(forgotten.is_err(), "{forgotten:?}");
    *lock(&supervisor.inner.at_change) = None;
    assert_eq!(rig.record(spec.id), before);
    rig.calls();
    let served = supervisor.serve(again).await;
    assert_eq!(why(served), Some(Why::Deleted));
    assert!(rig.calls().is_empty());
    assert_eq!(rig.record(spec.id), before);
    // The next forget goes on.
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    forgotten.unwrap();
    assert!(!rig.config.directory_of(spec.id).exists());
}

// A rest whose sync ended well marks no later attach. Every attach in one boot
// keeps the device number, so only the owner tag tells them apart. No rest ends
// while a sync hangs, so the test writes the mark itself.
#[tokio::test]
async fn a_rest_whose_sync_was_of_an_older_attach_asks_the_new_program_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(&rig, spec.id, 2001);
    let old = rig.record(spec.id).unwrap();
    assert_eq!((old.device_id, old.owner_tag), (7, 100));
    rig.sync.syncs.held.store(true, SeqCst);
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, Duration::MAX).await });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    rig.calls();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let ended = rig.calls();
    assert!(ended.iter().any(|call| call == "end 7 100"), "{ended:?}");
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
    supervisor.serve(next(&rig, &spec, 3001)).await.unwrap();
    let new = rig.record(spec.id).unwrap();
    assert_eq!((new.device_id, new.owner_tag), (7, 101));
    assert!(!new.at_rest);
    let file = rig.config.directory_of(spec.id).join("server.json");
    let before = std::fs::read(&file).unwrap();
    rig.calls();
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.release.notify_one();
    let rested = rest.await.unwrap();
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call == "rest"),
        "the new program was asked to rest: {calls:?}, the rest answered {rested:?}"
    );
    assert_eq!(
        std::fs::read(&file).unwrap(),
        before,
        "the new record changed"
    );
    assert!(matches!(rested, Ok(Rested::NotInTime)), "{rested:?}");
}

/// The old record's files are removed only after the new record is written.
/// So an attach that gives one of them a new use is refused with every file
/// still there.
#[tokio::test]
async fn an_attach_that_names_a_file_of_the_old_record_again_removes_nothing() {
    for case in 0..6 {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = suspended(&rig, &supervisor, 1).await;
        let directory = rig.config.directory_of(spec.id);
        let tree = || {
            let mut files: Vec<_> = std::fs::read_dir(&directory)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .map(|path| (path.clone(), std::fs::read(path).unwrap_or_default()))
                .collect();
            files.sort();
            files
        };
        let old = rig.record(spec.id).unwrap().write;
        std::fs::write(directory.join(&old.index), b"index").unwrap();
        let mut again = next(&rig, &spec, 3001);
        let used = if case % 2 == 0 {
            old.data.clone()
        } else {
            old.index.clone()
        };
        match case / 2 {
            0 => again.write.data = used,
            1 => again.write.index = used,
            _ => {
                again.list_version += 1;
                again.layers.push(Layer {
                    id: Uuid::from_u128(5000),
                    size: 10,
                    key: Some("key-new".to_owned()),
                    local: Some(LocalFile {
                        file: used,
                        digest: None,
                    }),
                    stored: false,
                    object: None,
                });
                again.write.parent = Some(Uuid::from_u128(5000));
            }
        }
        let (record, files) = (rig.record(spec.id), tree());
        rig.calls();
        let served = supervisor.serve(again).await;
        assert!(served.is_err(), "case {case}: {served:?}");
        assert_eq!(rig.record(spec.id), record, "case {case}");
        assert_eq!(tree(), files, "case {case}");
        let calls = rig.calls();
        assert!(
            !calls.iter().any(|call| call.starts_with("start")),
            "case {case}: {calls:?}"
        );
    }
}

/// What a call to remove the write file of `spec` answers.
async fn remove_write(supervisor: &Supervisor, spec: &VolumeSpec) -> Result<(), Error> {
    let (holder, bind) = (&spec.holder, spec.bind_counter);
    supervisor.remove_write_file(spec.id, holder, bind).await
}

/// The names in the volume's directory, in order.
fn listed(rig: &Rig, volume: Uuid) -> Vec<String> {
    let entries = std::fs::read_dir(rig.config.directory_of(volume)).unwrap();
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A [`suspended`] volume whose layer has a key, with both write files there.
async fn kept_at_rest(rig: &Rig, supervisor: &Supervisor) -> (VolumeSpec, WriteFile) {
    let spec = suspended(rig, supervisor, 1).await;
    let record = rig.record(spec.id).unwrap();
    let layer = record.layers[0].id;
    let (holder, bind) = (&spec.holder, spec.bind_counter);
    supervisor
        .set_layer_key(spec.id, holder, bind, layer, "made-up-key")
        .await
        .unwrap();
    mark_all_stored(rig, spec.id);
    let write = record.write;
    std::fs::write(rig.config.directory_of(spec.id).join(&write.index), b"").unwrap();
    (spec, write)
}

#[tokio::test]
async fn the_write_file_of_a_kept_volume_is_removed_and_the_record_and_layers_stay() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, write) = kept_at_rest(&rig, &supervisor).await;
    let record = rig.record(spec.id);
    let mut left = listed(&rig, spec.id);
    left.retain(|name| *name != write.data && *name != write.index);
    for _ in 0..2 {
        remove_write(&supervisor, &spec).await.unwrap();
        assert_eq!(listed(&rig, spec.id), left);
        assert_eq!(rig.record(spec.id), record);
    }
    // A new attach serves the volume as before.
    supervisor.serve(next(&rig, &spec, 3001)).await.unwrap();
}

#[tokio::test]
async fn the_write_file_of_a_volume_with_no_layer_stays() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let index = rig.config.directory_of(spec.id).join(&spec.write.index);
    std::fs::write(index, b"").unwrap();
    *lock(&rig.host.how) = How::FailStart;
    let failed = supervisor.serve(spec.clone()).await;
    assert!(
        matches!(failed, Err(Error::StartFailed { at_rest: true, .. })),
        "{failed:?}"
    );
    assert!(rig.record(spec.id).unwrap().layers.is_empty());
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::NoLayer));
    assert!(exists(&rig, spec.id, &spec.write.data));
    assert!(exists(&rig, spec.id, &spec.write.index));
}

#[tokio::test]
async fn the_write_file_with_a_write_after_the_last_seal_stays() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal_as(&rig, spec.id, 2001, Some("made-up-key"), None);
    assert!(rig.host.stand_in(spec.id).guest_write());
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::HoldsWrites);
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let write = rig.record(spec.id).unwrap().write;
    std::fs::write(rig.config.directory_of(spec.id).join(&write.index), b"").unwrap();
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::NotAtRest));
    assert!(exists(&rig, spec.id, &write.data));
    assert!(exists(&rig, spec.id, &write.index));
}

#[tokio::test]
async fn the_write_file_stays_unless_the_volume_is_stopped_at_rest_with_every_layer_stored() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::LayerNotStored));
    let other = VolumeSpec {
        bind_counter: 2,
        ..spec.clone()
    };
    let refused = remove_write(&supervisor, &other).await;
    assert_eq!(why(refused), Some(Why::OtherBind));
    let other = VolumeSpec {
        holder: "holder-b".to_owned(),
        ..spec.clone()
    };
    let refused = remove_write(&supervisor, &other).await;
    assert_eq!(why(refused), Some(Why::OtherHolder));

    let serving = rig.spec(2);
    supervisor.serve(serving.clone()).await.unwrap();
    let refused = remove_write(&supervisor, &serving).await;
    assert_eq!(why(refused), Some(Why::NotStopped));
    supervisor.stop(serving.id, StopMode::Clean).await.unwrap();
    let refused = remove_write(&supervisor, &serving).await;
    assert_eq!(why(refused), Some(Why::NotAtRest));
    assert!(exists(&rig, serving.id, &serving.write.data));

    supervisor.fail_flush(serving.id).await.unwrap();
    let refused = remove_write(&supervisor, &serving).await;
    assert_eq!(why(refused), Some(Why::Ended));
    assert!(exists(&rig, serving.id, &serving.write.data));

    let none = Rig::bare(9);
    let refused = remove_write(&supervisor, &none).await;
    assert!(
        matches!(refused, Err(Error::NoRecord { .. })),
        "{refused:?}"
    );
}

#[tokio::test]
async fn the_write_file_stays_while_a_program_of_the_volume_runs() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    // At rest and not yet stopped: the program still runs.
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(&rig, spec.id, 2001);
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    let layer = rig.record(spec.id).unwrap().layers[0].id;
    let (holder, bind) = (&spec.holder, spec.bind_counter);
    supervisor
        .set_layer_key(spec.id, holder, bind, layer, "made-up-key")
        .await
        .unwrap();
    mark_all_stored(&rig, spec.id);
    let before = listed(&rig, spec.id);
    let refused = remove_write(&supervisor, &spec).await;
    assert!(
        matches!(refused, Err(Error::StillRunning { .. })),
        "{refused:?}"
    );
    assert_eq!(listed(&rig, spec.id), before);
}

#[tokio::test]
async fn the_write_file_stays_after_a_marked_failed_flush_and_after_a_deletion_mark() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, write) = kept_at_rest(&rig, &supervisor).await;
    let directory = rig.config.directory_of(spec.id);
    let record = rig.record(spec.id).unwrap();
    RecordDir::open(&directory)
        .unwrap()
        .mark_deleted(&record.identity())
        .unwrap();
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::Deleted));
    assert!(exists(&rig, spec.id, &write.data));

    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, write) = kept_at_rest(&rig, &supervisor).await;
    let directory = rig.config.directory_of(spec.id);
    std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::Ended));
    assert!(exists(&rig, spec.id, &write.data));
}

/// Serves `spec` without the word on the file system, and says whether the
/// refusal left the directory as it was and asked nothing of any fill.
async fn refused_with_no_word(rig: &Rig, supervisor: &Supervisor, spec: &VolumeSpec) {
    let spec = VolumeSpec {
        file_system_made: false,
        ..spec.clone()
    };
    let tree = || {
        let entries = std::fs::read_dir(rig.config.directory_of(spec.id)).ok()?;
        let mut files: Vec<_> = entries
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), std::fs::read(path).unwrap_or_default()))
            .collect();
        files.sort();
        Some(files)
    };
    let before = tree();
    rig.calls();
    let refused = supervisor.serve(spec.clone()).await;
    // A record that says made has a name of its own for the refusal.
    let named = match rig.record(spec.id) {
        Some(_) => matches!(
            refused,
            Err(Error::Refused {
                why: Why::FileSystemMade,
                ..
            })
        ),
        None => matches!(refused, Err(Error::FileSystemNotMade { volume }) if volume == spec.id),
    };
    assert!(named, "{refused:?}");
    assert_eq!(rig.calls(), Vec::<String>::new());
    assert_eq!(tree(), before);
}

#[tokio::test]
async fn a_new_volume_is_not_served_without_word_that_its_file_system_was_made() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    refused_with_no_word(&rig, &supervisor, &spec).await;
    assert_eq!(supervisor.serve(spec).await.unwrap(), device(7));
    // A repeat of a serve that stands says it too.
    let spec = rig.spec(2);
    supervisor.serve(spec.clone()).await.unwrap();
    refused_with_no_word(&rig, &supervisor, &spec).await;
}

#[tokio::test]
async fn a_serve_after_a_rest_needs_the_word_on_the_file_system_again() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let again = next(&rig, &spec, 3001);
    refused_with_no_word(&rig, &supervisor, &again).await;
    supervisor.serve(again).await.unwrap();
}

#[tokio::test]
async fn a_serve_after_a_restart_needs_the_word_on_the_file_system_again() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.close().await.unwrap();
    let (supervisor, _) = rig.start().await;
    refused_with_no_word(&rig, &supervisor, &spec).await;
    supervisor.serve(spec).await.unwrap();
}

/// Serves, takes a write and stops by force: no flush is known to be good.
async fn forced(rig: &Rig, supervisor: &Supervisor) -> VolumeSpec {
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    assert!(rig.host.stand_in(spec.id).guest_write());
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    spec
}

fn not_known<T>(result: Result<T, Error>) {
    assert_eq!(why(result), Some(Why::FlushNotKnown));
}

#[tokio::test]
async fn a_write_file_whose_flush_is_not_known_is_kept_until_a_serve_again_and_a_clean_stop() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    let written = std::fs::read(&data).unwrap();
    let before = rig.record(spec.id);
    rig.calls();
    not_known(supervisor.forget(spec.id, VolumeKept).await);
    assert_eq!(rig.record(spec.id), before);
    assert!(rig.calls().is_empty());

    let served = supervisor.serve_again(spec.clone()).await.unwrap();
    assert_eq!(served, device(7));
    let record = rig.record(spec.id).unwrap();
    assert_eq!((record.phase, record.recoveries.len()), (Phase::Serving, 1));
    assert_eq!(record.write, spec.write);
    assert_eq!(std::fs::read(&data).unwrap(), written);
    // Sealed and at rest after the good flush: now the forget goes on.
    seal_as(&rig, spec.id, 2001, Some("key-1"), None);
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn serve_again_refuses_a_volume_that_is_marked_deleted() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    let there = rig.record(spec.id).unwrap();
    dir.mark_deleted(&there.identity()).unwrap();
    let before = rig.record(spec.id);
    rig.calls();
    let again = supervisor.serve_again(spec.clone()).await;
    assert_eq!(why(again), Some(Why::Deleted));
    assert_eq!(rig.record(spec.id), before);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn serve_again_refuses_a_volume_whose_deletion_could_not_be_marked() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    let before = rig.record(spec.id);
    let full = std::io::ErrorKind::StorageFull;
    let fail = Arc::new(move || Err(std::io::Error::from(full)));
    *lock(&supervisor.inner.at_change) = Some(fail);
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    assert!(forgotten.is_err(), "{forgotten:?}");
    *lock(&supervisor.inner.at_change) = None;
    rig.calls();
    let again = supervisor.serve_again(spec.clone()).await;
    assert_eq!(why(again), Some(Why::Deleted));
    assert!(rig.calls().is_empty());
    assert_eq!(rig.record(spec.id), before);
}

#[tokio::test]
async fn serve_again_takes_only_a_stopped_write_file_whose_flush_is_not_known() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let none = supervisor.serve_again(spec.clone()).await;
    assert!(matches!(none, Err(Error::NoRecord { .. })), "{none:?}");
    supervisor.serve(spec.clone()).await.unwrap();
    let serving = supervisor.serve_again(spec.clone()).await;
    assert_eq!(why(serving), Some(Why::NotStopped));
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let mut other = spec.clone();
    other.write.id = Uuid::from_u128(3001);
    let mut bound = spec.clone();
    bound.bind_counter += 1;
    let before = rig.record(spec.id);
    rig.calls();
    for (asked, refused) in [(other, Why::OtherSpec), (bound, Why::OtherBind)] {
        assert_eq!(why(supervisor.serve_again(asked).await), Some(refused));
    }
    assert_eq!(rig.record(spec.id), before);
    assert!(rig.calls().is_empty());
    // The plain serve of a record that stopped is still refused.
    assert_eq!(why(supervisor.serve(spec.clone()).await), Some(Why::Ended));
    supervisor.serve_again(spec.clone()).await.unwrap();
    let twice = supervisor.serve_again(spec.clone()).await;
    assert_eq!(why(twice), Some(Why::NotStopped));
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let before = rig.record(spec.id);
    rig.calls();
    assert_eq!(why(supervisor.serve_again(spec).await), Some(Why::Ended));
    assert_eq!(rig.record(Uuid::from_u128(1)), before);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn serve_again_refuses_a_volume_that_failed_or_is_marked() {
    for marked in [false, true] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = forced(&rig, &supervisor).await;
        if marked {
            let directory = rig.config.directory_of(spec.id);
            std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
        } else {
            supervisor.fail_flush(spec.id).await.unwrap();
        }
        rig.calls();
        let again = supervisor.serve_again(spec.clone()).await;
        assert_eq!(why(again), Some(Why::Ended), "{marked}");
        let phase = rig.record(spec.id).unwrap().phase;
        assert_eq!(phase, Phase::Failed(FailReason::FlushFailed), "{marked}");
        assert!(!rig.calls().iter().any(|call| call.starts_with("start")));
        let kept = supervisor.forget(spec.id, VolumeKept).await;
        assert_eq!(why(kept), Some(Why::WriteFileNotSealed), "{marked}");
        supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    }
}

#[tokio::test]
async fn a_serve_again_whose_start_fails_leaves_the_flush_not_known() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    *lock(&rig.host.how) = How::WrongTag;
    let again = supervisor.serve_again(spec.clone()).await;
    assert!(again.is_err(), "{again:?}");
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.phase, Phase::Stopping);
    assert!(!record.flush_known());
    not_known(supervisor.forget(spec.id, VolumeKept).await);
    *lock(&rig.host.how) = How::Good;
    supervisor.serve_again(spec).await.unwrap();
}

#[tokio::test]
async fn a_deleted_volume_is_forgotten_also_when_its_flush_is_not_known() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = forced(&rig, &supervisor).await;
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn the_write_file_of_another_boot_has_no_way_back() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    let (first, _) = rig.start().await;
    first.serve(spec.clone()).await.unwrap();
    first.stop(spec.id, StopMode::Forced).await.unwrap();
    let mut record = rig.record(spec.id).unwrap();
    first.close().await.unwrap();
    "boot-z".clone_into(&mut record.boot_id);
    let directory = rig.config.directory_of(spec.id);
    std::fs::remove_file(directory.join(pplx_space_disk_record::RECORD_FILE)).unwrap();
    RecordDir::open(&directory)
        .unwrap()
        .create(&record)
        .unwrap();
    let (supervisor, _) = rig.start().await;
    for _ in 0..2 {
        let again = supervisor.serve_again(spec.clone()).await;
        assert!(matches!(again, Err(Error::OtherBoot { .. })), "{again:?}");
    }
}

/// Writes `record` as the disk held it, boots the host and starts again. It
/// answers the reason for which the one tree stayed.
async fn after_a_crash(rig: &mut Rig, record: &Record) -> KeptReason {
    let volume = Uuid::try_parse(&record.volume_id).unwrap();
    let directory = rig.config.directory_of(volume);
    std::fs::remove_file(directory.join(pplx_space_disk_record::RECORD_FILE)).unwrap();
    // A create takes no mark, so each one is written again after it.
    let mut unmarked = record.clone();
    for layer in &mut unmarked.layers {
        layer.stored = false;
    }
    RecordDir::open(&directory)
        .unwrap()
        .create(&unmarked)
        .unwrap();
    if record.layers.iter().any(|layer| layer.stored) {
        mark_all_stored(rig, volume);
    }
    rig.config.boot_id = "another-boot".to_owned();
    let (supervisor, _) = rig.opened().await;
    let report = supervisor.start().await.unwrap();
    assert_eq!(report.removed, Vec::<Uuid>::new());
    report.kept[0].reason.clone()
}

/// The mark is not written yet when the program has said that it rests.
#[tokio::test]
async fn a_crash_before_the_mark_is_written_keeps_the_write_file() {
    let mut rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::RestAsked, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(id, SECOND).await });
    told.notified().await;
    let disk = rig.record(spec.id).unwrap();
    assert!(!disk.at_rest);
    supervisor.inner.go.notify_one();
    assert_eq!(rest.await.unwrap().unwrap(), Rested::AtRest);
    supervisor.close().await.unwrap();
    rig.host.die(spec.id);
    let reason = after_a_crash(&mut rig, &disk).await;
    assert_eq!(reason, KeptReason::FlushNotKnown);
    assert!(exists(&rig, spec.id, &spec.write.data));
}

/// The mark is off the disk before any program of the next attach runs.
#[tokio::test]
async fn the_mark_is_cleared_before_the_next_attach_starts_its_program() {
    let mut rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    assert!(rig.record(spec.id).unwrap().at_rest);
    let again = next(&rig, &spec, 3001);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ReplaceRecorded, Arc::clone(&told)));
    rig.calls();
    let one = supervisor.clone();
    let asked = again.clone();
    let mut serve = tokio::spawn(async move { one.serve(asked).await });
    tokio::select! {
        () = told.notified() => {}
        done = &mut serve => panic!("the serve ended first: {done:?}"),
    }
    let disk = rig.record(spec.id).unwrap();
    assert!(!disk.at_rest);
    assert!(!rig.calls().iter().any(|call| call.starts_with("start")));
    supervisor.inner.go.notify_one();
    serve.await.unwrap().unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.close().await.unwrap();
    after_a_crash(&mut rig, &disk).await;
    assert!(exists(&rig, spec.id, &again.write.data));
}

/// Writes, a clean stop and a new boot: the write file is the only copy.
#[tokio::test]
async fn the_writes_of_a_clean_stop_with_no_seal_stay_over_a_new_boot() {
    for keyed in [false, true] {
        let mut rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let mut spec = rig.spec(1);
        if keyed {
            let id = Uuid::from_u128(77);
            let (size, key) = (5, Some("key-1".to_owned()));
            spec.layers = vec![Layer {
                id,
                size,
                key,
                stored: false,
                object: None,
                local: None,
            }];
            spec.write.parent = Some(id);
        }
        supervisor.serve(spec.clone()).await.unwrap();
        assert!(rig.host.stand_in(spec.id).guest_write());
        let data = rig.config.directory_of(spec.id).join(&spec.write.data);
        let written = std::fs::read(&data).unwrap();
        supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
        supervisor.close().await.unwrap();
        rig.config.boot_id = "another-boot".to_owned();
        let (supervisor, _) = rig.opened().await;
        let report = supervisor.start().await.unwrap();
        assert_eq!(report.removed, Vec::<Uuid>::new(), "{keyed}");
        assert_eq!(report.kept[0].reason, KeptReason::WriteFileNotSealed);
        assert_eq!(std::fs::read(&data).unwrap(), written);
    }
}

/// Writes the record of `volume` again without the word on its file system,
/// as an earlier version wrote it.
fn forget_the_word(rig: &Rig, volume: Uuid) {
    let mut record = rig.record(volume).unwrap();
    record.file_system_made = false;
    let directory = rig.config.directory_of(volume);
    std::fs::remove_file(directory.join(pplx_space_disk_record::RECORD_FILE)).unwrap();
    RecordDir::open(&directory)
        .unwrap()
        .create(&record)
        .unwrap();
}

#[tokio::test]
async fn a_volume_with_no_layer_is_attached_again_only_on_its_own_write_file() {
    let mut rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.host.how) = How::FailStart;
    supervisor.serve(spec.clone()).await.unwrap_err();
    *lock(&rig.host.how) = How::Good;
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    let failed = rig.record(spec.id);
    let refused = supervisor.serve(next(&rig, &spec, 3001)).await;
    assert_eq!(why(refused), Some(Why::NoLayer));
    assert_eq!(rig.record(spec.id), failed);
    assert_eq!(std::fs::read(&data).unwrap(), b"made-up bytes");

    let same = VolumeSpec {
        bind_counter: 2,
        ..spec.clone()
    };
    supervisor.serve(same).await.unwrap();
    assert_eq!(std::fs::read(&data).unwrap(), b"made-up bytes");
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.write, spec.write);
    assert!(record.file_system_made);

    // Over a new boot too: no start removes the only copy.
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    let disk = rig.record(spec.id).unwrap();
    supervisor.close().await.unwrap();
    drop(supervisor);
    after_a_crash(&mut rig, &disk).await;
    assert_eq!(std::fs::read(&data).unwrap(), b"made-up bytes");
}

#[tokio::test]
async fn the_write_file_of_a_failed_first_serve_stays_over_a_new_boot() {
    let mut rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.host.how) = How::FailStart;
    supervisor.serve(spec.clone()).await.unwrap_err();
    *lock(&rig.host.how) = How::Good;
    let disk = rig.record(spec.id).unwrap();
    supervisor.close().await.unwrap();
    drop(supervisor);
    let reason = after_a_crash(&mut rig, &disk).await;
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    assert_eq!(std::fs::read(data).unwrap(), b"made-up bytes");
    assert_eq!(reason, KeptReason::NoLayer);
}

#[tokio::test]
async fn a_record_without_the_word_takes_no_new_attach_until_it_has_it() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.host.how) = How::FailStart;
    supervisor.serve(spec.clone()).await.unwrap_err();
    *lock(&rig.host.how) = How::Good;
    forget_the_word(&rig, spec.id);
    let before = rig.record(spec.id);
    let same = VolumeSpec {
        bind_counter: 2,
        ..spec.clone()
    };
    for asked in [same, next(&rig, &spec, 3001)] {
        let refused = supervisor.serve(asked).await;
        assert_eq!(why(refused), Some(Why::FileSystemNotRecorded));
        assert_eq!(rig.record(spec.id), before);
        assert!(exists(&rig, spec.id, &spec.write.data));
    }
    // A serve that goes on with its own record writes the word.
    let served = rig.spec(2);
    supervisor.serve(served.clone()).await.unwrap();
    forget_the_word(&rig, served.id);
    supervisor.serve(served.clone()).await.unwrap();
    assert!(rig.record(served.id).unwrap().file_system_made);
}

#[tokio::test]
async fn a_key_without_the_mark_lets_no_write_file_or_layer_go() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let record = rig.record(spec.id).unwrap();
    let layer = record.layers[0].id;
    let (holder, bind) = (&spec.holder, spec.bind_counter);
    supervisor
        .set_layer_key(spec.id, holder, bind, layer, "made-up-key")
        .await
        .unwrap();
    let before = (rig.record(spec.id), listed(&rig, spec.id));
    let refused = remove_write(&supervisor, &spec).await;
    assert_eq!(why(refused), Some(Why::LayerNotStored));
    // A new list that drops the layer, and one that holds it.
    let holds = next_unmarked(&rig, &spec, 3001);
    let mut drops = holds.clone();
    drops.list_version += 1;
    drops.layers.clear();
    drops.write.parent = None;
    let listed_before = listed(&rig, spec.id);
    for asked in [holds, drops] {
        let refused = supervisor.serve(asked).await;
        assert_eq!(why(refused), Some(Why::LayerNotStored));
        assert_eq!(rig.record(spec.id), before.0);
        assert_eq!(listed(&rig, spec.id), listed_before);
    }
}

#[tokio::test]
async fn serve_again_without_the_word_on_the_file_system_starts_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let before = rig.record(spec.id);
    let unsaid = VolumeSpec {
        file_system_made: false,
        ..spec.clone()
    };
    rig.calls();
    let refused = supervisor.serve_again(unsaid).await;
    assert_eq!(why(refused), Some(Why::FileSystemMade));
    assert_eq!(rig.calls(), Vec::<String>::new());
    assert_eq!(rig.record(spec.id), before);
}

/// Every file of the volume's directory, with its bytes.
fn contents(rig: &Rig, volume: Uuid) -> Vec<(String, Vec<u8>)> {
    let directory = rig.config.directory_of(volume);
    listed(rig, volume)
        .into_iter()
        .map(|name| {
            let bytes = std::fs::read(directory.join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

/// A new attach that the record refuses, as one change of a good list, and
/// the name of the refusal.
type BadAttach = (&'static str, fn(&Record, &mut VolumeSpec));

#[tokio::test]
async fn every_refusal_of_the_record_comes_before_the_old_device_is_ended() {
    let bad: [BadAttach; 14] = [
        ("BindCounterLower", |_, spec| spec.bind_counter = 1),
        ("NodeCounterLower", |_, spec| spec.node_counter = 1),
        ("ListVersionLower", |_, spec| spec.list_version = 1),
        ("OtherHolder", |_, spec| spec.holder = "holder-b".to_owned()),
        ("SameOwnerTag", |_, _| {}),
        ("UsedAgain", |old, spec| spec.write.id = old.layers[0].id),
        ("UsedAgain", |old, spec| {
            spec.write.data = old.write.data.clone()
        }),
        ("OtherList", |_, spec| {
            spec.layers.remove(0);
        }),
        ("ListLacksLayer", |_, spec| {
            spec.list_version = 3;
            spec.layers.pop();
        }),
        ("ListTurnsLayers", |_, spec| {
            spec.list_version = 3;
            spec.layers.reverse();
        }),
        ("LayerDiffers", |_, spec| spec.layers[0].size += 1),
        ("NotANewStart", |_, spec| spec.layers[0].stored = true),
        ("Invalid", |_, spec| spec.write.parent = None),
        // The volume has no layer, and the list names one beside its file.
        ("UsedAgain", |old, spec| {
            spec.write = old.write.clone();
            spec.layers = vec![Layer {
                id: Uuid::from_u128(77),
                size: 5,
                key: Some("made-up-key".to_owned()),
                stored: false,
                object: None,
                local: None,
            }];
        }),
    ];
    for (number, (name, change)) in bad.into_iter().enumerate() {
        for program_ended in [false, true] {
            let case = format!("case {number} {name}, program ended: {program_ended}");
            let rig = Rig::new();
            let (supervisor, _) = rig.start().await;
            let mut spec = rig.spec(1);
            (spec.bind_counter, spec.list_version, spec.node_counter) = (2, 2, 2);
            supervisor.serve(spec.clone()).await.unwrap();
            // The last case is of a volume with no layer.
            if number != 13 {
                seal(&rig, spec.id, 2001);
                seal(&rig, spec.id, 2002);
            }
            supervisor.rest(spec.id, SECOND).await.unwrap();
            let good = if number == 13 {
                VolumeSpec {
                    bind_counter: 3,
                    ..spec.clone()
                }
            } else {
                next(&rig, &spec, 3001)
            };
            if program_ended {
                rig.host.die(spec.id);
            }
            let old = rig.record(spec.id).unwrap();
            let mut asked = good.clone();
            change(&old, &mut asked);
            let given = rig.tags.given.load(SeqCst);
            if name == "SameOwnerTag" {
                rig.tags.given.store(old.owner_tag, SeqCst);
            }
            let before = contents(&rig, spec.id);
            rig.calls();
            let refused = supervisor.serve(asked).await;
            let Err(Error::Record { source, .. }) = &refused else {
                panic!("{case}: {refused:?}");
            };
            assert!(
                format!("{source:?}").starts_with(name),
                "{case}: {source:?}"
            );
            // No program was asked anything and no device was ended.
            assert_eq!(rig.calls(), Vec::<String>::new(), "{case}");
            assert_eq!(contents(&rig, spec.id), before, "{case}");
            // The list without the change is taken.
            rig.tags.given.store(given + 1, SeqCst);
            if !program_ended {
                supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
            }
            assert_eq!(supervisor.serve(good).await.unwrap(), device(7), "{case}");
        }
    }
}

#[tokio::test]
async fn a_seal_on_a_volume_at_rest_is_refused() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let before = rig.record(spec.id).unwrap();
    let sealed = SealedLayer {
        id: before.write.id,
        size: 10,
        local: LocalFile {
            file: before.write.data.clone(),
            digest: None,
        },
        key: None,
    };
    let next = NewWrite {
        id: Uuid::from_u128(77),
        data: "next.data".to_owned(),
        index: "next.index".to_owned(),
    };
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    let refused = dir.seal(&before.identity(), before.write.id, sealed, next);
    assert!(matches!(refused, Err(RecordError::AtRest)), "{refused:?}");
    assert_eq!(rig.record(spec.id), Some(before));
}

#[tokio::test]
async fn a_forget_keeps_the_record_of_a_layer_sealed_just_before_the_rest() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let before = rig.record(spec.id);
    let forgotten = supervisor.forget(spec.id, VolumeKept).await;
    assert!(
        matches!(
            forgotten,
            Err(Error::Refused {
                why: Why::LayerNotStored,
                ..
            })
        ),
        "{forgotten:?}"
    );
    assert_eq!(rig.record(spec.id), before);
}

// A failed flush that is told late, over serves of one write file: also where
// a change of the record says it failed and the read after it fails.

const FAILED: Phase = Phase::Failed(FailReason::FlushFailed);

/// A volume whose program is gone while a sync of its device still hangs.
async fn hung(rig: &Rig) -> (Supervisor, VolumeSpec, JoinHandle<Synced>) {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let old = held_sync(rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    (supervisor, spec, old)
}

/// A good sync of the serve that runs now, then the seal of its file.
async fn seal_now(rig: &Rig, supervisor: &Supervisor, volume: Uuid) {
    let synced = match supervisor.sync_for_seal(volume, SECOND).await.unwrap() {
        SealSync::Good(synced) => synced,
        other => panic!("{other:?}"),
    };
    let record = rig.record(volume).unwrap();
    let layer = SealedLayer {
        id: record.write.id,
        size: 10,
        local: LocalFile {
            file: record.write.data.clone(),
            digest: None,
        },
        key: None,
    };
    let file = NewWrite {
        id: Uuid::from_u128(2001),
        data: "write2001.data".to_owned(),
        index: "write2001.index".to_owned(),
    };
    supervisor.seal(synced, layer, file).await.unwrap();
}

fn rest_mark(rig: &Rig, volume: Uuid) {
    let record = rig.record(volume).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(volume)).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
}

/// Makes the next change of the record say that it failed, though it is
/// written, and the read after it fail. With `tell`, the held sync fails
/// inside that change.
fn lose(rig: &Rig, supervisor: &Supervisor, volume: Uuid, tell: bool) {
    let inner = Arc::downgrade(&supervisor.inner);
    let syncs = Arc::clone(&rig.sync.syncs);
    let once = AtomicBool::new(false);
    let hook = move || {
        if once.swap(true, SeqCst) {
            return Ok(());
        }
        let inner = inner.upgrade().unwrap();
        if tell {
            syncs.fail.store(true, SeqCst);
            syncs.release.notify_one();
            let noted = || inner.entries().get(&volume).is_some_and(|e| e.flush_failed);
            for _ in 0..5000 {
                if noted() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            assert!(noted(), "the failure was not noted inside the change");
        }
        inner.reads_to_a_failure.store(1, SeqCst);
        inner.fail_next_change.store(true, SeqCst);
        Ok(())
    };
    *lock(&supervisor.inner.at_change) = Some(Arc::new(hook));
}

/// A call whose change of the record is lost as [`lose`] does it: a serve
/// again, or with `attach` a new attach.
async fn lost_call(
    rig: &Rig,
    supervisor: &Supervisor,
    spec: &VolumeSpec,
    attach: bool,
    tell: bool,
) {
    let before = rig.record(spec.id).unwrap().owner_tag;
    let step = if attach {
        Cut::ReplaceChecked
    } else {
        Cut::ServeDeviceEnded
    };
    let reached = stop_at(supervisor, step);
    let (one, two) = (supervisor.clone(), spec.clone());
    let mut call = tokio::spawn(async move {
        if attach {
            one.serve(two).await
        } else {
            one.serve_again(two).await
        }
    });
    // A call that ends before its step fails the test: it never hangs it.
    tokio::select! {
        done = &mut call => panic!("the call ended before its step: {done:?}"),
        () = reached.notified() => {}
    }
    *lock(&supervisor.inner.stop_at) = None;
    lose(rig, supervisor, spec.id, tell);
    supervisor.inner.go.notify_one();
    let called = call.await.unwrap();
    *lock(&supervisor.inner.at_change) = None;
    supervisor.inner.reads_to_a_failure.store(0, SeqCst);
    assert!(called.is_err(), "{called:?}");
    assert_ne!(rig.record(spec.id).unwrap().owner_tag, before);
}

fn still_failed(rig: &Rig, supervisor: &Supervisor, volume: Uuid) {
    assert_eq!(rig.record(volume).unwrap().phase, FAILED);
    assert_eq!(supervisor.endpoint(volume), None);
}

async fn ends_failed(rig: &Rig, supervisor: &Supervisor, volume: Uuid) {
    let synced = supervisor.sync_device(volume, SECOND).await;
    assert!(
        matches!(synced, Ok(Synced::Failed(FailReason::FlushFailed))),
        "{synced:?}"
    );
    still_failed(rig, supervisor, volume);
}

#[tokio::test]
async fn a_failure_told_while_an_attach_loses_its_read_fails_the_next_serve() {
    let rig = Rig::new();
    let (supervisor, spec, old) = hung(&rig).await;
    rest_mark(&rig, spec.id);
    let mut again = next(&rig, &spec, 3001);
    again.write = spec.write.clone();
    again.bind_counter += 1;
    lost_call(&rig, &supervisor, &again, true, true).await;
    old.await.unwrap();
    rig.sync.syncs.fail.store(false, SeqCst);
    let _ = supervisor.serve(again).await;
    ends_failed(&rig, &supervisor, spec.id).await;
}

/// The record is moved by hand. A new attach with another file whose read is
/// lost leaves the entry of the old file: a second lost read, of a serve again
/// of the new file, must not put its tag on that entry.
#[tokio::test]
async fn a_lost_read_puts_its_tag_on_no_entry_of_another_serve() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    seal(&rig, spec.id, 2001);
    let mut sealed = next_unmarked(&rig, &spec, 2001);
    sealed.write = rig.record(spec.id).unwrap().write;
    let old = held_sync(&rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    rest_mark(&rig, spec.id);
    let mut other = next(&rig, &sealed, 3001);
    other.bind_counter += 1;
    lost_call(&rig, &supervisor, &other, true, false).await;
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.set_phase(&record.identity(), Phase::Stopping).unwrap();
    lost_call(&rig, &supervisor, &other, false, false).await;
    supervisor.serve(other).await.unwrap();
    fail_the_held_sync(&rig, old).await;
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert!(matches!(synced, Ok(Synced::Done)), "{synced:?}");
    assert_eq!(rig.record(spec.id).unwrap().phase, Phase::Serving);
    assert!(supervisor.endpoint(spec.id).is_some());
}

/// The record is moved by hand: it has the tag of the lost read, and no call
/// has noted it when the serve again comes.
#[tokio::test]
async fn a_serve_again_from_a_tag_that_was_not_noted_takes_the_failure() {
    let rig = Rig::new();
    let (supervisor, spec, old) = hung(&rig).await;
    lost_call(&rig, &supervisor, &spec, false, false).await;
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.set_phase(&record.identity(), Phase::Stopping).unwrap();
    fail_the_held_sync(&rig, old).await;
    let _ = supervisor.serve_again(spec.clone()).await;
    ends_failed(&rig, &supervisor, spec.id).await;
}

#[tokio::test]
async fn a_failure_of_the_first_serve_fails_the_third_after_its_seal() {
    let rig = Rig::new();
    let (supervisor, spec, old) = hung(&rig).await;
    supervisor.serve_again(spec.clone()).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec.clone()).await.unwrap();
    seal_now(&rig, &supervisor, spec.id).await;
    fail_the_held_sync(&rig, old).await;
    still_failed(&rig, &supervisor, spec.id);
}

/// Takes a first supervisor to `step` of a rest and leaves its task there,
/// as if the process had ended.
async fn gone_at(rig: &Rig, step: Cut) -> (Supervisor, VolumeSpec) {
    let (first, _) = rig.start().await;
    let spec = rig.spec(1);
    first.serve(spec.clone()).await.unwrap();
    let reached = stop_at(&first, step);
    let (one, id) = (first.clone(), spec.id);
    drop(tokio::spawn(async move { one.rest(id, SECOND).await }));
    reached.notified().await;
    rig.calls();
    (first, spec)
}

fn asks(rig: &Rig) -> usize {
    rig.calls().iter().filter(|call| *call == "rest").count()
}

/// The next supervisor asks again when the first one goes away between the
/// intent and the mark, and marks once.
#[tokio::test]
async fn a_rest_that_was_not_recorded_is_finished_by_the_next_supervisor() {
    for step in [Cut::RestIntended, Cut::RestAsked] {
        let rig = Rig::new();
        let (_first, spec) = gone_at(&rig, step).await;
        let record = rig.record(spec.id).unwrap();
        assert!(record.rest_asked && !record.at_rest, "{step:?} {record:?}");
        let syncs = rig.sync.syncs.asked.load(SeqCst);
        let (next, _) = rig.start().await;
        assert!(rig.sync.syncs.asked.load(SeqCst) > syncs, "{step:?}");
        assert_eq!(asks(&rig), 1, "{step:?}");
        let record = rig.record(spec.id).unwrap();
        assert!(record.at_rest && !record.rest_asked, "{step:?} {record:?}");
        assert_eq!(next.endpoint(spec.id), None, "{step:?}");
        next.close().await.unwrap();
        let (_third, _) = rig.start().await;
        assert_eq!(asks(&rig), 0, "{step:?}");
    }
}

/// The intent alone is not a mark: with no good answer the record is not at
/// rest, and no later serve takes it as one.
#[tokio::test]
async fn the_intent_of_a_rest_alone_is_never_read_as_rest() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    // The open and the start each ask for health before the rest is asked.
    let word = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some(VecDeque::from([word(), word(), Step::Fails]));
    let (next, _) = rig.start().await;
    assert_eq!(asks(&rig), 1);
    let record = rig.record(spec.id).unwrap();
    assert!(record.rest_asked && !record.at_rest, "{record:?}");
    next.stop(spec.id, StopMode::Forced).await.unwrap();
    assert!(!rig.record(spec.id).unwrap().at_rest);
    let served = next.serve(self::next(&rig, &spec, 3001)).await;
    assert!(why(served).is_some());
}

/// A program that holds writes did not come to rest: the intent goes away
/// and the volume is served as before.
#[tokio::test]
async fn the_intent_of_a_rest_is_taken_away_when_the_program_holds_writes() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    let word = || says(MgrPhase::Serving, 7, 100);
    let holds = Step::Rests(RestAnswer::HoldsWrites);
    *lock(&rig.control.script) = Some(VecDeque::from([word(), word(), holds, word()]));
    let (next, _) = rig.start().await;
    assert_eq!(asks(&rig), 1);
    let record = rig.record(spec.id).unwrap();
    assert!(!record.rest_asked && !record.at_rest, "{record:?}");
    assert_eq!(record.phase, Phase::Serving);
    assert!(next.endpoint(spec.id).is_some());
}

/// A volume that is started again after its rest did not end is served: the
/// next supervisor must not put it at rest.
#[tokio::test]
async fn a_start_again_takes_the_intent_of_a_rest_away() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    let word = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some(VecDeque::from([word(), word(), Step::Fails]));
    let (next, _) = rig.start().await;
    *lock(&rig.control.script) = None;
    next.stop(spec.id, StopMode::Forced).await.unwrap();
    next.serve_again(spec.clone()).await.unwrap();
    assert!(!rig.record(spec.id).unwrap().rest_asked);
    next.close().await.unwrap();
    rig.calls();
    let (third, _) = rig.start().await;
    assert_eq!(asks(&rig), 0);
    assert!(third.endpoint(spec.id).is_some());
}

/// A seal can call the intent off after the start found it and before the
/// program is asked: the next supervisor then asks nothing.
#[tokio::test]
async fn an_intent_that_goes_while_the_replay_syncs_is_not_asked_again() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    let syncs = rig.sync.syncs.asked.load(SeqCst);
    rig.sync.syncs.held.store(true, SeqCst);
    let (next, _) = rig.opened().await;
    let other = next.clone();
    let start = tokio::spawn(async move { other.start().await });
    while rig.sync.syncs.asked.load(SeqCst) == syncs {
        tokio::task::yield_now().await;
    }
    // What a seal does to the intent.
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    let record = rig.record(spec.id).unwrap();
    dir.set_rest_asked(&record.identity(), false).unwrap();
    rig.sync.syncs.release.notify_one();
    start.await.unwrap().unwrap();
    assert_eq!(asks(&rig), 0);
    let record = rig.record(spec.id).unwrap();
    assert!(!record.rest_asked && !record.at_rest, "{record:?}");
}

/// A seal after a rest that was not in time: the intent was one of the old
/// write file, so the next supervisor does not put the volume at rest.
#[tokio::test]
async fn a_seal_takes_the_intent_of_a_rest_away() {
    let rig = Rig::new();
    let (first, _) = rig.start().await;
    let spec = rig.spec(1);
    first.serve(spec.clone()).await.unwrap();
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Hangs]));
    let rested = first.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::NotInTime);
    assert!(rig.record(spec.id).unwrap().rest_asked);
    *lock(&rig.control.script) = None;
    seal_now(&rig, &first, spec.id).await;
    assert!(!rig.record(spec.id).unwrap().rest_asked);
    first.close().await.unwrap();
    rig.calls();
    let (next, _) = rig.start().await;
    assert_eq!(asks(&rig), 0);
    let record = rig.record(spec.id).unwrap();
    assert!(
        !record.at_rest && record.phase == Phase::Serving,
        "{record:?}"
    );
    assert!(next.endpoint(spec.id).is_some());
}

#[tokio::test]
async fn a_forget_of_a_kept_volume_that_was_refused_passes_once_the_cause_is_gone() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let mode = rig.kept(spec.id);
    let before = rig.record(spec.id);
    let refused = supervisor.forget(spec.id, mode).await;
    assert_eq!(why(refused), Some(Why::LayerNotStored));
    assert_eq!(rig.record(spec.id), before);
    key(&supervisor, &spec, spec.write.id, "key-1")
        .await
        .unwrap();
    let stray = rig.config.directory_of(spec.id).join("stray");
    std::fs::write(&stray, b"made-up bytes").unwrap();
    let refused = supervisor.forget(spec.id, mode).await;
    assert_eq!(why(refused), Some(Why::FilesStand));
    std::fs::remove_file(&stray).unwrap();
    supervisor.forget(spec.id, mode).await.unwrap();
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn a_forget_of_a_kept_volume_whose_record_cannot_be_read_removes_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    let record = rig.config.directory_of(spec.id).join(RECORD_FILE);
    std::fs::write(&record, b"made-up bytes").unwrap();
    rig.calls();
    let refused = supervisor.forget(spec.id, VolumeKept).await;
    assert!(matches!(refused, Err(Error::Record { .. })), "{refused:?}");
    assert_eq!(std::fs::read(&record).unwrap(), b"made-up bytes");
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_forget_of_a_kept_volume_loses_to_a_serve_that_comes_while_it_waits() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = suspended(&rig, &supervisor, 1).await;
    key(&supervisor, &spec, spec.write.id, "key-1")
        .await
        .unwrap();
    let again = next(&rig, &spec, 3001);
    let directory = rig.config.directory_of(spec.id);
    let files: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|end| end == "data"))
        .map(|path| (std::fs::read(&path).unwrap(), path))
        .collect();
    let mode = rig.kept(spec.id);
    let reached = stop_at(&supervisor, Cut::ForgetDeviceEnded);
    let (one, volume) = (supervisor.clone(), spec.id);
    let forget = tokio::spawn(async move { one.forget(volume, mode).await });
    reached.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    // The forget asked for a directory with no file; the serve needs them.
    for (bytes, path) in files {
        std::fs::write(path, bytes).unwrap();
    }
    supervisor.serve(again).await.unwrap();
    supervisor.inner.go.notify_one();
    assert_eq!(why(forget.await.unwrap()), Some(Why::Ended));
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.phase, Phase::Serving);
}

/// A sync that began while the rest was on its way can still lose a flush:
/// the mark waits for it, and its failure wins.
#[tokio::test]
async fn a_rest_waits_for_a_sync_in_flight_and_its_failure_wins() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.sync.syncs.held.store(true, SeqCst);
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    // The second sync has to join before the first ends: a rest takes none
    // after its own.
    let sync = sync_before_it_joins(&supervisor, volume).await;
    supervisor.inner.go.notify_one();
    settle().await;
    // The sync of the rest ends well; the one behind it hangs.
    rig.sync.syncs.release.notify_one();
    let second_asked = async {
        while rig.sync.syncs.asked.load(SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    };
    let asked = tokio::time::timeout(10 * SECOND, second_asked).await;
    asked.expect("the second sync did not ask the device");
    idle().await;
    assert!(!rig.record(volume).unwrap().at_rest);
    assert!(!rest.is_finished());
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    sync.await.unwrap().unwrap();
    let record = rig.record(volume).unwrap();
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
    assert!(!record.at_rest);
}

/// The program answered that it rests and the look after it timed out: the
/// next supervisor finishes the rest.
#[tokio::test]
async fn a_rest_whose_last_health_timed_out_is_finished_by_the_next_supervisor() {
    let rig = Rig::new();
    let (first, _) = rig.start().await;
    let spec = rig.spec(1);
    first.serve(spec.clone()).await.unwrap();
    let reached = stop_at(&first, Cut::RestAsked);
    let (one, volume) = (first.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    reached.notified().await;
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Hangs]));
    *lock(&first.inner.stop_at) = None;
    first.inner.go.notify_one();
    assert_eq!(rest.await.unwrap().unwrap(), Rested::NotInTime);
    *lock(&rig.control.script) = None;
    let record = rig.record(volume).unwrap();
    assert!(record.rest_asked && !record.at_rest, "{record:?}");
    let (_next, _) = rig.start().await;
    let record = rig.record(volume).unwrap();
    assert!(record.at_rest && !record.rest_asked, "{record:?}");
}

/// A hook that runs `once` before the first change of a record from here on.
fn before_the_next_change(supervisor: &Supervisor, once: impl Fn() + Send + Sync + 'static) {
    let done = AtomicBool::default();
    let hook = move || {
        if !done.swap(true, SeqCst) {
            once();
        }
        Ok(())
    };
    *lock(&supervisor.inner.at_change) = Some(Arc::new(hook));
}

/// A seal of the record alone takes no lock of the supervisor, so it can come
/// between the last look of a rest and the write of its intent.
#[tokio::test]
async fn a_seal_before_the_intent_is_written_gets_no_intent_and_no_rest() {
    let rig = Arc::new(Rig::new());
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let (other, volume) = (Arc::clone(&rig), spec.id);
    before_the_next_change(&supervisor, move || {
        seal_record(&other, volume, 2001, None, None);
    });
    rig.calls();
    supervisor.rest(volume, SECOND).await.unwrap_err();
    let record = rig.record(volume).unwrap();
    assert!(!record.rest_asked && !record.at_rest, "{record:?}");
    assert_eq!(asks(&rig), 0);
}

#[tokio::test]
async fn an_answer_for_the_write_file_of_a_later_seal_gets_no_mark() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let serve = rig.record(volume).unwrap();
    let reached = stop_at(&supervisor, Cut::RestIntended);
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    reached.notified().await;
    let write = seal_record(&rig, volume, 2001, None, None);
    let rests = Step::Rests(RestAnswer::Resting { write });
    let word = says(MgrPhase::Serving, serve.device_id, serve.owner_tag);
    *lock(&rig.control.script) = Some(VecDeque::from([rests, word]));
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    rest.await.unwrap().unwrap_err();
    assert!(!rig.record(volume).unwrap().at_rest);
}

#[tokio::test]
async fn a_rest_whose_intent_took_all_the_time_asks_the_program_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let written = Arc::new(Notify::new());
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (at, held) = (Arc::clone(&written), std::sync::Mutex::new(held));
    before_the_next_change(&supervisor, move || {
        at.notify_one();
        let _released = lock(&held).recv();
    });
    rig.calls();
    tokio::time::pause();
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, SECOND / 2).await });
    written.notified().await;
    tokio::time::advance(SECOND).await;
    release.send(()).unwrap();
    let late = rest.await.unwrap();
    assert_eq!(late.unwrap(), Rested::NotInTime);
    assert_eq!(asks(&rig), 0);
}

#[tokio::test]
async fn a_rest_that_the_program_does_not_know_leaves_no_intent() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    *lock(&rig.control.script) = Some(VecDeque::from([Step::UnknownVerb]));
    supervisor.rest(spec.id, SECOND).await.unwrap_err();
    let record = rig.record(spec.id).unwrap();
    assert!(!record.rest_asked && !record.at_rest, "{record:?}");
}

#[tokio::test]
async fn a_rest_waits_for_a_sync_of_an_earlier_serve_of_its_write_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let old = held_sync(&rig, &supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec.clone()).await.unwrap();
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    idle().await;
    assert!(!rest.is_finished());
    fail_the_held_sync(&rig, old).await;
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    assert!(!rig.record(volume).unwrap().at_rest);
}

#[tokio::test]
async fn a_flush_that_fails_between_the_last_look_and_the_mark_takes_the_mark_back() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let record = rig.record(volume).unwrap();
    let serve = (record.device_id, record.owner_tag);
    let reached = stop_at(&supervisor, Cut::RestAsked);
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    reached.notified().await;
    // The next change of the record is the mark.
    let inner = Arc::downgrade(&supervisor.inner);
    before_the_next_change(&supervisor, move || {
        inner.upgrade().unwrap().note_flush_failed(volume, serve);
    });
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    let record = rig.record(volume).unwrap();
    assert!(!record.at_rest, "{record:?}");
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
}

/// A stop lets go of the device between the two looks of a rest.
#[tokio::test]
async fn a_rest_waits_for_a_sync_in_flight_after_the_device_is_let_go() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.sync.syncs.held.store(true, SeqCst);
    let (one, volume) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    // The second sync is behind the first before the rest takes no new one.
    let sync = sync_before_it_joins(&supervisor, volume).await;
    supervisor.inner.go.notify_one();
    settle().await;
    let reached = stop_at(&supervisor, Cut::RestAsked);
    // The sync of the rest ends well; the one behind it hangs.
    rig.sync.syncs.release.notify_one();
    reached.notified().await;
    while rig.sync.syncs.asked.load(SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    supervisor.inner.let_go(volume);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    idle().await;
    assert!(!rest.is_finished());
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    sync.await.unwrap().unwrap();
    assert!(!rig.record(volume).unwrap().at_rest);
}

/// The call asks the program after its sync ended. A failure that it is
/// told there comes to a rest that began meanwhile.
#[tokio::test]
async fn a_rest_waits_for_a_sync_call_that_still_asks_for_its_word() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let word = |flush_failed| {
        let Step::Says(mut health) = says(MgrPhase::Serving, 7, 100) else {
            unreachable!()
        };
        health.flush_failed = Some(flush_failed);
        Step::Says(health)
    };
    let write = spec.write.id;
    let resting = Step::Rests(RestAnswer::Resting { write });
    let answers = [word(true), resting, word(false)];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    // The first question, the sync call's, gets its answer only when told.
    let (answer, held) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(std::sync::Mutex::new(Some(held)));
    let taken = Arc::clone(&held);
    *lock(&rig.control.at_health) = Some(Arc::new(move || {
        let first = lock(&held).take();
        if let Some(held) = first {
            held.recv_timeout(10 * SECOND).unwrap();
        }
    }));
    let (one, volume) = (supervisor.clone(), spec.id);
    // On a thread of its own: the wait for the answer blocks it.
    let sync = std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        runtime.block_on(one.sync_device(volume, 10 * SECOND))
    });
    while lock(&taken).is_some() {
        tokio::task::yield_now().await;
    }
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    while !lock(&rig.control.script).as_ref().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    idle().await;
    assert!(!rest.is_finished());
    answer.send(()).unwrap();
    let failed = FailReason::FlushFailed;
    assert_eq!(rest.await.unwrap().unwrap(), Rested::Failed(failed));
    assert_eq!(sync.join().unwrap().unwrap(), Synced::Failed(failed));
    assert!(!rig.record(volume).unwrap().at_rest);
}

/// The same for the later call that confirms a rest of this supervisor.
#[tokio::test]
async fn a_confirm_waits_for_a_sync_call_that_still_asks_for_its_word() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    // The intent and the first mark are written; the confirm is not.
    let changes = AtomicUsize::default();
    *lock(&supervisor.inner.at_change) =
        Some(Arc::new(move || match changes.fetch_add(1, SeqCst) {
            0 | 1 => Ok(()),
            _ => Err(std::io::Error::other("the record cannot be written")),
        }));
    supervisor.rest(volume, 10 * SECOND).await.unwrap_err();
    *lock(&supervisor.inner.at_change) = None;
    assert!(rig.record(volume).unwrap().rest_unconfirmed);
    let Step::Says(mut health) = says(MgrPhase::Serving, 7, 100) else {
        unreachable!()
    };
    health.flush_failed = Some(true);
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Says(health)]));
    let (answer, held) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(std::sync::Mutex::new(Some(held)));
    let taken = Arc::clone(&held);
    *lock(&rig.control.at_health) = Some(Arc::new(move || {
        let first = lock(&held).take();
        if let Some(held) = first {
            held.recv_timeout(10 * SECOND).unwrap();
        }
    }));
    let one = supervisor.clone();
    // On a thread of its own: the wait for the answer blocks it.
    let sync = std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        runtime.block_on(one.sync_device(volume, 10 * SECOND))
    });
    while lock(&taken).is_some() {
        tokio::task::yield_now().await;
    }
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    idle().await;
    assert!(!rest.is_finished());
    answer.send(()).unwrap();
    let failed = FailReason::FlushFailed;
    assert_eq!(rest.await.unwrap().unwrap(), Rested::Failed(failed));
    assert_eq!(sync.join().unwrap().unwrap(), Synced::Failed(failed));
    assert!(!rig.record(volume).unwrap().at_rest);
}

#[tokio::test]
async fn a_flush_that_fails_while_the_confirm_of_a_rest_is_written_takes_the_mark_back() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let record = rig.record(volume).unwrap();
    let serve = (record.device_id, record.owner_tag);
    let reached = stop_at(&supervisor, Cut::RestUnconfirmed);
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    reached.notified().await;
    // The next change of the record is the confirm.
    let inner = Arc::downgrade(&supervisor.inner);
    before_the_next_change(&supervisor, move || {
        inner.upgrade().unwrap().note_flush_failed(volume, serve);
    });
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    let record = rig.record(volume).unwrap();
    assert!(!record.at_rest, "{record:?}");
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
}

#[tokio::test]
async fn a_rest_whose_look_for_mounts_did_not_finish_writes_no_mark() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    // Deeper than the look goes.
    let mut deep = rig.config.directory_of(volume);
    deep.extend(std::iter::repeat_n("d", 600));
    std::fs::create_dir_all(deep).unwrap();
    supervisor.rest(volume, 10 * SECOND).await.unwrap_err();
    let record = rig.record(volume).unwrap();
    assert!(!record.at_rest && !record.rest_unconfirmed, "{record:?}");
}

#[tokio::test]
async fn a_look_for_mounts_that_hangs_does_not_hold_a_rest_past_its_limit() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    *lock(&supervisor.inner.at_look) = Some(Arc::new(move || {
        let _released = lock(&held).recv();
    }));
    let rest = supervisor.rest(volume, SECOND / 2);
    let rested = tokio::time::timeout(5 * SECOND, rest).await;
    drop(release);
    let rested = rested.expect("the rest still waits").unwrap();
    assert_eq!(rested, Rested::NotInTime);
    let record = rig.record(volume).unwrap();
    assert!(!record.at_rest && !record.rest_unconfirmed, "{record:?}");
}

/// A sync call that has read the record and not yet begun its device sync.
async fn sync_before_it_joins(
    supervisor: &Supervisor,
    volume: Uuid,
) -> JoinHandle<Result<Synced, Error>> {
    let reached = stop_at(supervisor, Cut::SyncJoins);
    let one = supervisor.clone();
    let sync = tokio::spawn(async move { one.sync_device(volume, Duration::MAX).await });
    reached.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    sync
}

#[tokio::test]
async fn a_sync_that_comes_to_its_device_during_or_after_a_rest_does_not_run() {
    // Where the rest stands when the sync goes on; `None` is after its end.
    for stopped_at in [Some(Cut::RestAsked), None] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        supervisor.serve(spec.clone()).await.unwrap();
        let volume = spec.id;
        let late = sync_before_it_joins(&supervisor, volume).await;
        let reached = stopped_at.map(|step| stop_at(&supervisor, step));
        let one = supervisor.clone();
        let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
        let (synced, rested) = match reached {
            Some(reached) => {
                reached.notified().await;
                *lock(&supervisor.inner.stop_at) = None;
                // The sync waited first, so it is the one that goes on.
                supervisor.inner.go.notify_one();
                let synced = late.await.unwrap().unwrap();
                supervisor.inner.go.notify_one();
                (synced, rest.await.unwrap().unwrap())
            }
            None => {
                let rested = rest.await.unwrap().unwrap();
                supervisor.inner.go.notify_one();
                (late.await.unwrap().unwrap(), rested)
            }
        };
        assert_eq!(synced, Synced::NotInTime, "{stopped_at:?}");
        assert_eq!(rested, Rested::AtRest, "{stopped_at:?}");
        // The sync of the rest is the only one that asked the device.
        assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1, "{stopped_at:?}");
    }
}

#[tokio::test]
async fn a_rest_that_ended_without_its_mark_lets_syncs_run_again() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    assert!(rig.host.stand_in(spec.id).guest_write());
    let held = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(held, Rested::HoldsWrites);
    let synced = supervisor.sync_device(spec.id, SECOND).await.unwrap();
    assert_eq!(synced, Synced::Done);
}

#[tokio::test]
async fn a_sync_that_comes_to_its_device_during_or_after_a_confirm_does_not_run() {
    // Where the confirm stands when the sync goes on; `None` is after its end.
    for stopped_at in [Some(Cut::RestUnconfirmed), None] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        supervisor.serve(spec.clone()).await.unwrap();
        let volume = spec.id;
        let late = sync_before_it_joins(&supervisor, volume).await;
        // The intent and the first mark are written; the confirm is not.
        let changes = AtomicUsize::default();
        *lock(&supervisor.inner.at_change) =
            Some(Arc::new(move || match changes.fetch_add(1, SeqCst) {
                0 | 1 => Ok(()),
                _ => Err(std::io::Error::other("the record cannot be written")),
            }));
        supervisor.rest(volume, 10 * SECOND).await.unwrap_err();
        *lock(&supervisor.inner.at_change) = None;
        assert!(rig.record(volume).unwrap().rest_unconfirmed);
        let reached = stopped_at.map(|step| stop_at(&supervisor, step));
        let one = supervisor.clone();
        let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
        let (synced, rested) = match reached {
            Some(reached) => {
                reached.notified().await;
                *lock(&supervisor.inner.stop_at) = None;
                // The sync waited first, so it is the one that goes on.
                supervisor.inner.go.notify_one();
                let synced = tokio::time::timeout(5 * SECOND, late).await;
                supervisor.inner.go.notify_one();
                (synced, rest.await.unwrap().unwrap())
            }
            None => {
                let rested = rest.await.unwrap().unwrap();
                supervisor.inner.go.notify_one();
                (tokio::time::timeout(5 * SECOND, late).await, rested)
            }
        };
        let synced = synced.expect("the sync waits").unwrap().unwrap();
        assert_eq!(synced, Synced::NotInTime, "{stopped_at:?}");
        assert_eq!(rested, Rested::AtRest, "{stopped_at:?}");
        assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1, "{stopped_at:?}");
    }
}

#[tokio::test]
async fn a_flush_failure_told_between_a_new_attach_and_its_entry_is_on_disk() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
    let mut again = next(&rig, &spec, 3001);
    again.write = spec.write.clone();
    again.bind_counter += 1;
    let reached = stop_at(&supervisor, Cut::AttachWritten);
    let one = supervisor.clone();
    let attach = tokio::spawn(async move { one.serve(again).await });
    reached.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    let (two, volume) = (supervisor.clone(), spec.id);
    let told = tokio::spawn(async move { two.fail_flush(volume).await });
    idle().await;
    // A supervisor that starts now must read the failure.
    let mark = rig.config.directory_of(volume).join("flush-failed");
    assert!(mark.exists());
    supervisor.inner.go.notify_one();
    attach.await.unwrap().unwrap_err();
    told.await.unwrap().unwrap();
}

#[tokio::test]
async fn an_old_failure_that_one_read_missed_starts_no_program_on_the_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let record = rig.record(spec.id).unwrap();
    let directory = rig.config.directory_of(spec.id);
    let dir = RecordDir::open(&directory).unwrap();
    dir.rest(&record.identity(), record.write.id).unwrap();
    let mut again = next(&rig, &spec, 3001);
    again.write = spec.write.clone();
    again.bind_counter += 1;
    let reached = stop_at(&supervisor, Cut::AttachWritten);
    let one = supervisor.clone();
    let attach = tokio::spawn(async move { one.serve(again).await });
    reached.notified().await;
    // The read after the change finds no record; the next one does.
    let (file, aside) = (directory.join(RECORD_FILE), directory.join("aside"));
    std::fs::rename(&file, &aside).unwrap();
    let serve = (record.device_id, record.owner_tag);
    supervisor.inner.note_flush_failed(spec.id, serve);
    let recorded = stop_at(&supervisor, Cut::ReplaceRecorded);
    supervisor.inner.go.notify_one();
    recorded.notified().await;
    std::fs::rename(&aside, &file).unwrap();
    *lock(&supervisor.inner.stop_at) = None;
    rig.calls();
    supervisor.inner.go.notify_one();
    attach.await.unwrap().unwrap_err();
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("start ")),
        "{calls:?}"
    );
    let phase = rig.record(spec.id).unwrap().phase;
    assert_eq!(phase, Phase::Failed(FailReason::FlushFailed));
}

#[tokio::test]
async fn a_sync_that_a_close_keeps_from_its_device_says_closed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let sync = sync_before_it_joins(&supervisor, spec.id).await;
    supervisor.close().await.unwrap();
    supervisor.inner.go.notify_one();
    let synced = sync.await.unwrap();
    assert!(matches!(synced, Err(Error::Closed)), "{synced:?}");
}

/// Takes a [`too_deep`] directory out of its volume. A removal would hold a
/// descriptor for each level, too many beside the other tests.
fn move_aside(rig: &Rig, top: &std::path::Path) {
    let aside = rig.config.volumes_root.with_file_name("moved-aside");
    std::fs::rename(top, aside).unwrap();
}

/// A directory deeper than the look for mounts goes, so that the look of a
/// rest fails after the program came to rest.
fn too_deep(rig: &Rig, volume: Uuid) -> std::path::PathBuf {
    let top = rig.config.directory_of(volume).join("d");
    let mut deep = top.clone();
    deep.extend(std::iter::repeat_n("d", 600));
    std::fs::create_dir_all(deep).unwrap();
    top
}

#[tokio::test]
async fn a_program_that_was_told_to_rest_is_not_served_until_the_rest_ends() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let top = too_deep(&rig, spec.id);
    supervisor.rest(spec.id, 10 * SECOND).await.unwrap_err();
    let served = supervisor.serve(spec.clone()).await;
    assert_eq!(why(served), Some(Why::RestPending));
    move_aside(&rig, &top);
    let rested = supervisor.rest(spec.id, 10 * SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
}

/// The same after a restart, where the start cannot finish the rest: also
/// no endpoint that was found at the start is left.
/// The same at the open of the next supervisor, before any start.
#[tokio::test]
async fn an_open_answers_no_endpoint_for_an_asked_rest_until_it_holds_writes() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    assert!(rig.host.stand_in(spec.id).guest_write());
    let (next, report) = rig.opened().await;
    assert_eq!(next.endpoint(spec.id), None, "{report:?}");
    let adopted = matches!(report.volumes[0].1, Found::Adopted(_));
    assert!(!adopted, "{report:?}");
    next.start().await.unwrap();
    assert_eq!(next.endpoint(spec.id), Some(device(7)));
}

/// The open got no answer, so it holds no device.
#[tokio::test]
async fn a_repeated_rest_opens_the_device_that_the_open_could_not() {
    let rig = Rig::new();
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Fails, Step::Fails]));
    let (next, _) = rig.start().await;
    *lock(&rig.control.script) = None;
    let rested = next.rest(spec.id, 10 * SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
}

#[tokio::test]
async fn a_rest_that_the_start_cannot_finish_leaves_no_endpoint() {
    for asks_program in [true, false] {
        let rig = Rig::new();
        let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
        let top = asks_program.then(|| too_deep(&rig, spec.id));
        if !asks_program {
            let word = || says(MgrPhase::Serving, 7, 100);
            *lock(&rig.control.script) = Some(VecDeque::from([word(), word(), Step::Fails]));
        }
        let (next, _) = rig.start().await;
        *lock(&rig.control.script) = None;
        assert_eq!(next.endpoint(spec.id), None, "{asks_program}");
        let served = next.serve(spec.clone()).await;
        assert_eq!(why(served), Some(Why::RestPending), "{asks_program}");
        if let Some(top) = top {
            move_aside(&rig, &top);
        }
        let rested = next.rest(spec.id, 10 * SECOND).await.unwrap();
        assert_eq!(rested, Rested::AtRest, "{asks_program}");
    }
}

/// A failure that is only noted in memory when the second write of the mark
/// comes, as one whose report has not made its mark yet. What a process that
/// ends right after that write leaves is read before the take-back.
#[tokio::test]
async fn a_failure_noted_before_the_confirm_is_in_place_is_marked_and_the_record_gets_no_rest() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let record = rig.record(volume).unwrap();
    let serve = (record.device_id, record.owner_tag);
    let reached = stop_at(&supervisor, Cut::RestUnconfirmed);
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, SECOND).await });
    reached.notified().await;
    let left = Arc::new(std::sync::Mutex::new(None));
    let directory = rig.config.directory_of(volume);
    let (other, seen) = (supervisor.clone(), Arc::clone(&left));
    before_the_next_change(&supervisor, move || {
        other.inner.note_flush_failed(volume, serve);
        let (directory, seen) = (directory.clone(), Arc::clone(&seen));
        before_the_next_change(&other, move || {
            let bytes = std::fs::read(directory.join(RECORD_FILE)).unwrap();
            let text = String::from_utf8(bytes).unwrap();
            let marked = directory.join(FLUSH_FAILED_FILE).exists();
            *lock(&seen) = Some((text, marked));
        });
    });
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    let (text, marked) = lock(&left).take().unwrap();
    assert!(marked, "{text}");
    // The record is the one of the first write: a false flag is left out.
    assert!(text.contains("\"rest_unconfirmed\":true"), "{text}");
    assert!(!text.contains("\"at_rest\":true"), "{text}");
}

/// A report that comes after the second write of the mark still leaves its
/// own mark over the rest, before the volume is free for it.
#[tokio::test]
async fn a_failure_reported_after_the_confirm_is_in_place_is_marked_over_the_rest() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let reached = stop_at(&supervisor, Cut::RestConfirmed);
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    reached.notified().await;
    let one = supervisor.clone();
    let told = tokio::spawn(async move { one.fail_flush(volume).await });
    let mark = rig.config.directory_of(volume).join(FLUSH_FAILED_FILE);
    for _ in 0..500 {
        if mark.exists() {
            break;
        }
        tokio::time::sleep(SECOND / 100).await;
    }
    assert!(mark.exists());
    assert!(rig.record(volume).unwrap().at_rest);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    told.await.unwrap().unwrap();
    let record = rig.record(volume).unwrap();
    assert_eq!(record.phase, Phase::Failed(FailReason::FlushFailed));
}

#[tokio::test]
async fn a_rest_that_holds_no_device_does_not_look_for_one_past_its_limit() {
    let mut rig = Rig::new();
    rig.config.control_limit = 30 * SECOND;
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Fails, Step::Fails]));
    let (next, _) = rig.start().await;
    // Every later call hangs.
    *lock(&rig.control.script) = Some(VecDeque::new());
    let rest = next.rest(spec.id, SECOND / 5);
    let rested = tokio::time::timeout(5 * SECOND, rest).await;
    let rested = rested.expect("the rest still waits").unwrap();
    assert_eq!(rested, Rested::NotInTime);
    assert_eq!(next.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_program_that_holds_writes_is_not_looked_at_past_the_limit_of_the_rest() {
    let mut rig = Rig::new();
    rig.config.control_limit = 30 * SECOND;
    let (_first, spec) = gone_at(&rig, Cut::RestIntended).await;
    *lock(&rig.control.script) = Some(VecDeque::from([Step::Fails, Step::Fails]));
    let (next, _) = rig.start().await;
    // The device is opened, the program holds writes, and then says nothing.
    let holds = Step::Rests(RestAnswer::HoldsWrites);
    let answers = [
        says(MgrPhase::Serving, 7, 100),
        says(MgrPhase::Serving, 7, 100),
        holds,
    ];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    let rest = next.rest(spec.id, SECOND);
    let rested = tokio::time::timeout(5 * SECOND, rest).await;
    let rested = rested.expect("the rest still waits").unwrap();
    assert_eq!(rested, Rested::HoldsWrites);
    assert_eq!(next.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_record_that_is_not_serving_gets_no_endpoint_back_from_a_program_that_holds_writes() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let record = rig.record(volume).unwrap();
    let serve = (record.device_id, record.owner_tag);
    // As a stop that moved the record and did not end the program.
    let dir = RecordDir::open(&rig.config.directory_of(volume)).unwrap();
    dir.set_phase(&record.identity(), Phase::Stopping).unwrap();
    supervisor.inner.note(volume, serve, VolumeState::Stopping);
    let holds = Step::Rests(RestAnswer::HoldsWrites);
    // Every check of a serving program would pass.
    let answers = [
        holds,
        says(MgrPhase::Serving, 7, 100),
        says(MgrPhase::Serving, 7, 100),
    ];
    *lock(&rig.control.script) = Some(VecDeque::from(answers));
    let rested = supervisor.rest(volume, SECOND).await.unwrap();
    assert_eq!(rested, Rested::HoldsWrites);
    assert_eq!(supervisor.endpoint(volume), None);
}

#[tokio::test]
async fn a_rest_whose_mark_and_readback_fail_keeps_the_device() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let volume = spec.id;
    let reached = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::RestAsked, Arc::clone(&reached)));
    let one = supervisor.clone();
    let rest = tokio::spawn(async move { one.rest(volume, 10 * SECOND).await });
    reached.notified().await;
    // The mark's first write fails, and so does the read after it.
    let inner = Arc::downgrade(&supervisor.inner);
    before_the_next_failing_change(&supervisor, move || {
        let inner = inner.upgrade().unwrap();
        inner.reads_to_a_failure.store(1, SeqCst);
    });
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    rest.await.unwrap().unwrap_err();
    *lock(&supervisor.inner.at_change) = None;
    let rested = supervisor.rest(volume, 10 * SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    // The retry synced the device that was held: it opened none again.
    assert_eq!(rig.sync.syncs.opened.load(SeqCst), 1);
}

/// A hook that runs `once` and fails each change of a record from here on.
fn before_the_next_failing_change(
    supervisor: &Supervisor,
    once: impl Fn() + Send + Sync + 'static,
) {
    let hook = move || {
        once();
        Err(std::io::Error::other("a test failed this write"))
    };
    *lock(&supervisor.inner.at_change) = Some(Arc::new(hook));
}
