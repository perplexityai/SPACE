//! Tests of the rest and of the second attach. Every value is made up.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use pplx_space_disk_record::{
    FailReason, Layer, LocalFile, NewWrite, Phase, Record, RecordDir, RecordError, SealedLayer,
    WriteFile,
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::Rested;
use crate::ForgetMode::{VolumeDeleted, VolumeKept};
use crate::control::RestAnswer;
use crate::stand_in::{BOOT, How, Rig, Step, device, lock};
use crate::supervisor::Step as Cut;
use crate::{Error, StopMode, Supervisor, Synced, VolumeSpec, Why};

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
    rig.host.stand_in(volume).sealed(file.id);
}

/// The next attach of `spec`: the record's layers as a list gives them, with
/// no local file, and a new write file.
fn next(rig: &Rig, spec: &VolumeSpec, write: u128) -> VolumeSpec {
    let record = rig.record(spec.id).unwrap();
    let layers: Vec<Layer> = record
        .layers
        .iter()
        .map(|layer| Layer {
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
    let mut rig = Rig::new();
    rig.config.control_limit = Duration::from_millis(100);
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
        Step::Rests(RestAnswer::Resting {
            write: spec.write.id,
        }),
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
    assert_eq!(rig.record(spec.id), before);
    rig.calls();
    let rested = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(rested, Rested::AtRest);
    // The device is synced before the program is asked.
    assert_eq!(rig.calls(), ["state", "sync", "rest"]);
    assert!(rig.record(spec.id).unwrap().at_rest);
    assert_eq!(supervisor.endpoint(spec.id), None);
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
    supervisor.rest(spec.id, SECOND).await.unwrap();
    let again = next(&rig, &spec, 3001);
    let before = rig.record(spec.id);
    let early = supervisor.serve(again.clone()).await;
    assert!(matches!(early, Err(Error::StillRunning { .. })));
    assert_eq!(rig.record(spec.id), before);
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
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
        let again = supervisor.serve(next(&rig, &spec, 3001)).await;
        if marked {
            assert_eq!(again.unwrap(), device(7));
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
            recoveries,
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
        let forgotten = supervisor.forget(volume, VolumeKept).await;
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
async fn forget_of_a_deleted_volume_removes_the_record_that_names_a_layer_with_no_key() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let volume = stopped_with_a_layer(&rig, &supervisor, None).await;
    let forgotten = supervisor.forget(volume, VolumeDeleted).await;
    forgotten.unwrap();
    assert_eq!(rig.record(volume), None);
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
