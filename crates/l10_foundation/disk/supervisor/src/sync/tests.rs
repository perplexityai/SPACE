//! Tests of the sync of a volume's device and of its state, against the
//! stand-in and the test fills. Every value is made up.

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use pplx_space_disk_record::{FailReason, Layer, LocalFile, Phase, RecordDir};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

use super::{DeviceSync as _, Synced, ThreadSync, is_the_device};
use crate::ForgetMode::VolumeDeleted;
use crate::stand_in::{How, Probe, Rig, Syncs, device, lock};
use crate::supervisor::{Step, StopMode, Supervisor, VolumeSpec, VolumeState};
use crate::{CloseError, Endpoint, Error, StartFailure, Why};

const SECOND: Duration = Duration::from_secs(1);
const FLUSH: Phase = Phase::Failed(FailReason::FlushFailed);
const FAILED: Synced = Synced::Failed(FailReason::FlushFailed);

fn phase_of(rig: &Rig, volume: Uuid) -> Option<Phase> {
    rig.record(volume).map(|record| record.phase)
}

/// A started supervisor that serves volume 1.
async fn served(rig: &Rig) -> (Supervisor, VolumeSpec) {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    (supervisor, spec)
}

/// A sync of `volume` with no limit, in a task of its own, once the device
/// was asked for the `nth` time.
async fn syncing(
    rig: &Rig,
    supervisor: &Supervisor,
    volume: Uuid,
    nth: u64,
) -> JoinHandle<Result<Synced, Error>> {
    let supervisor = supervisor.clone();
    let call = tokio::spawn(async move { supervisor.sync_device(volume, Duration::MAX).await });
    while rig.sync.syncs.asked.load(SeqCst) < nth && !call.is_finished() {
        tokio::task::yield_now().await;
    }
    call
}

/// Waits until the volume's record says that its flush failed.
async fn until_failed(rig: &Rig, volume: Uuid) {
    let failed = async {
        while phase_of(rig, volume) != Some(FLUSH) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let waited = timeout(10 * SECOND, failed).await;
    assert!(waited.is_ok(), "the record did not move to failed");
}

/// Takes every descriptor that is open as closed within ten seconds.
fn all_closed(syncs: &Syncs) -> bool {
    Syncs::reaches(&syncs.closed, syncs.opened.load(SeqCst))
}

#[tokio::test]
async fn a_seal_is_not_asked_before_the_sync_returned() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let (handler, log) = (supervisor.clone(), Arc::clone(&rig.log));
    // What a handler of a seal does: the sync, then the seal.
    let handled = tokio::spawn(async move {
        let synced = handler.sync_device(spec.id, Duration::MAX).await.unwrap();
        lock(&log).push(format!("seal after {synced:?}"));
    });
    while rig.sync.syncs.asked.load(SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rig.calls(), ["state", "sync"]);
    rig.sync.syncs.release.notify_one();
    handled.await.unwrap();
    assert_eq!(rig.calls(), ["seal after Done"]);
}

#[tokio::test]
async fn a_failed_sync_is_in_the_record_before_the_answer() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let changes = supervisor.changes();
    rig.sync.syncs.fail.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, Duration::MAX).await;
    assert_eq!(synced.unwrap(), FAILED);
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    let state = Some(VolumeState::Failed(FailReason::FlushFailed));
    assert_eq!(supervisor.state(spec.id), state);
    assert_eq!(supervisor.endpoint(spec.id), None);
    assert!(changes.has_changed().unwrap());
}

#[tokio::test]
async fn after_a_failed_sync_every_later_call_is_failed_with_no_sync_also_after_a_new_open() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.fail.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), FAILED);
    rig.sync.syncs.fail.store(false, SeqCst);
    rig.calls();
    let again = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(again.unwrap(), FAILED);
    assert!(rig.calls().is_empty());
    supervisor.close().await.unwrap();
    let (next, _) = rig.start().await;
    rig.calls();
    let again = next.sync_device(spec.id, SECOND).await;
    assert_eq!(again.unwrap(), FAILED);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_failed_flush_that_cannot_be_written_is_an_error_until_it_is_written() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    lock(&supervisor.inner.unwritable).insert(spec.id);
    rig.sync.syncs.fail.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert!(matches!(synced, Err(Error::Record { .. })), "{synced:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    assert_eq!(supervisor.endpoint(spec.id), None);
    rig.sync.syncs.fail.store(false, SeqCst);
    let again = supervisor.sync_device(spec.id, SECOND).await;
    assert!(matches!(again, Err(Error::Record { .. })), "{again:?}");
    let served = supervisor.serve(spec.clone()).await;
    assert!(matches!(served, Err(Error::Record { .. })), "{served:?}");
    lock(&supervisor.inner.unwritable).remove(&spec.id);
    rig.calls();
    let again = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(again.unwrap(), FAILED);
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    assert!(rig.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_sync_that_outlives_its_limit_is_not_in_time_and_ends_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let record = rig.record(spec.id);
    rig.sync.syncs.held.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, 5 * SECOND).await;
    assert_eq!(synced.unwrap(), Synced::NotInTime);
    assert_eq!(rig.record(spec.id), record);
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    assert_eq!(rig.sync.syncs.closed.load(SeqCst), 0);
    rig.sync.syncs.release.notify_one();
    rig.sync.syncs.held.store(false, SeqCst);
    let synced = supervisor.sync_device(spec.id, 5 * SECOND).await;
    assert_eq!(synced.unwrap(), Synced::Done);
}

// The paused clock moves only when every task waits, so after a sleep each
// call has gone as far as it can.

#[tokio::test(start_paused = true)]
async fn a_caller_during_a_sync_waits_for_one_that_begins_after_it() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let one = syncing(&rig, &supervisor, spec.id, 1).await;
    let other = syncing(&rig, &supervisor, spec.id, 1).await;
    tokio::time::sleep(SECOND).await;
    rig.sync.syncs.release.notify_one();
    assert_eq!(one.await.unwrap().unwrap(), Synced::Done);
    tokio::time::sleep(SECOND).await;
    assert!(!other.is_finished());
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 2);
    rig.sync.syncs.release.notify_one();
    assert_eq!(other.await.unwrap().unwrap(), Synced::Done);
}

#[tokio::test(start_paused = true)]
async fn callers_that_wait_together_share_one_more_sync() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let first = syncing(&rig, &supervisor, spec.id, 1).await;
    let mut waiting = vec![first];
    for _ in 0..3 {
        waiting.push(syncing(&rig, &supervisor, spec.id, 1).await);
    }
    tokio::time::sleep(SECOND).await;
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.release.notify_one();
    for call in waiting {
        assert_eq!(call.await.unwrap().unwrap(), Synced::Done);
    }
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_sync_fails_the_callers_that_wait_with_no_further_sync() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let first = syncing(&rig, &supervisor, spec.id, 1).await;
    let waiting = syncing(&rig, &supervisor, spec.id, 1).await;
    tokio::time::sleep(SECOND).await;
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.release.notify_one();
    assert_eq!(first.await.unwrap().unwrap(), FAILED);
    assert_eq!(waiting.await.unwrap().unwrap(), FAILED);
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn no_second_sync_begins_while_the_first_never_returns() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let first = syncing(&rig, &supervisor, spec.id, 1).await;
    for _ in 0..2 {
        let begin = tokio::time::Instant::now();
        let synced = supervisor.sync_device(spec.id, 5 * SECOND).await;
        assert_eq!(synced.unwrap(), Synced::NotInTime);
        assert_eq!(begin.elapsed().as_secs(), 5);
    }
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1);
    first.abort();
}

#[tokio::test(start_paused = true)]
async fn a_call_after_one_that_was_not_in_time_gets_a_sync_of_its_own() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), Synced::NotInTime);
    let again = syncing(&rig, &supervisor, spec.id, 1).await;
    tokio::time::sleep(SECOND).await;
    rig.sync.syncs.release.notify_one();
    tokio::time::sleep(SECOND).await;
    assert!(!again.is_finished());
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 2);
    rig.sync.syncs.release.notify_one();
    assert_eq!(again.await.unwrap().unwrap(), Synced::Done);
}

#[tokio::test(start_paused = true)]
async fn no_done_is_answered_after_a_failed_flush_was_taken() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    // The call is polled here only, so it reads its answer when the test
    // lets it.
    let call = supervisor.clone().sync_now(spec.id, Duration::MAX);
    tokio::pin!(call);
    tokio::select! {
        biased;
        early = &mut call => panic!("answered early: {early:?}"),
        () = tokio::time::sleep(SECOND) => {}
    }
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1);
    rig.sync.syncs.release.notify_one();
    // The sync ends well and hands over its answer.
    tokio::time::sleep(SECOND).await;
    supervisor.fail_flush(spec.id).await.unwrap();
    assert_eq!(call.await.unwrap(), FAILED);
}

/// Serves volume 1 and fails its sync while its record cannot be written.
/// Answers what makes the record writable again.
async fn unwritten_failure(rig: &Rig) -> (Supervisor, VolumeSpec, impl Fn()) {
    let (supervisor, spec) = served(rig).await;
    let (same, volume) = (supervisor.clone(), spec.id);
    lock(&supervisor.inner.unwritable).insert(volume);
    rig.sync.syncs.fail.store(true, SeqCst);
    supervisor.sync_device(spec.id, SECOND).await.unwrap_err();
    assert_eq!(phase_of(rig, spec.id), Some(Phase::Serving));
    rig.calls();
    (supervisor, spec, move || {
        lock(&same.inner.unwritable).remove(&volume);
    })
}

#[tokio::test]
async fn a_stop_writes_a_failed_flush_before_it_stops() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_forget_writes_a_failed_flush_before_it_looks_at_the_record() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    let news = matches!(
        forgotten,
        Err(Error::Refused {
            why: Why::JustFailed,
            ..
        })
    );
    assert!(news, "{forgotten:?}");
    // A failed volume whose program runs is not forgotten.
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    assert!(
        matches!(forgotten, Err(Error::StillRunning { .. })),
        "{forgotten:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    rig.host.die(spec.id);
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn a_forget_of_a_serving_record_with_an_unwritten_failed_flush_removes_nothing() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    rig.host.die(spec.id);
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    let news = matches!(
        forgotten,
        Err(Error::Refused { volume, phase: FLUSH, why: Why::JustFailed }) if volume == spec.id
    );
    assert!(news, "{forgotten:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_stop_and_a_forget_that_cannot_write_a_failed_flush_do_nothing() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(matches!(stopped, Err(Error::Record { .. })), "{stopped:?}");
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await;
    assert!(
        matches!(forgotten, Err(Error::Record { .. })),
        "{forgotten:?}"
    );
    assert!(rig.calls().is_empty());
    writable();
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), FAILED);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_late_error_of_a_sync_with_no_caller_left_still_fails_the_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    until_failed(&rig, spec.id).await;
}

#[tokio::test]
async fn a_failed_flush_told_by_the_program_is_in_the_record_before_the_answer() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    // A sync that runs meanwhile and ends well answers failed too.
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.fail_flush(spec.id).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    let state = Some(VolumeState::Failed(FailReason::FlushFailed));
    assert_eq!(supervisor.state(spec.id), state);
    rig.sync.syncs.release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), FAILED);
    let absent = supervisor.fail_flush(Uuid::from_u128(9)).await;
    assert!(matches!(absent, Err(Error::NoRecord { .. })));
}

#[tokio::test(start_paused = true)]
async fn a_stuck_sync_delays_no_stop_no_close_and_no_other_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let others = async {
        let other = rig.spec(2);
        supervisor.serve(other.clone()).await.unwrap();
        let synced = supervisor.sync_device(other.id, SECOND).await;
        assert_eq!(synced.unwrap(), Synced::NotInTime);
        supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
        supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
        supervisor.close().await.unwrap();
    };
    let ended = timeout(60 * SECOND, others).await;
    assert!(ended.is_ok(), "a call waited for the stuck sync");
    assert!(!call.is_finished());
    call.abort();
}

#[tokio::test]
async fn the_descriptor_is_open_before_the_endpoint_is_answered_and_is_kept_to_the_stop() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let changes = supervisor.changes();
    let spec = rig.spec(1);
    assert_eq!(supervisor.state(spec.id), None);
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(rig.sync.syncs.opened.load(SeqCst), 1);
    let serving = Some(VolumeState::Serving(device(7)));
    assert_eq!(supervisor.state(spec.id), serving);
    assert!(changes.has_changed().unwrap());
    // Neither a repeat nor a sync opens another one.
    supervisor.serve(spec.clone()).await.unwrap();
    for _ in 0..2 {
        let synced = supervisor.sync_device(spec.id, SECOND).await;
        assert_eq!(synced.unwrap(), Synced::Done);
    }
    assert_eq!(rig.sync.syncs.opened.load(SeqCst), 1);
    assert_eq!(rig.sync.syncs.closed.load(SeqCst), 0);
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert!(all_closed(&rig.sync.syncs));
    assert_eq!(supervisor.state(spec.id), Some(VolumeState::Stopping));
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(supervisor.state(spec.id), None);
    // A new open takes a served volume with its device held.
    let other = rig.spec(2);
    supervisor.serve(other.clone()).await.unwrap();
    supervisor.close().await.unwrap();
    assert_eq!(supervisor.state(other.id), None);
    let (next, _) = rig.start().await;
    assert_eq!(rig.sync.syncs.opened.load(SeqCst), 3);
    let synced = next.sync_device(other.id, SECOND).await;
    assert_eq!(synced.unwrap(), Synced::Done);
}

#[tokio::test(start_paused = true)]
async fn a_sync_of_a_volume_whose_program_is_gone_is_not_in_time_and_changes_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let record = rig.record(spec.id);
    rig.host.die(spec.id);
    rig.sync.syncs.fail.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), Synced::NotInTime);
    assert_eq!(rig.calls(), ["state"]);
    assert_eq!(rig.record(spec.id), record);
    // Nor does a host that never says hold the call past its limit.
    rig.host.mute.store(true, SeqCst);
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), Synced::NotInTime);
    assert_eq!(rig.record(spec.id), record);
}

#[tokio::test]
async fn a_stop_drops_the_descriptor_before_the_program_is_asked_to_end() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let failed = rig.spec(2);
    supervisor.serve(failed.clone()).await.unwrap();
    supervisor.fail_flush(failed.id).await.unwrap();
    for (volume, want) in [(spec.id, 1), (failed.id, 2)] {
        let (syncs, seen) = (Arc::clone(&rig.sync.syncs), Arc::default());
        let held: Arc<std::sync::Mutex<Vec<bool>>> = Arc::clone(&seen);
        let probe: Probe = Arc::new(move || {
            lock(&seen).push(Syncs::reaches(&syncs.closed, want));
        });
        *lock(&rig.host.at_end) = Some(probe);
        supervisor.stop(volume, StopMode::Forced).await.unwrap();
        assert_eq!(*lock(&held), [true], "stop {want}");
    }
}

#[tokio::test]
async fn a_volume_whose_device_cannot_be_opened_fails_the_start() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    rig.sync.syncs.fail_open.store(true, SeqCst);
    let spec = rig.spec(1);
    let served = supervisor.serve(spec.clone()).await;
    let cause = StartFailure::Open("a made-up failure of the open".to_owned());
    let want = matches!(&served, Err(Error::StartFailed { cause: got, .. }) if *got == cause);
    assert!(want, "{served:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn the_thread_sync_syncs_a_plain_file_and_passes_an_error_on() {
    let temp = tempfile::tempdir().unwrap();
    let endpoint = |path| Endpoint {
        path,
        major: 0,
        minor: 0,
    };
    let plain = ThreadSync::of_any_file();
    let file = temp.path().join("plain");
    std::fs::write(&file, b"made-up bytes").unwrap();
    let held = plain.open(&endpoint(file)).await.unwrap();
    held.sync().await.unwrap();
    // The null device takes no sync.
    let null = plain.open(&endpoint("/dev/null".into())).await.unwrap();
    assert!(null.sync().await.is_err());
    let absent = endpoint(temp.path().join("absent"));
    assert!(plain.open(&absent).await.is_err());
}

#[test]
fn the_fill_takes_only_the_block_device_with_the_endpoints_numbers() {
    is_the_device(true, (259, 7), (259, 7)).unwrap();
    is_the_device(false, (259, 7), (259, 7)).unwrap_err();
    is_the_device(true, (259, 8), (259, 7)).unwrap_err();
    is_the_device(true, (8, 7), (259, 7)).unwrap_err();
}

#[tokio::test]
async fn the_real_fill_refuses_a_file_that_is_no_block_device() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("plain");
    std::fs::write(&file, b"made-up bytes").unwrap();
    // The null device has the numbers asked for, and is no block device.
    for (path, major, minor) in [(file, 0, 0), ("/dev/null".into(), 1, 3)] {
        let endpoint = Endpoint { path, major, minor };
        let opened = ThreadSync::default().open(&endpoint).await;
        let why = opened.err().map(|error| error.to_string());
        let want = format!("what was opened is not the block device {major}:{minor}");
        assert_eq!(why, Some(want));
    }
}

/// Serves volume 1 with `during` run while its device is opened, and takes
/// the failed start's cause. The device is closed again.
async fn refused_after_open(rig: &Rig, during: Probe) -> StartFailure {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    *lock(&rig.sync.syncs.at_open) = Some(during);
    let served = supervisor.serve(spec.clone()).await;
    assert_eq!(phase_of(rig, spec.id), Some(Phase::Stopping));
    assert_eq!(supervisor.state(spec.id), Some(VolumeState::Stopping));
    assert!(Syncs::reaches(&rig.sync.syncs.closed, 1));
    match served {
        Err(Error::StartFailed { cause, .. }) => cause,
        other => panic!("the serve was not refused: {other:?}"),
    }
}

#[tokio::test]
async fn a_device_id_with_other_numbers_after_the_open_fails_the_start() {
    let rig = Rig::new();
    let devices = Arc::clone(&rig.devices);
    let during: Probe = Arc::new(move || devices.renumber.store(true, SeqCst));
    let cause = refused_after_open(&rig, during).await;
    let (opened, named) = ((250, 7), (250, 8));
    assert_eq!(cause, StartFailure::Renumbered { opened, named });
}

#[tokio::test]
async fn a_program_that_is_not_ours_after_the_open_fails_the_start() {
    let rig = Rig::new();
    let host = Arc::clone(&rig.host);
    let during: Probe = Arc::new(move || host.change_tag(Uuid::from_u128(1)));
    let cause = refused_after_open(&rig, during).await;
    let want = StartFailure::NotOurs {
        device_id: 7,
        owner_tag: 101,
    };
    assert_eq!(cause, want);
}

#[tokio::test]
async fn a_replace_after_a_failed_flush_takes_no_layer_from_that_write_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let mut spec = rig.spec(1);
    let sealed = Layer {
        id: Uuid::from_u128(77),
        size: 1,
        key: None,
        local: Some(LocalFile {
            file: "layer-77".to_owned(),
            digest: None,
        }),
    };
    spec.write.parent = Some(sealed.id);
    spec.layers.push(sealed.clone());
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.fail_flush(spec.id).await.unwrap();
    let record = rig.record(spec.id).unwrap();
    assert!(!record.phase.can_seal_write_file());
    assert_eq!(supervisor.local_layers(spec.id).await.unwrap(), [sealed]);
}

#[tokio::test]
async fn a_failed_volume_is_not_served_again_for_any_reason() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let reasons = [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ];
    for (number, reason) in (1..).zip(reasons) {
        let spec = rig.spec(number);
        supervisor.serve(spec.clone()).await.unwrap();
        let record = rig.record(spec.id).unwrap();
        let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
        dir.set_phase(&record.identity(), Phase::Failed(reason))
            .unwrap();
        rig.calls();
        let served = supervisor.serve(spec).await;
        let want = matches!(
            served,
            Err(Error::Refused { phase, why: Why::Ended, .. }) if phase == Phase::Failed(reason)
        );
        assert!(want, "{reason:?}: {served:?}");
        assert!(rig.calls().is_empty());
    }
}

/// A close of 30 s stands for one that never returns. In real time: a close
/// on a thread of the runtime would hold the paused clock and every task.
#[tokio::test]
async fn a_close_of_the_descriptor_that_never_returns_holds_up_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.hang_close.store(true, SeqCst);
    let begin = std::time::Instant::now();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    supervisor.serve(rig.spec(2)).await.unwrap();
    supervisor.close().await.unwrap();
    assert!(Syncs::reaches(&rig.sync.syncs.closed, 1));
    let waited = begin.elapsed();
    assert!(
        waited < 20 * SECOND,
        "a call waited for the close: {waited:?}"
    );
}

/// The verbs that the table stops.
#[derive(Debug, Clone, Copy)]
enum Verb {
    Serve,
    Stop,
    Forget,
    Sync,
    Rest,
    Replace,
}

/// One run of a verb, and what is there after it.
async fn run(verb: Verb, step: Step, stopped: bool) -> String {
    let rig = Rig::new();
    let (first, _) = rig.start().await;
    let mut spec = rig.spec(1);
    if !matches!(verb, Verb::Serve) {
        first.serve(spec.clone()).await.unwrap();
    }
    if matches!(verb, Verb::Replace) {
        first.rest(spec.id, SECOND).await.unwrap();
        first.stop(spec.id, StopMode::Forced).await.unwrap();
        // The next attach of the volume, with a new write file.
        spec.write.id = Uuid::from_u128(3001);
        spec.write.data = "next.data".to_owned();
        spec.write.index = "next.index".to_owned();
        let directory = rig.config.directory_of(spec.id);
        std::fs::write(directory.join(&spec.write.data), b"made-up bytes").unwrap();
    }
    if matches!(verb, Verb::Forget) {
        first.stop(spec.id, StopMode::Forced).await.unwrap();
    }
    // The step of a failed sync is reached by a failure. The fill gives it
    // again after the new open; a real device may not.
    rig.sync.syncs.fail.store(step == Step::SyncFailed, SeqCst);
    *lock(&rig.host.how) = How::Good;
    let call = {
        let spec = spec.clone();
        move |supervisor: Supervisor| async move {
            match verb {
                Verb::Serve | Verb::Replace => format!("{:?}", supervisor.serve(spec).await.ok()),
                Verb::Stop => {
                    let stop = supervisor.stop(spec.id, StopMode::Forced).await;
                    format!("{:?}", stop.ok())
                }
                // A repeat of a forget that removed the record finds no device.
                Verb::Forget => format!(
                    "{}",
                    supervisor.forget(spec.id, VolumeDeleted).await.is_ok()
                ),
                Verb::Sync => {
                    let sync = supervisor.sync_device(spec.id, Duration::MAX).await;
                    format!("{:?}", sync.ok())
                }
                Verb::Rest => format!("{:?}", supervisor.rest(spec.id, SECOND).await.ok()),
            }
        }
    };
    let (supervisor, answer) = if stopped {
        // The first supervisor's task stops at the step and stays there: it
        // does nothing more, as if its process had ended.
        let told = Arc::new(Notify::new());
        *lock(&first.inner.stop_at) = Some((step, Arc::clone(&told)));
        let cut = tokio::spawn(call.clone()(first));
        let reached = timeout(10 * SECOND, told.notified()).await;
        assert!(reached.is_ok(), "{step:?} was not reached");
        assert!(!cut.is_finished());
        let (next, _) = rig.start().await;
        let answer = call(next.clone()).await;
        (next, answer)
    } else {
        let answer = call(first.clone()).await;
        (first, answer)
    };
    let record = rig.record(spec.id);
    let record = record.map(|record| (record.phase, record.device_id, record.owner_tag));
    let state = supervisor.state(spec.id);
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    let data = std::fs::read(data).unwrap();
    let at_rest = rig.record(spec.id).map(|record| record.at_rest);
    let next = supervisor.serve(rig.spec(2)).await.ok();
    format!("{answer} {record:?} {at_rest:?} {state:?} {data:?} {next:?}")
}

#[tokio::test]
async fn a_supervisor_that_goes_away_at_any_step_is_finished_by_the_next_one() {
    let rows = [
        (Verb::Serve, Step::ServeRecorded),
        (Verb::Serve, Step::ServeStarted),
        (Verb::Stop, Step::StopRecorded),
        (Verb::Stop, Step::StopKilled),
        (Verb::Stop, Step::StopDeviceEnded),
        (Verb::Forget, Step::ForgetChecked),
        (Verb::Forget, Step::ForgetDeviceEnded),
        (Verb::Forget, Step::ForgetRemoved),
        (Verb::Sync, Step::SyncAsked),
        (Verb::Sync, Step::SyncFailed),
        (Verb::Rest, Step::RestAsked),
        (Verb::Rest, Step::RestRecorded),
        (Verb::Replace, Step::ReplaceChecked),
        (Verb::Replace, Step::ReplaceRecorded),
    ];
    for (verb, step) in rows {
        let whole = run(verb, step, false).await;
        let finished = run(verb, step, true).await;
        assert_eq!(finished, whole, "{verb:?} cut at {step:?}");
    }
}

/// What a close answers when these records may not say a failed flush.
fn unrecorded(volumes: &[Uuid]) -> Result<(), CloseError> {
    Err(CloseError {
        unrecorded: volumes.to_vec(),
        writes_ended: true,
    })
}

/// Sets the flag of a failed flush as a sync does before it writes it.
fn flag(supervisor: &Supervisor, volume: Uuid) {
    let mut entries = supervisor.inner.entries();
    entries.get_mut(&volume).unwrap().flush_failed = true;
}

#[tokio::test]
async fn a_close_writes_the_failure_of_a_flush_into_a_record_that_lacks_it() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    supervisor.close().await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    let (next, _) = rig.start().await;
    assert_eq!(next.endpoint(spec.id), None);
    let served = next.serve(spec).await;
    let refused = matches!(served, Err(Error::Refused { phase: FLUSH, .. }));
    assert!(refused, "{served:?}");
}

#[tokio::test]
async fn a_close_names_each_volume_whose_failure_it_could_not_record_and_so_does_a_repeat() {
    let rig = Rig::new();
    let (supervisor, one) = served(&rig).await;
    let two = rig.spec(2);
    supervisor.serve(two.clone()).await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    for volume in [one.id, two.id] {
        lock(&supervisor.inner.unwritable).insert(volume);
        supervisor.sync_device(volume, SECOND).await.unwrap_err();
    }
    let closed = timeout(10 * SECOND, supervisor.close()).await.unwrap();
    assert_eq!(closed, unrecorded(&[one.id, two.id]));
    lock(&supervisor.inner.unwritable).clear();
    let again = supervisor.close().await;
    assert_eq!(again, unrecorded(&[one.id, two.id]));
    assert_eq!(phase_of(&rig, one.id), Some(Phase::Serving));
    let synced = supervisor.sync_device(one.id, SECOND).await;
    assert!(matches!(synced, Err(Error::Closed)), "{synced:?}");
}

#[tokio::test]
async fn a_close_waits_for_no_volume_lock_and_names_the_volume_it_left() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    // A stop that stays at a step holds the volume's lock and no gate.
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::StopRecorded, Arc::clone(&told)));
    let one = supervisor.clone();
    let held = tokio::spawn(async move { one.stop(spec.id, StopMode::Forced).await });
    told.notified().await;
    flag(&supervisor, spec.id);
    let closed = timeout(10 * SECOND, supervisor.close()).await;
    let closed = closed.expect("the close waited for the volume's lock");
    assert_eq!(closed, unrecorded(&[spec.id]));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    held.abort();
}

#[tokio::test]
async fn a_close_names_a_failure_that_comes_while_it_waits_for_the_gate() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let writing = supervisor.inner.writing().await.unwrap();
    let other = supervisor.clone();
    let closing = tokio::spawn(async move { other.close().await });
    while supervisor.inner.usable().is_ok() {
        tokio::task::yield_now().await;
    }
    flag(&supervisor, spec.id);
    drop(writing);
    assert_eq!(closing.await.unwrap(), unrecorded(&[spec.id]));
}

#[tokio::test]
async fn a_write_that_hangs_holds_the_close_only_to_its_limit() {
    let mut rig = Rig::new();
    rig.config.close_limit = Duration::from_millis(200);
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    let (release, hung) = std::sync::mpsc::channel::<()>();
    let hung = std::sync::Mutex::new(hung);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let _ = lock(&hung).recv_timeout(20 * SECOND);
        Ok(())
    }));
    let left = Err(CloseError {
        unrecorded: vec![spec.id],
        writes_ended: false,
    });
    for _ in 0..2 {
        let closed = timeout(10 * SECOND, supervisor.close()).await;
        assert_eq!(closed.expect("the close passed its limit"), left);
        let served = supervisor.serve(spec.clone()).await;
        assert!(matches!(served, Err(Error::Closed)), "{served:?}");
    }
    release.send(()).unwrap();
    until_failed(&rig, spec.id).await;
    supervisor.close().await.unwrap();
}

#[tokio::test]
async fn a_sync_that_fails_after_the_close_answered_is_named_by_a_repeat() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.close().await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    let synced = call.await.unwrap();
    assert!(matches!(synced, Err(Error::Closed)), "{synced:?}");
    assert_eq!(supervisor.close().await, unrecorded(&[spec.id]));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
}

#[tokio::test]
async fn a_failure_told_after_the_close_answered_is_named_by_a_repeat() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    supervisor.close().await.unwrap();
    let told = supervisor.fail_flush(spec.id).await;
    assert!(matches!(told, Err(Error::Closed)), "{told:?}");
    assert_eq!(supervisor.close().await, unrecorded(&[spec.id]));
}

#[tokio::test]
async fn a_told_failure_whose_record_cannot_be_read_is_not_forgotten() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    supervisor.inner.reads_to_a_failure.store(1, SeqCst);
    supervisor.fail_flush(spec.id).await.unwrap_err();
    rig.calls();
    let synced = supervisor.sync_device(spec.id, SECOND).await;
    assert_eq!(synced.unwrap(), FAILED);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_sync_is_not_done_while_a_told_failure_waits_for_the_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let gate = supervisor.inner.locks.gate(&spec.id);
    let held = gate.lock().await;
    let other = supervisor.clone();
    let told = tokio::spawn(async move { other.fail_flush(spec.id).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    rig.sync.syncs.release.notify_one();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !call.is_finished(),
        "answered before the failure was written"
    );
    drop(held);
    assert_eq!(call.await.unwrap().unwrap(), FAILED);
    told.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_sync_that_fails_when_its_record_is_gone_answers_failed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), FAILED);
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn a_sync_answers_at_its_limit_while_the_write_of_its_failure_hangs() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let (release, hung) = std::sync::mpsc::channel::<()>();
    let hung = std::sync::Mutex::new(hung);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let _ = lock(&hung).recv_timeout(20 * SECOND);
        Ok(())
    }));
    // A failure that is noted and not written yet: the sync writes it first.
    let record = rig.record(spec.id).unwrap();
    let serve = (record.device_id, record.owner_tag);
    supervisor.inner.note_flush_failed(spec.id, serve);
    let limit = Duration::from_millis(200);
    let begin = std::time::Instant::now();
    let synced = timeout(2 * SECOND, supervisor.sync_device(spec.id, limit)).await;
    let synced = synced.expect("the sync passed its limit");
    // A second of room for a slow machine.
    assert!(begin.elapsed() < limit + SECOND, "{:?}", begin.elapsed());
    assert_eq!(synced.unwrap(), Synced::NotInTime);
    release.send(()).unwrap();
    until_failed(&rig, spec.id).await;
}

#[tokio::test]
async fn a_close_whose_caller_goes_away_still_closes() {
    let rig = Rig::new();
    let (supervisor, _) = served(&rig).await;
    let writing = supervisor.inner.writing().await.unwrap();
    let other = supervisor.clone();
    let closing = tokio::spawn(async move { other.close().await });
    while supervisor.inner.usable().is_ok() {
        tokio::task::yield_now().await;
    }
    closing.abort();
    assert!(closing.await.unwrap_err().is_cancelled());
    drop(writing);
    let served = supervisor.serve(rig.spec(2)).await;
    assert!(matches!(served, Err(Error::Closed)), "{served:?}");
}

/// The runtime has one blocking thread and the test holds it, so the read of
/// the record does not come back until the test lets it go.
#[test]
fn a_sync_answers_at_its_limit_while_the_read_of_its_record_hangs() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        let (begun, has_begun) = std::sync::mpsc::channel::<()>();
        let (release, hung) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            begun.send(()).unwrap();
            let _ = hung.recv_timeout(20 * SECOND);
        });
        has_begun.recv_timeout(10 * SECOND).unwrap();
        let limit = Duration::from_millis(200);
        let begin = std::time::Instant::now();
        let synced = timeout(2 * SECOND, supervisor.sync_device(spec.id, limit)).await;
        // A second of room for a slow machine.
        assert!(begin.elapsed() < limit + SECOND, "{:?}", begin.elapsed());
        release.send(()).unwrap();
        blocker.await.unwrap();
        let synced = synced.expect("the sync passed its limit");
        assert_eq!(synced.unwrap(), Synced::NotInTime);
    });
}

#[tokio::test]
async fn a_sync_that_waits_behind_another_starts_no_flush_after_a_close() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let running = syncing(&rig, &supervisor, spec.id, 1).await;
    let other = supervisor.clone();
    let waiting = tokio::spawn(async move { other.sync_device(spec.id, Duration::MAX).await });
    let queued = || {
        let entries = supervisor.inner.entries();
        entries
            .get(&spec.id)
            .is_some_and(|entry| entry.job.is_some())
    };
    while !queued() {
        tokio::task::yield_now().await;
    }
    supervisor.close().await.unwrap();
    rig.sync.syncs.release.notify_one();
    assert_eq!(running.await.unwrap().unwrap(), Synced::Done);
    // A flush that began now would take this and answer.
    rig.sync.syncs.release.notify_one();
    let waited = timeout(10 * SECOND, waiting).await;
    let waited = waited.expect("the second call did not end").unwrap();
    assert!(matches!(waited, Err(Error::Closed)), "{waited:?}");
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1);
}
