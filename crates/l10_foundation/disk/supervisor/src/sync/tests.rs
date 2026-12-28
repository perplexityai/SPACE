//! Tests of the sync of a volume's device and of its state, against the
//! stand-in and the test fills. Every value is made up.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use pplx_space_disk_record::{
    FLUSH_FAILED_FILE, FailReason, Layer, LocalFile, NewWrite, Phase, RECORD_FILE, RecordDir,
    RecordError, SealedLayer,
};
use pplx_space_metrics_emit::test_capture::{CounterCaptureGuard, capture_counters_guard};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

use super::{DeviceSync as _, GoodSync, SealSync, Synced, ThreadSync, is_the_device};
use crate::ForgetMode::{self, VolumeDeleted, VolumeKept};
use crate::control::MgrPhase;
use crate::metrics::UNRECORDED;
use crate::stand_in::{How, Probe, Rig, Step as Answer, Syncs, device, lock, says};
use crate::supervisor::UNLOOKABLE;
use crate::supervisor::{
    DeviceEnd, Found, LastFlush, Step, StopMode, Stopped, Supervisor, VolumeSpec, VolumeState,
};
use crate::{CloseError, Endpoint, Error, Rested, StartFailure, Why};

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
    // The program is asked for its word between the two.
    assert_eq!(rig.calls(), ["health", "seal after Done"]);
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
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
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
    let forgotten = supervisor.forget(spec.id, VolumeKept).await;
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
    let forgotten = supervisor.forget(spec.id, VolumeKept).await;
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
async fn a_sync_that_waits_over_the_forget_of_a_failed_volume_reads_failed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let first = syncing(&rig, &supervisor, spec.id, 1).await;
    let waiting = syncing(&rig, &supervisor, spec.id, 1).await;
    tokio::time::sleep(SECOND).await;
    supervisor.fail_flush(spec.id).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), None);
    rig.sync.syncs.release.notify_one();
    assert_eq!(first.await.unwrap().unwrap(), FAILED);
    assert_eq!(waiting.await.unwrap().unwrap(), FAILED);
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
        supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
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
    supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert!(all_closed(&rig.sync.syncs));
    assert_eq!(supervisor.state(spec.id), Some(VolumeState::Stopping));
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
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
        stored: false,
        object: None,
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
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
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
    // A new attach drops the old write file, so it needs a stored layer.
    if matches!(verb, Verb::Replace) {
        let id = Uuid::from_u128(77);
        spec.write.parent = Some(id);
        spec.layers = vec![Layer {
            id,
            size: 5,
            key: Some("key-1".to_owned()),
            stored: false,
            object: None,
            local: None,
        }];
    }
    if !matches!(verb, Verb::Serve) {
        first.serve(spec.clone()).await.unwrap();
    }
    if matches!(verb, Verb::Replace) {
        first.rest(spec.id, SECOND).await.unwrap();
        first.stop(spec.id, StopMode::Forced).await.unwrap();
        let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
        let record = rig.record(spec.id).unwrap();
        dir.set_layer_stored(&record.identity(), spec.layers[0].id, "key-1")
            .unwrap();
        // The next attach of the volume, with a new write file.
        spec.write.id = Uuid::from_u128(3001);
        spec.write.data = "next.data".to_owned();
        spec.write.index = "next.index".to_owned();
        let directory = rig.config.directory_of(spec.id);
        std::fs::write(directory.join(&spec.write.data), b"made-up bytes").unwrap();
    }
    if matches!(verb, Verb::Forget) {
        first.stop(spec.id, StopMode::Clean).await.unwrap();
    }
    // The step of a failed sync is reached by a failure. The fill gives it
    // again after the new open; a real device may not.
    rig.sync.syncs.fail.store(step == Step::SyncFailed, SeqCst);
    *lock(&rig.host.how) = How::Good;
    let kept = match verb {
        Verb::Forget => rig.kept(spec.id),
        _ => ForgetMode::VolumeKept,
    };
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
                Verb::Forget => format!("{}", supervisor.forget(spec.id, kept).await.is_ok()),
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
    let data = std::fs::read(data).ok();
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
        // The tag of a new attach is taken before the old device is ended,
        // so a supervisor that goes away there has used up exactly one. A
        // device that the next one makes again has a tag of its own.
        let changed = match (verb, step) {
            (Verb::Replace, Step::ReplaceChecked | Step::ReplaceRecorded) => {
                Some(("(Serving, 7, 101)", "(Serving, 7, 102)"))
            }
            (Verb::Serve, Step::ServeRecorded) => Some(("(Serving, 7, 100)", "(Serving, 7, 101)")),
            _ => None,
        };
        let expected = if let Some((first, next)) = changed {
            assert!(whole.contains(first), "{whole}");
            whole.replace(first, next)
        } else {
            whole
        };
        assert_eq!(finished, expected, "{verb:?} cut at {step:?}");
    }
}

/// What a close answers when these records may not say a failed flush.
fn unrecorded(volumes: &[Uuid]) -> Result<(), CloseError> {
    Err(CloseError {
        unrecorded: volumes.to_vec(),
        writes_ended: true,
    })
}

/// How often the count of unrecorded failures grew while `capture` was open.
fn counted(capture: CounterCaptureGuard) -> usize {
    let counts = capture.finish().into_iter();
    counts.filter(|count| count.name == UNRECORDED).count()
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
    let capture = capture_counters_guard();
    let closed = timeout(10 * SECOND, supervisor.close()).await.unwrap();
    assert_eq!(closed, unrecorded(&[one.id, two.id]));
    assert_eq!(counted(capture), 2);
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

/// The device's sync has ended and the answer to the question after it is
/// still out when the close is asked for.
#[tokio::test(start_paused = true)]
async fn a_close_waits_for_a_word_on_flushes_that_is_still_out() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let record = rig.record(spec.id).unwrap();
    let word = says(MgrPhase::Serving, record.device_id, record.owner_tag);
    let Answer::Says(mut health) = word else {
        panic!("not a health answer");
    };
    health.flush_failed = Some(true);
    *lock(&rig.control.script) = Some([Answer::SaysLater(SECOND / 2, health)].into());
    let (one, id) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.sync_device(id, Duration::MAX).await });
    while !lock(&rig.log).iter().any(|call| call == "health") {
        tokio::task::yield_now().await;
    }
    let closed = supervisor.close().await;
    let failed = Some(Phase::Failed(FailReason::FlushFailed));
    assert!(
        phase_of(&rig, spec.id) == failed || closed == unrecorded(&[spec.id]),
        "{closed:?}"
    );
    call.abort();
}

#[tokio::test(start_paused = true)]
async fn a_sync_that_fails_after_the_close_answered_is_counted_and_named_by_a_repeat() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let capture = capture_counters_guard();
    supervisor.close().await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    let synced = call.await.unwrap();
    assert!(matches!(synced, Err(Error::Closed)), "{synced:?}");
    assert_eq!(counted(capture), 1);
    assert_eq!(supervisor.close().await, unrecorded(&[spec.id]));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
}

#[tokio::test]
async fn a_failure_told_after_the_close_answered_is_counted_and_named_by_a_repeat() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    supervisor.close().await.unwrap();
    let capture = capture_counters_guard();
    let told = supervisor.fail_flush(spec.id).await;
    assert!(matches!(told, Err(Error::Closed)), "{told:?}");
    assert_eq!(counted(capture), 1);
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
async fn a_sync_that_fails_when_its_record_is_gone_is_counted() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    let capture = capture_counters_guard();
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), FAILED);
    assert_eq!(counted(capture), 1);
    assert_eq!(rig.record(spec.id), None);
}

/// What the program of `volume` says of its flushes from now on.
fn program_says(rig: &Rig, volume: Uuid, flush_failed: Option<bool>) {
    let stand_in = rig.host.stand_in(volume);
    lock(&stand_in.health).flush_failed = flush_failed;
}

/// Whether the volume's record has the mark of a good last flush.
fn marked(rig: &Rig, volume: Uuid) -> bool {
    rig.record(volume).unwrap().flushed_at_stop
}

#[tokio::test]
async fn a_failed_flush_that_only_the_program_knows_is_in_the_record_before_a_serve_is_let_in() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    program_says(&rig, spec.id, Some(true));
    supervisor.close().await.unwrap();
    let (next, _) = rig.opened().await;
    let early = next.serve(spec.clone()).await;
    assert!(matches!(early, Err(Error::NotStarted { .. })), "{early:?}");
    next.start().await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    let served = next.serve(spec).await;
    let refused = matches!(
        served,
        Err(Error::Refused {
            why: Why::Ended,
            ..
        })
    );
    assert!(refused, "{served:?}");
}

#[tokio::test]
async fn the_open_answers_no_endpoint_for_a_program_whose_flush_failed_and_writes_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    program_says(&rig, spec.id, Some(true));
    supervisor.close().await.unwrap();
    let record = rig.record(spec.id);
    let (next, report) = rig.opened().await;
    assert_eq!(report.volumes, [(spec.id, Found::FlushFailed)]);
    assert_eq!(next.endpoint(spec.id), None);
    let state = Some(VolumeState::Failed(FailReason::FlushFailed));
    assert_eq!(next.state(spec.id), state);
    assert_eq!(rig.record(spec.id), record);
}

#[tokio::test]
async fn a_failed_flush_of_a_starting_or_stopping_volume_is_heard_at_the_open() {
    for step in [Step::ServeStarted, Step::StopRecorded] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        if step == Step::StopRecorded {
            supervisor.serve(spec.clone()).await.unwrap();
        }
        let told = Arc::new(Notify::new());
        *lock(&supervisor.inner.stop_at) = Some((step, Arc::clone(&told)));
        let (one, again) = (supervisor.clone(), spec.clone());
        let cut = tokio::spawn(async move {
            if step == Step::ServeStarted {
                one.serve(again).await.map(drop)
            } else {
                one.stop(again.id, StopMode::Forced).await.map(drop)
            }
        });
        told.notified().await;
        // The start's cut is before its first health call: the program may
        // not have made its socket yet.
        let socket = rig.config.socket_of(spec.id);
        let made = async {
            while !socket.exists() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        timeout(10 * SECOND, made).await.unwrap();
        program_says(&rig, spec.id, Some(true));
        let (next, report) = rig.opened().await;
        assert_eq!(report.volumes, [(spec.id, Found::FlushFailed)], "{step:?}");
        next.start().await.unwrap();
        assert_eq!(phase_of(&rig, spec.id), Some(FLUSH), "{step:?}");
        cut.abort();
    }
}

#[tokio::test]
async fn a_record_that_cannot_take_the_failed_flush_stops_no_other_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let other = rig.spec(2);
    supervisor.serve(other.clone()).await.unwrap();
    program_says(&rig, spec.id, Some(true));
    supervisor.close().await.unwrap();
    let (next, _) = rig.opened().await;
    lock(&next.inner.unwritable).insert(spec.id);
    let started = next.start().await;
    assert!(started.is_ok(), "{started:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    let state = Some(VolumeState::Failed(FailReason::FlushFailed));
    assert_eq!(next.state(spec.id), state);
    assert!(next.endpoint(other.id).is_some());
    lock(&next.inner.unwritable).remove(&spec.id);
    next.stop(spec.id, StopMode::Forced).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_repeated_serve_that_hears_a_failed_flush_writes_it_and_is_refused() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    program_says(&rig, spec.id, Some(true));
    let served = supervisor.serve(spec.clone()).await;
    let refused = matches!(
        served,
        Err(Error::Refused {
            phase: FLUSH,
            why: Why::Ended,
            ..
        })
    );
    assert!(refused, "{served:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_start_whose_program_says_a_flush_failed_leaves_the_record_failed_and_not_stopping() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let Answer::Says(mut health) = says(MgrPhase::Serving, 7, 100) else {
        unreachable!()
    };
    health.flush_failed = Some(true);
    *lock(&rig.control.script) = Some([Answer::Says(health)].into());
    let spec = rig.spec(1);
    let served = supervisor.serve(spec.clone()).await;
    let cause = StartFailure::FlushFailed;
    assert!(
        matches!(&served, Err(Error::StartFailed { cause: told, .. }) if *told == cause),
        "{served:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    let killed = rig.calls().iter().any(|call| call.contains("kill=true"));
    assert!(killed);
}

#[tokio::test]
async fn a_start_whose_failed_flush_cannot_be_written_does_not_move_to_stopping() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let Answer::Says(mut health) = says(MgrPhase::Serving, 7, 100) else {
        unreachable!()
    };
    health.flush_failed = Some(true);
    *lock(&rig.control.script) = Some([Answer::Says(health)].into());
    // The first change makes the record, the second is the failure. Only the
    // second is refused, so a move to stopping after it would be written.
    let changes = Arc::new(std::sync::Mutex::new(0));
    let counted = Arc::clone(&changes);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let mut count = lock(&counted);
        *count += 1;
        match *count {
            2 => Err(std::io::Error::other("a test refused this change")),
            _ => Ok(()),
        }
    }));
    let spec = rig.spec(1);
    let served = supervisor.serve(spec.clone()).await;
    assert!(
        matches!(
            &served,
            Err(Error::StartFailed {
                cause: StartFailure::FlushFailed,
                at_rest: false,
                ..
            })
        ),
        "{served:?}"
    );
    assert_eq!(*lock(&changes), 2);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
}

#[tokio::test]
async fn a_stop_writes_a_failed_flush_that_only_the_program_knew() {
    for mode in [StopMode::Clean, StopMode::Forced] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        program_says(&rig, spec.id, Some(true));
        let stopped = supervisor.stop(spec.id, mode).await.unwrap();
        assert_eq!(stopped.flush, LastFlush::Failed, "{mode:?}");
        assert_eq!(phase_of(&rig, spec.id), Some(FLUSH), "{mode:?}");
        assert!(!marked(&rig, spec.id), "{mode:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stop_of_a_silent_program_waits_one_second_for_its_word_and_goes_on() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some([serving(), serving()].into());
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    *lock(&rig.control.script) = Some([Answer::Hangs].into());
    let begin = tokio::time::Instant::now();
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert_eq!(begin.elapsed(), SECOND);
    let asked = lock(&rig.control.calls).last().map(|call| call.1);
    assert_eq!(asked, Some(SECOND));
    let want = Stopped {
        clean_answered: false,
        killed: true,
        device: DeviceEnd::Ended,
        flush: LastFlush::NotKnown,
    };
    assert_eq!(stopped, want);
    assert!(!marked(&rig, spec.id));
}

#[tokio::test]
async fn an_older_program_that_does_not_say_is_read_as_no_failure_known() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    program_says(&rig, spec.id, None);
    // It serves and is adopted as before.
    supervisor.serve(spec.clone()).await.unwrap();
    supervisor.close().await.unwrap();
    let (next, report) = rig.start().await;
    let found = [(spec.id, Found::Adopted(device(7)))];
    assert_eq!(report.volumes, found);
    // And "no failure known" is not "flushed": the stop marks nothing.
    let stopped = next.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(
        (stopped.clean_answered, stopped.flush),
        (true, LastFlush::NotKnown)
    );
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    assert!(!marked(&rig, spec.id));
}

#[tokio::test(start_paused = true)]
async fn a_clean_stop_while_a_sync_still_runs_marks_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let stopped = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.flush, LastFlush::NotKnown);
    assert!(!marked(&rig, spec.id));
    call.abort();
}

#[tokio::test]
async fn a_stop_that_cannot_write_the_mark_ends_and_does_not_say_none_failed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::StopKilled, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let stop = tokio::spawn(async move { one.stop(id, StopMode::Clean).await });
    told.notified().await;
    lock(&supervisor.inner.unwritable).insert(spec.id);
    supervisor.inner.go.notify_one();
    let stopped = stop.await.unwrap().unwrap();
    lock(&supervisor.inner.unwritable).remove(&spec.id);
    assert_eq!(
        (stopped.clean_answered, stopped.killed, stopped.flush),
        (true, false, LastFlush::NotKnown)
    );
    assert!(!marked(&rig, spec.id));
}

#[tokio::test]
async fn a_served_volume_is_opened_before_its_state_says_serving() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let seen = Arc::new(std::sync::Mutex::new(None));
    let (watch, note, id) = (supervisor.clone(), Arc::clone(&seen), spec.id);
    let during: Probe = Arc::new(move || {
        *lock(&note) = Some((watch.state(id), watch.endpoint(id)));
    });
    *lock(&rig.sync.syncs.at_open) = Some(during);
    supervisor.serve(spec).await.unwrap();
    assert_eq!(*lock(&seen), Some((Some(VolumeState::Starting), None)));
}

fn layer_of(write: Uuid) -> SealedLayer {
    SealedLayer {
        id: write,
        size: 10,
        local: LocalFile {
            file: "layer.data".to_owned(),
            digest: None,
        },
        key: None,
    }
}

fn next_write(number: u128) -> NewWrite {
    NewWrite {
        id: Uuid::from_u128(number),
        data: format!("write{number}.data"),
        index: format!("write{number}.index"),
    }
}

async fn good_sync(supervisor: &Supervisor, volume: Uuid) -> GoodSync {
    match supervisor.sync_for_seal(volume, SECOND).await.unwrap() {
        SealSync::Good(synced) => synced,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_seal_takes_the_value_of_a_good_sync_of_the_write_file_it_seals_and_of_no_other() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let write = spec.write.id;
    let first = good_sync(&supervisor, spec.id).await;
    let late = good_sync(&supervisor, spec.id).await;
    // The program is asked only after the sync.
    assert_eq!(rig.calls()[..3], ["state", "sync", "health"]);
    let sealed = supervisor.seal(first, layer_of(write), next_write(2001));
    sealed.await.unwrap();
    let record = rig.record(spec.id).unwrap();
    assert_eq!(record.layers.last().unwrap().id, write);
    assert_eq!(record.write.id, Uuid::from_u128(2001));
    // The second value is of the file that is a layer now.
    let other = supervisor.seal(late, layer_of(write), next_write(2002));
    let other = other.await;
    assert!(
        matches!(
            other,
            Err(Error::Record {
                source: RecordError::NotTheWriteFile,
                ..
            })
        ),
        "{other:?}"
    );
    assert_eq!(rig.record(spec.id), Some(record));
}

#[tokio::test]
async fn no_value_for_a_seal_without_a_good_sync_and_the_programs_word() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let sync = || supervisor.sync_for_seal(spec.id, Duration::from_millis(200));
    let before = rig.record(spec.id);
    // No sync, though time is left and the program would give its word.
    rig.host.fail_state.store(true, SeqCst);
    let unsynced = sync().await.unwrap();
    assert!(matches!(unsynced, SealSync::NotInTime), "{unsynced:?}");
    rig.host.fail_state.store(false, SeqCst);
    rig.sync.syncs.held.store(true, SeqCst);
    let late = sync().await.unwrap();
    assert!(matches!(late, SealSync::NotInTime), "{late:?}");
    rig.sync.syncs.held.store(false, SeqCst);
    rig.sync.syncs.release.notify_one();
    program_says(&rig, spec.id, None);
    let unsaid = sync().await.unwrap();
    assert!(matches!(unsaid, SealSync::NotKnown), "{unsaid:?}");
    program_says(&rig, spec.id, Some(false));
    let stand_in = rig.host.stand_in(spec.id);
    lock(&stand_in.health).device_id += 1;
    let not_ours = sync().await.unwrap();
    assert!(matches!(not_ours, SealSync::NotKnown), "{not_ours:?}");
    lock(&stand_in.health).device_id -= 1;
    assert_eq!(rig.record(spec.id), before);
    program_says(&rig, spec.id, Some(true));
    let told = sync().await.unwrap();
    let failed = SealSync::Failed(FailReason::FlushFailed);
    assert_eq!(format!("{told:?}"), format!("{failed:?}"));
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_sync_that_failed_gives_no_value_for_a_seal() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.fail.store(true, SeqCst);
    let synced = supervisor.sync_for_seal(spec.id, SECOND).await.unwrap();
    assert!(matches!(synced, SealSync::Failed(_)), "{synced:?}");
}

#[tokio::test]
async fn a_value_seals_nothing_after_a_failed_flush_or_a_stop() {
    for stop in [false, true] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        let synced = good_sync(&supervisor, spec.id).await;
        if stop {
            supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
        } else {
            supervisor.fail_flush(spec.id).await.unwrap();
        }
        let before = rig.record(spec.id);
        let sealed = supervisor.seal(synced, layer_of(spec.write.id), next_write(2001));
        let sealed = sealed.await;
        assert!(
            matches!(
                sealed,
                Err(Error::Refused {
                    why: Why::Ended,
                    ..
                })
            ),
            "{sealed:?}"
        );
        assert_eq!(rig.record(spec.id), before);
        let again = supervisor.sync_for_seal(spec.id, SECOND).await;
        if stop {
            assert!(matches!(again, Err(Error::Refused { .. })), "{again:?}");
        } else {
            assert!(matches!(again, Ok(SealSync::Failed(_))), "{again:?}");
        }
    }
}

/// What a program leaves that could not say a failed flush to anyone.
fn leave_mark(directory: &std::path::Path) {
    std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
}

#[tokio::test]
async fn a_program_that_says_a_flush_failed_fails_a_sync_also_with_no_mark() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    program_says(&rig, spec.id, Some(true));
    let synced = supervisor.sync_device(spec.id, SECOND).await.unwrap();
    assert_eq!(synced, FAILED);
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_mark_of_a_program_that_is_gone_fails_the_volume_at_every_verb() {
    for verb in ["serve", "stop", "forget", "sync", "seal", "rest", "open"] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        rig.host.die(spec.id);
        leave_mark(&rig.config.directory_of(spec.id));
        let id = spec.id;
        let (answered, supervisor) = match verb {
            "serve" => (supervisor.serve(spec).await.is_err(), supervisor),
            "stop" => {
                let stopped = supervisor.stop(id, StopMode::Forced).await.unwrap();
                (stopped.flush == LastFlush::Failed, supervisor)
            }
            "forget" => {
                let forgotten = supervisor.forget(id, VolumeKept).await;
                let news = matches!(
                    forgotten,
                    Err(Error::Refused {
                        why: Why::JustFailed,
                        ..
                    })
                );
                (news, supervisor)
            }
            "sync" => {
                let synced = supervisor.sync_device(id, SECOND).await.unwrap();
                (synced == FAILED, supervisor)
            }
            "seal" => {
                let synced = supervisor.sync_for_seal(id, SECOND).await.unwrap();
                let failed = matches!(synced, SealSync::Failed(FailReason::FlushFailed));
                (failed, supervisor)
            }
            "rest" => {
                let rested = supervisor.rest(id, SECOND).await.unwrap();
                let failed = Rested::Failed(FailReason::FlushFailed);
                (rested == failed, supervisor)
            }
            _ => {
                supervisor.close().await.unwrap();
                let (next, _) = rig.opened().await;
                let state = next.state(id);
                let failed = Some(VolumeState::Failed(FailReason::FlushFailed));
                next.start().await.unwrap();
                (state == failed, next)
            }
        };
        assert!(answered, "{verb}");
        assert_eq!(phase_of(&rig, id), Some(FLUSH), "{verb}");
        assert_eq!(supervisor.endpoint(id), None, "{verb}");
    }
}

#[tokio::test]
async fn a_mark_that_comes_while_a_stop_ends_the_program_leaves_no_good_last_flush() {
    for mode in [StopMode::Clean, StopMode::Forced] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        let directory = rig.config.directory_of(spec.id);
        let during: Probe = Arc::new(move || leave_mark(&directory));
        *lock(&rig.host.at_end) = Some(during);
        let stopped = supervisor.stop(spec.id, mode).await.unwrap();
        assert_eq!(stopped.flush, LastFlush::Failed, "{mode:?}");
        assert_eq!(phase_of(&rig, spec.id), Some(FLUSH), "{mode:?}");
        assert!(!marked(&rig, spec.id), "{mode:?}");
    }
}

#[tokio::test]
async fn a_mark_that_comes_while_the_device_syncs_fails_the_sync_and_the_rest() {
    for rest in [false, true] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        rig.sync.syncs.held.store(true, SeqCst);
        let (one, id) = (supervisor.clone(), spec.id);
        let call = tokio::spawn(async move {
            if rest {
                let rested = one.rest(id, Duration::MAX).await.unwrap();
                rested == Rested::Failed(FailReason::FlushFailed)
            } else {
                one.sync_device(id, Duration::MAX).await.unwrap() == FAILED
            }
        });
        while rig.sync.syncs.asked.load(SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        leave_mark(&rig.config.directory_of(spec.id));
        rig.sync.syncs.release.notify_one();
        assert!(call.await.unwrap(), "rest={rest}");
        assert_eq!(phase_of(&rig, spec.id), Some(FLUSH), "rest={rest}");
    }
}

#[tokio::test]
async fn a_mark_that_comes_during_a_seal_refuses_it_by_name() {
    // While the program is asked after the last flush. It says that no
    // flush failed.
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let directory = rig.config.directory_of(spec.id);
    let during: Probe = Arc::new(move || leave_mark(&directory));
    *lock(&rig.control.at_health) = Some(during);
    let synced = supervisor.sync_for_seal(spec.id, SECOND).await.unwrap();
    assert!(
        matches!(synced, SealSync::Failed(FailReason::FlushFailed)),
        "{synced:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));

    // Between a good sync and the seal that takes its value.
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let synced = good_sync(&supervisor, spec.id).await;
    leave_mark(&rig.config.directory_of(spec.id));
    let write = spec.write.id;
    let sealed = supervisor
        .seal(synced, layer_of(write), next_write(2001))
        .await;
    assert!(
        matches!(&sealed, Err(Error::Refused { phase: FLUSH, .. })),
        "{sealed:?}"
    );
    assert_eq!(rig.record(spec.id).unwrap().write.id, write);
}

#[tokio::test]
async fn a_mark_that_comes_while_the_program_is_asked_to_rest_fails_the_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::RestAsked, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(id, Duration::MAX).await });
    told.notified().await;
    leave_mark(&rig.config.directory_of(spec.id));
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap().unwrap();
    assert_eq!(rested, Rested::Failed(FailReason::FlushFailed));
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_write_file_that_does_not_open_is_a_failed_volume_and_no_start_follows() {
    let mut rig = Rig::new();
    rig.config.start_limit = Duration::from_millis(300);
    let (supervisor, _) = rig.start().await;
    // No program answers: the mark is all that is left of the failed open.
    *lock(&rig.host.how) = How::Never;
    let spec = rig.spec(1);
    let directory = rig.config.directory_of(spec.id);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::ServeRecorded, Arc::clone(&told)));
    let (one, asked) = (supervisor.clone(), spec.clone());
    let serve = tokio::spawn(async move { one.serve(asked).await });
    told.notified().await;
    leave_mark(&directory);
    supervisor.inner.go.notify_one();
    let served = serve.await.unwrap();
    let cause = StartFailure::FlushFailed;
    assert!(
        matches!(&served, Err(Error::StartFailed { cause: told, at_rest: false, .. }) if *told == cause),
        "{served:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    rig.calls();
    let again = supervisor.serve(spec).await;
    assert!(matches!(again, Err(Error::Refused { .. })), "{again:?}");
    assert!(!rig.calls().iter().any(|call| call.starts_with("start")));
}

#[tokio::test]
async fn a_forget_while_the_program_is_asked_after_a_sync_still_reads_failed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    // The question after the sync gets no answer, so the call waits there.
    *lock(&rig.control.script) = Some([Answer::Hangs].into());
    let (one, id) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.sync_device(id, Duration::MAX).await });
    while !lock(&rig.log).iter().any(|call| call == "health") {
        tokio::task::yield_now().await;
    }
    supervisor.fail_flush(spec.id).await.unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert!(!call.is_finished(), "the forget came too late");
    assert_eq!(call.await.unwrap().unwrap(), FAILED);
}

#[tokio::test]
async fn a_sync_whose_program_gives_no_word_on_its_flushes_is_not_known() {
    for case in ["no answer", "an error", "no field"] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        match case {
            "no answer" => *lock(&rig.control.script) = Some([Answer::Hangs].into()),
            "an error" => *lock(&rig.control.script) = Some([Answer::Fails].into()),
            _ => program_says(&rig, spec.id, None),
        }
        let synced = supervisor
            .sync_device(spec.id, Duration::MAX)
            .await
            .unwrap();
        assert_eq!(synced, Synced::NotKnown, "{case}");
        assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1, "{case}");
        assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving), "{case}");
    }
}

/// From here on the look for the mark in this directory fails.
fn fail_look(directory: &std::path::Path) {
    lock(&UNLOOKABLE).push(directory.to_owned());
}

#[tokio::test]
async fn a_look_for_the_mark_that_fails_is_good_at_no_verb_and_writes_no_failure() {
    for verb in ["serve", "sync", "seal", "rest", "stop", "forget"] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        if verb == "forget" {
            supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
        }
        fail_look(&rig.config.directory_of(spec.id));
        let id = spec.id;
        let good = match verb {
            "serve" => supervisor.serve(spec).await.is_ok(),
            "sync" => supervisor.sync_device(id, SECOND).await.is_ok(),
            "seal" => supervisor.sync_for_seal(id, SECOND).await.is_ok(),
            "rest" => supervisor.rest(id, SECOND).await.is_ok(),
            "stop" => supervisor.stop(id, StopMode::Clean).await.is_ok(),
            _ => supervisor.forget(id, VolumeKept).await.is_ok(),
        };
        assert!(!good, "{verb}");
        let record = rig.record(id).unwrap();
        assert!(!matches!(record.phase, Phase::Failed(_)), "{verb}");
        assert!(!record.flushed_at_stop && !record.at_rest, "{verb}");
    }
}

#[tokio::test]
async fn an_open_that_cannot_look_for_the_mark_reports_the_volume_lost_in_every_phase() {
    for phase in [Phase::Serving, Phase::Stopping, Phase::Starting] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        if phase == Phase::Stopping {
            supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
        }
        supervisor.close().await.unwrap();
        if phase == Phase::Starting {
            let mut record = rig.record(spec.id).unwrap();
            record.phase = phase;
            let directory = rig.config.directory_of(spec.id);
            std::fs::remove_file(directory.join(RECORD_FILE)).unwrap();
            RecordDir::open(&directory)
                .unwrap()
                .create(&record)
                .unwrap();
        }
        fail_look(&rig.config.directory_of(spec.id));
        let (next, _) = rig.opened().await;
        assert_eq!(next.state(spec.id), Some(VolumeState::Lost), "{phase:?}");
        assert_eq!(phase_of(&rig, spec.id), Some(phase));
    }
}

#[tokio::test]
async fn a_look_that_fails_during_a_sync_or_a_stop_leaves_it_not_known() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    fail_look(&rig.config.directory_of(spec.id));
    rig.sync.syncs.release.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), Synced::NotKnown);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));

    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let directory = rig.config.directory_of(spec.id);
    let during: Probe = Arc::new(move || fail_look(&directory));
    *lock(&rig.host.at_end) = Some(during);
    let stopped = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.flush, LastFlush::NotKnown);
    assert!(!marked(&rig, spec.id));
}

#[tokio::test]
async fn a_start_that_cannot_look_for_the_mark_serves_nothing_and_rests_nothing() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::ServeRecorded, Arc::clone(&told)));
    let (one, asked) = (supervisor.clone(), spec.clone());
    let serve = tokio::spawn(async move { one.serve(asked).await });
    told.notified().await;
    fail_look(&rig.config.directory_of(spec.id));
    supervisor.inner.go.notify_one();
    let served = serve.await.unwrap();
    assert!(
        matches!(
            &served,
            Err(Error::StartFailed {
                cause: StartFailure::Record(_),
                at_rest: false,
                ..
            })
        ),
        "{served:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
}

#[tokio::test]
async fn a_sync_never_answers_for_a_serve_that_took_the_place_of_its_own() {
    // Whether a flush failed under the serve of the call, or under the new one.
    for (old_failed, new_failed, expected) in [
        (false, false, Synced::NotKnown),
        (true, false, FAILED),
        (false, true, Synced::NotKnown),
    ] {
        let rig = Rig::new();
        let (supervisor, spec) = served(&rig).await;
        let told = Arc::new(Notify::new());
        *lock(&supervisor.inner.stop_at) = Some((Step::SyncServeTaken, Arc::clone(&told)));
        let (one, id) = (supervisor.clone(), spec.id);
        let call = tokio::spawn(async move { one.sync_device(id, Duration::MAX).await });
        told.notified().await;
        *lock(&supervisor.inner.stop_at) = None;
        if old_failed {
            supervisor.fail_flush(id).await.unwrap();
        }
        supervisor.stop(id, StopMode::Forced).await.unwrap();
        let mode = if old_failed {
            VolumeDeleted
        } else {
            rig.kept(id)
        };
        supervisor.forget(id, mode).await.unwrap();
        // The caller makes a new write file for the next serve.
        std::fs::create_dir_all(rig.config.directory_of(id)).unwrap();
        let data = rig.config.directory_of(id).join(&spec.write.data);
        std::fs::write(data, b"made-up bytes").unwrap();
        supervisor.serve(spec).await.unwrap();
        if new_failed {
            supervisor.fail_flush(id).await.unwrap();
        }
        supervisor.inner.go.notify_one();
        let case = (old_failed, new_failed);
        assert_eq!(call.await.unwrap().unwrap(), expected, "{case:?}");
        let phase = if new_failed { FLUSH } else { Phase::Serving };
        assert_eq!(phase_of(&rig, id), Some(phase), "{case:?}");
    }
}

#[tokio::test]
async fn a_sync_is_not_done_for_a_serve_that_was_replaced_after_its_word() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::SyncLooked, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.sync_device(id, Duration::MAX).await });
    told.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.stop(id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec).await.unwrap();
    supervisor.inner.go.notify_one();
    assert_eq!(call.await.unwrap().unwrap(), Synced::NotKnown);
}

/// Such a folder marks the volume failed. A failed record goes only with a
/// deleted volume, and the removal of its whole tree takes the folder too.
#[tokio::test]
async fn a_folder_under_the_name_of_the_mark_keeps_the_record_until_the_volume_is_deleted() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let mark = rig.config.directory_of(spec.id).join(FLUSH_FAILED_FILE);
    let kept = rig.kept(spec.id);
    std::fs::create_dir(&mark).unwrap();
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    for _ in 0..2 {
        let forgotten = supervisor.forget(spec.id, kept).await;
        assert!(
            matches!(
                &forgotten,
                Err(Error::Refused {
                    why: Why::WriteFileNotSealed,
                    ..
                })
            ),
            "{forgotten:?}"
        );
        assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
        assert!(mark.is_dir());
    }
    supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(rig.record(spec.id), None);
    assert!(!mark.exists());
}

/// Keeps the messages of the ERROR lines.
#[derive(Clone, Default)]
pub(crate) struct ErrorLines(pub(crate) Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::field::Visit for ErrorLines {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            lock(&self.0).push(format!("{value:?}"));
        }
    }
}

impl tracing::Subscriber for ErrorLines {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::ERROR
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Keeps this thread's ERROR lines while the guard lives.
pub(crate) fn error_lines() -> (ErrorLines, tracing::subscriber::DefaultGuard) {
    // With one subscriber alive, tracing asks only the thread that first
    // reaches a log place, and keeps the "no" of a test without one. A second,
    // which lives as long as the process, makes it ask them all.
    static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    let lines = ErrorLines::default();
    let guard = tracing::subscriber::set_default(lines.clone());
    (lines, guard)
}

/// Polls a close once and drops it, as a caller does that gives up.
async fn close_and_give_up(supervisor: &Supervisor) {
    let mut close = Box::pin(supervisor.close());
    let first = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(close.as_mut(), cx))
    });
    assert!(first.await.is_pending());
}

#[tokio::test]
async fn a_close_whose_caller_gives_up_at_the_gate_stays_closed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let writing = supervisor.inner.writing().await.unwrap();
    close_and_give_up(&supervisor).await;
    let served = supervisor.serve(spec).await;
    assert!(matches!(served, Err(Error::Closed)), "{served:?}");
    drop(writing);
}

#[tokio::test]
async fn a_close_whose_caller_gives_up_at_a_record_write_stays_closed() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    let release = hang_changes(&supervisor);
    close_and_give_up(&supervisor).await;
    let served = supervisor.serve(spec.clone()).await;
    assert!(matches!(served, Err(Error::Closed)), "{served:?}");
    release.send(()).unwrap();
    until_failed(&rig, spec.id).await;
}

/// Makes the next change of a record wait for a word.
fn hang_changes(supervisor: &Supervisor) -> std::sync::mpsc::Sender<()> {
    let (release, hung) = std::sync::mpsc::channel::<()>();
    let hung = std::sync::Mutex::new(hung);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let _ = lock(&hung).recv_timeout(20 * SECOND);
        Ok(())
    }));
    release
}

#[tokio::test]
async fn of_two_closes_at_once_neither_returns_before_the_failure_is_written() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    let release = hang_changes(&supervisor);
    let close = || {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.close().await })
    };
    let (one, two) = (close(), close());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!one.is_finished() && !two.is_finished());
    release.send(()).unwrap();
    assert_eq!(one.await.unwrap(), Ok(()));
    assert_eq!(two.await.unwrap(), Ok(()));
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_failure_that_cannot_be_written_stops_the_write_of_no_other_volume() {
    let rig = Rig::new();
    let (supervisor, one) = served(&rig).await;
    let two = rig.spec(2);
    supervisor.serve(two.clone()).await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    for volume in [one.id, two.id] {
        lock(&supervisor.inner.unwritable).insert(volume);
        supervisor.sync_device(volume, SECOND).await.unwrap_err();
    }
    lock(&supervisor.inner.unwritable).remove(&two.id);
    let closed = supervisor.close().await;
    lock(&supervisor.inner.unwritable).remove(&one.id);
    assert_eq!(closed, unrecorded(&[one.id]));
    assert_eq!(phase_of(&rig, two.id), Some(FLUSH));
}

#[test]
fn a_close_error_says_whether_writes_can_still_happen() {
    let text = |writes_ended| {
        let unrecorded = Vec::new();
        CloseError {
            unrecorded,
            writes_ended,
        }
        .to_string()
    };
    assert!(text(false).contains("writes can still happen"));
    assert!(!text(true).contains("writes can still happen"));
}

#[tokio::test]
async fn a_close_that_passes_its_limit_writes_an_error_line() {
    let mut rig = Rig::new();
    rig.config.close_limit = Duration::from_millis(100);
    let (supervisor, _) = served(&rig).await;
    let (lines, _guard) = error_lines();
    let writing = supervisor.inner.writing().await.unwrap();
    let closed = supervisor.close().await.unwrap_err();
    assert!(!closed.writes_ended);
    let lines = lock(&lines.0).clone();
    let said = |line: &String| line.contains("the close passed its limit");
    assert_eq!(
        lines.iter().filter(|line| said(line)).count(),
        1,
        "{lines:?}"
    );
    drop(writing);
}

/// A clean stop of a program that says no flush failed is held at `at`,
/// then a failed flush is noted and the stop goes on. That stop and the next
/// one say failed, and so does the record.
async fn a_failure_noted_inside_a_clean_stop_is_told(at: Step) {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((at, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let stop = tokio::spawn(async move { one.stop(id, StopMode::Clean).await });
    told.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    flag(&supervisor, spec.id);
    supervisor.inner.go.notify_one();
    let stopped = timeout(20 * SECOND, stop).await.expect("the stop ends");
    assert_eq!(stopped.unwrap().unwrap().flush, LastFlush::Failed, "{at:?}");
    let next = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(next.flush, LastFlush::Failed, "{at:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH), "{at:?}");
}

#[tokio::test]
async fn a_clean_stop_with_nothing_noted_says_none_failed() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let stopped = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.flush, LastFlush::NoneFailed);
}

#[tokio::test]
async fn a_failure_noted_when_the_program_is_gone_is_told_by_the_stop() {
    a_failure_noted_inside_a_clean_stop_is_told(Step::StopKilled).await;
}

#[tokio::test]
async fn a_failure_noted_when_the_device_is_ended_is_told_by_the_stop() {
    a_failure_noted_inside_a_clean_stop_is_told(Step::StopDeviceEnded).await;
}

#[tokio::test]
async fn a_stop_of_a_record_that_failed_before_says_failed_with_nothing_noted() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    supervisor.fail_flush(spec.id).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    supervisor
        .inner
        .entries()
        .get_mut(&spec.id)
        .unwrap()
        .flush_failed = false;
    let stopped = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.flush, LastFlush::Failed);
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_seal_made_while_the_sync_runs_gives_no_value() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let first = good_sync(&supervisor, spec.id).await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::SyncAsked, Arc::clone(&told)));
    let (one, id) = (supervisor.clone(), spec.id);
    let held = tokio::spawn(async move { one.sync_for_seal(id, 10 * SECOND).await });
    told.notified().await;
    *lock(&supervisor.inner.stop_at) = None;
    let sealed = supervisor.seal(first, layer_of(spec.write.id), next_write(3001));
    sealed.await.unwrap();
    supervisor.inner.go.notify_one();
    let answer = timeout(20 * SECOND, held).await.expect("the sync ends");
    match answer.unwrap().unwrap() {
        SealSync::NotInTime => {}
        SealSync::Good(synced) => {
            let next = next_write(3002);
            let sealed = supervisor.seal(synced, layer_of(spec.write.id), next);
            let sealed = sealed.await;
            panic!("a value for a write file that is a layer now: {sealed:?}");
        }
        other => panic!("{other:?}"),
    }
}

/// The first change of a record from here on waits for a word, and says
/// that it waits.
fn hang_first_change(supervisor: &Supervisor) -> (std::sync::mpsc::Sender<()>, Arc<AtomicBool>) {
    let (release, hung) = std::sync::mpsc::channel::<()>();
    let hung = std::sync::Mutex::new(Some(hung));
    let entered = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&entered);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let first = lock(&hung).take();
        if let Some(hung) = first {
            seen.store(true, SeqCst);
            let _ = hung.recv_timeout(20 * SECOND);
        }
        Ok(())
    }));
    (release, entered)
}

async fn until(done: impl Fn() -> bool) {
    let waited = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    timeout(10 * SECOND, waited).await.expect("seen in time");
}

#[tokio::test]
async fn a_dropped_close_names_the_failure_it_cannot_write() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    let (lines, _guard) = error_lines();
    close_and_give_up(&supervisor).await;
    until(|| {
        lock(&lines.0)
            .iter()
            .any(|line| line.contains("may not say"))
    })
    .await;
    let again = timeout(10 * SECOND, supervisor.close()).await.unwrap();
    writable();
    assert_eq!(again, unrecorded(&[spec.id]));
}

#[tokio::test]
async fn of_three_closes_with_the_first_dropped_none_loses_the_failure() {
    let rig = Rig::new();
    let (supervisor, spec, writable) = unwritten_failure(&rig).await;
    writable();
    close_and_give_up(&supervisor).await;
    let both = async { tokio::join!(supervisor.close(), supervisor.close()) };
    let both = timeout(10 * SECOND, both).await.unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
    assert_eq!(both, (Ok(()), Ok(())));
}

#[test]
fn a_runtime_that_ends_while_a_close_runs_gives_no_ok_and_names_each_volume() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    // The rig makes a socket pair, which needs a runtime.
    let entered = first.enter();
    let rig = Rig::new();
    drop(entered);
    let (mut close, volumes, release) = first.block_on(async {
        let (supervisor, one, writable) = unwritten_failure(&rig).await;
        writable();
        let two = rig.spec(2);
        rig.sync.syncs.fail.store(false, SeqCst);
        supervisor.serve(two.clone()).await.unwrap();
        flag(&supervisor, two.id);
        let release = hang_changes(&supervisor);
        let mut close = Box::pin(async move { supervisor.close().await });
        let polled = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(close.as_mut(), cx))
        });
        assert!(polled.await.is_pending());
        tokio::time::sleep(Duration::from_millis(100)).await;
        (close, [one.id, two.id], release)
    });
    first.shutdown_background();
    let capture = capture_counters_guard();
    let answer = runtime().block_on(async { timeout(10 * SECOND, &mut close).await });
    let left = CloseError {
        unrecorded: volumes.to_vec(),
        writes_ended: false,
    };
    assert_eq!(answer.expect("the close ends"), Err(left));
    assert_eq!(counted(capture), 2);
    drop(release);
}

/// The close is at its own write, so no writer waits at the gate yet: only
/// the word that a close was asked for refuses the next step.
#[tokio::test]
async fn a_serve_takes_no_new_step_once_a_close_was_asked() {
    let rig = Rig::new();
    let (supervisor, _, writable) = unwritten_failure(&rig).await;
    writable();
    let three = rig.spec(3);
    rig.sync.syncs.fail.store(false, SeqCst);
    rig.host.held.store(true, SeqCst);
    let (handle, spec) = (supervisor.clone(), three.clone());
    let serving = tokio::spawn(async move { handle.serve(spec).await });
    until(|| lock(&rig.log).iter().any(|line| line.starts_with("start "))).await;
    let (release, entered) = hang_first_change(&supervisor);
    let handle = supervisor.clone();
    let close = tokio::spawn(async move { handle.close().await });
    until(|| entered.load(SeqCst)).await;
    rig.host.release.notify_one();
    let served = timeout(10 * SECOND, serving).await.unwrap().unwrap();
    assert!(matches!(served, Err(Error::Closed)), "{served:?}");
    assert_eq!(phase_of(&rig, three.id), Some(Phase::Starting));
    release.send(()).unwrap();
    let closed = timeout(10 * SECOND, close).await.unwrap().unwrap();
    assert_eq!(closed, Ok(()));
}

#[tokio::test]
async fn a_close_with_no_time_left_says_writes_can_happen_and_tells_when_they_end() {
    let mut rig = Rig::new();
    rig.config.close_limit = Duration::from_nanos(1);
    let (supervisor, spec) = served(&rig).await;
    let mut changes = supervisor.changes();
    let writing = supervisor.inner.writing().await.unwrap();
    let first = timeout(10 * SECOND, supervisor.close()).await.unwrap();
    let left = CloseError {
        unrecorded: Vec::new(),
        writes_ended: false,
    };
    assert_eq!(first, Err(left));
    let served = supervisor.serve(spec).await;
    assert!(matches!(served, Err(Error::Closed)), "{served:?}");
    drop(changes.borrow_and_update());
    drop(writing);
    let later = timeout(10 * SECOND, changes.changed()).await;
    assert!(later.is_ok(), "no change after the late shut of the gate");
    let again = timeout(10 * SECOND, supervisor.close()).await.unwrap();
    assert_eq!(again, Ok(()));
}

#[tokio::test]
async fn a_late_sync_error_of_the_earlier_serve_fails_the_volume_after_a_seal() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let (one, volume) = (supervisor.clone(), spec.id);
    let old = tokio::spawn(async move { one.sync_device(volume, Duration::MAX).await });
    while rig.sync.syncs.asked.load(SeqCst) < 1 {
        tokio::task::yield_now().await;
    }
    rig.sync.syncs.held.store(false, SeqCst);
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec.clone()).await.unwrap();
    let synced = good_sync(&supervisor, spec.id).await;
    let sealed = supervisor.seal(synced, layer_of(spec.write.id), next_write(2001));
    sealed.await.unwrap();
    rig.sync.syncs.fail.store(true, SeqCst);
    rig.sync.syncs.release.notify_one();
    old.await.unwrap().unwrap();
    assert_eq!(phase_of(&rig, spec.id), Some(FLUSH));
}

#[tokio::test]
async fn a_good_sync_of_the_earlier_serve_does_not_seal_after_a_serve_again() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    let synced = good_sync(&supervisor, spec.id).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    supervisor.serve_again(spec.clone()).await.unwrap();
    let before = rig.record(spec.id);
    let sealed = supervisor.seal(synced, layer_of(spec.write.id), next_write(2001));
    let refused = sealed.await;
    assert!(
        matches!(
            refused,
            Err(Error::Refused {
                why: Why::Ended,
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(rig.record(spec.id), before);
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

#[tokio::test]
async fn a_sync_for_a_seal_answers_at_its_limit_while_a_record_write_hangs() {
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
    let synced = timeout(10 * SECOND, supervisor.sync_for_seal(spec.id, limit)).await;
    let synced = synced.expect("the sync passed its limit").unwrap();
    assert!(matches!(synced, SealSync::NotInTime), "{synced:?}");
    release.send(()).unwrap();
    until_failed(&rig, spec.id).await;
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

#[tokio::test(start_paused = true)]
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
    // The close wrote that writes are in doubt, so this one is not done.
    let ran = running.await.unwrap();
    assert!(matches!(ran, Err(Error::Closed)), "{ran:?}");
    // A flush that began now would take this and answer.
    rig.sync.syncs.release.notify_one();
    let waited = timeout(10 * SECOND, waiting).await;
    let waited = waited.expect("the second call did not end").unwrap();
    assert!(matches!(waited, Err(Error::Closed)), "{waited:?}");
    assert_eq!(rig.sync.syncs.asked.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_close_that_leaves_a_sync_running_says_the_writes_are_in_doubt() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let closed = timeout(60 * SECOND, supervisor.close()).await;
    closed.expect("the close waits a short time only").unwrap();
    assert!(rig.record(spec.id).unwrap().writes_in_doubt);
    call.abort();
    let (next, report) = rig.opened().await;
    assert_eq!(report.volumes, [(spec.id, Found::FlushFailed)]);
    let state = Some(VolumeState::Failed(FailReason::FlushFailed));
    assert_eq!(next.state(spec.id), state);
    assert_eq!(next.sync_device(spec.id, SECOND).await.unwrap(), FAILED);
    let stopped = next.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.flush, LastFlush::Failed);
}

#[tokio::test(start_paused = true)]
async fn a_sync_that_ends_while_the_close_waits_for_it_leaves_no_doubt() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let other = supervisor.clone();
    let closing = tokio::spawn(async move { other.close().await });
    while supervisor.inner.usable().is_ok() {
        tokio::task::yield_now().await;
    }
    rig.sync.syncs.release.notify_one();
    closing.await.unwrap().unwrap();
    assert!(!rig.record(spec.id).unwrap().writes_in_doubt);
    drop(call);
}

#[tokio::test(start_paused = true)]
async fn a_close_that_cannot_write_the_doubt_names_the_volume() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    lock(&supervisor.inner.unwritable).insert(spec.id);
    let closed = supervisor.close().await;
    assert_eq!(closed, unrecorded(&[spec.id]));
    call.abort();
}

/// A close that its limit leaves in the write of the doubt does not say that
/// the writes ended.
#[tokio::test]
async fn a_close_cut_in_the_write_of_the_doubt_does_not_say_the_writes_ended() {
    let mut rig = Rig::new();
    rig.config.close_limit = Duration::from_millis(200);
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    let (release, hung) = std::sync::mpsc::channel::<()>();
    let hung = std::sync::Mutex::new(hung);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        let _ = lock(&hung).recv_timeout(20 * SECOND);
        Ok(())
    }));
    let closed = timeout(5 * SECOND, supervisor.close()).await.unwrap();
    let left = CloseError {
        unrecorded: vec![spec.id],
        writes_ended: false,
    };
    assert_eq!(closed, Err(left));
    release.send(()).unwrap();
    while !rig.record(spec.id).unwrap().writes_in_doubt {
        tokio::task::yield_now().await;
    }
    call.abort();
}

#[tokio::test(start_paused = true)]
async fn a_repeat_of_a_close_that_said_the_doubt_is_good_too() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.close().await.unwrap();
    supervisor.close().await.unwrap();
    call.abort();
}

/// A start again has the record ahead of the entry for a moment.
#[tokio::test(start_paused = true)]
async fn a_close_during_a_start_again_says_the_doubt_in_the_new_record() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let old = rig.record(spec.id).unwrap().owner_tag;
    let reached = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::ServeRetagged, Arc::clone(&reached)));
    let (other, again) = (supervisor.clone(), spec.clone());
    let start = tokio::spawn(async move { other.serve_again(again).await });
    reached.notified().await;
    assert_ne!(rig.record(spec.id).unwrap().owner_tag, old);
    supervisor.close().await.unwrap();
    assert!(rig.record(spec.id).unwrap().writes_in_doubt);
    start.abort();
    call.abort();
}

/// Closes over held syncs of `volumes` volumes while no read of a record
/// comes back: the runtime's one blocking thread is held.
fn close_while_no_record_can_be_read(volumes: u128) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut rig = Rig::new();
        rig.config.close_limit = Duration::from_millis(200);
        let (supervisor, _) = rig.start().await;
        rig.sync.syncs.held.store(true, SeqCst);
        let (mut ids, mut calls) = (Vec::new(), Vec::new());
        for number in 1..=volumes {
            let spec = rig.spec(number);
            supervisor.serve(spec.clone()).await.unwrap();
            let nth = u64::try_from(number).unwrap();
            calls.push(syncing(&rig, &supervisor, spec.id, nth).await);
            ids.push(spec.id);
        }
        let (begun, has_begun) = std::sync::mpsc::channel::<()>();
        let (release, hung) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            begun.send(()).unwrap();
            let _ = hung.recv_timeout(20 * SECOND);
        });
        has_begun.recv_timeout(10 * SECOND).unwrap();
        let closed = timeout(5 * SECOND, supervisor.close()).await;
        release.send(()).unwrap();
        blocker.await.unwrap();
        for call in calls {
            call.abort();
        }
        let closed = closed.expect("the close passed its limit");
        assert_eq!(closed, unrecorded(&ids));
    });
}

#[test]
fn a_close_cut_while_it_reads_for_the_doubt_names_the_volume() {
    close_while_no_record_can_be_read(1);
}

#[test]
fn a_close_cut_at_its_first_read_for_the_doubt_names_every_volume() {
    close_while_no_record_can_be_read(2);
}

#[tokio::test(start_paused = true)]
async fn a_repeat_of_a_close_syncs_the_doubt_that_it_finds_before_it_is_good() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.close().await.unwrap();
    supervisor.inner.fail_tree_sync.store(true, SeqCst);
    let repeat = supervisor.close().await.unwrap_err();
    assert_eq!(repeat.unrecorded, [spec.id]);
    supervisor.inner.fail_tree_sync.store(false, SeqCst);
    supervisor.close().await.unwrap();
    call.abort();
}

#[tokio::test(start_paused = true)]
async fn a_close_tries_the_doubt_again_after_its_sync_has_ended() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.close().await.unwrap();
    supervisor.inner.fail_tree_sync.store(true, SeqCst);
    supervisor.close().await.unwrap_err();
    rig.sync.syncs.release.notify_one();
    call.await.unwrap().unwrap_err();
    // The record still waits for its directory's sync, and the next close
    // makes that sync although no sync of the device runs any more.
    supervisor.close().await.unwrap_err();
    supervisor.inner.fail_tree_sync.store(false, SeqCst);
    // The sync that the close refused counts as a failed flush.
    let last = supervisor.close().await.unwrap_err();
    assert_eq!(last.unrecorded, [spec.id]);
    assert!(supervisor.inner.doubt_unwritten().is_empty());
}

/// The tag changes after the close read the record and before it writes.
#[tokio::test(start_paused = true)]
async fn a_close_says_the_doubt_when_the_tag_changes_under_its_write() {
    let rig = Rig::new();
    let (supervisor, spec) = served(&rig).await;
    rig.sync.syncs.held.store(true, SeqCst);
    let call = syncing(&rig, &supervisor, spec.id, 1).await;
    supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let record = rig.record(spec.id).unwrap();
    let tag = record.owner_tag + 1;
    let directory = rig.config.directory_of(spec.id);
    let (other, volume) = (supervisor.clone(), spec.id);
    let done = AtomicBool::default();
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        if !done.swap(true, SeqCst) {
            let serve = (record.device_id, record.owner_tag);
            other.inner.may_be_again(volume, serve, tag);
            let dir = RecordDir::open(&directory).unwrap();
            dir.start_again_as(&record.identity(), tag, 1).unwrap();
        }
        Ok(())
    }));
    supervisor.close().await.unwrap();
    let record = rig.record(spec.id).unwrap();
    assert!(
        record.owner_tag == tag && record.writes_in_doubt,
        "{record:?}"
    );
    call.abort();
}
